package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/compactenc"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// The compact form (PROTOCOL §17.3): what compaction keeps of a node once
// its body is gone, and the readers that decode it.

// ErrCompacted reports a read of a body that compaction deleted. Every
// reader of a body is either given the body's compact form or runs only
// while the body exists; one that meets a deleted body fails and changes
// nothing (PROTOCOL §17.3: "A rebuild or derivation never reads a deleted
// body").
var ErrCompacted = errors.New("storage: the body was compacted")

// ReceiptHash is a receipt's receipt_hash (PROTOCOL §17.3): lowercase hex of
// the first 16 bytes of the SHA-256 of its canonical JSON, as signed. nil
// (a compacted receipt) has none.
func ReceiptHash(receipt []byte) string {
	if receipt == nil {
		return ""
	}
	return compactenc.ValueHash(receipt)
}

// receiptMetadata is what a superseded receipt's row keeps of it: whether
// it admitted its fact and its normalized time (nil when it has none).
func receiptMetadata(receipt []byte) (admitted bool, normalized any, err error) {
	v, err := contract.DecodeJSON(receipt)
	if err != nil {
		return false, nil, err
	}
	obj, _ := v.(map[string]any)
	if o, ok := obj["outcome"].(string); ok {
		admitted = o != "rejected"
	}
	if n, ok := obj["normalized_time"].(json.Number); ok {
		t, err := n.Int64()
		if err != nil {
			return false, nil, err
		}
		normalized = t
	}
	return admitted, normalized, nil
}

// ---- the compact encoding of contributions

// EncodeContribution returns an effect's compact encoding (PROTOCOL §17.3),
// adding the dictionary keys and stored values it needs, and checks that it
// decodes to the effect byte for byte. rows and bytes are the dictionary and
// value rows it wrote.
func (a *AccountTx) EncodeContribution(effect string) (enc string, rows, bytes int, err error) {
	out, err := compactenc.Encode([]byte(effect), func(id string) (int64, error) {
		k, added, err := a.dictionaryKey(id)
		if added {
			rows, bytes = rows+1, bytes+len(id)
		}
		return k, err
	}, func(hash string, value []byte) error {
		n, err := a.storeValue(hash, value)
		if n > 0 {
			rows, bytes = rows+1, bytes+n
		}
		return err
	})
	if err != nil {
		return "", rows, bytes, err
	}
	back, err := decodeEffects(a.w.ctx, a.w.tx, a.id, []string{string(out)})
	if err != nil {
		return "", rows, bytes, err
	}
	if back[0] != effect {
		return "", rows, bytes, fmt.Errorf("storage: the compact encoding of a contribution does not decode to it")
	}
	return string(out), rows, bytes, nil
}

// EncodeBound is at most the rows and bytes encoding an effect writes: its
// own row, and a dictionary key for each distinct UUID and a stored value
// for each distinct observation value it names (which may exist already).
func EncodeBound(effect string) (rows, bytes int, err error) {
	ids, values := map[string]bool{}, map[string]bool{}
	size := 0
	_, err = compactenc.Encode([]byte(effect), func(id string) (int64, error) {
		if !ids[id] {
			ids[id] = true
			size += len(id)
		}
		return 1, nil
	}, func(hash string, value []byte) error {
		if !values[hash] {
			values[hash] = true
			size += len(value) + 64 // deflate's worst case for a small value
		}
		return nil
	})
	return 1 + len(ids) + len(values), len(effect) + size, err
}

// dictionaryKey returns a UUID's key in the account's ID dictionary,
// creating the next key when it has none (added).
func (a *AccountTx) dictionaryKey(id string) (k int64, added bool, err error) {
	err = a.w.tx.QueryRowContext(a.w.ctx, `SELECT key FROM id_keys WHERE account_id = ? AND id = ?`, a.id, id).Scan(&k)
	if err == nil {
		return k, false, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COALESCE(MAX(key), 0) + 1 FROM id_keys WHERE account_id = ?`, a.id).Scan(&k); err != nil {
		return 0, false, err
	}
	_, err = a.w.tx.ExecContext(a.w.ctx, `INSERT INTO id_keys (account_id, key, id) VALUES (?, ?, ?)`, a.id, k, id)
	return k, err == nil, err
}

// storeValue keeps an observation value once (deflated) and returns the
// bytes it wrote (0 when the value was stored already).
func (a *AccountTx) storeValue(hash string, value []byte) (int, error) {
	var n int
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT COUNT(*) FROM catalog_values WHERE account_id = ? AND hash = ?`, a.id, hash).Scan(&n); err != nil {
		return 0, err
	}
	if n > 0 {
		return 0, nil
	}
	d, err := compactenc.Deflate(value)
	if err != nil {
		return 0, err
	}
	if _, err := a.w.tx.ExecContext(a.w.ctx, `INSERT INTO catalog_values (account_id, hash, value) VALUES (?, ?, ?)`, a.id, hash, d); err != nil {
		return 0, err
	}
	return len(d) + len(hash), nil
}

// decodeEffects decodes compact encodings, looking their keys and values up
// in batches.
func decodeEffects(ctx context.Context, q queryer, account string, encoded []string) ([]string, error) {
	return decodeEffectsIn(ctx, q, "", account, encoded)
}

// decodeEffectsIn is decodeEffects with the dictionary and the stored values
// of the schema named ("arch." for a base store's archive, "" for the
// store's own).
func decodeEffectsIn(ctx context.Context, q queryer, schema, account string, encoded []string) ([]string, error) {
	keySet := map[int64]bool{}
	hashSet := map[string]bool{}
	for _, e := range encoded {
		keys, hashes, err := compactenc.References([]byte(e))
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			keySet[k] = true
		}
		for _, h := range hashes {
			hashSet[h] = true
		}
	}
	ids := make(map[int64]string, len(keySet))
	keys := make([]any, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	for len(keys) > 0 {
		n := min(len(keys), 500)
		rows, err := q.QueryContext(ctx, `SELECT key, id FROM `+schema+`id_keys WHERE account_id = ? AND key IN (?`+strings.Repeat(", ?", n-1)+`)`,
			append([]any{account}, keys[:n]...)...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k int64
			var id string
			if err := rows.Scan(&k, &id); err != nil {
				rows.Close()
				return nil, err
			}
			ids[k] = id
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		keys = keys[n:]
	}
	values := make(map[string][]byte, len(hashSet))
	hashes := make([]any, 0, len(hashSet))
	for h := range hashSet {
		hashes = append(hashes, h)
	}
	for len(hashes) > 0 {
		n := min(len(hashes), 500)
		rows, err := q.QueryContext(ctx, `SELECT hash, value FROM `+schema+`catalog_values WHERE account_id = ? AND hash IN (?`+strings.Repeat(", ?", n-1)+`)`,
			append([]any{account}, hashes[:n]...)...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var h string
			var d []byte
			if err := rows.Scan(&h, &d); err != nil {
				rows.Close()
				return nil, err
			}
			v, err := compactenc.Inflate(d)
			if err != nil {
				rows.Close()
				return nil, err
			}
			values[h] = v
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		hashes = hashes[n:]
	}
	out := make([]string, len(encoded))
	for i, e := range encoded {
		b, err := compactenc.Decode([]byte(e), func(k int64) (string, bool) { id, ok := ids[k]; return id, ok },
			func(h string) ([]byte, bool) { v, ok := values[h]; return v, ok })
		if err != nil {
			return nil, err
		}
		out[i] = string(b)
	}
	return out, nil
}

// decodeContributions replaces each compact effect of cs (encoding 1, by
// index in encodings) with the canonical JSON it stands for.
func decodeContributions(ctx context.Context, q queryer, account string, cs []ScopedContribution, encodings []int64) error {
	var idx []int
	var enc []string
	for i, e := range encodings {
		if e == 1 {
			idx = append(idx, i)
			enc = append(enc, cs[i].Effect)
		}
	}
	if len(enc) == 0 {
		return nil
	}
	dec, err := decodeEffects(ctx, q, account, enc)
	if err != nil {
		return err
	}
	for j, i := range idx {
		cs[i].Effect = dec[j]
		if decodeFault != nil {
			cs[i].Effect = decodeFault(dec[j])
		}
	}
	return nil
}
