package protocol

import (
	"encoding/hex"
	"errors"
	"slices"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The state snapshot (PROTOCOL §17.11): the account's records, its causal
// frontier in pages, its queue keys, the evidence after the recovery floor
// and the floor with the sync stamp; or, from a commit the device holds, a
// delta of what changed after it.

// Since names a commit a device holds: a state snapshot from it is served
// as a delta when the server can verify it.
type Since struct {
	Epoch, Seq int64
	Digest     []byte
}

// key is how a view's key names the request's since and keys.
func (s *Since) key() string {
	if s == nil {
		return ""
	}
	return hex.EncodeToString(s.Digest) + ":" + itoa(s.Epoch) + ":" + itoa(s.Seq)
}

func itoa(n int64) string {
	b, _ := contract.Canonical(n)
	return string(b)
}

// stateSource is what a state snapshot reads of an account.
type stateSource interface {
	EachRecord(groups []string, fn func(storage.RecordRow) error) error
	ChangedKeys(since int64) ([]storage.RecordKey, error)
	Record(entity, id, group string) (storage.RecordRow, error)
	Frontier() ([]string, error)
	QueueKeys() ([]storage.KeyWrite, error)
	// EvidenceItems emits, as snapshot items, the evidence published after
	// a position, by publication position, each accepted cut followed by its
	// coverage up to through.
	EvidenceItems(after [2]int64, through storage.Revision, emit func(map[string]any) error) error
}

// accountState is an account's state snapshot source in a read snapshot.
type accountState struct{ *storage.AccountReader }

// EvidenceItems emits the entries published after the position, each
// commit's followed by its seal (PROTOCOL §17.11), the seals of commits
// that published no entry included, and each accepted cut followed by its
// coverage (§17.12).
func (a accountState) EvidenceItems(after [2]int64, through storage.Revision, emit func(map[string]any) error) error {
	head, err := a.Head()
	if err != nil {
		return err
	}
	next := after[1] + 1
	seals := func(through int64) error {
		for ; next <= through; next++ {
			if err := emitSeal(a.AccountReader, next, emit); err != nil {
				return err
			}
		}
		return nil
	}
	if err := a.EachEvidence(after, func(e storage.EvidenceEntry) error {
		if err := seals(e.Seq - 1); err != nil {
			return err
		}
		if err := emitEvidence(e, emit); err != nil || !e.Cut {
			return err
		}
		return emitCutCoverage(a.AccountReader, e.ID, through, emit)
	}); err != nil {
		return err
	}
	return seals(head.Seq)
}

// emitCutCoverage writes an accepted cut's coverage item (PROTOCOL §17.12).
func emitCutCoverage(acct *storage.AccountReader, cut string, through storage.Revision, emit func(map[string]any) error) error {
	answer, ok, err := acct.CutCoverage(cut, through)
	if err != nil || !ok {
		return err
	}
	return emit(map[string]any{"cut_coverage": answer})
}

// cutThrough is a clear's or reset's answer's through (PROTOCOL §17.12):
// the greater of the floor the client last applied and the one the
// response carries.
func cutThrough(pruned *[2]int64, floor *[2]int64) storage.Revision {
	through := storage.Revision{Epoch: 1}
	for _, p := range []*[2]int64{pruned, floor} {
		if p == nil {
			continue
		}
		if r := (storage.Revision{Epoch: p[0], Seq: p[1]}); r.After(through) {
			through = r
		}
	}
	return through
}

// emitSeal writes commit seq's seal item, when the server keeps one.
func emitSeal(acct *storage.AccountReader, seq int64, emit func(map[string]any) error) error {
	item, ok, err := acct.SealItem(seq)
	if err != nil || !ok {
		return err
	}
	return emit(item)
}

// deltaServed decides a state snapshot's form (PROTOCOL §17.11): a delta
// when since is a commit of the current chain the server can verify, at
// or after the account's change-position start, with at most 20,000 keys
// listed; otherwise full.
func deltaServed(since *Since, keys int, onChain bool, changesFrom int64) bool {
	return since != nil && keys <= MaxSnapshotKeys && onChain && since.Seq >= changesFrom
}

// stateRequest is a state snapshot's content: its form, what it restricts
// and the floor it ends with.
type stateRequest struct {
	delta  bool
	since  int64               // a delta's since seq
	keys   []storage.RecordKey // the keys the device lists (a delta)
	groups []string            // an upgrade's field groups
	after  [2]int64            // the evidence is what was published after it
	// through is its cuts' answers' (the floor it carries).
	through storage.Revision
	floor   map[string]any
	issued  *storage.IssuedStamp // the floor's stamp, recorded when its last page is served
}

// emitState writes a state snapshot's items in PROTOCOL §17.11's order.
func emitState(src stateSource, req stateRequest, emit func(map[string]any) error) error {
	if req.delta {
		changed, err := src.ChangedKeys(req.since)
		if err != nil {
			return err
		}
		for _, k := range storage.MergeKeys(changed, req.keys) {
			rec, err := src.Record(k.Entity, k.EntityID, k.FieldGroup)
			switch {
			case errors.Is(err, storage.ErrNotFound):
				err = emit(map[string]any{"record_removed": map[string]any{"entity": k.Entity, "id": k.EntityID, "field_group": k.FieldGroup}})
			case err == nil:
				err = emitRecord(rec, emit)
			}
			if err != nil {
				return err
			}
		}
	} else if err := src.EachRecord(req.groups, func(r storage.RecordRow) error { return emitRecord(r, emit) }); err != nil {
		return err
	}
	frontier, err := src.Frontier()
	if err != nil {
		return err
	}
	slices.Sort(frontier)
	for len(frontier) > 0 {
		n := min(len(frontier), MaxFrontierPage)
		page := make([]any, n)
		for i, id := range frontier[:n] {
			page[i] = id
		}
		if err := emit(map[string]any{"frontier": page}); err != nil {
			return err
		}
		frontier = frontier[n:]
	}
	keys, err := src.QueueKeys()
	if err != nil {
		return err
	}
	items := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		generation, episode, ok := parseEpisodeScope(k.Scope)
		if !ok {
			return errors.New("protocol: a queue key's scope is not an episode's")
		}
		items = append(items, map[string]any{"episode_id": episode, "generation_id": generation, "key": k.Key, "position_id": k.PositionID,
			"layout": k.Node, "rank": []any{k.Epoch, k.Seq, k.Index}})
	}
	slices.SortFunc(items, func(x, y map[string]any) int {
		return strings.Compare(x["episode_id"].(string)+"\x00"+x["generation_id"].(string), y["episode_id"].(string)+"\x00"+y["generation_id"].(string))
	})
	for _, q := range items {
		if err := emit(map[string]any{"queue_key": q}); err != nil {
			return err
		}
	}
	if err := src.EvidenceItems(req.after, req.through, emit); err != nil {
		return err
	}
	return emit(map[string]any{"floor": req.floor})
}

func emitRecord(r storage.RecordRow, emit func(map[string]any) error) error {
	value, err := contract.DecodeJSON([]byte(r.Value))
	if err != nil {
		return err
	}
	prov, err := contract.DecodeJSON([]byte(r.Provenance))
	if err != nil {
		return err
	}
	return emit(map[string]any{"record": map[string]any{"entity": r.Entity, "id": r.EntityID, "field_group": r.FieldGroup, "value": value,
		"provenance": prov}})
}

// emitEvidence writes an archive entry as a snapshot item: a decision, or
// a fact with its receipt followed by the superseded receipts kept beside
// it.
func emitEvidence(e storage.EvidenceEntry, emit func(map[string]any) error) error {
	if e.Kind == "decision" {
		d, err := contract.DecodeJSON(e.Body)
		if err != nil {
			return err
		}
		return emit(map[string]any{"decision": d})
	}
	for _, r := range append([][]byte{e.Receipt}, e.Superseded...) {
		if err := emitAccepted(e.Body, r, emit); err != nil {
			return err
		}
	}
	return nil
}

// parseEpisodeScope is EpisodeScope's inverse: a generation ID has a fixed
// length ("g1:" and 64 hex digits).
func parseEpisodeScope(scope string) (generation, episode string, ok bool) {
	rest, ok := strings.CutPrefix(scope, "episode:")
	const genLen = len("g1:") + 64
	if !ok || len(rest) < genLen+2 || rest[genLen] != ':' {
		return "", "", false
	}
	return rest[:genLen], rest[genLen+1:], true
}

// stateFor decides a state snapshot's content at the account's head: its
// form, the evidence's start (the later of F and a delta's since) and the
// floor, whose stamp it issues at the head (PROTOCOL §17.8, §17.11).
func stateFor(acct *storage.AccountReader, key storage.ReceiptKey, req SnapshotRequest, head storage.Head, now int64) (stateRequest, error) {
	cs, compacted, err := acct.CompactionState()
	if err != nil {
		return stateRequest{}, err
	}
	out := stateRequest{keys: req.Keys, groups: req.FieldGroups}
	if compacted {
		out.after = cs.F
	}
	if req.Since != nil {
		onChain, err := acct.OnChain(req.Since.Epoch, req.Since.Seq, req.Since.Digest, out.after)
		if err != nil {
			return stateRequest{}, err
		}
		changesFrom, err := acct.ChangesFrom()
		if err != nil {
			return stateRequest{}, err
		}
		if out.delta = deltaServed(req.Since, len(req.Keys), onChain, changesFrom); out.delta {
			// since is the commit itself, its own epoch verified: the
			// evidence starts after the later of it and F.
			out.since = req.Since.Seq
			if s := [2]int64{req.Since.Epoch, req.Since.Seq}; s[0] > out.after[0] || s[0] == out.after[0] && s[1] > out.after[1] {
				out.after = s
			}
		}
	}
	if !out.delta {
		out.keys = nil
	}
	stamp, floor, issued, err := issueAt(acct, key, req.AccountID, head, now)
	if err != nil {
		return stateRequest{}, err
	}
	out.floor, out.issued = map[string]any{"sync_stamp": stamp}, issued
	for k, v := range floor {
		out.floor[k] = v
	}
	out.through = cutThrough(nil, nil)
	if compacted {
		out.through = cutThrough(nil, &cs.F)
	}
	return out, nil
}
