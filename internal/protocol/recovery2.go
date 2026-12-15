package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Recovery in protocol 2 (PROTOCOL §17.14): the fork answer, the inventory's
// per-entry answers and its preview, the seal and superseded-receipt
// uploads, when the account's one derivation starts, the catch-up's busy
// answer while it runs, and finish's report.

// ---- the fork

// MaxForkChain bounds a recovery snapshot request's chain (PROTOCOL §17.14).
const MaxForkChain = 64

// ChainCommit is one commit of a recovery snapshot request's chain: a
// commit the device holds, by its seq and digest.
type ChainCommit struct {
	Seq    int64
	Digest []byte
}

// Fork is the commit a recovering device's records fork from the
// server's: its catch-up is a delta state snapshot from it.
type Fork struct {
	Epoch, Seq int64
	Digest     []byte
}

// prefixOf is a recovery snapshot's first answer (PROTOCOL §6.11, §17.14,
// "The fork"), without building any view: "cursor" when the device's
// cursor commit is on the account's current chain; in protocol 2 otherwise
// "fork" at the latest other commit its chain lists on the current chain
// at or after the recovery floor F (only commits whose headers the server
// keeps, in the log or below its floor in the commit index, can be
// verified); else "full".
func prefixOf(acct *storage.AccountTx, head storage.Head, cursor contract.Cursor, chain []ChainCommit, version int) (string, Fork, error) {
	if cursor.Seq <= head.Seq {
		if d, err := acct.CommitDigest(cursor.Seq); err == nil && bytesEqual(d, cursor.Digest) {
			return "cursor", Fork{}, nil
		}
	}
	if version < Version2 {
		return "full", Fork{}, nil
	}
	cs, _, err := acct.CompactionState()
	if err != nil {
		return "", Fork{}, err
	}
	f := storage.Revision{Epoch: cs.F[0], Seq: cs.F[1]}
	var best Fork
	for _, c := range chain {
		if c.Seq <= best.Seq || c.Seq > head.Seq {
			continue
		}
		h, ok, err := acct.CommitHeader(c.Seq)
		if err != nil {
			return "", Fork{}, err
		}
		if ok && bytesEqual(h.Digest, c.Digest) && !f.After(storage.Revision{Epoch: h.Epoch, Seq: c.Seq}) {
			best = Fork{Epoch: h.Epoch, Seq: c.Seq, Digest: h.Digest}
		}
	}
	if best.Seq == 0 {
		return "full", Fork{}, nil
	}
	return "fork", best, nil
}

// ---- the inventory and its preview

// entryAnswer is what the archive holds of an inventory entry and whether
// the floor guard would refuse its upload (PROTOCOL §17.14): archive is
// "unknown", "admitted" or "rejected" (a fact of the same content, by its
// current receipt's outcome), "held" (a decision) or "conflict"; held says
// the archive holds this very receipt (its current one, or kept as
// superseded); have says the upload is not needed (held, or an earlier
// receipt is); floor is the guard's reason ("" when it would join).
type entryAnswer struct {
	archive    string
	held, have bool
	floor      string
}

// answerEntry evaluates one inventory entry against the archive (the
// joiner's floor guard decides before_floor), or, with kept, an uploaded
// superseded receipt at the entry's position, which is kept beside the
// fact whatever its outcome. It reads metadata only, so it answers the
// same whether or not bodies at or before F are kept.
func (j *joiner) answerEntry(e InventoryEntry, kept *Receipt) (entryAnswer, error) {
	acct := j.acct
	if e.Kind == "decision" {
		if _, err := acct.Fact(e.ID); err == nil {
			return entryAnswer{archive: "conflict"}, nil
		} else if !errors.Is(err, storage.ErrNotFound) {
			return entryAnswer{}, err
		}
		d, err := acct.ArchivedDecision(e.ID)
		switch {
		case errors.Is(err, storage.ErrNotFound):
			// Guard (a) by its rank; guard (c) needs its subject, which an
			// inventory entry does not name: the upload answers it.
			if j.atOrBeforeFloor(storage.Revision{Epoch: e.Rank[0], Seq: e.Rank[1]}) {
				return entryAnswer{archive: "unknown", floor: "floor"}, nil
			}
			return entryAnswer{archive: "unknown"}, nil
		case err != nil:
			return entryAnswer{}, err
		case d.Epoch != e.Rank[0] || d.Seq != e.Rank[1]:
			return entryAnswer{archive: "conflict"}, nil
		}
		return entryAnswer{archive: "held", held: true, have: true}, nil
	}
	if _, err := acct.ArchivedDecision(e.ID); err == nil {
		return entryAnswer{archive: "conflict"}, nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		return entryAnswer{}, err
	}
	r := Receipt{Epoch: e.Position[0], Seq: e.Position[1], Index: e.Position[2]}
	if kept != nil {
		r.Outcome = kept.Outcome
	}
	f, err := acct.Fact(e.ID)
	if errors.Is(err, storage.ErrNotFound) {
		if j.refusesReceipt(nil, r, false) {
			return entryAnswer{archive: "unknown", floor: "floor"}, nil
		}
		return entryAnswer{archive: "unknown"}, nil
	} else if err != nil {
		return entryAnswer{}, err
	}
	if f.ContentHash != e.ContentHash {
		return entryAnswer{archive: "conflict"}, nil
	}
	out := entryAnswer{archive: "admitted"}
	if f.Outcome == "rejected" {
		out.archive = "rejected"
	}
	if f.Epoch == r.Epoch && f.Seq == r.Seq && f.ReceiptIndex == r.Index {
		out.held, out.have = true, true
		return out, nil
	}
	if sup, err := acct.SupersededReceipt(e.ID, r.Epoch, r.Seq, r.Index); err != nil {
		return entryAnswer{}, err
	} else if sup {
		out.held, out.have = true, true
		return out, nil
	}
	if j.refusesReceipt(&f, r, kept != nil) {
		out.floor = "floor"
	}
	// A later receipt is kept or known by the upload, never needed; an
	// earlier one replaces the held one (PROTOCOL §6.11).
	out.have = !positionLess(r, f)
	return out, nil
}

// inventoryStatus is an entry's inventory answer: have, need, conflict, or
// (protocol 2) before_floor for one the upload would refuse.
func (a entryAnswer) inventoryStatus(version int) string {
	switch {
	case a.archive == "conflict":
		return "conflict"
	case a.have:
		return "have"
	case a.floor != "" && version >= Version2:
		return "before_floor"
	}
	return "need"
}

// PreviewResult is one entry's answer to an inventory preview (PROTOCOL
// §17.14): what the archive holds under its ID, and whether the floor
// guard would refuse its upload.
type PreviewResult struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Archive     string `json:"archive"`
	BeforeFloor bool   `json:"before_floor"`
	Reason      string `json:"reason,omitempty"`
}

// errPreviewed rolls back a preview's transaction: it joins and records
// nothing.
var errPreviewed = errors.New("protocol: the preview changes nothing")

// RecoveryPreview answers an inventory preview (PROTOCOL §17.14): read-only,
// with or without a recovery, open, closed or none; it joins and records
// nothing.
func (s *Service) RecoveryPreview(ctx context.Context, accountID, installID string, entries []InventoryEntry, authorize Authorize) ([]PreviewResult, error) {
	out := make([]PreviewResult, len(entries))
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		if err := authorized(tx, authorize, installID); err != nil {
			return err
		}
		j, err := s.guardJoiner(tx, accountID, installID)
		if err != nil {
			return err
		}
		for i, e := range entries {
			a, err := j.answerEntry(e, nil)
			if err != nil {
				return err
			}
			out[i] = PreviewResult{Kind: e.Kind, ID: e.ID, Archive: a.archive, BeforeFloor: a.floor != "" && !a.have && a.archive != "conflict",
				Reason: a.floor}
			if !out[i].BeforeFloor {
				out[i].Reason = ""
			}
		}
		return errPreviewed
	})
	if errors.Is(err, errPreviewed) {
		err = nil
	}
	return out, err
}

// guardJoiner is a joiner that only reads: the account's floor guard, for
// an inventory.
func (s *Service) guardJoiner(tx *storage.WriteTx, accountID, installID string) (*joiner, error) {
	acct := tx.Account(accountID)
	floor, err := guardFloor(s.Store, acct)
	if err != nil {
		return nil, err
	}
	return &joiner{s: s, tx: tx, acct: acct, accountID: accountID, installID: installID, floor: floor}, nil
}

// guardFloor is the recovery floor the floor guard checks (PROTOCOL
// §17.13): only on a compacted account (§17.1: from its first compaction's
// run record), whose history at or before F is gone: the replay base's F
// when its file is there, else the head (PROTOCOL §17.14, "A derivation
// that cannot go ahead": every entry is refused as if F were at its head).
// An account not compacted refuses nothing: its derivation starts before
// what it joins (derivation.checkpoint).
func guardFloor(store *storage.Store, acct *storage.AccountTx) (*storage.BaseState, error) {
	if _, compacted, err := acct.CompactionState(); err != nil || !compacted {
		return nil, err
	}
	floor, based, err := acct.BaseState()
	if err != nil {
		return nil, err
	}
	if based && store.HasBaseFile(acct.AccountID(), floor.LogID) {
		return &floor, nil
	}
	return &storage.BaseState{At: storage.Revision{Epoch: math.MaxInt64, Seq: math.MaxInt64}}, nil
}

// ---- seals and superseded receipts

var sealMembers = map[string]bool{"account_id": true, "log_id": true, "epoch": true, "seq": true, "time": true, "digest": true,
	"prev_digest": true, "members_digest": true, "member_count": true, "key_id": true, "mac": true, "members": true}

// parseSeal reads an uploaded {seal: {…, members}} (false: malformed).
func parseSeal(m map[string]any) (storage.Seal, []storage.SealMember, bool) {
	for k := range m {
		if !sealMembers[k] {
			return storage.Seal{}, nil, false
		}
	}
	var s storage.Seal
	var ok [6]bool
	s.AccountID, ok[0] = m["account_id"].(string)
	s.LogID, ok[1] = m["log_id"].(string)
	s.Digest, ok[2] = m["digest"].(string)
	s.PrevDigest, ok[3] = m["prev_digest"].(string)
	s.MembersDigest, ok[4] = m["members_digest"].(string)
	s.KeyID, ok[5] = m["key_id"].(string)
	var nums [4]bool
	s.Epoch, nums[0] = integer(m["epoch"])
	s.Seq, nums[1] = integer(m["seq"])
	s.Time, nums[2] = integer(m["time"])
	s.MemberCount, nums[3] = integer(m["member_count"])
	s.MAC, _ = m["mac"].(string)
	for _, b := range append(ok[:], nums[:]...) {
		if !b {
			return storage.Seal{}, nil, false
		}
	}
	list, isList := m["members"].([]any)
	if !isList || s.Seq < 1 || s.Epoch < 1 {
		return storage.Seal{}, nil, false
	}
	members := make([]storage.SealMember, 0, len(list))
	for _, x := range list {
		e, _ := x.(map[string]any)
		kind, ok1 := e["kind"].(string)
		id, ok2 := e["id"].(string)
		version, ok3 := e["version"].(string)
		if len(e) != 3 || !ok1 || !ok2 || !ok3 {
			return storage.Seal{}, nil, false
		}
		members = append(members, storage.SealMember{Kind: kind, ID: id, Version: version})
	}
	return s, members, true
}

// joinSeal keeps an uploaded seal in the evidence store (PROTOCOL §17.14):
// joined, known, or invalid_receipt when its MAC or members do not verify.
// It changes nothing derived.
func (j *joiner) joinSeal(m map[string]any) RecoveryResult {
	digest, _ := m["digest"].(string)
	res := RecoveryResult{Kind: "seal", ID: digest}
	s, members, ok := parseSeal(m)
	if !ok {
		res.Status = "invalid"
		return res
	}
	status, err := j.acct.StoreSeal(s, members)
	switch {
	case errors.Is(err, storage.ErrSealInvalid):
		res.Status = "invalid_receipt"
	case err != nil:
		j.fail(err)
	default:
		res.Status = status
	}
	return res
}

// joinSuperseded keeps a superseded receipt version of an archived fact
// (PROTOCOL §17.14, "Upload"): its MAC verified, its fact archived (held
// for a derivation counts) or dependency_missing, the floor guard's (b)
// when the fact's current receipt is at or before F; known when the
// archive holds the version (the fact's current receipt included). A
// version that changes what the fact's receipts admit (an admitting receipt
// of a fact no receipt admitted), or of a fact held for the pending
// derivation, joins as a recovered entry and is derived; any other only
// completes seal membership: it is kept at once, and nothing derives.
func (j *joiner) joinSuperseded(raw map[string]any) RecoveryResult {
	id, _ := raw["op_id"].(string)
	res := RecoveryResult{Kind: "superseded", ID: id}
	r, status := j.verifyReceipt(raw)
	if status != "" {
		res.Status = status
		return res
	}
	// Answered as the inventory answers it: known when held, then the floor
	// guard, over both the fact's and this receipt's positions.
	a, err := j.answerEntry(InventoryEntry{Kind: "fact", ID: id, ContentHash: r.ContentHash, Position: [3]int64{r.Epoch, r.Seq, r.Index}}, &r)
	switch {
	case err != nil:
		j.fail(err)
		return res
	case a.archive == "unknown":
		res.Status, res.Missing = "dependency_missing", []string{id}
		return res
	case a.archive == "conflict":
		res.Status = "invalid_receipt" // a receipt of another content, or a decision's ID
		return res
	case a.held:
		res.Status = "known"
		return res
	case a.floor != "":
		res.Status, res.Reason = "before_floor", a.floor
		return res
	}
	acct := j.acct
	known, err := acct.Fact(id)
	if err != nil {
		j.fail(err)
		return res
	}
	node, err := acct.AdmittedByReceipts(id)
	if err != nil {
		j.fail(err)
		return res
	}
	held, err := acct.HeldFact(id)
	if err != nil {
		j.fail(err)
		return res
	}
	// Kept beside the archive as it is, not held, unless it changes what
	// is derived: then it joins as a recovered entry.
	direct := !held && (node || r.Outcome == "rejected")
	if direct {
		acct.StopHolding()
	}
	kept, _, err := acct.KeepSuperseded(id, r.Epoch, r.Seq, r.Index, mustCanonical(raw), [2]int64{j.rev.Epoch, j.rev.Seq}, j.now)
	if direct {
		if herr := acct.HoldJoins(); err == nil {
			err = herr
		}
	}
	if err != nil {
		j.fail(err)
		return res
	}
	if !kept {
		res.Status = "known" // held already, the fact's own receipt included
		return res
	}
	if !direct {
		fact, err := contract.DecodeJSON(known.Fact)
		if err != nil {
			j.fail(err)
			return res
		}
		j.changed = true
		j.accepted = append(j.accepted, map[string]any{"fact": fact, "receipt": raw})
	}
	res.Status = "joined"
	return res
}

// ---- when the derivation starts

// RecoveryDerivationFallback is how long after a protocol-2 upload that
// left the account's derivation pending without final it starts anyway (a
// device that went away; PROTOCOL §17.14).
const RecoveryDerivationFallback = 60 * time.Second

// startDerivation starts the account's pending derivation through its one
// runner (retryDerivations): at once (an upload with final, a finish), or
// RecoveryDerivationFallback after the last upload without final, unless
// something starts it sooner. Nothing runs when none is pending.
func (s *Service) startDerivation(accountID string, now bool) {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	if t := reg.fallback[accountID]; t != nil {
		t.Stop()
		delete(reg.fallback, accountID)
	}
	if now {
		reg.mu.Unlock()
		s.retryDerivations(accountID)
		return
	}
	wait := reg.fallbackAfter
	if wait <= 0 {
		wait = RecoveryDerivationFallback
	}
	var t *time.Timer
	t = time.AfterFunc(wait, func() {
		reg.mu.Lock()
		if reg.fallback[accountID] == t {
			delete(reg.fallback, accountID)
		}
		stopped := reg.ctx.Err() != nil
		reg.mu.Unlock()
		if !stopped {
			s.retryDerivations(accountID)
		}
	})
	reg.fallback[accountID] = t
	reg.mu.Unlock()
}

// SetDerivationFallbackForTest sets how long a pending protocol-2
// derivation waits for final (zero: RecoveryDerivationFallback).
func (s *Service) SetDerivationFallbackForTest(d time.Duration) {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	reg.fallbackAfter = d
}

// derivationProgress is a running derivation's progress: the archive
// entries its replay has to place after its checkpoint, and those placed.
type derivationProgress struct{ done, total atomic.Int64 }

// running reports the account's running derivation's progress (nil: none
// runs).
func (r *recoveryJobs) running(accountID string) *derivationProgress {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deriving[accountID]
}

// catchUpRetry is when a device whose derivation is pending or running
// asks again.
const catchUpRetry = 5 * time.Second

// catchUpBusy answers a protocol-2 catch-up (a pull or a state snapshot) of
// an installation whose open recovery joined entries while the account's
// derivation is pending or running (PROTOCOL §17.10, §17.11): 503
// server_busy at once with its progress, so the device keeps its base until
// the derivation has published its recovered changes. A device whose
// recovery joined nothing is served.
func (s *Service) catchUpBusy(acct *storage.AccountReader, accountID, installID string) error {
	_, pending, err := acct.PendingDerivation()
	if err != nil || !pending {
		return err
	}
	if joined, err := acct.RecoveryJoined(installID); err != nil || !joined {
		return err
	}
	state, done, total := "pending", int64(0), int64(0)
	if p := s.recoveryJobs().running(accountID); p != nil {
		state, done, total = "running", p.done.Load(), p.total.Load()
	}
	return &Error{Status: 503, Code: "server_busy", Message: "This library's recovered changes are being derived; ask again shortly.",
		RetryAfter: catchUpRetry, Extra: map[string]any{"derivation": map[string]any{"state": state, "done": done, "total": total}}}
}

// ---- finish's report

// recoveryReport is finish's report (PROTOCOL §17.14, "The report"): the
// seal checker's over everything recovery has joined, for the account's
// latest restore, with when the restored
// backup was taken (its record, or the restored head's commit time). Nil
// when the account was never restored.
func recoveryReport(tx *storage.WriteTx, acct *storage.AccountTx, accountID string, now int64) (map[string]any, error) {
	p, ok, err := tx.Reader().RecoveryPeriod(accountID, now)
	if err != nil || !ok {
		return nil, err
	}
	// What recovery has joined counts as held, published or still held
	// for the pending derivation.
	if err := acct.HoldJoins(); err != nil {
		return nil, err
	}
	rep, err := acct.SealReport(p.HB)
	acct.StopHolding()
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(rep)
	if err != nil {
		return nil, err
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		return nil, err
	}
	out := v.(map[string]any)
	taken := p.BackupTime
	if taken == 0 {
		if h, ok, err := acct.CommitHeader(p.HB.Seq); err != nil {
			return nil, err
		} else if ok {
			taken = h.Time
		}
	}
	out["backup_time"] = taken
	return out, nil
}
