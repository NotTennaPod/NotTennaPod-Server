package storage

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync/atomic"
)

// A recovery's replay (protocol.rebuilder) holds back an entry whose causal
// past is not derived yet, and at its end joins anyway the facts still held
// back (PROTOCOL §6.11). An entry held back for good is a registration whose
// effective resolution names a podcast or a generation the archive does not
// create, or a fact that depends on an entry the archive does not hold: one a
// superseded provisional receipt admitted (a node without effects, whose
// dependencies its promotion did not require), or an admitted one whose
// receipt replaced another (an archive whose replacement did not require
// them). Every other dependency an archived fact names was held when it was
// archived (pushes and recovery joins refuse others, an admitting
// replacement too), so it is a node once the replay ends; an entry
// waiting on a held-back fact runs once that fact is joined; a decision
// never ends held back.
//
// Such an entry takes effect in a longer archive's replay as soon as what it
// waits for exists, with everything that depends on it: a derived state
// holding one is not the replay any longer archive passes through. The
// held-back index says what an account's entries wait for, so that what
// creates it (a push) derives the account again.

// This index is the record PROTOCOL §17.14 calls joined_anyway: the
// entries the last derivation's end pass joined although their causal past
// never completed, and what each waits for. It is read from the archive and
// the derived state (a function of them, so a backup and its restore carry
// it), kept in memory, and noted again by every recovery-mode derivation
// and at startup; a push that archives, creates or opens what one waits for
// starts one derivation.

// HeldBack is what an account's entries held back for good wait for.
type HeldBack struct {
	Podcasts    map[string]bool // podcasts a held-back registration's resolution names
	Generations map[string]bool // generations a held-back registration's resolution joins
	Facts       map[string]bool // entries a held-back fact depends on
}

// Empty reports whether nothing is held back.
func (h HeldBack) Empty() bool {
	return len(h.Podcasts) == 0 && len(h.Generations) == 0 && len(h.Facts) == 0
}

func addTo(set *map[string]bool, id string) {
	if *set == nil {
		*set = map[string]bool{}
	}
	(*set)[id] = true
}

// heldBackComputations counts the index's computations from the database
// (tests: a routine push makes none).
var heldBackComputations atomic.Int64

// HeldBackComputations is how many times an account's held-back index was
// read from the database since the process started.
func HeldBackComputations() int64 { return heldBackComputations.Load() }

// heldBack reads the account's held-back index from its archive and derived
// state, as the replay's readiness check (protocol.rebuilder.ready) finds
// it at the end of a replay. It reads the account's resolutions (its
// subscriptions) and promoted facts, not its episodes.
func (a *AccountTx) heldBack() (HeldBack, error) {
	heldBackComputations.Add(1)
	var h HeldBack
	promoted, err := a.ProvisionallyAdmitted()
	if err != nil {
		return h, err
	}
	// Registrations: the effective resolution (the smallest rank) of each
	// admitted or promoted subscribe and preview; a fact archived as rejected
	// and not promoted is ready at once and contributes nothing.
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT d.subject, d.decision, f.outcome FROM decisions d
		JOIN facts f ON f.account_id = d.account_id AND f.op_id = d.subject
		WHERE d.account_id = ? AND d.decision_type = 'podcast.resolution' AND f.type IN ('podcast.subscribe', 'podcast.register_preview')
		ORDER BY d.subject, d.epoch, d.seq, d.decision_id`, a.id)
	if err != nil {
		return h, err
	}
	type need struct{ podcast, generation string }
	var needs []need
	first, last := true, ""
	for rows.Next() {
		var subject, outcome string
		var body []byte
		if err := rows.Scan(&subject, &body, &outcome); err != nil {
			rows.Close()
			return h, err
		}
		if !first && subject == last {
			continue // a competitor ranked after the effective one
		}
		first, last = false, subject
		if _, ok := promoted[subject]; outcome == "rejected" && !ok {
			continue
		}
		var d struct {
			Result map[string]any `json:"result"`
		}
		_ = json.Unmarshal(body, &d) // as the replay reads it: a field it cannot read is ""
		mode, _ := d.Result["mode"].(string)
		if mode == "created" {
			continue
		}
		n := need{}
		n.podcast, _ = d.Result["podcast_id"].(string)
		if g, _ := d.Result["generation_id"].(string); mode == "joined" {
			n.generation = g
		}
		needs = append(needs, n)
	}
	if err := rows.Close(); err != nil {
		return h, err
	}
	if err := rows.Err(); err != nil {
		return h, err
	}
	for _, n := range needs {
		exists, err := a.PodcastExists(n.podcast)
		if err != nil {
			return h, err
		}
		missing := !exists
		if !missing && n.generation != "" {
			if _, err := a.Generation(n.generation); errors.Is(err, ErrNotFound) {
				missing = true
			} else if err != nil {
				return h, err
			}
		}
		if missing {
			// Both are named: the registration waits for whichever is
			// missing, and what creates one may create the other.
			addTo(&h.Podcasts, n.podcast)
			if n.generation != "" {
				addTo(&h.Generations, n.generation)
			}
		}
	}
	// Promoted facts, and admitted facts whose receipt replaced another: each
	// dependency is a node, or an archived rejected fact whose frontier is
	// nodes.
	replaced, err := queryStrings(a.w.ctx, a.w.tx, `SELECT DISTINCT f.op_id FROM facts f
		JOIN superseded_receipts s ON s.account_id = f.account_id AND s.op_id = f.op_id
		WHERE f.account_id = ? AND f.outcome != 'rejected' ORDER BY 1`, a.id)
	if err != nil {
		return h, err
	}
	check := slices.Sorted(maps.Keys(promoted))
	for _, op := range append(check, replaced...) {
		row, err := a.Fact(op)
		if err != nil {
			return h, err
		}
		var f struct {
			Dependencies []any `json:"dependencies"`
		}
		if json.Unmarshal(row.Fact, &f) != nil {
			continue // the replay treats an unreadable fact as ready
		}
		for _, x := range f.Dependencies {
			d, _ := x.(string)
			waits, err := a.waitsOn(d)
			if err != nil {
				return h, err
			}
			for _, id := range waits {
				addTo(&h.Facts, id)
			}
		}
	}
	return h, nil
}

// waitsOn returns what a dependency still waits for at the end of a replay:
// nothing when it is a node or an archived rejected fact whose frontier is
// nodes; itself when the archive does not hold it or holds it admitted but
// not derived; the frontier's members that are not nodes otherwise.
func (a *AccountTx) waitsOn(id string) ([]string, error) {
	node, err := a.isNode(id)
	if err != nil || node {
		return nil, err
	}
	dep, err := a.Fact(id)
	if errors.Is(err, ErrNotFound) {
		return []string{id}, nil
	} else if err != nil {
		return nil, err
	}
	if dep.Outcome != "rejected" {
		return []string{id}, nil
	}
	var frontier []string
	if err := json.Unmarshal([]byte(dep.Frontier), &frontier); err != nil {
		return nil, err
	}
	var out []string
	for _, f := range frontier {
		if node, err := a.isNode(f); err != nil {
			return nil, err
		} else if !node {
			out = append(out, f)
		}
	}
	return out, nil
}

func (a *AccountTx) isNode(id string) (bool, error) {
	if _, err := a.NodeTime(id); errors.Is(err, ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return true, nil
}

// NoteHeldBack reads the account's held-back index and keeps it in the
// store's memory, from this transaction's commit on (a rollback restores
// the one kept before). Every derivation of an account in recovery mode
// notes it, and so does startup: what a push may create is then checked
// against it without reading anything (HeldBackKept).
func (a *AccountTx) NoteHeldBack() error {
	h, err := a.heldBack()
	if err != nil {
		return err
	}
	a.w.keepHeldBack(a.id, h)
	return nil
}

// HeldBackKept returns the account's kept held-back index (ok is false when
// nothing is held back). It reads nothing.
func (a *AccountTx) HeldBackKept() (HeldBack, bool) {
	v, ok := a.w.store.heldBack.Load(a.id)
	if !ok {
		return HeldBack{}, false
	}
	h := v.(HeldBack)
	return HeldBack{Podcasts: maps.Clone(h.Podcasts), Generations: maps.Clone(h.Generations), Facts: maps.Clone(h.Facts)}, true
}

// keepHeldBack keeps an account's index (none when empty); a rollback of
// the transaction restores the previous one. Only write transactions read
// or change it, one at a time, so none sees another's uncommitted index.
func (w *WriteTx) keepHeldBack(account string, h HeldBack) {
	old, had := w.store.heldBack.Load(account)
	if h.Empty() {
		w.store.heldBack.Delete(account)
	} else {
		w.store.heldBack.Store(account, h)
	}
	w.undo = append(w.undo, func() {
		if had {
			w.store.heldBack.Store(account, old)
		} else {
			w.store.heldBack.Delete(account)
		}
	})
}

// noteHeldBackAll keeps the index of every account a recovery ever ran for
// (startup: only a recovery's replay holds anything back).
func (w *WriteTx) noteHeldBackAll() error {
	// A database whose schema predates recovery (an older schema a test
	// opens) holds nothing back.
	if ok, err := hasTable(w.ctx, w.tx, "superseded_receipts"); err != nil || !ok {
		return err
	}
	accounts, err := queryStrings(w.ctx, w.tx, `SELECT account_id FROM recoveries UNION SELECT account_id FROM superseded_receipts ORDER BY 1`)
	if err != nil {
		return err
	}
	for _, id := range accounts {
		if err := w.Account(id).NoteHeldBack(); err != nil {
			return err
		}
	}
	return nil
}

// CreatedPodcasts and CreatedGenerations return the podcasts and
// generations this transaction created for the account, in order.
func (a *AccountTx) CreatedPodcasts() []string    { return a.createdPodcasts }
func (a *AccountTx) CreatedGenerations() []string { return a.createdGenerations }
