package protocol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The replay base at F (PROTOCOL §17.13).
//
// A base is the recovery-mode replay's state after every entry with receipt
// position at or before F, before the end of the archive: its derived
// tables, the entries it still holds for their causal past, the decisions
// after F that entries before it made effective, and its read set. It is
// built and moved forward by the full replay's own code (rebuilder) over
// the same entries in the same order, in a base store whose archive is the
// main file, read by key through recording accessors only: a fence makes
// every other archive read fail (storage.ErrBaseArchiveRead), and a read of
// a fact beyond the target F by an entry that runs fails the base too
// (errPrefixReadsSuffix). A recovery that joins nothing at or before F
// derives from the base (rebuildFromBase): the base's derived state is
// loaded and only the entries after F are replayed, then the same end of
// the archive runs. The floor guard (floorGuard, recovery.go) refuses the
// joins that would make that differ from a full replay.

// BaseReport describes a base build or advance.
type BaseReport struct {
	From, To storage.Revision
	Entries  int // entries the replay walked
	Waiting  int // entries the base holds
	Reads    int // read-set rows
	Consumed int // consumed marks
	Duration time.Duration
	// HeldBy is the entry that held F back before the position asked for
	// (To is then earlier): it ran reading that a registration's resolution
	// or alias does not exist ("" when none did).
	HeldBy string
	Has    bool // the account had a base before
}

// Errors from AdvanceBase.
var (
	// ErrBaseFrozen: a recovery of the account is open or a derivation is
	// pending (PROTOCOL §17.6): F is frozen.
	ErrBaseFrozen = errors.New("protocol: the recovery floor is frozen")
	// ErrFloorBack: F never moves back (PROTOCOL §17.6).
	ErrFloorBack = errors.New("protocol: the recovery floor never moves back")
	// ErrNotACommit: F is a commit boundary on the account's chain, at or
	// before its head.
	ErrNotACommit = errors.New("protocol: the recovery floor is not a commit of the account's chain")
	// ErrBaseDrew: a replay base would hold a server choice drawn without a
	// recorded one, which a later replay would draw differently.
	ErrBaseDrew = errors.New("protocol: the replay drew a server choice the archive does not record")
	// ErrBaseChanged: what the advance began from changed before it was
	// recorded (an import replaced the library, a recovery opened, the
	// position left the chain); the base is dropped (PROTOCOL §17.13 step 1).
	ErrBaseChanged = errors.New("protocol: the replay base changed while it moved forward")
)

// unresolvedError: an entry at or before the asked-for F ran reading that a
// registration's resolution or alias does not exist (baseRecording
// .unresolvedRead); at is the commit the walk was at.
type unresolvedError struct {
	reader string
	at     storage.Revision
}

func (e *unresolvedError) Error() string {
	return fmt.Sprintf("protocol: entry %s ran at %d:%d without a recorded resolution", e.reader, e.at.Epoch, e.at.Seq)
}

// errPrefixReadsSuffix: an entry at or before the base's F read an archived
// fact after it other than a dependency it waits for (PROTOCOL §17.13: the
// recording accessors fail closed).
var errPrefixReadsSuffix = errors.New("protocol: an entry before the recovery floor read the archive after it")

// AdvanceBase moves the account's replay base forward to to, a commit of
// its chain (PROTOCOL §17.13, "Moving the base forward"); an account without
// one gets its first, built from the archive. It runs only while no
// recovery of the account is open and no derivation pending, and never
// moves F back. The main file records the advance, the base file commits
// the new position, then the main file records it (a stop between them is
// completed at the next start: storage.ReconcileBases). F never moves to or
// past a commit at which an entry ran reading that a registration's
// resolution or alias does not exist: the base then stops at the commit
// before it (the report's To and HeldBy).
func (s *Service) AdvanceBase(ctx context.Context, accountID string, to storage.Revision) (BaseReport, error) {
	return s.advanceBase(ctx, accountID, to, false)
}

// AdvanceBaseIgnoringFreezeForTest is AdvanceBase without the freeze (a
// test of the base's equivalence on an account a recovery left open).
func (s *Service) AdvanceBaseIgnoringFreezeForTest(ctx context.Context, accountID string, to storage.Revision) (BaseReport, error) {
	return s.advanceBase(ctx, accountID, to, true)
}

func (s *Service) advanceBase(ctx context.Context, accountID string, to storage.Revision, ignoreFreeze bool) (BaseReport, error) {
	started := time.Now()
	release, ok := s.claimRebuild(accountID)
	if !ok {
		return BaseReport{To: to}, errRebuildClaimed
	}
	defer release()
	heldBy := ""
	for {
		report, err := s.advanceBaseTo(ctx, accountID, to, ignoreFreeze)
		var held *unresolvedError
		if !errors.As(err, &held) {
			report.HeldBy = heldBy
			report.Duration = time.Since(started)
			return report, err
		}
		// F stays before the commit at which an entry ran unresolved: the
		// advance goes to the commit before it instead (PROTOCOL §17.13,
		// "Moving the base forward").
		heldBy = held.reader
		if to, err = s.commitBefore(ctx, accountID, held.at); err != nil {
			return report, err
		}
		if !to.After(report.From) && report.Has {
			report.To, report.HeldBy = report.From, heldBy
			report.Duration = time.Since(started)
			return report, nil
		}
	}
}

// commitBefore is the chain's last commit before at (the zero revision
// when there is none).
func (s *Service) commitBefore(ctx context.Context, accountID string, at storage.Revision) (storage.Revision, error) {
	var out storage.Revision
	err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		var err error
		out, _, err = tx.Account(accountID).LastCommitBefore(at)
		return err
	})
	return out, err
}

// advanceBaseTo is one attempt of an advance to to, under the account's
// rebuild claim (which keeps uploads from joining while it runs).
func (s *Service) advanceBaseTo(ctx context.Context, accountID string, to storage.Revision, ignoreFreeze bool) (BaseReport, error) {
	report := BaseReport{To: to}
	var cur storage.BaseState
	var has bool
	var head storage.Head
	var namespace string
	noop := false
	if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(accountID)
		if err := baseGate(acct, ignoreFreeze); err != nil {
			return err
		}
		var err error
		if head, err = acct.Head(); err != nil {
			return err
		}
		if namespace, err = acct.Namespace(); err != nil {
			return err
		}
		if cur, has, err = acct.BaseState(); err != nil {
			return err
		}
		if has {
			if on, err := acct.BaseOnChain(cur); err != nil {
				return err
			} else if !on {
				return fmt.Errorf("protocol: the replay base is not on the account's chain")
			}
			if cur.At.After(to) {
				return fmt.Errorf("%w: at %v, asked for %v", ErrFloorBack, cur.At, to)
			}
			if cur.At == to {
				noop = true
				return nil
			}
		} else {
			cur = storage.BaseState{LogID: head.LogID, Namespace: namespace, Consumed: map[string]storage.Revision{}}
		}
		if err := floorCommit(acct, head, to); err != nil {
			return err
		}
		return acct.PutBaseAdvance(cur.At, to)
	}); err != nil || noop {
		report.From, report.Has = cur.At, has
		return report, err
	}
	report.From, report.Has = cur.At, has
	if err := baseFaultAt("recorded"); err != nil {
		return report, err // a simulated stop: the main file records the advance
	}
	path := s.Store.BasePath(accountID, head.LogID)
	// From the base file's commit to the main file's record of it, no
	// backup copies the pair (PROTOCOL §17.15): one taken meanwhile waits
	// that long, never for the replay before it (a first build's takes tens
	// of minutes at 100,000 episodes).
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	if !has {
		// A first build starts from an empty file.
		removeBaseFile(path)
	}
	next, walked, err := s.advanceBaseFile(ctx, accountID, head.LogID, cur, has, to, func() { release = s.Store.HoldBasePair() })
	if err != nil {
		if cerr := s.Store.Write(context.WithoutCancel(ctx), func(tx *storage.WriteTx) error {
			return tx.Account(accountID).ClearBaseAdvance()
		}); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if !has {
			removeBaseFile(path)
		}
		return report, err
	}
	if err := baseFaultAt("committed"); err != nil {
		return report, err // a simulated stop: the base file is ahead of the main file
	}
	// The main file's step: the position, and the read set the floor guard
	// checks. It re-checks what the advance began from (PROTOCOL §17.13 step
	// 1): the advance it recorded, the base it moved, the gate and the chain.
	// Nothing can join meanwhile (uploads wait while an advance is recorded,
	// and the rebuild claim keeps them from joining), but an import
	// can replace the library; then the base file, ahead of a main file that
	// no longer records it, goes.
	var changed error
	if err := s.Store.Write(context.WithoutCancel(ctx), func(tx *storage.WriteTx) error {
		acct := tx.Account(accountID)
		changed = nil
		if why, err := baseStill(acct, cur, has, to, next, ignoreFreeze); err != nil {
			return err
		} else if why != "" {
			changed = fmt.Errorf("%w: %s", ErrBaseChanged, why)
			return acct.DropBaseState()
		}
		return acct.PutBaseState(next)
	}); err != nil {
		return report, err
	}
	if changed != nil {
		removeBaseFile(path)
		return report, changed
	}
	report.Entries, report.Waiting, report.Reads, report.Consumed = walked, len(next.Waiting), len(next.Reads), len(next.Consumed)
	return report, nil
}

// baseGate refuses to start an advance while an import holds the account
// (it waits: a replace's fence, or an empty account's import) or while F is
// frozen (baseFrozen).
func baseGate(acct *storage.AccountTx, ignoreFreeze bool) error {
	if held, err := acct.ImportHolds(); err != nil {
		return err
	} else if held {
		return fmt.Errorf("%w: an import holds the account", ErrBaseFrozen)
	}
	return baseFrozen(acct, ignoreFreeze)
}

// baseFrozen refuses an advance (unless ignored) while a recovery of the
// account is open or a derivation pending (PROTOCOL §17.6: F is frozen).
func baseFrozen(acct *storage.AccountTx, ignoreFreeze bool) error {
	if why, err := acct.BaseFrozen(); err != nil {
		return err
	} else if why != "" && !ignoreFreeze {
		return fmt.Errorf("%w: %s", ErrBaseFrozen, why)
	}
	return nil
}

// baseStill says why an advance from cur (has: a recorded base) to to may
// not record next ("" when it may): the main file no longer records that
// advance or that base, F froze, or next is off the chain. An import that
// holds the account is not a reason: a replace's fence waits for an advance
// already under way (its pre-replace backup waits for the pair), and a
// publication that replaced the library dropped the advance's record.
func baseStill(acct *storage.AccountTx, cur storage.BaseState, has bool, to storage.Revision, next storage.BaseState, ignoreFreeze bool) (string, error) {
	from, recTo, running, err := acct.BaseAdvance()
	if err != nil {
		return "", err
	}
	if !running || from != cur.At || recTo != to {
		return "the advance is no longer recorded", nil
	}
	st, ok, err := acct.BaseState()
	if err != nil {
		return "", err
	}
	if ok != has || ok && (st.LogID != cur.LogID || st.At != cur.At || !bytes.Equal(st.Digest, cur.Digest)) {
		return "the main file's base changed", nil
	}
	if err := baseFrozen(acct, ignoreFreeze); err != nil {
		return err.Error(), nil
	}
	if on, err := acct.BaseOnChain(next); err != nil {
		return "", err
	} else if !on {
		return "the new position is not on the account's chain", nil
	}
	return "", nil
}

func removeBaseFile(path string) {
	for _, sfx := range []string{"", "-wal", "-shm", "-journal"} {
		_ = os.Remove(path + sfx)
	}
}

// floorCommit checks that to is a commit of the account's chain at or
// before its head (the zero revision is the empty archive's start).
func floorCommit(acct *storage.AccountTx, head storage.Head, to storage.Revision) error {
	if to == (storage.Revision{}) {
		return nil
	}
	if to.After(storage.Revision{Epoch: head.Epoch, Seq: head.Seq}) || to.Seq < 1 {
		return fmt.Errorf("%w: %v is after the head %d:%d", ErrNotACommit, to, head.Epoch, head.Seq)
	}
	c, found, err := acct.CommitHeader(to.Seq)
	if err != nil {
		return err
	}
	if !found || c.Epoch != to.Epoch {
		return fmt.Errorf("%w: %v", ErrNotACommit, to)
	}
	return nil
}

// advanceBaseFile runs the base file's step of an advance; hold is called
// right before its commit.
func (s *Service) advanceBaseFile(ctx context.Context, accountID, logID string, cur storage.BaseState, has bool, to storage.Revision,
	hold func()) (storage.BaseState, int, error) {
	b, err := s.Store.OpenBase(ctx, accountID, logID)
	if err != nil {
		return storage.BaseState{}, 0, err
	}
	var next storage.BaseState
	walked := 0
	err = b.Write(ctx, func(tx *storage.WriteTx) error {
		tx.Uninterruptible()
		acct := tx.Account(accountID)
		if err := acct.CopyAccountRow(); err != nil {
			return err
		}
		if err := tx.SuspendViewCapture(accountID); err != nil {
			return err
		}
		file, fileHas, err := acct.BaseState()
		if err != nil {
			return err
		}
		switch {
		case has && (!fileHas || file.At != cur.At || file.LogID != cur.LogID):
			return fmt.Errorf("protocol: the replay base file is at %v, the main file records %v", file.At, cur.At)
		case !has && fileHas:
			return errors.New("protocol: a first replay base found a base file")
		case has:
			cur = file // the file's own state (the main file mirrors it)
		}
		bs := &Service{Store: b, Registry: s.Registry, Box: s.Box, Now: s.Now, Random: s.Random, StagingThreshold: -1}
		if err := baseFaultAt("replaying"); err != nil {
			return err
		}
		if next, walked, err = bs.advanceBaseTx(acct, accountID, cur, to); err != nil {
			return err
		}
		if err := acct.PutBaseState(next); err != nil {
			return err
		}
		hold()
		return nil
	})
	if cerr := b.CloseBase(context.WithoutCancel(ctx)); err == nil {
		err = cerr
	}
	return next, walked, err
}

// advanceBaseTx continues the replay a base state holds over the archive's
// entries after its position and at or before to, in a base store's
// transaction, recording the reads beyond to, and returns the base state at
// to. The derived tables it leaves are the replay's at to.
func (s *Service) advanceBaseTx(acct *storage.AccountTx, accountID string, cur storage.BaseState, to storage.Revision) (storage.BaseState, int, error) {
	return s.continueBase(acct, accountID, cur, to, nil)
}

// continueBase is advanceBaseTx; with sink set (a staged derivation's
// replay to its head, PROTOCOL §17.14) it tells sink every scope the replay
// writes, and an entry that read that a registration is unresolved holds
// nothing (the staging file is no floor).
func (s *Service) continueBase(acct *storage.AccountTx, accountID string, cur storage.BaseState, to storage.Revision,
	sink func(string)) (storage.BaseState, int, error) {
	namespace, err := acct.Namespace()
	if err != nil {
		return storage.BaseState{}, 0, err
	}
	if cur.Namespace != namespace {
		return storage.BaseState{}, 0, fmt.Errorf("protocol: the replay base was built for namespace %q, the account's is %q", cur.Namespace, namespace)
	}
	report := &RebuildReport{}
	r := newBaseRebuilder(s, acct, accountID, namespace, report, cur)
	r.sink = sink
	r.rec = &baseRecording{target: to, reads: map[[3]string]storage.BaseRead{}, consumed: map[string]storage.Revision{}, done: map[string]bool{},
		none: map[string]storage.Revision{}}
	acct.ObserveFactReads(r.observeFact)
	defer acct.ObserveFactReads(nil)
	waiting, err := r.restoreWaiting(cur.Waiting)
	if err != nil {
		return storage.BaseState{}, 0, err
	}
	var after *storage.Revision
	if cur.At != (storage.Revision{}) {
		after = &cur.At
	}
	if err := r.indexBase(after, &to); err != nil {
		return storage.BaseState{}, 0, err
	}
	waiting, _, err = r.walkEntries(waiting)
	if err != nil {
		return storage.BaseState{}, 0, err
	}
	if r.p != nil {
		if err := r.p.flushDirty(); err != nil {
			return storage.BaseState{}, 0, err
		}
	}
	if r.err != nil {
		return storage.BaseState{}, 0, r.err
	}
	if r.drew || r.drawn {
		return storage.BaseState{}, 0, ErrBaseDrew
	}
	if reader, at, ok := r.rec.unresolvedRead(); ok && sink == nil {
		return storage.BaseState{}, 0, &unresolvedError{reader: reader, at: at}
	}
	next := storage.BaseState{LogID: cur.LogID, Namespace: namespace, At: to, Last: r.last, Consumed: map[string]storage.Revision{}}
	if to != (storage.Revision{}) {
		c, _, err := acct.CommitHeader(to.Seq)
		if err != nil {
			return storage.BaseState{}, 0, err
		}
		next.Digest = c.Digest
	}
	for _, w := range waiting {
		kind := "fact"
		if w.decision != nil {
			kind = "decision"
		}
		next.Waiting = append(next.Waiting, storage.BaseEntry{ID: w.id, Kind: kind})
	}
	still := map[string]bool{}
	for _, w := range next.Waiting {
		still[w.ID] = true
	}
	// The read set (PROTOCOL §17.13 step 4): a dependency row stays while its
	// reader waits; a subject row until its target lies at or before F (the
	// floor guard protects it from then on), a "none" row for good; the new
	// rows are this advance's.
	rows := map[[3]string]storage.BaseRead{}
	for _, x := range append(slices.Clone(cur.Reads), r.rec.list()...) {
		switch {
		case x.Kind == "dep" && !still[x.Reader]:
		case x.Kind == "subject" && x.Target != nil && !x.Target.After(to):
		default:
			rows[[3]string{x.Kind, x.Key, x.Reader}] = x
		}
	}
	for _, x := range rows {
		next.Reads = append(next.Reads, x)
	}
	sort.Slice(next.Reads, func(i, j int) bool {
		a, b := next.Reads[i], next.Reads[j]
		return slices.Compare([]string{a.Kind, a.Key, a.Reader}, []string{b.Kind, b.Key, b.Reader}) < 0
	})
	for id, at := range cur.Consumed {
		if at.After(to) {
			next.Consumed[id] = at
		}
	}
	for id, at := range r.rec.consumed {
		next.Consumed[id] = at
	}
	return next, len(r.entries), nil
}

// newBaseRebuilder is a recovery-mode replay that looks the archive up by
// key and continues from a base state (the zero state: from the start).
func newBaseRebuilder(s *Service, acct *storage.AccountTx, accountID, namespace string, report *RebuildReport, cur storage.BaseState) *rebuilder {
	r := &rebuilder{s: s, acct: acct, accountID: accountID, namespace: namespace, report: report, recovery: true, lazy: true,
		bySubject: map[[2]string][]*archivedDecision{}, decs: map[string]*archivedDecision{}, loaded: map[[2]string]bool{},
		instCache: map[string]*storage.Installation{}, provCache: map[string]provTime{}, consumedAt: map[string]bool{},
		waitingIDs: map[string]bool{}, last: cur.Last}
	if cur.At != (storage.Revision{}) {
		at := cur.At
		r.prefix = &at
		r.from = &storage.FactPosition{Epoch: at.Epoch, Seq: at.Seq, Index: math.MaxInt64}
	}
	for id := range cur.Consumed {
		r.consumedAt[id] = true
	}
	for _, w := range cur.Waiting {
		r.waitingIDs[w.ID] = true
	}
	return r
}

// ---- lazy archive lookups (PROTOCOL §17.13 step 3: by key, never the whole archive)

// decision returns the replay's object for an archived decision, made
// once per decision: one before the base's F that the base does not hold
// was handled before it, and is consumed; so is one the base's consumed
// marks name.
func (r *rebuilder) decision(row storage.DecisionRow) (*archivedDecision, error) {
	if d, ok := r.decs[row.DecisionID]; ok {
		return d, nil
	}
	at := storage.Revision{Epoch: row.Epoch, Seq: row.Seq}
	ran := r.prefix != nil && !at.After(*r.prefix) && !r.waitingIDs[row.DecisionID]
	obj := map[string]any{}
	if row.Decision != nil || !ran {
		// One that ran before F is read for its rank among its subject's
		// competitors only; compaction may have deleted its body (PROTOCOL
		// §17.3), which any other read fails on (storage.ErrCompacted).
		v, err := decodeDecision(row)
		if err != nil {
			return nil, err
		}
		obj, _ = v.(map[string]any)
	}
	d := &archivedDecision{row: row, obj: obj, consumed: ran}
	deps, _ := obj["dependencies"].([]any)
	for _, x := range deps {
		if id, ok := x.(string); ok {
			d.deps = append(d.deps, id)
		}
	}
	if r.consumedAt[row.DecisionID] {
		d.consumed = true
	}
	r.decs[row.DecisionID] = d
	return d, nil
}

// subjectList returns the competitors of a (decision_type, subject) in rank
// order (epoch, seq, decision_id), the first effective (PROTOCOL §6.11).
func (r *rebuilder) subjectList(typ, subject string) ([]*archivedDecision, error) {
	key := [2]string{typ, subject}
	if !r.lazy || r.loaded[key] {
		return r.bySubject[key], nil
	}
	rows, err := r.acct.DecisionsBySubject(typ, subject)
	if err != nil {
		return nil, err
	}
	list := make([]*archivedDecision, 0, len(rows))
	for _, row := range rows {
		d, err := r.decision(row)
		if err != nil {
			return nil, err
		}
		list = append(list, d)
	}
	if len(list) > 0 {
		list[0].effective = true
		if typ == queueLayout {
			for _, d := range list {
				d.effective = true
			}
		}
	}
	r.bySubject[key], r.loaded[key] = list, true
	return list, nil
}

// subjectRead is subjectList for a read of the subject's effective decision
// (PROTOCOL §17.13 case 2), recorded when it lies beyond the base being
// built, or when there is none.
func (r *rebuilder) subjectRead(typ, subject string) ([]*archivedDecision, error) {
	list, err := r.subjectList(typ, subject)
	if err != nil {
		return nil, err
	}
	var at storage.Revision
	if r.walk != nil {
		at = r.walk.commit()
	}
	r.rec.subject(r.reader, typ, subject, list, at)
	return list, nil
}

// prov is a fact's provisional admission time (PROTOCOL §6.11: a fact whose
// original receipt rejects it while a superseded one admitted it).
func (r *rebuilder) prov(op string) (int64, bool, error) {
	if !r.lazy {
		t, ok := r.provNode[op]
		return t, ok, nil
	}
	if p, ok := r.provCache[op]; ok {
		return p.t, p.ok, nil
	}
	t, ok, err := r.acct.ProvisionalTime(op)
	if err != nil {
		return 0, false, err
	}
	r.provCache[op] = provTime{t, ok}
	return t, ok, nil
}

// indexBase lays out the entries with (epoch, seq) after after and at or
// before through (nil: no bound) in receipt order, as index does.
func (r *rebuilder) indexBase(after, through *storage.Revision) error {
	positions, err := r.acct.FactPositionsBetween(after, through)
	if err != nil {
		return err
	}
	decisions, err := r.acct.DecisionsBetween(after, through)
	if err != nil {
		return err
	}
	for _, p := range positions {
		r.entries = append(r.entries, &archiveEntry{epoch: p.Epoch, seq: p.Seq, index: p.Index, id: p.OpID})
	}
	for _, row := range decisions {
		d, err := r.decision(row)
		if err != nil {
			return err
		}
		r.entries = append(r.entries, decisionEntry(d))
	}
	sort.Slice(r.entries, func(i, j int) bool { return entryLess(*r.entries[i], *r.entries[j]) })
	assignOwners(r.entries, r.report)
	return nil
}

func decisionEntry(d *archivedDecision) *archiveEntry {
	index, ok := integer(d.obj["index"])
	if !ok {
		index = -1
	}
	return &archiveEntry{epoch: d.row.Epoch, seq: d.row.Seq, index: index, id: d.row.DecisionID, decision: d}
}

// assignOwners makes each decision of a fact's commit that follows the
// fact (before the commit's next fact) the fact's (PROTOCOL §6.10: receipt
// and decision indexes are admission order).
func assignOwners(entries []*archiveEntry, report *RebuildReport) {
	var owner *archiveEntry
	for _, e := range entries {
		if owner != nil && owner.commit() != e.commit() {
			owner = nil
		}
		switch {
		case e.decision == nil:
			owner = e
			if report != nil {
				report.Facts++
			}
		case owner != nil:
			e.decision.owner = owner.id
			owner.caused = append(owner.caused, e.decision)
			if report != nil {
				report.Decisions++
			}
		default:
			if report != nil {
				report.Decisions++
			}
		}
	}
}

// restoreWaiting makes the base's waiting entries the replay's, in order: a
// waiting fact with the decisions of its commit that its acceptance made.
func (r *rebuilder) restoreWaiting(list []storage.BaseEntry) ([]*archiveEntry, error) {
	var out []*archiveEntry
	for _, w := range list {
		if w.Kind == "decision" {
			row, err := r.acct.ArchiveDecision(w.ID)
			if err != nil {
				return nil, fmt.Errorf("protocol: the replay base waits for decision %s: %w", w.ID, err)
			}
			d, err := r.decision(row)
			if err != nil {
				return nil, err
			}
			out = append(out, decisionEntry(d))
			continue
		}
		row, err := r.acct.Fact(w.ID)
		if err == nil && (row.Fact == nil || row.Receipt == nil) {
			err = storage.ErrCompacted
		}
		if err != nil {
			return nil, fmt.Errorf("protocol: the replay base waits for fact %s: %w", w.ID, err)
		}
		e := &archiveEntry{epoch: row.Epoch, seq: row.Seq, index: row.ReceiptIndex, id: row.OpID, row: &row}
		// Its commit's entries give it the decisions its acceptance made.
		at := storage.Revision{Epoch: row.Epoch, Seq: row.Seq}
		prev := storage.Revision{Epoch: row.Epoch, Seq: row.Seq - 1}
		positions, err := r.acct.FactPositionsBetween(&prev, &at)
		if err != nil {
			return nil, err
		}
		decisions, err := r.acct.DecisionsBetween(&prev, &at)
		if err != nil {
			return nil, err
		}
		var commit []*archiveEntry
		for _, p := range positions {
			if p.OpID == e.id {
				commit = append(commit, e)
			} else {
				commit = append(commit, &archiveEntry{epoch: p.Epoch, seq: p.Seq, index: p.Index, id: p.OpID})
			}
		}
		for _, drow := range decisions {
			d, err := r.decision(drow)
			if err != nil {
				return nil, err
			}
			commit = append(commit, decisionEntry(d))
		}
		sort.Slice(commit, func(i, j int) bool { return entryLess(*commit[i], *commit[j]) })
		var owner *archiveEntry
		for _, c := range commit {
			switch {
			case c.decision == nil:
				owner = c
			case owner == e:
				c.decision.owner = e.id
				e.caused = append(e.caused, c.decision)
			}
		}
		out = append(out, e)
	}
	return out, nil
}

// observeFact is a base replay's recording accessor for archived facts
// (storage.AccountTx.ObserveFactReads): an entry that runs may read only
// facts at or before the base's target (its dependencies are reached, its
// nodes ran); a waiting entry's readiness reads its dependencies, recorded
// by ready.
func (r *rebuilder) observeFact(f storage.FactRow) error {
	if r.rec == nil || r.inReady {
		return nil
	}
	if (storage.Revision{Epoch: f.Epoch, Seq: f.Seq}).After(r.rec.target) {
		return fmt.Errorf("%w: %s read fact %s at %d:%d, after %d:%d", errPrefixReadsSuffix, r.reader, f.OpID, f.Epoch, f.Seq,
			r.rec.target.Epoch, r.rec.target.Seq)
	}
	return nil
}

// ---- the read set (PROTOCOL §17.13, "The read set")

// baseRecording records what the entries a base advance runs read of the
// archive beyond its target.
type baseRecording struct {
	target   storage.Revision
	reads    map[[3]string]storage.BaseRead
	consumed map[string]storage.Revision
	done     map[string]bool // entries that ran: their dependency rows go
	// none are the entries that read that a registration's resolution or
	// alias does not exist, with the commit the walk was at: one that ran
	// so holds F back before that commit (unresolvedRead).
	none map[string]storage.Revision
}

func (b *baseRecording) dep(reader, dep, value string) {
	if b == nil {
		return
	}
	b.reads[[3]string{"dep", dep, reader}] = storage.BaseRead{Kind: "dep", Key: dep, Reader: reader, Value: value}
}

func (b *baseRecording) ran(id string) {
	if b == nil {
		return
	}
	b.done[id] = true
	for k := range b.reads {
		if k[0] == "dep" && k[2] == id {
			delete(b.reads, k)
		}
	}
}

func (b *baseRecording) subject(reader, typ, subject string, list []*archivedDecision, walk storage.Revision) {
	if b == nil {
		return
	}
	key := storage.SubjectKey(typ, subject)
	if len(list) == 0 {
		b.reads[[3]string{"subject", key, reader}] = storage.BaseRead{Kind: "subject", Key: key, Reader: reader, Value: "none"}
		// Only a missing resolution holds F: the end of a later request
		// resolves the registration (its alias and resolution, made then).
		// A registration reads its alias only once it has a resolution, and
		// no end step makes an alias for a resolved registration, so a
		// missing alias stays missing; the floor guard's case (c) keeps it
		// so for a recovered original.
		if typ != "podcast.resolution" {
			return
		}
		if first, ok := b.none[reader]; !ok || first.After(walk) {
			b.none[reader] = walk
		}
		return
	}
	d := list[0]
	at := storage.Revision{Epoch: d.row.Epoch, Seq: d.row.Seq}
	if !at.After(b.target) {
		return
	}
	sum := sha256.Sum256(d.row.Decision)
	b.reads[[3]string{"subject", key, reader}] = storage.BaseRead{Kind: "subject", Key: key, Reader: reader,
		Value: d.row.DecisionID + ":" + hex.EncodeToString(sum[:16]), Target: &at}
}

func (b *baseRecording) consume(d *archivedDecision) {
	if b == nil {
		return
	}
	at := storage.Revision{Epoch: d.row.Epoch, Seq: d.row.Seq}
	if at.After(b.target) {
		b.consumed[d.row.DecisionID] = at
	}
}

// unresolvedRead is the earliest commit at which an entry that ran read
// that a registration's resolution or alias does not exist (false: none).
// F never moves to or past it (PROTOCOL §17.13, "Moving the base forward"):
// the end of a later recovery request would resolve that registration
// (provisional), which changes what the entry read, so the entry stays
// after F and is replayed there.
func (b *baseRecording) unresolvedRead() (string, storage.Revision, bool) {
	var reader string
	var at storage.Revision
	found := false
	for id, r := range b.none {
		if !b.done[id] {
			continue
		}
		if !found || at.After(r) || at == r && id < reader {
			reader, at, found = id, r, true
		}
	}
	return reader, at, found
}

func (b *baseRecording) list() []storage.BaseRead {
	if b == nil {
		return nil
	}
	out := make([]storage.BaseRead, 0, len(b.reads))
	for _, x := range b.reads {
		out = append(out, x)
	}
	return out
}

// ---- deriving from the base

// RebuildFromBase derives the account again from its replay base, staged
// (PROTOCOL §17.14: a clone of the base, the entries after F, the dirty end
// pass), and publishes what differs in one commit.
func (s *Service) RebuildFromBase(ctx context.Context, accountID string) (RebuildReport, error) {
	return s.rebuildFromBase(ctx, accountID, derivationOptions{})
}

// VerifyFromBase is the base's check (PROTOCOL §17.17, step 4 and the
// witness): the account derived from its replay base to its head, staged,
// must give every record it holds. It publishes the derived rows that
// differ only when no record does (rows of derived tables later releases
// added, such as a cut's uncovered candidates, are filled in so), and
// otherwise changes nothing and answers a BaseDiffersError.
func (s *Service) VerifyFromBase(ctx context.Context, accountID string) (RebuildReport, error) {
	return s.rebuildFromBase(ctx, accountID, derivationOptions{check: true})
}

// BaseDiffersError: deriving the account from its replay base would change
// records it holds.
type BaseDiffersError struct {
	Records int      // records that would change
	Plan    []string // the derived tables that differ, as "table -deleted ~updated +inserted"
}

func (e *BaseDiffersError) Error() string {
	return fmt.Sprintf("protocol: the account derived from its replay base differs from it: %d records (%s)", e.Records, strings.Join(e.Plan, ", "))
}

// RebuildFromBaseCheckedForTest is RebuildFromBase, refolding every scope
// instead of the dirty set's when refoldAll is set: on an account whose
// derived state is its full replay, it writes nothing exactly when the base
// and the end pass are exact.
func (s *Service) RebuildFromBaseCheckedForTest(ctx context.Context, accountID string, refoldAll bool) (RebuildReport, error) {
	return s.rebuildFromBase(ctx, accountID, derivationOptions{refoldAll: refoldAll})
}

func (s *Service) rebuildFromBase(ctx context.Context, accountID string, opt derivationOptions) (RebuildReport, error) {
	var report RebuildReport
	release, ok := s.claimRebuild(accountID)
	if !ok {
		return report, errRebuildClaimed
	}
	defer release()
	opt.rebuild = true
	rep, err := s.deriveStaged(ctx, accountID, opt)
	report = RebuildReport{Recovery: true, Staged: true, Changed: rep.Changed, Committed: rep.Committed, JoinedAnyway: rep.JoinedAnyway,
		LostRows: rep.LostRows, Duration: rep.Duration, Locked: rep.Locked, Facts: rep.Entries, Written: rep.Rows}
	return report, err
}

// baseFault, when set (tests), is a simulated stop at a point of an
// advance: "recorded" (the main file records it), "replaying" (the base
// file's transaction is about to replay), "committed" (the base file holds
// the new position, the main file the old).
var baseFault atomic.Pointer[func(point string) error]

// SetBaseFaultForTest sets (nil: clears) the simulated stops of advances.
func SetBaseFaultForTest(fn func(point string) error) {
	if fn == nil {
		baseFault.Store(nil)
		return
	}
	baseFault.Store(&fn)
}

func baseFaultAt(point string) error {
	if fn := baseFault.Load(); fn != nil {
		return (*fn)(point)
	}
	return nil
}

// ---- the recovery floor (PROTOCOL §17.6)

// FloorBackup is a retained backup's record of an account's head.
type FloorBackup struct {
	Time     time.Time
	Daily    bool             // a scheduled daily backup
	Verified bool             // PROTOCOL §11.2's checks passed and it recorded the account's head
	Head     storage.Revision // the account's head it recorded
	Digest   []byte           // that commit's digest
}

// The floor's spans (PROTOCOL §17.6).
const (
	FloorGuarantee = 90 * 24 * time.Hour // the restore guarantee's reach
	DetailedWindow = 30 * 24 * time.Hour // the detailed window and the log floor's age
)

// RecoveryFloor computes the account's next recovery floor F (PROTOCOL
// §17.6), in the caller's transaction: the head of the oldest retained
// verified daily backup within the last 90 days whose recorded head lies on
// the account's current chain; without one, the last commit at or before
// 90 days ago; without any backup, the last commit at or before 30 days
// ago; never later than the log floor (the first commit at or after 30 days
// ago), and never earlier than the F the account's base holds. The zero
// revision: nothing yet.
func RecoveryFloor(acct *storage.AccountTx, now time.Time, backups []FloorBackup) (storage.Revision, error) {
	var f storage.Revision
	found := false
	sorted := slices.Clone(backups)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Time.Before(sorted[j].Time) })
	for _, b := range sorted {
		if !b.Daily || !b.Verified || b.Time.Before(now.Add(-FloorGuarantee)) {
			continue
		}
		c, ok, err := acct.CommitHeader(b.Head.Seq)
		if err != nil {
			return storage.Revision{}, err
		}
		if b.Head.Seq < 1 || !ok || c.Epoch != b.Head.Epoch || string(c.Digest) != string(b.Digest) {
			continue // not on the current chain: ignored
		}
		f, found = b.Head, true
		break
	}
	if !found {
		back := DetailedWindow
		if len(backups) > 0 {
			back = FloorGuarantee
		}
		at, ok, err := acct.LastCommitAtOrBefore(now.Add(-back).UnixMilli())
		if err != nil {
			return storage.Revision{}, err
		}
		if ok {
			f = at
		}
	}
	if floor, ok, err := acct.FirstCommitAtOrAfter(now.Add(-DetailedWindow).UnixMilli()); err != nil {
		return storage.Revision{}, err
	} else if ok && f.After(floor) {
		f = floor
	}
	if cur, has, err := acct.BaseState(); err != nil {
		return storage.Revision{}, err
	} else if has && cur.At.After(f) {
		f = cur.At
	}
	return f, nil
}

// FirstBaseReport describes a first base's build (BuildFirstBase).
type FirstBaseReport struct {
	Moved   []string       // the entries the readiness rule moves (RejectedDependencyAfterDependent)
	Derived *RebuildReport // the account's derivation from its whole archive, when there were any
	Base    BaseReport
}

// BuildFirstBase is the first base's build (PROTOCOL §17.17 step 4): a scan
// for the entries whose rejected dependency's receipt is later than their
// own, which a derivation before the readiness rule ran too early; when it
// finds any, the account is derived once from its whole archive, so its
// derived state is the rule's; then the base is built at at.
func (s *Service) BuildFirstBase(ctx context.Context, accountID string, at storage.Revision) (FirstBaseReport, error) {
	return s.buildFirstBase(ctx, accountID, at, false)
}

// BuildFirstBaseIgnoringFreezeForTest is BuildFirstBase without the freeze.
func (s *Service) BuildFirstBaseIgnoringFreezeForTest(ctx context.Context, accountID string, at storage.Revision) (FirstBaseReport, error) {
	return s.buildFirstBase(ctx, accountID, at, true)
}

func (s *Service) buildFirstBase(ctx context.Context, accountID string, at storage.Revision, ignoreFreeze bool) (FirstBaseReport, error) {
	var report FirstBaseReport
	if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		var err error
		report.Moved, err = tx.Account(accountID).RejectedDependencyAfterDependent()
		return err
	}); err != nil {
		return report, err
	}
	if len(report.Moved) > 0 {
		derived, err := s.Rebuild(ctx, accountID)
		report.Derived = &derived
		if err != nil {
			return report, err
		}
	}
	var err error
	report.Base, err = s.advanceBase(ctx, accountID, at, ignoreFreeze)
	return report, err
}
