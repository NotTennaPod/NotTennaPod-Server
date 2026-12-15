package protocol

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The staged derivation (PROTOCOL §17.14). An account whose archive changed
// in a way only a replay can follow (a recovery's joins, a push that lets a
// held-back entry take effect, an end step's provisional resolution) is
// derived in a staging file, never in the main file's writer:
//
//  1. The staging file starts from a checkpoint: a clone of the library's
//     replay base at F (PROTOCOL §17.13), a clone of a restore checkpoint at
//     the backup's head, or an empty base when the account has neither. The
//     replay continues from it to the main file's head H, over the entries
//     after the checkpoint only, recording every scope it writes (the dirty
//     set), and commits: the pre-end checkpoint, a replay base at H.
//  2. The end pass runs in a transaction of the staging file that is rolled
//     back: the entries joined anyway, a refold of the dirty scopes (never
//     every scope), the queue's publication. Each scope's refold result is
//     written to the derivation's output file as it is computed, through
//     the output file's own connection, so it outlives the rollback. The
//     publication's rows are the touched rows that differ from the main
//     file's (storage.StagePlan).
//  3. The publication writes them into the main file in one transaction,
//     with one commit, if the head is still H. If it moved (a push, a
//     background fetch), the replay continues from the pre-end checkpoint
//     over (H, H′] and the end pass runs again, refolding only the scopes
//     the rule of §17.14 step 3 names; every other scope's result comes from
//     the output file.
//  4. After three moved-head attempts the next holds the writer for its
//     catch-up and publication, within a budget of entries; a catch-up over
//     the budget runs as an ordinary attempt first.
//
// Pushes are never refused because of it: they commit, and the derivation
// takes them in.

// DerivationReport describes one staged derivation.
type DerivationReport struct {
	From         string            // where it started: "base", "checkpoint" or "empty"
	Stage        storage.StageInfo // how the staging file was made
	Attempts     int               // end passes: the first, then one per moved head
	Final        bool              // the last attempt held the writer
	Entries      int               // archive entries replayed after the checkpoint, every attempt together
	Dirty        int               // scopes in the dirty set
	Written      [][]string        // the scopes each attempt's replay wrote (its catch-up's, after the first)
	Refolded     [][]string        // the scopes each attempt's end pass refolded
	Reused       int               // scope results the end passes kept from an earlier attempt
	JoinedAnyway []string          // the entries the last end pass joined although their causal past never completed
	Touched      int               // rows compared with the main file's
	Rows         int               // rows the publication wrote
	Moved        int               // of them, rows written again only to keep their order
	Plan         []string          // per table the publication wrote to: "table -deleted ~updated +inserted"
	Changed      []Record          // the records published (tombstones for the removed)
	LostRows     int               // stored feed responses and schedules that went with a podcast
	Mismatches   []string          // replay results that differ from the receipts (the receipts decide)
	Locked       time.Duration     // the main file's writer held by the publication (or the final attempt)
	EndPass      time.Duration     // the end passes' share of Duration
	Duration     time.Duration
	Head         storage.Head // the head it published at (before its own commit)
	Committed    bool         // its publication appended a commit
}

// derivationOptions are a derivation's settings beyond the defaults.
type derivationOptions struct {
	// refoldAll refolds every scope instead of the dirty set's (tests'
	// oracle: what the dirty end pass must equal).
	refoldAll bool
	// rebuild is a rebuild's derivation: from the replay base only, and
	// refused where stored feed responses would go (ErrRebuildMismatch).
	rebuild bool
	// check is the base's check (VerifyFromBase): a rebuild that publishes
	// only when no record changes (ErrBaseDiffers otherwise).
	check bool
	// decided are the provisional resolutions an end pass made, which the
	// replay reads with the archive (a derivation runs again with them).
	decided *endDecisions
	// dropDirty, when set (tests), keeps scopes an attempt's replay writes
	// out of the dirty set (a broken dirty-set recording must be caught);
	// forceReuse keeps a scope's earlier result where the rule refolds it.
	dropDirty  func(attempt int, scope string) bool
	forceReuse func(scope string) bool
	// checkpoint starts from a restore checkpoint file (a copy of the main
	// file at the backup's head checkpointAt) instead of the replay base.
	checkpoint   string
	checkpointAt storage.Revision
	// restore lets a recovery's derivation start from the latest restore's
	// checkpoint (PROTOCOL §17.14, "Where it starts").
	restore bool
	// movedHead is how many moved-head attempts come before the final one
	// (0: three); finalEntries is the final attempt's budget of entries (0:
	// FinalAttemptEntries).
	movedHead, finalEntries int
	// beforePublish runs after each end pass, before its publication (tests:
	// a push that moves the head).
	beforePublish func(attempt int) error
	// progress, when set, counts the entries the replay places (a recovering
	// device's catch-up shows it).
	progress *derivationProgress
}

// The final attempt's budget (PROTOCOL §17.14 step 4).
const (
	FinalAttemptEntries = 2_000
	FinalAttemptBytes   = 4 << 20
	movedHeadAttempts   = 3
)

// errStageRollback ends an end pass's transaction of the staging file: its
// work stays in memory and in the output file only.
var errStageRollback = errors.New("protocol: the end pass is rolled back")

// errHeadMoved reports a publication whose head moved since the staging
// file's replay: the derivation catches up.
var errHeadMoved = errors.New("protocol: the head moved during the derivation")

// errOverBudget reports a final attempt whose catch-up is over its budget:
// it runs as an ordinary attempt first.
var errOverBudget = errors.New("protocol: the final attempt's catch-up is over its budget")

// ErrDerivationBlocked reports a derivation that cannot go ahead: the
// account's history is compacted and it has no replay base to start from.
var ErrDerivationBlocked = errors.New("protocol: the account's history is compacted and it has no replay base")

// derivation is one staged derivation's state.
type derivation struct {
	s         *Service
	accountID string
	opt       derivationOptions
	st        *storage.Store
	out       *derivationOutput
	rep       DerivationReport
	attempt   int
	at        storage.Head // the staging file's head (the pre-end checkpoint's)
	// stepDirty are the scopes the replay wrote since the last end pass;
	// results the scopes whose end-pass result the output file holds;
	// reusable is false once a refold wrote outside the tables whose
	// results the output file keeps (every scope is refolded again then).
	stepDirty map[string]bool
	results   map[string]bool
	reusable  bool
	dirty     map[string]bool
	// The previous end pass's joined-anyway entries: by scope, those whose
	// replay touched it, and the scopes its end touched without one.
	prevJA      map[string][]string
	prevJAAll   []string
	prevJAShare map[string]bool
	// recorded is the base the main file records (a derivation from the
	// base): the cloned file must be that base.
	recorded *storage.BaseState
	// pending is the derivation pending when it began (its mark and end
	// steps); held: held entries (or decided ones) the replay reads with the
	// archive.
	pending storage.PendingDerivation
	held    bool
	// The attempt before the final one keeps its plan and the rows its end
	// pass wrote (other than results it kept), and has the main file
	// record what it writes from then on: the final attempt compares only
	// those rows and what changed since (finalAttempt).
	last      *storage.StagePlan
	lastWrote storage.StageKeys
	recording bool
	// window: this attempt opens the final attempt's window (every ordinary
	// attempt at or after the last one, an over-budget fallback included).
	window bool
	// key signs the publication's commit; finished is the commit's builder
	// once published (its after-commit work runs then).
	key      storage.ReceiptKey
	finished *commitBuilder
}

// derivations counts staged derivations by where they started (tests).
var stagedDerivations struct{ base, checkpoint, empty atomic.Int64 }

// StagedDerivations returns how many staged derivations published since the
// process started, by where they started.
func StagedDerivations() (base, checkpoint, empty int64) {
	return stagedDerivations.base.Load(), stagedDerivations.checkpoint.Load(), stagedDerivations.empty.Load()
}

// lastDerivation is the last published staged derivation's report (tests
// and measurements).
var lastDerivation atomic.Pointer[DerivationReport]

// LastDerivationForTest returns the last published staged derivation's
// report.
func LastDerivationForTest() DerivationReport {
	if r := lastDerivation.Load(); r != nil {
		return *r
	}
	return DerivationReport{}
}

// endDecisions are the decisions an end pass's provisional resolutions
// made at head at, with their bodies. Their rank is the publication's,
// unknown until then: staged, they stand at storage.AtPublication, after
// every entry the replay catches up with, and the publication signs them at
// its own revision, as its commit's first decisions. They stand while what
// they resolved is unchanged (touched).
type endDecisions struct {
	at     storage.Revision
	rows   []storage.DecisionRow
	bodies []map[string]any
}

// podcastIdentity are the decisions that say which podcast a feed or a
// registration is: what a provisional resolution decides.
var podcastIdentity = map[string]bool{"podcast.resolution": true, "podcast.alias": true, "podcast.merge": true}

// identityNames are the names an identity decision decides about: its
// subject (by type) and the podcasts its result names.
func identityNames(body map[string]any) []string {
	typ, _ := body["decision_type"].(string)
	subject, _ := body["subject"].(string)
	names := []string{typ + "\x00" + subject}
	result, _ := body["result"].(map[string]any)
	for _, k := range []string{"podcast_id", "source", "into"} {
		if p, ok := result[k].(string); ok && p != "" {
			names = append(names, "podcast\x00"+p)
		}
	}
	return names
}

// touched reports whether the archive's entries after the resolutions were
// made, through through, decide again about a feed, registration or podcast
// they resolved (a live subscribe to the same feed or podcast): they are
// then made again at the new head, as the full replay would place them.
func (e *endDecisions) touched(acct *storage.AccountTx, after, through storage.Revision) (bool, error) {
	if e.at.After(after) {
		after = e.at
	}
	if !through.After(after) {
		return false, nil
	}
	resolved := map[string]bool{}
	for _, body := range e.bodies {
		for _, n := range identityNames(body) {
			resolved[n] = true
		}
	}
	rows, err := acct.DecisionsBetween(&after, &through)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if !podcastIdentity[row.DecisionType] {
			continue
		}
		v, err := decodeDecision(row)
		if err != nil {
			return false, err
		}
		body, _ := v.(map[string]any)
		for _, n := range identityNames(body) {
			if resolved[n] {
				return true, nil
			}
		}
	}
	return false, nil
}

// errResolve ends a derivation whose end pass resolved registrations
// provisionally (decided), or whose resolutions a catch-up touched (nil): it
// runs again from its checkpoint with them, so the registrations'
// dependents derive at their own places, or makes them again.
type errResolve struct{ decided *endDecisions }

func (e *errResolve) Error() string {
	return "protocol: the derivation runs again with its provisional resolutions"
}

// deriveStaged derives the account in a staging file and publishes it
// (PROTOCOL §17.14). The caller holds the account's rebuild claim.
func (s *Service) deriveStaged(ctx context.Context, accountID string, opt derivationOptions) (DerivationReport, error) {
	for {
		rep, err := s.deriveOnce(ctx, accountID, opt)
		var again *errResolve
		if !errors.As(err, &again) {
			return rep, err
		}
		opt.decided = again.decided
	}
}

func (s *Service) deriveOnce(ctx context.Context, accountID string, opt derivationOptions) (DerivationReport, error) {
	started := time.Now()
	if h := derivationHook.Load(); h != nil {
		if opt.beforePublish == nil {
			opt.beforePublish = h.beforePublish
		}
		if opt.dropDirty == nil {
			opt.dropDirty = h.dropDirty
		}
		if opt.forceReuse == nil {
			opt.forceReuse = h.forceReuse
		}
		if opt.finalEntries == 0 {
			opt.finalEntries = h.finalEntries
		}
	}
	d := &derivation{s: s, accountID: accountID, opt: opt, stepDirty: map[string]bool{}, results: map[string]bool{}, reusable: true,
		dirty: map[string]bool{}}
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return d.rep, fmt.Errorf("protocol: no receipt key: %v", err)
	}
	d.key = keys[0]
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		d.pending, _, err = r.Account(accountID).PendingDerivation()
		return err
	}); err != nil {
		return d.rep, err
	}
	d.held = d.pending.Joined || opt.decided != nil
	from, path, err := d.checkpoint(ctx)
	if err != nil {
		return d.rep, err
	}
	d.rep.From = from
	if opt.rebuild && from != "base" {
		return d.rep, errors.New("protocol: the account has no replay base")
	}
	st, info, err := s.Store.StageDerivation(ctx, accountID, path, from)
	if err != nil {
		return d.rep, err
	}
	d.st, d.rep.Stage = st, info
	defer func() {
		if d.recording {
			if err := s.Store.Write(context.WithoutCancel(ctx), func(tx *storage.WriteTx) error { return tx.StopRecordingDerivedWrites(accountID) }); err != nil {
				slog.Warn("derivation: ending its record of the main file's writes", "account", accountID, "error", err)
			}
		}
		if d.out != nil {
			d.out.close()
		}
		if err := s.Store.CloseStage(accountID, st); err != nil {
			slog.Warn("derivation: removing its staging file", "account", accountID, "error", err)
		}
	}()
	if d.out, err = openDerivationOutput(filepath.Join(s.Store.RebuildStagingDir(accountID), "derivation-out.db")); err != nil {
		return d.rep, err
	}
	if from == "checkpoint" {
		if err := d.startCheckpoint(ctx); err != nil {
			return d.rep, err
		}
	}
	if opt.decided != nil {
		if err := st.Write(ctx, func(tx *storage.WriteTx) error {
			acct := tx.Account(accountID)
			if err := acct.CopyAccountRow(); err != nil {
				return err
			}
			return acct.StageDecisions(opt.decided.rows)
		}); err != nil {
			return d.rep, fmt.Errorf("protocol: the derivation's decided resolutions: %w", err)
		}
	}
	moved := opt.movedHead
	if moved <= 0 {
		moved = movedHeadAttempts
	}
	overBudget := false
	for d.attempt = 1; ; d.attempt++ {
		if ctx.Err() != nil {
			return d.rep, ctx.Err()
		}
		if d.attempt > 1+moved && !overBudget {
			err := d.finalAttempt(ctx)
			if errors.Is(err, errOverBudget) {
				overBudget = true
				d.attempt--
				continue
			}
			if err != nil {
				return d.rep, err
			}
			break
		}
		overBudget = false
		head, err := d.advance(ctx)
		if err != nil {
			return d.rep, fmt.Errorf("protocol: the derivation's replay: %w", err)
		}
		// The final attempt's window opens afresh at every ordinary attempt
		// at or after the last one: this attempt's plan and end-pass rows,
		// and the main file's writes from before its snapshot on.
		if d.window = d.attempt >= d.lastAttempt(); d.window {
			if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error { return tx.RecordDerivedWrites(accountID) }); err != nil {
				return d.rep, err
			}
			d.recording = true
		}
		endStarted := time.Now()
		plan, err := d.endPass(ctx, nil)
		d.rep.EndPass += time.Since(endStarted)
		var again *errResolve
		if errors.As(err, &again) {
			return d.rep, err
		} else if err != nil {
			return d.rep, fmt.Errorf("protocol: the derivation's end pass: %w", err)
		}
		if opt.beforePublish != nil {
			if err := opt.beforePublish(d.attempt); err != nil {
				return d.rep, err
			}
		}
		began := time.Now()
		err = s.Store.Write(ctx, func(tx *storage.WriteTx) error {
			return d.publishIn(tx, plan, head)
		})
		d.rep.Locked = time.Since(began)
		if errors.Is(err, errHeadMoved) {
			continue
		}
		if err != nil {
			return d.rep, fmt.Errorf("protocol: the derivation's publication: %w", err)
		}
		break
	}
	if d.finished != nil {
		if h, err := s.Store.Head(ctx, accountID); err == nil {
			d.finished.runAfter(h)
		}
	}
	if d.rep.Rows > 0 {
		// The publication's rows are in the log; a checkpoint never fails
		// the derivation (PROTOCOL §14), and a push meanwhile commits.
		s.Store.CheckpointWAL(ctx, "staged derivation")
	}
	d.rep.Attempts = d.attempt
	d.rep.Dirty = len(d.dirty)
	d.rep.Duration = time.Since(started)
	switch from {
	case "base":
		stagedDerivations.base.Add(1)
	case "checkpoint":
		stagedDerivations.checkpoint.Add(1)
	default:
		stagedDerivations.empty.Add(1)
	}
	rep := d.rep
	lastDerivation.Store(&rep)
	return d.rep, nil
}

// checkpoint is where the derivation starts (PROTOCOL §17.14, "Where it
// starts"), always before every entry it joins: the restore checkpoint it
// was given, or the latest restore's when the account's library was settled
// in it and nothing it places lies at or before its head; else the
// library's replay base when its file is present and on the chain and
// nothing it joins changes what the base holds (HeldReachBase); else an
// empty base (refused for a compacted account, whose bodies before F are
// gone).
func (d *derivation) checkpoint(ctx context.Context) (string, string, error) {
	if d.opt.checkpoint != "" {
		return "checkpoint", d.opt.checkpoint, nil
	}
	from, path := "empty", ""
	err := d.s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(d.accountID)
		if p, hB, ok, err := acct.RestoreCheckpoint(); err != nil || !d.opt.restore {
			if err != nil {
				return err
			}
		} else if ok {
			from, path, d.opt.checkpointAt = "checkpoint", p, hB
			return nil
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		st, ok, err := acct.BaseState()
		if err != nil {
			return err
		}
		if ok && st.LogID == head.LogID && d.s.Store.HasBaseFile(d.accountID, st.LogID) {
			on, err := acct.BaseOnChain(st)
			if err != nil {
				return err
			}
			namespace, err := acct.Namespace()
			if err != nil {
				return err
			}
			// The base is a start only before every entry the derivation
			// joins: on a compacted account the floor guard refused the
			// others; on one not compacted, whose history is whole, they
			// are joined, and one that reaches the base starts the
			// derivation before it.
			_, compacted, err := acct.CompactionState()
			if err != nil {
				return err
			}
			reach := false
			if !compacted {
				if reach, err = acct.HeldReachBase(st); err != nil {
					return err
				}
			}
			if on && st.Namespace == namespace && !reach {
				from, path = "base", d.s.Store.BasePath(d.accountID, st.LogID)
				d.recorded = &st
				return nil
			}
		}
		if compacted, err := acct.HasCompactedBodies(); err != nil {
			return err
		} else if compacted {
			return fmt.Errorf("%w (%w)", ErrDerivationBlocked, storage.ErrCompacted)
		}
		return nil
	})
	return from, path, err
}

// startCheckpoint records, in a staging file cloned from a restore
// checkpoint, the replay state the checkpoint is: the library at the
// backup's head, nothing waiting, nothing consumed (a settled library,
// PROTOCOL §17.14).
func (d *derivation) startCheckpoint(ctx context.Context) error {
	return d.st.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(d.accountID)
		head, err := acct.ArchiveHead()
		if err != nil {
			return err
		}
		namespace, err := acct.Namespace()
		if err != nil {
			return err
		}
		at := d.opt.checkpointAt
		c, _, err := acct.CommitHeader(at.Seq)
		if err != nil {
			return err
		}
		return acct.PutBaseState(storage.BaseState{LogID: head.LogID, Namespace: namespace, At: at, Digest: c.Digest, Last: at,
			Consumed: map[string]storage.Revision{}})
	})
}

// stagingService is a service over the staging store (the replay's code
// runs there as in a base advance).
func (d *derivation) stagingService() *Service {
	return &Service{Store: d.st, Registry: d.s.Registry, Box: d.s.Box, Now: d.s.Now, Random: d.s.Random, StagingThreshold: -1}
}

// advance continues the staging file's replay to the archive's head, as a
// replay base's advance does (the full replay's own code over the entries
// after its position, with the held entries), recording the scopes it
// writes, and commits it: the pre-end checkpoint at the head it returns.
func (d *derivation) advance(ctx context.Context) (storage.Head, error) {
	var head storage.Head
	dirty := map[string]bool{}
	walked, placing := 0, int64(0)
	err := d.st.Write(ctx, func(tx *storage.WriteTx) error {
		tx.Uninterruptible()
		clear(dirty)
		walked, placing = 0, 0
		acct := tx.Account(d.accountID)
		if err := acct.CopyAccountRow(); err != nil {
			return err
		}
		if err := tx.SuspendViewCapture(d.accountID); err != nil {
			return err
		}
		if err := acct.TrackStage(); err != nil {
			return err
		}
		if d.held {
			if err := acct.HoldJoins(); err != nil {
				return err
			}
		}
		h, err := acct.ArchiveHead()
		if err != nil {
			return err
		}
		head = h
		cur, has, err := acct.BaseState()
		if err != nil {
			return err
		}
		if !has {
			namespace, err := acct.Namespace()
			if err != nil {
				return err
			}
			cur = storage.BaseState{LogID: h.LogID, Namespace: namespace, Consumed: map[string]storage.Revision{}}
		}
		if cur.LogID != h.LogID {
			return fmt.Errorf("%w: the library changed during its derivation", storage.ErrImportChanged)
		}
		if r := d.recorded; r != nil && d.attempt == 1 {
			// The clone is the base the main file records (the same library,
			// namespace, position and commit digest), never another file.
			if !has || cur.LogID != r.LogID || cur.Namespace != r.Namespace || cur.At != r.At || !bytes.Equal(cur.Digest, r.Digest) {
				return errors.New("protocol: the replay base file is not the base the main file records")
			}
		}
		to := storage.Revision{Epoch: h.Epoch, Seq: h.Seq}
		if has && cur.At == to {
			return nil
		}
		// What a provisional resolution resolved, decided again since: it is
		// made again at the new head (the final attempt releases the writer).
		if dec := d.opt.decided; dec != nil {
			if touched, err := dec.touched(acct, cur.At, to); err != nil {
				return err
			} else if touched {
				return &errResolve{}
			}
		}
		if d.opt.progress != nil {
			if placing, _, err = acct.EntriesBetween(cur.At, to); err != nil {
				return err
			}
			d.opt.progress.total.Add(placing)
		}
		next, n, err := d.stagingService().continueBase(acct, d.accountID, cur, to, func(scope string) {
			if d.opt.dropDirty == nil || !d.opt.dropDirty(d.attempt, scope) {
				dirty[scope] = true
			}
		})
		if err != nil {
			return err
		}
		walked = n
		if err := acct.PutBaseState(next); err != nil {
			return err
		}
		return acct.NoteStageDirty(slices.Sorted(maps.Keys(dirty)))
	})
	if err != nil {
		if d.opt.progress != nil {
			d.opt.progress.total.Add(-placing)
		}
		return head, err
	}
	d.rep.Entries += walked
	if d.opt.progress != nil {
		d.opt.progress.done.Add(placing)
	}
	for k := range dirty {
		d.stepDirty[k], d.dirty[k] = true, true
	}
	d.rep.Written = append(d.rep.Written, slices.Sorted(maps.Keys(dirty)))
	d.at = head
	return head, nil
}

// resultTables are the tables a scope's refold writes, whose rows the
// output file keeps per owner (resultOwner).
var resultTables = []string{"records", "queue_events"}

// endScope restricts a final attempt's comparison: to the rows the staging
// file noted since a mark (before its catch-up), and keys.
type endScope struct {
	since storage.StageMark
	keys  storage.StageKeys
}

// lastAttempt is the attempt before the final one.
func (d *derivation) lastAttempt() int {
	if d.opt.movedHead > 0 {
		return 1 + d.opt.movedHead
	}
	return 1 + movedHeadAttempts
}

// resultOwner is the owner of the records a scope's refold publishes: its
// episode for an episode's scope (whichever generation), else the scope.
func resultOwner(scope string) string {
	if rest, ok := strings.CutPrefix(scope, "episode:"); ok {
		// generation IDs and episode IDs both contain one ':' ("g1:…", "e1:…").
		if parts := strings.SplitN(rest, ":", 3); len(parts) == 3 {
			return "episode:" + parts[2]
		}
	}
	return scope
}

// endPass runs the end of the replay on the pre-end checkpoint, in a
// transaction of the staging file that is rolled back, and returns the
// publication: the entries joined anyway, the refold of the scopes the rule
// names (the others' results from the output file), the queue's
// publication, and the rows that then differ from the main file's.
func (d *derivation) endPass(ctx context.Context, only *endScope) (*storage.StagePlan, error) {
	var plan *storage.StagePlan
	var refolded []string
	reused := 0
	ja := map[string][]string{}
	share := map[string]bool{}
	var jaAll []string
	var mismatches []string
	err := d.st.Write(ctx, func(tx *storage.WriteTx) error {
		tx.Uninterruptible()
		refolded, reused, jaAll, mismatches = nil, 0, nil, nil
		clear(ja)
		clear(share)
		acct := tx.Account(d.accountID)
		if err := tx.SuspendViewCapture(d.accountID); err != nil {
			return err
		}
		if err := acct.TrackStage(); err != nil {
			return err
		}
		start, err := acct.StageMark(nil)
		if err != nil {
			return err
		}
		if d.held {
			if err := acct.HoldJoins(); err != nil {
				return err
			}
		}
		cur, has, err := acct.BaseState()
		if err != nil {
			return err
		}
		if !has {
			return errors.New("protocol: the derivation's staging file has no replay state")
		}
		namespace, err := acct.Namespace()
		if err != nil {
			return err
		}
		ss := d.stagingService()
		report := &RebuildReport{}
		r := newBaseRebuilder(ss, acct, d.accountID, namespace, report, cur)
		walking := true
		endDirty := map[string]bool{}
		r.sink = func(scope string) {
			if !walking {
				return
			}
			endDirty[scope] = true
			if r.joining == "" {
				share[scope] = true
			} else if !slices.Contains(ja[scope], r.joining) {
				ja[scope] = append(ja[scope], r.joining)
			}
		}
		waiting, err := r.restoreWaiting(cur.Waiting)
		if err != nil {
			return err
		}
		if d.opt.decided != nil {
			// The provisional resolutions decided, at the publication's rank,
			// are the archive's last entries.
			at, end := storage.Revision{Epoch: d.at.Epoch, Seq: d.at.Seq}, storage.AtPublication
			if err := r.indexBase(&at, &end); err != nil {
				return err
			}
			if waiting, _, err = r.walkEntries(waiting); err != nil {
				return err
			}
			if r.p != nil {
				if err := r.p.flushDirty(); err != nil {
					return err
				}
			}
		}
		if _, err := r.endWalk(waiting); err != nil {
			return err
		}
		if r.err != nil {
			return r.err
		}
		walking = false
		jaAll = slices.Clone(r.joinedAnyway)
		slices.Sort(jaAll)
		mismatches = slices.Clone(report.Mismatches)
		// The scopes to end: every scope when the derivation is the oracle,
		// else the dirty set (the replay's since the checkpoint, and the end
		// walk's).
		var scopes []string
		if d.opt.refoldAll {
			if scopes, err = acct.ScopesWithPrefix(""); err != nil {
				return err
			}
		} else {
			all, err := acct.StageDirty()
			if err != nil {
				return err
			}
			set := map[string]bool{}
			for _, s := range all {
				set[s] = true
			}
			for s := range endDirty {
				set[s] = true
			}
			scopes = slices.Sorted(maps.Keys(set))
		}
		jaChanged := !slices.Equal(jaAll, d.prevJAAll)
		before, err := acct.StageMark(nil)
		if err != nil {
			return err
		}
		refoldedKeys := storage.StageKeys{} // the result rows this end pass's refolds wrote
		// A result is kept per owner of the records its refolds publish: an
		// episode's scopes (one per generation) publish the same episode's
		// records, as the live generation shows them, so they are refolded
		// or reused together, never one generation's result for another's.
		var owners []string
		members := map[string][]string{}
		for _, scope := range scopes {
			o := resultOwner(scope)
			if _, ok := members[o]; !ok {
				owners = append(owners, o)
			}
			members[o] = append(members[o], scope)
		}
		for _, o := range owners {
			group := members[o]
			refold := d.opt.refoldAll || d.attempt == 1 || !d.reusable
			forced := false
			for _, scope := range group {
				if !d.results[scope] || d.stepDirty[scope] {
					refold = true
				}
				if d.attempt > 1 && d.results[scope] && d.opt.forceReuse != nil && d.opt.forceReuse(scope) {
					forced = true
				}
			}
			if refold && forced {
				refold = false
			} else if !refold {
				// PROTOCOL §17.14 step 3 (ii): a different set of entries
				// joined anyway touches it.
				for _, scope := range group {
					a, b := slices.Sorted(slices.Values(ja[scope])), slices.Sorted(slices.Values(d.prevJA[scope]))
					refold = refold || !slices.Equal(a, b) || jaChanged && (share[scope] || d.prevJAShare[scope])
				}
			}
			if !refold {
				changes, ok, err := d.out.result(o)
				if err != nil {
					return err
				}
				if ok {
					if err := acct.ApplyStagedChanges(changes); err != nil {
						return err
					}
					reused += len(group)
					continue
				}
			}
			mark, err := acct.StageMark(resultTables)
			if err != nil {
				return err
			}
			// The owner's result: every record its refolds publish (as it
			// stands after them, changed or not) and the rows of the result
			// tables they changed.
			var keys [][3]string
			r.published = func(entity, id, group string) { keys = append(keys, [3]string{entity, id, group}) }
			for _, scope := range group {
				if err = r.refold([]string{scope}); err != nil {
					break
				}
			}
			r.published = nil
			if err != nil {
				return err
			}
			changes, err := acct.StageChangesSince(mark, resultTables)
			if err != nil {
				return err
			}
			records, err := acct.StagedRecords(keys)
			if err != nil {
				return err
			}
			changes = append(records, changes...)
			for _, c := range changes {
				refoldedKeys[c.Table] = append(refoldedKeys[c.Table], c.Key)
			}
			if err := d.out.putResult(d.attempt, o, changes); err != nil {
				return err
			}
			for _, scope := range group {
				d.results[scope] = true
			}
			refolded = append(refolded, group...)
		}
		after, err := acct.StageMark(nil)
		if err != nil {
			return err
		}
		for t, n := range after {
			if !slices.Contains(resultTables, t) && n != before[t] {
				// A refold wrote a table whose rows the output file does not
				// keep per scope: no result is reused from now on.
				d.reusable = false
			}
		}
		// The end steps' provisional resolutions (made at the head's next
		// rank, ranked at the publication's when staged): the derivation runs
		// again with what they decided, so the registrations' dependents
		// derive at their places. An attempt after a moved head makes again
		// only those its catch-up needs.
		if d.pending.Resolutions {
			rank := storage.Revision{Epoch: d.at.Epoch, Seq: d.at.Seq + 1}
			b := &commitBuilder{key: d.key, ids: map[string]bool{}, random: d.s.random()}
			if err := ss.endSteps(acct, d.accountID, rank, d.s.Now().UnixMilli(), b, RecoveryEndSteps{Resolutions: true}); err != nil {
				return err
			}
			if len(b.decisions) > 0 {
				dec := &endDecisions{at: storage.Revision{Epoch: d.at.Epoch, Seq: d.at.Seq}}
				if d.opt.decided != nil {
					dec.rows, dec.bodies = slices.Clone(d.opt.decided.rows), slices.Clone(d.opt.decided.bodies)
				}
				for _, body := range b.decisions {
					id, _ := body["decision_id"].(string)
					row, err := acct.ArchivedDecision(id)
					if err != nil {
						return err
					}
					row.Epoch, row.Seq, row.PubEpoch, row.PubSeq = storage.AtPublication.Epoch, storage.AtPublication.Seq, storage.AtPublication.Epoch,
						storage.AtPublication.Seq
					dec.rows, dec.bodies = append(dec.rows, row), append(dec.bodies, body)
				}
				return &errResolve{decided: dec}
			}
		}
		if err := r.publishAll(&commitBuilder{ids: map[string]bool{}, random: r}); err != nil {
			return err
		}
		// The rows the staging file wrote, other than the result rows the
		// loop above kept from earlier attempts: everything noted, except
		// result rows noted in the loop, and the result rows refolds wrote.
		wrote := func(since storage.StageMark) (storage.StageKeys, error) {
			loop := [2]storage.StageMark{{}, {}}
			for _, t := range resultTables {
				loop[0][t], loop[1][t] = before[t], after[t]
			}
			keys, err := acct.StageTouchedSince(since, [][2]storage.StageMark{loop})
			if err == nil {
				keys.Add(refoldedKeys)
			}
			return keys, err
		}
		var keys storage.StageKeys
		if only != nil {
			// The rows that can differ since the last attempt's plan: those
			// that differed then, those the main file wrote since, and those
			// the staging file wrote in the last attempt's end pass and in
			// this attempt (other than results kept).
			if keys, err = wrote(only.since); err != nil {
				return err
			}
			keys.Add(only.keys)
		}
		if d.window {
			if d.lastWrote, err = wrote(start); err != nil {
				return err
			}
		}
		if plan, err = acct.StagePlan(keys); err != nil {
			return err
		}
		return errStageRollback
	})
	if err != nil && !errors.Is(err, errStageRollback) {
		return nil, err
	}
	if err := d.out.putJoinedAnyway(d.attempt, jaAll); err != nil {
		return nil, err
	}
	slices.Sort(refolded)
	d.rep.Refolded = append(d.rep.Refolded, refolded)
	d.rep.Reused += reused
	d.rep.JoinedAnyway, d.rep.Mismatches = jaAll, mismatches
	d.prevJA, d.prevJAAll, d.prevJAShare = map[string][]string{}, jaAll, map[string]bool{}
	for k, v := range ja {
		d.prevJA[k] = v
	}
	for k := range share {
		d.prevJAShare[k] = true
	}
	d.stepDirty = map[string]bool{}
	d.rep.Touched, d.rep.Moved = plan.Touched, plan.Moved
	if d.window {
		d.last = plan
	}
	return plan, nil
}

// publishIn writes the plan into the main file in the caller's transaction
// if the head is still the one the staging file replayed to, then the rest
// of the publication (publish).
func (d *derivation) publishIn(tx *storage.WriteTx, plan *storage.StagePlan, at storage.Head) error {
	acct := tx.Account(d.accountID)
	head, err := acct.Head()
	if err != nil {
		return err
	}
	if head.LogID != at.LogID || head.Epoch != at.Epoch || head.Seq != at.Seq || !bytes.Equal(head.Digest, at.Digest) {
		return errHeadMoved
	}
	lost, err := acct.PublishStagePlan(plan)
	if err != nil {
		return err
	}
	d.rep.Plan = nil
	for _, t := range plan.Tables {
		if n := len(t.Deletes) + len(t.Updates) + len(t.Inserts); n > 0 {
			d.rep.Plan = append(d.rep.Plan, fmt.Sprintf("%s -%d ~%d +%d", t.Table, len(t.Deletes), len(t.Updates), len(t.Inserts)))
		}
	}
	changed, removed := plan.Records()
	if d.opt.check && len(changed)+len(removed) > 0 {
		return &BaseDiffersError{Records: len(changed) + len(removed), Plan: d.rep.Plan}
	}
	d.rep.Changed, d.rep.LostRows, d.rep.Rows, d.rep.Head = recordChanges(changed, removed), lost, plan.Rows(), head
	b := &commitBuilder{key: d.key, ids: map[string]bool{}, random: d.s.random()}
	for _, rec := range d.rep.Changed {
		b.record(rec)
	}
	d.finished = b
	return d.publish(acct, b)
}

// publish ends every staged derivation's publication, in its transaction:
// the held entries into the archive, the provisional resolutions the end
// pass made (the commit's first decisions, as a request's own), the
// unification the pending derivation asked for at the head it publishes on,
// the queue's publication over the whole replay (no commit publishes keys
// that differ from the replay's order), one commit, the pending row, and
// what the account holds back.
func (d *derivation) publish(acct *storage.AccountTx, b *commitBuilder) error {
	if d.opt.rebuild && d.rep.LostRows > 0 {
		return ErrRebuildMismatch
	}
	now := d.s.Now().UnixMilli()
	rev, err := acct.NextRevision()
	if err != nil {
		return err
	}
	accepted, decisions, err := acct.PublishJoined(rev)
	if err != nil {
		return err
	}
	if dec := d.opt.decided; dec != nil {
		for i, row := range dec.rows {
			body := maps.Clone(dec.bodies[i])
			if row.Decision, err = b.sign(d.accountID, rev, body); err != nil {
				return err
			}
			row.Epoch, row.Seq, row.PubEpoch, row.PubSeq = rev.Epoch, rev.Seq, rev.Epoch, rev.Seq
			if err := acct.InsertDecision(row); err != nil {
				return err
			}
			b.decisions = append(b.decisions, body)
		}
	}
	steps := RecoveryEndSteps{Resolutions: d.pending.Resolutions, Unify: d.pending.Unify}
	if err := d.s.endSteps(acct, d.accountID, rev, now, b, RecoveryEndSteps{Unify: steps.Unify}); err != nil {
		return err
	}
	namespace, err := acct.Namespace()
	if err != nil {
		return err
	}
	if err := d.s.publishQueue(&ApplyContext{Account: acct, AccountID: d.accountID, Namespace: namespace, NormalizedTime: now, ReceiveTime: now,
		Revision: rev, commit: b}, true, d.opt.rebuild || steps != RecoveryEndSteps{}); err != nil {
		return err
	}
	if err := settleRecords(acct, b); err != nil {
		return err
	}
	if d.opt.check && len(b.records) > 0 {
		return &BaseDiffersError{Records: len(b.records), Plan: d.rep.Plan}
	}
	for _, a := range accepted {
		b.accepted = append(b.accepted, a.(map[string]any))
	}
	for _, x := range decisions {
		b.decisions = append(b.decisions, x.(map[string]any))
	}
	if len(b.accepted) > 0 || len(b.decisions) > 0 || len(b.records) > 0 {
		if _, _, err := acct.AppendCommit(b.body()); err != nil {
			return err
		}
		d.rep.Committed = true
	}
	if d.pending.Mark > 0 {
		if _, err := acct.ClearDerivation(d.pending.Mark); err != nil {
			return err
		}
	}
	if d.opt.check {
		return nil // a check joins nothing and changes no record: no derivation to record
	}
	return acct.EndDerivation()
}

// finalAttempt is the bounded final attempt (PROTOCOL §17.14 step 4): it
// holds the main file's writer for its catch-up, end pass and publication,
// so no push moves the head meanwhile. A catch-up over the budget is
// errOverBudget, before anything is replayed.
func (d *derivation) finalAttempt(ctx context.Context) error {
	began := time.Now()
	err := d.s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(d.accountID)
		head, err := acct.Head()
		if err != nil {
			return err
		}
		entries, size, err := acct.EntriesBetween(storage.Revision{Epoch: d.at.Epoch, Seq: d.at.Seq}, storage.Revision{Epoch: head.Epoch, Seq: head.Seq})
		if err != nil {
			return err
		}
		budget := int64(FinalAttemptEntries)
		if d.opt.finalEntries > 0 {
			budget = int64(d.opt.finalEntries)
		}
		if entries > budget || size > FinalAttemptBytes {
			return errOverBudget
		}
		// The rows that can differ since the last attempt (endScope); every
		// row when the main file's writes since were not all recorded (a
		// connection that replaced the one recording them).
		written, recorded, err := tx.DerivedWrites(d.accountID)
		if err != nil {
			return err
		}
		if err := tx.StopRecordingDerivedWrites(d.accountID); err != nil {
			return err
		}
		d.window = false
		var scope *endScope
		if recorded && d.last != nil {
			scope = &endScope{keys: d.last.Keys()}
			scope.keys.Add(written)
			scope.keys.Add(d.lastWrote)
			if err := d.st.Write(ctx, func(stx *storage.WriteTx) error {
				var err error
				scope.since, err = stx.Account(d.accountID).StageMark(nil)
				return err
			}); err != nil {
				return err
			}
		}
		at, err := d.advance(ctx)
		if err != nil {
			return err
		}
		endStarted := time.Now()
		plan, err := d.endPass(ctx, scope)
		d.rep.EndPass += time.Since(endStarted)
		if err != nil {
			return err
		}
		d.rep.Final = true
		return d.publishIn(tx, plan, at)
	})
	d.rep.Locked = time.Since(began)
	if err == nil {
		d.recording = false // its triggers went with the commit (a rollback keeps them)
	}
	return err
}

// ---- the output file

// derivationOutput is a derivation's output file (PROTOCOL §17.14 step 2):
// each owner's end-pass result and each attempt's joined-anyway entries,
// written through its own connection, outside the staging file's
// transactions.
type derivationOutput struct {
	db *sql.DB
}

func openDerivationOutput(path string) (*derivationOutput, error) {
	_ = os.Remove(path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`PRAGMA journal_mode = WAL`,
		`CREATE TABLE owner_result (owner TEXT PRIMARY KEY, attempt INTEGER NOT NULL, changes BLOB NOT NULL)`,
		`CREATE TABLE joined_anyway (attempt INTEGER NOT NULL, entry_id TEXT NOT NULL, PRIMARY KEY (attempt, entry_id))`,
	} {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &derivationOutput{db: db}, nil
}

func (o *derivationOutput) close() { o.db.Close() }

func init() {
	// The values a published row holds (storage.StagedRow).
	gob.Register([]byte(nil))
	gob.Register(int64(0))
	gob.Register(float64(0))
	gob.Register("")
}

func (o *derivationOutput) putResult(attempt int, owner string, changes []storage.StagedChange) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(changes); err != nil {
		return err
	}
	_, err := o.db.Exec(`INSERT OR REPLACE INTO owner_result (owner, attempt, changes) VALUES (?, ?, ?)`, owner, attempt, buf.Bytes())
	return err
}

// result is an owner's last end-pass result (false: none).
func (o *derivationOutput) result(owner string) ([]storage.StagedChange, bool, error) {
	var data []byte
	err := o.db.QueryRow(`SELECT changes FROM owner_result WHERE owner = ?`, owner).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	var out []storage.StagedChange
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&out); err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func (o *derivationOutput) putJoinedAnyway(attempt int, ids []string) error {
	for _, id := range ids {
		if _, err := o.db.Exec(`INSERT OR IGNORE INTO joined_anyway (attempt, entry_id) VALUES (?, ?)`, attempt, id); err != nil {
			return err
		}
	}
	return nil
}

// ---- pending derivations

// derivesStaged reports whether the account's derivations are staged: it
// has a replay base, its history is compacted, or (StagingThreshold) its
// archive is large or its history concentrated. Otherwise the transaction
// that changed its archive derives it in place.
func (s *Service) derivesStaged(acct *storage.AccountTx) (bool, error) {
	st, ok, err := acct.BaseState()
	if err != nil {
		return false, err
	}
	if ok && s.Store.HasBaseFile(acct.AccountID(), st.LogID) {
		return true, nil
	}
	if compacted, err := acct.HasCompactedBodies(); err != nil || compacted {
		return compacted, err
	}
	threshold := s.stagingThreshold()
	if threshold < 0 {
		return false, nil
	}
	size, concentration, err := acct.RebuildCost()
	if err != nil {
		return false, err
	}
	return size >= threshold || (s.StagingThreshold == 0 && concentration >= StagingConcentration), nil
}

// deriveNow runs the account's pending derivations, staged, in the
// caller's goroutine but on the server's lifetime (a request that goes
// away doesn't stop them), and returns the last one's report. One that
// fails, or finds the account's rebuild claim taken, is tried again in the
// background (retryDerivations).
func (s *Service) deriveNow(accountID string) (DerivationReport, error) {
	rep, err := s.derivePendingAll(accountID)
	if err != nil && !errors.Is(err, ErrDerivationBlocked) {
		s.retryDerivations(accountID)
	}
	return rep, err
}

// derivePendingAll derives the account while a derivation is pending (each
// pass takes in every change committed before it), under its rebuild
// claim.
func (s *Service) derivePendingAll(accountID string) (DerivationReport, error) {
	var last DerivationReport
	ctx := s.recoveryJobs().lifetime()
	// Nothing pending: the account's rebuild claim is not taken (an upload
	// meanwhile would be answered busy for nothing).
	if pending, err := s.DerivationPending(ctx, accountID); err != nil || !pending {
		return last, err
	}
	release, ok := s.claimRebuild(accountID)
	if !ok {
		return last, errRebuildClaimed
	}
	defer release()
	reg, progress := s.recoveryJobs(), &derivationProgress{}
	reg.mu.Lock()
	reg.deriving[accountID] = progress
	reg.mu.Unlock()
	defer func() {
		reg.mu.Lock()
		delete(reg.deriving, accountID)
		reg.mu.Unlock()
	}()
	for {
		var pending bool
		if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			_, pending, err = r.Account(accountID).PendingDerivation()
			return err
		}); err != nil || !pending {
			return last, err
		}
		rep, err := s.deriveStaged(ctx, accountID, derivationOptions{restore: true, progress: progress})
		last = rep
		if err != nil {
			slog.Warn("recovery: a staged derivation did not publish; it stays pending", "account", accountID, "error", err)
			return last, err
		}
	}
}

// retryDerivations is the account's one background runner of pending
// derivations: it derives at once, then after each failure waits twice as
// long as the last time (up to a minute), until nothing is pending, the
// derivation cannot go ahead, or the server stops. Asked again while it
// runs, it derives once more before it ends.
func (s *Service) retryDerivations(accountID string) {
	reg := s.recoveryJobs()
	reg.mu.Lock()
	if _, running := reg.retrying[accountID]; running {
		reg.retrying[accountID] = true // it derives again before it ends
		reg.mu.Unlock()
		return
	}
	reg.retrying[accountID] = false
	ctx, wait := reg.ctx, reg.backoff
	reg.wg.Add(1)
	reg.mu.Unlock()
	if wait <= 0 {
		wait = time.Second
	}
	// done ends the runner unless a rerun was asked meanwhile.
	done := func() bool {
		reg.mu.Lock()
		defer reg.mu.Unlock()
		if reg.retrying[accountID] && ctx.Err() == nil {
			reg.retrying[accountID] = false
			return false
		}
		delete(reg.retrying, accountID)
		return true
	}
	go func() {
		defer reg.wg.Done()
		for {
			_, err := s.derivePendingAll(accountID)
			if err != nil && !errors.Is(err, ErrDerivationBlocked) && !errors.Is(err, storage.ErrClosed) && ctx.Err() == nil {
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
				wait = min(2*wait, time.Minute)
				continue
			}
			_ = s.jobPoint("derivations idle")
			if done() {
				return
			}
		}
	}()
}

// DerivationHooks are a test's hooks into every staged derivation.
type DerivationHooks struct {
	// BeforePublish runs after each end pass, before its publication (a
	// push here moves the head).
	BeforePublish func(attempt int) error
	// DropDirty keeps a scope an attempt's replay writes out of the dirty
	// set; ForceReuse keeps a scope's earlier result where the rule refolds
	// it (mutations the tests must catch).
	DropDirty  func(attempt int, scope string) bool
	ForceReuse func(scope string) bool
	// FinalAttemptEntries replaces the final attempt's budget of entries.
	FinalAttemptEntries int
}

type derivationHooks struct {
	beforePublish func(int) error
	dropDirty     func(int, string) bool
	forceReuse    func(string) bool
	finalEntries  int
}

var derivationHook atomic.Pointer[derivationHooks]

// SetDerivationHooksForTest sets (nil: clears) the hooks of every staged
// derivation.
func SetDerivationHooksForTest(h *DerivationHooks) {
	if h == nil {
		derivationHook.Store(nil)
		return
	}
	derivationHook.Store(&derivationHooks{beforePublish: h.BeforePublish, dropDirty: h.DropDirty, forceReuse: h.ForceReuse,
		finalEntries: h.FinalAttemptEntries})
}

// DeriveFromCheckpointForTest derives the account staged from a restore
// checkpoint file (a copy of the main file at the backup's head at, of a
// settled library) and publishes it as any staged derivation does.
func (s *Service) DeriveFromCheckpointForTest(ctx context.Context, accountID, path string, at storage.Revision) (DerivationReport, error) {
	release, ok := s.claimRebuild(accountID)
	if !ok {
		return DerivationReport{}, errRebuildClaimed
	}
	defer release()
	return s.deriveStaged(ctx, accountID, derivationOptions{checkpoint: path, checkpointAt: at})
}

// RetryDerivationsForTest starts the account's background runner of
// pending derivations (retryDerivations).
func (s *Service) RetryDerivationsForTest(accountID string) { s.retryDerivations(accountID) }

// DerivationPending reports whether the account has a pending derivation.
func (s *Service) DerivationPending(ctx context.Context, accountID string) (bool, error) {
	var pending bool
	err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		_, pending, err = r.Account(accountID).PendingDerivation()
		return err
	})
	return pending, err
}
