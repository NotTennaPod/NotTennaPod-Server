package ops

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Compaction (PROTOCOL §17.4): an account's bodies published at or before
// the recovery floor F are replaced by their compact form, in transactions
// of a bounded size, each resumable. It refolds nothing, publishes no record
// and appends no commit: every reader of a deleted body is given its compact
// form, checked against the body before the body goes.

// Compaction's transaction budget (PROTOCOL §17.4 step 2).
const (
	CompactionMaxRows  = 2000
	CompactionMaxBytes = 4 << 20
	// CompactionWindow is the detailed window: the horizon and the log floor
	// are this far before now.
	CompactionWindow = 30 * 24 * time.Hour
)

// ErrCompactionOff is returned when compaction is turned off
// (--compaction off).
var ErrCompactionOff = errors.New("ops: compaction is turned off")

// keptTypes are the decision types whose bodies are kept for the life of the
// library (PROTOCOL §17.3): few, and read whole.
var keptTypes = map[string]bool{
	"podcast.resolution": true, "podcast.alias": true, "podcast.moved": true, "podcast.merge": true, "episode.merge": true,
	"episode.guid_change": true, "episode.occurrence_mapping": true, "import.manifest": true,
}

// keptFactTypes are the fact types whose bodies are kept for the life of
// the library (PROTOCOL §17.3): the registrations, one per subscription.
// Their admission reads the payload whenever a resolution of theirs is
// admitted, a provisional one in a recovery's derivation included.
var keptFactTypes = map[string]bool{"podcast.subscribe": true, "podcast.register_preview": true}

// CompactOptions are a run's floor and bounds. Compaction is not scheduled by
// the server yet: its callers (tests, the first compaction) give F.
type CompactOptions struct {
	// F is the recovery floor to compact through (PROTOCOL §17.6): every body
	// published at or before it is compacted. It is clamped to the log floor
	// and to the replay base's F, and never moves back.
	F [2]int64
	// Horizon is the late gate to publish; 0 is now − 30 days.
	Horizon int64
	// LogFloor is the first log commit to keep; 0 is the first commit at or
	// after now − 30 days.
	LogFloor int64
	// MaxRows and MaxBytes bound each transaction (0: the defaults).
	MaxRows, MaxBytes int
	// Off is --compaction off: no run starts and nothing is removed.
	Off bool
	// Gate, when set, is the account gate of PROTOCOL §17.1 (every
	// installation seen in 30 days has declared protocol 2): a non-empty
	// reason holds the run.
	Gate func(acct *storage.AccountTx) (string, error)

	// Test seams.
	afterTx func(phase string) error // runs after each committed transaction; an error ends the run as a crash would
	fault   func(check string) bool  // a row check that fails (CompactionRowCheckInjectedFailure)
	mutate  string                   // an extractor that writes a wrong form and skips its check (CompactionExtractorMutation)
	reading func()                   // runs while an import's summary is read
}

// CompactReport is what a run did.
type CompactReport struct {
	Held         string // why the run did not start or stopped at the gate ("" when it ran)
	Folded       int64  // nodes compacted
	Kept         int64  // nodes whose row check failed: their bodies are kept
	Freed        int64  // body bytes deleted
	LogDeleted   int    // log commits deleted below the log floor
	Transactions int
	TotalRows    int // rows written or deleted, all transactions
	MaxRows      int // the largest transaction's rows written or deleted
	MaxBytes     int // and its bytes
	Sampled      int // scopes refolded by the sample
	Mismatches   []string
	Large        int // nodes compacted by the large-node steps
}

// Compact runs (or resumes) one compaction of an account (PROTOCOL §17.4).
func Compact(ctx context.Context, svc *protocol.Service, accountID string, opt CompactOptions) (CompactReport, error) {
	if opt.Off || svc.CompactionOff {
		return CompactReport{Held: "off"}, ErrCompactionOff
	}
	if opt.MaxRows <= 0 {
		opt.MaxRows = CompactionMaxRows
	}
	if opt.MaxBytes <= 0 {
		opt.MaxBytes = CompactionMaxBytes
	}
	opt.MaxRows = max(opt.MaxRows, 2)
	r := &compactor{svc: svc, account: accountID, opt: opt, touched: map[string]bool{}, summaries: map[string]*importSummaryRead{}}
	err := r.run(ctx)
	return r.report, err
}

type compactor struct {
	svc       *protocol.Service
	account   string
	namespace string
	opt       CompactOptions
	rec       storage.CompactionRun
	report    CompactReport
	touched   map[string]bool // scopes whose contributions this run re-encoded (the sample's candidates)
	summaries map[string]*importSummaryRead
}

// errHeld ends a run at its gate.
type errHeld struct{ reason string }

func (e errHeld) Error() string { return "ops: compaction held: " + e.reason }

func (r *compactor) run(ctx context.Context) error {
	if err := r.open(ctx); err != nil {
		var held errHeld
		if errors.As(err, &held) {
			r.report.Held = held.reason
			return nil
		}
		return err
	}
	for {
		var err error
		switch r.rec.Phase {
		case "evidence", "large":
			err = r.evidence(ctx)
		case "log":
			err = r.log(ctx)
		case "sample":
			err = r.sample(ctx)
		case "report":
			return r.finish(ctx)
		default:
			return fmt.Errorf("ops: compaction run in phase %q", r.rec.Phase)
		}
		if err != nil {
			var held errHeld
			if errors.As(err, &held) {
				r.report.Held = held.reason
				return nil
			}
			return err
		}
	}
}

// write runs one transaction of the run and counts it.
func (r *compactor) write(ctx context.Context, phase string, fn func(acct *storage.AccountTx, b *txBudget) error) error {
	var b txBudget
	err := r.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		b = txBudget{}
		tx.Uninterruptible()
		acct := tx.Account(r.account)
		if err := r.gate(acct); err != nil {
			return err
		}
		return fn(acct, &b)
	})
	if err != nil {
		return err
	}
	b.add(1, 0) // the run's record or the large node's state
	r.report.Transactions++
	r.report.TotalRows += b.rows
	r.report.MaxRows = max(r.report.MaxRows, b.rows)
	r.report.MaxBytes = max(r.report.MaxBytes, b.bytes)
	if r.opt.afterTx != nil {
		return r.opt.afterTx(phase)
	}
	return nil
}

// txBudget counts one transaction's rows written or deleted and the bytes
// it writes (a deleted body counts as one row: it frees pages and writes few);
// write adds the state row each transaction writes.
type txBudget struct{ rows, bytes int }

func (b *txBudget) add(rows, bytes int) { b.rows += rows; b.bytes += bytes }

// gate is step 0, re-checked in every transaction that writes: F frozen (a
// recovery open, or a derivation pending: storage.BaseFrozen), an import or
// the account gate holds the account.
func (r *compactor) gate(acct *storage.AccountTx) error {
	if held, err := acct.ImportHolds(); err != nil {
		return err
	} else if held {
		return errHeld{"an import holds the account"}
	}
	if why, err := acct.BaseFrozen(); err != nil {
		return err
	} else if why != "" {
		return errHeld{why}
	}
	if r.opt.Gate != nil {
		if reason, err := r.opt.Gate(acct); err != nil {
			return err
		} else if reason != "" {
			return errHeld{reason}
		}
	}
	return nil
}

// open resumes the account's run or opens one (step 1): the new horizon is
// published and nothing else changes.
func (r *compactor) open(ctx context.Context) error {
	return r.write(ctx, "open", func(acct *storage.AccountTx, _ *txBudget) error {
		ns, err := acct.Namespace()
		if err != nil {
			return err
		}
		r.namespace = ns
		if run, ok, err := acct.CompactionRun(); err != nil {
			return err
		} else if ok {
			r.rec = run
			return nil
		}
		now := r.svc.Now()
		horizon := r.opt.Horizon
		if horizon == 0 {
			horizon = now.Add(-CompactionWindow).UnixMilli()
		}
		floor := r.opt.LogFloor
		if floor == 0 {
			if floor, err = acct.LogFloorFor(now.Add(-CompactionWindow).UnixMilli()); err != nil {
				return err
			}
		}
		state, _, err := acct.CompactionState()
		if err != nil {
			return err
		}
		floor = max(floor, state.FloorSeq)
		f := r.opt.F
		// F is never later than the log floor and never moves back (§17.6).
		if f[1] > floor {
			e, err := acct.CommitEpoch(floor)
			if err != nil {
				return err
			}
			f = [2]int64{e, floor}
		}
		// Nor later than the replay base's F: its advance reads the bodies
		// after it (PROTOCOL §17.4 step 2).
		if st, has, err := acct.BaseState(); err != nil {
			return err
		} else if has && positionLess([2]int64{st.At.Epoch, st.At.Seq}, f) {
			f = [2]int64{st.At.Epoch, st.At.Seq}
		}
		if positionLess(f, state.F) {
			f = state.F
		}
		if r.opt.mutate == "floor" {
			f[1]++ // past F (CompactionExtractorMutation)
		}
		r.rec = storage.CompactionRun{Horizon: horizon, F: f, LogFloor: floor, Phase: "evidence", Cursor: encodeCursor(cursorAfter(state.F)),
			StartedAt: now.UnixMilli()}
		return acct.OpenCompactionRun(r.rec)
	})
}

func positionLess(a, b [2]int64) bool { return a[0] < b[0] || a[0] == b[0] && a[1] < b[1] }

// cursorAfter is the cursor just after every node published at position f.
func cursorAfter(f [2]int64) storage.CompactionCursor {
	return storage.CompactionCursor{Epoch: f[0], Seq: f[1], ID: "\x7f"}
}

func encodeCursor(c storage.CompactionCursor) string {
	return strconv.FormatInt(c.Epoch, 10) + "," + strconv.FormatInt(c.Seq, 10) + "," + c.ID
}

func decodeCursor(s string) (storage.CompactionCursor, error) {
	parts := strings.SplitN(s, ",", 3)
	if len(parts) != 3 {
		return storage.CompactionCursor{}, fmt.Errorf("ops: compaction cursor %q", s)
	}
	e, err1 := strconv.ParseInt(parts[0], 10, 64)
	q, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return storage.CompactionCursor{}, fmt.Errorf("ops: compaction cursor %q", s)
	}
	return storage.CompactionCursor{Epoch: e, Seq: q, ID: parts[2]}, nil
}

// ---- step 2: evidence

// rowCap is the rows a transaction's content may write: the budget less the
// state row every transaction writes (the run's record or a large node's).
func (r *compactor) rowCap() int { return r.opt.MaxRows - 1 }

// over reports whether w added to b exceeds the budget.
func (r *compactor) over(b, w txBudget) bool {
	return b.rows+w.rows > r.rowCap() || b.bytes+w.bytes > r.opt.MaxBytes
}

// evidence compacts the nodes crossing F oldest first, in batches within the
// budget; a node too large for one is compacted in steps (step 3).
func (r *compactor) evidence(ctx context.Context) error {
	for {
		var large *storage.CompactionNode
		done, summarize := false, ""
		err := r.write(ctx, "evidence", func(acct *storage.AccountTx, b *txBudget) error {
			large, done, summarize = nil, false, ""
			cur, err := decodeCursor(r.rec.Cursor)
			if err != nil {
				return err
			}
			nodes, err := acct.CompactionCandidates(cur, r.rec.F, 64)
			if err != nil {
				return err
			}
			if len(nodes) == 0 {
				done = true
				r.rec.Phase, r.rec.Cursor = "log", ""
				return acct.SaveCompactionRun(r.rec)
			}
			run := r.rec
			for i, n := range nodes {
				if s, err := skip(acct, n); err != nil {
					return err
				} else if s {
					run.Cursor = encodeCursor(n.Cursor())
					continue
				}
				isLarge, err := r.isLarge(acct, n)
				if err != nil {
					return err
				}
				var res nodeResult
				if !isLarge {
					if res, err = r.compactNode(acct, n, b); err != nil {
						return err
					}
					isLarge = res.large
				}
				if isLarge {
					// Decided once: the node's row makes a resumed run take
					// the same steps (step 3).
					if err := r.markLarge(acct, n, b); err != nil {
						return err
					}
					large = &nodes[i]
					break
				}
				if res.summarize != "" {
					summarize = res.summarize
					break
				}
				if res.overBudget {
					break
				}
				run.Cursor = encodeCursor(n.Cursor())
				switch {
				case res.kept:
					run.Kept++
				case res.compacted:
					run.Folded++
					run.Freed += res.freed
				}
				if b.rows >= r.rowCap() || b.bytes >= r.opt.MaxBytes {
					break
				}
			}
			r.rec = run
			return acct.SaveCompactionRun(r.rec)
		})
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if summarize != "" {
			if err := r.prepareSummary(ctx, summarize); err != nil {
				return err
			}
		}
		if large != nil {
			if err := r.compactLarge(ctx, *large); err != nil {
				return err
			}
		}
	}
}

// markLarge records that a node is compacted in steps.
func (r *compactor) markLarge(acct *storage.AccountTx, n storage.CompactionNode, b *txBudget) error {
	if _, ok, err := acct.NodeCompaction(n.ID); err != nil || ok {
		return err
	}
	b.add(1, 0)
	return acct.PutNodeCompaction(n.ID, storage.NodeCompactionRow{State: "encoding"})
}

// isLarge reports a node whose work does not fit one transaction: one marked
// so, whose body is over the byte budget or whose contributions alone are
// over the row budget. A node found over the budget only once its rows are
// counted is marked by compactNode.
func (r *compactor) isLarge(acct *storage.AccountTx, n storage.CompactionNode) (bool, error) {
	if st, ok, err := acct.NodeCompaction(n.ID); err != nil {
		return false, err
	} else if ok && st.State != "compacted" {
		return true, nil
	}
	if n.Bytes > int64(r.opt.MaxBytes) {
		return true, nil
	}
	c, err := acct.NodeContributionCount(n.ID)
	if err != nil {
		return false, err
	}
	return c+16 > int64(r.rowCap()), nil
}

type nodeResult struct {
	compacted, kept, skipped, overBudget bool
	// large: the node alone is over the budget (step 3 compacts it).
	large bool
	// summarize: the import whose summary is read outside the writer first.
	summarize string
	freed     int64
}

// skip reports the nodes whose bodies stay: identity decisions, import
// manifests and registrations for life, and the entries the replay base
// holds for their causal past (base_waiting, PROTOCOL §17.3; a later run
// starts after F and does not visit them again).
func skip(acct *storage.AccountTx, n storage.CompactionNode) (bool, error) {
	if !n.Fact && keptTypes[n.Type] || n.Fact && keptFactTypes[n.Type] {
		return true, nil
	}
	return acct.BaseWaits(n.ID)
}

// compactNode compacts one node in the batch's transaction (step 2): it
// writes the node's compact forms, checks each against the body, and only
// then deletes the body. A failed check, or a node that would take the
// batch over its budget, leaves the node as it was; every row it writes is
// counted, so a node over the budget on its own is reported large.
func (r *compactor) compactNode(acct *storage.AccountTx, n storage.CompactionNode, b *txBudget) (nodeResult, error) {
	if s, err := skip(acct, n); err != nil || s {
		return nodeResult{skipped: true}, err
	}
	if err := acct.Savepoint("compact_node"); err != nil {
		return nodeResult{}, err
	}
	var w txBudget
	check, err := r.extract(acct, n, &w, true)
	var need errNeedSummary
	if errors.As(err, &need) {
		return nodeResult{summarize: need.importID}, acct.RollbackTo("compact_node")
	}
	if err == nil && check == "" {
		var freed int64
		if freed, err = r.deleteBody(acct, n); err == nil {
			// A deleted body is one row; the budget's bytes are those written.
			w.add(1, 0)
			if r.over(*b, w) {
				res := nodeResult{overBudget: true}
				if b.rows == 0 && b.bytes == 0 {
					res = nodeResult{large: true}
				}
				return res, acct.RollbackTo("compact_node")
			}
			b.add(w.rows, w.bytes)
			return nodeResult{compacted: true, freed: freed}, acct.Release("compact_node")
		}
	}
	if err != nil && !errors.Is(err, errFormMismatch) && !errors.Is(err, storage.ErrCompacted) {
		_ = acct.RollbackTo("compact_node")
		return nodeResult{}, err
	}
	if check == "" {
		check = err.Error()
	}
	if err := acct.RollbackTo("compact_node"); err != nil {
		return nodeResult{}, err
	}
	slog.Warn("compaction keeps a body in full: its compact form does not check", "account", r.account, "node", n.ID, "check", check)
	return nodeResult{kept: true}, nil
}

func (r *compactor) deleteBody(acct *storage.AccountTx, n storage.CompactionNode) (int64, error) {
	if n.Fact {
		return acct.DeleteFactBody(n.ID)
	}
	return acct.DeleteDecisionBody(n.ID)
}

// faulty reports an injected check failure.
func (r *compactor) faulty(check string) bool { return r.opt.fault != nil && r.opt.fault(check) }

// extract writes a node's compact forms and checks each (step 2.1 and 2.2):
// its contributions re-encoded, its queue steps' forms, the import summary
// its import's queue needs, its no-media evidence, its receipt hashes and its
// superseded receipts' metadata. It returns the check that failed ("" for
// none). full false leaves the contributions and the no-media rows, which
// the large-node steps write in batches of their own.
func (r *compactor) extract(acct *storage.AccountTx, n storage.CompactionNode, w *txBudget, full bool) (string, error) {
	var fact storage.FactRow
	var decision storage.DecisionRow
	var err error
	if n.Fact {
		if fact, err = acct.Fact(n.ID); err != nil {
			return "", err
		}
		if fact.Fact == nil {
			return "", storage.ErrCompacted
		}
	} else {
		if decision, err = acct.ArchivedDecision(n.ID); err != nil {
			return "", err
		}
		if decision.Decision == nil {
			return "", storage.ErrCompacted
		}
		if ok, err := decisionMetadataMatches(decision); err != nil || !ok || r.faulty("decision") {
			return "decision metadata", err
		}
	}
	c := &protocol.ApplyContext{Account: acct, AccountID: r.account, Namespace: r.namespace}
	if !n.Fact && (n.Type == "import.podcast" || n.Type == "import.episode") {
		// First, as it may need its summary read outside the writer.
		if check, err := r.summarizeImport(c, decision, w); err != nil || check != "" {
			return check, err
		}
	}
	if full {
		if check, err := r.encodeContributions(acct, n.ID, w); err != nil || check != "" {
			return check, err
		}
	}
	// The node's own queue step.
	if row, ok, err := acct.QueueStep(n.ID); err != nil {
		return "", err
	} else if ok {
		mf, mr, md, err := stepForm(row)
		if err != nil {
			return "", err
		}
		if r.opt.mutate == "step" {
			mf, mr, md = mutateForm(mf, mr, md)
		}
		if err := acct.SetQueueStepForm(n.ID, mf, mr, md); err != nil {
			return "", err
		}
		w.add(1, len(mf)+len(mr)+len(md))
		form := row
		form.Fact, form.Receipt, form.NodeDecision = mf, mr, md
		if mf == nil && mr == nil && md == nil {
			form.Fact, form.Receipt, form.NodeDecision = row.Fact, row.Receipt, row.NodeDecision
		}
		if r.opt.mutate != "step" {
			if err := checkStepForm(c, row, form); err != nil || r.faulty("step") {
				return "queue step", ignoreMismatch(err)
			}
		}
	}
	if !n.Fact {
		// The steps this decision resolves keep what they read of it.
		steps, err := acct.QueueStepsResolvedBy(n.ID)
		if err != nil {
			return "", err
		}
		for _, s := range steps {
			if err := acct.SetQueueStepResolverForm(s, decision.Decision); err != nil {
				return "", err
			}
			w.add(1, len(decision.Decision))
		}
	}
	// No-media evidence.
	var ids []string
	if !full {
		// written by the large-node steps
	} else if n.Fact {
		ids, err = noMediaItems(fact.Fact, nil, fact.Type, fact.Outcome)
	} else {
		ids, err = noMediaItems(nil, decision.Decision, "", "")
	}
	if err != nil {
		return "", err
	}
	if len(ids) > 0 {
		write := ids
		if r.opt.mutate == "no_media" {
			write = nil
		}
		if err := acct.PutNoMediaEvidence(n.ID, write); err != nil {
			return "", err
		}
		w.add(len(write), 0)
		if r.opt.mutate != "no_media" {
			got, err := acct.NoMediaEvidence(n.ID)
			if err != nil {
				return "", err
			}
			if !slices.Equal(got, ids) || r.faulty("no_media") {
				return "no-media evidence", nil
			}
		}
	}
	if n.Fact {
		return r.receipts(acct, fact, w)
	}
	return "", nil
}

func ignoreMismatch(err error) error {
	if errors.Is(err, errFormMismatch) {
		return nil
	}
	return err
}

// encodeContributions re-encodes a node's protocol-1 contributions and
// checks each decodes to the original (PROTOCOL §17.3: decode(encode(e)) ==
// e).
func (r *compactor) encodeContributions(acct *storage.AccountTx, node string, w *txBudget) (string, error) {
	cs, err := acct.NodeContributions(node, "", -1)
	if err != nil {
		return "", err
	}
	for _, c := range cs {
		if check, err := r.encodeOne(acct, node, c, w); err != nil || check != "" {
			return check, err
		}
	}
	return "", nil
}

// encodeOne re-encodes one protocol-1 contribution, counting its row and the
// dictionary and value rows it adds.
func (r *compactor) encodeOne(acct *storage.AccountTx, node string, c storage.NodeContribution, w *txBudget) (string, error) {
	if c.Encoding != 0 {
		return "", nil
	}
	enc, rows, bytes, err := acct.EncodeContribution(c.Effect)
	w.add(rows, bytes)
	if err != nil || r.faulty("contribution") {
		if err != nil {
			slog.Warn("compaction: a contribution does not re-encode", "account", r.account, "node", node, "scope", c.Scope, "error", err)
		}
		return "contribution", nil
	}
	if r.opt.mutate == "encoder" {
		enc = mutateEncoding(enc)
	}
	if err := acct.SetContributionEncoded(c.Scope, node, c.Effect, enc); err != nil {
		return "", err
	}
	r.touched[c.Scope] = true
	w.add(1, len(enc))
	return "", nil
}

// An import's summary (PROTOCOL §17.3) is what its manifest's queue step
// reads of its decisions once they are compacted. It is read from the
// import's decisions in a read snapshot, outside the writer (an import is a
// whole library); the transaction that compacts the import's first decision
// checks the account's import decisions are still those it read, writes the
// summary and checks the manifest's step loads the same from it as from the
// decisions it was read from.
type importSummaryRead struct {
	form, full         []byte // the summary, and the same with the members' whole decisions
	podcasts, episodes int64  // the account's import.podcast and import.episode decisions when read
	keep               string // a reason the import's decisions keep their bodies
	reads              int
}

// errNeedSummary ends a node's extraction until its import's summary is
// read.
type errNeedSummary struct{ importID string }

func (e errNeedSummary) Error() string {
	return "ops: compaction needs the summary of import " + e.importID
}

// prepareSummary reads an import's summary in a read snapshot.
func (r *compactor) prepareSummary(ctx context.Context, importID string) error {
	s := r.summaries[importID]
	if s == nil {
		s = &importSummaryRead{}
		r.summaries[importID] = s
	}
	s.reads++
	if s.reads > 3 {
		s.keep = "import summary: the import's decisions changed while it was read"
		return nil
	}
	return r.svc.Store.Read(ctx, func(rt *storage.ReadTx) error {
		rows, err := rt.Account(r.account).DecisionsOf("import.podcast", "import.episode")
		if err != nil {
			return err
		}
		if r.opt.reading != nil {
			r.opt.reading()
		}
		form, full, pods, eps, err := importSummary(rows, importID)
		switch {
		case errors.Is(err, storage.ErrCompacted):
			s.keep = "import summary: " + err.Error()
		case err != nil:
			return err
		case len(form) > r.opt.MaxBytes:
			s.keep = "import summary over the transaction budget"
		}
		s.form, s.full, s.podcasts, s.episodes = form, full, pods, eps
		return nil
	})
}

// summarizeImport writes, before the first of an import's decisions is
// compacted, the summary its manifest's queue step reads instead of them,
// and checks the step loads the same from it.
func (r *compactor) summarizeImport(c *protocol.ApplyContext, d storage.DecisionRow, w *txBudget) (string, error) {
	obj, err := decodeObject(d.Decision)
	if err != nil {
		return "", err
	}
	_, inputs, _ := decisionParts(obj)
	importID, _ := str(inputs, "import_id")
	manifest, err := c.Account.DecisionBySubject("import.manifest", "import")
	if err != nil || manifest == "" {
		return "", err
	}
	row, ok, err := c.Account.QueueStep(manifest)
	if err != nil || !ok || row.ImportSummary != nil || row.NodeDecision == nil {
		return "", err
	}
	md, err := decodeObject(row.NodeDecision)
	if err != nil {
		return "", err
	}
	if _, in, _ := decisionParts(md); in["import_id"] != importID {
		return "", nil
	}
	s := r.summaries[importID]
	if s == nil {
		return "", errNeedSummary{importID}
	}
	if s.keep != "" {
		return s.keep, nil
	}
	// The import's decisions are those the summary was read from: an import
	// holds the compaction gate while it writes them, and only this run
	// deletes their bodies.
	pods, err := c.Account.DecisionCount("import.podcast")
	if err != nil {
		return "", err
	}
	eps, err := c.Account.DecisionCount("import.episode")
	if err != nil {
		return "", err
	}
	if pods != s.podcasts || eps != s.episodes {
		return "", errNeedSummary{importID}
	}
	if err := c.Account.SetImportSummary(manifest, s.form); err != nil {
		return "", err
	}
	w.add(1, len(s.form))
	whole, form := row, row
	whole.ImportSummary, form.ImportSummary = s.full, s.form
	if err := checkStepForm(c, whole, form); err != nil || r.faulty("import") {
		return "import summary", ignoreMismatch(err)
	}
	return "", nil
}

// receipts writes a fact's receipt hashes and checks its superseded
// receipts' metadata.
func (r *compactor) receipts(acct *storage.AccountTx, f storage.FactRow, w *txBudget) (string, error) {
	own := storage.ReceiptHash(f.Receipt)
	stored, err := acct.FactReceiptHash(f.OpID)
	if err != nil {
		return "", err
	}
	if stored != "" && stored != own || r.faulty("receipt_hash") {
		return "receipt hash", nil
	}
	sup, err := acct.SupersededRows(f.OpID)
	if err != nil {
		return "", err
	}
	for _, s := range sup {
		ok, err := storage.CheckSupersededMetadata(s)
		if err != nil {
			return "", err
		}
		if s.Hash != "" && s.Receipt != nil && s.Hash != storage.ReceiptHash(s.Receipt) {
			ok = false
		}
		if !ok || r.faulty("superseded") {
			return "superseded receipt", nil
		}
	}
	n, err := acct.SetReceiptHashes(f.OpID, own, sup)
	if err != nil {
		return "", err
	}

	w.add(n+len(sup), 0)
	return "", nil
}

// decisionMetadataMatches checks that the columns readers use once the body
// is gone are the body's.
func decisionMetadataMatches(d storage.DecisionRow) (bool, error) {
	obj, err := decodeObject(d.Decision)
	if err != nil {
		return false, err
	}
	e, _ := integer(obj["epoch"])
	s, _ := integer(obj["seq"])
	t, _ := integer(obj["normalized_time"])
	return obj["decision_id"] == d.DecisionID && obj["decision_type"] == d.DecisionType && obj["subject"] == d.Subject && e == d.Epoch && s == d.Seq &&
		t == d.NormalizedTime, nil
}

// ---- step 3: large nodes

// compactLarge compacts a node too large for one transaction in steps, none
// over the budget, each continuing from the state the previous one recorded
// in node_compaction (so a crash resumes where it stopped): its contributions
// re-encoded in batches (encoding); its forms written and checked, and its
// no-media rows in batches with a running count and hash (extracting); the
// rows verified against the body outside the writer and a certificate
// recorded (verified); and the switch, which deletes the body in a short
// transaction (compacted). A failed check deletes its rows in batches
// (dropping) and keeps the body. Until the switch every reader reads the
// body.
func (r *compactor) compactLarge(ctx context.Context, n storage.CompactionNode) error {
	for {
		var st storage.NodeCompactionRow
		var ok bool
		if err := r.svc.Store.Read(ctx, func(rt *storage.ReadTx) error {
			var err error
			st, ok, err = rt.Account(r.account).NodeCompaction(n.ID)
			return err
		}); err != nil {
			return err
		}
		if !ok {
			return nil // kept: its rows and state are gone, the cursor past it
		}
		var err error
		switch st.State {
		case "encoding":
			err = r.largeEncode(ctx, n)
		case "extracting":
			err = r.largeExtract(ctx, n, st)
		case "verified":
			err = r.largeSwitch(ctx, n)
		case "dropping":
			err = r.largeDrop(ctx, n)
		case "compacted":
			return nil // the switch moved the cursor past it
		default:
			err = fmt.Errorf("ops: the large node %s in state %q", n.ID, st.State)
		}
		if err != nil {
			return err
		}
	}
}

// largeState checks, in a step's transaction, that the node is still in the
// state the step continues.
func largeState(acct *storage.AccountTx, n storage.CompactionNode, want string) (storage.NodeCompactionRow, error) {
	st, ok, err := acct.NodeCompaction(n.ID)
	if err != nil {
		return st, err
	}
	if !ok || st.State != want {
		return st, fmt.Errorf("ops: the large node %s's compaction moved (%q, want %q)", n.ID, st.State, want)
	}
	return st, nil
}

// largeEncode re-encodes the node's contributions in batches, then writes
// and checks its forms and starts its extraction.
func (r *compactor) largeEncode(ctx context.Context, n storage.CompactionNode) error {
	after := ""
	for {
		more, failed := false, ""
		err := r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
			more, failed = false, ""
			if _, err := largeState(acct, n, "encoding"); err != nil {
				return err
			}
			cs, err := acct.NodeContributions(n.ID, after, r.rowCap())
			if err != nil {
				return err
			}
			more = len(cs) == r.rowCap()
			for _, c := range cs {
				rows, bytes, err := storage.EncodeBound(c.Effect)
				if err != nil {
					return err
				}
				if b.rows > 0 && r.over(*b, txBudget{rows, bytes}) {
					more = true
					return nil
				}
				check, err := r.encodeOne(acct, n.ID, c, b)
				if err != nil {
					return err
				}
				if check != "" {
					failed = check
					return nil
				}
				after = c.Scope
			}
			return nil
		})
		if err != nil {
			return err
		}
		if failed != "" {
			return r.startDrop(ctx, n, failed)
		}
		if !more {
			break
		}
	}
	// The forms, in one transaction, and the extraction's start.
	for {
		failed, summarize := "", ""
		err := r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
			failed, summarize = "", ""
			if _, err := largeState(acct, n, "encoding"); err != nil {
				return err
			}
			if err := acct.Savepoint("compact_large"); err != nil {
				return err
			}
			var w txBudget
			check, err := r.extract(acct, n, &w, false)
			var need errNeedSummary
			if errors.As(err, &need) {
				summarize = need.importID
				return acct.RollbackTo("compact_large")
			}
			if err != nil {
				_ = acct.RollbackTo("compact_large")
				return err
			}
			if check == "" && r.over(txBudget{}, w) {
				check = "large node forms over the transaction budget"
			}
			if check != "" {
				failed = check
				return acct.RollbackTo("compact_large")
			}
			if err := acct.Release("compact_large"); err != nil {
				return err
			}
			b.add(w.rows, w.bytes)
			return acct.PutNodeCompaction(n.ID, storage.NodeCompactionRow{State: "extracting", Hash: runningHash("", nil)})
		})
		if err != nil {
			return err
		}
		if summarize != "" {
			if err := r.prepareSummary(ctx, summarize); err != nil {
				return err
			}
			continue
		}
		if failed != "" {
			return r.startDrop(ctx, n, failed)
		}
		return nil
	}
}

// largeExtract writes the node's no-media rows from where the extraction
// stopped, each batch extending the running count and hash, then verifies
// them against the body and records the certificate.
func (r *compactor) largeExtract(ctx context.Context, n storage.CompactionNode, st storage.NodeCompactionRow) error {
	ids, bodyHash, err := r.largeNoMedia(ctx, n)
	if err != nil {
		return err
	}
	if st.Rows > int64(len(ids)) || runningHash(runningHash("", nil), ids[:st.Rows]) != st.Hash {
		// The rows written so far are not the body's: never the case for a
		// body that does not change.
		return r.startDrop(ctx, n, "large node extraction")
	}
	step := max(r.rowCap(), 1)
	for start := int(st.Rows); start < len(ids); start += step {
		batch := ids[start:min(start+step, len(ids))]
		if err := r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
			st, err := largeState(acct, n, "extracting")
			if err != nil {
				return err
			}
			if st.Rows != int64(start) {
				return fmt.Errorf("ops: the large node %s's extraction moved", n.ID)
			}
			write := batch
			if r.opt.mutate == "no_media" {
				write = nil
			}
			if err := acct.PutNoMediaEvidence(n.ID, write); err != nil {
				return err
			}
			b.add(len(write), 0)
			return acct.PutNodeCompaction(n.ID, storage.NodeCompactionRow{State: "extracting", Rows: st.Rows + int64(len(batch)),
				Hash: runningHash(st.Hash, batch)})
		}); err != nil {
			return err
		}
	}
	// Verify outside the writer: the rows as stored, in canonical order,
	// against the body's (count and hash).
	cert := storage.NodeCompactionRow{State: "verified", Rows: int64(len(ids)), Hash: runningHash(runningHash("", nil), ids), BodyHash: bodyHash}
	stored := cert.Hash
	if r.opt.mutate != "no_media" {
		if err := r.svc.Store.Read(ctx, func(rt *storage.ReadTx) error {
			got, err := rt.Account(r.account).NoMediaEvidence(n.ID)
			stored = runningHash(runningHash("", nil), got)
			return err
		}); err != nil {
			return err
		}
	}
	verified := false
	if err := r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
		st, err := largeState(acct, n, "extracting")
		if err != nil {
			return err
		}
		if st.Rows != cert.Rows || st.Hash != cert.Hash || stored != cert.Hash || r.faulty("large") {
			return nil
		}
		verified = true
		return acct.PutNodeCompaction(n.ID, cert)
	}); err != nil {
		return err
	}
	if !verified {
		return r.startDrop(ctx, n, "large node certificate")
	}
	return nil
}

// largeSwitch deletes the body: one state row and one body column, whatever
// the size.
func (r *compactor) largeSwitch(ctx context.Context, n storage.CompactionNode) error {
	return r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
		st, err := largeState(acct, n, "verified")
		if err != nil {
			return err
		}
		body, err := acct.CompactionBody(n.ID, n.Fact)
		if err != nil {
			return err
		}
		if st.BodyHash != body.Hash() {
			return fmt.Errorf("ops: the large node %s changed since its certificate", n.ID)
		}
		freed, err := r.deleteBody(acct, n)
		if err != nil {
			return err
		}
		b.add(1, 0)
		st.State = "compacted"
		if err := acct.PutNodeCompaction(n.ID, st); err != nil {
			return err
		}
		r.rec.Folded++
		r.rec.Freed += freed
		r.rec.Cursor = encodeCursor(n.Cursor())
		r.report.Large++
		return acct.SaveCompactionRun(r.rec)
	})
}

// startDrop ends a large node's steps with its body kept: its rows are
// deleted in batches (largeDrop).
func (r *compactor) startDrop(ctx context.Context, n storage.CompactionNode, check string) error {
	slog.Warn("compaction keeps a body in full: its compact form does not check", "account", r.account, "node", n.ID, "check", check)
	return r.write(ctx, "large", func(acct *storage.AccountTx, _ *txBudget) error {
		st, ok, err := acct.NodeCompaction(n.ID)
		if err != nil || !ok {
			return err
		}
		st.State = "dropping"
		return acct.PutNodeCompaction(n.ID, st)
	})
}

// largeDrop deletes a kept large node's no-media rows a budget at a time;
// the last batch removes its state and moves the cursor past it.
func (r *compactor) largeDrop(ctx context.Context, n storage.CompactionNode) error {
	for {
		done := false
		if err := r.write(ctx, "large", func(acct *storage.AccountTx, b *txBudget) error {
			if _, err := largeState(acct, n, "dropping"); err != nil {
				return err
			}
			deleted, err := acct.DeleteNoMediaEvidence(n.ID, r.rowCap())
			if err != nil {
				return err
			}
			b.add(deleted, 0)
			if deleted == r.rowCap() {
				return nil
			}
			done = true
			if err := acct.DeleteNodeCompaction(n.ID); err != nil {
				return err
			}
			r.rec.Kept++
			r.rec.Cursor = encodeCursor(n.Cursor())
			return acct.SaveCompactionRun(r.rec)
		}); err != nil || done {
			return err
		}
	}
}

// largeNoMedia returns a large node's no-media items from its body, and the
// body's hash.
func (r *compactor) largeNoMedia(ctx context.Context, n storage.CompactionNode) ([]string, string, error) {
	var ids []string
	var hash string
	err := r.svc.Store.Read(ctx, func(rt *storage.ReadTx) error {
		body, err := rt.Account(r.account).CompactionBody(n.ID, n.Fact)
		if err != nil {
			return err
		}
		if body.Fact == nil && body.Decision == nil {
			return storage.ErrCompacted
		}
		hash = body.Hash()
		ids, err = noMediaItems(body.Fact, body.Decision, body.Type, body.Outcome)
		return err
	})
	return ids, hash, err
}

// runningHash extends a hash over extracted rows in canonical order.
func runningHash(prev string, rows []string) string {
	h := prev
	for _, x := range rows {
		sum := sha256.Sum256([]byte(h + "\n" + x))
		h = hex.EncodeToString(sum[:])
	}
	if prev == "" && rows == nil {
		sum := sha256.Sum256(nil)
		return hex.EncodeToString(sum[:])
	}
	return h
}

// ---- step 4: the log

// log deletes the log commits below the log floor, batch by batch, each
// batch moving the recorded floor to the commit after the last one it
// deleted (so the kept log always starts at the recorded floor), keeping the
// headers the commit index holds (logKeep).
func (r *compactor) log(ctx context.Context) error {
	for {
		deleted, done := 0, false
		if err := r.write(ctx, "log", func(acct *storage.AccountTx, b *txBudget) error {
			keep, err := r.logKeep(acct)
			if err != nil {
				return err
			}
			n, rows, _, err := acct.DeleteLogBelowBudget(r.rec.LogFloor, keep, r.rec.F[1], max(r.rowCap()-1, 1), r.opt.MaxBytes)
			if err != nil {
				return err
			}
			if n == 0 {
				// Nothing is left below the floor: it is recorded (a no-op
				// when the batches already moved it there).
				if err := acct.SetLogFloor(r.rec.LogFloor); err != nil {
					return err
				}
			}
			deleted, done = n, rows == 0
			b.add(rows+1, 0) // rows written or deleted; the commits' bytes are freed, not written
			if done {
				r.rec.Phase = "sample"
				return acct.SaveCompactionRun(r.rec)
			}
			return nil
		}); err != nil {
			return err
		}
		r.report.LogDeleted += deleted
		if done {
			return nil
		}
	}
}

// logKeep is the first commit whose header the commit index keeps (PROTOCOL
// §17.3, §17.6): the smaller of F (the run's, and the replay base's) and the
// last commit at least 90 days old, the oldest a backup inside the restore
// guarantee can have recorded; every commit while none is that old.
func (r *compactor) logKeep(acct *storage.AccountTx) (int64, error) {
	keep := r.rec.F[1]
	if st, has, err := acct.BaseState(); err != nil {
		return 0, err
	} else if has {
		keep = min(keep, st.At.Seq)
	}
	old, ok, err := acct.LastCommitAtOrBefore(r.svc.Now().Add(-protocol.FloorGuarantee).UnixMilli())
	if err != nil {
		return 0, err
	}
	if !ok {
		return 1, nil
	}
	return max(min(keep, old.Seq), 1), nil
}

// ---- step 5: the sample

// sample refolds up to one budget of the scopes this run re-encoded, whole
// scopes, smallest first, and counts those whose refold differs from their
// records: a decoder fault in aggregate.
func (r *compactor) sample(ctx context.Context) error {
	return r.write(ctx, "sample", func(acct *storage.AccountTx, b *txBudget) error {
		type sized struct {
			scope string
			n     int
		}
		var scopes []sized
		for s := range r.touched {
			cs, err := acct.Contributions(s)
			if err != nil {
				return err
			}
			scopes = append(scopes, sized{s, len(cs)})
		}
		slices.SortFunc(scopes, func(a, b sized) int {
			if a.n != b.n {
				return a.n - b.n
			}
			return strings.Compare(a.scope, b.scope)
		})
		var pick []string
		rows := 0
		for _, s := range scopes {
			if rows+s.n > r.opt.MaxRows {
				break
			}
			rows += s.n
			pick = append(pick, s.scope)
		}
		mismatched, err := protocol.SampleRefold(acct, r.account, r.namespace, r.svc.Now().UnixMilli(), pick)
		if err != nil {
			return err
		}
		r.report.Sampled = len(pick)
		r.report.Mismatches = mismatched
		for _, s := range mismatched {
			slog.Warn("compaction sample: a scope's refold differs from its records", "account", r.account, "scope", s)
		}
		r.rec.Phase = "report"
		return acct.SaveCompactionRun(r.rec)
	})
}

// ---- step 6: the report

func (r *compactor) finish(ctx context.Context) error {
	return r.write(ctx, "report", func(acct *storage.AccountTx, _ *txBudget) error {
		r.report.Folded, r.report.Freed, r.report.Kept = r.rec.Folded, r.rec.Freed, r.rec.Kept
		return acct.FinishCompactionRun(r.rec, int64(len(r.report.Mismatches)), r.svc.Now().UnixMilli())
	})
}

// CompactionLine is the service page's line for an account's compaction
// (PROTOCOL §17.4 step 6).
func CompactionLine(s storage.CompactionState, off bool) string {
	if off {
		return "Compaction is turned off (--compaction off): history is kept in full."
	}
	if s.LastAt == 0 {
		return "History kept in full: not compacted yet."
	}
	line := fmt.Sprintf("History kept: 30 days. Last compaction: %s, %d changes folded, %d MB freed.",
		time.UnixMilli(s.LastAt).UTC().Format("2 January 2006"), s.Folded, (s.Freed+(1<<20)/2)>>20)
	if s.Kept > 0 {
		line += fmt.Sprintf(" Except %d changes kept in full; see the log.", s.Kept)
	}
	return line
}

// RollbackLine is the service page's rollback line for an account
// (PROTOCOL §17.1, "Rollback"): what going back to the previous release,
// by restoring the pre-migration backup with it, brings back. Phones keep
// their evidence from the recovery floor F on, so everything returns while
// F is at or before the backup's head of the account; past it, the changes
// made after the backup and before F that only phones held do not, nor do
// the later changes that build on them (a device's next change names its
// previous one, and waits for it as dependency_missing for good). It is ""
// for an account the backup does not hold.
func RollbackLine(acct *storage.AccountTx, accountID string, pre storage.PreMigrationBackup) (string, error) {
	lib, ok := pre.Library(accountID)
	if !ok {
		return "", nil
	}
	head, err := acct.Head()
	if err != nil || head.LogID != lib.LogID {
		return "", err
	}
	const back = "Going back to the previous release brings everything back."
	cs, compacted, err := acct.CompactionState()
	if err != nil || !compacted {
		return back, err
	}
	f := storage.Revision{Epoch: cs.F[0], Seq: cs.F[1]}
	if !f.After(lib.Head()) {
		return back, nil
	}
	c, found, err := acct.CommitHeader(f.Seq)
	if err != nil || !found {
		return "", err
	}
	return fmt.Sprintf("Going back to the previous release brings back everything except changes before %s that only phones held, and later changes that build on them.",
		time.UnixMilli(c.Time).UTC().Format("2 January 2006")), nil
}

// ---- test mutations (CompactionExtractorMutation)

func mutateForm(f, r, d []byte) ([]byte, []byte, []byte) {
	empty, _ := contract.Canonical(map[string]any{})
	if f != nil {
		f = empty
	}
	if d != nil {
		d = empty
	}
	return f, r, d
}

func mutateEncoding(enc string) string {
	// Point every dictionary key at the next one.
	var b strings.Builder
	for i := 0; i < len(enc); i++ {
		b.WriteByte(enc[i])
		if enc[i] == '#' {
			j := i + 1
			for j < len(enc) && enc[j] >= '0' && enc[j] <= '9' {
				j++
			}
			k, _ := strconv.ParseInt(enc[i+1:j], 10, 64)
			b.WriteString(strconv.FormatInt(k+1, 10))
			i = j - 1
		}
	}
	return b.String()
}
