package ops

// Protocol 2's acceptance scenarios on the server (PROTOCOL §17.22), each
// a household's story end to end on a compacted account: the parts the
// other tests prove one rule at a time, walked together.

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// household is a protocol-2 household (two phones, A and B, with 70 days
// of listening) whose account the daily job has compacted.
type household struct {
	*library
	job DailyJob
}

func compactedHousehold(t *testing.T) *household {
	t.Helper()
	l := buildLibrary(t)
	var backups atomic.Int64
	h := &household{library: l, job: dailyJob(t, l.e, &backups)}
	if rep := h.run(t, nil); rep.Err != nil || !rep.First || !compacted(t, l.e) {
		t.Fatalf("the first compaction: %+v", rep)
	}
	return h
}

// run is the day's job, F computed from the retained dailies given.
func (h *household) run(t *testing.T, dailies []storage.Manifest) DailyReport {
	t.Helper()
	h.job.Svc = h.e.svc // a restore or a restart replaces the service
	reps, err := h.job.Run(context.Background(), dailies)
	if err != nil || len(reps) != 1 {
		t.Fatalf("the daily job: %+v %v", reps, err)
	}
	return reps[0]
}

// daily takes a scheduled daily backup: its folder and its manifest.
func (h *household) daily(t *testing.T) (string, storage.Manifest) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "daily")
	info, err := h.e.svc.Store.BackupAs(context.Background(), dir, func(taken time.Time) (string, error) { return storage.BackupName(dir, taken) },
		storage.BackupOptions{Kind: storage.BackupDaily})
	if err != nil {
		t.Fatal(err)
	}
	return info.Path, manifestOf(t, h.e.svc.Store, info.Path)
}

// favorite has device d favourite episode i of podcast p, and returns the
// record's key and its value afterwards.
func (h *household) favorite(t *testing.T, d *device, p, i int) (string, string) {
	t.Helper()
	ref := copyRef(h.refs[p][i])
	h.e.pushOK(t, d, h.e.lfact(d, "favorite.set", ref, map[string]any{"on": true}), "applied")
	key := "episode/" + ref["episode_id"].(string) + "/favorite"
	return key, h.e.records()[key]
}

// openRecovery is the account's recovery period, if one is open.
func (h *household) openRecovery(t *testing.T) bool {
	t.Helper()
	var open bool
	if err := h.e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		p, ok, err := r.RecoveryPeriod(h.e.account, *h.clock)
		open = ok && p.ClosedAt == 0
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return open
}

// offer is the service page's offer to end the account's open recovery.
func (h *household) offer(t *testing.T) any {
	t.Helper()
	page, err := HistoryReport(context.Background(), h.e.svc.Store, time.UnixMilli(*h.clock))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range page["accounts"].([]any) {
		if rec, ok := line.(map[string]any)["recovery"].(map[string]any); ok && rec["open"] == true {
			return rec["offer"]
		}
	}
	return nil
}

// TestAcceptanceRestoreOfTheOldestDaily (P4, and the server's half of P8):
// the oldest retained daily, at F, is restored after 30 days in which the
// phones listened and the account compacted daily; the newest changes are
// held only by phone A, which comes back on day 20. Meanwhile a browser
// edits and the daily job runs, F frozen by the open recovery. A recovers
// everything (the records equal the lost server's with the browser's edits),
// the report proves the lost head and the service page offers to end the
// recovery; it stays open, and the daily job stays held, until the owner's
// click, after which F moves on and compaction changes no record.
func TestAcceptanceRestoreOfTheOldestDaily(t *testing.T) {
	h := compactedHousehold(t)
	e := h.e
	oldest, m := h.daily(t)
	atOldest := m.Libraries[0].Head()
	// Phone A pulls each day: what it holds outlives the server's log,
	// whose floor passes F's day.
	var lost held
	for d := 0; d < 30; d++ {
		*h.clock += day
		h.day(8)
		pulled := e.holdings(t, max(atOldest.Seq, lost.cursor.Seq))
		lost.commits = append(lost.commits, pulled.commits...)
		lost.seals = append(lost.seals, pulled.seals...)
		lost.keys = append(lost.keys, pulled.keys...)
		lost.cursor = pulled.cursor
		if rep := h.run(t, []storage.Manifest{m}); rep.Err != nil || rep.Held != "" {
			t.Fatalf("day %d's job: %+v", d, rep)
		}
	}
	if st, _ := e.baseState(t); st.At != atOldest {
		t.Fatalf("F is %v, want the oldest daily's head %v", st.At, atOldest)
	}
	lost.chain = e.holdings(t, atOldest.Seq).chain // its chain, down to the oldest daily's head
	want := e.records()

	e.restore(t, oldest)
	w := e.device("W") // the browser
	for d := 1; d < 20; d++ {
		*h.clock += day
		key, value := h.favorite(t, w, d%len(h.refs), d)
		want[key] = value
		rep := h.run(t, []storage.Manifest{m})
		if !errors.Is(rep.Err, protocol.ErrBaseFrozen) || rep.Compact.Transactions != 0 {
			t.Fatalf("day %d after the restore, the daily job with the recovery open: %+v", d, rep)
		}
	}

	*h.clock += day
	a := e.successor(t, e.devices["A"])
	report := e.recoverV2(t, a, lost)
	sameRecords(t, want, e.records())
	proved, _ := report["proved"].(map[string]any)
	if seq, _ := integer(proved["seq"]); seq != lost.cursor.Seq {
		t.Fatalf("the report %v does not prove the lost head %d", report, lost.cursor.Seq)
	}
	if o := h.offer(t); o != OfferLine {
		t.Fatalf("the service page's offer once everything returned: %v", o)
	}

	// Nine days more: the recovery stays open, F frozen.
	for d := 0; d < 9; d++ {
		*h.clock += day
		if rep := h.run(t, []storage.Manifest{m}); !errors.Is(rep.Err, protocol.ErrBaseFrozen) || !h.openRecovery(t) {
			t.Fatalf("day %d after the proof: %+v, open %v", 21+d, rep, h.openRecovery(t))
		}
	}
	e.endRecovery(t) // the owner's click
	if h.openRecovery(t) || h.offer(t) != nil {
		t.Fatal("the recovery is still open after the owner ended it")
	}
	_, newer := h.daily(t)
	before := e.records()
	rep := h.run(t, []storage.Manifest{newer})
	if rep.Err != nil || rep.Held != "" || rep.Compact.Folded == 0 || !rep.Base.To.After(rep.Base.From) {
		t.Fatalf("the daily job after the recovery ended: %+v", rep)
	}
	sameRecords(t, before, e.records())
	checkRebuild(t, e.svc, e.account)
}

// TestAcceptanceRestoreAfterARestore (P5): the lost server had itself been
// restored from an older daily, so phone A holds changes of a timeline the
// lost server never recovered, and phone B the lost server's own newest
// changes. After the lost server's daily is restored, B and then A recover:
// the report certifies the lost server's timeline (its head proved) and
// reports A's timeline apart as an older branch with what came back of it;
// the records hold both phones' changes.
func TestAcceptanceRestoreAfterARestore(t *testing.T) {
	h := compactedHousehold(t)
	e := h.e
	first, m := h.daily(t)
	atFirst := m.Libraries[0].Head()

	// A's changes on the first server, which only A holds.
	a := e.devices["A"]
	older := map[string]string{}
	for i := 0; i < 4; i++ {
		*h.clock += minute
		k, v := h.favorite(t, a, 2, i)
		older[k] = v
	}
	holdA := e.holdings(t, atFirst.Seq)

	// The first server is lost; its daily is restored. B's changes on it,
	// its daily, then B's newest changes, which only B holds.
	e.restore(t, first)
	b := e.successor(t, e.devices["B"])
	for i := 0; i < 3; i++ {
		*h.clock += minute
		h.favorite(t, b, 3, i)
	}
	second, m2 := h.daily(t)
	atSecond := m2.Libraries[0].Head()
	if atSecond.Epoch == atFirst.Epoch {
		t.Fatal("the restored server kept the first server's epoch")
	}
	for i := 3; i < 6; i++ {
		*h.clock += minute
		h.favorite(t, b, 3, i)
	}
	holdB := e.holdings(t, atSecond.Seq)
	want := e.records()
	for k, v := range older {
		if want[k] == v {
			t.Fatalf("%s already holds A's change", k)
		}
		want[k] = v
	}

	// The second server is lost too; its daily is restored.
	e.restore(t, second)
	*h.clock += day
	e.recoverV2(t, e.successor(t, b), holdB)
	report := e.recoverV2(t, e.successor(t, a), holdA)
	sameRecords(t, want, e.records())
	proved, _ := report["proved"].(map[string]any)
	epoch, _ := integer(proved["epoch"])
	seq, _ := integer(proved["seq"])
	if epoch != holdB.cursor.Epoch || seq != holdB.cursor.Seq {
		t.Fatalf("the report %v does not certify the lost server's head %d:%d", report, holdB.cursor.Epoch, holdB.cursor.Seq)
	}
	branches, _ := report["older_branches"].([]any)
	if len(branches) != 1 {
		t.Fatalf("the report %v does not report A's timeline as one older branch", report)
	}
	if n, _ := integer(branches[0].(map[string]any)["recovered"]); n != int64(len(older)) {
		t.Fatalf("the older branch %v: %d recovered, want A's %d changes", branches[0], n, len(older))
	}
}

// TestAcceptanceDataFolderMovedIsNoRestore (P11): a stopped server's data
// folder moved to another disk, or replaced by an identical copy, starts as
// the same server: no recovery opens, the epoch, the replay base and its F
// stay, a phone's pull from its cursor is answered exactly as before the
// move (no recovery, nothing more to download), and the daily job advances
// the base as on any day.
func TestAcceptanceDataFolderMovedIsNoRestore(t *testing.T) {
	for _, how := range []string{"moved to another disk", "replaced by an identical copy"} {
		t.Run(how, func(t *testing.T) {
			ctx := context.Background()
			h := compactedHousehold(t)
			e := h.e
			a, b := e.devices["A"], e.devices["B"]
			cursor := e.head()
			*h.clock += minute
			h.favorite(t, b, 1, 1)
			pull := func() string {
				page, err := e.svc.Pull(ctx, protocol.PullRequest{AccountID: e.account, Cursor: cursor, InstallID: a.inst.InstallID,
					Protocol: protocol.Version2})
				if err != nil {
					t.Fatalf("the phone's pull from its cursor: %v", err)
				}
				out, _ := json.Marshal(page)
				return string(out)
			}
			answer, head, base := pull(), e.head(), fileBytes(e.svc.Store.BasePath(e.account, cursor.LogID))
			st, _ := e.baseState(t)

			dir := e.svc.Store.Dir()
			if err := e.svc.Store.Close(); err != nil {
				t.Fatal(err)
			}
			copied := filepath.Join(t.TempDir(), "data")
			if err := viewstest.CopyDataDir(dir, copied); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			if how == "replaced by an identical copy" {
				if err := viewstest.CopyDataDir(copied, dir); err != nil {
					t.Fatal(err)
				}
				copied = dir
			}
			e.reopenAt(t, copied)

			if now := e.head(); h.openRecovery(t) || now.Epoch != head.Epoch || now.Seq != head.Seq || string(now.Digest) != string(head.Digest) {
				t.Fatalf("taken for a restore: recovery open %v, head %+v, was %+v", h.openRecovery(t), e.head(), head)
			}
			if got, _ := e.baseState(t); got.At != st.At || got.Last != st.Last || fileBytes(e.svc.Store.BasePath(e.account, cursor.LogID)) != base {
				t.Fatalf("the replay base at %v (last %v), was at %v (last %v)", got.At, got.Last, st.At, st.Last)
			}
			if got := pull(); got != answer {
				t.Fatalf("the phone's pull after the move:\n%s\nbefore:\n%s", got, answer)
			}
			*h.clock += day
			h.day(8)
			if rep := h.run(t, nil); rep.Err != nil || rep.Held != "" || rep.First || rep.Base.From != st.At {
				t.Fatalf("the next daily job: %+v", rep)
			}
			checkRebuild(t, e.svc, e.account)
		})
	}
}

func fileBytes(path string) int64 {
	if fi, err := os.Stat(path); err == nil {
		return fi.Size()
	}
	return 0
}
