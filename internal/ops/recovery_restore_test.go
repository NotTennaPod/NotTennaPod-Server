package ops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/rebuildtest"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A recovery after a restore (PROTOCOL §6.11): the state it reaches is the
// one the whole archive's replay gives, however the devices' uploads
// arrive.

// fullDerivationAgrees checks, on a copy of the database, that deriving the
// account from its whole archive changes nothing: the state the recovery
// reached is the full replay's (the rebuild invariant, on a copy).
func (e *env) fullDerivationAgrees(t *testing.T, when string) {
	t.Helper()
	ctx := context.Background()
	st, err := e.svc.Store.StageCopy(ctx, filepath.Join(t.TempDir(), "copy"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ss := &protocol.Service{Store: st, Registry: e.svc.Registry, Box: e.svc.Box, Now: e.svc.Now, StagingThreshold: -1}
	before := t.Failed()
	rebuildtest.Check(t, ss, e.account)
	if !before && t.Failed() {
		t.Fatalf("%s: the full derivation differs from the recovery's", when)
	}
}

func derivations(t *testing.T) int64 {
	t.Helper()
	return protocol.RecoveryDerivations()
}

// restoreScenario is a library, a backup, a day of three devices' use the
// backup lacks (listening, favorites, played states, the queue and a new
// subscription), and the restore; then a fourth device, signed in after it,
// changes some of the same episodes before anything is recovered.
type restoreScenario struct {
	*queueEnv
	a, b, c, w *device
	lost       []replicaCommit
	bHolds     []replicaCommit // what B pulled before the loss: everything but C's last pushes
	want       map[string]string
}

func newRestoreScenario(t *testing.T) *restoreScenario {
	t.Helper()
	q := newQueueEnv(t, "one", "two", "three", "four")
	q.replayCheck = false // a recovery rewrites the queue's replay state; the env's end check compares it
	s := &restoreScenario{queueEnv: q, a: q.device("A"), b: q.device("B"), c: q.device("C")}
	ref := func(title string) map[string]any { return q.refs[title] }
	q.pushOK(t, s.a, q.lfact(s.a, "favorite.set", ref("one"), map[string]any{"on": true}), "applied")
	q.pushOK(t, s.a, q.add(t, s.a, atEnd(), "", "one", "two"), "applied")
	backup := q.backup(t)
	atBackup := q.headSeq(t)

	q.clock += day
	q.pushOK(t, s.a, q.lfact(s.a, "episode.mark_played", ref("two"), map[string]any{"reset_position": true}), "applied")
	q.pushOK(t, s.a, q.add(t, s.a, atEnd(), "", "three"), "applied")
	session := newID()
	q.clock += minute
	q.pushOK(t, s.b, q.lfact(s.b, "session.start", ref("one"), start(session, 0, true)), "applied")
	for i := int64(1); i <= 3; i++ {
		q.clock += minute
		q.pushOK(t, s.b, q.lfact(s.b, "session.checkpoint", ref("one"), checkpoint(session, i, i*minute, minute)), "applied")
	}
	q.clock += minute
	q.pushOK(t, s.b, q.lfact(s.b, "session.end", ref("one"), end(session, 4, 4*minute, minute, "ended", false, true, true)), "applied")
	pulledB := q.headSeq(t)
	q.clock += minute
	sub := q.fact(s.c, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/other"})
	q.pushOK(t, s.c, sub, "applied")
	q.pushOK(t, s.c, q.lfact(s.c, "favorite.set", ref("three"), map[string]any{"on": true}), "applied")
	q.pushOK(t, s.c, q.lfact(s.c, "favorite.set", ref("one"), map[string]any{"on": false}), "applied")
	s.lost = q.logCommits(t, atBackup)
	for _, cm := range s.lost {
		if cm.seq <= pulledB {
			s.bHolds = append(s.bHolds, cm)
		}
	}
	q.restore(t, backup)
	s.a, s.b, s.c = q.successor(t, s.a), q.successor(t, s.b), q.successor(t, s.c)
	// After the restore, before any recovery: another device changes some of
	// the same episodes (its facts follow everything lost).
	s.w = q.device("W")
	q.clock += minute
	q.pushOK(t, s.w, q.lfact(s.w, "favorite.set", ref("four"), map[string]any{"on": true}), "applied")
	q.pushOK(t, s.w, q.lfact(s.w, "episode.mark_unplayed", ref("two"), map[string]any{}), "applied")
	q.pushOK(t, s.w, q.add(t, s.w, atStart(), "", "four"), "applied")
	return s
}

// A registration recovered without its resolution and without the end
// steps (a direct caller's request) is in the archive of a second backup;
// after that backup's restore, a request's end steps resolve it
// provisionally, and the account gets the registration's podcast as the
// whole archive's replay does.
func TestRecoveryResolvesARegistrationAfterASecondRestore(t *testing.T) {
	ctx := context.Background()
	q := newQueueEnv(t, "one")
	q.replayCheck = false
	a := q.device("A")
	backup := q.backup(t)
	atBackup := q.headSeq(t)
	q.clock += day
	q.pushOK(t, a, q.fact(a, "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": "https://example.com/other"}), "applied")
	lost := q.logCommits(t, atBackup)
	q.restore(t, backup)
	a = q.successor(t, a)
	r, _ := q.startRecovery(t, a, nil)
	resp, err := q.svc.RecoveryUpload(ctx, protocol.RecoveryUploadRequest{AccountID: q.account, InstallID: a.inst.InstallID, RecoveryID: r.id,
		Entries: own(lost, a)}, r.authorize)
	if err != nil {
		t.Fatal(err)
	}
	if st := statuses(resp); st["joined"] != 1 {
		t.Fatalf("the registration: %v", st)
	}
	q.restore(t, q.backup(t))
	a = q.successor(t, a)
	r, _ = q.startRecovery(t, a, nil)
	r.upload(t, nil) // the end steps resolve the registration
	q.fullDerivationAgrees(t, "after the provisional resolution")
}

// Three devices recover one after another, and a device re-sends; after each
// upload the state is the full replay's, and each upload derived the account
// once.
func TestRecoveryUploadsOneAfterAnother(t *testing.T) {
	s := newRestoreScenario(t)
	all0 := derivations(t)
	rb, _ := s.startRecovery(t, s.b, nil)
	if st := statuses(rb.upload(t, entries(s.bHolds))); st["joined"] == 0 {
		t.Fatalf("B's upload: %v", st)
	}
	s.fullDerivationAgrees(t, "after B's upload")
	rc, _ := s.startRecovery(t, s.c, nil)
	if st := statuses(rc.upload(t, own(s.lost, s.c))); st["joined"] != 3 || len(st) != 1 {
		t.Fatalf("C's upload: %v", st)
	}
	s.fullDerivationAgrees(t, "after C's upload")
	ra, _ := s.startRecovery(t, s.a, nil)
	if st := statuses(ra.upload(t, entries(s.lost))); st["joined"] == 0 || st["known"] == 0 {
		t.Fatalf("A's upload: %v", st)
	}
	s.fullDerivationAgrees(t, "after A's upload")
	head := s.headSeq(t)
	if st := statuses(rb.upload(t, entries(s.bHolds))); st["known"] == 0 || st["joined"] != 0 {
		t.Fatalf("B's repeat: %v", st)
	}
	if s.headSeq(t) != head {
		t.Fatalf("a repeated upload appended a commit")
	}
	if all := derivations(t); all-all0 != 3 {
		t.Fatalf("%d derivations; want 3", all-all0)
	}
	// The recovered day is all there, with what W did after the restore.
	rec := s.records()
	for k, want := range map[string]bool{
		"episode/" + s.refs["three"]["episode_id"].(string) + "/favorite": true,
		"episode/" + s.refs["four"]["episode_id"].(string) + "/favorite":  true,
	} {
		if (rec[k] != "") != want {
			t.Errorf("%s = %q", k, rec[k])
		}
	}
}

// An upload of an entry the restored archive orders after something it
// already holds (from an older timeline than the restored one's last
// commit) is joined, and the account derived once.
func TestRecoveryOfAnEarlierTimelinesChange(t *testing.T) {
	l := newListenEnv(t)
	a := l.device("A")
	backup := l.backup(t)
	atBackup := l.headSeq(t)
	l.clock += minute
	l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
	lost := l.logCommits(t, atBackup)
	l.restore(t, backup)
	// After the restore another device writes, a backup is taken and
	// restored: the device still holds the first lost timeline's change, which
	// sorts before the second restored archive's last entry.
	w := l.device("W")
	l.clock += minute
	l.pushOK(t, w, l.lfact(w, "favorite.set", l.episodeRef(l.p, l.g, "two"), map[string]any{"on": true}), "applied")
	second := l.backup(t)
	l.restore(t, second)
	a3 := l.successor(t, a)
	all0 := derivations(t)
	r, _ := l.startRecovery(t, a3, nil)
	if st := statuses(r.upload(t, entries(lost))); st["joined"] == 0 {
		t.Fatalf("the upload: %v", st)
	}
	if all := derivations(t); all-all0 != 1 {
		t.Fatalf("%d derivations; want 1", all-all0)
	}
	if got := l.records()["episode/"+l.ep+"/favorite"]; got == "" {
		t.Fatalf("the recovered favorite is missing")
	}
}

// Devices recovering together cost one derivation more than one device, not
// one each (PROTOCOL §6.11): three devices' uploads within a minute, while
// the first's derivation is under way (held as its attempt starts, the batch
// it joins taken), are joined in at most two derivations, each device
// answered with its own results, and the state is the full replay's.
func TestRecoveryOfDevicesTogetherSharesADerivation(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "in place", true: "staged"}[staged], func(t *testing.T) {
			s := newRestoreScenario(t)
			if staged {
				s.svc.StagingThreshold = 1
			}
			ctx := context.Background()
			hold, entered := make(chan struct{}), make(chan struct{}, 8)
			var once, let sync.Once
			release := func() { let.Do(func() { close(hold) }) }
			s.svc.SetRecoveryJobHooksForTest(func(point string) error {
				if point == "attempt" {
					once.Do(func() {
						entered <- struct{}{}
						<-hold
					})
				}
				return nil
			}, 5*time.Minute, time.Millisecond)
			stop, err := s.svc.StartRecoveryJobs(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer stop()
			defer release() // before stop: the held derivation ends
			type upload struct {
				d    *device
				list []protocol.RecoveryEntry
				want map[string]int
			}
			// C's own pushes, then A's whole lost day (C's included): C's are
			// joined first, A's then holds them known.
			ups := []upload{
				{s.b, entries(s.bHolds), nil},
				{s.c, own(s.lost, s.c), map[string]int{"joined": 3}},
				{s.a, entries(s.lost), nil},
			}
			all0 := derivations(t)
			results := make([]*protocol.RecoveryUploadResponse, len(ups))
			errs := make([]error, len(ups))
			// Each device opens its recovery first.
			submit := make([]func(), len(ups))
			for i, u := range ups {
				submit[i] = s.submitter(t, u.d, byte(10+i), u.list, &results[i], &errs[i])
			}
			var wg sync.WaitGroup
			for i := range ups {
				wg.Add(1)
				go func() {
					defer wg.Done()
					submit[i]()
				}()
				if i == 0 {
					<-entered // the first derivation is under way
				} else {
					// Queued for the next derivation, in arrival order.
					waitFor(t, func() bool { return s.svc.RecoveryJobsQueuedForTest(s.account) == i })
				}
			}
			release()
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("upload %d: %v", i, err)
				}
				st := statuses(results[i])
				if st["joined"] == 0 || (ups[i].want != nil && st["joined"] != ups[i].want["joined"]) {
					t.Fatalf("upload %d: %v", i, st)
				}
			}
			if all := derivations(t); all-all0 > 2 {
				t.Fatalf("%d derivations for three devices; want at most two", all-all0)
			}
			if n := s.jobRows(t); n != 0 {
				t.Fatalf("%d job rows left", n)
			}
			s.fullDerivationAgrees(t, "after the joint derivation")
		})
	}
}

// Devices reconnecting right after a restore send their uploads within a
// moment of each other: the first is still being evaluated at once
// (recoveryUploadCheap) when the others arrive. None is answered
// server_busy: each waits for the account's next derivation, which starts
// once the evaluations in flight have ended and joins every one that has
// arrived, and the state it reaches is the full replay's.
func TestRecoveryUploadsArrivingTogetherShareADerivation(t *testing.T) {
	type upload struct {
		d   *device
		who string
	}
	cases := []struct {
		name   string
		staged bool
		ups    func(s *restoreScenario) []upload
		most   int64
	}{
		{"two uploads", false, func(s *restoreScenario) []upload { return []upload{{s.a, "A"}, {s.c, "C"}} }, 1},
		{"three finals", false, func(s *restoreScenario) []upload { return []upload{{s.a, "A"}, {s.b, "B"}, {s.c, "C"}} }, 2},
		{"three finals, staged", true, func(s *restoreScenario) []upload {
			return []upload{{s.a, "A"}, {s.b, "B"}, {s.c, "C"}}
		}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newRestoreScenario(t)
			if tc.staged {
				s.svc.StagingThreshold = 1
			}
			ctx := context.Background()
			hold, entered := make(chan struct{}), make(chan struct{})
			var first atomic.Bool
			var let sync.Once
			release := func() { let.Do(func() { close(hold) }) }
			s.svc.SetRecoveryJobHooksForTest(func(point string) error {
				if point == "cheap" && first.CompareAndSwap(false, true) {
					close(entered) // the first upload's evaluation, held; the others' go on
					<-hold
				}
				return nil
			}, 5*time.Minute, time.Millisecond)
			stop, err := s.svc.StartRecoveryJobs(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer stop()
			defer release()
			ups := tc.ups(s)
			results := make([]*protocol.RecoveryUploadResponse, len(ups))
			errs := make([]error, len(ups))
			submit := make([]func(), len(ups))
			want := make([]int, len(ups))
			for i, u := range ups {
				list := own(s.lost, u.d)
				want[i] = len(list)
				submit[i] = s.submitter(t, u.d, byte(40+i), list, &results[i], &errs[i])
			}
			all0 := derivations(t)
			var wg sync.WaitGroup
			answered := make([]chan struct{}, len(ups))
			for i := range ups {
				answered[i] = make(chan struct{})
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer close(answered[i])
					submit[i]()
				}()
				if i == 0 {
					<-entered
					continue
				}
				// Waiting for the next derivation, not answered.
				for s.svc.RecoveryJobsQueuedForTest(s.account) != i {
					select {
					case <-answered[i]:
						t.Fatalf("upload %d (%s) answered while the first was evaluated: %v", i, ups[i].who, errs[i])
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			release()
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("upload %d (%s): %v", i, ups[i].who, err)
				}
				if st := statuses(results[i]); st["joined"] != want[i] {
					t.Fatalf("upload %d (%s): %v; want %d joined", i, ups[i].who, st, want[i])
				}
			}
			all := derivations(t)
			t.Logf("%d derivations for %d uploads", all-all0, len(ups))
			if all-all0 > tc.most {
				t.Fatalf("%d derivations for %d uploads arriving together; want at most %d", all-all0, len(ups), tc.most)
			}
			if n := s.jobRows(t); n != 0 {
				t.Fatalf("%d job rows left", n)
			}
			s.fullDerivationAgrees(t, "after the uploads arriving together")
		})
	}
}

// An upload that joins nothing and one that joins are evaluated at once
// together, and the first is answered while the second is still evaluated.
// The account's jobs stay one entry: the second's job gets the account's one
// runner, and a third device's upload meanwhile waits for that runner's next
// derivation, never answered server_busy and never served by a second
// runner.
func TestUploadAnsweredWhileAnotherIsEvaluatedKeepsOneRunner(t *testing.T) {
	s := newRestoreScenario(t)
	ctx := context.Background()
	first, second, held := make(chan struct{}), make(chan struct{}), make(chan struct{})
	gate := func() (chan struct{}, func()) {
		c, once := make(chan struct{}), &sync.Once{}
		open := func() { once.Do(func() { close(c) }) }
		t.Cleanup(open)
		return c, open
	}
	letFirst, openFirst := gate()
	letSecond, openSecond := gate()
	letRunner, openRunner := gate()
	var cheap, attempts atomic.Int32
	s.svc.SetRecoveryJobHooksForTest(func(point string) error {
		switch {
		case point == "cheap":
			switch cheap.Add(1) {
			case 1:
				close(first)
				<-letFirst
			case 2:
				close(second)
				<-letSecond
			}
		case point == "attempt" && attempts.Add(1) == 1:
			close(held) // the account's runner, before its first derivation
			<-letRunner
		}
		return nil
	}, 5*time.Minute, time.Millisecond)
	stop, err := s.svc.StartRecoveryJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	defer func() { openFirst(); openSecond(); openRunner() }() // before stop: the held work ends
	part := frameEntry(t, own(s.lost, s.a)[0], 64)[0]
	bList, cList := own(s.lost, s.b), own(s.lost, s.c)
	results := make([]*protocol.RecoveryUploadResponse, 3)
	errs := make([]error, 3)
	submit := []func(){
		s.submitter(t, s.a, 60, []protocol.RecoveryEntry{part}, &results[0], &errs[0]),
		s.submitter(t, s.b, 61, bList, &results[1], &errs[1]),
		s.submitter(t, s.c, 62, cList, &results[2], &errs[2]),
	}
	done := make([]chan struct{}, 3)
	for i := range done {
		done[i] = make(chan struct{})
	}
	run := func(i int) {
		go func() {
			defer close(done[i])
			submit[i]()
		}()
	}
	run(0)
	<-first
	run(1)
	<-second
	openFirst() // A's part is answered while B's upload is still evaluated
	<-done[0]
	if errs[0] != nil || statuses(results[0])["part_stored"] != 1 {
		t.Fatalf("A's part: %v %v", statuses(results[0]), errs[0])
	}
	openSecond() // B's upload joins: its job gets the runner
	<-held
	select {
	case <-s.svc.RecoveryJobDoneForTest(s.account):
		t.Fatal("the account's jobs were forgotten while its runner serves B's job")
	default:
	}
	run(2)
	waitFor(t, func() bool {
		select {
		case <-done[2]:
			return true
		default:
		}
		return s.svc.RecoveryJobsQueuedForTest(s.account) == 1 || attempts.Load() > 1
	})
	select {
	case <-done[2]:
		t.Fatalf("C's upload answered while the runner held B's job: %v %v", statuses(results[2]), errs[2])
	default:
	}
	if n := attempts.Load(); n != 1 {
		t.Fatalf("%d derivation attempts while the account's runner was held; want its one runner", n)
	}
	openRunner()
	<-done[1]
	<-done[2]
	for i, want := range map[int]int{1: len(bList), 2: len(cList)} {
		if errs[i] != nil || statuses(results[i])["joined"] != want {
			t.Fatalf("upload %d: %v %v; want %d joined", i, statuses(results[i]), errs[i], want)
		}
	}
	if n := s.jobRows(t); n != 0 {
		t.Fatalf("%d job rows left", n)
	}
	s.fullDerivationAgrees(t, "after the uploads")
}

// The server stops while one upload's job is about to run and another's row
// is about to be written: the account's runner ends first, the row's write
// after it. Each request is answered (server_busy), each job ends once, and
// the next start resumes what was stored to its end.
func TestRecoveryUploadsStopWithTheServer(t *testing.T) {
	s := newRestoreScenario(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempt, letAttempt := make(chan struct{}), make(chan struct{})
	storing, letStore := make(chan struct{}), make(chan struct{})
	stopped := make(chan struct{}, 8)
	var once, onceAttempt, onceStore sync.Once
	var stores atomic.Int32
	releaseAttempt := func() { onceAttempt.Do(func() { close(letAttempt) }) }
	releaseStore := func() { onceStore.Do(func() { close(letStore) }) }
	defer releaseAttempt()
	defer releaseStore()
	s.svc.SetRecoveryJobHooksForTest(func(point string) error {
		switch point {
		case "attempt":
			once.Do(func() {
				close(attempt)
				<-letAttempt
			})
		case "store":
			if stores.Add(1) == 2 {
				close(storing)
				<-letStore
			}
		case "stopped":
			stopped <- struct{}{}
		}
		return nil
	}, 5*time.Minute, time.Millisecond)
	stop, err := s.svc.StartRecoveryJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ups := []struct {
		d    *device
		list []protocol.RecoveryEntry
	}{{s.b, entries(s.bHolds)}, {s.c, own(s.lost, s.c)}}
	errs := make([]error, len(ups))
	results := make([]*protocol.RecoveryUploadResponse, len(ups))
	submit := make([]func(), len(ups))
	for i, u := range ups {
		submit[i] = s.submitter(t, u.d, byte(20+i), u.list, &results[i], &errs[i])
	}
	var wg sync.WaitGroup
	for i := range ups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			submit[i]()
		}()
		if i == 0 {
			<-attempt // the first job is stored and about to run
		} else {
			<-storing // the second's row is about to be written
		}
	}
	cancel()
	releaseAttempt()
	<-stopped // the runner ended with the server
	releaseStore()
	wg.Wait()
	stop()
	for i, err := range errs {
		var pe *protocol.Error
		if !errors.As(err, &pe) || pe.Code != "server_busy" {
			t.Fatalf("upload %d: %v; want server_busy", i, err)
		}
	}
	// The next start resumes the stored job and ends it.
	if n := s.jobRows(t); n != 1 {
		t.Fatalf("%d job rows after the stop; want the first job's", n)
	}
	s.svc.SetRecoveryJobHooksForTest(nil, 5*time.Minute, time.Millisecond)
	stop, err = s.svc.StartRecoveryJobs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	waitFor(t, func() bool { return s.jobRows(t) == 0 })
	<-s.svc.RecoveryJobDoneForTest(s.account)
	s.fullDerivationAgrees(t, "after the resumed job")
}

// submitter opens d's recovery and gives it a credential of its own, and
// returns a function submitting its upload of list as a recovery job.
func (s *restoreScenario) submitter(t *testing.T, d *device, n byte, list []protocol.RecoveryEntry, resp **protocol.RecoveryUploadResponse,
	err *error) func() {
	t.Helper()
	ctx := context.Background()
	r, _ := s.startRecovery(t, d, nil)
	hash := bytes.Repeat([]byte{n}, 32)
	if err := s.svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		return tx.Account(s.account).InsertCredential(hash, "device", d.inst.InstallID, nil)
	}); err != nil {
		t.Fatal(err)
	}
	cred := protocol.StoredCredential{Hash: hash, Kind: "device"}
	req := protocol.RecoveryUploadRequest{AccountID: s.account, InstallID: d.inst.InstallID, RecoveryID: r.id, Entries: list,
		Steps: protocol.AllRecoveryEndSteps}
	svc := s.svc
	return func() {
		*resp, *err = svc.SubmitRecoveryUpload(ctx, req, protocol.AuthorizeStoredCredential(svc.Now, cred), cred)
	}
}

// restart stops the server and starts it again on the same data directory.
func (e *env) restart(t *testing.T) {
	t.Helper()
	if err := e.svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	e.reopen(t)
}

func (e *env) jobRows(t *testing.T) int {
	t.Helper()
	n := 0
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		rows, err := r.RecoveryJobs()
		n = len(rows)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// joinedAnywayScenario: on the lost day B subscribes to a feed (creating its
// podcast), A subscribes to it too (joining B's podcast) and C changes its
// discovery policy. After the restore, A recovers its subscription first:
// B's creating subscription is missing, so the derivation joins A's
// registration anyway (it contributes nothing). When settled, B recovers its
// subscription too, A's registration takes effect, and both recoveries
// finish. Then a second backup is taken and restored; when not settled, B's
// phone, which lost its receipt, pushes its subscription again: a
// provisional receipt that creates the same podcast. Last, C recovers its
// change, which sorts after the second backup's base.
func joinedAnywayScenario(t *testing.T, settled bool) (e *env, all int64) {
	t.Helper()
	e = newEnv(t)
	a, b, c := e.device("A"), e.device("B"), e.device("C")
	backup := e.backup(t)
	atBackup := e.headSeq(t)
	feed := map[string]any{"feed_url": "https://example.com/joined"}
	e.clock += minute
	subB := e.fact(b, "podcast.subscribe", nil, []any{}, feed)
	e.pushOK(t, b, subB, "applied")
	e.clock += minute
	e.pushOK(t, a, e.fact(a, "podcast.subscribe", nil, []any{}, feed), "applied")
	e.clock += minute
	e.pushOK(t, c, e.fact(c, "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
		map[string]any{"new_episodes_action": "inbox"}), "applied")
	lost := e.logCommits(t, atBackup)
	if len(lost) != 3 {
		t.Fatalf("%d lost commits", len(lost))
	}
	e.restore(t, backup)
	a, b, c = e.successor(t, a), e.successor(t, b), e.successor(t, c)
	ra, _ := e.startRecovery(t, a, nil)
	if st := statuses(ra.upload(t, entries(lost[1:2]))); st["joined"] == 0 || len(st) != 1 {
		t.Fatalf("A's upload: %v", st)
	}
	p := contract.PodcastID(e.namespace, subB["op_id"].(string))
	if e.records()["podcast/"+p+"/subscription"] != "" {
		t.Fatalf("A's registration joined a podcast the archive does not create")
	}
	if settled {
		rb, _ := e.startRecovery(t, b, nil)
		if st := statuses(rb.upload(t, entries(lost[:1]))); st["joined"] == 0 || len(st) != 1 {
			t.Fatalf("B's upload: %v", st)
		}
		ra.finish(t, true)
		rb.finish(t, true)
	}
	e.fullDerivationAgrees(t, "before the second backup")
	e.restore(t, e.backup(t))
	b, c = e.successor(t, b), e.successor(t, c)
	if !settled {
		if again := e.push(b, subB); again[0].Status != "accepted" {
			t.Fatalf("B's push again: %+v", again)
		}
	}
	all = derivations(t)
	rc, _ := e.startRecovery(t, c, nil)
	if st := statuses(rc.upload(t, own(lost, c))); st["joined"] != 1 || len(st) != 1 {
		t.Fatalf("C's upload: %v", st)
	}
	e.fullDerivationAgrees(t, "after C's upload")
	if got := e.records()["podcast/"+p+"/subscription"]; got == "" {
		t.Fatalf("the podcast's subscription is missing")
	}
	return e, derivations(t) - all
}

// A backup taken while a recovery has joined a registration whose podcast
// the archive does not create yet is not the replay of its archive up to its
// last entry: the full replay holds that registration back until the
// podcast exists. After its restore, when the podcast's creation arrives (a
// provisional receipt), the registration takes effect, as in the whole
// archive's replay, in one derivation.
func TestRecoveryAfterARestoreOfAnUnsettledBackup(t *testing.T) {
	if _, all := joinedAnywayScenario(t, false); all != 1 {
		t.Fatalf("%d derivations; want 1", all)
	}
}

// A backup taken once the registration took effect (and the recoveries
// finished) is the replay of its archive: after its restore, a recovery is
// one derivation that reaches the whole archive's replay.
func TestRecoveryAfterARestoreOfASettledBackup(t *testing.T) {
	if _, all := joinedAnywayScenario(t, true); all != 1 {
		t.Fatalf("%d derivations; want 1", all)
	}
}

// Two restores, in random orders: two feeds each created by one device and
// joined by another on the day the first backup lacks, and a later change;
// a random part of it recovered before a second backup; after that backup's
// restore, each creator that had not recovered pushes its subscription
// again (a provisional receipt) or uploads it, and the rest recover in a
// random order. After every upload the state is the full replay's.
func TestRecoveryAcrossTwoRestoresIsTheFullReplay(t *testing.T) {
	for seed := uint64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 29))
			e := newEnv(t)
			names := []string{"B", "A", "D", "C", "E"} // creator, joiner, creator, joiner, a later change
			devs := map[string]*device{}
			for _, n := range names {
				devs[n] = e.device(n)
			}
			backup := e.backup(t)
			atBackup := e.headSeq(t)
			subs := map[string]map[string]any{}
			for i, n := range names[:4] {
				e.clock += minute
				subs[n] = e.fact(devs[n], "podcast.subscribe", nil, []any{}, map[string]any{"feed_url": fmt.Sprintf("https://example.com/%d", i/2)})
				e.pushOK(t, devs[n], subs[n], "applied")
			}
			e.clock += minute
			e.pushOK(t, devs["E"], e.fact(devs["E"], "account.set_discovery_policy", nil, []any{map[string]any{"entity": "account", "id": e.account}},
				map[string]any{"new_episodes_action": "inbox"}), "applied")
			lost := e.logCommits(t, atBackup)
			if len(lost) != len(names) {
				t.Fatalf("%d lost commits", len(lost))
			}
			holds := map[string][]protocol.RecoveryEntry{}
			for i, n := range names {
				holds[n] = lost[i].entries
			}
			e.restore(t, backup)
			for _, n := range names {
				devs[n] = e.successor(t, devs[n])
			}
			recovered := map[string]bool{}
			upload := func(n, when string) {
				t.Helper()
				r, _ := e.startRecovery(t, devs[n], nil)
				if st := statuses(r.upload(t, holds[n])); st["joined"]+st["known"]+st["replaced"] != len(holds[n]) {
					t.Fatalf("%s's upload %s: %v", n, when, st)
				}
				recovered[n] = true
				e.fullDerivationAgrees(t, n+"'s upload "+when)
			}
			for _, i := range rng.Perm(len(names)) {
				if rng.IntN(2) == 0 {
					upload(names[i], "before the second backup")
				}
			}
			e.restore(t, e.backup(t))
			for _, n := range names {
				devs[n] = e.successor(t, devs[n])
			}
			for _, n := range []string{"B", "D"} {
				if !recovered[n] && rng.IntN(2) == 0 {
					e.clock += minute
					if again := e.push(devs[n], subs[n]); again[0].Status != "accepted" {
						t.Fatalf("%s's push again: %+v", n, again)
					}
				}
			}
			for _, i := range rng.Perm(len(names)) {
				if !recovered[names[i]] {
					upload(names[i], "after the second restore")
				}
			}
		})
	}
}

// An account not yet compacted keeps its whole history, so a recovery
// refuses nothing before its replay base's F (PROTOCOL §17.1, §17.13): a
// lost entry that sorts before F is joined, by protocol 1 and by protocol
// 2, and the account reaches its whole archive's replay (the derivation
// starts before the entry, not from the base).
func TestUncompactedAccountJoinsBeforeItsBase(t *testing.T) {
	for _, version := range []int{protocol.Version1, protocol.Version2} {
		t.Run(fmt.Sprint("protocol ", version), func(t *testing.T) {
			ctx := context.Background()
			l := newListenEnv(t)
			a, b := l.device("A"), l.device("B")
			two, three := l.episodeRef(l.p, l.g, "two"), l.episodeRef(l.p, l.g, "three")
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
			backup := l.backup(t)
			atBackup := l.headSeq(t)
			l.clock += minute
			mark := l.lfact(a, "episode.mark_played", two, map[string]any{"reset_position": true})
			l.pushOK(t, a, mark, "applied")
			lost := l.logCommits(t, atBackup)
			l.restore(t, backup)
			b2 := l.successor(t, b)
			l.clock += minute
			l.pushOK(t, b2, l.lfact(b2, "favorite.set", three, map[string]any{"on": true}), "applied")
			// The base at the head: the lost timeline's entry sorts before F.
			l.endRecovery(t)
			l.advanceBase(t, l.headRevision())
			a2 := l.successor(t, a)
			r, _ := l.startRecovery(t, a2, nil)
			var resp *protocol.RecoveryUploadResponse
			if version == protocol.Version1 {
				resp = r.upload(t, own(lost, a))
			} else {
				resp = r.uploadV2(t, own(lost, a), true)
			}
			if st := statuses(resp); st["joined"] == 0 || len(st) != 1 {
				t.Fatalf("the lost entry before F on an account not compacted: %v %+v", st, resp.Results)
			}
			waitFor(t, func() bool {
				pending, err := l.svc.DerivationPending(ctx, l.account)
				return err == nil && !pending
			})
			if !archived(t, l.env, mark["op_id"].(string)) {
				t.Fatal("the joined entry is not archived")
			}
			l.fullDerivationAgrees(t, "after a join before F")
		})
	}
}
