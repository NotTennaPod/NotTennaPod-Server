package protocol

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Pushes in flight (PROTOCOL §6.4). A push runs to its end once its request
// is read, whether or not its client still waits, so a client that gave up
// and sent the same operations again finds them in its transport slots and
// gets their receipts back as duplicates. One installation's pushes run one
// at a time. A push request is answered within PushWait: one that waited
// that long for an earlier push of its installation, or whose own work runs
// that long, is answered server_busy with retry_after, and its work, if it
// began, goes on. Nothing is admitted twice: a later push reads the slots an
// earlier one consumed.

// PushWait is how long a push request waits for its answer before it
// answers server_busy: under every client's 30 s idle timeout.
const PushWait = 20 * time.Second

type pushFlight struct {
	started time.Time
	done    chan struct{}
}

type pushFlights struct {
	mu      sync.Mutex
	running map[string]*pushFlight // by account and installation
	wg      sync.WaitGroup         // the pushes answered while their work runs on
	wait    time.Duration          // test seam (0: PushWait)
	waiting func()                 // test seam: a push begins to wait for an earlier one
}

var flightsByStore sync.Map // *storage.Store → *pushFlights

func (s *Service) pushFlights() *pushFlights {
	v, _ := flightsByStore.LoadOrStore(s.Store, &pushFlights{running: map[string]*pushFlight{}})
	return v.(*pushFlights)
}

func flightKey(accountID, installID string) string { return accountID + "\x00" + installID }

// SetPushWaitForTest sets how long a push request waits for its answer
// (0: PushWait), and f to run whenever a push begins to wait for an earlier
// one of its installation (nil: none).
func (s *Service) SetPushWaitForTest(d time.Duration, f func()) {
	fl := s.pushFlights()
	fl.mu.Lock()
	fl.wait, fl.waiting = d, f
	fl.mu.Unlock()
}

func (f *pushFlights) seams() (time.Duration, func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wait > 0 {
		return f.wait, f.waiting
	}
	return PushWait, f.waiting
}

// SyncWriteRunning reports whether a push, a recovery upload job or an
// account rebuild is running anywhere on this server. The database has one
// writer, so such work may hold it for long whichever account or device it
// serves; a request that meets it is answered from its turn (server_busy
// within PushWait), so nothing it does before that may wait for the writer.
func (s *Service) SyncWriteRunning(accountID, installID string) bool {
	f := s.pushFlights()
	f.mu.Lock()
	pushing := len(f.running) > 0
	f.mu.Unlock()
	if pushing {
		return true
	}
	reg := s.recoveryJobs()
	reg.mu.Lock()
	jobs := len(reg.accounts) > 0
	reg.mu.Unlock()
	if jobs {
		return true
	}
	rebuildingHere := false
	rebuilding.Range(func(k, _ any) bool {
		if key, ok := k.(rebuildKey); ok && key.store == s.Store {
			rebuildingHere = true
			return false
		}
		return true
	})
	return rebuildingHere
}

// WaitPushes waits for the pushes and snapshot builds whose work went on
// after their answer; end the context they run in first.
func (s *Service) WaitPushes() {
	s.pushFlights().wg.Wait()
	if s.Views != nil {
		s.Views.Wait()
	}
}

// PushAnswered is Push for a request that must be answered within PushWait:
// Push's result, or server_busy with retry_after while the push goes on in
// ctx, which its client giving up does not end.
func (s *Service) PushAnswered(ctx context.Context, req PushRequest, authorize Authorize) (*PushResponse, error) {
	f := s.pushFlights()
	wait, _ := f.seams()
	started := time.Now()
	type result struct {
		resp *PushResponse
		err  error
	}
	var mu sync.Mutex
	answered := false // server_busy, the push going on
	done := make(chan result, 1)
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		resp, err := s.Push(ctx, req, authorize)
		mu.Lock()
		defer mu.Unlock()
		if answered {
			took := time.Since(started).Round(time.Millisecond)
			switch {
			case err == nil:
				slog.Info("sync: a push answered busy has committed; its device's retry is answered from its slots",
					"account", req.AccountID, "install_id", req.InstallID, "duration", took)
			case !isBusy(err):
				slog.Warn("sync: a push answered busy ended without its commit; its device sends it again",
					"account", req.AccountID, "install_id", req.InstallID, "duration", took, "error", err)
			}
		}
		done <- result{resp, err}
	}()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case r := <-done:
		return r.resp, r.err
	case <-timer.C:
	}
	mu.Lock()
	defer mu.Unlock()
	select {
	case r := <-done:
		return r.resp, r.err // ended meanwhile
	default:
	}
	answered = true
	return nil, busyFor(time.Since(started), "This server is still applying this push; send it again shortly.")
}

func isBusy(err error) bool {
	var pe *Error
	return errors.As(err, &pe) && pe.Code == "server_busy"
}

// busyFor answers a push request that stops waiting for work running for
// age: retry_after grows with it.
func busyFor(age time.Duration, message string) error {
	retry := min(max(age/6, 10*time.Second), 30*time.Second)
	return &Error{Status: 503, Code: "server_busy", Message: message, RetryAfter: retry}
}

// enterPush waits until no other push of the installation runs and claims
// its turn; release ends it. A push that waited nine tenths of the wait is
// busy, so that one whose turn comes still has time to be answered from its
// slots.
func (s *Service) enterPush(ctx context.Context, accountID, installID string) (release func(), err error) {
	f := s.pushFlights()
	key := flightKey(accountID, installID)
	wait, waiting := f.seams()
	timer := time.NewTimer(wait - wait/10)
	defer timer.Stop()
	for {
		f.mu.Lock()
		cur := f.running[key]
		if cur == nil {
			mine := &pushFlight{started: time.Now(), done: make(chan struct{})}
			f.running[key] = mine
			f.mu.Unlock()
			return func() {
				f.mu.Lock()
				if f.running[key] == mine {
					delete(f.running, key)
				}
				f.mu.Unlock()
				close(mine.done)
			}, nil
		}
		f.mu.Unlock()
		if waiting != nil {
			waiting()
		}
		select {
		case <-cur.done:
		case <-timer.C:
			return nil, busyFor(time.Since(cur.started), "This server is still applying an earlier push from this device; send it again shortly.")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// SetPushBeforeCommitForTest runs f inside every push's transaction, before
// its commit (nil: none). Set it before the pushes it affects.
func (s *Service) SetPushBeforeCommitForTest(f func() error) { s.beforeCommit = f }
