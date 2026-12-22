package viewstest_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

func TestMain(m *testing.M) {
	storage.AuditViewCaptureForTesting()
	os.Exit(viewstest.Main(m))
}

func TestReadModelObserverActive(t *testing.T) { viewstest.RequireActive(t) }

// observedLibrary is a store whose account holds a small generated library,
// checked by the observer from its first commit.
func observedLibrary(t *testing.T) (*storage.Store, string, string) {
	t.Helper()
	ctx := context.Background()
	s, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	var account string
	if err := s.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		account = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	lib, err := viewstest.Generate(ctx, s, account, viewstest.Spec{Seed: 3, Podcasts: []int{6, 6}, Queue: 3, Now: viewstest.FixedNow, Months: 6, Prefix: "o"})
	if err != nil {
		t.Fatal(err)
	}
	return s, account, lib.Episodes[0][1]
}

func setPlayState(s *storage.Store, account, episode, state string) error {
	return s.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(account).PutRecord(storage.RecordRow{Entity: "episode", EntityID: episode, FieldGroup: "play_state",
			Value: fmt.Sprintf(`{"generation_id":"g","play_state":%q}`, state), Provenance: `["t"]`})
	})
}

// omitted is an advance that read none of the commit's changes: the base's
// content at the snapshot's identity.
func omitted(base, v *views.Version) *views.Version {
	o := *base
	o.Head, o.Clock = v.Head, v.Clock
	return &o
}

// writeRecovering runs a write and returns what it panicked with.
func writeRecovering(f func() error) (p any, err error) {
	defer func() { p = recover() }()
	return nil, f()
}

// An advance that misses a commit's change (an omitted capture) fails the
// writing goroutine with the account, the snapshot and the difference.
func TestObserverFindsAnOmittedCapture(t *testing.T) {
	s, account, episode := observedLibrary(t)
	viewstest.CorruptNextForTesting(s, account, omitted)
	p, err := writeRecovering(func() error { return setPlayState(s, account, episode, "played") })
	m, ok := p.(viewstest.Mismatch)
	if !ok {
		t.Fatalf("the write returned %v and panicked with %v, want a mismatch", err, p)
	}
	if !strings.Contains(m.Message, account) || !strings.Contains(m.Message, "differs from a full build") || !strings.Contains(m.Message, episode) {
		t.Fatalf("the mismatch does not name the account, the difference and the episode: %s", m.Message)
	}
	// The observer goes on from the version it last verified.
	if err := setPlayState(s, account, episode, "unplayed"); err != nil {
		t.Fatal(err)
	}
}
