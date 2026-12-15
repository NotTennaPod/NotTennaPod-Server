package views_test

// PROTOCOL §17.16: the read model across a Replace library, whose new library
// has another log at a later generation.

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views"
)

// replaceAccount replaces the account's library with an empty new one, as
// a Replace's publication does.
func (e *cacheEnv) replaceAccount() storage.Import {
	e.t.Helper()
	ctx := context.Background()
	var im storage.Import
	if err := e.store.Write(ctx, func(w *storage.WriteTx) error {
		acct := w.Account(e.account)
		var err error
		if im, _, err = acct.ReserveImport(storage.Import{
			ImportID:    contract.NewUUID(),
			Kind:        "opml",
			Fingerprint: strings.Repeat("0", 64),
			Size:        1,
			FileName:    "feeds.opml",
			Replaces:    true,
		}); err != nil {
			return err
		}
		return acct.SetImportStatus(im.ImportID, "processing", "")
	}); err != nil {
		e.t.Fatal(err)
	}
	serverID, err := e.store.ServerID(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	keys, err := e.store.ReceiptKeys(ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	var namespace string
	if err := e.store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		namespace, err = r.Account(e.account).Namespace()
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	dir := e.t.TempDir()
	staging, err := storage.OpenStaging(ctx, dir, serverID, keys, storage.WithClock(e.clock))
	if err != nil {
		e.t.Fatal(err)
	}
	base := storage.Head{LogID: im.LogID, Epoch: im.Epoch, Digest: make([]byte, 32)}
	if err := staging.Write(ctx, func(w *storage.WriteTx) error {
		return w.MirrorAccount(e.account, namespace, base)
	}); err != nil {
		e.t.Fatal(err)
	}
	if err := staging.Close(); err != nil {
		e.t.Fatal(err)
	}
	if err := e.store.Write(ctx, func(w *storage.WriteTx) error {
		_, err := w.Account(e.account).FenceReplace(im.ImportID)
		return err
	}); err != nil {
		e.t.Fatal(err)
	}
	backups := e.t.TempDir()
	info, err := e.store.BackupAs(ctx, backups, func(taken time.Time) (string, error) {
		return storage.BackupName(backups, taken)
	}, storage.BackupOptions{Kind: storage.BackupPreReplace})
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.store.Write(ctx, func(w *storage.WriteTx) error {
		return w.Account(e.account).ReplaceBackedUp(im.ImportID, filepath.Base(info.Path))
	}); err != nil {
		e.t.Fatal(err)
	}
	if err := e.store.PublishImport(ctx, filepath.Join(dir, "nottennapod.db"), e.account, im.ImportID, base, "{}"); err != nil {
		e.t.Fatal(err)
	}
	return im
}

// After a Replace the old views expire, the new library is built, served
// and registered, and a delayed request of the earlier library neither
// registers a view nor expires the new one's.
func TestCacheAndSpoolReadAfterReplace(t *testing.T) {
	e := newCacheEnv(t)
	ctx := context.Background()

	incBefore := e.spool.Incarnation(e.account)
	before, err := e.cache.Get(ctx, e.account, nil, func(_ *storage.ReadTx, lib *views.Library) error {
		e.spool.Observe(e.account, lib)
		return nil
	})
	if err != nil {
		t.Fatalf("read before replace: %v", err)
	}
	oldView, err := e.spool.Put(e.account, incBefore, before, "/v1/read/episodes?", before.Queue(), map[string]any{})
	if err != nil {
		t.Fatalf("put view before replace: %v", err)
	}

	im := e.replaceAccount()

	if _, err := e.spool.Read(e.account, oldView, "/v1/read/episodes?", 0, 10, nil, before.Identity()); !errors.Is(err, views.ErrExpired) {
		t.Fatalf("old view after replace: %v, want ErrExpired", err)
	}

	incAfter := e.spool.Incarnation(e.account)
	after, err := e.cache.Get(ctx, e.account, nil, func(_ *storage.ReadTx, lib *views.Library) error {
		e.spool.Observe(e.account, lib)
		return nil
	})
	if err != nil {
		t.Fatalf("cache.Get after replace: %v", err)
	}
	if after.Head.LogID != im.LogID {
		t.Fatalf("after replace log_id = %q, want %q", after.Head.LogID, im.LogID)
	}
	newView, err := e.spool.Put(e.account, incAfter, after, "/v1/read/episodes?", after.Queue(), map[string]any{})
	if err != nil {
		t.Fatalf("spool.Put after replace: %v", err)
	}
	page, err := e.spool.Read(e.account, newView, "/v1/read/episodes?", 0, 10, nil, after.Identity())
	if err != nil {
		t.Fatalf("spool.Read after replace: %v", err)
	}
	if !e.spool.Current(e.account, page) {
		t.Fatalf("spool.Current after replace: false")
	}

	e.spool.Observe(e.account, before)
	if _, err := e.spool.Put(e.account, incAfter, before, "/v1/read/episodes?", before.Queue(), map[string]any{}); !errors.Is(err, views.ErrRetired) {
		t.Fatalf("delayed Put of earlier library: %v, want ErrRetired", err)
	}
	if _, err := e.spool.Read(e.account, newView, "/v1/read/episodes?", 0, 10, nil, after.Identity()); err != nil {
		t.Fatalf("new view after delayed observation of earlier library: %v", err)
	}
	e.mon.check(t)
}

// A reader whose snapshot is of the earlier library, resumed after the new
// one is published, starts again: the cache never goes back to it.
func TestCacheDoesNotRegressAcrossReplace(t *testing.T) {
	ctx := context.Background()
	e := newCacheEnv(t)
	e.mustGet()
	spool, err := views.NewSpool("", e.clock)
	if err != nil {
		t.Fatal(err)
	}
	cache := views.NewCache(e.store, spool, e.clock)
	t.Cleanup(cache.Close)
	mon := &monitor{last: map[uint64]views.Library{}}
	paused, resume := make(chan struct{}), make(chan struct{})
	var once bool
	cache.HookForTesting(mon.hooks(&views.CacheHooks{
		Keyed: func(account string) {
			if account == e.account && !once {
				once = true
				close(paused)
				<-resume
			}
		},
	}))

	oldDone := make(chan *views.Library, 1)
	go func() {
		lib, err := cache.Get(ctx, e.account, nil, nil)
		if err != nil {
			t.Errorf("old reader: %v", err)
		}
		oldDone <- lib
	}()
	<-paused

	im := e.replaceAccount()
	newer, err := cache.Get(ctx, e.account, nil, nil)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	if newer.Head.LogID != im.LogID {
		t.Fatalf("new reader log_id = %q, want %q", newer.Head.LogID, im.LogID)
	}

	close(resume)
	got := <-oldDone
	if got == nil || got.Head.LogID != im.LogID {
		t.Fatalf("resumed pre-replace reader served %+v, want log %q", got, im.LogID)
	}
	mon.check(t)
}
