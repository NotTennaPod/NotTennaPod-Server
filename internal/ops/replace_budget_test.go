package ops

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// TestReplaceFence100k measures Replace library's publication on a large
// library (PROTOCOL §17.16): how long the fence holds the account (the
// pre-replace backup and the publication) and each part, with a replacing
// library as large as the one it replaces. 13 podcasts of 2,000 episodes
// (26,000, the household's shape) by default; NTP_REPLACE_PODS=50 gives
// 100,000.
func TestReplaceFence100k(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 13
	if s := os.Getenv("NTP_REPLACE_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	l := newLibrary(t, pods)
	ctx := context.Background()
	st := l.svc.Store
	var im storage.Import
	if err := st.Write(ctx, func(w *storage.WriteTx) error {
		acct := w.Account(l.account)
		var err error
		if im, _, err = acct.ReserveImport(storage.Import{ImportID: contract.NewUUID(), Kind: "android_db", Fingerprint: strings.Repeat("0", 64),
			Size: 1, FileName: "a.db", Replaces: true}); err != nil {
			return err
		}
		return acct.SetImportStatus(im.ImportID, "processing", "")
	}); err != nil {
		t.Fatal(err)
	}
	// The replacing library: a copy of the account's own under the new
	// log_id, so publication deletes and copies a library of this size.
	staging := filepath.Join(t.TempDir(), "staging.db")
	db, err := sql.Open("sqlite", filepath.Join(st.Dir(), "nottennapod.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`VACUUM INTO ?`, staging); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if db, err = sql.Open("sqlite", staging); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE account_logs SET log_id = ? WHERE account_id = ?`, im.LogID, l.account); err != nil {
		t.Fatal(err)
	}
	db.Close()
	base := storage.Head{LogID: im.LogID, Epoch: im.Epoch, Digest: make([]byte, 32)}

	fenced := time.Now()
	if err := st.Write(ctx, func(w *storage.WriteTx) error {
		_, err := w.Account(l.account).FenceReplace(im.ImportID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	backups := t.TempDir()
	took := time.Now()
	info, err := st.BackupAs(ctx, backups, func(taken time.Time) (string, error) { return storage.BackupName(backups, taken) },
		storage.BackupOptions{Kind: storage.BackupPreReplace})
	if err != nil {
		t.Fatal(err)
	}
	backedUp := time.Since(took)
	if err := st.Write(ctx, func(w *storage.WriteTx) error {
		return w.Account(l.account).ReplaceBackedUp(im.ImportID, filepath.Base(info.Path))
	}); err != nil {
		t.Fatal(err)
	}
	took = time.Now()
	if err := st.PublishImport(ctx, staging, l.account, im.ImportID, base, "{}"); err != nil {
		t.Fatal(err)
	}
	published := time.Since(took)
	t.Logf("%d episodes: the fence held %v: pre-replace backup %v (%.1f MB), publication %v", pods*2000, time.Since(fenced), backedUp,
		float64(info.Size)/1e6, published)
	if h := l.head(); h.LogID != im.LogID {
		t.Fatalf("the account's library is %s, want %s", h.LogID, im.LogID)
	}
}
