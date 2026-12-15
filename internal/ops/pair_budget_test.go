package ops

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// BackupPairRestore100k (PROTOCOL §17.15; NTP_PAIR_BUDGET_PODS sets the
// library's podcasts of 2,000 episodes, default 2; 13 is the household's
// 26k shape, 50 the budgets' 100k): a backup folder of a library with its
// replay base (its files' bytes and time), a day of changes lost after it
// (about 400 entries), the restore of the folder with its pair and restore
// checkpoint (time; a copy of the main file measured beside the clone),
// and the phone's upload of what it lost, derived from the restore
// checkpoint (limit 30 s) and equal to what the server had.
func TestBackupPairRestore100k(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	pods := 2
	if s := os.Getenv("NTP_PAIR_BUDGET_PODS"); s != "" {
		pods, _ = strconv.Atoi(s)
	}
	l := newLibrary(t, pods)
	l.advanceBase(t, l.headRevision())
	took := time.Now()
	backup := l.env.backup(t)
	t.Logf("%d episodes: backup folder in %v", pods*2000, time.Since(took))
	entries, _ := os.ReadDir(backup)
	for _, e := range entries {
		if fi, err := e.Info(); err == nil {
			t.Logf("  %s: %.1f MB", e.Name(), float64(fi.Size())/1e6)
		}
	}
	t.Logf("  main file %.1f MB, base file %.1f MB uncompressed", fileMB(filepath.Join(l.svc.Store.Dir(), "nottennapod.db")),
		fileMB(l.svc.Store.BasePath(l.account, l.head().LogID)))
	atBackup := l.headSeq(t)
	for n := 0; n < 400; n += 50 {
		l.clock += minute
		var batch []map[string]any
		for i := range 50 {
			batch = append(batch, l.lfact(l.a, "episode.mark_played", l.all[(n+i)%len(l.all)], map[string]any{"reset_position": false}))
		}
		l.push(l.a, batch...)
	}
	want := l.records()
	lost := l.logCommits(t, atBackup)
	took = time.Now()
	l.restore(t, backup)
	t.Logf("restore of the folder, pair installed and checkpoint kept: %v (clones: %v)", time.Since(took), storage.ClonesSupported(l.svc.Store.Dir()))
	cp := filepath.Join(l.svc.Store.Dir(), "checkpoints", strconv.FormatInt(l.head().Epoch, 10)+".db")
	took = time.Now()
	if err := copyFile(cp, filepath.Join(t.TempDir(), "copy.db")); err != nil {
		t.Fatal(err)
	}
	t.Logf("a copy of the checkpoint (no clones): %v", time.Since(took))
	_, before, _ := protocol.StagedDerivations()
	a2 := l.successor(t, l.a)
	r, _ := l.startRecovery(t, a2, nil)
	took = time.Now()
	resp := r.upload(t, own(lost, l.a))
	derived := time.Since(took)
	if st := statuses(resp); st["joined"] != 400 {
		t.Fatalf("the lost entries: %v", st)
	}
	if _, after, _ := protocol.StagedDerivations(); after == before {
		t.Error("the upload was not derived from the restore checkpoint")
	}
	rep := protocol.LastDerivationForTest()
	t.Logf("the upload of 400 lost entries, derived from the checkpoint: %v (clone %v, end pass %v, %d rows written)", derived, rep.Stage.Took,
		rep.EndPass, rep.Rows)
	if derived > 30*time.Second {
		t.Errorf("the derivation took %v; the limit is 30 s", derived)
	}
	r.finish(t, true)
	sameRecords(t, want, l.records())
}

// copyFile copies src to dst byte for byte (a restore checkpoint where the
// file system makes no clones).
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
