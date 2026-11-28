package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/version"
)

func runCmd(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	devNull, _ := os.Open(os.DevNull)
	defer devNull.Close()
	code := run(context.Background(), args, devNull, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestVersion(t *testing.T) {
	for _, args := range [][]string{{"--version"}, {"version"}} {
		if code, out, _ := runCmd(t, args...); code != 0 || out != "nottennapod-server "+version.Version+"\n" {
			t.Errorf("%v: %d %q", args, code, out)
		}
	}
}

// --help shows the usage and every option of the command, each with its
// help and default.
func TestHelpListsEveryOption(t *testing.T) {
	code, _, errs := runCmd(t, "--help")
	if code != 2 || !strings.Contains(errs, "Usage:") {
		t.Fatalf("--help: %d %s", code, errs)
	}
	for _, opt := range []string{"-listen", "-data-dir", "-backup-dir", "-backup-time", "-public-url", "-allow-host", "-refresh-interval",
		"-tls-cert", "-tls-key", "-allow-insecure-listen", "-tailscale", "-web-dir", "-ffmpeg", "-ffprobe", "-dev-allow-loopback-feeds",
		"-dev-clock-offset", `(default "127.0.0.1:8080")`} {
		if !strings.Contains(errs, opt) {
			t.Errorf("--help lacks %s:\n%s", opt, errs)
		}
	}
	if _, _, errs := runCmd(t, "keys", "export", "--help"); !strings.Contains(errs, "-passphrase-file") {
		t.Errorf("keys export --help:\n%s", errs)
	}
}

// The service page's report: what the owner needs, as JSON, with the
// keys-not-exported warning until `keys export` (PROTOCOL §14).
func TestServiceReport(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sched := backupsched.New(store, backupsched.Config{})
	info := &serviceInfo{store: store, backups: sched, started: time.Now().Add(-time.Minute), listen: "127.0.0.1:8080"}
	info.addWarning("serving plain HTTP on every network interface")
	v, err := info.report(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Version  string   `json:"version"`
		Uptime   int64    `json:"uptime_seconds"`
		Schema   int      `json:"schema_version"`
		Warnings []string `json:"warnings"`
		Backups  struct {
			Dir  string `json:"dir"`
			Kept int    `json:"kept"`
		} `json:"backups"`
		Listen struct {
			Address string `json:"address"`
			HTTPS   bool   `json:"https"`
		} `json:"listen"`
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Version == "" || got.Uptime < 59 || got.Schema == 0 || got.Backups.Dir == "" || got.Listen.Address != "127.0.0.1:8080" {
		t.Errorf("report %s", b)
	}
	if len(got.Warnings) != 2 || got.Warnings[1] != "keys_not_exported" {
		t.Errorf("warnings %v", got.Warnings)
	}
}

// The service page lists the copies never deleted automatically, on-demand
// backups and the databases restores kept, with their bytes, whether daily
// backups are on or off (PROTOCOL §14).
func TestServiceReportListsSpace(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	backups := filepath.Join(store.Dir(), "backups")
	os.MkdirAll(filepath.Join(backups, backupsched.DailyDir), 0o700)
	os.WriteFile(filepath.Join(backups, "nottennapod-20261001-120000-1.db.gz"), make([]byte, 100), 0o600)
	os.WriteFile(filepath.Join(backups, backupsched.DailyDir, "nottennapod-daily-000001-20261001-033000.db.gz"), make([]byte, 7), 0o600)
	os.WriteFile(filepath.Join(store.Dir(), "nottennapod.db.pre-restore-20261002-080000"), make([]byte, 4000), 0o600)
	os.WriteFile(filepath.Join(store.Dir(), "nottennapod.db.pre-restore-20261002-080000-wal"), make([]byte, 50), 0o600)
	for _, daily := range []bool{true, false} {
		info := &serviceInfo{store: store, started: time.Now(), listen: "127.0.0.1:8080"}
		if daily {
			info.backups = backupsched.New(store, backupsched.Config{})
		}
		v, err := info.report(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(v)
		var got struct {
			Backups *struct {
				Kept int   `json:"kept"`
				Used int64 `json:"used_bytes"`
			} `json:"backups"`
			Manual     backupsched.Use `json:"manual_backups"`
			PreRestore backupsched.Use `json:"pre_restore"`
		}
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if got.Manual != (backupsched.Use{Count: 1, Bytes: 100}) || got.PreRestore != (backupsched.Use{Count: 1, Bytes: 4050}) {
			t.Errorf("daily backups on %v: %s", daily, b)
		}
		if daily && (got.Backups == nil || got.Backups.Kept != 1 || got.Backups.Used != 7) {
			t.Errorf("the daily backups: %s", b)
		}
	}
}

// The service page lists the files of deleted imports that could not be
// removed, with their paths.
func TestServiceReportListsImportFilesNotRemoved(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	dir := filepath.Join(t.TempDir(), "imports")
	upload := filepath.Join(dir, "5d1c1c2e-7c1e-4b9a-9f0e-2a1b3c4d5e6f.upload")
	if err := os.MkdirAll(upload, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upload, "000000"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(upload, 0o500); err != nil { // the chunk cannot be unlinked
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(upload, 0o700) })
	imports := &importer.Runner{Store: store, Dir: dir}
	if err := imports.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer imports.Stop()
	info := &serviceInfo{store: store, imports: imports, started: time.Now(), listen: "127.0.0.1:8080"}
	v, err := info.report(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Warnings      []string `json:"warnings"`
		ImportCleanup struct {
			Pending int      `json:"pending"`
			Paths   []string `json:"paths"`
		} `json:"import_cleanup"`
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.ImportCleanup.Pending != 1 || len(got.ImportCleanup.Paths) != 1 || got.ImportCleanup.Paths[0] != upload {
		t.Errorf("report %s", b)
	}
	want := "files of deleted imports that could not be removed: 1 (" + upload + ")"
	if !strings.Contains(strings.Join(got.Warnings, "\n"), want) {
		t.Errorf("warnings %v", got.Warnings)
	}
}
