package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/backupsched"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/listen"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/refresh"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/version"
)

// serviceInfo assembles the service page (PROTOCOL §14): version and
// uptime, the data directory and database, backups (daily, on-demand and the
// databases restores kept) and the keys, the refresh schedule, the listen
// address, and warnings. It holds no
// credentials; backup errors name only files and folders.
type serviceInfo struct {
	store     *storage.Store
	backups   *backupsched.Scheduler // nil when daily backups are off
	backupDir string                 // --backup-dir; default <data-dir>/backups
	refresher *refresh.Refresher
	imports   *importer.Runner
	started   time.Time
	listen    string
	https     bool
	cert      *listen.Certificate
	// compactionOff is --compaction off (PROTOCOL §17.4).
	compactionOff bool

	mu       sync.Mutex
	warnings []string
}

func (si *serviceInfo) addWarning(w string) {
	si.mu.Lock()
	si.warnings = append(si.warnings, w)
	si.mu.Unlock()
}

func (si *serviceInfo) report(ctx context.Context) (any, error) {
	now := time.Now()
	schema, err := si.store.SchemaVersion(ctx)
	if err != nil {
		return nil, err
	}
	dbBytes := backupsched.DatabaseSize(si.store.Dir())
	si.mu.Lock()
	warnings := append([]string{}, si.warnings...)
	si.mu.Unlock()
	out := map[string]any{
		"version":          version.Version,
		"started_at":       si.started.UnixMilli(),
		"uptime_seconds":   int64(now.Sub(si.started).Seconds()),
		"data_dir":         si.store.Dir(),
		"database_bytes":   dbBytes,
		"schema_version":   schema,
		"keys_exported_at": si.store.KeysExportedAt(),
		"listen":           map[string]any{"address": si.listen, "https": si.https},
	}
	if si.store.KeysExportedAt() == 0 {
		warnings = append(warnings, "keys_not_exported")
	}
	if si.cert != nil {
		out["listen"].(map[string]any)["certificate_expires_at"] = si.cert.NotAfter().UnixMilli()
		if w := si.cert.ExpiryWarning(now); w != "" {
			warnings = append(warnings, w)
		}
	}
	if si.backups != nil {
		st := si.backups.Status()
		out["backups"] = map[string]any{
			"dir": st.Dir, "next_due": st.NextDue, "last_success": st.LastSuccess, "last_file": st.LastFile, "last_bytes": st.LastSize,
			"kept": st.Kept, "used_bytes": st.Used, "running": st.Running, "failures": st.Failures, "last_error": st.LastError,
			"retry_at": st.RetryAt, "write_check": st.WriteCheck,
			"anchor_due": st.AnchorDue, "anchor_error": st.AnchorError, "last_anchor": st.LastAnchor,
		}
		if st.AnchorError != "" {
			warnings = append(warnings, "the anchor backup after an import failed: "+st.AnchorError+"; it is retried with the daily backup")
		}
	} else {
		out["backups"] = nil
	}
	// The copies never deleted automatically, also with daily backups off:
	// on-demand backups and the databases restores kept (PROTOCOL §14).
	backupDir := si.backupDir
	if si.backups != nil {
		backupDir = si.backups.Status().Dir
	} else if backupDir == "" {
		backupDir = backupsched.DefaultDir(si.store.Dir())
	}
	usage := backupsched.GetUsage(backupDir, si.store.Dir())
	out["manual_backups"] = usage.Manual
	out["pre_restore"] = usage.PreRestore
	if si.refresher != nil {
		if rs, err := si.refresher.ScheduleStatus(ctx); err == nil {
			out["refresh"] = rs
		}
	}
	// Files of deleted or finished imports that could not be removed (they
	// can hold feed credentials): the runner retries them.
	if si.imports != nil {
		if paths := si.imports.PendingCleanup(); len(paths) > 0 {
			out["import_cleanup"] = map[string]any{"pending": len(paths), "paths": paths}
			warnings = append(warnings, fmt.Sprintf("files of deleted imports that could not be removed: %d (%s)", len(paths),
				strings.Join(paths, ", ")))
		}
	}
	// The account gate and the history read the server's clock, as the
	// daily job does (--dev-clock-offset moves it); uptime and the
	// certificate keep the system's.
	serverNow := si.store.Now()
	compaction, err := compactionReport(ctx, si.store, si.compactionOff, serverNow.UnixMilli())
	if err != nil {
		return nil, err
	}
	out["compaction"] = compaction
	history, err := ops.HistoryReport(ctx, si.store, serverNow)
	if err != nil {
		return nil, err
	}
	out["history"] = history
	out["warnings"] = warnings
	return out, nil
}

// compactionReport is the service page's compaction section (PROTOCOL
// §17.4 step 6): whether compaction is on, each compacted account's line,
// what holds each other account's first compaction (§17.1), and, after an
// upgrade, what going back to the previous release brings back (§17.1,
// "Rollback").
func compactionReport(ctx context.Context, store *storage.Store, off bool, nowMillis int64) (map[string]any, error) {
	accounts := []any{}
	err := store.Snapshot(ctx, func(tx *storage.WriteTx) error {
		r := tx.Reader()
		ids, err := r.AccountIDs()
		if err != nil {
			return err
		}
		pre, upgraded, err := r.PreMigration()
		if err != nil {
			return err
		}
		for _, id := range ids {
			line := map[string]any{"account_id": id}
			st, ok, err := r.Account(id).CompactionState()
			if err != nil {
				return err
			}
			if ok {
				line["line"], line["last_at"], line["kept_in_full"] = ops.CompactionLine(st, off), st.LastAt, st.Kept
			} else if waiting, err := r.Account(id).ProtocolGate(nowMillis); err != nil {
				return err
			} else if waiting != "" {
				line["line"] = waiting
			}
			if upgraded {
				if back, err := ops.RollbackLine(tx.Account(id), id, pre); err != nil {
					return err
				} else if back != "" {
					line["rollback"] = back
				}
			}
			if len(line) > 1 {
				accounts = append(accounts, line)
			}
		}
		return nil
	})
	line := "Compaction is on."
	if off {
		line = ops.CompactionLine(storage.CompactionState{}, true)
	}
	return map[string]any{"enabled": !off, "line": line, "accounts": accounts}, err
}
