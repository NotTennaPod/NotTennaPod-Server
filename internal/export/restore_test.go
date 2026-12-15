package export

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The export's item IDs (and the read model's Rank) ride on the catalog's
// insertion order, catalog_items' implicit rowid, which a backup copies with
// VACUUM INTO: after a backup and its restore the order is the same, and so
// is the exported file.
func TestCatalogOrderSurvivesRestore(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	for _, f := range []string{"../../contract/vectors/import/merged-rows.db"} {
		e.importFile(f)
	}
	order := func(store *storage.Store) []string {
		var rows []storage.CatalogRow
		if err := store.Read(ctx, func(r *storage.ReadTx) error {
			var err error
			rows, err = r.Account(e.account).CatalogRows()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].Order < rows[j].Order })
		out := make([]string, len(rows))
		for i, r := range rows {
			out[i] = r.EpisodeID
		}
		return out
	}
	before := order(e.svc.Store)
	if len(before) < 10 {
		t.Fatalf("only %d catalog items", len(before))
	}
	dir := t.TempDir()
	first := filepath.Join(dir, "before.db")
	e.export(first, roundTripExportTime)
	store := e.svc.Store
	data := store.Dir()
	info, err := store.Backup(ctx, filepath.Join(data, "backups"))
	if err != nil {
		t.Fatal(err)
	}
	bundle, pass := filepath.Join(dir, "keys.json"), []byte("a long passphrase for the test")
	if err := store.ExportKeys(ctx, bundle, pass); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(bundle)
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
	if _, err := storage.Restore(ctx, storage.RestoreOptions{DataDir: data, Backup: info.Path, Bundle: b, Passphrase: pass}); err != nil {
		t.Fatal(err)
	}
	restored, err := storage.Open(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	// The environment's rebuild check runs on the restored store at the end
	// (it closes with the test's data directory).
	box, err := sealed.LoadOrCreate(restored.Dir())
	if err != nil {
		t.Fatal(err)
	}
	e.svc.Store, e.svc.Box = restored, box
	if after := order(restored); !slices.Equal(after, before) {
		t.Fatalf("the catalog's order changed across the restore:\n%v\nwant\n%v", after, before)
	}
	second := filepath.Join(dir, "after.db")
	e.export(second, roundTripExportTime)
	diffTables(t, "the export after the restore", readTables(t, second), readTables(t, first))
}
