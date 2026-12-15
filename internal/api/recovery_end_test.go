package api

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

func withServicePage(c *Config) {
	c.Service = func(context.Context) (any, error) { return map[string]any{}, nil }
}

// POST /v1/admin/recovery/end (PROTOCOL §17.14, "Closure"): an
// administrator's web session ends an account's recovery after a restore;
// anyone else is refused, an account without an open recovery is 404, and
// the restore checkpoint goes once the last recovery has ended.
func TestAdminEndsARecovery(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, withServicePage)
	admin, rootID := e.setupAdmin("root", "root-password-1")
	aliceID := e.createAccount(admin, "alice", "alice-password-1", false)
	backup := e.adminDo(admin, http.MethodPost, "/v1/admin/backup", nil).must(http.StatusOK).str("file")
	bundle := filepath.Join(t.TempDir(), "keys.json")
	pass := []byte("a long passphrase")
	if err := e.store.ExportKeys(ctx, bundle, pass); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(bundle)
	e.store.Close()
	if _, err := storage.Restore(ctx, storage.RestoreOptions{DataDir: e.dir, Backup: filepath.Join(e.dir, "backups", backup), Bundle: data,
		Passphrase: pass}); err != nil {
		t.Fatal(err)
	}
	e.reopen(withServicePage)
	// A checkpoint kept by the restore (its content does not matter here).
	checkpoints := filepath.Join(e.dir, "checkpoints")
	if err := os.MkdirAll(checkpoints, 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(checkpoints, "2.json"), []byte("{}"), 0o600)
	alice := e.session("alice", "alice-password-1")
	end := func(session, account string) *response {
		return e.do(http.MethodPost, "/v1/admin/recovery/end", map[string]any{"account_id": account}, browser(session))
	}
	end(alice, aliceID).expect(http.StatusForbidden, "forbidden")
	e.do(http.MethodPost, "/v1/admin/recovery/end", map[string]any{"account_id": aliceID}).expect(http.StatusUnauthorized, "unauthorized")
	end(admin, "00000000-0000-4000-8000-00000000dead").expect(http.StatusNotFound, "not_found")
	end(admin, aliceID).must(http.StatusOK)
	end(admin, aliceID).expect(http.StatusNotFound, "not_found") // ended already
	if _, err := os.Stat(checkpoints); err != nil {
		t.Fatalf("the checkpoint went while root's recovery is open: %v", err)
	}
	end(admin, rootID).must(http.StatusOK)
	if _, err := os.Stat(checkpoints); err == nil {
		t.Fatal("the checkpoint outlived the last recovery")
	}
}
