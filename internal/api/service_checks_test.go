package api

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Service, files at rest, listening and admin.

func TestReduceURLs(t *testing.T) {
	for in, want := range map[string]string{
		"https://example.org": "https://example.org",
		"see http://a.example/x?y=1 and ftp://u@b.example:21": "see http://a.example/… and ftp://b.example:21",
		`"https://a.example/p" ok`:                            `"https://a.example/…" ok`,
		"HTTPS://h.example?token=1":                           "HTTPS://h.example/…",
		"no url here":                                         "no url here",
		// Userinfo whatever its spelling.
		"https://o'brien:pw@host.example/x":      "https://host.example/…",
		`<a href="https://u:pw&#64;h.example/">`: `<a href="https://h.example/…">`,
	} {
		if got := reduceURLs(in); got != want {
			t.Errorf("reduceURLs(%q) = %q, want %q", in, got, want)
		}
	}
}

// A backup request held after authentication while its administrator is demoted
// makes no backup.
func TestBackupChecksTheAdministratorAgain(t *testing.T) {
	e := newEnv(t)
	root, _ := e.setupAdmin("owner", "correct horse battery")
	id := e.createAccount(root, "deputy", "deputy password 1", true)
	deputy := e.session("deputy", "deputy password 1")
	res := delayed(e, http.MethodPost, "/v1/admin/backup", `{}`, browser(deputy), func() {
		e.do(http.MethodPatch, "/v1/admin/accounts/"+id, map[string]any{"is_admin": false}, browser(root)).must(http.StatusOK)
	})
	if res.status != http.StatusForbidden {
		t.Fatalf("a demoted administrator's backup: %d %s", res.status, res.raw)
	}
	if entries, _ := os.ReadDir(filepath.Join(e.dir, "backups")); len(entries) != 0 {
		t.Fatalf("a backup was written: %v", entries)
	}
}

// Diagnostics of another account check the administrator
// flag again in their read; the account list and the service page check the
// caller again.
func TestAdminReadsCheckTheCallerAgain(t *testing.T) {
	t.Run("diagnostics after demotion", func(t *testing.T) {
		e := newEnv(t)
		root, _ := e.setupAdmin("root", "root-password-1")
		id := e.createAccount(root, "bob", "bob-password-1", true)
		bob := e.session("bob", "bob-password-1")
		victim := e.createAccount(root, "victim", "victim-password-1", false)
		afterCredentialRead(e, func() {
			e.adminDo(root, http.MethodPatch, "/v1/admin/accounts/"+id, map[string]any{"is_admin": false}).must(http.StatusOK)
		})
		if got := e.do(http.MethodGet, "/v1/diagnostics?account="+victim, nil, browser(bob)); got.status != http.StatusForbidden {
			t.Fatalf("a demoted administrator read another account's diagnostics: %d %s", got.status, got.raw)
		}
	})
	for _, path := range []string{"/v1/admin/accounts", "/v1/admin/service"} {
		t.Run(path+" after disable", func(t *testing.T) {
			e := newReadEnv(t)
			e.createAccount(e.session, "second", "second-password", true)
			second := e.env.session("second", "second-password")
			e.srv.cfg.Service = func(context.Context) (any, error) { return map[string]any{"data_dir": "/private/service/data"}, nil }
			e.srv.serviceRoutes()
			e.get(path).must(http.StatusOK)
			afterCredentialRead(e.env, func() { e.setState(second, e.account, "disabled").must(http.StatusOK) })
			if got := e.get(path); got.status < 400 || strings.Contains(string(got.raw), "/private/service/data") {
				t.Fatalf("a disabled administrator read %s: %d %s", path, got.status, got.raw)
			}
		})
	}
}

// Repeating a snapshot request does not keep a copy each
// time; the equivalent request reuses its view.
func TestRepeatedSnapshotsShareOneView(t *testing.T) {
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	p.push(op{seq: 1, fact: p.noteFact(strings.Repeat("a", 200<<10))}).must(http.StatusOK)
	before, _ := filepath.Glob(filepath.Join(e.dir, "views", "*.jsonl"))
	for range 24 {
		e.do(http.MethodPost, "/v1/snapshot", map[string]any{"mode": "attach", "install_id": p.install, "acked_install_seq": 0}, p.cred).must(http.StatusOK)
	}
	if views, _ := filepath.Glob(filepath.Join(e.dir, "views", "*.jsonl")); len(views) > len(before)+1 {
		t.Fatalf("24 equivalent snapshot requests kept %d views (%d before)", len(views), len(before))
	}
}
