package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The releases people run: the one deployed before protocol 2, and the first
// with it. This server starts on their data directories (the upgrade), and
// the first runs one again after this server did (PROTOCOL §17.1,
// "Rollback").
const (
	beforeProtocol2 = "ece7ede"
	withProtocol2   = "a814bbc"
)

// releaseBinary is a release's server, built from this repository's history;
// the test is skipped when the history lacks it.
func releaseBinary(t *testing.T, release string) string {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	if out, err := exec.Command("git", "-C", root, "rev-parse", "--verify", release+"^{commit}").CombinedOutput(); err != nil {
		t.Skipf("the release %s is not in this checkout's history: %s", release, out)
	}
	src := filepath.Join(t.TempDir(), "src")
	if err := os.MkdirAll(src, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := exec.Command("sh", "-c", fmt.Sprintf("git -C %q archive %s | tar -x -C %q", root, release, src))
	if out, err := archive.CombinedOutput(); err != nil {
		t.Fatalf("extracting %s: %v %s", release, err, out)
	}
	bin := filepath.Join(t.TempDir(), "server-"+release)
	build := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-o", bin, "./cmd/nottennapod-server")
	build.Dir = src
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building %s: %v %s", release, err, out)
	}
	return bin
}

// An upgrade keeps everything: this server starts on the data directory each
// release people run left, the records are what that release's were, the
// phone and the browser stay signed in, and the phone pushes on from where
// it was (a start taken for a restore would refuse its cursor).
func TestUpgradeFromTheReleasesPeopleRun(t *testing.T) {
	for _, release := range []string{beforeProtocol2, withProtocol2} {
		t.Run(release, func(t *testing.T) {
			captureLog(t)
			old := startBinary(t, releaseBinary(t, release), filepath.Join(t.TempDir(), "data"), "--backup-time", "off")
			p := old.phone(t)
			var podcasts []string
			for i := 1; i <= 2; i++ {
				podcasts = append(podcasts, p.subscribeHeld(t, old, 1, fmt.Sprintf("http://127.0.0.1:9/%d.xml", i), nil).podcast)
			}
			old.stop(t)
			before := podcastRecords(storedRecords(t, old.data), podcasts)
			if len(before) == 0 {
				t.Fatal("the release stored no records")
			}

			srv := startServe(t, old.data, "--backup-time", "off")
			srv.get(t, "/v1/read/statistics", "", p.session)
			p.subscribeHeld(t, srv, 1, "http://127.0.0.1:9/3.xml", nil)
			srv.stop(t)
			if after := podcastRecords(storedRecords(t, old.data), podcasts); !maps.Equal(before, after) {
				t.Fatalf("after the upgrade:\nwant %v\ngot  %v", before, after)
			}
		})
	}
}

// storedRecords reads a stopped server's records from its database file as
// it is, whichever release wrote it.
func storedRecords(t *testing.T, data string) map[string]string {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(data, "nottennapod.db")+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT entity, entity_id, field_group, value FROM records`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var entity, id, group, value string
		if err := rows.Scan(&entity, &id, &group, &value); err != nil {
			t.Fatal(err)
		}
		out[entity+"/"+id+"/"+group] = value
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// forgetNewerState removes the fields of restore-state.json the release
// before protocol 2 does not know, as docs/OPERATIONS.md says to before that
// release restores or starts.
func forgetNewerState(t *testing.T, data string) {
	t.Helper()
	path := filepath.Join(data, "restore-state.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var state map[string]json.RawMessage
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	delete(state, "heads")
	delete(state, "auth_journal")
	if raw, err = json.Marshal(state); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// startBinary runs a server binary on data and waits until it answers.
func startBinary(t *testing.T, bin, data string, args ...string) *server {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(bin, append([]string{"--data-dir", data, "--listen", addr, "--ffmpeg", "/nonexistent/ffmpeg", "--ffprobe",
		"/nonexistent/ffprobe"}, args...)...)
	logFile, err := os.Create(filepath.Join(t.TempDir(), "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{base: "http://" + addr, data: data, done: make(chan int, 1), client: &http.Client{Timeout: time.Minute},
		cancel: func() { _ = cmd.Process.Signal(syscall.SIGTERM) }}
	go func() {
		_ = cmd.Wait()
		logFile.Close()
		s.done <- cmd.ProcessState.ExitCode()
	}()
	t.Cleanup(func() { s.stopped() })
	deadline := time.Now().Add(2 * time.Minute)
	for {
		select {
		case code := <-s.done:
			s.done <- code
			out, _ := os.ReadFile(logFile.Name())
			t.Fatalf("%s exited with %d before answering:\n%s", filepath.Base(bin), code, out)
		default:
		}
		if res, err := s.client.Get(s.base + "/v1/info"); err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return s
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never answered", filepath.Base(bin))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// held is a fact the phone holds with its receipt: its evidence.
type held struct {
	fact, receipt map[string]any
	podcast       string
}

// subscribeHeld pushes a subscription (as protocol version) and keeps its
// evidence; a protocol-2 push presents the phone's stamp.
func (p *phone) subscribeHeld(t *testing.T, s *server, version int, url string, stamp map[string]any) held {
	t.Helper()
	f := p.fact("podcast.subscribe", nil, nil, time.Now().Add(p.clock).UnixMilli(), map[string]any{"feed_url": url})
	body := map[string]any{"cursor": p.cursor, "install_id": p.install, "acked_install_seq": p.watermark,
		"operations": []any{map[string]any{"install_seq": f["author_seq"], "fact": f}}}
	header := map[string]string{"Authorization": "Bearer " + p.token}
	if version == 2 {
		header["NotTennaPod-Protocol"] = "2"
		if stamp != nil {
			body["sync_stamp"] = stamp
		}
	}
	r := s.do(t, "/v1/push", body, header)
	results, _ := r["results"].([]any)
	if len(results) != 1 {
		t.Fatalf("push: %v", r)
	}
	receipt, _ := results[0].(map[string]any)["receipt"].(map[string]any)
	if receipt["outcome"] != "applied" {
		t.Fatalf("%s: %v", url, results[0])
	}
	p.cursor, _ = r["head"].(string)
	w, _ := r["install_watermark"].(float64)
	p.watermark = int64(w)
	return held{fact: f, receipt: receipt, podcast: contract.PodcastID(p.namespace, f["op_id"].(string))}
}

// pull2 pulls to the head as protocol 2 and returns the page's stamp and the
// recovery floor it carries (nil before the account is compacted).
func (p *phone) pull2(t *testing.T, s *server) (stamp map[string]any, floor []any) {
	t.Helper()
	body := map[string]any{"cursor": p.cursor, "install_id": p.install, "acked_install_seq": p.watermark}
	for {
		page := s.do(t, "/v1/pull", body, map[string]string{"Authorization": "Bearer " + p.token, "NotTennaPod-Protocol": "2"})
		if st, ok := page["sync_stamp"].(map[string]any); ok {
			stamp = st
		}
		if fl, ok := page["floor"].(map[string]any); ok {
			floor, _ = fl["recovery_floor"].([]any)
		}
		if page["has_more"] != true {
			p.cursor, _ = page["head"].(string)
			return stamp, floor
		}
		body["page"] = page["next"]
	}
}

// settle pulls to the head as protocol 2 until the server's own commits
// (its first refreshes of the new subscriptions) have stopped for a second,
// so the phone's cursor is the head when the server stops.
func (p *phone) settle(t *testing.T, s *server) map[string]any {
	t.Helper()
	var stamp map[string]any
	for last := ""; ; last = p.cursor {
		stamp, _ = p.pull2(t, s)
		if p.cursor == last {
			return stamp
		}
		time.Sleep(time.Second)
	}
}

// prune drops the evidence at or before the recovery floor, as a
// protocol-2 phone does (PROTOCOL §17.18).
func prune(list []held, floor []any) []held {
	if len(floor) != 2 {
		return list
	}
	fe, _ := floor[0].(float64)
	fs, _ := floor[1].(float64)
	var out []held
	for _, h := range list {
		e, _ := h.receipt["epoch"].(float64)
		s, _ := h.receipt["seq"].(float64)
		if e > fe || e == fe && s > fs {
			out = append(out, h)
		}
	}
	return out
}

// recoverByProtocol1 is the phone's recovery after a restore (PROTOCOL
// §6.11) as the previous release's clients run it: a new installation
// signed in, a recovery opened, its evidence uploaded, the recovery
// finished.
func (p *phone) recoverByProtocol1(t *testing.T, s *server, evidence []held) map[string]int {
	t.Helper()
	install, nonce, recovery := contract.NewUUID(), contract.NewUUID(), contract.NewUUID()
	r := s.do(t, "/v1/auth/device", map[string]any{"username": "owner", "password": "a long enough password", "install_id": install,
		"instance_nonce": nonce, "device": map[string]any{"name": "iPhone", "platform": "ios", "app_version": "1.0",
			"capabilities": []string{"favorites", "history", "inbox", "queue", "statistics"}}}, nil)
	token, _ := r["token"].(string)
	auth := map[string]string{"Authorization": "Bearer " + token}
	s.do(t, "/v1/snapshot", map[string]any{"mode": "recovery", "recovery_id": recovery, "install_id": install, "acked_install_seq": 0, "limit": 1}, auth)
	var entries []any
	for _, h := range evidence {
		entries = append(entries, map[string]any{"fact": h.fact, "receipt": h.receipt})
	}
	statuses := map[string]int{}
	if len(entries) > 0 {
		up := s.do(t, "/v1/sync/recovery/upload", map[string]any{"recovery_id": recovery, "entries": entries}, auth)
		for _, x := range up["results"].([]any) {
			statuses[fmt.Sprint(x.(map[string]any)["status"])]++
		}
	}
	s.do(t, "/v1/sync/recovery/finish", map[string]any{"recovery_id": recovery, "complete": true}, auth)
	return statuses
}

// podcastRecords are the records naming each podcast, but its refresh
// status (the server's own attempts, made again after a restore).
func podcastRecords(all map[string]string, podcasts []string) map[string]string {
	out := map[string]string{}
	for k, v := range all {
		parts := strings.Split(k, "/")
		if len(parts) == 3 && slices.Contains(podcasts, parts[1]) && parts[2] != "refresh_status" {
			out[k] = v
		}
	}
	return out
}

// webSession signs the administrator's browser in (PROTOCOL §5.2) and
// returns its session.
func webSession(t *testing.T, s *server) string {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"username": "owner", "password": "a long enough password"})
	req, err := http.NewRequest(http.MethodPost, s.base+"/v1/auth/web", strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", s.base)
	res, err := s.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	for _, c := range res.Cookies() {
		if strings.HasPrefix(c.Name, "ntp_s_") {
			return c.Value
		}
	}
	t.Fatalf("web sign-in: %d, no session", res.StatusCode)
	return ""
}

// serviceAccount waits until the service page's compaction section shows
// the account compacted, and returns its entry.
func serviceAccount(t *testing.T, s *server, session, account string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		page := s.get(t, "/v1/admin/service", "", session)
		compaction, _ := page["compaction"].(map[string]any)
		accounts, _ := compaction["accounts"].([]any)
		for _, a := range accounts {
			a := a.(map[string]any)
			if line, _ := a["line"].(string); a["account_id"] == account && strings.HasPrefix(line, "History kept: 30 days.") {
				return a
			}
		}
		if time.Now().After(deadline) {
			raw, _ := json.Marshal(page["compaction"])
			t.Fatalf("the account was never compacted: %s", raw)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// RollbackToPreviousReleaseRealBinary (PROTOCOL §17.1, "Rollback"): the
// previous release's binary runs a data directory; the protocol-2 server
// starts on it (its pre-migration backup, its migrations), serves a phone
// and a browser, and compacts the account once both have declared protocol
// 2, the phone pruning its evidence at the recovery floor F it is served.
// The previous binary then restores the pre-migration backup with its own
// restore, starts on the data directory as protocol 2 left it, and the
// phone recovers by protocol 1. With F before the backup's head everything
// comes back, as the service page said; with F past it the page names the
// date before which changes only phones held are lost: the phone's changes
// between the backup and F are missing, and so is its change after F, which
// follows them in its own chain. The protocol-2
// server then starts again and sets the replay base the previous release
// left aside.
func TestRollbackToPreviousReleaseRealBinary(t *testing.T) {
	prev := releaseBinary(t, beforeProtocol2)
	for _, c := range []struct {
		name   string
		offset string // the protocol-2 server's clock at its daily job
		past   bool   // F lies past the pre-migration backup's head
	}{
		{"F before the backup's head", "48h", false},
		{"F past the backup's head", "960h", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			captureLog(t)
			data := filepath.Join(t.TempDir(), "data")
			pass := filepath.Join(t.TempDir(), "pass")
			if err := os.WriteFile(pass, []byte("a long passphrase for the bundle\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			keys := filepath.Join(t.TempDir(), "keys.json")

			// The previous release: a phone subscribes three times.
			old := startBinary(t, prev, data)
			p := old.phone(t)
			var all []held
			for i := 1; i <= 3; i++ {
				all = append(all, p.subscribeHeld(t, old, 1, fmt.Sprintf("http://127.0.0.1:9/%d.xml", i), nil))
			}
			old.get(t, "/v1/read/statistics", "", p.session)
			old.stop(t)
			if out, err := exec.Command(prev, "keys", "export", "--data-dir", data, "--out", keys, "--passphrase-file", pass).CombinedOutput(); err != nil {
				t.Fatalf("keys export: %v %s", err, out)
			}

			// The protocol-2 server: its pre-migration backup, two more
			// subscriptions by protocol 1, then the phone and the browser
			// declare protocol 2.
			srv := startServe(t, data, "--backup-time", "off")
			preDir := filepath.Join(data, "backups", storage.PreMigrationDir)
			files, _ := os.ReadDir(preDir)
			if len(files) != 1 {
				t.Fatalf("the pre-migration folder holds %v", files)
			}
			backup := filepath.Join(preDir, files[0].Name())
			for i := 4; i <= 5; i++ {
				all = append(all, p.subscribeHeld(t, srv, 1, fmt.Sprintf("http://127.0.0.1:9/%d.xml", i), nil))
			}
			p.pull2(t, srv)
			req, _ := http.NewRequest(http.MethodGet, srv.base+"/v1/read/statistics", nil)
			req.Header.Set("NotTennaPod-Protocol", "2")
			req.AddCookie(&http.Cookie{Name: "ntp_session", Value: p.session})
			srv.send(t, req)
			p.settle(t, srv)
			srv.stop(t)

			// The daily job, later by the server's clock, compacts the
			// account; the phone prunes at F and subscribes once more.
			srv = startServe(t, data, "--dev-clock-offset", c.offset)
			offset, err := time.ParseDuration(c.offset)
			if err != nil {
				t.Fatal(err)
			}
			p.clock = offset // the phone's clock is the server's
			entry := serviceAccount(t, srv, webSession(t, srv), p.account)
			stamp, floor := p.pull2(t, srv)
			if floor == nil {
				t.Fatal("no recovery floor served after the compaction")
			}
			all = append(all, p.subscribeHeld(t, srv, 2, "http://127.0.0.1:9/6.xml", stamp))
			evidence := prune(all, floor)
			line, _ := entry["rollback"].(string)
			if c.past {
				if !strings.HasPrefix(line, "Going back to the previous release brings back everything except changes before ") ||
					!strings.HasSuffix(line, " that only phones held, and later changes that build on them.") {
					t.Fatalf("the rollback line: %q (F %v)", line, floor)
				}
				if len(evidence) != 1 {
					t.Fatalf("the phone keeps %d facts' evidence after pruning at F %v, want the one after it", len(evidence), floor)
				}
			} else if line != "Going back to the previous release brings everything back." {
				t.Fatalf("the rollback line: %q (F %v)", line, floor)
			}
			srv.stop(t)
			var podcasts []string
			for _, h := range all {
				podcasts = append(podcasts, h.podcast)
			}
			before := podcastRecords(readRecords(t, data, p.account), podcasts)
			if _, err := os.Stat(filepath.Join(data, "bases")); err != nil {
				t.Fatalf("the protocol-2 server left no replay base: %v", err)
			}

			// Back to the previous release: the fields it does not know
			// removed, its own restore of the pre-migration backup, then it starts on the data directory
			// as protocol 2 left it, and the phone recovers by protocol 1.
			forgetNewerState(t, data)
			if out, err := exec.Command(prev, "restore", "--data-dir", data, "--from", backup, "--keys", keys, "--passphrase-file", pass).
				CombinedOutput(); err != nil {
				t.Fatalf("the previous release's restore: %v %s", err, out)
			}
			old = startBinary(t, prev, data, "--backup-time", "off")
			statuses := p.recoverByProtocol1(t, old, evidence)
			switch {
			case c.past && (statuses["dependency_missing"] != 1 || len(statuses) != 1):
				// The phone's one change after F follows its lost ones in its
				// own chain (previous_op_id): it waits for them for good.
				t.Fatalf("the phone's recovery: %v, want its change after F waiting for its lost ones", statuses)
			case !c.past && (statuses["joined"] == 0 || statuses["invalid_receipt"]+statuses["conflict"]+statuses["invalid"]+statuses["dependency_missing"] > 0):
				t.Fatalf("the phone's recovery: %v", statuses)
			}
			old.stop(t)

			// The protocol-2 server again: the base the previous release
			// left is set aside, and the account holds what came back.
			srv = startServe(t, data, "--backup-time", "off")
			srv.stop(t)
			bases, _ := filepath.Glob(filepath.Join(data, "bases", p.account, "*.db"))
			aside, _ := filepath.Glob(filepath.Join(data, "bases.pre-restore-*", p.account, "*.db"))
			if len(bases) != 0 || len(aside) == 0 {
				t.Fatalf("after going forward again: bases %v, set aside %v", bases, aside)
			}
			after := podcastRecords(readRecords(t, data, p.account), podcasts)
			want := before
			if c.past {
				// The changes between the backup and F that only the phone
				// held are missing (subscriptions 4 and 5), and so is the
				// phone's later change, which follows them in its chain
				// (subscription 6); the backup's are all back.
				want = podcastRecords(before, []string{all[0].podcast, all[1].podcast, all[2].podcast})
				for _, h := range all[3:] {
					if got := podcastRecords(after, []string{h.podcast}); len(got) != 0 {
						t.Errorf("a change after the backup came back: %v", got)
					}
				}
			}
			if !maps.Equal(want, after) {
				t.Fatalf("after going back and forward:\nwant %v\ngot  %v", want, after)
			}
		})
	}
}
