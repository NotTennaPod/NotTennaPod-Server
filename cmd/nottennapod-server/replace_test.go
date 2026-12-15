package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A Replace library's pre-replace backup is written where --backup-dir
// says, beside every other backup (PROTOCOL §17.16; Docker's
// /config/backups), never into the data directory.
func TestPreReplaceBackupInTheBackupDir(t *testing.T) {
	captureLog(t)
	data, backups := filepath.Join(t.TempDir(), "data"), filepath.Join(t.TempDir(), "backups")
	srv := startServe(t, data, "--backup-dir", backups, "--backup-time", "off")
	p := srv.phone(t)
	p.push(t, srv, p.fact("podcast.subscribe", nil, nil, time.Now().UnixMilli(), map[string]any{"feed_url": "https://example.invalid/a.xml"}))
	browser := map[string]string{"Origin": srv.base, "Cookie": "ntp_session=" + p.session}
	opml := []byte(`<?xml version="1.0"?><opml version="2.0"><body><outline type="rss" text="B" xmlUrl="https://example.invalid/b.xml"/></body></opml>`)
	sum := sha256.Sum256(opml)
	id, _ := srv.do(t, "/v1/import", map[string]any{"kind": "opml", "fingerprint": hex.EncodeToString(sum[:]), "size": len(opml),
		"file_name": "feeds.opml", "replace": true}, browser)["import_id"].(string)
	raw, _ := json.Marshal(map[string]any{"data": base64.StdEncoding.EncodeToString(opml)})
	req, err := http.NewRequest(http.MethodPut, srv.base+"/v1/import/"+id+"/chunks/0", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range browser {
		req.Header.Set(k, v)
	}
	srv.send(t, req)
	srv.do(t, "/v1/import/"+id+"/finish", map[string]any{"confirm": "owner"}, browser)
	// Publication signs the browser out: its next request is 401.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		req, _ := http.NewRequest(http.MethodGet, srv.base+"/v1/import/"+id, nil)
		req.Header.Set("Cookie", "ntp_session="+p.session)
		res, err := srv.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode == http.StatusUnauthorized {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the replace never published (%d)", res.StatusCode)
		}
		time.Sleep(50 * time.Millisecond)
	}
	srv.stop(t)
	store, err := storage.Open(context.Background(), data)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var im storage.Import
	if err := store.Read(context.Background(), func(r *storage.ReadTx) error {
		var err error
		im, err = r.Account(p.account).Import(id)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if im.Status != "published" || im.PreBackup == "" {
		t.Fatalf("the replace: %+v", im)
	}
	if !storage.IsBackupFolder(filepath.Join(backups, im.PreBackup)) {
		t.Fatalf("the pre-replace backup %s is not in --backup-dir", im.PreBackup)
	}
	if _, err := os.Stat(filepath.Join(data, "backups", im.PreBackup)); err == nil {
		t.Fatal("the pre-replace backup was written into the data directory")
	}
}
