package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The container starts the server with its own folders: the data directory
// is always /config/data, and backups go to /config/backups unless
// BACKUP_DIR names another folder, so the backups a running container has
// made stay where it finds them after an update (the binary's own default
// would be <data-dir>/backups). The start script runs outside a container
// with the supervisor's commands as stand-ins: the user switch prints what it
// starts.
func TestTheContainerStartsTheServerWithItsFolders(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	script := filepath.Join("..", "..", "docker", "root", "etc", "s6-overlay", "s6-rc.d", "svc-nottennapod", "run")
	bin := t.TempDir()
	stubs := map[string]string{
		"s6-notifyoncheck": `shift 5; exec "$@"`, // -d -n 300 -w 1000, then the command
		"s6-setuidgid":     `shift; echo "$*"`,
	}
	for name, body := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	start := func(env ...string) string {
		t.Helper()
		cmd := exec.Command(bash, script)
		cmd.Env = append([]string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")}, env...)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%v: %v", env, err)
		}
		return strings.TrimSpace(string(out))
	}
	const server = "/app/nottennapod-server/nottennapod-server"
	for _, c := range []struct {
		env  []string
		want string
	}{
		{nil, server + " --data-dir /config/data --listen 127.0.0.1:8080 --backup-dir /config/backups --backup-time 03:30 --refresh-interval 1h"},
		{[]string{"BACKUP_DIR=/backups", "BACKUP_TIME=off", "PUBLIC_URL=https://nas.example.ts.net", "ALLOW_HOSTS= nas.lan , 192.168.1.5"},
			server + " --data-dir /config/data --listen 127.0.0.1:8080 --backup-dir /backups --backup-time off --refresh-interval 1h" +
				" --public-url https://nas.example.ts.net --allow-host nas.lan --allow-host 192.168.1.5"},
		{[]string{"COMPACTION=off"}, server + " --data-dir /config/data --listen 127.0.0.1:8080 --backup-dir /config/backups --backup-time 03:30" +
			" --refresh-interval 1h --compaction off"},
	} {
		if got := start(c.env...); got != c.want {
			t.Errorf("with %v the server starts as\n%s\nwant\n%s", c.env, got, c.want)
		}
	}
}
