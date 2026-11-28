package api

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/httpserver"
)

// A healthy slow snapshot download is not cut by the ordinary response
// deadline, nor by the page's own write deadline, which each chunk renews: the
// client reads steadily for longer than both, with both shortened to a second.

type fixSnapshotListener struct {
	c      net.Conn
	once   sync.Once
	closed chan struct{}
}

func (l *fixSnapshotListener) Accept() (net.Conn, error) {
	var c net.Conn
	l.once.Do(func() { c = l.c })
	if c != nil {
		return c, nil
	}
	<-l.closed
	return nil, net.ErrClosed
}
func (l *fixSnapshotListener) Close() error {
	select {
	case <-l.closed:
	default:
		close(l.closed)
	}
	return nil
}
func (l *fixSnapshotListener) Addr() net.Addr { return l.c.LocalAddr() }

func TestHealthySlowSnapshot(t *testing.T) {
	const deadline = time.Second
	ordinary, stream := httpserver.WriteTimeout, streamWriteTimeout
	httpserver.WriteTimeout, streamWriteTimeout = deadline, deadline
	t.Cleanup(func() { httpserver.WriteTimeout, streamWriteTimeout = ordinary, stream })
	e := newEnv(t, withSync(t))
	e.setupAdmin("owner", "correct horse battery")
	p := e.phoneOf("owner", "correct horse battery")
	for i := int64(1); i <= 5; i++ {
		p.push(op{seq: i, fact: p.noteFact(strings.Repeat("a", 200<<10))}).must(200)
	}
	a, b := net.Pipe()
	ln := &fixSnapshotListener{c: a, closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- httpserver.Serve(ctx, ln, httpserver.Config{API: e.srv, Hosts: httpserver.NewHosts([]string{"server.test"}, nil)})
	}()
	defer func() { b.Close(); cancel(); <-done }()
	body := fmt.Sprintf(`{"mode":"attach","install_id":%q,"acked_install_seq":0}`, p.install)
	req, _ := http.NewRequest("POST", "http://server.test/v1/snapshot", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	p.cred(req)
	if err := req.Write(b); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(b), req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		data, _ := io.ReadAll(res.Body)
		t.Fatalf("%d %s", res.StatusCode, data)
	}
	// 16 KiB every 50 ms: a 64 KiB chunk in about 200 ms, the whole page
	// (about 1 MiB) in about 3 s.
	start := time.Now()
	var n int64
	buf := make([]byte, 16<<10)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		<-tick.C
		got, e := res.Body.Read(buf)
		n += int64(got)
		if e != nil {
			err = e
			break
		}
		if time.Since(start) > time.Minute {
			t.Fatal("fixture read overlong")
		}
	}
	took := time.Since(start)
	t.Logf("a steady reader received %d bytes in %v: %v", n, took, err)
	if err != io.EOF || n < 5*200<<10 {
		t.Errorf("healthy slow snapshot truncated after %d bytes: %v", n, err)
	}
	if took < 2*deadline {
		t.Errorf("the read took %v, not longer than both deadlines (%v): it shows nothing", took, deadline)
	}
}
