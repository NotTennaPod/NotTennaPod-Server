package main

import (
	"flag"
	"io"
	"net/http/httptest"
	"testing"
)

// --allow-host is repeatable, refuses what is not a host name, and every
// name it gives is answered (a port given with it is not compared).
func TestAllowHostNamesAreAnswered(t *testing.T) {
	var l hostList
	for _, bad := range []string{"", "https://nas.example/", "user@nas.example", "nas example"} {
		if err := l.Set(bad); err == nil {
			t.Errorf("--allow-host %q was accepted", bad)
		}
	}
	var allow hostList
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Var(&allow, "allow-host", "")
	if err := fs.Parse([]string{"--allow-host", "nas.example", "--allow-host", "192.168.1.5:8080"}); err != nil {
		t.Fatal(err)
	}
	// A tailscale command that cannot be verified: nothing is asked of Tailscale.
	hosts := serverHosts("127.0.0.1:8080", "", allow, "/nonexistent/tailscale")
	for host, want := range map[string]bool{"nas.example": true, "NAS.example:443": true, "192.168.1.5": true, "other.example": false} {
		r := httptest.NewRequest("GET", "http://"+host+"/v1/info", nil)
		r.Host = host
		if got := hosts.Allowed(r); got != want {
			t.Errorf("Host %s answered %v, want %v", host, got, want)
		}
	}
}
