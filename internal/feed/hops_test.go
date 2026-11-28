package feed

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// The feed fetch and the media fetch follow the same rules on every hop
// (PROTOCOL §9.3, §13 "Fetching"): manual redirects resolved against the
// current URL, usable only as http(s) with a host, at most 20 of them, a URL
// of at most 16 KiB, first or redirected, credentials only to approved
// origins and only after a 401 (ISO-8859-1, then UTF-8), and nothing sent to
// an origin that is not approved. The table gives each path's outcome for the
// same answers: the same, but for what a media caller reads itself (a final
// status) and the first URL's detail.
func TestFetchAndMediaHops(t *testing.T) {
	const user, pass = "ü", "pä"
	good := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	var mu sync.Mutex
	auths := map[string][]string{} // path → Authorization headers seen
	note := func(r *http.Request) {
		mu.Lock()
		auths[r.URL.Path] = append(auths[r.URL.Path], r.Header.Get("Authorization"))
		mu.Unlock()
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		note(r)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer other.Close()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		note(r)
		redirect := func(code int, loc string) {
			if loc != "" {
				w.Header().Set("Location", loc)
			}
			w.WriteHeader(code)
		}
		switch p := r.URL.Path; {
		case p == "/a/rel":
			redirect(http.StatusFound, "end")
		case p == "/hostless":
			redirect(http.StatusMovedPermanently, "https:///feed")
		case p == "/ftp":
			redirect(http.StatusFound, "ftp://example.org/feed")
		case p == "/empty":
			redirect(http.StatusFound, "")
		case p == "/loop":
			redirect(http.StatusFound, "/loop")
		case strings.HasPrefix(p, "/to/"):
			var n int
			fmt.Sscan(strings.TrimPrefix(p, "/to/"), &n)
			redirect(http.StatusFound, "/"+strings.Repeat("p", n))
		case p == "/away":
			redirect(http.StatusFound, other.URL+"/private")
		case p == "/auth":
			if r.Header.Get("Authorization") != good {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprint(w, "<rss/>")
		default:
			fmt.Fprint(w, "<rss/>")
		}
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	creds := &Credentials{Username: user, Password: pass, Revision: "s1", ApprovedOrigins: []string{Origin(u)}}
	fits := maxURLBytes - len(srv.URL+"/")
	f := testFetcher()
	feedOutcome := func(raw string, c *Credentials) string {
		res, err := f.Fetch(context.Background(), FetchRequest{URL: raw, Credentials: c})
		var fe *FetchError
		if errors.As(err, &fe) {
			return fmt.Sprintf("%s %d", fe.Label, fe.Code)
		}
		if err != nil {
			return "error " + err.Error()
		}
		return "ok " + strings.TrimPrefix(res.FinalURL, srv.URL)
	}
	mediaOutcome := func(raw string, c *Credentials) string {
		resp, final, err := f.OpenMedia(context.Background(), MediaRequest{URL: raw, Credentials: c})
		var fe *FetchError
		if errors.As(err, &fe) {
			return fmt.Sprintf("%s %d", fe.Label, fe.Code)
		}
		if err != nil {
			return "error " + err.Error()
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Sprintf("status %d", resp.StatusCode)
		}
		return "ok " + strings.TrimPrefix(final.String(), srv.URL)
	}
	short := func(s string) string {
		if len(s) > 40 {
			return fmt.Sprintf("%s…(%d bytes)", s[:20], len(s))
		}
		return s
	}
	long := "/" + strings.Repeat("p", fits+1)
	for _, c := range []struct {
		name        string
		url         string
		creds       *Credentials
		feed, media string
	}{
		{"a relative Location", srv.URL + "/a/rel", nil, "ok /a/end", "ok /a/end"},
		{"a Location without a host", srv.URL + "/hostless", nil, "http_status 301", "http_status 301"},
		{"a Location of another scheme", srv.URL + "/ftp", nil, "http_status 302", "http_status 302"},
		{"a redirect without a Location", srv.URL + "/empty", nil, "http_status 302", "http_status 302"},
		{"too many redirects", srv.URL + "/loop", nil, "too_many_redirects 0", "too_many_redirects 0"},
		{"a redirect to the longest URL", srv.URL + fmt.Sprintf("/to/%d", fits), nil, "ok /" + strings.Repeat("p", fits), "ok /" + strings.Repeat("p", fits)},
		{"a redirect to a longer URL", srv.URL + fmt.Sprintf("/to/%d", fits+1), nil, "http_status 302", "http_status 302"},
		{"a longer first URL", srv.URL + long, nil, "io 0", "io 0"},
		{"credentials after a 401 from an approved origin", srv.URL + "/auth", creds, "ok /auth", "ok /auth"},
		{"no credentials", srv.URL + "/auth", nil, "unauthorized 0", "status 401"},
		{"a redirect to an origin not approved", srv.URL + "/away", creds, "unauthorized 0", "status 401"},
	} {
		if got := feedOutcome(c.url, c.creds); got != c.feed {
			t.Errorf("%s, the feed fetch: %s, want %s", c.name, short(got), short(c.feed))
		}
		if got := mediaOutcome(c.url, c.creds); got != c.media {
			t.Errorf("%s, the media fetch: %s, want %s", c.name, short(got), short(c.media))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	// Each path tried the approved origin unauthenticated, then ISO-8859-1,
	// then UTF-8; without credentials, once.
	want := []string{"", basic(user, pass, true), good, "", basic(user, pass, true), good, "", ""}
	if got := auths["/auth"]; strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("attempts at the approved origin: %q", got)
	}
	for _, a := range auths["/private"] {
		if a != "" {
			t.Errorf("credentials reached an origin not approved: %q", a)
		}
	}
}
