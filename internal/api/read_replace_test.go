package api

// PROTOCOL §17.16: the read model across a Replace library, whose new library
// has another log at a later generation.

import (
	"net/http"
	"testing"
)

// Every read works after a Replace publishes: an earlier page token is
// view_expired, and the lists show the new library.
func TestReadEndpointsAfterReplace(t *testing.T) {
	gate := &replaceGate{}
	r := newReadEnv(t, withReplace(t, gate))
	r.importInto(r.account, "emulator-parity-library.db")

	r.get("/v1/read/summary").must(http.StatusOK)
	r.get("/v1/read/subscriptions?limit=50").must(http.StatusOK)
	epTok := r.get(allStates + "&limit=2").must(http.StatusOK).str("next_page_token")

	id := r.replaceOverHTTP(r.session, "owner", replacement)
	im := r.settled(r.account, id)
	if im.Status != "published" {
		t.Fatalf("replace failed: %+v", im)
	}

	session := r.env.session("owner", "correct horse battery")
	r.registerWeb(session, newID(), newID()).must(http.StatusOK)
	web := browser(session)

	r.do(http.MethodGet, allStates+"&limit=2&page_token="+epTok, nil, web).expect(http.StatusGone, "view_expired")
	r.do(http.MethodGet, "/v1/read/summary", nil, web).must(http.StatusOK)

	subs := r.do(http.MethodGet, "/v1/read/subscriptions?limit=50", nil, web).must(http.StatusOK)
	if len(pageItems(t, subs)) != 1 {
		t.Fatalf("subscriptions after replace: got %d items, want 1", len(pageItems(t, subs)))
	}
	r.do(http.MethodGet, "/v1/read/episodes?limit=5", nil, web).must(http.StatusOK)
}
