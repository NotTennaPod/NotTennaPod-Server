package api

import (
	"net/http"
	"net/url"
	"testing"
)

// Publish a real Android import after an old page has been prepared. A
// browser cannot continue the old generation or mix its rows with the new.
func TestImportPublishesDuringPageRead(t *testing.T) {
	r := newReadEnv(t, withImports(t))
	first := r.get(allStates + "&anchor_index=0&limit=1").must(http.StatusOK)
	token := first.str("start_page_token")
	spool := r.srv.cfg.Views
	defer spool.HookPagesForTesting(nil)
	spool.HookPagesForTesting(func() {
		spool.HookPagesForTesting(nil)
		r.importOverHTTP("../importer/androiddb/testdata/android-3.12.1/emulator-parity-library.db")
	})
	r.get(allStates+"&limit=1&page_token="+url.QueryEscape(token)).expect(http.StatusGone, "view_expired")
	u, err := url.Parse(allStates)
	if err != nil {
		t.Fatal(err)
	}
	want, _, _ := r.oracle().ListItems(u.Path, "", u.Query())
	if len(want) == 0 {
		t.Fatal("no imported episodes")
	}
	sameRows(t, "fresh page after import", pageItems(t, r.get(allStates+"&limit=500").must(http.StatusOK)), want)
}
