package export

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// The page bound (PROTOCOL §11.7): a page holds at most
// maxEpisodes and at most maxBytes, or exactly one episode larger than that;
// every episode is in exactly one page, in order, and paging ends.
func TestPagesBound(t *testing.T) {
	const T = 1000
	entry := func(n int, b int64) IndexEntry { return IndexEntry{EpisodeID: fmt.Sprintf("e%04d", n), Bytes: b} }
	cases := map[string][]int64{
		"exactly T":        {T},
		"T plus one":       {T + 1},
		"three times T":    {3 * T},
		"small huge small": {10, 3 * T, 10},
		"huge huge":        {2 * T, 5 * T},
		"fills to T":       {400, 600, 1, 999, 1},
		"many small":       make([]int64, 2500),
	}
	for name, sizes := range cases {
		t.Run(name, func(t *testing.T) {
			var entries []IndexEntry
			for i, b := range sizes {
				entries = append(entries, entry(i, b))
			}
			pages := Pages(entries, 1000, T)
			next := 0
			for _, p := range pages {
				if len(p) == 0 || len(p) > 1000 {
					t.Fatalf("a page of %d episodes", len(p))
				}
				var sum int64
				for _, e := range p {
					if e.EpisodeID != entries[next].EpisodeID {
						t.Fatalf("page out of order at %d", next)
					}
					next++
					sum += e.Bytes
				}
				if sum > T && len(p) != 1 {
					t.Errorf("a page of %d episodes holds %d bytes", len(p), sum)
				}
			}
			if next != len(entries) {
				t.Fatalf("%d of %d episodes paged", next, len(entries))
			}
		})
	}
	if got := len(Pages(nil, 1000, T)); got != 0 {
		t.Errorf("%d pages of nothing", got)
	}
}

// The page bound counts UTF-8 bytes: a page of CJK notes closes at T bytes,
// where a character count would admit three times as many.
func TestPagesCountBytes(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, v := range []string{"plain ascii", strings.Repeat("播客", 50), "emoji 🎧🎙️ and ü", ""} {
		var octets, blob, chars int64
		if err := db.QueryRow("SELECT octet_length(?1), length(CAST(?1 AS BLOB)), length(?1)", v).Scan(&octets, &blob, &chars); err != nil {
			t.Fatal(err)
		}
		if octets != blob || octets != int64(len(v)) {
			t.Errorf("%q: octet_length %d, blob length %d, Go bytes %d", v, octets, blob, len(v))
		}
		if strings.Contains(v, "播") && chars*3 != octets {
			t.Errorf("%q: %d characters, %d bytes", v, chars, octets)
		}
	}
	notes := strings.Repeat("播客", 100) // 600 bytes, 200 characters
	var entries []IndexEntry
	for i := 0; i < 10; i++ {
		entries = append(entries, IndexEntry{EpisodeID: fmt.Sprint(i), Bytes: int64(len(notes))})
	}
	pages := Pages(entries, 1000, 1800)
	if len(pages[0]) != 3 {
		t.Errorf("a page of %d CJK episodes within 1,800 bytes, want 3", len(pages[0]))
	}
	_ = context.Background()
}
