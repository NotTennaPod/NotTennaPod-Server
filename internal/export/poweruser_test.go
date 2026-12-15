package export

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
)

// A randomized power user's library, written as Android 3.12.1 holds it:
// many podcasts (subscribed, archived, a used and an unused preview, a local
// folder, one address in two spellings, credentials), episodes of every play
// state with positions, played time, history and listening across many
// months, durations of zero, rows of one release (statistics units) and a
// GUID reused for a later release, enclosure-only and ambiguous rows, media
// without an address that hold listening, stored chapters, equal dates and
// titles, Unicode text, a queue and favourites across podcasts. The rows are
// numbered as refreshes add them, podcasts interleaved.

// powerUserLibrary writes the library at path; the same seed gives the same
// file.
func powerUserLibrary(t testing.TB, path string, seed uint64, podcasts, maxEpisodes int) {
	t.Helper()
	ctx := context.Background()
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	w, err := androiddb.NewWriter(ctx, path, false)
	if err != nil {
		t.Fatal(err)
	}
	s := func(v string) *string { return &v }
	pick := func(p float64) bool { return r.Float64() < p }
	const day = int64(86_400_000)
	start := msAt(2021, 1, 4, 0) // the first refresh
	span := msAt(2026, 7, 1, 0) - start
	titles := []string{"Episode", "Interview", "Q&A", "Bonus", "Trailer", "Rückblick", "访谈", "Épisode spécial 🎧"}
	feedTitles := []string{"Morning News", "morning news", "Science Hour", "Zeitgeschehen", "播客", "Ünïcode Talk", "History", "Tech"}

	type item struct {
		row   androiddb.ItemRow
		media *androiddb.MediaRow
		chaps []androiddb.ChapterRow
		at    int64 // when a refresh added it
	}
	var items []item
	type feedInfo struct {
		id    int64
		state int64
	}
	var feeds []feedInfo
	for f := 1; f <= podcasts; f++ {
		id := int64(f)
		url := "https://feeds.example.invalid/show/" + strconv.Itoa(f) + ".xml"
		state := int64(0)
		switch {
		case f == 2:
			url = "HTTPS://Feeds.Example.Invalid/show/1.xml" // feed 1's address, spelled otherwise
		case f == 3:
			url = "antennapod_local:content://com.example.invalid/tree/folder" // a local folder
		case f == 4 || f == 5:
			state = 1 // previews: one with listening, one without
		case f%7 == 6:
			state = 2 // archived
		}
		row := androiddb.FeedRow{ID: id, Title: s(feedTitles[r.IntN(len(feedTitles))] + " " + strconv.Itoa(f%5)), DownloadURL: s(url),
			Link: s("https://example.invalid/" + strconv.Itoa(f)), Description: s("About show " + strconv.Itoa(f)),
			Language: s("en"), Author: s("Host " + strconv.Itoa(f)), ImageURL: s("https://img.example.invalid/" + strconv.Itoa(f) + ".png"),
			Type: s("rss"), FeedIdentifier: s(url), AutoDownload: int64(r.IntN(3)), KeepUpdated: int64(r.IntN(2)),
			MinimalDurationFilter: -1, FeedPlaybackSpeed: -1, FeedSkipSilence: 1, State: state, NewEpisodesAction: int64(r.IntN(4)),
			AutoDeleteAction: 0, LastUpdate: s("Mon, 01 Jun 2026 08:00:00 +0000")}
		if f == 1 {
			row.Title = nil // a feed without a title
		}
		if f%11 == 8 {
			row.Username, row.Password = s("listener"), s("example-password")
		}
		if f%13 == 9 {
			row.IsPaged, row.NextPageLink = 1, s(url+"?page=2")
		}
		if err := w.Feed(row); err != nil {
			t.Fatal(err)
		}
		feeds = append(feeds, feedInfo{id, state})
		n := r.IntN(maxEpisodes + 1)
		switch f {
		case 4:
			n = max(n, 3)
		case 5:
			n = 0 // the unused preview
		}
		var guids []string
		var dates []int64
		var encs []string
		for j := range n {
			at := start + r.Int64N(span)
			pub := at - r.Int64N(3*day)
			if len(dates) > 0 && pick(0.05) {
				pub = dates[r.IntN(len(dates))] // an equal date
			}
			guid := s(fmt.Sprintf("guid-%d-%d", f, j))
			enc := fmt.Sprintf("https://cdn.example.invalid/%d/%d.mp3", f, j)
			switch {
			case len(guids) > 0 && pick(0.04): // another row of an earlier release: within days, another address
				k := r.IntN(len(guids))
				guid, pub = s(guids[k]), dates[k]+r.Int64N(3*day)
			case len(guids) > 0 && pick(0.02): // a GUID reused for a later release
				k := r.IntN(len(guids))
				guid, pub = s(guids[k]), dates[k]+30*day+r.Int64N(300*day)
			case pick(0.03):
				guid = nil // enclosure only
			}
			if j > 0 && guid != nil && pick(0.02) {
				enc = encs[max(0, len(encs)-1)] // an address another row also has
			}
			title := s(titles[r.IntN(len(titles))] + " " + strconv.Itoa(r.IntN(n/2+1)))
			if pick(0.01) {
				title = nil
			}
			read := []int64{-1, 0, 1}[r.IntN(3)]
			it := androiddb.ItemRow{Title: title, PubDate: pub, Read: read, Link: s("https://example.invalid/e/" + strconv.Itoa(j)),
				Feed: id, ItemIdentifier: guid, AutoDownload: int64(r.IntN(2))}
			if pick(0.3) {
				it.Description = s("<p>Notes 节目说明 🎙️ " + strconv.Itoa(j) + "</p>")
			}
			if pick(0.05) {
				it.ImageURL = s("https://img.example.invalid/e/" + strconv.Itoa(j) + ".jpg")
			}
			if pick(0.03) {
				it.PaymentLink = s("https://pay.example.invalid/" + strconv.Itoa(f))
			}
			x := item{row: it, at: at}
			if guid == nil && pick(0.3) {
				// neither GUID nor enclosure: no media row
			} else {
				dur := int64(r.IntN(7_200_001))
				if pick(0.05) {
					dur = 0
				}
				m := &androiddb.MediaRow{Duration: dur, DownloadURL: s(enc), Filesize: int64(r.IntN(100_000_000)), MimeType: s("audio/mpeg"),
					HasEmbeddedPicture: -1}
				if pick(0.03) {
					m.DownloadURL, m.MimeType = nil, nil // listening without an address
				}
				if pick(0.4) { // listened to
					m.LastPlayedTime = at + r.Int64N(60*day)
					m.PlayedDuration = int64(r.IntN(int(dur) + 1))
					if read == 1 && pick(0.7) {
						m.PlaybackCompletionDate = m.LastPlayedTime
					} else if dur > 0 {
						m.Position = int64(r.IntN(int(dur)))
					}
				} else if read == 1 && pick(0.3) {
					m.PlaybackCompletionDate = at + r.Int64N(30*day) // marked played, with history
				}
				x.media = m
			}
			if pick(0.05) {
				for c := range 1 + r.IntN(3) {
					x.chaps = append(x.chaps, androiddb.ChapterRow{Title: s("Chapter " + strconv.Itoa(c)), Start: int64(c) * 600_000})
				}
			}
			if guid != nil {
				guids = append(guids, *guid)
				dates = append(dates, pub)
			}
			encs = append(encs, enc)
			items = append(items, x)
		}
		if f == 4 { // the used preview
			last := &items[len(items)-1]
			if last.media == nil {
				last.media = &androiddb.MediaRow{Duration: 60_000, DownloadURL: s("https://cdn.example.invalid/4/last.mp3"), HasEmbeddedPicture: -1}
			}
			last.media.Position, last.media.LastPlayedTime = 1000, last.at+day
		}
	}
	// Numbered as refreshes added them: across podcasts, in time order.
	sort.SliceStable(items, func(i, j int) bool { return items[i].at < items[j].at })
	chapter := int64(0)
	var feedOf []int64
	for i := range items {
		x := &items[i]
		x.row.ID = int64(i + 1)
		if len(x.chaps) > 0 {
			x.row.HasSimpleChapters = 1
		}
		for c := range x.chaps {
			chapter++
			x.chaps[c].ID, x.chaps[c].FeedItem = chapter, x.row.ID
		}
		if x.media != nil {
			x.media.ID, x.media.FeedItem = x.row.ID, x.row.ID
		}
		if err := w.Item(x.row, x.media, x.chaps); err != nil {
			t.Fatal(err)
		}
		feedOf = append(feedOf, x.row.Feed)
	}
	list := func(n int) []androiddb.ListRow {
		var out []androiddb.ListRow
		seen := map[int]bool{}
		for len(out) < n && len(seen) < len(items) {
			k := r.IntN(len(items))
			if seen[k] {
				continue
			}
			seen[k] = true
			out = append(out, androiddb.ListRow{ID: int64(len(out) + 1), FeedItem: int64(k + 1), Feed: feedOf[k]})
		}
		return out
	}
	if len(items) > 0 {
		if err := w.Queue(list(min(60, len(items)/10+1))); err != nil {
			t.Fatal(err)
		}
		if err := w.Favorites(list(min(40, len(items)/20+1))); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("power-user library (seed %d): %d podcasts, %d episode rows", seed, len(feeds), len(items))
}

// labelDate is the date in a list member's label as compare_libraries
// prints it: the label's last value, before the "#" tag that names one of
// several rows sharing the label.
func labelDate(label []any) any {
	if n := len(label); n > 1 {
		if tag, ok := label[n-1].(string); ok && strings.HasPrefix(tag, "#") {
			return label[n-2]
		}
	}
	return label[len(label)-1]
}

// compareLibrariesTiesAside is compareLibraries against the independent
// expectation of an import (export_android.py --from-android), whose catalog
// order docs/CONTRACT.md ("Round trips") does not fix where a podcast's source
// item IDs are not in date order: Android's lists may then differ only in the
// order of equal-date episodes. Every row, value, unit and list member is
// compared exactly.
func compareLibrariesTiesAside(t testing.TB, left, leftRoles, right, rightRoles string) {
	t.Helper()
	cmd := exec.Command("python3", "-I", reference+"backupchecker/compare_libraries.py", left, right, "--left-roles", leftRoles,
		"--right-roles", rightRoles, "--ignore", "device-only", "D1", "ids")
	out, err := cmd.CombinedOutput()
	if err == nil {
		return
	}
	order := regexp.MustCompile(`^DIFF (/lists/.*/order\[\d+\]): left=(.*) right=(.*)$`)
	diffs := 0
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "DIFF ") {
			continue
		}
		diffs++
		m := order.FindStringSubmatch(line)
		var a, b [][]any
		if m == nil || json.Unmarshal([]byte(m[2]), &a) != nil || json.Unmarshal([]byte(m[3]), &b) != nil || len(a) == 0 || len(b) == 0 ||
			fmt.Sprint(labelDate(a[0])) != fmt.Sprint(labelDate(b[0])) {
			t.Errorf("compare_libraries: a difference other than an equal-date tie: %s", line)
		}
	}
	if diffs == 0 {
		t.Errorf("compare_libraries: %v\n%s", err, out)
	}
}

// TestPowerUserLibraryRoundTrip: a randomized power user's Android library,
// imported, exported and imported again. The export equals the independent
// expectation of that import (export_android.py --from-android) by the shared
// checker, but for the order of equal-date episodes; Android's own SQL over each export equals the read model's
// statistics, periods, months and counters of the account it came from; and
// the second export is the first. NTP_EXPORT_SEED picks another library;
// NTP_EXPORT_SCALE=1 a library of the owner's size (70 podcasts, about 26,000
// episodes).
func TestPowerUserLibraryRoundTrip(t *testing.T) {
	seed := uint64(1)
	if v := os.Getenv("NTP_EXPORT_SEED"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		seed = n
	}
	podcasts, maxEpisodes := 40, 120
	if os.Getenv("NTP_EXPORT_SCALE") != "" {
		podcasts, maxEpisodes = 70, 740
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "android.db")
	powerUserLibrary(t, src, seed, podcasts, maxEpisodes)

	e := newEnv(t)
	res := e.importFile(src)
	if len(res.Merged) == 0 || len(res.Skipped) < 2 || len(res.Ambiguous) == 0 {
		t.Fatalf("the library lacks what it is for: %d merged, %d skipped, %d ambiguous", len(res.Merged), len(res.Skipped), len(res.Ambiguous))
	}
	first, firstRoles := filepath.Join(dir, "first.db"), filepath.Join(dir, "first-roles.json")
	roles := e.export(first, roundTripExportTime)
	writeRoles(t, firstRoles, roles)
	want, wantRoles := filepath.Join(dir, "expected.db"), filepath.Join(dir, "expected-roles.json")
	python(t, reference+"export_android.py", "--from-android", src, "--db", want, "--roles", wantRoles)
	compareLibrariesTiesAside(t, first, firstRoles, want, wantRoles)
	checkAndroidNumbers(t, e, first)
	second, again := reimport(t, first, roles, roundTripExportTime)
	sameExport(t, first, roles, second, again, nil)
}
