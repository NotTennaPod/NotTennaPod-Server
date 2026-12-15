package export

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/rebuildtest"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/stats"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// Every write transaction of the package's tests is audited for the read
// model's change capture, and every commit is checked by the read model's
// commit observer; stores use the plain flush.
func TestMain(m *testing.M) {
	storage.AuditViewCaptureForTesting()
	storage.PlainFlushForTesting()
	os.Exit(viewstest.Main(m))
}

func TestReadModelObserverActive(t *testing.T) { viewstest.RequireActive(t) }

const importID = "0e5a1c2d-3b4f-4a6e-8c7d-9f0a1b2c3d4e"

// The export's start time in the round trips: 2026-02-01T00:00:00Z.
const roundTripExportTime = int64(1769904000000)

type env struct {
	t       *testing.T
	svc     *protocol.Service
	account string
	clock   int64
}

func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	store, err := storage.Open(ctx, filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	box, err := sealed.LoadOrCreate(store.Dir())
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, clock: 1_790_000_000_000}
	if err := store.Write(ctx, func(tx *storage.WriteTx) error {
		a, err := tx.CreateAccount()
		e.account = a.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	reg := protocol.NewRegistry()
	ops.Register(reg)
	vr, err := protocol.NewViewRegistry(filepath.Join(store.Dir(), "views"), nil)
	if err != nil {
		t.Fatal(err)
	}
	// The server's clock moves on, a millisecond each time it is read, as a
	// real one does between an import's commits: the podcasts' creation
	// order (their decisions' normalized times) is then the file's.
	e.svc = &protocol.Service{Store: store, Registry: reg, Views: vr, Box: box, Now: func() time.Time {
		e.clock++
		return time.UnixMilli(e.clock)
	}}
	// The rebuild invariant (PROTOCOL §6.11) on the account as it is at the end.
	t.Cleanup(func() { rebuildtest.Check(t, e.svc, e.account) })
	return e
}

// importFile imports an Android file into the empty account.
func (e *env) importFile(path string) importer.Result {
	e.t.Helper()
	ctx := context.Background()
	lib, err := androiddb.Read(ctx, path, e.t.TempDir())
	if err != nil {
		e.t.Fatal(err)
	}
	plan, err := importer.FromAndroid(lib, importID, e.clock)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := importer.Apply(ctx, e.svc, e.account, plan, 0, nil); err != nil {
		e.t.Fatal(err)
	}
	if _, err := importer.Complete(ctx, e.svc, e.account, importID, "", plan); err != nil {
		e.t.Fatal(err)
	}
	res, err := importer.Summarize(ctx, e.svc.Store, e.account, plan)
	if err != nil {
		e.t.Fatal(err)
	}
	return res
}

// export writes the account's library as a database at path, with its roles.
func (e *env) export(path string, at int64) []Role {
	e.t.Helper()
	var roles []Role
	err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		src := StoreSource{Reader: r.Account(e.account), Open: func(id string, sealedBytes []byte) (map[string]any, error) {
			return e.svc.OpenSecret(e.account, id, sealedBytes)
		}}
		_, err := WriteFile(context.Background(), src, path, Options{ExportTime: at, Roles: func(x Role) { roles = append(roles, x) }})
		return err
	})
	if err != nil {
		e.t.Fatal(err)
	}
	sort.Slice(roles, func(i, j int) bool { return roles[i].ID < roles[j].ID })
	return roles
}

func writeRoles(t testing.TB, path string, roles []Role) {
	t.Helper()
	b, err := json.Marshal(map[string]any{"format": "nottennapod-export-roles-v1", "items": roles})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func python(t testing.TB, args ...string) []byte {
	t.Helper()
	cmd := exec.Command("python3", append([]string{"-I"}, args...)...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("python3 %s: %v\n%s\n%s", strings.Join(args, " "), err, out.String(), errb.String())
	}
	return out.Bytes()
}

const reference = "../../contract/reference/"

// compareLibraries runs the shared checker (compare_libraries.py) with the
// ignore sets of a round trip; right "" is an Android-made file.
func compareLibraries(t testing.TB, left, leftRoles, right, rightRoles string) {
	t.Helper()
	compareLibrariesKnown(t, left, leftRoles, right, rightRoles, nil)
}

// compareLibrariesKnown is compareLibraries where exactly the known
// differences (the checker's DIFF paths) are expected.
func compareLibrariesKnown(t testing.TB, left, leftRoles, right, rightRoles string, known []string) {
	t.Helper()
	args := []string{reference + "backupchecker/compare_libraries.py", left, right, "--left-roles", leftRoles}
	if rightRoles == "" {
		args = append(args, "--right-android-made")
	} else {
		args = append(args, "--right-roles", rightRoles)
	}
	args = append(args, "--ignore", "device-only", "D1", "ids")
	cmd := exec.Command("python3", append([]string{"-I"}, args...)...)
	out, err := cmd.CombinedOutput()
	if len(known) == 0 {
		if err != nil {
			t.Errorf("compare_libraries: %v\n%s", err, out)
		}
		return
	}
	var diffs []string
	for _, line := range strings.Split(string(out), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "DIFF "); ok {
			diffs = append(diffs, rest[:strings.IndexByte(rest, ':')])
		}
	}
	if fmt.Sprint(diffs) != fmt.Sprint(known) {
		t.Errorf("compare_libraries: differences %v, want exactly the known %v (%v)\n%s", diffs, known, err, out)
	}
}

// roundTripFixtures are the Android files of the round trips: the libraries
// AntennaPod 3.12.1 made on the emulator and the generated import fixtures.
// direct: the import does not transform them (nothing skipped, merged or made
// a unit), so the export is compared with the file itself.
func roundTripFixtures(t testing.TB) map[string]bool {
	out := map[string]bool{}
	real, _ := filepath.Glob("../importer/androiddb/testdata/android-3.12.1/*.db")
	gen, _ := filepath.Glob("../../contract/vectors/import/*.db")
	if len(real) < 4 || len(gen) < 8 {
		t.Fatalf("round-trip fixtures missing: %d, %d", len(real), len(gen))
	}
	for _, f := range append(real, gen...) {
		out[f] = directFixtures[strings.TrimSuffix(filepath.Base(f), ".db")]
	}
	return out
}

var directFixtures = map[string]bool{
	"first-journey-downloaded": true,
	"emulator-parity-library":  true,
}

// TestAndroidFixturesRoundTrip: what Android made comes back as Android
// holds it. Each fixture is imported, exported, and compared by the shared
// checker (order included) with the file itself (direct) or with the
// independent expectation of its import followed by an export
// (export_android.py --from-android, transformed).
func TestAndroidFixturesRoundTrip(t *testing.T) {
	for path, direct := range roundTripFixtures(t) {
		name := strings.TrimSuffix(filepath.Base(path), ".db")
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			res := e.importFile(path)
			dir := t.TempDir()
			got, gotRoles := filepath.Join(dir, "server.db"), filepath.Join(dir, "server-roles.json")
			writeRoles(t, gotRoles, e.export(got, roundTripExportTime))
			if direct {
				if len(res.Skipped) > 0 || len(res.Merged) > 0 || len(res.Ambiguous) > 0 {
					t.Fatalf("a direct fixture the import transforms: %+v", res)
				}
				compareLibraries(t, got, gotRoles, path, "")
			}
			want, wantRoles := filepath.Join(dir, "expected.db"), filepath.Join(dir, "expected-roles.json")
			python(t, reference+"export_android.py", "--from-android", path, "--db", want, "--roles", wantRoles)
			compareLibraries(t, got, gotRoles, want, wantRoles)
		})
	}
}

// tablesWithout reads a file's tables, without the Feeds columns a re-import
// does not carry (refresh state: the last attempt and its failure).
func tablesWithout(t testing.TB, path string) map[string][]map[string]any {
	tables := readTables(t, path)
	for _, r := range tables["Feeds"] {
		delete(r, "downloaded")
		delete(r, "last_update_failed")
	}
	return tables
}

func diffTables(t testing.TB, what string, got, want map[string][]map[string]any) {
	t.Helper()
	for table, rows := range want {
		g := got[table]
		if len(g) != len(rows) {
			t.Errorf("%s: %s has %d rows, want %d", what, table, len(g), len(rows))
			continue
		}
		for i := range rows {
			for col, wv := range rows[i] {
				if gv := g[i][col]; fmt.Sprint(gv) != fmt.Sprint(wv) {
					t.Errorf("%s: %s row %v %s: %v, want %v", what, table, rows[i]["id"], col, gv, wv)
				}
			}
		}
	}
}

// reimport imports an export into a fresh account and exports it again.
func reimport(t *testing.T, first string, firstRoles []Role, at int64) (string, []Role) {
	t.Helper()
	e := newEnv(t)
	res := e.importFile(first)
	if res.ExportTable == nil || res.ExportTable.Status != "applied" {
		t.Fatalf("the re-import does not apply the export table: %+v", res.ExportTable)
	}
	second := filepath.Join(t.TempDir(), "second.db")
	roles := e.export(second, at)
	checkAndroidNumbers(t, e, second)
	return second, roles
}

// TestServerRoundTrip: an export imported into a fresh account (its
// export table applied) and exported again is the same file, every table and
// the roles, but for the refresh state a re-import does not carry: for every
// round-trip fixture after its import.
func TestServerRoundTrip(t *testing.T) {
	for path := range roundTripFixtures(t) {
		name := strings.TrimSuffix(filepath.Base(path), ".db")
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.importFile(path)
			first := filepath.Join(t.TempDir(), "first.db")
			roles := e.export(first, roundTripExportTime)
			checkAndroidNumbers(t, e, first)
			second, again := reimport(t, first, roles, roundTripExportTime)
			sameExport(t, first, roles, second, again, nil)
		})
	}
}

// sameExport checks a re-import's export against the first: the same file,
// every table and the roles, but for the refresh state a re-import does not
// carry. Where the catalog's order does not hold each podcast's episodes
// together in Feeds.id order, the re-import (one commit a podcast, in feed
// order) numbers them so,
// so the files are then compared as one library by the shared checker (IDs
// by content, every Android list's order) and the export tables as multisets
// of what they say about each row.
func sameExport(t *testing.T, first string, firstRoles []Role, second string, secondRoles []Role, known []string) {
	t.Helper()
	a, b := tablesWithout(t, first), tablesWithout(t, second)
	if interleaved(a) {
		dir := t.TempDir()
		ra, rb := filepath.Join(dir, "first-roles.json"), filepath.Join(dir, "second-roles.json")
		writeRoles(t, ra, firstRoles)
		writeRoles(t, rb, secondRoles)
		compareLibrariesKnown(t, second, rb, first, ra, known)
		if x, y := tableContent(b), tableContent(a); x != y {
			t.Errorf("the second export's table:\n%s\nwant\n%s", x, y)
		}
		return
	}
	diffTables(t, "the second export", b, a)
	if fmt.Sprint(secondRoles) != fmt.Sprint(firstRoles) {
		t.Errorf("roles %v, want %v", secondRoles, firstRoles)
	}
}

// interleaved reports a file whose podcasts' episodes are not numbered one
// podcast after another in Feeds.id order, as a re-import numbers them.
func interleaved(tables map[string][]map[string]any) bool {
	last := int64(-1)
	for _, r := range tables["FeedItems"] {
		f := r["feed"].(int64)
		if f < last {
			return true
		}
		last = f
	}
	return false
}

// tableContent is the export table as a sorted multiset of its rows without
// the IDs that number them (its own, its episode's, its media row's), its
// feed named by address.
func tableContent(tables map[string][]map[string]any) string {
	var rows []string
	for _, r := range tables[androiddb.ExportTable] {
		c := map[string]any{}
		for k, v := range r {
			switch k {
			case "id", "episode", "feed", "media_id":
			default:
				c[k] = v
			}
		}
		rows = append(rows, fmt.Sprint(c))
	}
	sort.Strings(rows)
	return strings.Join(rows, "\n")
}

// reimportCases are the export vectors' server libraries whose export,
// imported again, must give back the same file (docs/CONTRACT.md, "Round
// trips"; selftest_export.py's REIMPORT_CASES).
var reimportCases = []string{"units-keep-metadata", "later-release-units", "release-after-reset", "release-redated",
	"media-rules", "duration-rules", "measured-zero-with-units", "statistics-units", "ties-with-units",
	"lists-and-ties", "episode-columns", "podcast-columns", "undated-placeholder-first-export"}

// reimportKnown are the known differences of a re-import (PROTOCOL §11.7,
// "Known limitations"): the import applies one podcast at a time, so the
// catalog's order, which numbers Android's items, holds each podcast's
// episodes together in feed order; episodes of different podcasts with equal
// dates then tie in the other order in Android's lists across podcasts.
// lists-and-ties' Inbox and Downloads (compared without the download
// condition) hold such a tie (B new, and A's three Same title episodes, all
// at one date).
var reimportKnown = map[string][]string{"lists-and-ties": {"/lists/downloads/order[0]", "/lists/inbox/order[0]"}}

// TestServerLibrariesReimport: the export vectors' server libraries,
// exported, imported again and exported again, give the same file.
func TestServerLibrariesReimport(t *testing.T) {
	ctx := context.Background()
	byName := map[string]exportCase{}
	for _, list := range loadExportVectors(t) {
		for _, c := range list {
			byName[c.Name] = c
		}
	}
	for _, name := range reimportCases {
		c, ok := byName[name]
		if !ok {
			t.Fatalf("no export vector %s", name)
		}
		t.Run(name, func(t *testing.T) {
			m, at, _ := memoryOf(t, c.Input)
			first := filepath.Join(t.TempDir(), "first.db")
			var roles []Role
			if _, err := WriteFile(ctx, m, first, Options{ExportTime: at, Roles: func(r Role) { roles = append(roles, r) }}); err != nil {
				t.Fatal(err)
			}
			sort.Slice(roles, func(i, j int) bool { return roles[i].ID < roles[j].ID })
			second, again := reimport(t, first, roles, at)
			sameExport(t, first, roles, second, again, reimportKnown[name])
		})
	}
}

// checkAndroidNumbers: Android's own SQL over the export
// (import_android.android_numbers and android_counters) equals the read
// model's numbers of the account it was made from: the statistics per
// podcast (by its feed address), all time and in every period Android's
// statistics screen can select over the file (all time from the oldest
// month, each month listened in), and per month; and the queue and Inbox
// counters of the summary.
func checkAndroidNumbers(t *testing.T, e *env, path string) {
	t.Helper()
	out := python(t, "-c", "import json,sys; sys.path.insert(0, sys.argv[1]); import import_android as ia; "+
		"print(json.dumps({'numbers': ia.android_numbers(sys.argv[2]), 'counters': ia.android_counters(sys.argv[2])}))",
		reference, path)
	type feedPlayed struct {
		FeedID   int64 `json:"feed_id"`
		PlayedMS int64 `json:"played_ms"`
	}
	var android struct {
		Numbers struct {
			PerFeed []struct {
				FeedID                int64 `json:"feed_id"`
				PlayedMS              int64 `json:"played_ms"`
				PlayedMarkedMS        int64 `json:"played_marked_ms"`
				EpisodesStarted       int64 `json:"episodes_started"`
				EpisodesStartedMarked int64 `json:"episodes_started_marked"`
				Episodes              int64 `json:"episodes"`
				TotalMS               int64 `json:"total_ms"`
			} `json:"per_feed"`
			Windows []struct {
				From    int64        `json:"from"`
				To      *int64       `json:"to"` // null: open (Long.MAX_VALUE)
				PerFeed []feedPlayed `json:"per_feed"`
			} `json:"windows"`
			Monthly []views.MonthStatistics `json:"monthly"`
		} `json:"numbers"`
		Counters views.Counters `json:"counters"`
	}
	if err := json.Unmarshal(out, &android); err != nil {
		t.Fatal(err)
	}
	feedURL := map[int64]string{}
	for _, f := range readTables(t, path)["Feeds"] {
		u, _ := f["download_url"].(string)
		feedURL[f["id"].(int64)] = u
	}
	var st views.Statistics
	var counters views.Counters
	byURL := map[string]stats.Podcast{}
	windows := make([]map[string]int64, len(android.Numbers.Windows)) // played per refresh URL
	refreshURL := func(p *views.PodcastItem) (string, error) {
		var identity struct {
			RefreshURL string `json:"refresh_url"`
		}
		err := json.Unmarshal(p.Records["identity"].Value, &identity)
		return identity.RefreshURL, err
	}
	if err := e.svc.Store.Read(context.Background(), func(r *storage.ReadTx) error {
		v, err := views.BuildVersion(r.Account(e.account), e.account)
		if err != nil {
			return err
		}
		lib := &views.Library{V: v}
		counters = lib.Counters()
		st = lib.Statistics(0, stats.Forever, false, e.clock)
		for _, p := range st.Podcasts {
			u, err := refreshURL(p.Podcast)
			if err != nil {
				return err
			}
			byURL[u] = p.Stats
		}
		for i, w := range android.Numbers.Windows {
			to := stats.Forever
			if w.To != nil {
				to = *w.To
			}
			windows[i] = map[string]int64{}
			for _, p := range lib.Statistics(w.From, to, false, e.clock).Podcasts {
				u, err := refreshURL(p.Podcast)
				if err != nil {
					return err
				}
				windows[i][u] = p.Stats.PlayedMS
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if counters != android.Counters {
		t.Errorf("counters: server %+v, Android %+v", counters, android.Counters)
	}
	listed := 0
	for _, a := range android.Numbers.PerFeed {
		s, ok := byURL[feedURL[a.FeedID]]
		if !ok {
			if a.Episodes > 0 {
				t.Errorf("Android lists feed %d (%s), the server does not", a.FeedID, feedURL[a.FeedID])
			}
			continue
		}
		listed++
		got := [6]int64{s.PlayedMS, s.PlayedMarkedMS, s.EpisodesStarted, s.EpisodesStartedMarked, s.Episodes, s.TotalMS}
		want := [6]int64{a.PlayedMS, a.PlayedMarkedMS, a.EpisodesStarted, a.EpisodesStartedMarked, a.Episodes, a.TotalMS}
		if got != want {
			t.Errorf("feed %d statistics: server %v, Android %v", a.FeedID, got, want)
		}
	}
	for _, p := range st.Podcasts {
		if p.Stats.Episodes > 0 {
			listed--
		}
	}
	if listed < 0 {
		t.Errorf("the server lists podcasts with episodes Android does not")
	}
	for i, w := range android.Numbers.Windows {
		for _, a := range w.PerFeed {
			got, ok := windows[i][feedURL[a.FeedID]]
			if !ok && a.PlayedMS != 0 {
				t.Errorf("period %d–%v: Android has feed %d (%s) played %d, the server does not list it", w.From, w.To, a.FeedID,
					feedURL[a.FeedID], a.PlayedMS)
			} else if got != a.PlayedMS {
				t.Errorf("period %d–%v, feed %d: server played %d, Android %d", w.From, w.To, a.FeedID, got, a.PlayedMS)
			}
		}
	}
	var months []views.MonthStatistics
	for _, m := range st.Months {
		if m.PlayedMS != 0 {
			months = append(months, m)
		}
	}
	var amonths []views.MonthStatistics
	for _, m := range android.Numbers.Monthly {
		if m.PlayedMS != 0 {
			amonths = append(amonths, m)
		}
	}
	if fmt.Sprint(months) != fmt.Sprint(amonths) {
		t.Errorf("months: server %v, Android %v", months, amonths)
	}
}
