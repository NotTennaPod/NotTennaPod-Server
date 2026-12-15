package export

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
)

// The export table's verification (PROTOCOL §11.7, "The export table"): a
// file whose table still describes its rows exactly is imported through it;
// any other is imported by the ordinary rules, exactly as the same file
// without the table, and the result says why. The cases are the independent
// reference's (selftest_import.py, test_export_table), on the same file
// (contract/vectors/import-table/export-table-applied.db), with the reference
// deciding each one too.

const tableVector = "../../contract/vectors/import-table/export-table-applied.db"

// msAt is selftest_import.py's ms(): a UTC time at noon by default.
func msAt(y int, mo time.Month, d, h int) int64 {
	return time.Date(y, mo, d, h, 0, 0, 0, time.UTC).UnixMilli()
}

type tableCase struct {
	name   string
	sql    []string
	reason string // "" applied
}

func tableCases() []tableCase {
	const T = androiddb.ExportTable
	const cdn = "https://cdn.example.invalid"
	newEpisode := []string{
		fmt.Sprintf("INSERT INTO FeedItems (id, title, pubDate, read, feed, has_simple_chapters, item_identifier, auto_download) "+
			"VALUES (100, 'New after the import', %d, -1, 3, 0, 'new-1', 1)", msAt(2026, 12, 1, 12)),
		"INSERT INTO FeedMedia (id, duration, download_url, downloaded, position, filesize, mime_type, playback_completion_date, " +
			"feeditem, played_duration, has_embedded_picture, last_played_time) VALUES (100, 1000, '" + cdn +
			"/new-1.mp3', 0, 0, 0, 'audio/mpeg', 0, 100, 0, -1, 0)",
	}
	return []tableCase{
		{"as exported", nil, ""},
		{"listening Android added after the import", []string{
			fmt.Sprintf("UPDATE FeedMedia SET position = 70000, played_duration = 90000, last_played_time = %d WHERE id = 2", msAt(2026, 12, 2, 12)),
			"UPDATE FeedItems SET read = 1 WHERE id = 1"}, ""},
		// The rows it describes.
		{"a new episode after a refresh", newEpisode, "rows_changed"},
		{"a row Android deleted", []string{"DELETE FROM FeedItems WHERE id = 6", "DELETE FROM FeedMedia WHERE id = 6"}, "rows_changed"},
		{"a media row Android added", []string{"INSERT INTO FeedMedia (id, duration, download_url, downloaded, position, filesize, " +
			"mime_type, playback_completion_date, feeditem, played_duration, has_embedded_picture, last_played_time) " +
			"VALUES (100, 0, NULL, 0, 0, 0, NULL, 0, 9, 0, -1, 0)"}, "rows_changed"},
		{"a date a refresh changed", []string{"UPDATE FeedItems SET pubDate = pubDate + 1 WHERE id = 2"}, "rows_changed"},
		{"an item moved to another feed", []string{"UPDATE FeedItems SET feed = 3 WHERE id = 1"}, "rows_changed"},
		{"an address a refresh changed", []string{"UPDATE FeedMedia SET download_url = 'https://x.invalid/a.mp3' WHERE id = 5"}, "rows_changed"},
		{"a duration Android measured", []string{"UPDATE FeedMedia SET duration = 1234 WHERE id = 7"}, "rows_changed"},
		{"a size a refresh learned", []string{"UPDATE FeedMedia SET filesize = 99 WHERE id = 1"}, "rows_changed"},
		{"a MIME type a refresh learned", []string{"UPDATE FeedMedia SET mime_type = 'audio/aac' WHERE id = 1"}, "rows_changed"},
		{"a GUID a refresh changed", []string{"UPDATE FeedItems SET item_identifier = 'other' WHERE id = 4"}, "rows_changed"},
		{"a duration the table does not explain", []string{"UPDATE " + T + " SET measured_duration = 5 WHERE id = 7"}, "rows_changed"},
		{"an address that is not the registered enclosure", []string{"UPDATE " + T +
			" SET enclosure_url = 'https://x.invalid/other.mp3' WHERE id = 9"}, "rows_changed"},
		{"media the table says the row holds, removed", []string{"DELETE FROM FeedMedia WHERE id = 8",
			"UPDATE " + T + " SET media_id = NULL, download_url = NULL, filesize = NULL, mime_type = NULL, duration = NULL WHERE id = 8"},
			"rows_changed"},
		// What the table's episodes assume of the rows' state.
		{"a unit Android played after its episode", []string{fmt.Sprintf("UPDATE FeedMedia SET last_played_time = %d WHERE id = 4",
			msAt(2024, 3, 1, 12))}, "rows_changed"},
		{"two feeds' rows swapped", []string{"UPDATE Feeds SET id = 99 WHERE id = 1", "UPDATE Feeds SET id = 1 WHERE id = 2",
			"UPDATE Feeds SET id = 2 WHERE id = 99"}, "rows_changed"},
		{"a feed address Android changed", []string{"UPDATE Feeds SET download_url = 'https://moved.example.invalid/feed.xml' WHERE id = 3"},
			"rows_changed"},
		{"a feed address the table does not hold", []string{"UPDATE " + T + " SET feed_url = NULL WHERE id = 9"}, "rows_changed"},
		{"chapters a refresh gave a unit", []string{"UPDATE FeedItems SET has_simple_chapters = 1 WHERE id = 6",
			"INSERT INTO SimpleChapters (id, title, start, feeditem) VALUES (100, 'Intro', 0, 6)"}, "rows_changed"},
		{"a unit's chapter flag without chapters", []string{"UPDATE FeedItems SET has_simple_chapters = 1 WHERE id = 6"}, "rows_changed"},
		{"a unit's chapters without the flag", []string{"INSERT INTO SimpleChapters (id, title, start, feeditem) VALUES (100, 'Intro', 0, 6)"},
			"rows_changed"},
		// The table itself.
		{"another version", []string{"UPDATE " + T + " SET version = 2 WHERE id = 0"}, "unsupported_version"},
		{"no header", []string{"DELETE FROM " + T + " WHERE id = 0"}, "invalid"},
		{"a missing column", []string{"ALTER TABLE " + T + " DROP COLUMN title"}, "invalid"},
		{"an unknown column", []string{"ALTER TABLE " + T + " ADD COLUMN other TEXT"}, "invalid"},
		{"an unknown role", []string{"UPDATE " + T + " SET role = 'other' WHERE id = 1"}, "invalid"},
		{"a unit of a unit", []string{"UPDATE " + T + " SET episode = 4 WHERE id = 4"}, "invalid"},
		{"a unit of another feed's episode", []string{"UPDATE " + T + " SET episode = 1 WHERE id = 4"}, "invalid"},
		{"a unit of no row", []string{"UPDATE " + T + " SET episode = 50 WHERE id = 4"}, "invalid"},
		{"an episode's column on a unit", []string{"UPDATE " + T + " SET title = 'x' WHERE id = 4"}, "invalid"},
		{"an episode row naming an episode", []string{"UPDATE " + T + " SET episode = 1 WHERE id = 2"}, "invalid"},
		{"two episodes of one identity", []string{"UPDATE " + T + " SET k = 'rss-guid', v = 'late' WHERE id = 2"}, "invalid"},
		{"a derived ID without a kind", []string{"UPDATE " + T + " SET k = 'none', v = '' WHERE id = 1"}, "invalid"},
		{"a kind it does not know", []string{"UPDATE " + T + " SET k = 'other' WHERE id = 1"}, "invalid"},
		{"a text where a number belongs", []string{"UPDATE " + T + " SET never_dated = 'yes' WHERE id = 1"}, "invalid"},
		{"a flag that is not 0 or 1", []string{"UPDATE " + T + " SET e0 = 2 WHERE id = 1"}, "invalid"},
		{"a media duration without media", []string{"UPDATE " + T + " SET media_duration = 1 WHERE id = 9"}, "invalid"},
		{"a value in the header", []string{"UPDATE " + T + " SET feed = 1 WHERE id = 0"}, "invalid"},
		{"a version on an item's row", []string{"UPDATE " + T + " SET version = 1 WHERE id = 1"}, "invalid"},
		{"a row twice", []string{"CREATE TABLE copy AS SELECT * FROM " + T, "DROP TABLE " + T,
			"CREATE TABLE " + T + " AS SELECT * FROM copy UNION ALL SELECT * FROM copy WHERE id = 1", "DROP TABLE copy"}, "invalid"},
		{"a unit without a media row", []string{"DELETE FROM FeedMedia WHERE id = 6",
			"UPDATE " + T + " SET media_id = NULL, download_url = NULL, filesize = NULL, mime_type = NULL, duration = NULL WHERE id = 6"},
			"invalid"},
	}
}

// swappedRows renumber a unit and its episode (both 1800000 long) among
// themselves in units-keep-metadata's export, every column the table holds
// alike: they exchange IDs, rows, media rows and chapters.
var swappedRows = []string{"UPDATE FeedItems SET id = 99 WHERE id = 2", "UPDATE FeedItems SET id = 2 WHERE id = 3",
	"UPDATE FeedItems SET id = 3 WHERE id = 99", "UPDATE FeedMedia SET id = 99, feeditem = 99 WHERE id = 2",
	"UPDATE FeedMedia SET id = 2, feeditem = 2 WHERE id = 3", "UPDATE FeedMedia SET id = 3, feeditem = 3 WHERE id = 99",
	"UPDATE SimpleChapters SET feeditem = 2 WHERE feeditem = 3"}

func copyFile(t testing.TB, from, to string) {
	t.Helper()
	in, err := os.Open(from)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

func execSQL(t testing.TB, path string, stmts []string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// statusOf is a plan's export table status as the result shows it.
func statusOf(s *importer.ExportTableStatus) string {
	if s == nil {
		return "none"
	}
	if s.Reason == "" {
		return s.Status
	}
	return s.Status + " " + s.Reason
}

// TestExportTableVerification: each change Android (or anything else) may
// make to an exported file is caught, for the reason the reference gives, and
// the file is then planned exactly as without its table.
func TestExportTableVerification(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	type file struct {
		name, path, want string
	}
	var files []file
	for i, c := range tableCases() {
		p := filepath.Join(dir, fmt.Sprintf("case-%02d.db", i))
		copyFile(t, tableVector, p)
		execSQL(t, p, c.sql)
		want := "applied"
		if c.reason != "" {
			want = "ignored " + c.reason
		}
		files = append(files, file{c.name, p, want})
	}
	// Rows renumbered among themselves: a unit and its episode swapped, with
	// and without equal last-played times; the same file as exported applies.
	var units exportCase
	for _, list := range loadExportVectors(t) {
		for _, x := range list {
			if x.Name == "units-keep-metadata" {
				units = x
			}
		}
	}
	m, at, _ := memoryOf(t, units.Input)
	for i, c := range []tableCase{
		{"units-keep-metadata as exported", nil, ""},
		{"a unit and its episode swapped", swappedRows, "rows_changed"},
		{"a unit and its episode swapped, last played alike", append(append([]string{}, swappedRows...),
			fmt.Sprintf("UPDATE FeedMedia SET last_played_time = %d WHERE id IN (2, 3)", msAt(2026, 2, 1, 12))), "rows_changed"},
	} {
		p := filepath.Join(dir, fmt.Sprintf("units-%d.db", i))
		if _, err := WriteFile(ctx, m, p, Options{ExportTime: at}); err != nil {
			t.Fatal(err)
		}
		execSQL(t, p, c.sql)
		want := "applied"
		if c.reason != "" {
			want = "ignored " + c.reason
		}
		files = append(files, file{c.name, p, want})
	}

	// The reference's verdicts, in one run.
	args := []string{"-c", "import json,sys; sys.path.insert(0, sys.argv[1]); import import_android as ia; " +
		"print(json.dumps([ia.plan_import(ia.read_library(p))['result'].get('export_table') for p in sys.argv[2:]]))", reference}
	for _, f := range files {
		args = append(args, f.path)
	}
	var verdicts []*importer.ExportTableStatus
	if err := json.Unmarshal(python(t, args...), &verdicts); err != nil {
		t.Fatal(err)
	}
	const id = "6a1f6a0e-8a9b-4c55-9f6e-2b1d3c4e5f60"
	for i, f := range files {
		t.Run(f.name, func(t *testing.T) {
			if got := statusOf(verdicts[i]); got != f.want {
				t.Fatalf("the reference: %s, want %s", got, f.want)
			}
			lib, err := androiddb.Read(ctx, f.path, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			plan, err := importer.FromAndroid(lib, id, 1_790_000_000_000)
			if err != nil {
				t.Fatal(err)
			}
			if got := statusOf(plan.ExportTable); got != f.want {
				t.Fatalf("export table %s, want %s", got, f.want)
			}
			if f.want == "applied" {
				return
			}
			lib.Export = nil
			plain, err := importer.FromAndroid(lib, id, 1_790_000_000_000)
			if err != nil {
				t.Fatal(err)
			}
			if plain.ExportTable != nil {
				t.Fatalf("without its table: %+v", plain.ExportTable)
			}
			plain.ExportTable = plan.ExportTable
			if !reflect.DeepEqual(plan, plain) {
				t.Errorf("the file is not planned as without its table:\n%+v\nwant\n%+v", plan, plain)
			}
		})
	}
}

// TestExportTableIgnored: an export whose table no longer describes its rows
// (Android changed them), or that is not a table this format describes, is
// imported by the ordinary rules, the result says why (PROTOCOL §11.7), and
// the account holds exactly what the same file without its table gives. As
// exported, and after Android played a unit after its episode, the library
// imported holds what Android's own SQL finds in the file: the statistics,
// the periods, the months and the counters. (Elsewhere the ordinary rules'
// documented differences apply: a measured zero is not kept.)
func TestExportTableIgnored(t *testing.T) {
	ctx := context.Background()
	var c exportCase
	for _, list := range loadExportVectors(t) {
		for _, x := range list {
			if x.Name == "measured-zero-with-units" {
				c = x
			}
		}
	}
	if c.Name == "" {
		t.Fatal("no measured-zero-with-units vector")
	}
	m, at, _ := memoryOf(t, c.Input)
	for _, tc := range []struct {
		name, sql, reason string
		android           bool // Android's numbers hold
	}{
		{"applied", "", "", true},
		{"a unit Android played after its episode", "UPDATE FeedMedia SET last_played_time = 4102444800000, position = 60000, " +
			"played_duration = played_duration + 60000 WHERE id = (SELECT MIN(id) FROM ntp_export WHERE role = 'unit')", "rows_changed", true},
		{"a refresh added an item", "INSERT INTO FeedItems (id, title, pubDate, read, feed, item_identifier) VALUES (99, 'New', 1, -1, 1, 'new-guid')",
			"rows_changed", false},
		{"another version", "UPDATE ntp_export SET version = 2 WHERE id = 0", "unsupported_version", false},
		{"a role it does not know", "UPDATE ntp_export SET role = 'other' WHERE id = 1", "invalid", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "export.db")
			if _, err := WriteFile(ctx, m, path, Options{ExportTime: at}); err != nil {
				t.Fatal(err)
			}
			if tc.sql != "" {
				execSQL(t, path, []string{tc.sql})
			}
			e := newEnv(t)
			res := e.importFile(path)
			want := &importer.ExportTableStatus{Status: "applied"}
			if tc.reason != "" {
				want = &importer.ExportTableStatus{Status: "ignored", Reason: tc.reason}
			}
			if res.ExportTable == nil || *res.ExportTable != *want {
				t.Errorf("export table %+v, want %+v", res.ExportTable, want)
			}
			if tc.android {
				checkAndroidNumbers(t, e, path)
			}
			if tc.reason == "" {
				return
			}
			plain := filepath.Join(t.TempDir(), "plain.db")
			copyFile(t, path, plain)
			execSQL(t, plain, []string{"DROP TABLE " + androiddb.ExportTable})
			p := newEnv(t)
			want2 := p.importFile(plain)
			if want2.ExportTable != nil {
				t.Fatalf("without the table: %+v", want2.ExportTable)
			}
			res.ExportTable = nil
			a, _ := json.Marshal(res)
			b, _ := json.Marshal(want2)
			if string(a) != string(b) {
				t.Errorf("result %s, without the table %s", a, b)
			}
			dir := t.TempDir()
			got, again := filepath.Join(dir, "got.db"), filepath.Join(dir, "plain.db")
			gotRoles, againRoles := e.export(got, at), p.export(again, at)
			diffTables(t, "the import of the file", tablesWithout(t, got), tablesWithout(t, again))
			if fmt.Sprint(gotRoles) != fmt.Sprint(againRoles) {
				t.Errorf("roles %v, without the table %v", gotRoles, againRoles)
			}
		})
	}
}

// TestAmbiguousEpisodeWithUnitsNamesItsRow: an export's episode with neither
// GUID nor enclosure (an e0: ID) that has statistics units is reported
// ambiguous by its own (episode) row, as the reference reports it, though its
// unit rows hold lower IDs.
func TestAmbiguousEpisodeWithUnitsNamesItsRow(t *testing.T) {
	ctx := context.Background()
	var c exportCase
	for _, list := range loadExportVectors(t) {
		for _, x := range list {
			if x.Name == "statistics-units" {
				c = x
			}
		}
	}
	m, at, _ := memoryOf(t, c.Input)
	var from string
	for id, r := range m.Episode {
		if u, _ := r["statistics_units"]["units"].([]any); len(u) > 0 && (from == "" || id < from) {
			from = id
		}
	}
	if from == "" {
		t.Fatal("no episode with units")
	}
	const to = "e0:00000000-0000-4000-8000-0000000000a1"
	r := m.Episode[from]
	delete(m.Episode, from)
	identity := map[string]any{}
	for k, v := range r["identity"] {
		identity[k] = v
	}
	identity["occurrence"] = map[string]any{"k": "none", "v": ""}
	r["identity"] = identity
	m.Episode[to] = r
	if cat, ok := m.Catalog[from]; ok {
		delete(m.Catalog, from)
		m.Catalog[to] = cat
	}
	path := filepath.Join(t.TempDir(), "export.db")
	if _, err := WriteFile(ctx, m, path, Options{ExportTime: at}); err != nil {
		t.Fatal(err)
	}
	var ownRow int64
	for _, x := range readTables(t, path)[androiddb.ExportTable] {
		if x["role"] == "episode" && x["e0"] == int64(1) {
			ownRow = x["id"].(int64)
		}
	}
	out := python(t, "-c", "import json,sys; sys.path.insert(0, sys.argv[1]); import import_android as ia; "+
		"r = ia.plan_import(ia.read_library(sys.argv[2]))['result']; "+
		"print(json.dumps({'table': r.get('export_table'), 'ambiguous': [a['source_item_id'] for a in r['ambiguous']]}))", reference, path)
	var want struct {
		Table     *importer.ExportTableStatus `json:"table"`
		Ambiguous []int64                     `json:"ambiguous"`
	}
	if err := json.Unmarshal(out, &want); err != nil {
		t.Fatal(err)
	}
	if statusOf(want.Table) != "applied" || len(want.Ambiguous) != 1 || want.Ambiguous[0] != ownRow {
		t.Fatalf("the reference: table %s, ambiguous %v; want applied, [%d]", statusOf(want.Table), want.Ambiguous, ownRow)
	}
	e := newEnv(t)
	res := e.importFile(path)
	var got []string
	for _, a := range res.Ambiguous {
		got = append(got, fmt.Sprint(a.SourceItemID))
	}
	if statusOf(res.ExportTable) != "applied" || strings.Join(got, ",") != fmt.Sprint(ownRow) {
		t.Errorf("table %s, ambiguous %v; want applied, [%d]", statusOf(res.ExportTable), got, ownRow)
	}
}
