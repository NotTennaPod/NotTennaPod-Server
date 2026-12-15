package export

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"

	_ "modernc.org/sqlite"
)

// The export vectors (contract/vectors/export, contract/reference/
// export_android.py): the Go exporter writes exactly the rows, roles and
// OPML documents the independent reference gives (docs/CONTRACT.md,
// "Export vectors").

type exportCase struct {
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	Expected struct {
		AndroidDB json.RawMessage `json:"android_db"`
		OPML      json.RawMessage `json:"opml"`
	} `json:"expected"`
}

type vectorInput struct {
	Records []struct {
		Entity     string          `json:"entity"`
		ID         string          `json:"id"`
		FieldGroup string          `json:"field_group"`
		Value      json.RawMessage `json:"value"`
		Tombstone  bool            `json:"tombstone"`
	} `json:"records"`
	PodcastRanks map[string]int64 `json:"podcast_ranks"`
	Catalog      []struct {
		EpisodeID string `json:"episode_id"`
		RowID     int64  `json:"rowid"`
		PubDate   int64  `json:"pub_date"`
	} `json:"catalog"`
	Secrets          map[string]map[string]any `json:"secrets"`
	ExportTime       int64                     `json:"export_time"`
	UTCOffsetMinutes *int                      `json:"utc_offset_minutes"`
}

// memoryOf is a vector input as a Memory source.
func memoryOf(t testing.TB, raw json.RawMessage) (*Memory, int64, int) {
	t.Helper()
	var in vectorInput
	if err := json.Unmarshal(raw, &in); err != nil {
		t.Fatal(err)
	}
	m := &Memory{Podcast: map[string]Records{}, Episode: map[string]Records{}, Ranks: in.PodcastRanks, Catalog: map[string]Catalog{},
		Secrets: map[string]Secret{}}
	for _, r := range in.Records {
		if r.Tombstone {
			continue
		}
		v, err := contract.DecodeJSON(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		target := m.Podcast
		if r.Entity == "episode" {
			target = m.Episode
		} else if r.Entity != "podcast" {
			continue
		}
		if target[r.ID] == nil {
			target[r.ID] = Records{}
		}
		target[r.ID][r.FieldGroup], _ = v.(map[string]any)
	}
	for _, c := range in.Catalog {
		m.Catalog[c.EpisodeID] = Catalog{PubDate: c.PubDate, Order: c.RowID}
	}
	for id, s := range in.Secrets {
		m.Secrets[id] = Secret{Username: strPtr(s["username"]), Password: strPtr(s["password"])}
	}
	off := 0
	if in.UTCOffsetMinutes != nil {
		off = *in.UTCOffsetMinutes
	}
	return m, in.ExportTime, off
}

func loadExportVectors(t testing.TB) map[string][]exportCase {
	t.Helper()
	files, err := filepath.Glob("../../contract/vectors/export/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no export vectors (%v)", err)
	}
	out := map[string][]exportCase{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var suite struct {
			Suite string       `json:"suite"`
			Cases []exportCase `json:"cases"`
		}
		if err := json.Unmarshal(data, &suite); err != nil {
			t.Fatal(err)
		}
		if suite.Suite != "export_android" {
			t.Fatalf("%s: suite %q", f, suite.Suite)
		}
		out[strings.TrimSuffix(filepath.Base(f), ".json")] = suite.Cases
	}
	return out
}

func TestExportVectors(t *testing.T) {
	ctx := context.Background()
	cases := 0
	for file, list := range loadExportVectors(t) {
		for _, c := range list {
			cases++
			t.Run(file+"/"+c.Name, func(t *testing.T) {
				m, at, off := memoryOf(t, c.Input)
				checkDatabaseVector(t, ctx, m, at, off, c.Expected.AndroidDB)
				checkOPMLVector(t, ctx, m, at, off, c.Expected.OPML)
			})
		}
	}
	if cases < 20 {
		t.Fatalf("only %d export cases", cases)
	}
}

func checkDatabaseVector(t *testing.T, ctx context.Context, m *Memory, at int64, off int, raw json.RawMessage) {
	var want struct {
		Error       string                       `json:"error"`
		FileName    string                       `json:"file_name"`
		UserVersion int64                        `json:"user_version"`
		Tables      map[string][]json.RawMessage `json:"tables"`
		Roles       []Role                       `json:"roles"`
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "export.db")
	var roles []Role
	// Small pages, so that paging is exercised on every case.
	_, err := WriteFile(ctx, m, path, Options{ExportTime: at, PageEpisodes: 2, PageBytes: 1, Roles: func(r Role) { roles = append(roles, r) }})
	if want.Error != "" {
		var e *Error
		if !asError(err, &e) || e.Reason != want.Error {
			t.Fatalf("database export: %v, want the failure %s", err, want.Error)
		}
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Errorf("a failed export left its file")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := FileName(KindDatabase, at, off); got != want.FileName {
		t.Errorf("file name %s, want %s", got, want.FileName)
	}
	got := readTables(t, path)
	for table, rows := range want.Tables {
		g := got[table]
		if len(g) != len(rows) {
			t.Errorf("%s: %d rows, want %d", table, len(g), len(rows))
			continue
		}
		for i, wr := range rows {
			var w map[string]any
			dec := json.NewDecoder(bytes.NewReader(wr))
			dec.UseNumber()
			if err := dec.Decode(&w); err != nil {
				t.Fatal(err)
			}
			if len(w) != len(g[i]) {
				t.Errorf("%s row %d: columns %v, want %v", table, i, keys(g[i]), keys(w))
			}
			for col, wv := range w {
				if gv, ok := g[i][col]; !ok || !sameValue(gv, wv) {
					t.Errorf("%s row %d (id %v) %s: %#v, want %#v", table, i, g[i]["id"], col, gv, wv)
				}
			}
		}
	}
	for table := range got {
		if _, ok := want.Tables[table]; !ok {
			t.Errorf("unexpected table %s", table)
		}
	}
	sort.Slice(roles, func(i, j int) bool { return roles[i].ID < roles[j].ID })
	if a, b := fmt.Sprint(roles), fmt.Sprint(want.Roles); a != b {
		t.Errorf("roles %s, want %s", a, b)
	}
	checkFile(t, path, true)
}

func asError(err error, target **Error) bool {
	e, ok := err.(*Error)
	if ok {
		*target = e
	}
	return ok
}

func keys(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// sameValue compares a column read from the file with the vector's value:
// integers and text exactly, the REAL column numerically.
func sameValue(got, want any) bool {
	switch w := want.(type) {
	case nil:
		return got == nil
	case string:
		s, ok := got.(string)
		return ok && s == w
	case json.Number:
		switch g := got.(type) {
		case int64:
			return fmt.Sprint(g) == w.String()
		case float64:
			f, err := w.Float64()
			return err == nil && f == g
		}
	}
	return false
}

// readTables reads every table of a file as rows of column → value, in id
// order (android_metadata as stored).
func readTables(t testing.TB, path string) map[string][]map[string]any {
	t.Helper()
	db, err := sql.Open("sqlite", path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	out := map[string][]map[string]any{}
	names, err := db.Query("SELECT name FROM sqlite_master WHERE type = 'table' AND name != 'sqlite_sequence'")
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for names.Next() {
		var n string
		names.Scan(&n)
		tables = append(tables, n)
	}
	names.Close()
	for _, table := range tables {
		order := " ORDER BY id"
		if table == "android_metadata" {
			order = ""
		}
		rows, err := db.Query("SELECT * FROM " + table + order)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		list := []map[string]any{}
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			r := map[string]any{}
			for i, c := range cols {
				if b, ok := vals[i].([]byte); ok {
					vals[i] = string(b)
				}
				r[c] = vals[i]
			}
			list = append(list, r)
		}
		rows.Close()
		out[table] = list
	}
	return out
}

// checkFile checks the file's properties: the 3.12.1 DDL (and the export
// table's), page size 4096, UTF-8, journal_mode DELETE, user_version 3110000.
func checkFile(t testing.TB, path string, exportTable bool) {
	t.Helper()
	db, err := sql.Open("sqlite", path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var ddl []string
	rows, err := db.Query("SELECT sql FROM sqlite_master WHERE name != 'sqlite_sequence' ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		rows.Scan(&s)
		ddl = append(ddl, s)
	}
	rows.Close()
	want := append([]string{}, androiddb.Schema...)
	if exportTable {
		want = append(want, androiddb.ExportTableDDL)
	}
	if strings.Join(ddl, "\n") != strings.Join(want, "\n") {
		t.Errorf("DDL:\n%s\nwant:\n%s", strings.Join(ddl, "\n"), strings.Join(want, "\n"))
	}
	for pragma, want := range map[string]string{"page_size": "4096", "encoding": "UTF-8", "journal_mode": "delete",
		"user_version": "3110000"} {
		var v string
		if err := db.QueryRow("PRAGMA " + pragma).Scan(&v); err != nil {
			t.Fatal(err)
		}
		if v != want {
			t.Errorf("%s %s, want %s", pragma, v, want)
		}
	}
	for _, suffix := range []string{"-journal", "-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); err == nil {
			t.Errorf("a %s file is left beside the export", suffix)
		}
	}
}

func checkOPMLVector(t *testing.T, ctx context.Context, m *Memory, at int64, off int, raw json.RawMessage) {
	var want struct {
		Error    string `json:"error"`
		FileName string `json:"file_name"`
		Document string `json:"document"`
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	doc, err := OPML(ctx, m, at, off)
	if want.Error != "" {
		var e *Error
		if !asError(err, &e) || e.Reason != want.Error {
			t.Fatalf("OPML: %v, want the failure %s", err, want.Error)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if string(doc) != want.Document {
		t.Errorf("OPML:\n%s\nwant:\n%s", doc, want.Document)
	}
	if got := FileName(KindOPML, at, off); got != want.FileName {
		t.Errorf("file name %s, want %s", got, want.FileName)
	}
}

// TestSchemaMatchesAndroid: the writer's DDL is the one AntennaPod 3.12.1
// itself made (a library it wrote on the emulator), its tables in order.
func TestSchemaMatchesAndroid(t *testing.T) {
	db, err := sql.Open("sqlite", "../importer/androiddb/testdata/android-3.12.1/first-journey-downloaded.db?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT sql FROM sqlite_master WHERE name != 'sqlite_sequence' ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var s string
		rows.Scan(&s)
		got = append(got, s)
	}
	rows.Close()
	if strings.Join(got, "\n") != strings.Join(androiddb.Schema, "\n") {
		t.Errorf("Android's DDL:\n%s\nthe writer's:\n%s", strings.Join(got, "\n"), strings.Join(androiddb.Schema, "\n"))
	}
	var page int
	db.QueryRow("PRAGMA page_size").Scan(&page)
	if page != 4096 {
		t.Errorf("Android's page size %d", page)
	}
}

// TestClamp32 pins the bounds.
func TestClamp32(t *testing.T) {
	for in, want := range map[int64]int64{math.MaxInt32 + 1: math.MaxInt32, math.MinInt32 - 1: math.MinInt32, 5: 5} {
		if got := Clamp32(in); got != want {
			t.Errorf("Clamp32(%d) = %d", in, got)
		}
	}
}
