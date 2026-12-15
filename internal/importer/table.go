package importer

import (
	"math"
	"slices"
	"sort"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/ops"
)

// A NotTennaPod export's table (PROTOCOL §11.7, "The export table"): a file
// that carries one which still describes its rows exactly is imported as that
// export's library (§11.5); otherwise the file is imported by the ordinary
// rules, and the result says why.

// ExportTableStatus is the import result's export_table.
type ExportTableStatus struct {
	Status string `json:"status"`           // applied or ignored
	Reason string `json:"reason,omitempty"` // unsupported_version, invalid or rows_changed
}

// Reasons a table is ignored.
const (
	TableUnsupported = "unsupported_version"
	TableInvalid     = "invalid"
	TableRowsChanged = "rows_changed"
)

// tableRow is one verified row of the table.
type tableRow struct {
	id      int64
	unit    bool
	episode int64 // a unit's episode row
	feed    int64
	values  map[string]any
}

// episodeKinds are the kinds an episode row's k may hold.
var episodeKinds = []string{contract.KindRSSGUID, contract.KindAtomID, contract.KindGUIDAndEnclosure, contract.KindEnclosure, "none"}

// episodeColumns are an episode row's columns that describe the server's
// episode; a unit row holds none.
var episodeColumns = []string{"e0", "k", "v", "guid", "enclosure_url", "title", "publication_time", "never_dated", "media",
	"media_duration", "measured_duration"}

func isInt(v any) bool  { _, ok := v.(int64); return ok }
func isText(v any) bool { _, ok := v.(string); return ok }

func intOrNull(v any) bool  { return v == nil || isInt(v) }
func textOrNull(v any) bool { return v == nil || isText(v) }

// same: equal values of the same SQLite storage class (NULL equals NULL).
func same(a, b any) bool {
	switch x := a.(type) {
	case nil:
		return b == nil
	case int64:
		y, ok := b.(int64)
		return ok && x == y
	case float64:
		y, ok := b.(float64)
		return ok && x == y
	case string:
		y, ok := b.(string)
		return ok && x == y
	case []byte:
		y, ok := b.([]byte)
		return ok && string(x) == string(y)
	}
	return false
}

func zeroOrOne(v any) bool { n, ok := v.(int64); return ok && (n == 0 || n == 1) }

// verifyExportTable checks a file's export table (PROTOCOL §11.7): the
// verified rows by FeedItems.id, or nil with the reason it is ignored. The
// status is nil for a file without the table.
func verifyExportTable(x *androiddb.ExportData) (map[int64]*tableRow, *ExportTableStatus) {
	if x == nil {
		return nil, nil
	}
	ignored := func(reason string) (map[int64]*tableRow, *ExportTableStatus) {
		return nil, &ExportTableStatus{Status: "ignored", Reason: reason}
	}
	want := slices.Sorted(slices.Values(androiddb.Columns[androiddb.ExportTable]))
	if x.Err != "" || !slices.Equal(slices.Sorted(slices.Values(x.Columns)), want) {
		return ignored(TableInvalid)
	}
	rows := map[int64]map[string]any{}
	for _, r := range x.Rows {
		id, ok := r["id"].(int64)
		if !ok {
			return ignored(TableInvalid)
		}
		if _, dup := rows[id]; dup {
			return ignored(TableInvalid)
		}
		rows[id] = r
	}
	head, ok := rows[0]
	if !ok || head["role"] != "format" || !isInt(head["version"]) {
		return ignored(TableInvalid)
	}
	for c, v := range head {
		if c != "id" && c != "role" && c != "version" && v != nil {
			return ignored(TableInvalid)
		}
	}
	delete(rows, 0)
	if head["version"] != int64(androiddb.ExportTableVersion) {
		return ignored(TableUnsupported)
	}
	out := map[int64]*tableRow{}
	for id, r := range rows {
		if r["version"] != nil {
			return ignored(TableInvalid)
		}
		if !isInt(r["feed"]) || !textOrNull(r["feed_url"]) || !intOrNull(r["pub_date"]) || !intOrNull(r["media_id"]) ||
			!textOrNull(r["download_url"]) || !intOrNull(r["filesize"]) || !textOrNull(r["mime_type"]) || !intOrNull(r["duration"]) {
			return ignored(TableInvalid)
		}
		t := &tableRow{id: id, feed: r["feed"].(int64), values: r}
		switch r["role"] {
		case "unit":
			for _, c := range episodeColumns {
				if r[c] != nil {
					return ignored(TableInvalid)
				}
			}
			ep, ok := r["episode"].(int64)
			if !ok || r["media_id"] == nil {
				return ignored(TableInvalid)
			}
			t.unit, t.episode = true, ep
		case "episode":
			k, kok := r["k"].(string)
			v, vok := r["v"].(string)
			if r["episode"] != nil || !zeroOrOne(r["e0"]) || !kok || !slices.Contains(episodeKinds, k) || !vok {
				return ignored(TableInvalid)
			}
			if r["e0"] == int64(0) && (k == "none" || v == "") {
				return ignored(TableInvalid) // an ID derived from (k, v)
			}
			if !textOrNull(r["guid"]) || !textOrNull(r["enclosure_url"]) || !textOrNull(r["title"]) ||
				!intOrNull(r["publication_time"]) || !zeroOrOne(r["never_dated"]) || !zeroOrOne(r["media"]) ||
				!intOrNull(r["media_duration"]) || !intOrNull(r["measured_duration"]) {
				return ignored(TableInvalid)
			}
			if r["media"] == int64(0) && r["media_duration"] != nil {
				return ignored(TableInvalid)
			}
		default:
			return ignored(TableInvalid)
		}
		out[id] = t
	}
	for _, t := range out {
		if t.unit {
			e := out[t.episode]
			if e == nil || e.unit || e.feed != t.feed {
				return ignored(TableInvalid)
			}
		}
	}
	// The rows it describes: exactly the file's items, each with its feed (and
	// that feed's address), date and media row.
	if len(out) != len(x.Items) {
		return ignored(TableRowsChanged)
	}
	for id := range x.Items {
		if out[id] == nil {
			return ignored(TableRowsChanged)
		}
	}
	var tableMedia []int64
	for _, t := range out {
		if m, ok := t.values["media_id"].(int64); ok {
			tableMedia = append(tableMedia, m)
		}
	}
	slices.Sort(tableMedia)
	if !slices.Equal(slices.Sorted(slices.Values(x.MediaIDs)), tableMedia) {
		return ignored(TableRowsChanged)
	}
	for id, t := range out {
		r, it := t.values, x.Items[id]
		feedURL := any(nil)
		if f, ok := it.Feed.(int64); ok {
			feedURL = x.FeedURLs[f]
		}
		if !same(r["feed"], it.Feed) || !same(r["feed_url"], feedURL) || !same(r["pub_date"], it.PubDate) {
			return ignored(TableRowsChanged)
		}
		m, hasMedia := x.Media[id]
		if hasMedia {
			if !same(r["media_id"], m.ID) || !same(r["download_url"], m.DownloadURL) || !same(r["filesize"], m.Filesize) ||
				!same(r["mime_type"], m.MimeType) || !same(r["duration"], m.Duration) {
				return ignored(TableRowsChanged)
			}
		} else if r["media_id"] != nil || r["download_url"] != nil || r["filesize"] != nil || r["mime_type"] != nil || r["duration"] != nil {
			return ignored(TableRowsChanged)
		}
		e := t
		if t.unit {
			e = out[t.episode]
		}
		var guid any
		if g, ok := e.values["guid"].(string); ok && g != "" {
			guid = g
		}
		if !same(it.ItemIdentifier, guid) {
			return ignored(TableRowsChanged)
		}
		if t.unit {
			continue
		}
		if r["media"] == int64(1) && !hasMedia {
			return ignored(TableRowsChanged)
		}
		if hasMedia {
			// The episode's own row holds what §11.7 writes from these values.
			effective := int64(0)
			if n, ok := r["measured_duration"].(int64); ok {
				effective = n
			} else if n, ok := r["media_duration"].(int64); ok {
				effective = n
			}
			if r["duration"] != max(math.MinInt32, min(math.MaxInt32, effective)) {
				return ignored(TableRowsChanged)
			}
			if r["media"] == int64(1) {
				if u, _ := r["download_url"].(string); u == "" {
					return ignored(TableRowsChanged)
				}
			} else {
				var enclosure any
				if u, ok := r["enclosure_url"].(string); ok && u != "" {
					enclosure = u
				}
				if !same(r["download_url"], enclosure) || r["filesize"] != int64(0) || r["mime_type"] != nil {
					return ignored(TableRowsChanged)
				}
			}
		}
	}
	// What the table's episodes assume of the rows' state: each episode row
	// is still its episode's state row (a unit Android played later would be
	// the import's), and a unit row holds no chapters.
	members := map[int64][]int64{}
	for id, t := range out {
		e := id
		if t.unit {
			e = t.episode
		}
		members[e] = append(members[e], id)
	}
	for e, ids := range members {
		state, best := int64(0), int64(0)
		for i, id := range ids {
			lpt := x.Media[id].LastPlayedTime // no media row: 0
			if i == 0 || lpt > best || (lpt == best && id > state) {
				state, best = id, lpt
			}
		}
		if state != e {
			return ignored(TableRowsChanged)
		}
	}
	for id, t := range out {
		if t.unit && (x.Items[id].HasSimpleChapters > 0 || x.Chaptered[id]) {
			return ignored(TableRowsChanged)
		}
	}
	return out, &ExportTableStatus{Status: "applied"}
}

// tableEpisode is what an applied table gives an episode row (PROTOCOL §11.5).
func tableEpisode(t *tableRow) *ops.ImportTableEpisode {
	r := t.values
	occ := map[string]any{"k": r["k"], "v": r["v"]}
	for _, k := range []string{"guid", "enclosure_url", "title", "publication_time"} {
		if r[k] != nil {
			occ[k] = r[k]
		}
	}
	x := &ops.ImportTableEpisode{Occurrence: occ, E0: r["e0"] == int64(1), NeverDated: r["never_dated"] == int64(1),
		Media: r["media"] == int64(1)}
	if n, ok := r["media_duration"].(int64); ok {
		x.MediaDuration = &n
	}
	if n, ok := r["measured_duration"].(int64); ok {
		x.Measured = &n
	}
	if n, ok := r["pub_date"].(int64); ok {
		x.RowDate = n
	}
	return x
}

// tableDuplicates reports a podcast two of whose table episodes derive one
// ID (the same k and v without e0): the table is then invalid.
func tableDuplicates(table map[int64]*tableRow, feeds []androiddb.Feed) bool {
	seen := map[[2]string]bool{}
	ids := []int64{}
	for _, f := range feeds {
		for _, e := range f.Episodes {
			ids = append(ids, e.ID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		t := table[id]
		if t == nil || t.unit || t.values["e0"] != int64(0) {
			continue
		}
		k := [2]string{t.values["k"].(string), t.values["v"].(string)}
		if seen[k] {
			return true
		}
		seen[k] = true
	}
	return false
}
