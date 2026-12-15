// Package export writes an account's library as an Android AntennaPod
// 3.12.1 database backup or as OPML (PROTOCOL §11.7). Map is the pure
// records → rows mapping, one podcast or one episode at a time; Source is
// what the export reads (the store's one read snapshot, or a vector's
// records); WriteDatabase and OPML drive them. It follows the independent
// reference contract/reference/export_android.py rule for rule.
package export

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
)

// Error is an export that fails (PROTOCOL §11.7's failure reasons); nothing
// is published.
type Error struct {
	Reason string
	Detail string
}

func (e *Error) Error() string {
	if e.Detail == "" {
		return "export: " + e.Reason
	}
	return "export: " + e.Reason + ": " + e.Detail
}

// Failure reasons.
const (
	ReasonCredentials   = "credentials_unavailable"
	ReasonUnitAfter     = "unit_after_episode"
	ReasonXMLCharacter  = "invalid_xml_character"
	ReasonMissingSource = "missing_source"
	ReasonInternal      = "internal"
)

func fail(reason, format string, args ...any) error {
	return &Error{Reason: reason, Detail: fmt.Sprintf(format, args...)}
}

// Records are one entity's live records, decoded, by field group.
type Records map[string]map[string]any

// DecodeRaw decodes record values (canonical JSON, as the store holds them)
// by field group. Each value is decoded once, straight from its bytes; its
// numbers, integers within ±(2^53−1) as the contract has them, decode
// exactly as float64.
func DecodeRaw(raw map[string][]byte) (Records, error) {
	out := make(Records, len(raw))
	for g, v := range raw {
		var m map[string]any
		if err := json.Unmarshal(v, &m); err != nil {
			return nil, fmt.Errorf("export: record %s: %w", g, err)
		}
		if m == nil {
			return nil, fmt.Errorf("export: record %s is not an object", g)
		}
		out[g] = m
	}
	return out, nil
}

// DecodeRecords decodes raw canonical JSON record values by field group.
func DecodeRecords(raw map[string]string) (Records, error) {
	out := make(Records, len(raw))
	for g, v := range raw {
		x, err := contract.DecodeJSON([]byte(v))
		if err != nil {
			return nil, fmt.Errorf("export: record %s: %w", g, err)
		}
		m, ok := x.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("export: record %s is not an object", g)
		}
		out[g] = m
	}
	return out, nil
}

func (r Records) member(group, name string) any {
	if g := r[group]; g != nil {
		return g[name]
	}
	return nil
}

// ---- value helpers (the reference's _int, _str, _decimal, clamp32)

// intOf is a JSON integer, else not ok (booleans are not integers).
func intOf(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		// encoding/json's number: the contract's integers are exact in it.
		if n == math.Trunc(n) && math.Abs(n) <= 1<<53 {
			return int64(n), true
		}
	}
	return 0, false
}

func intOr0(v any) int64 {
	n, _ := intOf(v)
	return n
}

func intPtr(v any) *int64 {
	if n, ok := intOf(v); ok {
		return &n
	}
	return nil
}

func strPtr(v any) *string {
	if s, ok := v.(string); ok {
		return &s
	}
	return nil
}

func nonEmpty(v any) *string {
	if s, ok := v.(string); ok && s != "" {
		return &s
	}
	return nil
}

func object(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// Clamp32 clamps to Android's 32-bit FeedMedia columns.
func Clamp32(n int64) int64 {
	return max(math.MinInt32, min(math.MaxInt32, n))
}

// decimal is a decimal string as an integer; anything else counts as 0.
func decimal(v any) int64 {
	s, ok := v.(string)
	if !ok || !isDecimal(s) {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func isDecimal(s string) bool {
	d := strings.TrimPrefix(s, "-")
	if d == "" {
		return false
	}
	for i := 0; i < len(d); i++ {
		if d[i] < '0' || d[i] > '9' {
			return false
		}
	}
	return true
}

func i64(n int64) *int64 { return &n }

func flag(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// ---- podcasts

// Shown subscription states (the read API's podcasts).
var stateCodes = map[string]int64{"subscribed": 0, "not_subscribed": 1, "archived": 2}
var actionCodes = map[string]int64{"global": 0, "inbox": 1, "nothing": 2, "queue": 3}

// Podcast is one podcast as the export reads it.
type Podcast struct {
	ID      string
	Rank    int64 // its creating node's causal rank; -1 without one
	Records Records
}

// Shown reports whether the podcast is exported (subscribed, archived or
// not_subscribed).
func (p Podcast) Shown() bool {
	s, _ := p.Records.member("subscription", "state").(string)
	_, ok := stateCodes[s]
	return ok
}

// Secret is an unsealed feed credential.
type Secret struct{ Username, Password *string }

// ShownPodcasts are the exported podcasts in (creation rank, ID) order:
// Feeds.id 1…P.
func ShownPodcasts(all []Podcast) []Podcast {
	var out []Podcast
	for _, p := range all {
		if p.Shown() {
			out = append(out, p)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Rank != out[j].Rank {
			return out[i].Rank < out[j].Rank
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// FundingLink is Android's FeedFunding.getPaymentLinksAsString.
func FundingLink(v any) *string {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil
	}
	parts := make([]string, len(list))
	for i, x := range list {
		f := object(x)
		u, c := "null", "null"
		if s := strPtr(f["url"]); s != nil {
			u = *s
		}
		if s := strPtr(f["content"]); s != nil {
			c = *s
		}
		parts[i] = u + "\x1f" + c
	}
	s := strings.Join(parts, "\x1e")
	return &s
}

// MapFeed is a podcast's Feeds row. secret is the unsealed secret its
// credentials record names (nil: it does not open, or there is none).
func MapFeed(p Podcast, feedID int64, secret *Secret, exportTime int64) (androiddb.FeedRow, error) {
	meta := p.Records["metadata"]
	status := p.Records["refresh_status"]
	policy := p.Records["policy"]
	row := androiddb.FeedRow{ID: feedID, Title: strPtr(meta["title"]), DownloadURL: strPtr(p.Records.member("identity", "refresh_url")),
		Downloaded: exportTime, Link: strPtr(meta["link"]), Description: strPtr(meta["description"]),
		PaymentLink: FundingLink(meta["funding"]), Language: strPtr(meta["language"]), Author: strPtr(meta["author"]),
		ImageURL: strPtr(meta["image_url"]), Type: strPtr(meta["type"]), AutoDownload: 1, IncludeFilter: new(string),
		ExcludeFilter: new(string), MinimalDurationFilter: -1, KeepUpdated: 1, NextPageLink: strPtr(meta["next_page_url"]),
		Hide: new(string), FeedPlaybackSpeed: -1, FeedSkipSilence: 1, Tags: ptr("#root")}
	if _, has := p.Records["credentials"]; has {
		if secret == nil {
			return row, fail(ReasonCredentials, "the credentials of a podcast cannot be read")
		}
		row.Username, row.Password = secret.Username, secret.Password
	}
	if n, ok := intOf(status["last_attempt"]); ok {
		row.Downloaded = n
	}
	if keep, ok := policy["keep_updated"].(bool); ok && !keep {
		row.KeepUpdated = 0
	}
	if paged, _ := meta["paged"].(bool); paged {
		row.IsPaged = 1
	}
	if status != nil && status["error"] != nil {
		row.LastUpdateFailed = 1
	}
	state, _ := p.Records.member("subscription", "state").(string)
	row.State = stateCodes[state]
	action, _ := policy["new_episodes_action"].(string)
	row.NewEpisodesAction = actionCodes[action]
	return row, nil
}

func ptr(s string) *string { return &s }

// ---- episodes

// Catalog is an episode's catalog item: its effective publication date and
// insertion order.
type Catalog struct{ PubDate, Order int64 }

// Episode is one stored episode as the export reads it: its records
// decoded, or still raw (Raw, decoded just before it is mapped).
type Episode struct {
	ID      string
	Records Records
	Raw     map[string][]byte
	Catalog *Catalog // nil: not in the catalog (a listening placeholder)
}

// decoded is the episode with its records decoded.
func (e Episode) decoded() (Episode, error) {
	if e.Records != nil || e.Raw == nil {
		return e, nil
	}
	recs, err := DecodeRaw(e.Raw)
	if err != nil {
		return e, err
	}
	e.Records, e.Raw = recs, nil
	return e, nil
}

type media struct {
	url      string
	size     int64
	mimeType *string
	duration *int64
}

// derived is an episode's values (PROTOCOL §11.7).
type derived struct {
	id, podcastID string
	occurrence    map[string]any
	meta          map[string]any // nil without a metadata record
	media         *media
	address       *string
	title         *string
	pubDate       int64
	neverDated    bool
	guid          *string
	read          int64
	position      int64
	playedMS      int64
	lastPlayed    int64
	history       *int64
	measured      int64
	hasMeasured   bool
	units         []map[string]any
	favorite      bool
	queueKey      *contract.QueueKey
	queueKeyText  string
}

func derive(e Episode) derived {
	r := e.Records
	identity := r["identity"]
	d := derived{id: e.ID}
	d.podcastID, _ = identity["podcast_id"].(string)
	d.occurrence = object(identity["occurrence"])
	if d.occurrence == nil {
		d.occurrence = map[string]any{}
	}
	occ := d.occurrence
	if m, has := r["metadata"]; has {
		d.meta = m
	}
	if d.meta != nil {
		if m := object(d.meta["media"]); m != nil {
			if u, ok := m["url"].(string); ok && u != "" {
				d.media = &media{url: u, size: decimal(m["size"]), mimeType: strPtr(m["mime_type"]), duration: intPtr(m["duration"])}
			}
		}
	}
	enclosure := nonEmpty(occ["enclosure_url"])
	if d.meta == nil && enclosure != nil {
		d.media = &media{url: *enclosure}
	}
	d.address = enclosure
	if d.media != nil {
		d.address = &d.media.url
	}
	if d.meta != nil {
		d.title = strPtr(d.meta["title"])
	} else {
		d.title = strPtr(occ["title"])
	}
	var pub *int64
	if d.meta != nil {
		pub = intPtr(d.meta["pub_date"])
	}
	if pub == nil && e.Catalog != nil {
		pub = i64(e.Catalog.PubDate)
		d.neverDated = true
	}
	if pub == nil {
		pub = intPtr(occ["publication_time"])
	}
	if pub != nil {
		d.pubDate = *pub
	}
	d.guid = nonEmpty(occ["guid"])
	switch r.member("play_state", "play_state") {
	case "new":
		d.read = -1
	case "played":
		d.read = 1
	}
	d.position = intOr0(r.member("position", "position"))
	d.playedMS = intOr0(r.member("played_time", "played_ms"))
	d.lastPlayed = intOr0(r.member("last_played", "time"))
	d.history = intPtr(r.member("history", "time"))
	if m, has := r["measured_duration"]; has {
		d.hasMeasured = true
		d.measured = intOr0(m["duration_ms"])
	}
	if list, ok := r.member("statistics_units", "units").([]any); ok {
		for _, x := range list {
			if u := object(x); u != nil {
				d.units = append(d.units, u)
			}
		}
		sort.SliceStable(d.units, func(i, j int) bool {
			a, _ := d.units[i]["id"].(string)
			b, _ := d.units[j]["id"].(string)
			return a < b
		})
	}
	d.favorite = r.member("favorite", "on") == true
	if r.member("queue_membership", "in_queue") == true {
		if s, ok := r.member("queue_position", "key").(string); ok {
			if k, err := contract.ParseQueueKey(s); err == nil {
				d.queueKey, d.queueKeyText = &k, s
			}
		}
	}
	return d
}

// duration is R-duration: the measured duration whenever its record exists
// (zero included), else the media's, else 0; clamped.
func (d derived) duration() int64 {
	switch {
	case d.hasMeasured:
		return Clamp32(d.measured)
	case d.media != nil && d.media.duration != nil:
		return Clamp32(*d.media.duration)
	}
	return 0
}

// hasMediaRow is R-media: media, or retained listening state.
func (d derived) hasMediaRow() bool {
	return d.media != nil || d.position > 0 || d.playedMS > 0 || d.lastPlayed > 0 || d.history != nil || d.hasMeasured ||
		len(d.units) > 0
}

// UnitCount is how many statistics units an episode's rows hold (the
// objects its statistics_units record lists).
func UnitCount(e Episode) int {
	n := 0
	if list, ok := e.Records.member("statistics_units", "units").([]any); ok {
		for _, x := range list {
			if object(x) != nil {
				n++
			}
		}
	}
	return n
}

// Unit is one statistics unit's rows.
type Unit struct {
	Item   androiddb.ItemRow
	Media  androiddb.MediaRow
	Export androiddb.ExportRow
}

// Rows are one episode's rows: its units' first, then its own.
type Rows struct {
	Units      []Unit
	Item       androiddb.ItemRow
	Media      *androiddb.MediaRow
	Chapters   []androiddb.ChapterRow
	Export     androiddb.ExportRow
	NeverDated bool
	Favorite   bool
	QueueKey   *contract.QueueKey // queued with a valid key
	PodcastID  string
}

// MapEpisode is an episode's rows. Its units take the IDs firstUnit…
// in unit-ID order and its own row the next one; its chapters take
// firstChapter…. feedURL is its Feeds row's download_url.
func MapEpisode(e Episode, feedID int64, feedURL *string, firstUnit, firstChapter int64) (Rows, error) {
	d := derive(e)
	itemID := firstUnit + int64(len(d.units))
	out := Rows{NeverDated: d.neverDated, Favorite: d.favorite, QueueKey: d.queueKey, PodcastID: d.podcastID}
	for i, u := range d.units {
		uid := firstUnit + int64(i)
		if intOr0(u["last_played"]) > d.lastPlayed {
			// The unit would become the state row on a re-import.
			return out, fail(ReasonUnitAfter, "episode %s: a statistics unit was played after its episode", e.ID)
		}
		item := itemRow(d, uid, feedID)
		item.Read = 0
		if u["played"] == true {
			item.Read = 1
		}
		item.HasSimpleChapters, item.AutoDownload = 0, 0
		m := androiddb.MediaRow{ID: uid, Duration: Clamp32(intOr0(u["duration_ms"])), DownloadURL: d.address,
			Position: Clamp32(intOr0(u["position"])), PlaybackCompletionDate: intOr0(u["history"]), FeedItem: uid,
			PlayedDuration: Clamp32(intOr0(u["played_ms"])), LastPlayedTime: intOr0(u["last_played"])}
		if d.media != nil {
			m.Filesize, m.MimeType = d.media.size, d.media.mimeType
		}
		x := tableRow(item, &m, "unit", feedURL)
		x.Episode = i64(itemID)
		out.Units = append(out.Units, Unit{Item: item, Media: m, Export: x})
	}
	out.Item = itemRow(d, itemID, feedID)
	if d.hasMediaRow() {
		m := androiddb.MediaRow{ID: itemID, Duration: d.duration(), DownloadURL: d.address, Position: Clamp32(d.position),
			FeedItem: itemID, PlayedDuration: Clamp32(d.playedMS), LastPlayedTime: d.lastPlayed}
		if d.media != nil {
			m.Filesize, m.MimeType = d.media.size, d.media.mimeType
		}
		if d.history != nil {
			m.PlaybackCompletionDate = *d.history
		}
		out.Media = &m
	}
	x := tableRow(out.Item, out.Media, "episode", feedURL)
	occ := d.occurrence
	x.E0 = i64(flag(strings.HasPrefix(e.ID, "e0:")))
	x.K, x.V, x.GUID = strPtr(occ["k"]), strPtr(occ["v"]), strPtr(occ["guid"])
	x.EnclosureURL, x.Title, x.PublicationTime = strPtr(occ["enclosure_url"]), strPtr(occ["title"]), intPtr(occ["publication_time"])
	x.NeverDated, x.MediaFlag = i64(flag(d.neverDated)), i64(flag(d.media != nil))
	if d.media != nil {
		x.MediaDuration = d.media.duration
	}
	if d.hasMeasured {
		x.Measured = i64(d.measured)
	}
	out.Export = x
	if d.meta != nil {
		if list, ok := d.meta["chapters"].([]any); ok {
			for i, c := range list {
				ch := object(c)
				out.Chapters = append(out.Chapters, androiddb.ChapterRow{ID: firstChapter + int64(i), Title: strPtr(ch["title"]),
					Start: chapterStart(ch["start"]), FeedItem: itemID, Link: strPtr(ch["link"]), ImageURL: strPtr(ch["image_url"])})
			}
		}
	}
	return out, nil
}

func itemRow(d derived, id, feedID int64) androiddb.ItemRow {
	meta := d.meta
	row := androiddb.ItemRow{ID: id, Title: d.title, PubDate: d.pubDate, Read: d.read, Link: strPtr(meta["link"]),
		Description: strPtr(meta["description"]), PaymentLink: strPtr(meta["payment_link"]), Feed: feedID,
		ItemIdentifier: d.guid, ImageURL: strPtr(meta["image_url"]), AutoDownload: 1, ChapterURL: strPtr(meta["chapter_url"]),
		SocialInteractURL: strPtr(meta["social_interact_url"])}
	if _, ok := meta["chapters"].([]any); ok {
		row.HasSimpleChapters = 1
	}
	if u := nonEmpty(meta["transcript_url"]); u != nil {
		row.TranscriptURL, row.TranscriptType = u, strPtr(meta["transcript_type"])
	}
	return row
}

func tableRow(item androiddb.ItemRow, m *androiddb.MediaRow, role string, feedURL *string) androiddb.ExportRow {
	x := androiddb.ExportRow{ID: item.ID, Role: role, Feed: i64(item.Feed), FeedURL: feedURL, PubDate: i64(item.PubDate)}
	if m != nil {
		x.MediaID, x.DownloadURL, x.Filesize, x.MimeType, x.Duration = i64(m.ID), m.DownloadURL, i64(m.Filesize), m.MimeType, i64(m.Duration)
	}
	return x
}

func chapterStart(v any) int64 {
	if s, ok := v.(string); ok && isDecimal(s) {
		n, err := strconv.ParseInt(s, 10, 64)
		if err == nil {
			return n
		}
		return 0
	}
	return intOr0(v)
}

// HeaderRow is the export table's row 0.
func HeaderRow() androiddb.ExportRow {
	return androiddb.ExportRow{ID: 0, Role: "format", Version: i64(androiddb.ExportTableVersion)}
}
