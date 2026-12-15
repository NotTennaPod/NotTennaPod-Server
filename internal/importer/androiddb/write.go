package androiddb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// Schema is Android AntennaPod 3.12.1's fresh-install DDL in onCreate order
// (PodDBAdapter), as NotTennaPod-iOS writes it and the libraries AntennaPod
// 3.12.1 made hold it.
var Schema = []string{
	"CREATE TABLE android_metadata (locale TEXT)",
	"CREATE TABLE Feeds (id INTEGER PRIMARY KEY AUTOINCREMENT ,title TEXT,custom_title TEXT,file_url TEXT," +
		"download_url TEXT,downloaded INTEGER,link TEXT,description TEXT,payment_link TEXT,last_update TEXT," +
		"language TEXT,author TEXT,image_url TEXT,type TEXT,feed_identifier TEXT,auto_download INTEGER DEFAULT 1," +
		"username TEXT,password TEXT,include_filter TEXT DEFAULT '',exclude_filter TEXT DEFAULT ''," +
		"minimal_duration_filter INTEGER DEFAULT -1,keep_updated INTEGER DEFAULT 1,is_paged INTEGER DEFAULT 0," +
		"next_page_link TEXT,hide TEXT,sort_order TEXT,last_update_failed INTEGER DEFAULT 0," +
		"auto_delete_action INTEGER DEFAULT 0,feed_playback_speed REAL DEFAULT -1.0," +
		"feed_skip_silence INTEGER DEFAULT 1,feed_volume_adaption INTEGER DEFAULT 0,tags TEXT," +
		"feed_skip_intro INTEGER DEFAULT 0,feed_skip_ending INTEGER DEFAULT 0,episode_notification INTEGER DEFAULT 0," +
		"state INTEGER DEFAULT 0,new_episodes_action INTEGER DEFAULT 0)",
	"CREATE TABLE FeedItems (id INTEGER PRIMARY KEY AUTOINCREMENT ,title TEXT,pubDate INTEGER,read INTEGER," +
		"link TEXT,description TEXT,payment_link TEXT,media INTEGER,feed INTEGER,has_simple_chapters INTEGER," +
		"item_identifier TEXT,image_url TEXT,auto_download INTEGER,podcastindex_chapter_url TEXT," +
		"podcastindex_transcript_type TEXT,podcastindex_transcript_url TEXT,social_interact_url TEXT)",
	"CREATE TABLE FeedMedia (id INTEGER PRIMARY KEY AUTOINCREMENT ,duration INTEGER,file_url TEXT," +
		"download_url TEXT,downloaded INTEGER,position INTEGER,filesize INTEGER,mime_type TEXT," +
		"playback_completion_date INTEGER,feeditem INTEGER,played_duration INTEGER,has_embedded_picture INTEGER," +
		"last_played_time INTEGER)",
	"CREATE TABLE DownloadLog (id INTEGER PRIMARY KEY AUTOINCREMENT ,feedfile INTEGER,feedfile_type INTEGER," +
		"reason INTEGER,successful INTEGER,completion_date INTEGER,reason_detailed TEXT,title TEXT)",
	"CREATE TABLE Queue(id INTEGER PRIMARY KEY,feeditem INTEGER,feed INTEGER)",
	"CREATE TABLE SimpleChapters (id INTEGER PRIMARY KEY AUTOINCREMENT ,title TEXT,start INTEGER," +
		"feeditem INTEGER,link TEXT,image_url TEXT)",
	"CREATE TABLE Favorites(id INTEGER PRIMARY KEY,feeditem INTEGER,feed INTEGER)",
	"CREATE INDEX FeedItems_feed ON FeedItems (feed)",
	"CREATE INDEX FeedItems_pubDate ON FeedItems (pubDate)",
	"CREATE INDEX FeedItems_read ON FeedItems (read)",
	"CREATE INDEX FeedMedia_feeditem ON FeedMedia (feeditem)",
	"CREATE INDEX Queue_feeditem ON Queue (feeditem)",
	"CREATE INDEX SimpleChapters_feeditem ON SimpleChapters (feeditem)",
}

// ExportTable is a NotTennaPod export's own table (PROTOCOL §11.7, "The
// export table"), which Android 3.12.1 keeps and ignores: row 0 is the
// header, every other row describes the FeedItems row of its ID.
const (
	ExportTable        = "ntp_export"
	ExportTableVersion = 1
	ExportTableDDL     = "CREATE TABLE ntp_export (id INTEGER PRIMARY KEY,role TEXT NOT NULL,version INTEGER,episode INTEGER," +
		"feed INTEGER,feed_url TEXT,pub_date INTEGER,media_id INTEGER,download_url TEXT,filesize INTEGER,mime_type TEXT," +
		"duration INTEGER,e0 INTEGER,k TEXT,v TEXT,guid TEXT,enclosure_url TEXT,title TEXT,publication_time INTEGER," +
		"never_dated INTEGER,media INTEGER,media_duration INTEGER,measured_duration INTEGER)"
)

// Columns are each written table's columns in DDL order.
var Columns = map[string][]string{}

func init() {
	for _, ddl := range append(append([]string{}, Schema...), ExportTableDDL) {
		if !strings.HasPrefix(ddl, "CREATE TABLE ") {
			continue
		}
		rest := strings.TrimPrefix(ddl, "CREATE TABLE ")
		open := strings.IndexByte(rest, '(')
		name := strings.TrimSpace(rest[:open])
		var cols []string
		for _, c := range strings.Split(rest[open+1:len(rest)-1], ",") {
			cols = append(cols, strings.Fields(c)[0])
		}
		Columns[name] = cols
	}
}

// FeedRow is a Feeds row (nil: NULL).
type FeedRow struct {
	ID                    int64
	Title                 *string
	CustomTitle           *string
	FileURL               *string
	DownloadURL           *string
	Downloaded            int64
	Link                  *string
	Description           *string
	PaymentLink           *string
	LastUpdate            *string
	Language              *string
	Author                *string
	ImageURL              *string
	Type                  *string
	FeedIdentifier        *string
	AutoDownload          int64
	Username              *string
	Password              *string
	IncludeFilter         *string
	ExcludeFilter         *string
	MinimalDurationFilter int64
	KeepUpdated           int64
	IsPaged               int64
	NextPageLink          *string
	Hide                  *string
	SortOrder             *string
	LastUpdateFailed      int64
	AutoDeleteAction      int64
	FeedPlaybackSpeed     float64
	FeedSkipSilence       int64
	FeedVolumeAdaption    int64
	Tags                  *string
	FeedSkipIntro         int64
	FeedSkipEnding        int64
	EpisodeNotification   int64
	State                 int64
	NewEpisodesAction     int64
}

func (r FeedRow) values() []any {
	return []any{r.ID, r.Title, r.CustomTitle, r.FileURL, r.DownloadURL, r.Downloaded, r.Link, r.Description, r.PaymentLink,
		r.LastUpdate, r.Language, r.Author, r.ImageURL, r.Type, r.FeedIdentifier, r.AutoDownload, r.Username, r.Password,
		r.IncludeFilter, r.ExcludeFilter, r.MinimalDurationFilter, r.KeepUpdated, r.IsPaged, r.NextPageLink, r.Hide,
		r.SortOrder, r.LastUpdateFailed, r.AutoDeleteAction, r.FeedPlaybackSpeed, r.FeedSkipSilence, r.FeedVolumeAdaption,
		r.Tags, r.FeedSkipIntro, r.FeedSkipEnding, r.EpisodeNotification, r.State, r.NewEpisodesAction}
}

// ItemRow is a FeedItems row.
type ItemRow struct {
	ID                int64
	Title             *string
	PubDate           int64
	Read              int64
	Link              *string
	Description       *string
	PaymentLink       *string
	Media             *int64 // a legacy column
	Feed              int64
	HasSimpleChapters int64
	ItemIdentifier    *string
	ImageURL          *string
	AutoDownload      int64
	ChapterURL        *string // podcastindex_chapter_url
	TranscriptType    *string // podcastindex_transcript_type
	TranscriptURL     *string // podcastindex_transcript_url
	SocialInteractURL *string
}

func (r ItemRow) values() []any {
	return []any{r.ID, r.Title, r.PubDate, r.Read, r.Link, r.Description, r.PaymentLink, r.Media, r.Feed, r.HasSimpleChapters,
		r.ItemIdentifier, r.ImageURL, r.AutoDownload, r.ChapterURL, r.TranscriptType, r.TranscriptURL, r.SocialInteractURL}
}

// MediaRow is a FeedMedia row.
type MediaRow struct {
	ID                     int64
	Duration               int64
	FileURL                *string
	DownloadURL            *string
	Downloaded             int64
	Position               int64
	Filesize               int64
	MimeType               *string
	PlaybackCompletionDate int64
	FeedItem               int64
	PlayedDuration         int64
	HasEmbeddedPicture     int64
	LastPlayedTime         int64
}

func (r MediaRow) values() []any {
	return []any{r.ID, r.Duration, r.FileURL, r.DownloadURL, r.Downloaded, r.Position, r.Filesize, r.MimeType,
		r.PlaybackCompletionDate, r.FeedItem, r.PlayedDuration, r.HasEmbeddedPicture, r.LastPlayedTime}
}

// ChapterRow is a SimpleChapters row.
type ChapterRow struct {
	ID       int64
	Title    *string
	Start    int64
	FeedItem int64
	Link     *string
	ImageURL *string
}

func (r ChapterRow) values() []any {
	return []any{r.ID, r.Title, r.Start, r.FeedItem, r.Link, r.ImageURL}
}

// ListRow is a Queue or Favorites row.
type ListRow struct{ ID, FeedItem, Feed int64 }

func (r ListRow) values() []any { return []any{r.ID, r.FeedItem, r.Feed} }

// ExportRow is a row of the export table (nil: NULL).
type ExportRow struct {
	ID              int64
	Role            string
	Version         *int64
	Episode         *int64
	Feed            *int64
	FeedURL         *string
	PubDate         *int64
	MediaID         *int64
	DownloadURL     *string
	Filesize        *int64
	MimeType        *string
	Duration        *int64
	E0              *int64
	K               *string
	V               *string
	GUID            *string
	EnclosureURL    *string
	Title           *string
	PublicationTime *int64
	NeverDated      *int64
	MediaFlag       *int64 // the media column
	MediaDuration   *int64
	Measured        *int64 // measured_duration
}

func (r ExportRow) values() []any {
	return []any{r.ID, r.Role, r.Version, r.Episode, r.Feed, r.FeedURL, r.PubDate, r.MediaID, r.DownloadURL, r.Filesize,
		r.MimeType, r.Duration, r.E0, r.K, r.V, r.GUID, r.EnclosureURL, r.Title, r.PublicationTime, r.NeverDated, r.MediaFlag,
		r.MediaDuration, r.Measured}
}

// WriterCacheKiB bounds the export file's page cache.
const WriterCacheKiB = 8 * 1024

// Writer writes an Android AntennaPod 3.12.1 database backup row by row
// (PROTOCOL §11.7): the 3.12.1 DDL and the export table's, android_metadata,
// page size 4096, UTF-8, journal_mode DELETE, every row in one transaction
// with explicit IDs, user_version 3110000; Close checks integrity_check and
// the version as Android's DatabaseExporter does. It holds no row beyond the
// one it is given, and its page cache is bounded.
type Writer struct {
	ctx   context.Context
	path  string
	db    *sql.DB
	tx    *sql.Tx
	stmts map[string]*sql.Stmt
	done  bool
}

// NewWriter creates the file at path, which must not exist, and opens its
// transaction with the schema written. exportTable false leaves the export
// table out (a plain Android file of the same rows, for tests).
func NewWriter(ctx context.Context, path string, exportTable bool) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	q := url.Values{"_pragma": {"page_size(4096)", "journal_mode(DELETE)", fmt.Sprintf("cache_size(-%d)", WriterCacheKiB),
		"encoding('UTF-8')"}}
	db, err := sql.Open("sqlite", path+"?"+q.Encode())
	if err != nil {
		os.Remove(path)
		return nil, err
	}
	db.SetMaxOpenConns(1)
	w := &Writer{ctx: ctx, path: path, db: db, stmts: map[string]*sql.Stmt{}}
	if err := w.begin(exportTable); err != nil {
		w.Abort()
		return nil, err
	}
	return w, nil
}

func (w *Writer) begin(exportTable bool) error {
	tx, err := w.db.BeginTx(w.ctx, nil)
	if err != nil {
		return err
	}
	w.tx = tx
	ddl := append([]string{}, Schema...)
	tables := []string{"Feeds", "FeedItems", "FeedMedia", "SimpleChapters", "Queue", "Favorites"}
	if exportTable {
		ddl = append(ddl, ExportTableDDL)
		tables = append(tables, ExportTable)
	}
	for _, s := range ddl {
		if _, err := tx.ExecContext(w.ctx, s); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(w.ctx, "INSERT INTO android_metadata (locale) VALUES ('en_US')"); err != nil {
		return err
	}
	for _, t := range tables {
		cols := Columns[t]
		st, err := tx.PrepareContext(w.ctx, "INSERT INTO "+t+" ("+strings.Join(cols, ",")+") VALUES (?"+strings.Repeat(",?", len(cols)-1)+")")
		if err != nil {
			return err
		}
		w.stmts[t] = st
	}
	return nil
}

func (w *Writer) insert(table string, values []any) error {
	st := w.stmts[table]
	if st == nil {
		return fmt.Errorf("androiddb: the file has no %s table", table)
	}
	_, err := st.ExecContext(w.ctx, values...)
	return err
}

// Feed writes a Feeds row.
func (w *Writer) Feed(r FeedRow) error { return w.insert("Feeds", r.values()) }

// Item writes a FeedItems row, its FeedMedia row (nil: none) and its
// SimpleChapters rows.
func (w *Writer) Item(it ItemRow, m *MediaRow, chapters []ChapterRow) error {
	if err := w.insert("FeedItems", it.values()); err != nil {
		return err
	}
	if m != nil {
		if err := w.insert("FeedMedia", m.values()); err != nil {
			return err
		}
	}
	for _, c := range chapters {
		if err := w.insert("SimpleChapters", c.values()); err != nil {
			return err
		}
	}
	return nil
}

// Export writes a row of the export table.
func (w *Writer) Export(r ExportRow) error { return w.insert(ExportTable, r.values()) }

// Queue writes the Queue rows.
func (w *Writer) Queue(rows []ListRow) error {
	for _, r := range rows {
		if err := w.insert("Queue", r.values()); err != nil {
			return err
		}
	}
	return nil
}

// Favorites writes the Favorites rows.
func (w *Writer) Favorites(rows []ListRow) error {
	for _, r := range rows {
		if err := w.insert("Favorites", r.values()); err != nil {
			return err
		}
	}
	return nil
}

// Size is the file's current size in bytes.
func (w *Writer) Size() int64 {
	fi, err := os.Stat(w.path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// Close sets user_version, commits, checks the file as Android's exporter
// does (integrity_check, then the version) and closes it. On any error the
// file is removed.
func (w *Writer) Close() error {
	if w.done {
		return errors.New("androiddb: the writer is closed")
	}
	err := w.finish()
	if err != nil {
		w.Abort()
		return err
	}
	w.done = true
	return nil
}

func (w *Writer) finish() error {
	if _, err := w.tx.ExecContext(w.ctx, fmt.Sprintf("PRAGMA user_version = %d", Version)); err != nil {
		return err
	}
	for _, st := range w.stmts {
		st.Close()
	}
	w.stmts = nil
	if err := w.tx.Commit(); err != nil {
		return err
	}
	w.tx = nil
	var integrity string
	if err := w.db.QueryRowContext(w.ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return err
	}
	if integrity != "ok" {
		return fmt.Errorf("androiddb: the written file fails integrity_check: %s", integrity)
	}
	var version int64
	if err := w.db.QueryRowContext(w.ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version != Version {
		return fmt.Errorf("androiddb: the written file has user_version %d", version)
	}
	return w.db.Close()
}

// Abort discards the file.
func (w *Writer) Abort() {
	if w.done {
		return
	}
	w.done = true
	for _, st := range w.stmts {
		st.Close()
	}
	if w.tx != nil {
		w.tx.Rollback()
	}
	w.db.Close()
	for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
		os.Remove(w.path + suffix)
	}
}

// WriteLibrary writes a read library back as a 3.12.1 file at path (for
// tests: Read(WriteLibrary(x)) is x). Columns the reader does not keep get
// the values a fresh Android row holds; the queue rows take IDs 0…n−1 and
// favourites 1…n in item order.
func WriteLibrary(ctx context.Context, path string, lib *Library) error {
	w, err := NewWriter(ctx, path, false)
	if err != nil {
		return err
	}
	var favorites []ListRow
	feedOf := map[int64]int64{}
	chapterID := int64(0)
	for _, f := range lib.Feeds {
		s := f.Settings
		u := f.URL
		row := FeedRow{ID: f.ID, Title: f.Title, CustomTitle: f.CustomTitle, DownloadURL: &u, Link: f.Link, Description: f.Description,
			PaymentLink: f.PaymentLink, LastUpdate: f.LastUpdate, Language: f.Language, Author: f.Author, ImageURL: f.ImageURL,
			Type: f.Type, FeedIdentifier: f.FeedIdentifier, AutoDownload: int64(s.AutoDownload), Username: f.Username,
			Password: f.Password, IncludeFilter: s.IncludeFilter, ExcludeFilter: s.ExcludeFilter,
			MinimalDurationFilter: int64(s.MinimalDuration), KeepUpdated: boolInt(f.KeepUpdated), IsPaged: boolInt(f.IsPaged),
			NextPageLink: f.NextPageLink, Hide: s.Hide, SortOrder: s.SortOrder, AutoDeleteAction: int64(s.AutoDeleteAction),
			FeedPlaybackSpeed: s.PlaybackSpeed, FeedSkipSilence: int64(s.SkipSilence), FeedVolumeAdaption: int64(s.VolumeAdaption),
			Tags: s.Tags, FeedSkipIntro: int64(s.SkipIntro), FeedSkipEnding: int64(s.SkipEnding),
			EpisodeNotification: boolInt(s.EpisodeNotification), State: int64(f.State), NewEpisodesAction: int64(f.NewEpisodesAction)}
		if err := w.Feed(row); err != nil {
			w.Abort()
			return err
		}
		for _, e := range f.Episodes {
			feedOf[e.ID] = f.ID
			it := ItemRow{ID: e.ID, Title: e.Title, PubDate: e.PubDate, Read: int64(e.Read), Link: e.Link, Description: e.Description,
				PaymentLink: e.PaymentLink, Feed: f.ID, ItemIdentifier: e.GUID, ImageURL: e.ImageURL, AutoDownload: boolInt(e.AutoDownload),
				ChapterURL: e.ChapterURL, TranscriptType: e.TranscriptType, TranscriptURL: e.TranscriptURL, SocialInteractURL: e.SocialURL}
			var chapters []ChapterRow
			if e.Chapters != nil {
				it.HasSimpleChapters = 1
				for _, c := range e.Chapters {
					chapterID++
					chapters = append(chapters, ChapterRow{ID: chapterID, Title: c.Title, Start: c.Start, FeedItem: e.ID, Link: c.Link,
						ImageURL: c.ImageURL})
				}
			}
			var m *MediaRow
			if e.Media != nil {
				x := e.Media
				m = &MediaRow{ID: x.ID, Duration: int64(x.Duration), DownloadURL: x.URL, Downloaded: boolInt(x.Downloaded),
					Position: int64(x.Position), Filesize: x.Size, MimeType: x.MimeType, PlaybackCompletionDate: x.CompletionDate,
					FeedItem: e.ID, PlayedDuration: x.PlayedDuration, LastPlayedTime: x.LastPlayedTime}
			}
			if err := w.Item(it, m, chapters); err != nil {
				w.Abort()
				return err
			}
			if e.Favorite {
				favorites = append(favorites, ListRow{ID: int64(len(favorites) + 1), FeedItem: e.ID, Feed: f.ID})
			}
		}
	}
	queue := make([]ListRow, len(lib.Queue))
	for i, item := range lib.Queue {
		queue[i] = ListRow{ID: int64(i), FeedItem: item, Feed: feedOf[item]}
	}
	if err := w.Queue(queue); err != nil {
		w.Abort()
		return err
	}
	if err := w.Favorites(favorites); err != nil {
		w.Abort()
		return err
	}
	return w.Close()
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
