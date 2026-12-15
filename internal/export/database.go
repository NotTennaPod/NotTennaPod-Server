package export

import (
	"context"
	"sort"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/importer/androiddb"
)

// Source is what an export reads, all from one consistent state (the store's
// one read transaction, or a vector's records).
type Source interface {
	// Podcasts returns every podcast with its records and creation rank.
	Podcasts(ctx context.Context) ([]Podcast, error)
	// Secret returns the unsealed secret of a credentials record (nil when
	// it does not open).
	Secret(ctx context.Context, id string) (*Secret, error)
	// Index returns every stored episode (registered, with an identity
	// record, not merged into another), in any order.
	Index(ctx context.Context) ([]IndexEntry, error)
	// Episodes returns the records of the given episodes (a page of the
	// index), by episode ID.
	Episodes(ctx context.Context, ids []string) (map[string]Episode, error)
}

// IndexEntry is one stored episode in the export's compact index.
type IndexEntry struct {
	EpisodeID, PodcastID string
	Catalogued           bool
	CatalogOrder         int64
	Units                int   // statistics units its record lists
	Bytes                int64 // the UTF-8 bytes of its records' values
}

// Page bounds (PROTOCOL §11.7): a page takes the next episodes while it holds
// fewer than PageEpisodes and their record bytes stay within PageBytes, and
// always takes at least one.
const (
	PageEpisodes = 1000
	PageBytes    = 16 << 20
)

// Pages splits the index, in its order, into pages within maxEpisodes and
// maxBytes; an episode larger than maxBytes is a page alone. Each entry is
// in exactly one page, in order.
func Pages(entries []IndexEntry, maxEpisodes int, maxBytes int64) [][]IndexEntry {
	var out [][]IndexEntry
	start, bytes := 0, int64(0)
	for i, e := range entries {
		if i > start && (i-start >= maxEpisodes || bytes+e.Bytes > maxBytes) {
			out = append(out, entries[start:i])
			start, bytes = i, 0
		}
		bytes += e.Bytes
	}
	if start < len(entries) {
		out = append(out, entries[start:])
	}
	return out
}

// Stats describe a written database.
type Stats struct {
	Podcasts, Episodes, Items, Units, Chapters, Queue, Favorites int
	LargestEpisodeBytes                                          int64
	Pages                                                        int
}

// Roles is the roles sidecar's items (docs/CONTRACT.md, "The roles sidecar").
type Role struct {
	ID         int64  `json:"id"`
	Role       string `json:"role"`
	Episode    int64  `json:"episode,omitempty"`
	NeverDated bool   `json:"never_dated,omitempty"`
}

// Options of a database export.
type Options struct {
	ExportTime int64
	// PageEpisodes and PageBytes override the page bounds (0: the defaults).
	PageEpisodes int
	PageBytes    int64
	// Roles, when set, receives each FeedItems row's role.
	Roles func(Role)
	// OnPage, when set, is called after each page is written (for budgets).
	OnPage func(page []IndexEntry)
}

// WriteDatabase writes the library src holds into w (PROTOCOL §11.7) in two
// passes: the podcasts and a compact index first, which fix every ID, then
// the episodes page by page in export order, each written as soon as it is
// mapped. It does not close w.
func WriteDatabase(ctx context.Context, src Source, w *androiddb.Writer, opt Options) (Stats, error) {
	var st Stats
	all, err := src.Podcasts(ctx)
	if err != nil {
		return st, err
	}
	podcasts := ShownPodcasts(all)
	feedOf := map[string]int64{}
	feedURL := map[int64]*string{}
	for i, p := range podcasts {
		id := int64(i + 1)
		var secret *Secret
		if _, has := p.Records["credentials"]; has {
			if sid, ok := p.Records.member("credentials", "secret_id").(string); ok {
				if secret, err = src.Secret(ctx, sid); err != nil {
					return st, err
				}
			}
		}
		row, err := MapFeed(p, id, secret, opt.ExportTime)
		if err != nil {
			return st, err
		}
		if err := w.Feed(row); err != nil {
			return st, err
		}
		feedOf[p.ID], feedURL[id] = id, row.DownloadURL
	}
	st.Podcasts = len(podcasts)
	if err := w.Export(HeaderRow()); err != nil {
		return st, err
	}
	index, err := src.Index(ctx)
	if err != nil {
		return st, err
	}
	var entries []IndexEntry
	for _, e := range index {
		if _, ok := feedOf[e.PodcastID]; ok {
			entries = append(entries, e)
		}
	}
	// Export order: catalogued episodes by (catalog order, ID), then the
	// uncatalogued (listening placeholders) by ID.
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.Catalogued != b.Catalogued {
			return a.Catalogued
		}
		if a.Catalogued && a.CatalogOrder != b.CatalogOrder {
			return a.CatalogOrder < b.CatalogOrder
		}
		return a.EpisodeID < b.EpisodeID
	})
	maxEpisodes, maxBytes := PageEpisodes, int64(PageBytes)
	if opt.PageEpisodes > 0 {
		maxEpisodes = opt.PageEpisodes
	}
	if opt.PageBytes > 0 {
		maxBytes = opt.PageBytes
	}
	type queued struct {
		key          contract.QueueKey
		episode      string
		item, feedID int64
	}
	var queue []queued
	type favorite struct{ feedID, item int64 }
	var favorites []favorite
	next, chapter := int64(1), int64(1)
	for _, page := range Pages(entries, maxEpisodes, maxBytes) {
		if err := ctx.Err(); err != nil {
			return st, err
		}
		ids := make([]string, len(page))
		for i, e := range page {
			ids[i] = e.EpisodeID
		}
		eps, err := src.Episodes(ctx, ids)
		if err != nil {
			return st, err
		}
		for _, entry := range page {
			e, ok := eps[entry.EpisodeID]
			// Decoded one at a time, and released once written.
			delete(eps, entry.EpisodeID)
			if ok {
				if e, err = e.decoded(); err != nil {
					return st, err
				}
			}
			if !ok || UnitCount(e) != entry.Units {
				// One read transaction cannot change between the passes.
				return st, fail(ReasonInternal, "episode %s changed between the export's passes", entry.EpisodeID)
			}
			feedID := feedOf[entry.PodcastID]
			rows, err := MapEpisode(e, feedID, feedURL[feedID], next, chapter)
			if err != nil {
				return st, err
			}
			for _, u := range rows.Units {
				m := u.Media
				if err := w.Item(u.Item, &m, nil); err != nil {
					return st, err
				}
				if err := w.Export(u.Export); err != nil {
					return st, err
				}
				if opt.Roles != nil {
					opt.Roles(Role{ID: u.Item.ID, Role: "unit", Episode: rows.Item.ID})
				}
			}
			if err := w.Item(rows.Item, rows.Media, rows.Chapters); err != nil {
				return st, err
			}
			if err := w.Export(rows.Export); err != nil {
				return st, err
			}
			if opt.Roles != nil {
				opt.Roles(Role{ID: rows.Item.ID, Role: "episode", NeverDated: rows.NeverDated})
			}
			if rows.QueueKey != nil {
				queue = append(queue, queued{*rows.QueueKey, entry.EpisodeID, rows.Item.ID, feedID})
			}
			if rows.Favorite {
				favorites = append(favorites, favorite{feedID, rows.Item.ID})
			}
			next = rows.Item.ID + 1
			chapter += int64(len(rows.Chapters))
			st.Episodes++
			st.Units += len(rows.Units)
			st.Chapters += len(rows.Chapters)
			st.LargestEpisodeBytes = max(st.LargestEpisodeBytes, entry.Bytes)
		}
		st.Pages++
		if opt.OnPage != nil {
			opt.OnPage(page)
		}
	}
	st.Items = int(next - 1)
	// Queue: in (queue key, episode ID) order, IDs 0…n−1 as Android's
	// setQueue writes them. Favourites by (Feeds.id, item ID).
	sort.Slice(queue, func(i, j int) bool {
		if c := contract.CompareQueueKeys(queue[i].key, queue[j].key); c != 0 {
			return c < 0
		}
		return queue[i].episode < queue[j].episode
	})
	qrows := make([]androiddb.ListRow, len(queue))
	for i, q := range queue {
		qrows[i] = androiddb.ListRow{ID: int64(i), FeedItem: q.item, Feed: q.feedID}
	}
	if err := w.Queue(qrows); err != nil {
		return st, err
	}
	sort.Slice(favorites, func(i, j int) bool {
		if favorites[i].feedID != favorites[j].feedID {
			return favorites[i].feedID < favorites[j].feedID
		}
		return favorites[i].item < favorites[j].item
	})
	frows := make([]androiddb.ListRow, len(favorites))
	for i, f := range favorites {
		frows[i] = androiddb.ListRow{ID: int64(i + 1), FeedItem: f.item, Feed: f.feedID}
	}
	if err := w.Favorites(frows); err != nil {
		return st, err
	}
	st.Queue, st.Favorites = len(qrows), len(frows)
	return st, nil
}

// WriteFile writes src's library as a new database file at path (which must
// not exist): WriteDatabase, then the writer's commit and checks. A failure
// leaves no file.
func WriteFile(ctx context.Context, src Source, path string, opt Options) (Stats, error) {
	w, err := androiddb.NewWriter(ctx, path, true)
	if err != nil {
		return Stats{}, err
	}
	st, err := WriteDatabase(ctx, src, w, opt)
	if err != nil {
		w.Abort()
		return st, err
	}
	return st, w.Close()
}
