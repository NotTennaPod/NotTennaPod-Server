package export

import (
	"context"
	"errors"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// StoreSource reads an account's library from one read transaction of the
// store (PROTOCOL §11.7: records, ranks, the catalog and the secrets the
// credentials records name; never facts, sessions, receipts or provenance).
type StoreSource struct {
	Reader *storage.AccountReader
	// Open unseals a stored secret's bytes (protocol.Service.OpenSecret);
	// an error means the secret does not open.
	Open func(id string, sealed []byte) (map[string]any, error)
}

// Podcasts reads every podcast's records and creation rank.
func (s StoreSource) Podcasts(ctx context.Context) ([]Podcast, error) {
	rows, err := s.Reader.ExportPodcastRecords()
	if err != nil {
		return nil, err
	}
	ranks, err := s.Reader.PodcastRanks()
	if err != nil {
		return nil, err
	}
	byID := map[string]map[string]string{}
	var order []string
	for _, r := range rows {
		if byID[r.EntityID] == nil {
			byID[r.EntityID] = map[string]string{}
			order = append(order, r.EntityID)
		}
		byID[r.EntityID][r.FieldGroup] = r.Value
	}
	out := make([]Podcast, 0, len(order))
	for _, id := range order {
		recs, err := DecodeRecords(byID[id])
		if err != nil {
			return nil, err
		}
		rank, ok := ranks[id]
		if !ok {
			rank = -1
		}
		out = append(out, Podcast{ID: id, Rank: rank, Records: recs})
	}
	return out, nil
}

// Secret unseals a secret; nil when it is missing or does not open.
func (s StoreSource) Secret(ctx context.Context, id string) (*Secret, error) {
	sealed, err := s.Reader.Secret(id)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if s.Open == nil {
		return nil, nil
	}
	v, err := s.Open(id, sealed)
	if err != nil {
		return nil, nil
	}
	return &Secret{Username: strPtr(v["username"]), Password: strPtr(v["password"])}, nil
}

// Index reads the compact index.
func (s StoreSource) Index(ctx context.Context) ([]IndexEntry, error) {
	rows, err := s.Reader.ExportIndex()
	if err != nil {
		return nil, err
	}
	out := make([]IndexEntry, len(rows))
	for i, r := range rows {
		out[i] = IndexEntry{EpisodeID: r.EpisodeID, PodcastID: r.PodcastID, Catalogued: r.Catalogued, CatalogOrder: r.CatalogOrder,
			Units: int(r.Units), Bytes: r.Bytes}
	}
	return out, nil
}

// Episodes reads a page's records (raw, decoded one episode at a time by
// WriteDatabase) and catalog items.
func (s StoreSource) Episodes(ctx context.Context, ids []string) (map[string]Episode, error) {
	rows, err := s.Reader.ExportEpisodeRecords(ids)
	if err != nil {
		return nil, err
	}
	cat, err := s.Reader.CatalogRowsFor(ids)
	if err != nil {
		return nil, err
	}
	out := map[string]Episode{}
	for _, r := range rows {
		e, ok := out[r.EntityID]
		if !ok {
			e = Episode{ID: r.EntityID, Raw: map[string][]byte{}}
		}
		e.Raw[r.FieldGroup] = r.Value
		out[r.EntityID] = e
	}
	for _, c := range cat {
		if e, ok := out[c.EpisodeID]; ok {
			e.Catalog = &Catalog{PubDate: c.PubDate, Order: c.Order}
			out[c.EpisodeID] = e
		}
	}
	return out, nil
}

// Memory is a library held in memory, as an export vector's input gives it:
// live records, podcast ranks, catalog items and unsealed secrets. Every
// episode with an identity record is registered.
type Memory struct {
	Podcast map[string]Records
	Episode map[string]Records
	Ranks   map[string]int64
	Catalog map[string]Catalog
	Secrets map[string]Secret
}

// Podcasts returns the podcasts (a podcast without a rank sorts as −1).
func (m *Memory) Podcasts(ctx context.Context) ([]Podcast, error) {
	out := make([]Podcast, 0, len(m.Podcast))
	for id, r := range m.Podcast {
		rank, ok := m.Ranks[id]
		if !ok {
			rank = -1
		}
		out = append(out, Podcast{ID: id, Rank: rank, Records: r})
	}
	return out, nil
}

// Secret returns a named secret, nil when absent.
func (m *Memory) Secret(ctx context.Context, id string) (*Secret, error) {
	s, ok := m.Secrets[id]
	if !ok {
		return nil, nil
	}
	return &s, nil
}

// Index lists the stored episodes, with their size as canonical JSON.
func (m *Memory) Index(ctx context.Context) ([]IndexEntry, error) {
	var out []IndexEntry
	for id, r := range m.Episode {
		identity := r["identity"]
		if identity == nil || identity["merged_into"] != nil {
			continue
		}
		e := m.episode(id)
		entry := IndexEntry{EpisodeID: id, Units: UnitCount(e)}
		entry.PodcastID, _ = identity["podcast_id"].(string)
		if e.Catalog != nil {
			entry.Catalogued, entry.CatalogOrder = true, e.Catalog.Order
		}
		out = append(out, entry)
	}
	return out, nil
}

func (m *Memory) episode(id string) Episode {
	e := Episode{ID: id, Records: m.Episode[id]}
	if c, ok := m.Catalog[id]; ok {
		e.Catalog = &c
	}
	return e
}

// Episodes returns the given episodes.
func (m *Memory) Episodes(ctx context.Context, ids []string) (map[string]Episode, error) {
	out := make(map[string]Episode, len(ids))
	for _, id := range ids {
		if _, ok := m.Episode[id]; ok {
			out[id] = m.episode(id)
		}
	}
	return out, nil
}
