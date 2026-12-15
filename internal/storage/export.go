package storage

import (
	"fmt"
	"slices"
	"strings"
)

// Reads for the library export (PROTOCOL §11.7): the podcasts' records, a
// compact index of the stored episodes, and pages of episodes' full records,
// all in the caller's one read snapshot.

// ExportPodcastRecords returns every podcast record of the account, with its
// full value, ordered by (podcast, field group).
func (a *AccountReader) ExportPodcastRecords() ([]RecordRow, error) {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT entity, entity_id, field_group, value, provenance FROM records
		WHERE account_id = ? AND entity = 'podcast' ORDER BY entity_id, field_group`, a.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RecordRow
	for rows.Next() {
		var r RecordRow
		if err := rows.Scan(&r.Entity, &r.EntityID, &r.FieldGroup, &r.Value, &r.Provenance); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ExportIndexRow is one stored episode as the export's first pass reads it:
// its podcast (its identity record's), its catalog item when it has one, how
// many statistics units its record lists, and the UTF-8 bytes of all its
// records' values (what the second pass reads for it).
type ExportIndexRow struct {
	EpisodeID, PodcastID string
	Catalogued           bool
	CatalogOrder         int64 // catalog_items.rowid
	CatalogPubDate       int64
	Units                int64
	Bytes                int64
}

// ExportIndex returns every registered episode with an identity record that
// is not merged into another, ordered by episode ID. Nothing is decoded into
// Go: the podcast and the unit count are read with SQLite's JSON functions,
// and the bytes with octet_length.
func (a *AccountReader) ExportIndex() ([]ExportIndexRow, error) {
	rows, err := a.r.tx.QueryContext(a.r.ctx, `SELECT e.episode_id, COALESCE(json_extract(i.value, '$.podcast_id'), ''),
		c.rowid, COALESCE(c.pub_date, 0),
		COALESCE((SELECT json_array_length(u.value, '$.units') FROM records u WHERE u.account_id = e.account_id
			AND u.entity = 'episode' AND u.entity_id = e.episode_id AND u.field_group = 'statistics_units'
			AND json_type(u.value, '$.units') = 'array'), 0),
		(SELECT COALESCE(SUM(octet_length(r.value)), 0) FROM records r WHERE r.account_id = e.account_id
			AND r.entity = 'episode' AND r.entity_id = e.episode_id)
		FROM episodes e
		JOIN records i ON i.account_id = e.account_id AND i.entity = 'episode' AND i.entity_id = e.episode_id AND i.field_group = 'identity'
		LEFT JOIN catalog_items c ON c.account_id = e.account_id AND c.episode_id = e.episode_id
		WHERE e.account_id = ? AND json_extract(i.value, '$.merged_into') IS NULL
		ORDER BY e.episode_id`, a.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExportIndexRow
	for rows.Next() {
		var r ExportIndexRow
		var order *int64
		if err := rows.Scan(&r.EpisodeID, &r.PodcastID, &order, &r.CatalogPubDate, &r.Units, &r.Bytes); err != nil {
			return nil, err
		}
		if order != nil {
			r.Catalogued, r.CatalogOrder = true, *order
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// exportEpisodeRecordsSQL: %s is the IN list's placeholders.
const exportEpisodeRecordsSQL = `SELECT entity_id, field_group, CAST(value AS BLOB) FROM records
	WHERE account_id = ? AND entity = 'episode' AND entity_id IN (%s)`

// ExportRecord is an episode's record as the export reads it: its value's
// bytes, read once (never its provenance).
type ExportRecord struct {
	EntityID, FieldGroup string
	Value                []byte
}

// ExportEpisodeRecords returns the live records of some episodes with their
// full values (descriptions and chapters included), ordered by (episode,
// field group).
func (a *AccountReader) ExportEpisodeRecords(ids []string) ([]ExportRecord, error) {
	var out []ExportRecord
	err := inBatches(ids, func(batch []string, in string) error {
		rows, err := a.r.tx.QueryContext(a.r.ctx, fmt.Sprintf(exportEpisodeRecordsSQL, in), batchArgs([]any{a.id}, batch)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var r ExportRecord
			if err := rows.Scan(&r.EntityID, &r.FieldGroup, &r.Value); err != nil {
				return err
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	slices.SortFunc(out, func(x, y ExportRecord) int {
		return cmpJoin(strings.Compare(x.EntityID, y.EntityID), strings.Compare(x.FieldGroup, y.FieldGroup))
	})
	return out, err
}
