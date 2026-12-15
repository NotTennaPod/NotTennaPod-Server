package ops

import (
	"fmt"
	"sort"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
)

// A NotTennaPod export's library, imported through its export table
// (PROTOCOL §11.5, §11.7): each episode row with its unit rows is one
// episode, registered with the table's occurrence under the ID its k and v
// derive (a new persisted e0: ID for an e0 episode); the episodes that share
// a GUID are that GUID's releases (§9.7), each with its registered date and
// enclosure; its metadata is its episode row's, as the table qualifies it.

// applyTablePodcast imports a podcast whose rows an export table describes.
// The podcast's first server fetch holds its record and the population
// marker; each episode's catalog record comes with its import.episode
// decision; the releases follow, as occurrence mappings.
func applyTablePodcast(ctx *protocol.ApplyContext, x ImportPodcast, node, podcast, generation, refreshID string, out *ImportedPodcast) error {
	if x.Feed == nil {
		return fmt.Errorf("ops: imported items need the podcast's record")
	}
	if err := ApplyServerFetch(ctx, ServerFetch{PodcastID: podcast, GenerationID: generation, RefreshBy: node, RefreshID: refreshID,
		FetchTime: x.Time, FeedFields: x.Feed, Items: []ServerItem{}, Namespace: ctx.Namespace}); err != nil {
		return err
	}
	type episode struct {
		row  ImportRow
		rows []ImportRow
	}
	byItem := map[int64]*episode{}
	var episodes []*episode
	for _, r := range x.Rows {
		if r.Table != nil {
			e := &episode{row: r}
			byItem[r.SourceItem] = e
			episodes = append(episodes, e)
		}
	}
	for _, r := range x.Rows {
		switch {
		case r.Table != nil:
			byItem[r.SourceItem].rows = append(byItem[r.SourceItem].rows, r)
		case byItem[r.UnitOf] != nil:
			byItem[r.UnitOf].rows = append(byItem[r.UnitOf].rows, r)
		default:
			return fmt.Errorf("ops: an export table's unit row %d without its episode", r.SourceItem)
		}
	}
	sort.Slice(episodes, func(i, j int) bool { return episodes[i].row.SourceItem < episodes[j].row.SourceItem })
	type release struct {
		episode, guid string
		t             *ImportTableEpisode
	}
	byGUID := map[string][]release{}
	var guids []string
	for _, e := range episodes {
		t := e.row.Table
		occ := t.Occurrence
		var id string
		if t.E0 {
			id = ImportOccurrenceID(x.ImportID, e.row.SourceItem)
		} else {
			k, _ := str(occ, "k")
			v, _ := str(occ, "v")
			var err error
			if id, err = contract.EpisodeID(ctx.Namespace, podcast, k, v); err != nil {
				return err
			}
		}
		if k, _ := str(occ, "k"); t.E0 && k == "none" {
			out.Ambiguous = append(out.Ambiguous, e.row.SourceItem)
		}
		sort.Slice(e.rows, func(i, j int) bool { return e.rows[i].SourceItem < e.rows[j].SourceItem })
		ids := make([]int64, len(e.rows))
		for i, r := range e.rows {
			ids[i] = r.SourceItem
			out.EpisodeOf[r.SourceItem] = id
		}
		if len(ids) > 1 {
			out.Merged = append(out.Merged, ids)
		}
		ref := EpisodeRef{EpisodeID: id, PodcastID: podcast, Occurrence: occ}
		if err := importEpisode(ctx, x, node, generation, ref, e.rows); err != nil {
			return err
		}
		if g, ok := str(occ, "guid"); ok {
			if t, ok := contract.TrimGUID(g); ok {
				if _, seen := byGUID[t]; !seen {
					guids = append(guids, t)
				}
				byGUID[t] = append(byGUID[t], release{id, t, e.row.Table})
			}
		}
	}
	out.Episodes = len(episodes)
	// A GUID several episodes share: its releases, earliest first.
	for _, g := range guids {
		rels := byGUID[g]
		if len(rels) < 2 {
			continue
		}
		sort.SliceStable(rels, func(i, j int) bool { return releaseDate(rels[i].t) < releaseDate(rels[j].t) })
		for _, r := range rels {
			pt := releaseDate(r.t)
			k, _ := str(r.t.Occurrence, "k")
			original := k == contract.KindRSSGUID || k == contract.KindAtomID
			encs := []any{}
			if u, ok := str(r.t.Occurrence, "enclosure_url"); ok && u != "" {
				encs = append(encs, contract.NormalizeURL(u))
			}
			if !original && len(encs) == 0 {
				continue
			}
			d, err := ctx.Decide(protocol.DecisionInput{Type: "episode.occurrence_mapping", Version: 1,
				Subject: "occurrence:" + podcast + ":" + g + ":" + r.episode, Dependencies: []string{node},
				Inputs: map[string]any{"podcast_id": podcast, "guid": g, "found_by": nil},
				Result: map[string]any{"episode_id": r.episode, "original": original, "publication_time": pt, "enclosures": encs,
					"allocated": r.t.E0}})
			if err != nil {
				return err
			}
			if d == nil {
				continue
			}
			if err := admitOccurrenceMapping(ctx, d); err != nil {
				return err
			}
		}
	}
	return nil
}

// releaseDate is a release's publication time: its registered date, else
// (an occurrence registered without one) its row's date, the date Android
// and the export show for it.
func releaseDate(t *ImportTableEpisode) int64 {
	if pt, ok := integer(t.Occurrence["publication_time"]); ok {
		return pt
	}
	return t.RowDate
}

// tableFields is an export table's episode's metadata (PROTOCOL §11.5): its
// episode row's, without a date when its feed never dated it, without media
// when the table says its row holds none, and with the media's own duration.
func tableFields(rows []ImportRow, t *ImportTableEpisode) map[string]any {
	var fields map[string]any
	for _, r := range rows {
		if r.Table != nil {
			fields = r.Item.Fields
		}
	}
	out := make(map[string]any, len(fields))
	for k, v := range fields {
		out[k] = v
	}
	if t.NeverDated {
		out["pub_date"] = nil
	} else {
		out["pub_date"] = t.RowDate // the row's date, an exported 0 included
	}
	if m, ok := object(out["media"]); ok && t.Media {
		media := make(map[string]any, len(m))
		for k, v := range m {
			media[k] = v
		}
		if t.MediaDuration != nil {
			media["duration"] = *t.MediaDuration
		} else {
			media["duration"] = nil
		}
		out["media"] = media
	} else {
		out["media"] = nil
	}
	return out
}

// tableEvidence records an export table's episode's registered occurrence
// as the podcast's identity evidence for it.
func tableEvidence(ctx *protocol.ApplyContext, node string, ref EpisodeRef) error {
	o := occurrenceOf(ref.Occurrence)
	isNew, err := recordEvidence(ctx, ref.PodcastID, o, node, guidKind(ref.Occurrence))
	if err != nil {
		return err
	}
	if err := setEvidenceEpisode(ctx, ref.PodcastID, o, ref.EpisodeID); err != nil {
		return err
	}
	if isNew {
		return publishIdentityRules(ctx, node, ref.PodcastID)
	}
	return nil
}
