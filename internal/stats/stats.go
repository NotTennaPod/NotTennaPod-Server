// Package stats is the units of PROTOCOL §8's statistics projection, read from
// episode records, and its per-podcast row, as AntennaPod 3.12.1 shows
// statistics: per podcast (played time with a date filter, "include marked as
// played", episodes started, episodes, total duration) and per month. The read
// model (internal/views) computes the statistics from the units; its frozen
// oracle (internal/views/reference) has its own copy of the rules. An imported
// row merged into an episode counts as its own unit (PROTOCOL §11.5).
package stats

import "encoding/json"

// Part is one statistical unit: an episode, or an imported row merged into
// one (its statistics_units entry).
type Part struct {
	PlayedMS   int64 // the residual played time
	LastPlayed int64 // ms; 0 when absent (Android's filter counts it as 0)
	History    bool  // a history time is present
	DurationMS int64
	Played     bool // PLAYED: "include marked as played" counts its duration
	PositionMS int64
}

// Podcast is a podcast's statistics row.
type Podcast struct {
	PlayedMS              int64
	PlayedMarkedMS        int64
	EpisodesStarted       int64
	EpisodesStartedMarked int64
	Episodes              int64
	TotalMS               int64
}

// Forever is the open end of Android's date filter (Long.MAX_VALUE).
const Forever = int64(1<<63 - 1)

// Parts reads an episode's statistical parts from its records, by field
// group name (play_state, position, played_time, last_played, history,
// measured_duration, statistics_units) and its catalog metadata (the feed
// duration when no measured duration exists). Absent records count as zero.
func Parts(records map[string]map[string]any, metadata map[string]any) []Part {
	num := func(v any) int64 {
		switch n := v.(type) {
		case float64:
			return int64(n)
		case int64:
			return n
		case json.Number:
			i, _ := n.Int64()
			return i
		}
		return 0
	}
	ep := Part{
		PlayedMS:   num(records["played_time"]["played_ms"]),
		LastPlayed: num(records["last_played"]["time"]),
		History:    records["history"] != nil && records["history"]["time"] != nil,
		Played:     records["play_state"]["play_state"] == "played",
		PositionMS: num(records["position"]["position"]),
	}
	if d, ok := records["measured_duration"]; ok {
		ep.DurationMS = num(d["duration_ms"])
	} else if m, ok := metadata["media"].(map[string]any); ok {
		ep.DurationMS = num(m["duration"])
	}
	parts := []Part{ep}
	if list, ok := records["statistics_units"]["units"].([]any); ok {
		for _, x := range list {
			u, _ := x.(map[string]any)
			parts = append(parts, Part{PlayedMS: num(u["played_ms"]), LastPlayed: num(u["last_played"]), History: u["history"] != nil,
				DurationMS: num(u["duration_ms"]), Played: u["played"] == true, PositionMS: num(u["position"])})
		}
	}
	return parts
}
