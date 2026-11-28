package stats

import "testing"

// Parts reads an episode's records and its units.
func TestParts(t *testing.T) {
	recs := map[string]map[string]any{
		"play_state":       {"play_state": "played"},
		"played_time":      {"played_ms": float64(300_000)},
		"last_played":      {"time": float64(1_000)},
		"history":          {"time": float64(1_000)},
		"statistics_units": {"units": []any{map[string]any{"played_ms": float64(5), "last_played": float64(7), "history": nil, "duration_ms": float64(9), "played": true, "position": float64(0)}}},
	}
	meta := map[string]any{"media": map[string]any{"duration": float64(42)}}
	parts := Parts(recs, meta)
	if len(parts) != 2 || parts[0] != (Part{PlayedMS: 300_000, LastPlayed: 1_000, History: true, DurationMS: 42, Played: true}) ||
		parts[1] != (Part{PlayedMS: 5, LastPlayed: 7, DurationMS: 9, Played: true}) {
		t.Fatalf("parts %+v", parts)
	}
}
