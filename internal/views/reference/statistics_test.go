package reference

import (
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/stats"
)

// Android's rules (PROTOCOL §8; the import reference's projection): played time
// filtered by last played, an absent last played counting as 0; marked-played
// counts the duration of PLAYED parts without played time; started needs a
// history time and played time, or (marked) PLAYED or a position; every part
// counts as an episode with its duration.
func TestPerPodcastAndMonthly(t *testing.T) {
	jan, feb := int64(1_767_225_600_000), int64(1_769_904_000_000) // 2026-01-01, 2026-02-01 UTC
	parts := []stats.Part{
		{PlayedMS: 600_000, LastPlayed: jan + 1, History: true, DurationMS: 1_800_000},
		{PlayedMS: 0, LastPlayed: 0, DurationMS: 1_500_000, Played: true},
		{PlayedMS: 200_000, LastPlayed: feb + 1, DurationMS: 900_000, PositionMS: 30_000},
		{PlayedMS: 1_200_000, LastPlayed: 0, History: true, DurationMS: 2_000_000}, // pre-1.4: no last played
	}
	all := PerPodcast(parts, 0, stats.Forever)
	want := stats.Podcast{PlayedMS: 2_000_000, PlayedMarkedMS: 3_500_000, EpisodesStarted: 2, EpisodesStartedMarked: 4, Episodes: 4, TotalMS: 6_200_000}
	if all != want {
		t.Fatalf("all time %+v, want %+v", all, want)
	}
	if got := PerPodcast(parts, jan, feb).PlayedMS; got != 600_000 {
		t.Errorf("January %d", got)
	}
	m := Monthly(parts)
	if len(m) != 2 || m[Month{2026, 1}] != 600_000 || m[Month{2026, 2}] != 200_000 {
		t.Errorf("monthly %v", m)
	}
}
