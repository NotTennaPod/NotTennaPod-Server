package reference

import (
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/stats"
)

// The statistics screen's rules, from the units (stats.Parts): the oracle's
// own copy, frozen with it (the read model computes them incrementally).

// PerPodcast is a podcast's row with Android's date filter [from, to) on last
// played; the marked-played values and the counts are not filtered (Android
// forces all-time for "include marked as played").
func PerPodcast(parts []stats.Part, from, to int64) stats.Podcast {
	var p stats.Podcast
	for _, x := range parts {
		p.Episodes++
		p.TotalMS += x.DurationMS
		if from <= x.LastPlayed && x.LastPlayed < to {
			p.PlayedMS += x.PlayedMS
		}
		if 0 <= x.LastPlayed {
			if x.PlayedMS != 0 {
				p.PlayedMarkedMS += x.PlayedMS
			} else if x.Played {
				p.PlayedMarkedMS += x.DurationMS
			}
		}
		started := x.History && x.PlayedMS > 0
		if started {
			p.EpisodesStarted++
		}
		if started || x.Played || x.PositionMS > 0 {
			p.EpisodesStartedMarked++
		}
	}
	return p
}

// Month is a UTC calendar month.
type Month struct{ Year, Month int }

// Monthly groups every positive played total by the UTC month of its
// positive last played (PROTOCOL §8: whole totals, never split).
func Monthly(parts []stats.Part) map[Month]int64 {
	out := map[Month]int64{}
	for _, x := range parts {
		if x.LastPlayed > 0 && x.PlayedMS > 0 {
			t := time.UnixMilli(x.LastPlayed).UTC()
			out[Month{t.Year(), int(t.Month())}] += x.PlayedMS
		}
	}
	return out
}

// PlayedMarkedBetween is "include marked as played" with Android's date
// filter applied, as Home's classics section asks (SubscriptionsSection passes
// the last three years with the statistics screen's setting): the played time,
// or the duration of a PLAYED part without played time, of parts last played
// in [from, to).
func PlayedMarkedBetween(parts []stats.Part, from, to int64) int64 {
	var n int64
	for _, x := range parts {
		if from <= x.LastPlayed && x.LastPlayed < to {
			if x.PlayedMS != 0 {
				n += x.PlayedMS
			} else if x.Played {
				n += x.DurationMS
			}
		}
	}
	return n
}
