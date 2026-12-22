package feed

// The weekday retry: DateUtils parses the text after a leading "word, " again
// from the start, which takes quadratic time in the number of such words.
// The parser does it in linear time; these tests check that its answers are
// those of the retry taken literally, that it is linear, and that it checks
// the parse's context before each retry.

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
)

// dateRetryStats records what the literal retry did over many dates.
type dateRetryStats struct {
	firstRound   [len(dateNormalizeSteps)]int // dates each clean-up step changed
	retries      int                          // retries taken
	retryTrimmed int                          // retries whose input clean-up trimmed
	retryChanged [len(dateNormalizeSteps)]int // retries a step changed beyond trimming the start
	rfcOnRetry   int                          // retries the RFC 822 pattern answered
	answered     [len(dateFallbacks)]int      // dates each fallback pattern answered
}

// dateUtilsParseRenormalizing is DateUtils.parse taken literally: on a
// leading weekday-like word it starts again, RFC 822 attempt and clean-up
// included, on the cleaned-up text after the word's comma.
func dateUtilsParseRenormalizing(in []uint16, now int64, stats *dateRetryStats) (int64, bool) {
	if stats == nil {
		stats = &dateRetryStats{}
	}
	p := &dateParser{w: &dateWork{ctx: context.Background()}, now: now}
	for retry := 0; ; retry++ {
		if ms, ok := p.rfc822(in); ok {
			if retry > 0 {
				stats.rfcOnRetry++
			}
			return ms, true
		}
		text := in
		for i, step := range dateNormalizeSteps {
			next := step.apply(p, text)
			if changed := !slices.Equal(next, text); changed && retry == 0 {
				stats.firstRound[i]++
			} else if changed && i == 0 && slices.Equal(next, text[len(text)-len(next):]) {
				stats.retryTrimmed++
			} else if changed {
				stats.retryChanged[i]++
			}
			text = next
		}
		if ms, i, ok := p.fallback(text); ok {
			stats.answered[i]++
			return ms, true
		}
		// ^\w+, .*$, the whole text: no line terminator anywhere.
		comma, ok := p.weekdayWord(text)
		if !ok || slices.ContainsFunc(text, dateIsLineTerminator) {
			return 0, false
		}
		stats.retries++
		in = text[comma+1:]
	}
}

// The linear retry answers as the literal one: on the vectors and on random
// chains of words and separators before many kinds of dates. Cleaning up a
// retry's input again only ever trims its start.
func TestDateWeekdayRetryAnswersAsRenormalizing(t *testing.T) {
	const n = 4_000
	vectors, _ := dateLoadCases(t, "date_parse")
	var inputs []string
	for _, c := range vectors {
		inputs = append(inputs, c.Input)
	}
	r := rand.New(rand.NewPCG(20261011, 2))
	tails := append(slices.Clone(inputs), dateRetryTails...)
	for range n {
		inputs = append(inputs, dateRandomChain(r, tails))
	}

	var stats dateRetryStats
	nows := []int64{corpusNow, corpusNow, corpusNow, 0, 946684800000, 4102444800000}
	differ := 0
	for i, s := range inputs {
		now := nows[i%len(nows)]
		in := utf16.Encode([]rune(s))
		lms, lok := parseDateUnits(&dateWork{ctx: context.Background()}, in, now)
		rms, rok := dateUtilsParseRenormalizing(in, now, &stats)
		if lok != rok || lms != rms {
			if differ++; differ <= 20 {
				t.Errorf("%q at %d: linear %d, %v; literal %d, %v", s, now, lms, lok, rms, rok)
			}
		}
	}
	t.Logf("%d dates (%d random), %d retries, %d trimmed on retry", len(inputs), n, stats.retries, stats.retryTrimmed)
	if differ > 0 {
		t.Errorf("%d dates differ", differ)
	}
	if stats.rfcOnRetry != 0 {
		t.Errorf("the RFC 822 pattern answered %d retries", stats.rfcOnRetry)
	}
	if stats.retries == 0 || stats.retryTrimmed == 0 {
		t.Errorf("%d retries, %d trimmed", stats.retries, stats.retryTrimmed)
	}
	for i, step := range dateNormalizeSteps {
		if stats.retryChanged[i] != 0 {
			t.Errorf("the %s step changed %d retries' inputs beyond trimming their start", step.name, stats.retryChanged[i])
		}
		if stats.firstRound[i] == 0 {
			t.Errorf("the %s step never changed a date", step.name)
		}
	}
	for i, f := range dateFallbacks {
		if !f.shadowed && stats.answered[i] == 0 {
			t.Errorf("F%d (%s) never answered", i, f.pattern.text)
		}
		if f.shadowed && stats.answered[i] != 0 {
			t.Errorf("shadowed F%d answered", i)
		}
	}
}

// dateRetryTails are dates that exercise the clean-up steps and patterns.
var dateRetryTails = []string{
	"nothing", "", " ", "Sat, ", "x", "09 Sept 2021 10:00:00 CEST", "09 Sept. 2021 10:00:00 CET",
	"2021-10-09T10:00:00.5Z", "2021-10-09T10:00:00.12X", "2021/10/09", "2021-10-09T10:00:00+01:00\u2028",
	"Sat, 09 Oct 2021 10:00:00  +0000", "Sat,  09 Oct 2021 10:00:00 +01:00", "Sat, 09 Oct 2021 10:00:00 GMT\t+0100",
	"Sat, 09 Oct 2021 10:00:00\t", "\tSat Oct 9 10:00:00 2021", "Saturday, 09 Oct 21 10:00:00",
	"Sat 9 Oct 2021 10:00:00 GMT+0100 (Moscow Summer Time)", "28 Mar 10 02:30:00 Moscow Summer Time",
	"2021-10-09T10:00:00.1E1", "2021-10-09T10:00:00.𝟓𝟓𝟓", "2024-01-02T12:34:56.೧೨೩Z", "1900-08-05T00:34:03.CST",
	"Sat, 09 Oct 2021 10:00:00 +0000\u2028", "a, \n09 Oct 2021 10:00:00 +0000",
}

// dateRandomChain builds a date of random "word, " prefixes before a tail,
// sometimes a rendered date.
func dateRandomChain(r *rand.Rand, tails []string) string {
	// Mostly links a retry passes; sometimes one that ends the chain.
	words := []string{
		"a", "Sat", "Saturday", "Mon", "x_y", "été", "Day1", "日本", "Ⅳ", "\u0301", "𝐀𝐁", "1", "2021", "09",
		"Sept", "NaN", "GMT", "EST", "Oct", "T", "a\u0301", "𝟓",
	}
	breakingWords := []string{"a\u200b", "Sat.", "x-y", "", "∞", "1.5"}
	seps := []string{
		",  ", ", \t", ", \x01", ", \u00a0", ", \n", ",", " , ", ",, ", ", \u2028", ",\u3000", ", \r\n", "/ ",
		", /", ", \u0085",
	}
	var b strings.Builder
	if r.IntN(8) == 0 {
		b.WriteString([]string{" ", "\t", "\r\n", "\u00a0"}[r.IntN(4)])
	}
	for range r.IntN(36) {
		if r.IntN(40) == 0 {
			b.WriteString(breakingWords[r.IntN(len(breakingWords))])
		} else {
			b.WriteString(words[r.IntN(len(words))])
		}
		if r.IntN(20) == 0 {
			b.WriteString(seps[r.IntN(len(seps))])
		} else {
			b.WriteString(", ")
		}
	}
	if r.IntN(2) == 0 {
		b.WriteString(dateRandomRendered(r))
	} else {
		b.WriteString(tails[r.IntN(len(tails))])
	}
	if r.IntN(10) == 0 {
		b.WriteString([]string{" ", "\u2028", "\n", "Z", "  "}[r.IntN(5)])
	}
	return b.String()
}

// dateRandomRendered renders a random date in one of the fallback patterns'
// shapes, with occasional variations.
func dateRandomRendered(r *rand.Rand) string {
	layouts := []string{
		"Mon, 02 Jan 2006 15:04:05 -0700", "02 Jan 06 15:04:05 -0700", "02 Jan 06 15:04 -0700",
		"Mon, 02 Jan 2006 15:04:05", "Monday, 02 Jan 06 15:04:05 -0700", "Monday, 02 Jan 06 15:04:05",
		"Mon Jan 2 15:04:05 2006", "Mon, 02 Jan 2006 15:04 -0700", "Mon, 02 Jan 2006 15:04",
		"Monday, 02 Jan 06 15:04 -0700", "Monday, 02 Jan 06 15:04", "Mon Jan 2 15:04 2006",
		"2006-01-02T15:04:05", "2006-01-02T15:04:05.000 -0700", "2006-01-02T15:04:05.000@",
		"2006-01-02T15:04:05.000", "2006-01-02T15:04:05-0700", "2006-01-02T15:04:05@",
		"2006-01-02T15:04:05.000-0700", "2006-01-02-0700", "2006-01-02", "Mon 2 Jan 2006 15:04:05 GMT-0700",
		"2006-01-02T15:04:05.999999-07:00", "Mon, 02 January 2006 15:04:05 -0700", "02 Jan 2006 15:04:05 MST",
	}
	zones := []*time.Location{
		time.UTC, time.FixedZone("CET", 3600), time.FixedZone("EST", -5*3600), time.FixedZone("IST", 19800),
		time.FixedZone("CEST", 7200),
	}
	at := time.Unix(r.Int64N(2840140800)-631152000, 0).In(zones[r.IntN(len(zones))]) // 1950 to 2040
	if r.IntN(3) == 0 {
		at = at.Add(time.Duration(r.IntN(1000)) * time.Millisecond)
	}
	layout := layouts[r.IntN(len(layouts))]
	s := strings.ReplaceAll(at.Format(layout), "@", "Z")
	if strings.HasSuffix(layout, "GMT-0700") {
		s += " (" + []string{"EST", "Pacific Standard Time", "GMT", "Moscow Summer Time", "UTC", "CET"}[r.IntN(6)] + ")"
	}
	switch r.IntN(12) {
	case 0:
		s = strings.Replace(s, " ", "  ", 1)
	case 1:
		s = strings.ToUpper(s)
	case 2:
		s = strings.ReplaceAll(s, "-", "/")
	case 3:
		s = strings.Replace(s, "Sep ", "Sept ", 1)
	case 4:
		s += []string{" CEST", " CET", "CET", "\u2028", "Z", " "}[r.IntN(6)]
	case 5:
		if len(s) >= 5 && (s[len(s)-5] == '+' || s[len(s)-5] == '-') {
			s = s[:len(s)-2] + ":" + s[len(s)-2:]
		}
	}
	return s
}
