package views

import (
	"encoding/json"
	"testing"
)

// An episode's list duration is R-duration (PROTOCOL §11.7, §8.8): its
// measured duration whenever the record exists, zero included, else its
// media's; so the web shows what Android shows after importing the export.
func TestListDurationIsTheMeasuredOneWheneverRecorded(t *testing.T) {
	meta := `{"title":"E","media":{"url":"https://example.invalid/e.mp3","size":"1","mime_type":"audio/mpeg","duration":3600000}}`
	for _, c := range []struct {
		measured string
		want     int64
	}{{"", 3600000}, {`{"duration_ms":0}`, 0}, {`{"duration_ms":1500000}`, 1500000}} {
		recs := map[string]RawRecord{
			"identity": {Value: json.RawMessage(`{"podcast_id":"p1:x","occurrence":{"k":"rss-guid","v":"g","guid":"g"}}`)},
			"metadata": {Value: json.RawMessage(meta)},
		}
		if c.measured != "" {
			recs["measured_duration"] = RawRecord{Value: json.RawMessage(c.measured)}
		}
		e, err := buildEpisode("e1:x", recs, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if e.Duration != c.want {
			t.Errorf("measured %q: duration %d, want %d", c.measured, e.Duration, c.want)
		}
	}
}
