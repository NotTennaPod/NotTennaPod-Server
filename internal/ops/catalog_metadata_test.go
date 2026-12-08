package ops

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// An episode whose item scope holds no observation any longer (its
// contributions moved to a merge survivor) publishes no metadata record: the
// one it published goes, as a merged-away episode keeps only its identity
// (PROTOCOL §7.7). An episode that never had one writes nothing.
func TestItemWithoutObservationsHasNoMetadata(t *testing.T) {
	e := newEnv(t)
	p, g, _ := subscribeOne(t, e, e.device("A"))
	e.clock += minute
	e.fetchOf(t, ServerFetch{PodcastID: p, GenerationID: g,
		Feed: idFeed(t, e.clock, idItem{"one", "One", "https://cdn.example.com/one.mp3", e.clock - day})})
	var ep string
	for k := range e.records() {
		if parts := strings.Split(k, "/"); parts[0] == "episode" && parts[2] == "metadata" {
			ep = parts[1]
		}
	}
	if ep == "" {
		t.Fatal("the fetch published no episode metadata")
	}
	const never = "e1:0000000000000000000000000000000000000000000000000000000000000000"
	err := e.svc.Probe(context.Background(), e.account, func(c *protocol.ApplyContext) error {
		scope := protocol.ItemScope(ep)
		rows, err := c.Account.Contributions(scope)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return errors.New("the episode's item scope holds no observation")
		}
		for _, r := range rows {
			if err := c.Account.RemoveContribution(scope, r.NodeID); err != nil {
				return err
			}
		}
		c.MarkDirty(scope)
		c.MarkDirty(protocol.ItemScope(never))
		if err := c.Flush(); err != nil {
			return err
		}
		if _, err := c.Account.Record("episode", ep, "metadata"); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("the episode keeps its metadata record without an observation (%v)", err)
		}
		if got := c.CommitRecordIDs("episode", "metadata"); !slices.Equal(got, []string{ep}) {
			t.Errorf("the commit's metadata records: %v; want the tombstone of %s alone", got, ep)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
