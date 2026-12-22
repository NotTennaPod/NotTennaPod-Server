package storage

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// rankedIDs returns the account's nodes in rank order and their ranks.
func (g *causalGraph) rankedIDs() ([]string, map[string]int64) {
	g.t.Helper()
	rows, err := g.a.w.tx.QueryContext(g.a.w.ctx, `SELECT node_id, rank FROM node_order WHERE account_id = ? ORDER BY rank`, g.a.id)
	if err != nil {
		g.t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	ranks := map[string]int64{}
	for rows.Next() {
		var id string
		var r int64
		if err := rows.Scan(&id, &r); err != nil {
			g.t.Fatal(err)
		}
		ids = append(ids, id)
		ranks[id] = r
	}
	return ids, ranks
}

// laterHistory builds an old node and 2,000 later ones after it: an
// account's history since an offline device last pulled.
func (g *causalGraph) laterHistory() (old string) {
	old = g.node(1000)
	g.chain(old, 2000)
	return old
}

// An offline device's burst of 300 old facts, each after the one before and
// before the same later history: finding each fact's place reads a few rows,
// not the 2,000 later nodes of greater priority, and the order is the causal
// order (the burst, in its order, right after the old node).
func TestOfflineBurstPlacementReadsAFewRows(t *testing.T) {
	withGraph(t, func(g *causalGraph) {
		old := g.laterHistory()
		before, _ := g.rankedIDs()
		rows := rankPlacementRows.Load()
		var burst []string
		prev := old
		for i := range 300 {
			prev = g.node(int64(1001+i), prev)
			burst = append(burst, prev)
		}
		rows = rankPlacementRows.Load() - rows
		after, _ := g.rankedIDs()
		i := slices.Index(after, old)
		if want := slices.Concat(before[:i+1], burst, before[i+1:]); !slices.Equal(after, want) {
			t.Fatal("the order is not the causal order")
		}
		t.Logf("300 facts placed reading %d rows", rows)
		if rows > 4*300 {
			t.Fatalf("300 facts placed reading %d rows, want at most %d", rows, 4*300)
		}
	})
}

// An offline device's burst of old facts, each after the one before and
// before the same later history, uses up the room between two ranks again and
// again: each time, the nodes around it are respaced, never the account. A
// burst of 500 moves the same nodes before 200 and 2,000 later nodes, a
// burst of 2,000 moves no more nodes a fact than that bound, and the order is
// the causal order.
func TestUsedUpGapsRespaceTheirNeighbourhood(t *testing.T) {
	runs := []struct{ later, burst int }{{200, 500}, {2000, 500}, {200, 2000}}
	const perFact = 8
	moved := make([]int64, len(runs))
	for r, run := range runs {
		withGraph(t, func(g *causalGraph) {
			old := g.node(1000)
			g.chain(old, run.later)
			before, _ := g.rankedIDs()
			n := respacedNodes.Load()
			var burst []string
			prev := old
			for i := range run.burst {
				prev = g.node(int64(1001+i), prev)
				burst = append(burst, prev)
			}
			moved[r] = respacedNodes.Load() - n
			after, _ := g.rankedIDs()
			i := slices.Index(after, old)
			if want := slices.Concat(before[:i+1], burst, before[i+1:]); !slices.Equal(after, want) {
				t.Fatal("the order is not the causal order")
			}
			t.Logf("%d facts placed before %d later nodes moved %d nodes", run.burst, run.later, moved[r])
			if moved[r] > int64(perFact*run.burst) {
				t.Errorf("%d facts placed before %d later nodes moved %d nodes, want at most %d", run.burst, run.later, moved[r], perFact*run.burst)
			}
		})
	}
	if moved[0] == 0 || moved[1] != moved[0] {
		t.Errorf("500 facts placed moved %d nodes before %d later nodes and %d before %d: want the same, more than none",
			moved[0], runs[0].later, moved[1], runs[1].later)
	}
}

// The priority scan seeks to its cursor's time and ID together, so it reads
// no node of the cursor's time that sorts before the cursor.
func TestPriorityScanSeeksItsCursor(t *testing.T) {
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	plan := queryPlan(t, s, priorityScanQuery, "a", 1, "x", 10)
	if !strings.Contains(plan[0], "USING COVERING INDEX causal_nodes_priority (account_id=? AND (normalized_time,node_id)>(?,?))") {
		t.Fatalf("plan:\n%s", strings.Join(plan, "\n"))
	}
}
