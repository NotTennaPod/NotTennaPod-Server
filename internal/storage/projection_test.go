package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// Ranks kept by InsertNode equal contract.CausalOrder after every insertion,
// including insertions that exhaust a gap and force renumbering.
func TestRanksFollowCausalOrderIncludingRenumbering(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 1)
	acct := ids[0]
	var all []contract.OrderedFact
	insert := func(id string, tm int64, deps []string) {
		t.Helper()
		err := s.Write(ctx, func(tx *WriteTx) error { return tx.Account(acct).InsertNode(id, "fact", tm, deps) })
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, contract.OrderedFact{ID: id, Dependencies: deps, NormalizedTime: tm})
	}
	check := func(step string) {
		t.Helper()
		want, err := contract.CausalOrder(slices.Clone(all))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		s.Read(ctx, func(r *ReadTx) error { got, err = r.Account(acct).OrderedNodeIDs(); return err })
		if !slices.Equal(got, want) {
			t.Fatalf("%s: ranks %v\nKahn %v", step, got, want)
		}
	}
	insert("a", 0, nil)
	insert("z", 100, nil)
	// 40 nodes that each land right after "a" (decreasing IDs, same time) halve
	// the same gap until it is exhausted, forcing renumbering.
	for i := 0; i < 40; i++ {
		insert(fmt.Sprintf("m%03d", 999-i), 1, []string{"a"})
		check(fmt.Sprintf("gap insertion %d", i))
	}
	// Random late arrivals with old times and random dependencies.
	r := rand.New(rand.NewPCG(9, 10))
	for i := 0; i < 200; i++ {
		var deps []string
		var lower int64
		if r.IntN(2) == 0 {
			d := all[r.IntN(len(all))]
			deps, lower = []string{d.ID}, d.NormalizedTime
		}
		tm := max(lower, r.Int64N(120))
		insert(fmt.Sprintf("r%04d", r.IntN(10000))+fmt.Sprint(i), tm, deps)
		check(fmt.Sprintf("random insertion %d", i))
	}
}

// Ranks kept by InsertNode equal contract.CausalOrder after every insertion
// on random graphs of the shapes an archive holds: nodes after up to three
// parents (placed after the last of them in the order), many nodes of one
// time (ordered by ID) and late arrivals with old times (inserted early).
// Then a node after two parents, the later of which in the order has the
// greater time: it goes after that one, not after the first.
func TestRanksFollowCausalOrderAfterManyParentsTiesAndLateArrivals(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	const trials = 40
	accounts := createAccounts(t, s, trials+1)
	facts := map[string][]contract.OrderedFact{}
	insert := func(acct, id string, tm int64, deps []string) {
		t.Helper()
		if err := s.Write(ctx, func(tx *WriteTx) error { return tx.Account(acct).InsertNode(id, "fact", tm, deps) }); err != nil {
			t.Fatal(err)
		}
		facts[acct] = append(facts[acct], contract.OrderedFact{ID: id, Dependencies: deps, NormalizedTime: tm})
		want, err := contract.CausalOrder(slices.Clone(facts[acct]))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		if err := s.Read(ctx, func(r *ReadTx) error { got, err = r.Account(acct).OrderedNodeIDs(); return err }); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("after %s (time %d, after %v): ranks %v\nKahn %v", id, tm, deps, got, want)
		}
	}
	r := rand.New(rand.NewPCG(5, 6))
	for trial, acct := range accounts[:trials] {
		times := map[string]int64{}
		for i := range 40 {
			tm := r.Int64N(8) // few distinct times: ties ordered by ID
			if trial%2 == 1 {
				if tm = int64(i * 10); r.IntN(3) == 0 {
					tm = r.Int64N(tm + 1) // arrives late, with an old time
				}
			}
			var deps []string
			for k := r.IntN(min(i, 3) + 1); k > 0; k-- {
				deps = append(deps, facts[acct][r.IntN(len(facts[acct]))].ID)
			}
			slices.Sort(deps)
			deps = slices.Compact(deps)
			for _, d := range deps {
				tm = max(tm, times[d]) // normalized: never before a dependency
			}
			id := fmt.Sprintf("%08x%02d", r.Uint32(), i)
			times[id] = tm
			insert(acct, id, tm, deps)
		}
	}
	// a, c, b by time; "aa" after a and b goes after b (the last of its
	// parents), although it sorts before b by ID at b's time.
	last := accounts[trials]
	insert(last, "a", 0, nil)
	insert(last, "c", 1, nil)
	insert(last, "b", 5, nil)
	insert(last, "aa", 5, []string{"a", "b"})
}

// Reading one scope's contributions must use the scope index and look ranks up
// by node, never walk the account's rank index (an unsubscribe refolds every
// episode scope of a generation).
func TestContributionsQueryUsesScopeIndex(t *testing.T) {
	s := openTest(t, config{dataDir: t.TempDir()})
	ids := createAccounts(t, s, 1)
	err := s.Write(context.Background(), func(tx *WriteTx) error {
		rows, err := tx.tx.QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+contributionsQuery, ids[0], "episode:x")
		if err != nil {
			return err
		}
		defer rows.Close()
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				return err
			}
			plan = append(plan, detail)
		}
		joined := strings.Join(plan, "; ")
		if strings.Contains(joined, "rank") || strings.Contains(joined, "SCAN") || strings.Contains(joined, "TEMP B-TREE") {
			t.Fatalf("contributions query plan: %s", joined)
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A node can follow more nodes than one statement takes variables (a server
// decision after a power user's import follows the whole frontier): it is
// placed after the last of them. Under the race detector it follows 5,000
// (ten statements of ViewBatch); make check runs the full 40,000 without it.
func TestNodeAfterManyDependencies(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	account := createAccounts(t, s, 1)[0]
	n := 40000
	if raceEnabled {
		n = 5000
	}
	var deps []string
	if err := s.Write(ctx, func(tx *WriteTx) error {
		a := tx.Account(account)
		for i := range n {
			id := fmt.Sprintf("n:%05d", i)
			if err := a.InsertNode(id, "fact", int64(i), nil); err != nil {
				return err
			}
			deps = append(deps, id)
		}
		return a.InsertNode("after", "decision", 0, deps)
	}); err != nil {
		t.Fatal(err)
	}
	var last, after int64
	if err := s.Read(ctx, func(r *ReadTx) error {
		if err := r.tx.QueryRowContext(ctx, `SELECT MAX(rank) FROM node_order WHERE account_id = ? AND node_id != 'after'`, account).Scan(&last); err != nil {
			return err
		}
		return r.tx.QueryRowContext(ctx, `SELECT rank FROM node_order WHERE account_id = ? AND node_id = 'after'`, account).Scan(&after)
	}); err != nil {
		t.Fatal(err)
	}
	if after <= last {
		t.Fatalf("the node is at %d, before its last dependency at %d", after, last)
	}
}
