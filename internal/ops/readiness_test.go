package ops

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/rebuildtest"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// TestReadinessRejectedDependencyReached runs the readiness vectors
// (PROTOCOL §17.13, contract/vectors/rules_recovery_readiness.json) and
// checks the order the account's last replay ran its facts in against the
// reference's: a fact whose rejected dependency (its dependencies, or only
// its previous_op_id) holds a later receipt runs after that receipt, never
// at its own earlier position.
func TestReadinessRejectedDependencyReached(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/rules_recovery_readiness.json")
	if err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range v.(map[string]any)["cases"].([]any) {
		c := raw.(map[string]any)
		t.Run(c["name"].(string), func(t *testing.T) {
			var mu sync.Mutex
			var order []string
			protocol.TraceRebuildsForTest(func(account, id string) {
				mu.Lock()
				defer mu.Unlock()
				if account != c["account_id"].(string) {
					return
				}
				if id == "" {
					order = order[:0]
					return
				}
				order = append(order, id)
			})
			defer protocol.TraceRebuildsForTest(nil)
			runRuleCase(t, c)
			var want []string
			for _, x := range c["run_order"].([]any) {
				want = append(want, x.(string))
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(order, want) {
				t.Errorf("the last replay ran the facts in the order\n %v\nthe reference runs them in\n %v", order, want)
			}
		})
	}
}

// TestRejectedDependencyAfterDependentScan: the first base's build finds
// exactly the entries whose rejected dependency's receipt is later than
// their own, or whose rejected dependency a superseded receipt admitted
// (PROTOCOL §17.17 step 4); without any it derives nothing, and with one
// it derives the account once from its whole archive, with the result the
// full rebuild's, then builds the base.
func TestRejectedDependencyAfterDependentScan(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		l := newListenEnv(t)
		a := l.device("A")
		l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": true}), "applied")
		rep, err := l.svc.BuildFirstBase(t.Context(), l.account, l.headRevision())
		if err != nil {
			t.Fatal(err)
		}
		if len(rep.Moved) != 0 || rep.Derived != nil {
			t.Errorf("a live archive: moved %v, derived %v", rep.Moved, rep.Derived != nil)
		}
	})
	data, err := os.ReadFile("../../contract/vectors/rules_recovery_readiness.json")
	if err != nil {
		t.Fatal(err)
	}
	v, err := contract.DecodeJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	cases := v.(map[string]any)["cases"].([]any)
	for _, name := range []string{"one", "a dependency a superseded receipt admitted"} {
		c := cases[0].(map[string]any)
		if name != "one" {
			c = cases[4].(map[string]any) // its dependency's receipt is earlier, a node without effects it waits for
		}
		t.Run(name, func(t *testing.T) { scanCase(t, c) })
	}
	t.Run("a dependency's superseded receipt compacted", func(t *testing.T) { compactedScanCase(t, cases[4].(map[string]any)) })
}

// compactedScanCase: once compaction deletes the body of a rejected
// dependency's superseded admitting receipt, the scan and the replay's
// provisional time read the receipt's kept metadata (PROTOCOL §17.3) and
// answer as before.
func compactedScanCase(t *testing.T, c map[string]any) {
	runRuleCaseThen(t, c, func(svc *protocol.Service, account string) {
		order := c["run_order"].([]any)
		dep, dependent := order[1].(string), order[2].(string)
		if err := svc.Store.Write(t.Context(), func(tx *storage.WriteTx) error {
			acct := tx.Account(account)
			at, ok, err := acct.ProvisionalTime(dep)
			if err != nil || !ok {
				return fmt.Errorf("the dependency's provisional time before compaction: %v %v", ok, err)
			}
			if _, err := acct.DeleteFactBody(dep); err != nil {
				return err
			}
			if got, ok, err := acct.ProvisionalTime(dep); err != nil || !ok || got != at {
				t.Errorf("the provisional time with the receipt compacted: %d %v %v, want %d", got, ok, err, at)
			}
			moved, err := acct.RejectedDependencyAfterDependent()
			if err != nil {
				return err
			}
			if !slices.Equal(moved, []string{dependent}) {
				t.Errorf("the scan with the receipt compacted found %v, want [%s]", moved, dependent)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

// scanCase builds the first base of a readiness vector's account, which
// the scan finds its dependent in.
func scanCase(t *testing.T, c map[string]any) {
	runRuleCaseThen(t, c, func(svc *protocol.Service, account string) {
		ctx := t.Context()
		commits, err := svc.Store.CommitPositions(ctx, account)
		if err != nil {
			t.Fatal(err)
		}
		before, err := svc.Store.DerivedState(ctx, account)
		if err != nil {
			t.Fatal(err)
		}
		rep, err := svc.BuildFirstBaseIgnoringFreezeForTest(ctx, account, commits[len(commits)-1]) // the case leaves its recovery open
		if err != nil {
			t.Fatal(err)
		}
		want := c["run_order"].([]any)[2].(string) // the dependent
		if len(rep.Moved) != 1 || rep.Moved[0] != want {
			t.Errorf("the scan found %v, want [%s]", rep.Moved, want)
		}
		if rep.Derived == nil || rep.Derived.Committed {
			t.Errorf("the derivation: %+v", rep.Derived)
		}
		after, err := svc.Store.DerivedState(ctx, account)
		if err != nil {
			t.Fatal(err)
		}
		if diff := rebuildtest.Diff(before, after); diff != "" {
			t.Errorf("the derivation changed the derived state:\n%s", diff)
		}
	})
}
