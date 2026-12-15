package ops

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

// What a protocol-2 pull costs the server follows the commits it carries,
// never the account's history: each commit's seal and cut answers are found
// by that commit's publication (PROTOCOL §17.10, §17.12). A phone catching
// up with 100 commits takes the same time within 1.5× on an account whose
// archive holds 2,000 facts and on one that holds 100,000 (years of
// listening, compacted).
func TestPullCostFollowsWhatItCarries(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("load test (make check runs it without the race detector)")
	}
	const commits = 100
	measure := func(history int) time.Duration {
		l := newListenEnv(t)
		l.noRebuild = "a measurement: its earlier history is rows without bodies"
		viewstest.Skip(l.svc.Store) // the read model's own check would count
		a, b := l.device("A"), l.device("B")
		addCompactedHistory(t, l.env, history)
		from := l.head()
		for i := range commits {
			l.clock += minute
			l.pushOK(t, a, l.lfact(a, "favorite.set", l.ref, map[string]any{"on": i%2 == 0}), "applied")
		}
		var best time.Duration
		for round := range 5 {
			begin := time.Now()
			pulled := 0
			req := protocol.PullRequest{AccountID: l.account, Cursor: from, InstallID: b.inst.InstallID, Protocol: protocol.Version2,
				Limit: commits}
			for {
				page, err := l.svc.Pull(context.Background(), req)
				if err != nil {
					t.Fatal(err)
				}
				for _, item := range page.Items {
					if m, ok := item.(map[string]any); ok && m["commit"] != nil {
						pulled++
					}
				}
				if !page.HasMore {
					break
				}
				req.Page = page.Next
			}
			took := time.Since(begin)
			if pulled != commits {
				t.Fatalf("the pull carried %d commits; want %d", pulled, commits)
			}
			if round == 0 || took < best {
				best = took
			}
		}
		t.Logf("%d facts in the archive: a pull of %d commits %v (%v a commit)", history+commits, commits, best, best/commits)
		return best
	}
	small, large := measure(2_000), measure(100_000)
	if large > small*3/2 {
		t.Errorf("a pull of %d commits took %v with 100,000 facts in the archive, %v with 2,000: more than 1.5×", commits, large, small)
	}
}

// addCompactedHistory archives n facts before the account's history, their
// bodies compacted, as years of listening leave them.
func addCompactedHistory(t *testing.T, e *env, n int) {
	t.Helper()
	if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		ctx, sqlTx := storage.RawWriteForTesting(tx)
		stmt, err := sqlTx.PrepareContext(ctx, `INSERT INTO facts (account_id, op_id, content_hash, fact, receipt, type, type_version, outcome,
			frontier, epoch, seq, receipt_index, pub_epoch, pub_seq) VALUES (?, ?, ?, NULL, NULL, 'favorite.set', 1, 'applied', '[]', 0, ?, 0, 0, ?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := range n {
			if _, err := stmt.ExecContext(ctx, e.account, fmt.Sprintf("00000000-0000-4000-9000-%012x", i), fmt.Sprintf("%064x", i), i+1,
				i+1); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
