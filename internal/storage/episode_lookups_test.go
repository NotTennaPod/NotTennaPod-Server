package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// An episode's identity lookups (PROTOCOL §9.7) are range seeks, so placing a
// podcast's contributions again and merging an episode cost what that
// podcast or episode holds, never what the account holds: a podcast's
// registered episodes (episodes_by_podcast), an episode's evidence and its
// move (identity_occurrences_by_episode), and an episode's scopes (its
// catalog scope and its scope in each generation, derived or not, by the
// contributions' key).
// The plans hold without statistics, after ANALYZE and after a restart on
// the analyzed database, and each lookup returns what a scan of the whole
// account returns.
func TestEpisodeLookupsAreRangeSeeks(t *testing.T) {
	dir := t.TempDir()
	s := openTest(t, config{dataDir: dir})
	fx := seedEpisodeLookups(t, s, 3)
	type plan struct {
		name, query string
		args        []any
		check       func(plan []string) bool
	}
	acct, p0, e0 := fx.accounts[0], fx.podcasts[0], fx.episodes[0]
	is := func(line string) func([]string) bool {
		return func(plan []string) bool { return len(plan) == 1 && strings.HasPrefix(plan[0], line) }
	}
	plans := []plan{
		{"a podcast's episodes", episodesOfPodcastQuery, []any{acct, p0},
			is("SEARCH episodes USING COVERING INDEX episodes_by_podcast (account_id=? AND podcast_id=?)")},
		{"an episode's evidence", evidenceOfEpisodeQuery, []any{acct, e0},
			is("SEARCH identity_occurrences USING INDEX identity_occurrences_by_episode (account_id=? AND episode_id=?)")},
		{"moving an episode's evidence", repointEvidenceQuery, []any{"e1:other", acct, e0},
			is("SEARCH identity_occurrences USING INDEX identity_occurrences_by_episode (account_id=? AND episode_id=?)")},
		// The catalog scope by its key; the walk over the generations by
		// range seeks of the key; each generation's scope by its key, with
		// the walk outermost. No table is scanned.
		{"an episode's scopes", episodeScopesQuery, []any{acct, e0}, func(plan []string) bool {
			walk, exact, steps := false, 0, 0
			for _, l := range plan {
				switch {
				case l == "SCAN w":
					walk = true
				case strings.HasPrefix(l, "SCAN ") && l != "SCAN CONSTANT ROW":
					return false
				case strings.HasPrefix(l, "SEARCH contributions ") || strings.HasPrefix(l, "SEARCH c "):
					switch {
					case strings.Contains(l, "(account_id=? AND scope=?)"):
						if strings.HasPrefix(l, "SEARCH c ") && !walk {
							return false
						}
						exact++
					case strings.Contains(l, "(account_id=? AND scope>? AND scope<?)"):
						steps++
					default:
						return false
					}
				}
			}
			return exact == 2 && steps == 2
		}},
	}
	check := func(state string, s *Store) {
		for _, p := range plans {
			if plan := queryPlan(t, s, p.query, p.args...); !p.check(plan) {
				t.Errorf("%s: %s: plan:\n%s", state, p.name, strings.Join(plan, "\n"))
			}
		}
		// What each returns is what scanning the account returns.
		if err := s.Write(context.Background(), func(tx *WriteTx) error {
			for _, acct := range fx.accounts {
				a := tx.Account(acct)
				for _, p := range fx.podcasts {
					got, err := a.EpisodesOfPodcast(p)
					if err != nil {
						return err
					}
					want, err := queryStrings(tx.ctx, tx.tx, `SELECT episode_id FROM episodes NOT INDEXED WHERE account_id = ? AND podcast_id = ? ORDER BY episode_id`, acct, p)
					if err != nil {
						return err
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s: %s's episodes %v, want %v", state, p, got, want)
					}
				}
				for _, e := range fx.episodes {
					got, err := a.EpisodeScopes(e)
					if err != nil {
						return err
					}
					want, err := queryStrings(tx.ctx, tx.tx, `SELECT DISTINCT scope FROM contributions WHERE account_id = ? AND (scope = 'item:' || ?2
						OR (substr(scope, 1, 8) = 'episode:' AND substr(scope, -length(?2) - 1) = ':' || ?2)) ORDER BY scope`, acct, e)
					if err != nil {
						return err
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s: %s's scopes %v, want %v", state, e, got, want)
					}
					ev, err := a.EvidenceOfEpisode(e)
					if err != nil {
						return err
					}
					var gotEv []string
					for _, o := range ev {
						gotEv = append(gotEv, o.GUID)
					}
					wantEv, err := queryStrings(tx.ctx, tx.tx, `SELECT guid FROM identity_occurrences NOT INDEXED WHERE account_id = ? AND episode_id = ? ORDER BY rowid`, acct, e)
					if err != nil {
						return err
					}
					if !slices.Equal(gotEv, wantEv) {
						t.Errorf("%s: %s's evidence %v, want %v", state, e, gotEv, wantEv)
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check("no statistics", s)
	analyze(t, s)
	check("analyzed", s)
	s.Close()
	check("reopened analyzed", openTest(t, config{dataDir: dir}))
}

type episodeLookups struct {
	accounts, podcasts, episodes []string
}

// seedEpisodeLookups seeds two accounts of 6 podcasts with 2 generations
// each and 300 episodes, registered to random podcasts, each with evidence
// in one or two podcasts and contributions in its catalog scope and in
// random generations (some another podcast's, some not derived yet),
// beside podcast and account scopes and one malformed episode scope.
func seedEpisodeLookups(t *testing.T, s *Store, seed uint64) *episodeLookups {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 1))
	fx := &episodeLookups{accounts: createAccounts(t, s, 2)}
	for p := range 6 {
		fx.podcasts = append(fx.podcasts, fmt.Sprintf("p%d", p))
	}
	for e := range 300 {
		fx.episodes = append(fx.episodes, fmt.Sprintf("e1:%04d", e))
	}
	err := s.Write(context.Background(), func(tx *WriteTx) error {
		exec := func(q string, args ...any) error { _, err := tx.tx.Exec(q, args...); return err }
		for _, acct := range fx.accounts {
			for n := range 4 {
				if err := exec(`INSERT INTO causal_nodes (account_id, node_id, kind, normalized_time) VALUES (?, ?, 'fact', ?)`, acct, fmt.Sprintf("n%d", n), n); err != nil {
					return err
				}
			}
			var gens []string
			for _, p := range fx.podcasts {
				if err := exec(`INSERT INTO podcasts (account_id, podcast_id, creating_op) VALUES (?, ?, 'n0')`, acct, p); err != nil {
					return err
				}
				if err := exec(`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?, ?, 'n0', '{}')`, acct, "podcast:"+p); err != nil {
					return err
				}
				for g := range 2 {
					gen := fmt.Sprintf("g1:%s-%d", p, g)
					gens = append(gens, gen)
					if err := exec(`INSERT INTO generations (account_id, generation_id, podcast_id, creating_op) VALUES (?, ?, ?, 'n0')`, acct, gen, p); err != nil {
						return err
					}
				}
			}
			if err := exec(`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?, 'account', 'n0', '{}')`, acct); err != nil {
				return err
			}
			// A scope without a generation's form is stepped over, not the
			// end of the walk.
			if err := exec(`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?, 'episode:a', 'n0', '{}')`, acct); err != nil {
				return err
			}
			for i, e := range fx.episodes {
				p := fx.podcasts[rng.IntN(len(fx.podcasts))]
				if err := exec(`INSERT INTO episodes (account_id, episode_id, podcast_id, occurrence) VALUES (?, ?, ?, '{}')`, acct, e, p); err != nil {
					return err
				}
				for k := range 1 + rng.IntN(2) {
					if err := exec(`INSERT INTO identity_occurrences (account_id, podcast_id, guid, enclosure, pub_date, episode_id, node_id) VALUES (?, ?, ?, '', NULL, ?, 'n0')`,
						acct, fx.podcasts[(i+k)%len(fx.podcasts)], fmt.Sprintf("guid-%d-%d", i, k), e); err != nil {
						return err
					}
				}
				if rng.IntN(4) > 0 {
					if err := exec(`INSERT INTO contributions (account_id, scope, node_id, effect) VALUES (?, ?, 'n1', '{}')`, acct, "item:"+e); err != nil {
						return err
					}
				}
				for range rng.IntN(4) {
					scope := "episode:" + gens[rng.IntN(len(gens))] + ":" + e
					if err := exec(`INSERT OR IGNORE INTO contributions (account_id, scope, node_id, effect) VALUES (?, ?, ?, '{}')`, acct, scope, fmt.Sprintf("n%d", rng.IntN(4))); err != nil {
						return err
					}
				}
				// A recovery can contribute to a generation it has not derived
				// yet: the generations table doesn't name it.
				if rng.IntN(5) == 0 {
					scope := fmt.Sprintf("episode:g1:underived-%d:%s", rng.IntN(3), e)
					if err := exec(`INSERT OR IGNORE INTO contributions (account_id, scope, node_id, effect) VALUES (?, ?, 'n2', '{}')`, acct, scope); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return fx
}
