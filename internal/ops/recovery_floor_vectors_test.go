package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/sealed"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// floorRunner runs the recovery_rules arrivals of a rule vector
// (docs/CONTRACT.md, `rules_recovery_floor_*.json`): backups with the
// account's replay base beside them, restores with the real procedure
// (PROTOCOL §11), the base's advances (PROTOCOL §17.13) and prunes by the
// real compaction (§17.4). None of them takes a position.
type floorRunner struct {
	t       *testing.T
	account string
	dir     string
	backups map[string]floorBackup
	// The runner's own state a backup keeps: the positional arrivals so far
	// and each installation's last install seq.
	pos  *int64
	seqs map[string]int64
	// The live receipts' outcomes and sort values the case has seen: a
	// restore takes them back to the backup's (the restored timeline's).
	outcomes, values map[string]any
	recov            *vectorRecovery
}

type floorBackup struct {
	path             string
	pos              int64
	seqs             map[string]int64
	outcomes, values map[string]any
}

// floorArrival reports the recovery_rules arrival kind of arr ("" for any
// other arrival).
func floorArrival(arr map[string]any) string {
	for _, k := range []string{"backup", "restore", "advance", "prune_bodies"} {
		if _, ok := arr[k]; ok {
			return k
		}
	}
	return ""
}

func revisionOf(t *testing.T, v any) storage.Revision {
	t.Helper()
	l, ok := v.([]any)
	if !ok || len(l) != 2 {
		t.Fatalf("a revision is [epoch, seq]: %v", v)
	}
	e, _ := num64(l[0])
	s, _ := num64(l[1])
	return storage.Revision{Epoch: e, Seq: s}
}

// backup takes the administrator's backup (PROTOCOL §11), a folder with the
// account's replay base beside its main file (PROTOCOL §17.15).
func (f *floorRunner) backup(svc *protocol.Service, name string) {
	t := f.t
	ctx := context.Background()
	dir := filepath.Join(f.dir, "backup-"+name)
	info, err := svc.Store.Backup(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	f.backups[name] = floorBackup{path: info.Path, pos: *f.pos, seqs: maps.Clone(f.seqs), outcomes: maps.Clone(f.outcomes), values: maps.Clone(f.values)}
}

// restore restores a backup with the real procedure (the server stops, the
// data directory takes the backup at a new epoch, the server starts again),
// the backup's base file put back with it, and returns the new service.
func (f *floorRunner) restore(svc *protocol.Service, name string) *protocol.Service {
	t := f.t
	b, ok := f.backups[name]
	if !ok {
		t.Fatalf("restore of an unknown backup %q", name)
	}
	ctx := context.Background()
	dir := svc.Store.Dir()
	bundle := filepath.Join(f.dir, "keys-"+name+".json")
	pass := []byte("a long passphrase for the bundle")
	if err := svc.Store.ExportKeys(ctx, bundle, pass); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Restore(ctx, storage.RestoreOptions{DataDir: dir, Backup: b.path, Bundle: data, Passphrase: pass}); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	box, err := sealed.LoadOrCreate(store.Dir())
	if err != nil {
		t.Fatal(err)
	}
	*f.pos = b.pos
	clear(f.seqs)
	maps.Copy(f.seqs, b.seqs)
	clear(f.outcomes)
	maps.Copy(f.outcomes, b.outcomes)
	clear(f.values)
	maps.Copy(f.values, b.values)
	return &protocol.Service{Store: store, Registry: svc.Registry, Box: box, Now: svc.Now, Random: svc.Random}
}

// advance moves the replay base to rev (the freeze aside: the vector's
// recovery requests are never finished; PROTOCOL §17.6's freeze has its own
// tests) on a compacted account.
func (f *floorRunner) advance(svc *protocol.Service, rev storage.Revision) {
	if _, err := svc.AdvanceBaseIgnoringFreezeForTest(context.Background(), f.account, rev); err != nil {
		f.t.Fatalf("advancing the base to %d:%d: %v", rev.Epoch, rev.Seq, err)
	}
	// F is a compacted account's (PROTOCOL §17.1, §17.13): the floor guard
	// applies.
	if err := svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		return tx.Account(f.account).MarkCompactedForTesting(svc.Now().UnixMilli())
	}); err != nil {
		f.t.Fatal(err)
	}
}

// prune deletes the bodies at or before rev with the real compaction. The
// vector's recovery requests have all ended (a recovery_end ran their end
// steps): their recoveries are finished first, as compaction waits while a
// recovery is open (PROTOCOL §17.6).
func (f *floorRunner) prune(svc *protocol.Service, rev storage.Revision) {
	if err := svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
		acct := tx.Account(f.account)
		for _, id := range f.recov.ids {
			r, err := acct.Recovery(id)
			if errors.Is(err, storage.ErrNotFound) {
				continue
			} else if err != nil {
				return err
			}
			if r.FinishedAt == nil {
				done := true
				if err := acct.UpdateRecovery(id, r.Counts, r.Problems, svc.Now().UnixMilli(), &done); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
	// The vectors' compactions follow a closed recovery: F moves again.
	if _, err := svc.Store.EndRecovery(context.Background(), f.account); err != nil {
		f.t.Fatal(err)
	}
	rep, err := Compact(context.Background(), svc, f.account, CompactOptions{F: [2]int64{rev.Epoch, rev.Seq}, LogFloor: rev.Seq, Horizon: 1})
	if err != nil {
		f.t.Fatalf("compacting through %d:%d: %v", rev.Epoch, rev.Seq, err)
	}
	if rep.Held != "" {
		f.t.Fatalf("compacting through %d:%d: held: %s", rev.Epoch, rev.Seq, rep.Held)
	}
	f.t.Logf("compacted through %d:%d: %d nodes folded, %d kept", rev.Epoch, rev.Seq, rep.Folded, rep.Kept)
}

// checkFloorExpected compares what a recovery_rules vector expects beyond
// the records: each upload entry's answer in order, the archive (every
// fact's receipt position and outcome and its superseded receipts; the
// decisions), and the replay base after the last advance or restore.
func checkFloorExpected(t *testing.T, svc *protocol.Service, account string, expected map[string]any, answers []map[string]any) {
	t.Helper()
	if want, ok := expected["answers"].([]any); ok {
		var got []any
		for _, a := range answers {
			got = append(got, a)
		}
		if !sameJSON(got, want) && !(len(got) == 0 && len(want) == 0) {
			t.Errorf("upload answers differ:\n   server: %s\n   vector: %s", js(got), js(want))
		}
	}
	ctx := context.Background()
	err := svc.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(account)
		if ar, ok := expected["archive"].(map[string]any); ok {
			facts := ar["facts"].(map[string]any)
			all, err := acct.FactPositionsBetween(nil, nil)
			if err != nil {
				return err
			}
			var have []string
			for _, p := range all {
				have = append(have, p.OpID)
			}
			want := slices.Sorted(maps.Keys(facts))
			slices.Sort(have)
			if !slices.Equal(have, want) {
				t.Errorf("archived facts differ:\n   server: %v\n   vector: %v", have, want)
			}
			for op, x := range facts {
				w := x.(map[string]any)
				row, err := acct.Fact(op)
				if errors.Is(err, storage.ErrNotFound) {
					continue
				} else if err != nil {
					return err
				}
				pos := []any{json.Number(fmt.Sprint(row.Epoch)), json.Number(fmt.Sprint(row.Seq)), json.Number(fmt.Sprint(row.ReceiptIndex))}
				if !sameJSON(pos, w["position"]) || (w["outcome"] != nil && row.Outcome != w["outcome"]) {
					t.Errorf("fact %s: server at %v %s, vector at %v %v", op, pos, row.Outcome, js(w["position"]), w["outcome"])
				}
				for _, s := range w["superseded"].([]any) {
					r := s.([]any)
					e, _ := num64(r[0])
					q, _ := num64(r[1])
					i, _ := num64(r[2])
					if ok, err := acct.SupersededReceipt(op, e, q, i); err != nil {
						return err
					} else if !ok {
						t.Errorf("fact %s: the server keeps no superseded receipt at %v", op, js(r))
					}
				}
			}
			for _, d := range ar["decisions"].([]any) {
				if _, err := acct.ArchivedDecision(d.(string)); errors.Is(err, storage.ErrNotFound) {
					t.Errorf("decision %s is not archived", d)
				} else if err != nil {
					return err
				}
			}
		}
		if want, ok := expected["base"].(map[string]any); ok {
			st, has, err := acct.BaseState()
			if err != nil {
				return err
			}
			if !has {
				t.Errorf("the server holds no replay base; the vector's is at %s", js(want["at"]))
				return nil
			}
			got := map[string]any{"at": []any{st.At.Epoch, st.At.Seq}}
			waiting := []any{}
			for _, w := range st.Waiting {
				waiting = append(waiting, w.ID)
			}
			got["waiting"] = waiting
			reads := []any{}
			for _, r := range st.Reads {
				if r.Kind == "dep" {
					reads = append(reads, []any{"dep", r.Key, r.Reader, r.Value})
					continue
				}
				typ, subject, _ := strings.Cut(r.Key, "\x00")
				value := "decision"
				if r.Value == "none" {
					value = "none"
				}
				reads = append(reads, []any{"subject", typ, subject, r.Reader, value})
			}
			slices.SortFunc(reads, func(a, b any) int { return strings.Compare(js(a), js(b)) })
			got["reads"] = reads
			consumed := []any{}
			for _, at := range st.Consumed {
				consumed = append(consumed, []any{at.Epoch, at.Seq})
			}
			slices.SortFunc(consumed, func(a, b any) int { return strings.Compare(js(a), js(b)) })
			got["consumed"] = consumed
			wantReads := slices.Clone(want["reads"].([]any))
			slices.SortFunc(wantReads, func(a, b any) int { return strings.Compare(js(a), js(b)) })
			w := map[string]any{"at": want["at"], "waiting": want["waiting"], "reads": wantReads, "consumed": want["consumed"]}
			if !sameJSON(got, w) {
				t.Errorf("the replay base differs:\n   server: %s\n   vector: %s", js(got), js(w))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestRecoveryFloorVectorsCover: every recovery_rules file is a rules
// file TestRuleVectors runs, and each case states its answers and archive.
func TestRecoveryFloorVectorsCover(t *testing.T) {
	files, _ := filepath.Glob("../../contract/vectors/rules_recovery_floor_*.json")
	if len(files) == 0 {
		t.Fatal("no recovery_rules vectors")
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		v, err := contract.DecodeJSON(data)
		if err != nil {
			t.Fatal(err)
		}
		for i, c := range v.(map[string]any)["cases"].([]any) {
			exp := c.(map[string]any)["expected"].(map[string]any)
			if _, ok := exp["answers"]; !ok {
				t.Errorf("%s case %d states no answers", filepath.Base(file), i)
			}
			if _, ok := exp["archive"]; !ok {
				t.Errorf("%s case %d states no archive", filepath.Base(file), i)
			}
		}
	}
}
