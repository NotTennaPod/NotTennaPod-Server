package storage

import (
	"context"
	"testing"
)

// TestChangePositionsFollowCommits: a commit gives each record key it
// writes or removes its seq as the key's change position (PROTOCOL
// §17.11); what a delta from a seq carries is every key changed or removed
// after it.
func TestChangePositionsFollowCommits(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var account string
	commit := func(fn func(a *AccountTx) []any) {
		t.Helper()
		if err := s.Write(ctx, func(tx *WriteTx) error {
			if account == "" {
				acct, err := tx.CreateAccount()
				if err != nil {
					return err
				}
				account = acct.ID
			}
			a := tx.Account(account)
			_, _, err := a.AppendCommit(CommitBody{Records: fn(a)})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	put := func(a *AccountTx, id string) any {
		if err := a.PutRecord(RecordRow{Entity: "reg", EntityID: id, FieldGroup: "value", Value: `"x"`, Provenance: `[]`}); err != nil {
			t.Fatal(err)
		}
		return map[string]any{"entity": "reg", "id": id, "field_group": "value", "value": "x", "provenance": []any{}}
	}
	remove := func(a *AccountTx, id string) any {
		if _, err := a.DeleteRecord("reg", id, "value"); err != nil {
			t.Fatal(err)
		}
		return map[string]any{"entity": "reg", "id": id, "field_group": "value", "tombstone": true, "provenance": []any{}}
	}
	commit(func(a *AccountTx) []any { return []any{put(a, "a"), put(a, "b"), put(a, "c")} }) // 1
	commit(func(a *AccountTx) []any { return []any{put(a, "a")} })                           // 2
	commit(func(a *AccountTx) []any { return []any{remove(a, "b")} })                        // 3
	changed := func(since int64) []string {
		var out []string
		if err := s.Read(ctx, func(r *ReadTx) error {
			keys, err := r.Account(account).ChangedKeys(since)
			for _, k := range keys {
				out = append(out, k.EntityID)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for since, want := range map[int64]string{0: "a,b,c", 1: "a,b", 2: "b", 3: ""} {
		got := ""
		for i, id := range changed(since) {
			if i > 0 {
				got += ","
			}
			got += id
		}
		if got != want {
			t.Errorf("changed after %d: %q, want %q", since, got, want)
		}
	}
}
