package ops

import (
	"bytes"
	"context"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// A recovery upload's framed fact that cannot be accepted answers invalid_part
// (PROTOCOL §6.11, as push's parts). Parts that disagree with the frame keep
// what is stored, so the device can send the right ones; a complete frame
// whose bytes are not the fact, or that is over the aggregate bound, is
// discarded, so it can be framed again.
func TestInvalidRecoveryFramesKeepOrDiscardTheirParts(t *testing.T) {
	type upload struct {
		parts func(frames []protocol.RecoveryEntry) []protocol.RecoveryEntry
		want  func(sent int) map[string]int // the answers by status, given the entries sent
		kept  int64                         // stored part bytes afterwards (-1: the frame's first part)
	}
	altered := func(e protocol.RecoveryEntry) protocol.RecoveryEntry {
		p := *e.Part
		p.Data = bytes.Repeat([]byte("y"), len(p.Data))
		e.Part = &p
		return e
	}
	recount := func(e protocol.RecoveryEntry, count int) protocol.RecoveryEntry {
		p := *e.Part
		p.Count = count
		e.Part = &p
		return e
	}
	big := func(e protocol.RecoveryEntry, index, count, size int) protocol.RecoveryEntry {
		p := *e.Part
		p.Index, p.Count, p.Data = index, count, bytes.Repeat([]byte("x"), size)
		e.Part = &p
		return e
	}
	first := func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry { return f[:1] }
	rest := func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry { return f[1:] }
	only := func(status string, n int) func(int) map[string]int {
		return func(int) map[string]int { return map[string]int{status: n} }
	}
	every := func(status string) func(int) map[string]int {
		return func(sent int) map[string]int { return map[string]int{status: sent} }
	}
	joined := func(sent int) map[string]int { return map[string]int{"part_stored": sent - 1, "joined": 1} }
	for _, c := range []struct {
		name    string
		uploads []upload
	}{
		{"a part with another count keeps the stored part", []upload{
			{first, only("part_stored", 1), -1},
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				return []protocol.RecoveryEntry{recount(f[1], len(f)+1)}
			},
				only("invalid_part", 1), -1},
			{rest, joined, 0},
		}},
		{"a part repeated with other bytes in one request keeps the stored part", []upload{
			{first, only("part_stored", 1), -1},
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				return []protocol.RecoveryEntry{f[1], altered(f[1])}
			},
				every("invalid_part"), -1},
			{rest, joined, 0},
		}},
		{"an incomplete part over the aggregate bound keeps the stored part", []upload{
			{first, only("part_stored", 1), -1},
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				return []protocol.RecoveryEntry{big(f[0], 1, f[0].Part.Count, protocol.MaxFramedFact)}
			}, only("invalid_part", 1), -1},
			{rest, joined, 0},
		}},
		{"a stored part sent again with other bytes discards the frame", []upload{
			{first, only("part_stored", 1), -1},
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				return append([]protocol.RecoveryEntry{altered(f[0])}, f[1:]...)
			},
				every("invalid_part"), 0},
		}},
		{"complete bytes that are not the fact discard the frame", []upload{
			{first, only("part_stored", 1), -1},
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				out := append([]protocol.RecoveryEntry(nil), f[1:]...)
				out[len(out)-1] = altered(out[len(out)-1])
				return out
			}, every("invalid_part"), 0},
		}},
		{"a complete frame over the aggregate bound discards it", []upload{
			{func(f []protocol.RecoveryEntry) []protocol.RecoveryEntry {
				return []protocol.RecoveryEntry{big(f[0], 0, 2, protocol.MaxFramedFact/2+1), big(f[0], 1, 2, protocol.MaxFramedFact/2+1)}
			}, every("invalid_part"), 0},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newListenEnv(t)
			a := e.device("A")
			backup := e.backup(t)
			at := e.headSeq(t)
			e.pushOK(t, a, e.lfact(a, "favorite.set", e.ref, map[string]any{"on": true}), "applied")
			lost := entries(e.logCommits(t, at))
			e.restore(t, backup)
			a2 := e.successor(t, a)
			r, _ := e.startRecovery(t, a2, nil)
			frames := frameEntry(t, lost[0], 100)
			if len(frames) < 3 {
				t.Fatalf("%d parts: the cases need three or more", len(frames))
			}
			for i, u := range c.uploads {
				sent := u.parts(frames)
				got := statuses(r.upload(t, sent))
				want := u.want(len(sent))
				if len(got) != len(want) {
					t.Errorf("upload %d answered %v, want %v", i, got, want)
				}
				for k, n := range want {
					if got[k] != n {
						t.Errorf("upload %d answered %v, want %v", i, got, want)
						break
					}
				}
				kept := u.kept
				if kept < 0 {
					kept = int64(len(frames[0].Part.Data))
				}
				var open int
				var stored int64
				if err := e.svc.Store.Write(context.Background(), func(tx *storage.WriteTx) error {
					var err error
					open, stored, err = tx.Account(e.account).RecoveryFrameUsage(a2.inst.InstallID)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if stored != kept || (kept == 0) != (open == 0) {
					t.Errorf("after upload %d: %d frames with %d bytes of parts, want %d bytes", i, open, stored, kept)
				}
			}
		})
	}
}
