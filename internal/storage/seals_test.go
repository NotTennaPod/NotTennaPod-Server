package storage

import (
	"context"
	"encoding/hex"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// sealWorld is a restored log and the lost seals devices returned, for the
// checker: own commits (epoch 1, seq 0..5, the backup's head 5) and lost
// seals named by their digests.
type sealWorld struct {
	own  map[int64]OwnCommit
	lost map[string]LostSeal
	held map[SealMember]bool
}

func newSealWorld() *sealWorld {
	w := &sealWorld{own: map[int64]OwnCommit{}, lost: map[string]LostSeal{}, held: map[SealMember]bool{}}
	for seq := int64(0); seq <= 5; seq++ {
		w.own[seq] = OwnCommit{Epoch: 1, Digest: ownDigest(seq), Time: 1000 * seq}
	}
	return w
}

func ownDigest(seq int64) string { return "b" + string(rune('0'+seq)) }

// seal adds a lost seal at (epoch, seq) named digest after prev, with n
// members, all held.
func (w *sealWorld) seal(digest, prev string, epoch, seq int64, n int) {
	var ms []SealMember
	for i := range n {
		m := SealMember{Kind: "fact", ID: digest + "-" + string(rune('a'+i)), Version: "v1"}
		ms = append(ms, m)
		w.held[m] = true
	}
	w.lost[digest] = LostSeal{Seal: Seal{Epoch: epoch, Seq: seq, Digest: digest, PrevDigest: prev, Time: 1000*seq + 100*epoch}, Members: ms}
}

func (w *sealWorld) check(order ...string) SealReport {
	var lost []LostSeal
	if len(order) == 0 {
		for _, l := range w.lost {
			lost = append(lost, l)
		}
	} else {
		for _, d := range order {
			lost = append(lost, w.lost[d])
		}
	}
	return w.checkAt(Revision{Epoch: 1, Seq: 5}, lost)
}

// checkAt runs the checker for a restore to a backup whose head was hB.
func (w *sealWorld) checkAt(hB Revision, lost []LostSeal) SealReport {
	own := func(seq int64) (OwnCommit, bool) { c, ok := w.own[seq]; return c, ok }
	return CheckSeals(own, hB, lost, func(m SealMember) bool { return w.held[m] })
}

// The lost server continued after the backup: (1,6) (1,7) (1,8).
func continued() *sealWorld {
	w := newSealWorld()
	w.seal("l6", "b5", 1, 6, 2)
	w.seal("l7", "l6", 1, 7, 1)
	w.seal("l8", "l7", 1, 8, 3)
	return w
}

func TestSealTraceFullEvidence(t *testing.T) {
	r := continued().check()
	if r.Proved == nil || r.Proved.Seq != 8 || r.MissingAfter != nil || !r.Traced || r.UnseenAfter != r.Proved.Time {
		t.Fatalf("report %+v", r)
	}
}

// SealCheckerRefusesRemovedPiece: one member's entry gone, a member held
// with another version, a seal gone, a prev_digest link broken: the proved
// position stays before the piece.
func TestSealCheckerRefusesRemovedPiece(t *testing.T) {
	cases := []struct {
		name   string
		change func(w *sealWorld)
		proved int64 // -1: nothing certified
	}{
		{"a member's entry", func(w *sealWorld) { delete(w.held, w.lost["l7"].Members[0]) }, 6},
		{"a version", func(w *sealWorld) {
			m := w.lost["l8"].Members[1]
			delete(w.held, m)
			m.Version = "v2"
			w.held[m] = true
		}, 7},
		{"a seal", func(w *sealWorld) { delete(w.lost, "l7") }, -1},
		{"a prev_digest link", func(w *sealWorld) {
			l := w.lost["l7"]
			l.Seal.PrevDigest = "elsewhere"
			w.lost["l7"] = l
		}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := continued()
			tc.change(w)
			r := w.check()
			switch {
			case tc.proved < 0 && (r.Proved != nil || r.StartUnproved == 0):
				t.Fatalf("certified %+v", r)
			case tc.proved >= 0 && (r.Proved == nil || r.Proved.Seq != tc.proved || r.MissingAfter == nil):
				t.Fatalf("report %+v, want proved %d", r, tc.proved)
			}
		})
	}
	// An altered member list never verifies, so it is never held.
	keys := []ReceiptKey{{ID: "k", Secret: make([]byte, 32)}}
	members := []SealMember{{Kind: "fact", ID: "a", Version: "v1"}}
	md, _, _ := membersDigest(members)
	s := Seal{AccountID: "acct", Epoch: 1, Seq: 6, Digest: "d", PrevDigest: "p", MembersDigest: md, MemberCount: 1, KeyID: "k"}
	s.MAC, _ = sealMAC(keys[0].Secret, s)
	if _, err := verifySeal(keys, "acct", s, members); err != nil {
		t.Fatal(err)
	}
	if _, err := verifySeal(keys, "acct", s, []SealMember{{Kind: "fact", ID: "b", Version: "v1"}}); err == nil {
		t.Fatal("an altered member list verified")
	}
}

// The lost server itself restored to (1,6) and went on at epoch 3:
// (1,6) (1,7) on the older branch, (3,7) (3,8) after it.
func twoRestores() *sealWorld {
	w := newSealWorld()
	w.seal("l6", "b5", 1, 6, 1)
	w.seal("l7", "l6", 1, 7, 2)
	w.seal("m7", "l6", 3, 7, 1)
	w.seal("m8", "m7", 3, 8, 2)
	return w
}

func TestSealTraceMissingEpoch3Member(t *testing.T) {
	w := twoRestores()
	delete(w.held, w.lost["m8"].Members[1])
	r := w.check()
	if r.Proved == nil || r.Proved.Epoch != 3 || r.Proved.Seq != 7 || r.MissingAfter == nil || r.MissingAfter.Count != 1 {
		t.Fatalf("report %+v", r)
	}
}

func TestSealTraceMissingFirstEpoch3Seal(t *testing.T) {
	w := twoRestores()
	delete(w.lost, "m7")
	r := w.check()
	if r.Proved != nil || r.StartUnproved != w.lost["m8"].Seal.Time {
		t.Fatalf("report %+v", r)
	}
}

// SealTwoRestores: the older branch is reported apart and certifies nothing.
func TestSealTwoRestores(t *testing.T) {
	r := twoRestores().check()
	if r.Proved == nil || r.Proved.Epoch != 3 || r.Proved.Seq != 8 || len(r.OlderBranches) != 1 || r.OlderBranches[0].Recovered != 2 {
		t.Fatalf("report %+v", r)
	}
}

func TestSealTraceArrivalOrder(t *testing.T) {
	w := twoRestores()
	want := w.check("l6", "l7", "m7", "m8")
	order := []string{"l6", "l7", "m7", "m8"}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 24 {
		rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		if got := w.check(order...); !reflect.DeepEqual(got, want) {
			t.Fatalf("order %v: %+v, want %+v", order, got, want)
		}
	}
}

// Two lost seals at one position of one epoch (a rollback outside the
// restore tool): nothing past their common ancestor is certified.
func TestSealTraceAmbiguousSameEpochPair(t *testing.T) {
	w := continued()
	w.seal("l8x", "l7", 1, 8, 1)
	r := w.check()
	if !r.Ambiguous || r.Proved == nil || r.Proved.Seq != 7 {
		t.Fatalf("report %+v", r)
	}
}

// SealReportNoDeviceBeyondProved: what returned is all proved, and changes
// after it on devices not yet back may still come.
func TestSealReportNoDeviceBeyondProved(t *testing.T) {
	w := newSealWorld()
	w.seal("l6", "b5", 1, 6, 1)
	r := w.check()
	if r.Proved == nil || r.Proved.Seq != 6 || r.MissingAfter != nil || r.UnseenAfter != r.Proved.Time {
		t.Fatalf("report %+v", r)
	}
}

// The lost server went back on two of the backup's commits: the backup
// holds changes the server later dropped.
func TestSealReportRolledBackInBackup(t *testing.T) {
	w := newSealWorld()
	w.seal("l4", ownDigest(3), 1, 4, 1)
	r := w.check()
	if r.Proved == nil || r.Proved.Seq != 4 || r.RolledBackInBackup == nil || r.RolledBackInBackup.From != 4000 || r.RolledBackInBackup.To != 5000 {
		t.Fatalf("report %+v", r)
	}
}

// ---- seals written by commits

func sealedFact(t *testing.T, op string, epoch, seq, index int64, outcome string) (map[string]any, []byte) {
	t.Helper()
	fact := map[string]any{"op_id": op, "type": "test.note"}
	receipt := map[string]any{"op_id": op, "outcome": outcome, "epoch": epoch, "seq": seq, "index": index, "normalized_time": int64(5)}
	b, err := contract.Canonical(receipt)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{"fact": fact, "receipt": receipt}, b
}

// SealSlotOnlyCommit, SealTwoVersionsOfOneOp, SealRecoveredOldPositionFact
// (PROTOCOL §17.12): every commit's seal is written with it and verifies; a
// slots-only commit has no members; a commit carrying one fact's original
// receipt and a later one lists both versions, and both are held once the
// later is kept as superseded; a recovered fact re-committed later with its
// original position is a member of the commit that committed it.
func TestSealsWrittenWithCommits(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	id := createAccounts(t, s, 1)[0]
	recovered, recoveredReceipt := sealedFact(t, "op-old", 1, 1, 0, "applied")
	original, originalReceipt := sealedFact(t, "op-two", 1, 2, 0, "rejected")
	later, laterReceipt := sealedFact(t, "op-two", 1, 4, 0, "applied")
	bodies := []CommitBody{
		{Slots: []any{map[string]any{"install_seq": int64(1)}}},
		{Accepted: []any{recovered}},
		{Accepted: []any{original, later}},
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		a := w.Account(id)
		if err := a.InsertFact(FactRow{OpID: "op-old", ContentHash: "h1", Fact: []byte(`{}`), Receipt: recoveredReceipt, Type: "test.note", TypeVersion: 1,
			Outcome: "applied", Frontier: "[]", Epoch: 1, Seq: 1}); err != nil {
			return err
		}
		return a.InsertFact(FactRow{OpID: "op-two", ContentHash: "h2", Fact: []byte(`{}`), Receipt: originalReceipt, Type: "test.note", TypeVersion: 1,
			Outcome: "rejected", Frontier: "[]", Epoch: 1, Seq: 2})
	}); err != nil {
		t.Fatal(err)
	}
	for _, b := range bodies {
		if err := s.Write(ctx, func(w *WriteTx) error { _, _, err := w.Account(id).AppendCommit(b); return err }); err != nil {
			t.Fatal(err)
		}
	}
	var seals []Seal
	var members [][]SealMember
	if err := s.Read(ctx, func(r *ReadTx) error {
		for seq := int64(1); seq <= 3; seq++ {
			sl, ms, ok, err := r.Account(id).SealOf(seq)
			if err != nil || !ok {
				t.Fatalf("no seal of commit %d: %v", seq, err)
			}
			if _, err := verifySeal(s.receiptKeys, id, sl, ms); err != nil {
				t.Fatalf("commit %d's seal does not verify", seq)
			}
			seals, members = append(seals, sl), append(members, ms)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seals[0].MemberCount != 0 || seals[1].PrevDigest != seals[0].Digest || seals[2].PrevDigest != seals[1].Digest {
		t.Fatalf("seals %+v", seals)
	}
	if len(members[1]) != 1 || members[1][0].ID != "op-old" || members[1][0].Version != ReceiptHash(recoveredReceipt) {
		t.Fatalf("the recovered fact's membership %+v", members[1])
	}
	if len(members[2]) != 2 || members[2][0].ID != "op-two" || members[2][1].ID != "op-two" || members[2][0].Version == members[2][1].Version {
		t.Fatalf("two versions of one op: %+v", members[2])
	}
	// Until the later receipt is kept, the archive holds only the
	// original's version of op-two: the later version is not held.
	if err := s.Write(ctx, func(w *WriteTx) error {
		for _, m := range members[2] {
			held, err := w.Account(id).holdsMember(m)
			if err != nil {
				return err
			}
			if want := m.Version != ReceiptHash(laterReceipt); held != want {
				t.Errorf("%+v held %v before the later receipt is kept; want %v", m, held, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, func(w *WriteTx) error {
		a := w.Account(id)
		if _, _, err := a.KeepSuperseded("op-two", 1, 4, 0, laterReceipt, [2]int64{1, 3}, 1); err != nil {
			return err
		}
		for _, m := range append(members[1], members[2]...) {
			if ok, err := a.holdsMember(m); err != nil || !ok {
				t.Errorf("%+v not held: %v", m, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// SupersededReceiptKeptForAdmittedFact (PROTOCOL §17.14, "Upload"): a
// superseded receipt version is kept with its metadata whatever the fact's
// current outcome; it changes what derivation reads (and so asks for one)
// only when it admits a fact no receipt admitted before.
func TestSupersededReceiptKeptForAdmittedFact(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	id := createAccounts(t, s, 1)[0]
	cases := []struct {
		op               string
		current, version string
		became           bool
	}{
		{"admitted", "applied", "applied", false},
		{"admitted-rejected-version", "applied", "rejected", false},
		{"rejected-admitted-version", "rejected", "applied", true},
		{"rejected", "rejected", "rejected", false},
	}
	for _, tc := range cases {
		_, cur := sealedFact(t, tc.op, 1, 2, 0, tc.current)
		_, ver := sealedFact(t, tc.op, 1, 3, 0, tc.version)
		if err := s.Write(ctx, func(w *WriteTx) error {
			a := w.Account(id)
			if err := a.InsertFact(FactRow{OpID: tc.op, ContentHash: "h", Fact: []byte(`{}`), Receipt: cur, Type: "test.note", TypeVersion: 1,
				Outcome: tc.current, Frontier: "[]", Epoch: 1, Seq: 2}); err != nil {
				return err
			}
			kept, became, err := a.KeepSuperseded(tc.op, 1, 3, 0, ver, [2]int64{1, 4}, 9)
			if err != nil {
				return err
			}
			if !kept || became != tc.became {
				t.Errorf("%s: kept %v, became %v, want %v", tc.op, kept, became, tc.became)
			}
			var admitted int
			var normalized int64
			if err := w.tx.QueryRow(`SELECT admitted, normalized_time FROM superseded_receipts WHERE account_id = ? AND op_id = ?`, id, tc.op).
				Scan(&admitted, &normalized); err != nil {
				return err
			}
			if (admitted == 1) != (tc.version != "rejected") || normalized != 5 {
				t.Errorf("%s: kept with admitted %d, normalized time %d", tc.op, admitted, normalized)
			}
			again, _, err := a.KeepSuperseded(tc.op, 1, 3, 0, ver, [2]int64{1, 4}, 9)
			if again {
				t.Errorf("%s: the same version kept twice", tc.op)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// Ambiguity certifies nothing past the true common ancestor (PROTOCOL
// §17.14): a competing seal whose own predecessor is off the chain (it left
// the chain earlier) stops certification there, and when its trail cannot
// be followed back to the chain, nothing past the fork is certified.
func TestSealTraceAmbiguousAncestorOffTheChain(t *testing.T) {
	w := continued() // (1,6) (1,7) (1,8) after the backup's head 5
	w.seal("l7b", "l6b", 1, 7, 1)
	w.seal("l8b", "l7b", 1, 8, 1) // another branch from the backup's head, its (1,6) missing
	if r := w.check(); !r.Ambiguous || r.Proved == nil || r.Proved.Seq != 5 {
		t.Fatalf("certified past the fork: %+v", r)
	}
	w = continued()
	w.seal("l8c", "l6", 1, 8, 1) // diverged after (1,6): their common ancestor
	if r := w.check(); !r.Ambiguous || r.Proved == nil || r.Proved.Seq != 6 {
		t.Fatalf("not certified to the common ancestor (1,6): %+v", r)
	}
}

// The seal report reads the restored log's commits from the log and, below
// the log floor, the commit index (PROTOCOL §17.3): a lost timeline that
// forks at a commit compaction moved to the index is traced and proved.
func TestSealReportReadsTheCommitIndex(t *testing.T) {
	ctx := context.Background()
	s := openTest(t, config{dataDir: t.TempDir()})
	id := createAccounts(t, s, 1)[0]
	for range 3 {
		if _, err := appendWithCallerRow(ctx, s, id); err != nil {
			t.Fatal(err)
		}
	}
	var logID string
	var d2 []byte
	if err := s.Write(ctx, func(w *WriteTx) error {
		a := w.Account(id)
		h, err := a.Head()
		if err != nil {
			return err
		}
		logID = h.LogID
		c, _, err := a.CommitHeader(2)
		if err != nil {
			return err
		}
		d2 = c.Digest
		_, _, _, err = a.DeleteLogBelowBudget(4, 1, 0, 100, 1<<20)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	digest := make([]byte, 32)
	digest[0] = 7
	md, _, _ := membersDigest(nil)
	lost := Seal{AccountID: id, LogID: logID, Epoch: 1, Seq: 3, Time: 5, Digest: hex.EncodeToString(digest), PrevDigest: hex.EncodeToString(d2),
		MembersDigest: md, KeyID: s.receiptKeys[0].ID}
	lost.MAC, _ = sealMAC(s.receiptKeys[0].Secret, lost)
	var rep SealReport
	if err := s.Write(ctx, func(w *WriteTx) error {
		if st, err := w.Account(id).StoreSeal(lost, nil); err != nil || st != "joined" {
			t.Fatalf("the lost seal: %q %v", st, err)
		}
		var err error
		rep, err = w.Account(id).SealReport(Revision{Epoch: 1, Seq: 3})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if rep.Proved == nil || rep.Proved.Seq != 3 || rep.StartUnproved != 0 {
		t.Fatalf("report %+v", rep)
	}
}

// The target is elected only among this restore's lost timeline: seals of
// an epoch before the backup head's (an earlier recovery's) are older
// branches, and with nothing else nothing is traced or certified past the
// backup's head.
func TestSealTargetOnlyFromThisRestore(t *testing.T) {
	w := continued() // lost seals at epoch 1
	var lost []LostSeal
	for _, l := range w.lost {
		lost = append(lost, l)
	}
	r := w.checkAt(Revision{Epoch: 2, Seq: 5}, lost) // the backup's head is at epoch 2
	if r.Traced || r.Proved == nil || r.Proved.Seq != 5 || r.MissingAfter != nil || len(r.OlderBranches) != 1 {
		t.Fatalf("report %+v", r)
	}
}
