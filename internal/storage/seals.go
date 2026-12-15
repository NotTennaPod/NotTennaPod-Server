package storage

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// Commit seals (PROTOCOL §17.12) and what recovery proves with them
// (PROTOCOL §17.14, "Seals: what recovery proves").
//
// Every commit's seal is written in the commit's transaction (AppendCommit):
// the commit's position, time, digest and its predecessor's, and the
// digest of its members, the entries first committed there, each named
// with the hash of its canonical receipt or decision. Seals live in the
// evidence store with their member lists. After a restore, recovering
// devices upload the seals they hold; those that verify and are not
// commits of the restored log are the lost timeline's, and the checker
// traces and proves it from them.

// SealMember is a member of a commit's seal.
type SealMember struct {
	Kind    string `json:"kind"` // "fact" or "decision"
	ID      string `json:"id"`
	Version string `json:"version"` // the receipt's or decision's hash
}

// Seal is a commit's signed seal.
type Seal struct {
	AccountID     string `json:"account_id"`
	LogID         string `json:"log_id"`
	Epoch         int64  `json:"epoch"`
	Seq           int64  `json:"seq"`
	Time          int64  `json:"time"`
	Digest        string `json:"digest"`
	PrevDigest    string `json:"prev_digest"`
	MembersDigest string `json:"members_digest"`
	MemberCount   int64  `json:"member_count"`
	KeyID         string `json:"key_id"`
	MAC           string `json:"mac"`
}

// value is the seal's JSON value, without its MAC.
func (s Seal) value() map[string]any {
	return map[string]any{"account_id": s.AccountID, "log_id": s.LogID, "epoch": s.Epoch, "seq": s.Seq, "time": s.Time, "digest": s.Digest,
		"prev_digest": s.PrevDigest, "members_digest": s.MembersDigest, "member_count": s.MemberCount, "key_id": s.KeyID}
}

// Value is the seal as a JSON value, with its MAC (a pull page's item).
func (s Seal) Value() map[string]any {
	v := s.value()
	v["mac"] = s.MAC
	return v
}

// sealMAC is the seal's MAC under the receipt key.
func sealMAC(receiptKey []byte, s Seal) (string, error) {
	body, err := contract.Canonical(s.value())
	if err != nil {
		return "", err
	}
	k := hmac.New(sha256.New, receiptKey)
	k.Write([]byte("nottennapod commit seal"))
	m := hmac.New(sha256.New, k.Sum(nil))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil)), nil
}

// membersValue is a member list as a JSON value, sorted by (kind, id), then
// version (one commit may carry a fact's original receipt and a later one).
func membersValue(members []SealMember) []any {
	sorted := slices.Clone(members)
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		return a.Kind < b.Kind || a.Kind == b.Kind && (a.ID < b.ID || a.ID == b.ID && a.Version < b.Version)
	})
	out := make([]any, 0, len(sorted))
	for _, m := range sorted {
		out = append(out, map[string]any{"kind": m.Kind, "id": m.ID, "version": m.Version})
	}
	return out
}

// membersDigest is the digest of a member list.
func membersDigest(members []SealMember) (string, []byte, error) {
	canon, err := contract.Canonical(membersValue(members))
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:]), canon, nil
}

// commitMembers are a commit body's members: its accepted entries by their
// receipts and its decisions by their bodies.
func commitMembers(body CommitBody) ([]SealMember, error) {
	var out []SealMember
	for _, a := range body.Accepted {
		entry, _ := a.(map[string]any)
		receipt, _ := entry["receipt"].(map[string]any)
		id, _ := receipt["op_id"].(string)
		if id == "" {
			if fact, ok := entry["fact"].(map[string]any); ok {
				id, _ = fact["op_id"].(string)
			}
		}
		canon, err := contract.Canonical(receipt)
		if err != nil || id == "" {
			return nil, fmt.Errorf("storage: a commit's accepted entry has no receipt to seal: %v", err)
		}
		out = append(out, SealMember{Kind: "fact", ID: id, Version: ReceiptHash(canon)})
	}
	for _, d := range body.Decisions {
		decision, _ := d.(map[string]any)
		id, _ := decision["decision_id"].(string)
		canon, err := contract.Canonical(decision)
		if err != nil || id == "" {
			return nil, fmt.Errorf("storage: a commit's decision cannot be sealed: %v", err)
		}
		out = append(out, SealMember{Kind: "decision", ID: id, Version: ReceiptHash(canon)})
	}
	return out, nil
}

// writeSeal seals the commit just appended at rev, in its transaction.
func (a *AccountTx) writeSeal(logID string, rev Revision, prev, digest []byte, time int64, body CommitBody) error {
	keys := a.w.store.receiptKeys
	if a.w.store.archiveStore != nil {
		keys = a.w.store.archiveStore.receiptKeys
	}
	if len(keys) == 0 {
		return errors.New("storage: a commit's seal needs the server's receipt keys")
	}
	members, err := commitMembers(body)
	if err != nil {
		return err
	}
	md, canon, err := membersDigest(members)
	if err != nil {
		return err
	}
	s := Seal{AccountID: a.id, LogID: logID, Epoch: rev.Epoch, Seq: rev.Seq, Time: time, Digest: hex.EncodeToString(digest),
		PrevDigest: hex.EncodeToString(prev), MembersDigest: md, MemberCount: int64(len(members)), KeyID: keys[0].ID}
	if s.MAC, err = sealMAC(keys[0].Secret, s); err != nil {
		return err
	}
	return a.putSeal(s, canon, true)
}

func (a *AccountTx) putSeal(s Seal, members []byte, own bool) error {
	sealJSON, err := contract.Canonical(s.Value())
	if err != nil {
		return err
	}
	digest, _ := hex.DecodeString(s.Digest)
	_, err = a.w.tx.ExecContext(a.w.ctx, `INSERT INTO seals (account_id, digest, log_id, epoch, seq, time, seal, members, own)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (account_id, digest) DO NOTHING`, a.id, digest, s.LogID, s.Epoch, s.Seq, s.Time,
		sealJSON, members, own)
	return err
}

// ErrSealInvalid reports an uploaded seal whose MAC does not verify, whose
// members do not hash to its digest, or that names another account.
var ErrSealInvalid = errors.New("storage: the seal does not verify")

// verifySeal checks a seal's MAC with the server's keys and its members
// against its digest; it returns the members' canonical bytes.
func verifySeal(keys []ReceiptKey, accountID string, s Seal, members []SealMember) ([]byte, error) {
	if s.AccountID != accountID {
		return nil, ErrSealInvalid
	}
	var key []byte
	for _, k := range keys {
		if k.ID == s.KeyID {
			key = k.Secret
		}
	}
	if key == nil {
		return nil, ErrSealInvalid
	}
	mac, err := sealMAC(key, s)
	if err != nil || !hmac.Equal([]byte(mac), []byte(s.MAC)) {
		return nil, ErrSealInvalid
	}
	if checkSealMembers(members, s.MemberCount) != nil {
		return nil, ErrSealInvalid
	}
	md, canon, err := membersDigest(members)
	if err != nil || md != s.MembersDigest {
		return nil, ErrSealInvalid
	}
	return canon, nil
}

// checkSealMembers checks a seal's member list as PROTOCOL §17.12 writes
// it: count members, each a fact or a decision, sorted by (kind, id,
// version) with none repeated.
func checkSealMembers(members []SealMember, count int64) error {
	if int64(len(members)) != count {
		return ErrSealInvalid
	}
	for i, m := range members {
		if m.Kind != "fact" && m.Kind != "decision" {
			return ErrSealInvalid
		}
		if i > 0 {
			p := members[i-1]
			if !(p.Kind < m.Kind || p.Kind == m.Kind && (p.ID < m.ID || p.ID == m.ID && p.Version < m.Version)) {
				return ErrSealInvalid
			}
		}
	}
	return nil
}

// StoreSeal keeps a seal a recovering device uploads (PROTOCOL §17.14,
// "Upload"): "joined" when it verifies and is new, "known" when the server
// already holds it (its own commit's, or one uploaded before), and
// ErrSealInvalid otherwise. It changes no derived state.
func (a *AccountTx) StoreSeal(s Seal, members []SealMember) (string, error) {
	canon, err := verifySeal(a.w.store.receiptKeys, a.id, s, members)
	if err != nil {
		return "", err
	}
	digest, err := hex.DecodeString(s.Digest)
	if err != nil {
		return "", ErrSealInvalid
	}
	var n int
	if err := a.w.tx.QueryRowContext(a.w.ctx, `SELECT EXISTS (SELECT 1 FROM seals WHERE account_id = ? AND digest = ?)`, a.id, digest).Scan(&n); err != nil {
		return "", err
	}
	if c, ok, err := a.CommitHeader(s.Seq); err != nil {
		return "", err
	} else if n == 1 || ok && bytes.Equal(c.Digest, digest) {
		return "known", nil
	}
	return "joined", a.putSeal(s, canon, false)
}

// SealOf returns the server's seal of the account's commit at seq, with its
// members (false: none kept): the seal of the commit the chain holds at seq,
// in the log or, below its floor, in the commit index.
func (a *AccountReader) SealOf(seq int64) (Seal, []SealMember, bool, error) {
	var sealJSON, members []byte
	err := a.r.tx.QueryRowContext(a.r.ctx, `SELECT seal, members FROM seals WHERE account_id = ?1 AND seq = ?2 AND own = 1
		AND digest = COALESCE((SELECT digest FROM log_commits WHERE account_id = ?1 AND seq = ?2),
			(SELECT digest FROM commit_index WHERE account_id = ?1 AND seq = ?2))`, a.id, seq).Scan(&sealJSON, &members)
	if errors.Is(err, sql.ErrNoRows) {
		return Seal{}, nil, false, nil
	} else if err != nil {
		return Seal{}, nil, false, err
	}
	s, ms, err := decodeSeal(sealJSON, members)
	return s, ms, err == nil, err
}

func decodeSeal(sealJSON, members []byte) (Seal, []SealMember, error) {
	var s Seal
	if err := jsonUnmarshalStrict(sealJSON, &s); err != nil {
		return Seal{}, nil, err
	}
	var ms []SealMember
	if err := jsonUnmarshalStrict(members, &ms); err != nil {
		return Seal{}, nil, err
	}
	return s, ms, nil
}

// ---- the checker (PROTOCOL §17.14, "Seals: what recovery proves")

// SealPoint is a commit on a traced chain.
type SealPoint struct {
	Epoch int64 `json:"epoch"`
	Seq   int64 `json:"seq"`
	Time  int64 `json:"time"`
}

// SealSpan is a span of time.
type SealSpan struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

// SealBranch is an older lost branch.
type SealBranch struct {
	From      int64 `json:"from"`
	To        int64 `json:"to"`
	Recovered int   `json:"recovered"`
}

// SealCount is a count of changes after a time.
type SealCount struct {
	Time  int64 `json:"time"`
	Count int   `json:"count"`
}

// SealReport is the recovery report (PROTOCOL §17.14, "The report").
type SealReport struct {
	Proved             *SealPoint   `json:"proved"`
	MissingAfter       *SealCount   `json:"missing_after,omitempty"`
	UnseenAfter        int64        `json:"unseen_after"`
	StartUnproved      int64        `json:"start_unproved,omitempty"`
	Ambiguous          bool         `json:"ambiguous,omitempty"`
	OlderBranches      []SealBranch `json:"older_branches,omitempty"`
	RolledBackInBackup *SealSpan    `json:"rolled_back_in_backup,omitempty"`
	LostOtherDevices   int          `json:"lost_other_devices"`
	// Traced: returned devices presented lost seals, so the report traces
	// a lost timeline (without any, it states only the backup's head).
	Traced bool `json:"-"`
}

// OwnCommit is a commit of the restored log (the backup's, up to its head).
type OwnCommit struct {
	Epoch  int64
	Digest string
	Time   int64
}

// LostSeal is a verified seal that is no commit of the restored log, with
// its members.
type LostSeal struct {
	Seal    Seal
	Members []SealMember
}

// CheckSeals traces and proves the lost timeline from the seals held
// (PROTOCOL §17.14): own looks up a commit of the restored log (its
// commits up to the backup's head hB), lost are the verified lost seals of
// the account's library, and held says whether the server holds a member
// (a fact with that current or superseded receipt version, a decision with
// that body). The target is the latest lost seal of this restore's lost
// timeline (an epoch at or after hB's): a seal an earlier recovery
// uploaded, of an earlier epoch, only shows as an older branch. It is a
// function of what is held, so the order seals arrived in never changes it.
func CheckSeals(own func(seq int64) (OwnCommit, bool), hB Revision, lost []LostSeal, held func(SealMember) bool) SealReport {
	var rep SealReport
	head, _ := own(hB.Seq)
	rep.UnseenAfter = head.Time
	rep.Proved = &SealPoint{Epoch: head.Epoch, Seq: hB.Seq, Time: head.Time}
	// ownAt is the restored log's commit at seq if its digest is digest.
	ownAt := func(seq int64, digest string) (OwnCommit, bool) {
		if seq < 0 || seq > hB.Seq {
			return OwnCommit{}, false
		}
		c, ok := own(seq)
		return c, ok && c.Digest == digest
	}
	byDigest := map[string]*LostSeal{}
	byPosition := map[[2]int64][]*LostSeal{}
	var target *LostSeal
	for i := range lost {
		l := &lost[i]
		byDigest[l.Seal.Digest] = l
		p := [2]int64{l.Seal.Epoch, l.Seal.Seq}
		byPosition[p] = append(byPosition[p], l)
		if l.Seal.Epoch < hB.Epoch {
			continue // an earlier timeline's: never the target
		}
		// The latest; ties at its position broken by digest (ambiguity is
		// reported below).
		if target == nil || l.Seal.Epoch > target.Seal.Epoch || l.Seal.Epoch == target.Seal.Epoch &&
			(l.Seal.Seq > target.Seal.Seq || l.Seal.Seq == target.Seal.Seq && l.Seal.Digest < target.Seal.Digest) {
			target = l
		}
	}
	// The target chain, backwards to the restored log: the fork f.
	var chain []*LostSeal
	fork := int64(-1)
	chainIndex := map[string]int{}
	for cur := target; cur != nil; {
		chain = append(chain, cur)
		chainIndex[cur.Seal.Digest] = -1
		prevSeq := cur.Seal.Seq - 1
		if _, ok := ownAt(prevSeq, cur.Seal.PrevDigest); ok {
			fork = prevSeq
			break
		}
		next, ok := byDigest[cur.Seal.PrevDigest]
		if !ok || next.Seal.Seq != prevSeq {
			break // a missing link: nothing on the chain is certified
		}
		if _, seen := chainIndex[next.Seal.Digest]; seen {
			break
		}
		cur = next
	}
	slices.Reverse(chain)
	for i, c := range chain {
		chainIndex[c.Seal.Digest] = i
	}
	// Older branches: every other lost seal, grouped by its chain.
	branches := map[string]*SealBranch{}
	var roots []string
	for i := range lost {
		l := &lost[i]
		if _, on := chainIndex[l.Seal.Digest]; on {
			continue
		}
		root := l
		for {
			p, ok := byDigest[root.Seal.PrevDigest]
			if !ok || p.Seal.Seq != root.Seal.Seq-1 {
				break
			}
			if _, on := chainIndex[p.Seal.Digest]; on {
				break
			}
			root = p
		}
		b, ok := branches[root.Seal.Digest]
		if !ok {
			b = &SealBranch{From: root.Seal.Time, To: root.Seal.Time}
			branches[root.Seal.Digest] = b
			roots = append(roots, root.Seal.Digest)
		}
		b.From, b.To = min(b.From, l.Seal.Time), max(b.To, l.Seal.Time)
		for _, m := range l.Members {
			if held(m) {
				b.Recovered++
			}
		}
	}
	sort.Strings(roots)
	for _, r := range roots {
		rep.OlderBranches = append(rep.OlderBranches, *branches[r])
	}
	sort.SliceStable(rep.OlderBranches, func(i, j int) bool { return rep.OlderBranches[i].From < rep.OlderBranches[j].From })
	if target == nil {
		return rep // no device returned this restore's lost timeline
	}
	rep.Traced = true
	rep.UnseenAfter = target.Seal.Time
	if fork < 0 {
		rep.Proved = nil
		rep.StartUnproved = chain[0].Seal.Time
		return rep
	}
	if fork < hB.Seq {
		next, _ := own(fork + 1)
		rep.RolledBackInBackup = &SealSpan{From: next.Time, To: head.Time}
	}
	// Ambiguity: another lost seal at a chain member's position, of the
	// same epoch: nothing past their common ancestor is certified. The
	// ancestor is found by following the other seal's predecessors back to
	// the chain; one that reaches the restored log, or whose trail breaks,
	// leaves nothing certified past the fork.
	limit := len(chain)
	for i, c := range chain {
		for _, other := range byPosition[[2]int64{c.Seal.Epoch, c.Seal.Seq}] {
			if other == c {
				continue
			}
			rep.Ambiguous = true
			ancestor := -1 // the fork
			seen := map[string]bool{}
			for cur := other; ; {
				if k, on := chainIndex[cur.Seal.PrevDigest]; on && k < i {
					ancestor = k
					break
				}
				next, ok := byDigest[cur.Seal.PrevDigest]
				if !ok || seen[next.Seal.Digest] {
					break
				}
				seen[next.Seal.Digest] = true
				cur = next
			}
			limit = min(limit, ancestor+1)
		}
	}
	// Completeness forward from f: the proved position ends the unbroken
	// run of complete steps.
	f, _ := own(fork)
	rep.Proved = &SealPoint{Epoch: f.Epoch, Seq: fork, Time: f.Time}
	missing := 0
	broken := false
	for i, c := range chain {
		complete := i < limit
		absent := 0
		for _, m := range c.Members {
			if !held(m) {
				absent++
			}
		}
		if absent > 0 {
			complete = false
		}
		if complete && !broken {
			rep.Proved = &SealPoint{Epoch: c.Seal.Epoch, Seq: c.Seal.Seq, Time: c.Seal.Time}
			continue
		}
		broken = true
		missing += absent
	}
	if missing > 0 || rep.Proved.Seq != target.Seal.Seq || rep.Proved.Epoch != target.Seal.Epoch {
		rep.MissingAfter = &SealCount{Time: rep.Proved.Time, Count: missing}
	}
	rep.LostOtherDevices = missing
	return rep
}

// SealReport checks the account's seals after a restore to a backup whose
// head was hB (PROTOCOL §17.14): the restored log up to hB (its commits'
// headers from the log and, below the log floor, the commit index:
// CommitHeader), the lost seals devices uploaded for the account's current
// library, and the entries the archive holds.
func (a *AccountTx) SealReport(hB Revision) (SealReport, error) {
	ctx, tx := a.w.ctx, a.w.tx
	head, err := a.Head()
	if err != nil {
		return SealReport{}, err
	}
	var lookupErr error
	own := func(seq int64) (OwnCommit, bool) {
		if seq == 0 {
			return OwnCommit{Digest: hex.EncodeToString(contract.GenesisDigest)}, true
		}
		c, ok, err := a.CommitHeader(seq)
		if err != nil {
			lookupErr = err
		}
		return OwnCommit{Epoch: c.Epoch, Digest: hex.EncodeToString(c.Digest), Time: c.Time}, ok
	}
	var lost []LostSeal
	rows, err := tx.QueryContext(ctx, `SELECT seal, members FROM seals WHERE account_id = ? AND log_id = ? AND own = 0 ORDER BY epoch, seq, digest`,
		a.id, head.LogID)
	if err != nil {
		return SealReport{}, err
	}
	for rows.Next() {
		var sj, mj []byte
		if err := rows.Scan(&sj, &mj); err != nil {
			rows.Close()
			return SealReport{}, err
		}
		s, ms, err := decodeSeal(sj, mj)
		if err != nil {
			rows.Close()
			return SealReport{}, err
		}
		lost = append(lost, LostSeal{Seal: s, Members: ms})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return SealReport{}, err
	}
	// A seal of a commit the restored log holds is not lost.
	kept := lost[:0]
	for _, l := range lost {
		if c, ok := own(l.Seal.Seq); !(ok && l.Seal.Seq <= hB.Seq && c.Digest == l.Seal.Digest) {
			kept = append(kept, l)
		}
	}
	rep := CheckSeals(own, hB, kept, func(m SealMember) bool {
		ok, err := a.holdsMember(m)
		return err == nil && ok
	})
	return rep, lookupErr
}

// holdsMember reports whether the archive holds a seal's member: a fact
// whose current or superseded receipt has its version, or a decision whose
// body has; while holding (HoldJoins), what a pending derivation holds too.
func (a *AccountTx) holdsMember(m SealMember) (bool, error) {
	ctx, tx := a.w.ctx, a.w.tx
	var q string
	switch m.Kind {
	case "fact":
		q = `SELECT receipt_hash, receipt FROM ` + a.archive("facts") + ` WHERE account_id = ?1 AND op_id = ?2
			UNION ALL SELECT receipt_hash, receipt FROM ` + a.archive("superseded_receipts") + ` WHERE account_id = ?1 AND op_id = ?2`
	case "decision":
		q = `SELECT '', decision FROM ` + a.archive("decisions") + ` WHERE account_id = ?1 AND decision_id = ?2`
	default:
		return false, nil
	}
	rows, err := tx.QueryContext(ctx, q, a.id, m.ID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var hash string
		var body []byte
		if err := rows.Scan(&hash, &body); err != nil {
			return false, err
		}
		if hash == "" && body != nil {
			hash = ReceiptHash(body)
		}
		if strings.EqualFold(hash, m.Version) {
			return true, nil
		}
	}
	return false, rows.Err()
}

// jsonUnmarshalStrict decodes JSON stored by this package.
func jsonUnmarshalStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// SealEarlierCommits writes the seals of the account's commits after
// `after` that have none, oldest first, at most limit of them (PROTOCOL
// §17.17 step 9: the commits from before seals were written with each
// commit); each is the seal its commit's own transaction writes now, at
// its commit time. It reports how many it wrote; fewer than limit means
// none is left.
func (a *AccountTx) SealEarlierCommits(after Revision, limit int) (int, error) {
	h, err := a.Head()
	if err != nil {
		return 0, err
	}
	rows, err := a.w.tx.QueryContext(a.w.ctx, `SELECT c.seq, c.epoch, c.digest, c.commit_json, c.committed_at
		FROM log_commits c WHERE c.account_id = ? AND c.seq > ?
		AND NOT EXISTS (SELECT 1 FROM seals s WHERE s.account_id = c.account_id AND s.digest = c.digest) ORDER BY c.seq LIMIT ?`, a.id, after.Seq, limit)
	if err != nil {
		return 0, err
	}
	type pending struct {
		rev          Revision
		digest, prev []byte
		body         CommitBody
		time         int64
	}
	var list []pending
	for rows.Next() {
		var p pending
		var raw []byte
		if err := rows.Scan(&p.rev.Seq, &p.rev.Epoch, &p.digest, &raw, &p.time); err != nil {
			rows.Close()
			return 0, err
		}
		v, err := contract.DecodeJSON(raw)
		if err != nil {
			rows.Close()
			return 0, fmt.Errorf("storage: commit %d: %w", p.rev.Seq, err)
		}
		c, _ := v.(map[string]any)
		accepted, _ := c["accepted"].([]any)
		decisions, _ := c["decisions"].([]any)
		p.body = CommitBody{Accepted: accepted, Decisions: decisions}
		list = append(list, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, p := range list {
		if p.prev, err = a.CommitDigest(p.rev.Seq - 1); err != nil {
			return 0, err
		}
		if err := a.writeSeal(h.LogID, p.rev, p.prev, p.digest, p.time, p.body); err != nil {
			return 0, err
		}
	}
	return len(list), nil
}
