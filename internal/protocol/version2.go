package protocol

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// Protocol 2's wire rules (PROTOCOL §17.1, §17.5, §17.8, §17.9).

// Protocol versions a request can carry (PROTOCOL §10.2, §17.1).
const (
	Version1   = 1
	Version2   = 2
	MaxVersion = Version2
)

// Bounds of protocol 2 (PROTOCOL §17.19).
const (
	HistoryWindowDays = 30
	historyWindow     = HistoryWindowDays * day
	day               = 24 * 60 * 60 * 1000 // ms
	MaxFrontierPage   = 4096
	MaxSnapshotKeys   = 20000
)

var errVersionUnsupported = protoErr(426, "version_unsupported",
	"This app needs updating: this account's history is kept in protocol 2.")

// VersionGate refuses a protocol-1 request to a compacted account (PROTOCOL
// §17.1): its old app pauses sync with "This app needs updating" and keeps
// everything. Before the account's first compaction every version is
// served.
func VersionGate(acct interface {
	CompactionState() (storage.CompactionState, bool, error)
}, version int) error {
	if version >= Version2 {
		return nil
	}
	if _, compacted, err := acct.CompactionState(); err != nil || !compacted {
		return err
	}
	return errVersionUnsupported
}

// ---- the sync stamp (PROTOCOL §17.8)

// StampMAC is a stamp's MAC: lowercase hex of HMAC-SHA256(stamp_key,
// UTF-8(JCS(stamp without mac))), stamp_key = HMAC-SHA256(receipt key,
// "nottennapod sync stamp").
func StampMAC(secret []byte, body map[string]any) (string, error) {
	c, err := contract.Canonical(body)
	if err != nil {
		return "", err
	}
	k := hmac.New(sha256.New, secret)
	k.Write([]byte("nottennapod sync stamp"))
	m := hmac.New(sha256.New, k.Sum(nil))
	m.Write(c)
	return hex.EncodeToString(m.Sum(nil)), nil
}

// issueStamp signs the stamp of a library's head at now with the server's
// current receipt key.
func issueStamp(key storage.ReceiptKey, accountID string, head storage.Head, now int64) (map[string]any, error) {
	body := map[string]any{"account_id": accountID, "log_id": head.LogID, "head_seq": head.Seq, "time": now, "key_id": key.ID}
	mac, err := StampMAC(key.Secret, body)
	if err != nil {
		return nil, err
	}
	body["mac"] = mac
	return body, nil
}

// StampTime returns a presented stamp's time when it counts: its MAC
// verifies under the receipt key it names, and it names this account and
// library. Any other stamp counts as absent (PROTOCOL §17.8), never as an
// error.
func StampTime(keys []storage.ReceiptKey, stamp map[string]any, accountID, logID string) (int64, bool) {
	if len(stamp) != 6 {
		return 0, false
	}
	body := map[string]any{}
	for _, k := range []string{"account_id", "log_id", "head_seq", "time", "key_id"} {
		v, ok := stamp[k]
		if !ok {
			return 0, false
		}
		body[k] = v
	}
	mac, _ := stamp["mac"].(string)
	kid, _ := body["key_id"].(string)
	t, ok1 := integer(body["time"])
	_, ok2 := integer(body["head_seq"])
	if !ok1 || !ok2 || body["account_id"] != accountID || body["log_id"] != logID {
		return 0, false
	}
	for _, k := range keys {
		if k.ID != kid {
			continue
		}
		want, err := StampMAC(k.Secret, body)
		if err == nil && hmac.Equal([]byte(want), []byte(mac)) {
			return t, true
		}
	}
	return 0, false
}

// ---- absence (PROTOCOL §17.9)

// History is how a request's cursor is checked against the account's
// bounded history after the lineage checks (PROTOCOL §17.9).
type History int

const (
	// CheckedRequest: a push without stale, a pull without reconnect, an
	// upgrade snapshot: refused for an old stamp or a cursor below the log
	// floor.
	CheckedRequest History = iota
	// FloorOnly: a reconnect pull, never checked for absence; a cursor below
	// the log floor is still refused.
	FloorOnly
	// Unchecked: a push carrying stale consent.
	Unchecked
)

// Absence is what PROTOCOL §17.9 decides for a checked request: nothing
// (Reason ""), or a 410 history_expired reason with the day counts its log
// line uses.
type Absence struct {
	Reason                      string // "", "away", "outage" or "floor"
	Days, AwayDays, Unavailable *int64 // nil without a stamp that counted
}

// AbsenceFor applies the rule: a counted stamp older than 30 days answers
// away when its away time (the time since it less the server's downtime
// in that span) is more than 30 days and outage otherwise; else a cursor
// below the log floor answers floor, with or without a stamp. down is the
// downtime between the stamp's time and now (ms).
func AbsenceFor(now int64, stamp *int64, down int64, belowFloor bool) Absence {
	var a Absence
	if stamp != nil {
		days, away, unavail := (now-*stamp)/day, (now-*stamp-down)/day, down/day
		a.Days, a.AwayDays, a.Unavailable = &days, &away, &unavail
		if now-*stamp > historyWindow {
			a.Reason = "outage"
			if now-*stamp-down > historyWindow {
				a.Reason = "away"
			}
		}
	}
	if a.Reason == "" && belowFloor {
		a.Reason = "floor"
	}
	if a.Reason == "" {
		return Absence{}
	}
	return a
}

// historyReader is what checking a cursor reads.
type historyReader interface {
	lineageReader
	Installation(installID string) (storage.Installation, error)
	CommitTime(seq int64) (int64, error)
	Downtime(from, to int64) (int64, error)
}

// cursorCheck is a request's cursor as checked after its lineage.
type cursorCheck struct {
	keys      []storage.ReceiptKey
	accountID string
	installID string
	cursor    contract.Cursor
	acked     int64
	consumed  int64
	history   History
	stamp     map[string]any // the presented sync_stamp (nil: none)
	now       int64
}

// checkCursor runs the lineage checks (PROTOCOL §6.3, §17.5) and then, on a
// compacted account, the history checks of §17.9: 410 history_expired with
// the reconnection's body.
func checkCursor(acct historyReader, c cursorCheck) error {
	below, err := lineage(acct, c.cursor, c.acked, c.consumed)
	if err != nil || c.history == Unchecked {
		return err
	}
	cs, compacted, err := acct.CompactionState()
	if err != nil || !compacted {
		return err // no request is checked for absence before the first compaction
	}
	var stamp *int64
	var down int64
	if c.history == CheckedRequest {
		if t, ok := StampTime(c.keys, c.stamp, c.accountID, c.cursor.LogID); ok {
			stamp = &t
			if down, err = acct.Downtime(t, c.now); err != nil {
				return err
			}
		}
	}
	a := AbsenceFor(c.now, stamp, down, below)
	if a.Reason == "" {
		return nil
	}
	inst, err := acct.Installation(c.installID)
	if err != nil {
		return err
	}
	floorTime, err := acct.CommitTime(cs.FloorSeq)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return err
	}
	body := map[string]any{"reason": a.Reason, "last_synced_at": nullable(inst.LastSyncedAt), "days": nullable(a.Days),
		"away_days": nullable(a.AwayDays), "unavailable_days": nullable(a.Unavailable), "floor_time": floorTime, "floor_seq": cs.FloorSeq,
		"window_days": HistoryWindowDays, "install_watermark": c.consumed}
	return &Error{Status: 410, Code: "history_expired", Message: "This library has been away from the server; it reconnects by itself.", Extra: body}
}

func nullable(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

// libraryError adds the account's current library to a protocol-2
// lineage_unknown (PROTOCOL §17.16), so a device still signed in learns
// which library the account now has.
func libraryError(err error, version int, acct interface {
	Library() (storage.Library, error)
}) error {
	var pe *Error
	if version < Version2 || !errors.As(err, &pe) || pe.Code != "lineage_unknown" {
		return err
	}
	lib, lerr := acct.Library()
	if lerr != nil {
		return lerr
	}
	out := *pe
	out.Extra = map[string]any{"library": lib.Value()}
	return &out
}

// ---- last synchronized (PROTOCOL §17.8)

// issueAt issues the stamp of the head a protocol-2 pull, state snapshot
// or read response reached, with the floor a compacted account's answer
// carries: the one place stamps are signed (PROTOCOL §17.8, §17.10,
// §17.11).
func issueAt(acct interface {
	CompactionState() (storage.CompactionState, bool, error)
}, key storage.ReceiptKey, accountID string, head storage.Head, now int64) (stamp, floor map[string]any, issued *storage.IssuedStamp, err error) {
	if stamp, err = issueStamp(key, accountID, head, now); err != nil {
		return nil, nil, nil, err
	}
	issued = &storage.IssuedStamp{LogID: head.LogID, Epoch: head.Epoch, Seq: head.Seq, Time: now}
	if cs, compacted, err := acct.CompactionState(); err != nil {
		return nil, nil, nil, err
	} else if compacted {
		floor = map[string]any{"recovery_floor": []any{cs.F[0], cs.F[1]}, "horizon": cs.Horizon}
	}
	return stamp, floor, issued, nil
}

// syncNote is the bookkeeping a request calls for, nil when it changes
// nothing for the installation as read: the one place a presented cursor
// acknowledges and an issued stamp is recorded (written by
// storage.AccountTx.NoteSync, in the request's own transaction or after a
// read by noteSync).
func syncNote(acct interface {
	Installation(installID string) (storage.Installation, error)
}, installID string, presented *contract.Cursor, issued *storage.IssuedStamp) (*storage.SyncNote, error) {
	n := storage.SyncNote{Issued: issued}
	if presented != nil {
		h := storage.Head{LogID: presented.LogID, Epoch: presented.Epoch, Seq: presented.Seq, Digest: presented.Digest}
		n.Presented = &h
	}
	if n.Presented == nil && n.Issued == nil {
		return nil, nil
	}
	inst, err := acct.Installation(installID)
	if err != nil || !n.Due(inst) {
		return nil, err
	}
	return &n, nil
}

// noteSync writes a read's stamp bookkeeping in a short write of its own
// after the answer is ready. It is skipped while long sync work holds the
// writer (PROTOCOL §17.20: bookkeeping never waits for it): the next
// stamp is issued again, and an acknowledgement waits for a later request.
func (s *Service) noteSync(ctx context.Context, accountID, installID string, n *storage.SyncNote) {
	if n == nil || s.SyncWriteRunning(accountID, installID) {
		return
	}
	if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		return tx.Account(accountID).NoteSync(installID, *n)
	}); err != nil && ctx.Err() == nil {
		slog.Warn("sync: the stamp's bookkeeping was not written; the next exchange writes it", "account", accountID, "install_id", installID,
			"error", err)
	}
}

// ViewStamp is the sync stamp of a protocol-2 browser's read-API response
// whose view is at head (PROTOCOL §17.8): issued when head is the
// account's current head (nil otherwise). presented is the cursor the
// browser itself sent (GET /v1/read/frontier's; nil for the other views,
// whose head the server chose), the only one that acknowledges a stamp.
func (s *Service) ViewStamp(ctx context.Context, accountID, installID string, head contract.Cursor, presented *contract.Cursor) (map[string]any, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	now := s.Now().UnixMilli()
	var stamp map[string]any
	var n *storage.SyncNote
	err = s.Store.Read(ctx, func(r *storage.ReadTx) error {
		acct := r.Account(accountID)
		current, err := acct.Head()
		if err != nil {
			return err
		}
		var issued *storage.IssuedStamp
		if current.LogID == head.LogID && current.Epoch == head.Epoch && current.Seq == head.Seq && bytesEqual(current.Digest, head.Digest) {
			if stamp, _, issued, err = issueAt(acct, keys[0], accountID, current, now); err != nil {
				return err
			}
		}
		n, err = syncNote(acct, installID, presented, issued)
		return err
	})
	if err != nil {
		return nil, err
	}
	s.noteSync(ctx, accountID, installID, n)
	return stamp, nil
}

func bytesEqual(a, b []byte) bool { return hmac.Equal(a, b) }
