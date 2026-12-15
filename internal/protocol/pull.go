package protocol

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

var errBadToken = protoErr(400, "invalid_request", "The page token is not valid.")

// PullRequest is a decoded pull.
type PullRequest struct {
	AccountID       string
	Cursor          contract.Cursor
	InstallID       string
	AckedInstallSeq int64
	Page            string
	Limit           int
	// AuthorizeRead checks the caller again in the read that serves the
	// page (nil: none): a revocation after authentication wins.
	AuthorizeRead AuthorizeRead
	// Protocol 2 (PROTOCOL §17.10): the request's version, the stamp it
	// presents (nil: none) and whether it reconnects after a
	// history_expired (not checked for absence).
	Protocol  int
	SyncStamp map[string]any
	Reconnect bool
	// PrunedThrough is the recovery floor the client last applied: the cut
	// answers the pull serves follow it (PROTOCOL §17.12).
	PrunedThrough *[2]int64
}

// PullResponse is one page.
type PullResponse struct {
	View             string `json:"-"`
	Head             string `json:"head"`
	From             string `json:"from"`
	HasMore          bool   `json:"has_more"`
	Next             string `json:"next,omitempty"`
	InstallWatermark int64  `json:"install_watermark"`
	Items            []any  `json:"items"`
	// The last page at the head of a protocol-2 pull (PROTOCOL §17.10):
	// the stamp, and on a compacted account the floor.
	SyncStamp map[string]any `json:"-"`
	Floor     map[string]any `json:"-"`
	// noted is the installation's stamp bookkeeping the page calls for.
	noted *storage.SyncNote
}

// pageCut is a page's place for an accepted cut's coverage.
type pageCut struct {
	at  int
	cut string
}

// Pull serves one page of commits after the cursor up to a fixed head
// (PROTOCOL §6.6). It only reads.
func (s *Service) Pull(ctx context.Context, req PullRequest) (*PullResponse, error) {
	keys, err := s.Store.ReceiptKeys(ctx)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	var resp *PullResponse
	now := s.Now().UnixMilli()
	err = s.Store.Read(ctx, func(r *storage.ReadTx) error {
		if err := callerRead(r, req.AuthorizeRead, req.InstallID); err != nil {
			return err
		}
		acct := r.Account(req.AccountID)
		// A recovering device's catch-up waits for its derivation
		// (PROTOCOL §17.10).
		if req.Protocol >= Version2 {
			if err := s.catchUpBusy(acct, req.AccountID, req.InstallID); err != nil {
				return err
			}
		}
		consumed, err := acct.ConsumedSeq(req.InstallID)
		if err != nil {
			return err
		}
		// A pull's first page is a checked request unless it reconnects
		// (PROTOCOL §17.9); its later pages continue it.
		history := CheckedRequest
		if req.Reconnect || req.Page != "" {
			history = FloorOnly
		}
		if err := checkCursor(acct, cursorCheck{keys: keys, accountID: req.AccountID, installID: req.InstallID, cursor: req.Cursor,
			acked: req.AckedInstallSeq, consumed: consumed, history: history, stamp: req.SyncStamp, now: now}); err != nil {
			return libraryError(err, req.Protocol, acct)
		}
		head, err := acct.Head()
		if err != nil {
			return err
		}
		headSeq, headDigest := head.Seq, head.Digest
		nextSeq, nextPart := req.Cursor.Seq+1, int64(0)
		limit := req.Limit
		if limit <= 0 || limit > DefaultPageCommits {
			limit = DefaultPageCommits
		}
		if req.Page != "" {
			f, ok := openToken(keys, req.Page)
			if !ok || tokenString(f, "kind") != "pull" || tokenString(f, "account") != req.AccountID ||
				tokenString(f, "install") != req.InstallID {
				return errBadToken
			}
			from, _ := tokenInt(f, "from")
			if tokenString(f, "log") != head.LogID {
				return errLineageMismatch
			}
			if epoch, _ := tokenInt(f, "epoch"); epoch != head.Epoch {
				return errLineageMismatch
			}
			if from != req.Cursor.Seq {
				return errBadToken
			}
			headSeq, _ = tokenInt(f, "head_seq")
			headDigest, _ = hex.DecodeString(tokenString(f, "head_digest"))
			nextSeq, _ = tokenInt(f, "next_seq")
			nextPart, _ = tokenInt(f, "next_part")
			if l, _ := tokenInt(f, "limit"); l > 0 {
				limit = int(l)
			}
			// The fixed head must still be in this lineage (commits are immutable).
			d, err := acct.CommitDigest(headSeq)
			if err != nil || hex.EncodeToString(d) != hex.EncodeToString(headDigest) {
				return errLineageMismatch
			}
		}
		headCursor, err := contract.Cursor{LogID: head.LogID, Epoch: head.Epoch, Seq: headSeq, Digest: headDigest}.Encode()
		if err != nil {
			return err
		}
		fromCursor, err := req.Cursor.Encode()
		if err != nil {
			return err
		}
		watermark, err := acct.WatermarkAt(req.InstallID, headSeq)
		if err != nil {
			return err
		}
		resp = &PullResponse{Head: headCursor, From: fromCursor, InstallWatermark: watermark, Items: []any{}}
		budget := PageBytes
		commits := 0
		// A protocol-2 page carries each commit's seal after it (PROTOCOL
		// §17.10), then the coverage of each cut it accepted (§17.12),
		// written once the page knows the floor it carries.
		var cuts []pageCut
		sealAfter := func(epoch int64) error {
			if req.Protocol < Version2 {
				return nil
			}
			if err := emitSeal(acct, nextSeq, func(item map[string]any) error {
				resp.Items = append(resp.Items, item)
				return nil
			}); err != nil {
				return err
			}
			ids, err := acct.CutsPublished(epoch, nextSeq)
			for _, id := range ids {
				cuts = append(cuts, pageCut{at: len(resp.Items), cut: id})
				resp.Items = append(resp.Items, nil)
			}
			return err
		}
		for nextSeq <= headSeq && commits < limit {
			page, err := acct.Commits(nextSeq-1, nextSeq, 1)
			if err != nil {
				return err
			}
			if len(page) != 1 {
				return errLineageMismatch
			}
			c := page[0].Canonical
			if nextPart == 0 && len(c) <= PageBytes {
				if len(c) > budget && len(resp.Items) > 0 {
					break
				}
				resp.Items = append(resp.Items, map[string]any{"commit": json.RawMessage(c)})
				budget -= len(c)
				if err := sealAfter(page[0].Epoch); err != nil {
					return err
				}
				nextSeq++
				commits++
				continue
			}
			// A commit larger than a page travels as parts, one per page.
			if len(resp.Items) > 0 {
				break
			}
			count := (len(c) + PageBytes - 1) / PageBytes
			start := int(nextPart) * PageBytes
			end := min(start+PageBytes, len(c))
			resp.Items = append(resp.Items, map[string]any{"commit_part": map[string]any{"seq": nextSeq, "part_index": nextPart,
				"part_count": count, "data": base64.RawURLEncoding.EncodeToString(c[start:end])}})
			nextPart++
			if int(nextPart) == count {
				if err := sealAfter(page[0].Epoch); err != nil {
					return err
				}
				nextSeq, nextPart = nextSeq+1, 0
				commits++
			}
			break
		}
		var issued *storage.IssuedStamp
		if nextSeq > headSeq && req.Protocol >= Version2 {
			// The last page at the head (PROTOCOL §17.8, §17.10).
			reached := storage.Head{LogID: head.LogID, Epoch: head.Epoch, Seq: headSeq, Digest: headDigest}
			if resp.SyncStamp, resp.Floor, issued, err = issueAt(acct, keys[0], req.AccountID, reached, now); err != nil {
				return err
			}
		}
		// A clear's or reset's through counts the floor only on the page
		// that carries it.
		var floor *[2]int64
		if resp.Floor != nil {
			cs, _, err := acct.CompactionState()
			if err != nil {
				return err
			}
			floor = &cs.F
		}
		through := cutThrough(req.PrunedThrough, floor)
		for _, c := range cuts {
			answer, ok, err := acct.CutCoverage(c.cut, through)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("protocol: the accepted cut %s has no coverage", c.cut)
			}
			resp.Items[c.at] = map[string]any{"cut_coverage": answer}
		}
		// The pull names its cursor (PROTOCOL §17.8).
		if resp.noted, err = syncNote(acct, req.InstallID, &req.Cursor, issued); err != nil {
			return err
		}
		if nextSeq <= headSeq {
			resp.HasMore = true
			resp.Next, err = sealToken(keys[0], map[string]any{"kind": "pull", "account": req.AccountID, "install": req.InstallID,
				"log": head.LogID, "epoch": head.Epoch, "from": req.Cursor.Seq, "head_seq": headSeq,
				"head_digest": hex.EncodeToString(headDigest), "next_seq": nextSeq, "next_part": nextPart, "limit": int64(limit)})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.noteSync(ctx, req.AccountID, req.InstallID, resp.noted)
	return resp, nil
}
