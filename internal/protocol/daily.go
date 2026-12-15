package protocol

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The daily history step (PROTOCOL §17.6, §17.13), run after each verified
// daily backup: each account's replay base moves to its new recovery floor
// F, computed from the retained backups' recorded heads, and an account
// without one gets its first, built at F (§17.17 step 4); what held F back
// is recorded for the service page. Compaction (§17.4) follows it once the
// account's gate opens.

// DailyReport is one account's daily history step.
type DailyReport struct {
	AccountID string
	Base      BaseReport
	Err       error
}

// FloorBackups are an account's retained backups' records of its head
// (PROTOCOL §17.6): each manifest that lists the account's current library.
func FloorBackups(manifests []storage.Manifest, accountID, logID string) []FloorBackup {
	var out []FloorBackup
	for _, m := range manifests {
		lib, ok := m.Library(accountID)
		if !ok || lib.LogID != logID {
			continue
		}
		digest, err := hex.DecodeString(lib.HeadDigest)
		if err != nil {
			continue
		}
		out = append(out, FloorBackup{Time: time.UnixMilli(m.CreatedAt), Daily: m.Kind == storage.BackupDaily, Verified: true,
			Head: lib.Head(), Digest: digest})
	}
	return out
}

// DailyHistory runs the daily history step for every account, given the
// retained backups' manifests.
func (s *Service) DailyHistory(ctx context.Context, manifests []storage.Manifest) ([]DailyReport, error) {
	var ids []string
	if err := s.Store.Read(ctx, func(r *storage.ReadTx) error {
		var err error
		ids, err = r.AccountIDs()
		return err
	}); err != nil {
		return nil, err
	}
	var out []DailyReport
	for _, id := range ids {
		rep := DailyReport{AccountID: id}
		rep.Base, rep.Err = s.dailyAdvance(ctx, id, manifests)
		if rep.Err != nil {
			slog.Warn("history: the replay base did not move", "account", id, "error", rep.Err)
		}
		out = append(out, rep)
	}
	return out, nil
}

// dailyAdvance moves the account's replay base to its new F, or builds
// its first there, and records the outcome.
func (s *Service) dailyAdvance(ctx context.Context, accountID string, manifests []storage.Manifest) (BaseReport, error) {
	var to storage.Revision
	var has bool
	if err := s.Store.Write(ctx, func(tx *storage.WriteTx) error {
		acct := tx.Account(accountID)
		head, err := acct.Head()
		if err != nil {
			return err
		}
		if _, has, err = acct.BaseState(); err != nil {
			return err
		}
		to, err = RecoveryFloor(acct, s.Now(), FloorBackups(manifests, accountID, head.LogID))
		return err
	}); err != nil {
		return BaseReport{}, err
	}
	var rep BaseReport
	var err error
	if has {
		rep, err = s.AdvanceBase(ctx, accountID, to)
	} else {
		var first FirstBaseReport
		first, err = s.BuildFirstBase(ctx, accountID, to)
		rep = first.Base
	}
	d := storage.DailyHistory{At: s.Now().UnixMilli(), F: rep.To, HeldBy: rep.HeldBy}
	if err != nil {
		d.F = rep.From
		d.Error = err.Error()
	}
	if werr := s.Store.Write(context.WithoutCancel(ctx), func(tx *storage.WriteTx) error {
		return tx.Account(accountID).PutDailyHistory(d)
	}); werr != nil {
		err = errors.Join(err, werr)
	}
	return rep, err
}
