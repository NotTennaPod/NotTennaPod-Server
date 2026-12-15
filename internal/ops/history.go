package ops

import (
	"context"
	"fmt"
	"time"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// OfferLine is the service page's offer to end a recovery whose proof covers
// what the returned devices knew (PROTOCOL §17.14, "Closure").
const OfferLine = "Everything the returned devices knew about is back. End recovery now?"

// HistoryReport is the service page's history section (PROTOCOL §17.6,
// §17.14): for each account, its recovery after a restore (open, with the
// running time left, and the offer to end it once the seals prove what the
// returned devices knew), and where the daily step left the recovery floor
// F and what held it back.
func HistoryReport(ctx context.Context, store *storage.Store, now time.Time) (map[string]any, error) {
	accounts := []any{}
	err := store.Snapshot(ctx, func(tx *storage.WriteTx) error {
		r := tx.Reader()
		ids, err := r.AccountIDs()
		if err != nil {
			return err
		}
		for _, id := range ids {
			line := map[string]any{"account_id": id}
			if p, ok, err := r.RecoveryPeriod(id, now.UnixMilli()); err != nil {
				return err
			} else if ok {
				rec := map[string]any{"open": p.ClosedAt == 0, "opened_at": p.OpenedAt, "closed_at": p.ClosedAt, "closed_by": p.ClosedBy,
					"remaining_seconds": int64(p.Remaining.Seconds())}
				if p.ClosedAt == 0 {
					report, err := tx.Account(id).SealReport(p.HB)
					if err != nil {
						return err
					}
					rec["report"] = report
					if Proves(report) {
						rec["offer"] = OfferLine
					}
				}
				line["recovery"] = rec
			}
			if d, ok, err := r.DailyHistory(id); err != nil {
				return err
			} else if ok {
				f := map[string]any{"at": d.At, "recovery_floor": [2]int64{d.F.Epoch, d.F.Seq}}
				if d.HeldBy != "" {
					f["held_by"] = d.HeldBy
					f["line"] = fmt.Sprintf("The recovery floor is held back by %s, which read that a subscription was not resolved yet.", d.HeldBy)
				}
				if d.Error != "" {
					f["error"] = d.Error
				}
				line["floor"] = f
			}
			if len(line) > 1 {
				accounts = append(accounts, line)
			}
		}
		return nil
	})
	out := map[string]any{"accounts": accounts}
	if !storage.ClonesSupported(store.Dir()) {
		out["restore_copies"] = "Restore copies: full copies; recovery is slower on this file system"
	}
	return out, err
}

// Proves reports whether a recovery report proves the whole target chain:
// returned devices presented lost seals, and everything up to the latest is
// back, unambiguously.
func Proves(r storage.SealReport) bool {
	return r.Traced && r.Proved != nil && r.MissingAfter == nil && !r.Ambiguous && r.StartUnproved == 0 && r.UnseenAfter == r.Proved.Time
}
