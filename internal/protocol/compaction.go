package protocol

import (
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// SampleRefold refolds each scope inside a savepoint that it rolls back, and
// returns the scopes whose refold would change a record (PROTOCOL §17.4 step
// 5): a check of the compact form's decoder in aggregate. It publishes and
// changes nothing.
func SampleRefold(acct *storage.AccountTx, accountID, namespace string, now int64, scopes []string) ([]string, error) {
	h, err := acct.Head()
	if err != nil {
		return nil, err
	}
	rev := storage.Revision{Epoch: h.Epoch, Seq: h.Seq + 1}
	if err := acct.Savepoint("compaction_sample"); err != nil {
		return nil, err
	}
	var mismatched []string
	for _, scope := range scopes {
		b := &commitBuilder{ids: map[string]bool{}, random: cryptoRandom{}}
		template := ApplyContext{Account: acct, AccountID: accountID, Namespace: namespace, NormalizedTime: now, ReceiveTime: now, Revision: rev,
			commit: b}
		c := template
		c.flush = func() error { return flushDirty(b, template) }
		if _, err := c.recompute(scope); err != nil {
			_ = acct.RollbackTo("compaction_sample")
			return nil, err
		}
		if len(b.records) > 0 {
			mismatched = append(mismatched, scope)
		}
	}
	if err := acct.RollbackTo("compaction_sample"); err != nil {
		return nil, err
	}
	return mismatched, nil
}
