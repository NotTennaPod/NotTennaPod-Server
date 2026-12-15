package api

import (
	"testing"
	"time"
)

// A push may commit after the server answers busy. Its retry has to
// recover the original receipt, including for a later recovery upload.
func TestReadModelPushRecoversBusyReceipt(t *testing.T) {
	r := newReadEnv(t)
	var recorded []any
	s := &commitRun{readEnv: r, t: t, p: r.readPhone(), outcomes: map[string]int{}, recorded: &recorded}
	svc := r.srv.cfg.Protocol
	svc.SetPushWaitForTest(time.Nanosecond, nil)
	svc.SetPushBeforeCommitForTest(func() error {
		svc.SetPushWaitForTest(0, nil)
		return nil
	})
	f := s.fact("history.clear", []any{}, map[string]any{})
	if got := s.push(f); got != "applied" || len(recorded) != 1 || s.p.acked != 1 {
		t.Fatalf("push outcome %q, %d receipts, acknowledged %d", got, len(recorded), s.p.acked)
	}
	if n := r.count("SELECT COUNT(*) FROM facts WHERE op_id = ?", f["op_id"]); n != 1 {
		t.Fatalf("%d copies of the fact", n)
	}
}
