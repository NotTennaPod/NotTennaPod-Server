package protocol

import "time"

// When an account's derivation is staged (PROTOCOL §17.14, derivation.go):
// always with a replay base or a compacted history; otherwise when its
// archive holds at least StagingThreshold entries or its history is
// concentrated, so the server's one writer is held only while the result is
// published.

// DefaultStagingThreshold is the archive size (facts and decisions) from
// which an account without a replay base derives staged: about 2–3 s of the
// write lock in place on a loaded development machine.
const DefaultStagingThreshold = 2_000

// StagingConcentration is the scope concentration (Store.RebuildCost) from
// which a rebuild is staged whatever the archive's size: a history of about
// 1,000 contributions in one episode. A concentrated 9,018-fact history held
// the writer for 66 s in place.
const StagingConcentration = 1_000_000

func (s *Service) stagingThreshold() int64 {
	switch {
	case s.StagingThreshold < 0:
		return -1
	case s.StagingThreshold == 0:
		return DefaultStagingThreshold
	}
	return int64(s.StagingThreshold)
}

var errBusy = &Error{Status: 503, Code: "server_busy", Message: "This library is being rebuilt from its archive; try again shortly.",
	RetryAfter: 10 * time.Second}

// errRebuildClaimed is errBusy for a rebuild or recovery upload that found
// the account's rebuild claim held (a staged rebuild, or another upload's
// live transaction): the same answer to a client; a recovery job tries again.
var errRebuildClaimed = &Error{Status: errBusy.Status, Code: errBusy.Code, Message: errBusy.Message, RetryAfter: errBusy.RetryAfter}

// ClaimRebuildForTest marks a rebuild of the account as running, as a staged
// rebuild does (tests of the busy answers).
func (s *Service) ClaimRebuildForTest(accountID string) (func(), bool) {
	return s.claimRebuild(accountID)
}
