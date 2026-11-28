package storage

import "sync/atomic"

// A store asks SQLite for macOS's full flush (F_FULLFSYNC, the drive's cache
// written out) at every commit and checkpoint: fullfsync and
// checkpoint_fullfsync on every connection it opens (openDB, the checkpoint
// connection). It protects the data on a power loss or a kernel panic,
// which no test can cause, and on macOS it is most of the wall time of the
// tests that create stores and commit (PROTOCOL §14 keeps it for servers).
var plainFlush atomic.Bool

// PlainFlushForTesting makes every store this process opens afterwards ask
// SQLite for an ordinary fsync instead of the full flush: fullfsync=0 and
// checkpoint_fullfsync=0 on its writer, its readers and its checkpoint
// connection, and the opening check expects them. Nothing else changes: the
// write-ahead log, synchronous=FULL (an fsync at every commit), the sync of
// the data directory and its ancestors (still F_FULLFSYNC), the order of
// writes and every sync error are as in production. Tests of packages that
// cannot observe the full flush call it from TestMain; storage's own tests,
// which check the production settings (TestPragmas), and the acceptance
// witness never do, and a server never does.
func PlainFlushForTesting() { plainFlush.Store(true) }

// fullFsync is the value of fullfsync and checkpoint_fullfsync: "1" in
// production.
func fullFsync() string {
	if plainFlush.Load() {
		return "0"
	}
	return "1"
}
