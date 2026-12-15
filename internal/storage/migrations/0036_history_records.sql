-- The last recovery-mode derivation of an account's library (PROTOCOL
-- §17.15): the position of the commit it published at (or would have, when
-- nothing changed). A library whose last derivation published after its
-- base's F is not settled: its main file at its head is not a replay
-- checkpoint. A Replace's new library starts without one.
ALTER TABLE account_logs ADD COLUMN derived_epoch INTEGER;
ALTER TABLE account_logs ADD COLUMN derived_seq INTEGER;

-- The server's running record (PROTOCOL §17.8): the intervals in which the
-- server ran, extended at start and every 5 minutes, a new one begun after
-- a gap of more than 15 minutes (a suspended host counts as down). Only the
-- record's own writer and a restore transition (which counts the span the
-- restore lost as running) write it. It decides only how the
-- Synchronization log describes an absence.
CREATE TABLE server_alive (
	start INTEGER PRIMARY KEY,
	end INTEGER NOT NULL CHECK (end >= start)
) STRICT;

-- An account's recovery after a restore (PROTOCOL §17.14, "Closure"): a
-- restore transition, or a lost-timeline evidence transition, opens one for
-- every account. While it is open the recovery floor F is frozen. It closes
-- after 30 days of the server's running time once no derivation is
-- pending, or when the owner ends it on the service page; a completeness
-- proof only offers that. closed_by is 'time' or 'owner'. (b_epoch, b_seq)
-- is the restored head h_B, from which the seal checker traces.
CREATE TABLE recovery_periods (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	epoch INTEGER NOT NULL,
	b_epoch INTEGER NOT NULL,
	b_seq INTEGER NOT NULL,
	opened_at INTEGER NOT NULL,
	closed_at INTEGER,
	closed_by TEXT CHECK (closed_by IN ('time', 'owner'))
) STRICT;

-- Commit seals (PROTOCOL §17.12), in the evidence store: the server's own
-- seal of each commit, written in the commit's transaction (own = 1), and
-- the verified seals recovering devices upload after a restore (own = 0),
-- each with its member list (canonical JSON). Kept from the smaller of F
-- and the log floor on.
CREATE TABLE seals (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	digest BLOB NOT NULL CHECK (length(digest) = 32),
	log_id TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL CHECK (seq >= 1),
	time INTEGER NOT NULL,
	seal BLOB NOT NULL,
	members BLOB NOT NULL,
	own INTEGER NOT NULL CHECK (own IN (0, 1)),
	PRIMARY KEY (account_id, digest)
) STRICT;
CREATE INDEX seals_by_position ON seals (account_id, seq);

-- The daily history step's last outcome per account (PROTOCOL §17.6,
-- §17.13): when it ran, the recovery floor F the replay base moved to, what
-- held F back (an entry that read that a registration was unresolved), and
-- why it did not run. The service page shows it.
CREATE TABLE daily_history (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	at INTEGER NOT NULL,
	f_epoch INTEGER NOT NULL,
	f_seq INTEGER NOT NULL,
	held_by TEXT NOT NULL DEFAULT '',
	error TEXT NOT NULL DEFAULT ''
) STRICT;
