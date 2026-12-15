-- The replay base (PROTOCOL §17.13): the state a recovery-mode replay of an
-- account's archive has after every entry with receipt position at or
-- before F, kept in its own file per library (bases/<account_id>/<log_id>.db,
-- a database of this schema holding only that account's derived rows), so a
-- recovery replays only the entries after F.
--
-- The same tables are in every database. In a base file they are the
-- replay's state at F beside its derived rows; in the main file they record
-- the position the base has reached as far as the main file knows (the
-- floor guard and compaction read it) and the read set the guard checks.
--
-- base_position: F (a commit boundary, with its commit's digest), the
-- library's log and namespace, and the last commit the replay ran.
CREATE TABLE base_position (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	log_id TEXT NOT NULL,
	namespace TEXT NOT NULL,
	epoch INTEGER NOT NULL CHECK (epoch >= 0),
	seq INTEGER NOT NULL CHECK (seq >= 0),
	digest BLOB,
	last_epoch INTEGER NOT NULL,
	last_seq INTEGER NOT NULL
) STRICT;

-- base_waiting: the entries at or before F the replay still holds for their
-- causal past, in the order it holds them.
CREATE TABLE base_waiting (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	ord INTEGER NOT NULL,
	entry_id TEXT NOT NULL,
	kind TEXT NOT NULL CHECK (kind IN ('fact', 'decision')),
	PRIMARY KEY (account_id, ord)
) STRICT;

-- base_reads: what an entry at or before F read of the archive after F.
-- kind 'dep': a dependency a waiting entry waits for (key: its ID; value
-- 'absent' or 'not_reached'). kind 'subject': the effective decision of a
-- (decision_type, subject) (key: the type, a NUL and the subject; value:
-- the decision ID, a colon and its row's hash, or 'none'; target: the
-- decision's rank).
CREATE TABLE base_reads (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	kind TEXT NOT NULL CHECK (kind IN ('dep', 'subject')),
	key TEXT NOT NULL,
	reader TEXT NOT NULL,
	value TEXT NOT NULL,
	target_epoch INTEGER,
	target_seq INTEGER,
	PRIMARY KEY (account_id, kind, key, reader)
) STRICT;

-- base_consumed: the decisions after F that entries at or before F made
-- effective, with each decision's position.
CREATE TABLE base_consumed (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	decision_id TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	PRIMARY KEY (account_id, decision_id)
) STRICT;

-- base_advance: an advance from one position to another while it runs.
CREATE TABLE base_advance (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	from_epoch INTEGER NOT NULL,
	from_seq INTEGER NOT NULL,
	to_epoch INTEGER NOT NULL,
	to_seq INTEGER NOT NULL
) STRICT;

-- A base's replay looks up what it needs by key, never the whole archive:
-- the installation whose slot accepted a fact, and the decisions of a span
-- of positions.
CREATE INDEX transport_slots_accepted_by_op ON transport_slots (account_id, op_id) WHERE result = 'accepted';
CREATE INDEX decisions_by_position ON decisions (account_id, epoch, seq);

-- commit_index: the commit headers compaction keeps of the log commits it
-- deletes below the log floor (PROTOCOL §17.3, §17.6), from the smaller of
-- F and the last commit at least 90 days old: the replay base's chain check
-- at F, and the recovery floor's checks of the backups inside the restore
-- guarantee, read them where the log no longer has the commit.
CREATE TABLE commit_index (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	seq INTEGER NOT NULL CHECK (seq >= 1),
	epoch INTEGER NOT NULL CHECK (epoch >= 1),
	digest BLOB NOT NULL CHECK (length(digest) = 32),
	committed_at INTEGER NOT NULL,
	PRIMARY KEY (account_id, seq)
) STRICT;
