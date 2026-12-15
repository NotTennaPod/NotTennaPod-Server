-- Protocol 2's wire (PROTOCOL §17.1, §17.8, §17.11).

-- The highest protocol version an installation's authenticated requests
-- have carried (§17.1): the account gate waits for protocol 2.
ALTER TABLE installations ADD COLUMN protocol INTEGER NOT NULL DEFAULT 1;

-- The latest sync stamp issued to the installation (§17.8): its log, epoch,
-- head and time. When the installation next presents a cursor at or after
-- that head on the same log and epoch, last_synced_at takes the stamp's
-- time; a response that was lost never counts.
ALTER TABLE installations ADD COLUMN stamp_log TEXT NOT NULL DEFAULT '';
ALTER TABLE installations ADD COLUMN stamp_epoch INTEGER NOT NULL DEFAULT 0;
ALTER TABLE installations ADD COLUMN stamp_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE installations ADD COLUMN stamp_time INTEGER NOT NULL DEFAULT 0;
ALTER TABLE installations ADD COLUMN last_synced_at INTEGER;

-- Change positions (§17.11): for each record key a commit after the
-- account's change-position start wrote or removed, the last such commit.
-- The account's records are derived state (a replay writes them again);
-- their positions are the log's, so they live beside the log, written by
-- the commit itself. A key with no row last changed at or before the start,
-- which every delta's since is at or after.
CREATE TABLE record_changes (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	entity TEXT NOT NULL,
	entity_id TEXT NOT NULL,
	field_group TEXT NOT NULL,
	seq INTEGER NOT NULL CHECK (seq >= 1),
	PRIMARY KEY (account_id, entity, entity_id, field_group)
) STRICT;
CREATE INDEX record_changes_by_seq ON record_changes (account_id, seq);

-- The head at which the account's change positions began.
ALTER TABLE account_logs ADD COLUMN changes_from INTEGER NOT NULL DEFAULT 0;
UPDATE account_logs SET changes_from = head_seq;
