-- A derivation pending for an account (PROTOCOL §17.14): its derived state
-- does not show yet what a recovery upload joined, or what a push let take
-- effect (a held-back entry), until a staged derivation publishes it. mark
-- counts the changes that asked for it; the derivation that publishes
-- removes the row only when no later change came. resolutions and unify are
-- the end-of-request steps it runs: provisional resolutions in its staging
-- file, unification at its publication. joined is the commit body the held entries
-- are published with (canonical JSON: the recovered "accepted" entries and
-- the "decisions").
-- While the row exists the recovery floor does not move (§17.6) and the
-- library is not settled (§17.15). A restart derives every account that has
-- one.
CREATE TABLE derivations (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	mark INTEGER NOT NULL CHECK (mark > 0),
	resolutions INTEGER NOT NULL DEFAULT 0 CHECK (resolutions IN (0, 1)),
	unify INTEGER NOT NULL DEFAULT 0 CHECK (unify IN (0, 1)),
	since INTEGER NOT NULL,
	joined BLOB
) STRICT;

-- The held entries of a pending derivation (PROTOCOL §17.14): what a staged
-- recovery upload joined, kept out of the archive
-- until the derivation's publication moves them into it, in its commit. No
-- reader of the archive sees them; the joiner and the derivation's replay
-- read the archive with them (storage HoldJoins). A row of joined_facts is
-- the fact as the publication leaves it (a new fact, or an archived one
-- whose receipt an original replaced or that a kept receipt made a node);
-- the commit's revision, unknown until then, stands as AtPublication.
CREATE TABLE joined_facts (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	op_id TEXT NOT NULL,
	content_hash TEXT NOT NULL,
	fact BLOB,
	receipt BLOB,
	type TEXT NOT NULL,
	type_version INTEGER NOT NULL,
	outcome TEXT NOT NULL CHECK (outcome IN ('applied', 'superseded', 'not_applied', 'rejected')),
	frontier TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	receipt_index INTEGER NOT NULL DEFAULT -1,
	pub_epoch INTEGER NOT NULL DEFAULT 0,
	pub_seq INTEGER NOT NULL DEFAULT 0,
	node_pub_epoch INTEGER NOT NULL DEFAULT 0,
	node_pub_seq INTEGER NOT NULL DEFAULT 0,
	receipt_hash TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (account_id, op_id)
) STRICT;

CREATE TABLE joined_decisions (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	decision_id TEXT NOT NULL,
	decision_type TEXT NOT NULL,
	subject TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	normalized_time INTEGER NOT NULL,
	decision BLOB,
	pub_epoch INTEGER NOT NULL DEFAULT 0,
	pub_seq INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (account_id, decision_id)
) STRICT;

CREATE TABLE joined_superseded_receipts (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	op_id TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	receipt_index INTEGER NOT NULL,
	receipt BLOB,
	replaced_at INTEGER NOT NULL,
	receipt_hash TEXT NOT NULL DEFAULT '',
	admitted INTEGER NOT NULL CHECK (admitted IN (0, 1)),
	normalized_time INTEGER,
	PRIMARY KEY (account_id, op_id, epoch, seq, receipt_index)
) STRICT;
