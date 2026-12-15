-- The compact form and compaction (PROTOCOL §17.3, §17.4, §17.5, §17.7).
--
-- Compaction keeps every row's metadata and deletes the bodies nothing reads
-- again: the body columns of facts, decisions and superseded receipts become
-- nullable (NULL once compacted), so the three tables are rebuilt with the
-- same columns and indexes. Nothing is compacted by this migration.

CREATE TABLE facts_v31 (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	op_id TEXT NOT NULL,
	content_hash TEXT NOT NULL,
	fact BLOB, -- NULL once compacted
	receipt BLOB, -- NULL once compacted
	type TEXT NOT NULL,
	type_version INTEGER NOT NULL,
	outcome TEXT NOT NULL CHECK (outcome IN ('applied', 'superseded', 'not_applied', 'rejected')),
	frontier TEXT NOT NULL, -- canonical JSON array; meaningful for rejected facts
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	receipt_index INTEGER NOT NULL DEFAULT -1,
	pub_epoch INTEGER NOT NULL DEFAULT 0,
	pub_seq INTEGER NOT NULL DEFAULT 0,
	node_pub_epoch INTEGER NOT NULL DEFAULT 0,
	node_pub_seq INTEGER NOT NULL DEFAULT 0,
	-- The receipt's receipt_hash (lowercase hex of the first 16 bytes of the
	-- SHA-256 of its canonical JSON); '' until it is written (at the
	-- receipt's archiving, or by compaction for older rows).
	receipt_hash TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (account_id, op_id)
) STRICT;
INSERT INTO facts_v31 (account_id, op_id, content_hash, fact, receipt, type, type_version, outcome, frontier, epoch, seq, receipt_index,
	pub_epoch, pub_seq, node_pub_epoch, node_pub_seq)
	SELECT account_id, op_id, content_hash, fact, receipt, type, type_version, outcome, frontier, epoch, seq, receipt_index,
		-- A zero publication position means the receipt's own: written out, so
		-- compaction orders every row by its columns.
		CASE WHEN pub_epoch = 0 AND pub_seq = 0 THEN epoch ELSE pub_epoch END,
		CASE WHEN pub_epoch = 0 AND pub_seq = 0 THEN seq ELSE pub_seq END,
		node_pub_epoch, node_pub_seq FROM facts;
DROP TABLE facts;
ALTER TABLE facts_v31 RENAME TO facts;
CREATE INDEX facts_rejected ON facts (account_id, epoch, seq, op_id) WHERE outcome = 'rejected';
CREATE INDEX facts_receipt_order ON facts (account_id, epoch, seq, receipt_index, op_id);
-- Compaction walks nodes oldest first by publication position.
CREATE INDEX facts_by_publication ON facts (account_id, pub_epoch, pub_seq) WHERE fact IS NOT NULL;

CREATE TABLE decisions_v31 (
	account_id TEXT NOT NULL,
	decision_id TEXT NOT NULL,
	decision_type TEXT NOT NULL,
	subject TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	normalized_time INTEGER NOT NULL,
	decision BLOB, -- NULL once compacted
	pub_epoch INTEGER NOT NULL DEFAULT 0,
	pub_seq INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (account_id, decision_id),
	FOREIGN KEY (account_id, decision_id) REFERENCES causal_nodes (account_id, node_id) ON DELETE CASCADE
) STRICT;
INSERT INTO decisions_v31 (account_id, decision_id, decision_type, subject, epoch, seq, normalized_time, decision, pub_epoch, pub_seq)
	SELECT account_id, decision_id, decision_type, subject, epoch, seq, normalized_time, decision,
		CASE WHEN pub_epoch = 0 AND pub_seq = 0 THEN epoch ELSE pub_epoch END,
		CASE WHEN pub_epoch = 0 AND pub_seq = 0 THEN seq ELSE pub_seq END FROM decisions;
DROP TABLE decisions;
ALTER TABLE decisions_v31 RENAME TO decisions;
CREATE INDEX decisions_subject ON decisions (account_id, decision_type, subject, epoch, seq, decision_id);
CREATE INDEX decisions_by_publication ON decisions (account_id, pub_epoch, pub_seq) WHERE decision IS NOT NULL;

-- Superseded receipts keep, from their insertion on, whether the receipt
-- admitted its fact and its normalized time: the readers of node-ness
-- (nodeByReceipts, ProvisionallyAdmitted) read these, never the body.
CREATE TABLE superseded_receipts_v31 (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	op_id TEXT NOT NULL,
	epoch INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	receipt_index INTEGER NOT NULL,
	receipt BLOB, -- NULL once compacted
	replaced_at INTEGER NOT NULL,
	receipt_hash TEXT NOT NULL DEFAULT '',
	admitted INTEGER NOT NULL CHECK (admitted IN (0, 1)),
	normalized_time INTEGER,
	PRIMARY KEY (account_id, op_id, epoch, seq, receipt_index)
) STRICT;
INSERT INTO superseded_receipts_v31 (account_id, op_id, epoch, seq, receipt_index, receipt, replaced_at, admitted, normalized_time)
	SELECT account_id, op_id, epoch, seq, receipt_index, receipt, replaced_at,
		COALESCE(json_extract(CAST(receipt AS TEXT), '$.outcome') != 'rejected', 0),
		json_extract(CAST(receipt AS TEXT), '$.normalized_time')
	FROM superseded_receipts;
DROP TABLE superseded_receipts;
ALTER TABLE superseded_receipts_v31 RENAME TO superseded_receipts;

-- Contributions: 0 is protocol-1 canonical JSON, 1 the compact encoding
-- (PROTOCOL §17.3): readers decode either, so each row re-encodes alone.
ALTER TABLE contributions ADD COLUMN encoding INTEGER NOT NULL DEFAULT 0 CHECK (encoding IN (0, 1));
-- Compaction re-encodes the contributions of the nodes crossing F.
CREATE INDEX contributions_by_node ON contributions (account_id, node_id);

-- The per-account ID dictionary of the compact encoding.
CREATE TABLE id_keys (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	key INTEGER NOT NULL CHECK (key >= 1),
	id TEXT NOT NULL,
	PRIMARY KEY (account_id, key),
	UNIQUE (account_id, id)
) STRICT;

-- Catalog observation values, stored once each (deflated canonical JSON).
CREATE TABLE catalog_values (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	hash TEXT NOT NULL,
	value BLOB NOT NULL,
	PRIMARY KEY (account_id, hash)
) STRICT;

-- No-media evidence (PROTOCOL §17.3): every item an observation node (a
-- catalog.observe fact, a catalog.refresh decision) observed without media,
-- by its original episode ID. Written when the node's body is compacted.
CREATE TABLE no_media_evidence (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	node_id TEXT NOT NULL,
	episode_id TEXT NOT NULL,
	PRIMARY KEY (account_id, node_id, episode_id)
) STRICT;

-- Self-contained queue steps: what the replay's loader reads of the step's
-- own body (m_fact, m_receipt or m_decision), of its resolving decision
-- (m_resolver) and, for an import's queue, of the import's decisions
-- (m_import). Written before those bodies are compacted; the loader reads
-- them once the bodies are gone.
ALTER TABLE queue_steps ADD COLUMN m_fact BLOB;
ALTER TABLE queue_steps ADD COLUMN m_receipt BLOB;
ALTER TABLE queue_steps ADD COLUMN m_decision BLOB;
ALTER TABLE queue_steps ADD COLUMN m_resolver BLOB;
ALTER TABLE queue_steps ADD COLUMN m_import BLOB;
CREATE INDEX queue_steps_by_resolver ON queue_steps (account_id, decision_id) WHERE decision_id != '';

-- An account's compaction state: the published horizon (the late gate), the
-- log floor and the recovery floor F the last run compacted through.
CREATE TABLE compaction_state (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	horizon INTEGER NOT NULL DEFAULT 0,
	floor_seq INTEGER NOT NULL DEFAULT 0,
	floor_digest BLOB,
	f_epoch INTEGER NOT NULL DEFAULT 0,
	f_seq INTEGER NOT NULL DEFAULT 0,
	first_at INTEGER NOT NULL,
	last_at INTEGER NOT NULL DEFAULT 0,
	folded INTEGER NOT NULL DEFAULT 0,
	freed INTEGER NOT NULL DEFAULT 0,
	kept INTEGER NOT NULL DEFAULT 0,
	sample_mismatches INTEGER NOT NULL DEFAULT 0
) STRICT;

-- A compaction run in progress (PROTOCOL §17.4): each step is idempotent and
-- resumes at its cursor.
CREATE TABLE compaction_runs (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	horizon INTEGER NOT NULL,
	f_epoch INTEGER NOT NULL,
	f_seq INTEGER NOT NULL,
	log_floor INTEGER NOT NULL,
	phase TEXT NOT NULL CHECK (phase IN ('evidence', 'large', 'log', 'sample', 'report')),
	cursor TEXT NOT NULL DEFAULT '',
	folded INTEGER NOT NULL DEFAULT 0,
	freed INTEGER NOT NULL DEFAULT 0,
	kept INTEGER NOT NULL DEFAULT 0,
	started_at INTEGER NOT NULL
) STRICT;

-- A large node compacted in steps (PROTOCOL §17.4 step 3): a node has a row
-- from the transaction that finds it too large for one, so a resumed run
-- continues it in the same steps. encoding: its contributions are being
-- re-encoded; extracting: its no-media rows are being written (rows and hash
-- so far); verified: its certificate is recorded; compacted: its body is
-- gone; dropping: its check failed and its rows are being deleted, its body
-- kept.
CREATE TABLE node_compaction (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	node_id TEXT NOT NULL,
	state TEXT NOT NULL CHECK (state IN ('encoding', 'extracting', 'verified', 'compacted', 'dropping')),
	rows INTEGER NOT NULL DEFAULT 0,
	hash TEXT NOT NULL DEFAULT '',
	body_hash TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (account_id, node_id)
) STRICT;

-- Cut answers (PROTOCOL §17.12): the candidates a clear or a reset did not
-- cover at its admission, kept for the life of the cut's node.
CREATE TABLE cut_uncovered (
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	cut TEXT NOT NULL,
	node_id TEXT NOT NULL,
	PRIMARY KEY (account_id, cut, node_id)
) STRICT;
