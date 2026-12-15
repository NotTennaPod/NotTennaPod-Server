-- Credentials across a restore (PROTOCOL §17.15).
--
-- ended_credentials: every device token and web session deleted for a
-- reason other than its expiry, by the hash the server stores, with why it
-- ended. A credential the database no longer holds is re-established at its
-- first use only if its hash is not here, so no ended credential comes back
-- after a rollback lost its row's deletion. A web session's row is dropped
-- once expires_at has passed: its claims refuse it from then on. A device
-- token's row is kept for the life of the account (an account that a
-- restore brings back after its deletion has its credential floor raised
-- instead).
CREATE TABLE ended_credentials (
	token_hash BLOB PRIMARY KEY CHECK (length(token_hash) = 32),
	account_id TEXT NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
	kind TEXT NOT NULL CHECK (kind IN ('device', 'web')),
	install_id TEXT,
	expires_at INTEGER,
	ended_at INTEGER NOT NULL,
	cause TEXT NOT NULL
) STRICT;

CREATE INDEX ended_credentials_by_account ON ended_credentials (account_id);
CREATE INDEX ended_credentials_expiring ON ended_credentials (expires_at) WHERE expires_at IS NOT NULL;

-- credential_floors: per account, the lowest auth revision a credential's
-- claims may carry to be re-established. A transition that applies the
-- access-removal journal raises it to the revision of an access removal
-- that covered the whole account (a password change or reset, a disable, a
-- demotion, a deletion).
CREATE TABLE credential_floors (
	account_id TEXT PRIMARY KEY REFERENCES accounts (account_id) ON DELETE CASCADE,
	floor INTEGER NOT NULL CHECK (floor >= 0)
) STRICT;

-- Why an installation was revoked ('revoke', or 'replace:<import_id>').
ALTER TABLE installations ADD COLUMN revoke_cause TEXT;
