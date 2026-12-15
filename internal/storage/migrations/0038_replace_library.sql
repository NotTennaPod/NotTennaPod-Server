-- Replace library (PROTOCOL §17.16): an import into an account that has a
-- library, published as a new library (a new log_id) in place of the
-- account's, behind a write fence and after a pre-replace backup.
--
-- replaces: the import replaces the account's library.
-- log_id: the library the import published (a replace's is chosen when it is
-- reserved, so a resumed staging chains the same commits); NULL until a
-- plain import publishes.
-- phase: a replace's publication step. NULL before the fence; 'backing_up'
-- once the fence holds the account at pre_head (the head H_pre, as JSON
-- {log_id, epoch, seq, digest}); 'publishing' once the pre-replace backup
-- (pre_backup, the folder's name) is taken. While a replace is processing
-- with a phase, every write into the account waits (503 server_busy).
-- replacing_install: the browser installation that confirmed the replace;
-- its sessions end as 'rebind' at publication, never put back by an undo.
ALTER TABLE imports ADD COLUMN replaces INTEGER NOT NULL DEFAULT 0 CHECK (replaces IN (0, 1));
ALTER TABLE imports ADD COLUMN log_id TEXT;
ALTER TABLE imports ADD COLUMN phase TEXT CHECK (phase IN ('backing_up', 'publishing'));
ALTER TABLE imports ADD COLUMN pre_head TEXT;
ALTER TABLE imports ADD COLUMN pre_backup TEXT;
ALTER TABLE imports ADD COLUMN replacing_install TEXT;

-- Until now a published import was the account's only library.
UPDATE imports SET log_id = (SELECT log_id FROM account_logs WHERE account_logs.account_id = imports.account_id) WHERE status = 'published';

-- One import in progress per account; published imports are kept, one per
-- library a replace leaves behind.
DROP INDEX imports_live;
CREATE UNIQUE INDEX imports_unfinished ON imports (account_id) WHERE status IN ('uploading', 'processing');
