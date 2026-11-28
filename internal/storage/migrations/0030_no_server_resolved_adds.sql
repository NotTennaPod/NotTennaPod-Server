-- Server-resolved queue adds (PROTOCOL §7.6): a start without a queue bundle,
-- from any client, is the device's statement that the episode is queued, so
-- the server no longer resolves an add for a client without the queue
-- capability and no longer replays a queue.resolved_add decision. Every client
-- declares the capability and none was ever made, so no database should hold
-- one. Its guard checkServerResolvedAdds (migrate.go) refuses to upgrade a
-- database that does, before its schema or rows change, and a restore that
-- would make one live: the database keeps every row for the previous server
-- version, rather than having its queue replayed without the add.
SELECT 1;
