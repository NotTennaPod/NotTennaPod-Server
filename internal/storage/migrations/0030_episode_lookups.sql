-- An episode's identity lookups are range seeks (PROTOCOL §9.7): placing a
-- podcast's contributions again after an identity change reads that
-- podcast's episodes, and an episode merge reads and moves that episode's
-- evidence, never every episode or every piece of evidence of the account.
CREATE INDEX episodes_by_podcast ON episodes (account_id, podcast_id, episode_id);
CREATE INDEX identity_occurrences_by_episode ON identity_occurrences (account_id, episode_id);
