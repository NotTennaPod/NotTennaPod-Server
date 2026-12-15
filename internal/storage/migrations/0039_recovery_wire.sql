-- Recovery's protocol-2 wire (PROTOCOL §17.14).

-- When the restored backup was taken (its manifest's taken_at, as the
-- restore recorded it; NULL for a restore detected without a backup
-- record): finish's report says "restored from a backup of <date>".
ALTER TABLE recovery_periods ADD COLUMN backup_time INTEGER;
