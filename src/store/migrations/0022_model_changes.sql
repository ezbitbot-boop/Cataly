-- Schema v22 (additive): only the settings needed to recover an interrupted model change.
CREATE TABLE model_changes (
    key     TEXT PRIMARY KEY,
    id      TEXT NOT NULL UNIQUE,
    payload TEXT NOT NULL
) STRICT;

-- An old hub would send work without honoring the hold. Its own startup checks min_reader,
-- even if an installer preflight ran before the change began.
CREATE TRIGGER model_change_requires_recovery
AFTER INSERT ON model_changes
WHEN (SELECT CAST(value AS INTEGER) FROM meta WHERE key = 'min_reader') < 22
BEGIN
    INSERT INTO meta (key, value)
        SELECT 'model_change_prior_reader', value FROM meta WHERE key = 'min_reader';
    UPDATE meta SET value = '22' WHERE key = 'min_reader';
END;

-- The last completed change releases only our own floor, never a newer migration's.
CREATE TRIGGER model_changes_recovered
AFTER DELETE ON model_changes
WHEN NOT EXISTS (SELECT 1 FROM model_changes)
     AND EXISTS (SELECT 1 FROM meta WHERE key = 'model_change_prior_reader')
BEGIN
    UPDATE meta SET value = (SELECT value FROM meta WHERE key = 'model_change_prior_reader')
        WHERE key = 'min_reader' AND value = '22';
    DELETE FROM meta WHERE key = 'model_change_prior_reader';
END;
