-- Schema v21 (additive): notices for new watches and sentence boundaries at part cuts.
-- Old writers name their outbox columns, so they can insert without a boundary.
ALTER TABLE outbox_parts ADD COLUMN newline_after INTEGER NOT NULL DEFAULT 0
    CHECK (newline_after IN (0, 1));
ALTER TABLE posted_parts ADD COLUMN promised INTEGER NOT NULL DEFAULT 0
    CHECK (promised IN (0, 1));

CREATE INDEX posted_parts_promised ON posted_parts (relay, room, message, id)
    WHERE promised = 1;

CREATE TABLE IF NOT EXISTS promise_notices (
    id          INTEGER PRIMARY KEY,
    relay       TEXT NOT NULL,
    destination TEXT NOT NULL,
    text        TEXT NOT NULL CHECK (text <> ''),
    at_ms       INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS promise_notices_relay ON promise_notices (relay, id);
CREATE INDEX IF NOT EXISTS promise_notices_age ON promise_notices (at_ms);

CREATE TRIGGER binding_forgets_promise_notices
AFTER DELETE ON bindings
BEGIN
    DELETE FROM promise_notices WHERE relay = OLD.relay;
END;
