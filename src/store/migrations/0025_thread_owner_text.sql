-- Only the initial direct thread route can vouch for these words. A missing
-- value, including on old hand-offs, confers no work-session authority.
ALTER TABLE handoffs ADD COLUMN thread_owner_text TEXT;

-- Only a failed fresh start deletes a lane. Retire its pending owner input and
-- revoke the route in the same transaction, even on rollback to an older hub.
-- A reopen updates the existing lane and keeps its conversation and mailbox.
CREATE TRIGGER lane_forgets_owner_handoffs
AFTER DELETE ON lanes
BEGIN
    UPDATE inbox SET state = 'failed', updated_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER)
    WHERE target = OLD.key AND owner = 1 AND state = 'pending';
    UPDATE handoffs SET thread_owner_text = NULL,
        state = CASE WHEN state = 'handed' THEN 'failed' ELSE state END
    WHERE target = OLD.key AND relay = 'discord'
      AND (state = 'handed' OR thread_owner_text IS NOT NULL);
END;
