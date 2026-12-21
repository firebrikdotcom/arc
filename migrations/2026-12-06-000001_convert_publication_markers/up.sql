-- arc-es-sqlite now publishes durably through event_publication_cursors and
-- event_publication_acks (see 2026-12-05-000001_create_publication_cursors) and no longer
-- writes per-event markers. Carry markers still pending over, for every aggregate type with
-- at least one marker:
--
-- - the type's cursor becomes min(its existing cursor, if any; its oldest marked event - 1),
--   so no marked event is left below the cursor;
-- - every unmarked event between that new cursor and the old one (or above the new cursor,
--   when the type had none) is recorded as delivered; events above an existing cursor keep
--   their state;
-- - every marker is then removed.
--
-- Running it again is a no-op. A marked event that was in fact delivered is delivered once
-- more (at least once, never skipped).
CREATE TEMP TABLE arc_marked_types AS
    SELECT e.aggregate_type AS aggregate_type,
           MIN(e.id) - 1 AS cursor,
           (SELECT c.last_event_id FROM event_publication_cursors c
             WHERE c.aggregate_type = e.aggregate_type) AS old_cursor
    FROM event_publications p JOIN events e ON e.event_id = p.event_id
    GROUP BY e.aggregate_type;

INSERT OR IGNORE INTO event_publication_acks (id)
    SELECT e.id FROM events e JOIN arc_marked_types t ON t.aggregate_type = e.aggregate_type
    WHERE e.id > t.cursor
      AND (t.old_cursor IS NULL OR e.id <= t.old_cursor)
      AND NOT EXISTS (SELECT 1 FROM event_publications p WHERE p.event_id = e.event_id);

-- `WHERE true` lets SQLite parse the upsert after `INSERT ... SELECT`.
INSERT INTO event_publication_cursors (aggregate_type, last_event_id)
    SELECT aggregate_type, cursor FROM arc_marked_types WHERE true
    ON CONFLICT (aggregate_type) DO UPDATE
        SET last_event_id = MIN(last_event_id, excluded.last_event_id);

DELETE FROM event_publications;

DROP TABLE arc_marked_types;
