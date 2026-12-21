-- Rebuild a marker for every event still pending under its type's cursor, so a version that
-- reads markers sees the same pending set. The cursor tables stay for
-- 2026-12-05-000001_create_publication_cursors's down migration to drop.
INSERT OR IGNORE INTO event_publications (event_id)
    SELECT e.event_id FROM events e
    JOIN event_publication_cursors c ON c.aggregate_type = e.aggregate_type
    WHERE e.id > c.last_event_id
      AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id);
