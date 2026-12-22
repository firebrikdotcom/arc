-- Cursor-based publication (arc-laravel, arc-es-sqlite): one row per aggregate type; every event of that
-- type with id > last_event_id and no row in event_publication_acks is pending delivery.
-- event_publication_acks holds delivered event ids (events.id) above their type's cursor,
-- written in batches by a background flush, never by the command's transaction.
-- event_publications (per-event markers) is retired; 2026-12-06-000001 converts its rows.
CREATE TABLE event_publication_cursors (
    aggregate_type TEXT PRIMARY KEY,
    last_event_id INTEGER NOT NULL
);

CREATE INDEX idx_events_type_id ON events(aggregate_type, id);

CREATE TABLE event_publication_acks (
    id INTEGER PRIMARY KEY
);
