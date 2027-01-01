-- The forgettable payload fields (ARC_FORGETTABLE_PAYLOADS), beside the append-only events.
-- The erasures name no person: only events, and when. See docs/forgettable-payloads.md and
-- docs/architecture-decisions/0008-forgettable-payloads.md.
-- IF NOT EXISTS: a database that a pre-release build set up at runtime already has them.
CREATE TABLE IF NOT EXISTS event_personal_data (
    event_id TEXT NOT NULL PRIMARY KEY,
    subject_id TEXT NOT NULL,
    fields TEXT NOT NULL,
    salt TEXT NOT NULL,
    created_at_us BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_event_personal_data_subject ON event_personal_data(subject_id);
CREATE TABLE IF NOT EXISTS event_personal_erasures (
    event_id TEXT NOT NULL PRIMARY KEY,
    erased_at_us BIGINT NOT NULL
);
