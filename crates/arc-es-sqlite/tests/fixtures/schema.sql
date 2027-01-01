CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    timestamp BIGINT NOT NULL,
    actor_id TEXT NOT NULL,
    actor_session_id TEXT,
    source_ip TEXT,
    user_agent TEXT,
    timestamp_utc_us BIGINT NOT NULL,
    causation_id TEXT,
    correlation_id TEXT NOT NULL,
    integrity_signature TEXT,
    integrity_key_id TEXT,
    UNIQUE(aggregate_type, aggregate_id, sequence)
);

CREATE INDEX idx_events_aggregate ON events(aggregate_type, aggregate_id, sequence);
CREATE INDEX idx_events_type ON events(event_type);
CREATE INDEX idx_events_timestamp ON events(timestamp);
CREATE INDEX idx_events_id ON events(id);
CREATE INDEX idx_events_actor_id ON events(actor_id);
CREATE INDEX idx_events_correlation_id ON events(correlation_id);
CREATE INDEX idx_events_integrity_key_id ON events(integrity_key_id);

CREATE TABLE snapshots (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version BIGINT NOT NULL,
    state TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
);

CREATE TABLE jwt_sessions (
    jti TEXT NOT NULL PRIMARY KEY,
    actor_id TEXT NOT NULL,
    created_at_us BIGINT NOT NULL,
    expires_at_us BIGINT NOT NULL,
    revoked_at_us BIGINT
);

CREATE INDEX idx_jwt_sessions_actor_id ON jwt_sessions(actor_id);
CREATE INDEX idx_jwt_sessions_expires_at ON jwt_sessions(expires_at_us);

CREATE TABLE users_view (
    id TEXT NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    data TEXT NOT NULL
);

CREATE UNIQUE INDEX idx_users_view_email
    ON users_view(json_extract(data, '$.email'));

CREATE TABLE IF NOT EXISTS event_publications (event_id TEXT NOT NULL PRIMARY KEY REFERENCES events(event_id));
CREATE TABLE IF NOT EXISTS event_publication_cursors (aggregate_type TEXT PRIMARY KEY, last_event_id INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_events_type_id ON events(aggregate_type, id);
CREATE TABLE IF NOT EXISTS event_publication_acks (id INTEGER PRIMARY KEY);

CREATE TABLE projection_checkpoints (
    projection     TEXT   NOT NULL,
    version        BIGINT NOT NULL,
    aggregate_type TEXT   NOT NULL,
    aggregate_id   TEXT   NOT NULL,
    last_sequence  BIGINT NOT NULL,
    PRIMARY KEY (projection, aggregate_type, aggregate_id)
);

CREATE TABLE event_personal_data (
    event_id TEXT NOT NULL PRIMARY KEY,
    subject_id TEXT NOT NULL,
    fields TEXT NOT NULL,
    salt TEXT NOT NULL,
    created_at_us BIGINT NOT NULL
);

CREATE INDEX idx_event_personal_data_subject ON event_personal_data(subject_id);

CREATE TABLE event_personal_erasures (
    event_id TEXT NOT NULL PRIMARY KEY,
    erased_at_us BIGINT NOT NULL
);
