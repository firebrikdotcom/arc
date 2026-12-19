-- PostgreSQL applications: arc-web creates events, snapshots,
-- event_publications and jwt_sessions itself at startup. This migration
-- matches the users_view table the read-model store also self-initializes.
CREATE TABLE IF NOT EXISTS users_view (
    id      TEXT   NOT NULL PRIMARY KEY,
    version BIGINT NOT NULL,
    data    JSONB  NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_view_email
    ON users_view ((data ->> 'email'));
