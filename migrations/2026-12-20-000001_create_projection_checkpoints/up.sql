-- One row per (projection, aggregate): every handled event of that aggregate
-- with sequence <= last_sequence has been applied by projector `version`.
-- See docs/architecture-decisions/0006-projection-checkpoints.md.
CREATE TABLE projection_checkpoints (
    projection     TEXT   NOT NULL,
    version        BIGINT NOT NULL,
    aggregate_type TEXT   NOT NULL,
    aggregate_id   TEXT   NOT NULL,
    last_sequence  BIGINT NOT NULL,
    PRIMARY KEY (projection, aggregate_type, aggregate_id)
);
