//! The store's SQL, one hand-written statement per database.
//!
//! Laravel runs raw SQL with the backend's own placeholders (`?` on SQLite, `$1` on
//! PostgreSQL), so each statement comes in a [`Sql`] pair and the connection's [`Dialect`]
//! picks one. The PostgreSQL statements mirror `arc_es_postgres::PostgresEventStore`, so one
//! database can be read and written by both stores, as the SQLite ones mirror
//! `arc_es_sqlite::SqliteEventStore`.

use laravel::db::Driver;

/// The database family a connection speaks, among the ones this crate supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dialect {
    Sqlite,
    Postgres,
}

impl Dialect {
    /// The dialect of a Laravel connection's driver.
    ///
    /// # Errors
    ///
    /// Fails for MySQL and MariaDB, and for a backend whose cargo feature is off.
    pub(crate) fn of(driver: Driver) -> laravel::Result<Self> {
        match driver {
            #[cfg(feature = "sqlite")]
            Driver::Sqlite => Ok(Self::Sqlite),
            #[cfg(feature = "postgres")]
            Driver::Postgres => Ok(Self::Postgres),
            other => Err(laravel::Error::msg(format!(
                "Arc's Laravel event store supports SQLite and PostgreSQL connections (each \
                 behind its cargo feature: `sqlite`, `postgres`), not {other}{}",
                match other {
                    Driver::Sqlite | Driver::Postgres => " with this build's features",
                    _ => "",
                }
            ))),
        }
    }
}

/// One statement, written for each supported database.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Sql {
    pub(crate) sqlite: &'static str,
    pub(crate) postgres: &'static str,
}

impl Sql {
    pub(crate) const fn on(&self, dialect: Dialect) -> &'static str {
        match dialect {
            Dialect::Sqlite => self.sqlite,
            Dialect::Postgres => self.postgres,
        }
    }
}

/// Every column of `events`, in the order `EventRecord::from_row` reads them, then `rest`.
/// PostgreSQL returns the JSON payload as its stored text and needs `timestamp` quoted.
macro_rules! select_events {
    ($sqlite:literal, $postgres:literal) => {
        Sql {
            sqlite: concat!(
                "SELECT id, event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload, timestamp, actor_id, actor_session_id, source_ip, user_agent, \
                 timestamp_utc_us, causation_id, correlation_id, integrity_signature, \
                 integrity_key_id FROM events ",
                $sqlite
            ),
            postgres: concat!(
                "SELECT id, event_id, aggregate_type, aggregate_id, sequence, event_type, \
                 payload::text AS payload, \"timestamp\", actor_id, actor_session_id, \
                 source_ip, user_agent, timestamp_utc_us, causation_id, correlation_id, \
                 integrity_signature, integrity_key_id FROM events ",
                $postgres
            ),
        }
    };
}

pub(crate) const EVENT_AT: Sql = select_events!(
    "WHERE aggregate_type = ? AND aggregate_id = ? AND sequence = ? LIMIT 1",
    "WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3 LIMIT 1"
);

pub(crate) const EVENTS_FROM: Sql = select_events!(
    "WHERE aggregate_id = ? AND sequence >= ? ORDER BY sequence ASC",
    "WHERE aggregate_id = $1 AND sequence >= $2 ORDER BY sequence ASC"
);

pub(crate) const STREAM_FROM: Sql = select_events!(
    "WHERE aggregate_type = ? AND aggregate_id = ? AND sequence >= ? ORDER BY sequence ASC",
    "WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence >= $3 ORDER BY sequence ASC"
);

pub(crate) const ALL_FROM: Sql = select_events!(
    "WHERE id >= ? ORDER BY id ASC",
    "WHERE id >= $1 ORDER BY id ASC"
);

/// Persist a batch of acknowledgements, bound as a JSON array of `events.id`s (visible to
/// query listeners).
pub(crate) const INSERT_ACKS: Sql = Sql {
    sqlite: "INSERT OR IGNORE INTO event_publication_acks (id) SELECT value FROM json_each(?)",
    postgres: "INSERT INTO event_publication_acks (id) \
               SELECT value::bigint FROM jsonb_array_elements_text($1::jsonb) \
               ON CONFLICT DO NOTHING",
};

/// Insert one event and return its `events.id`. On PostgreSQL, an event whose stream already
/// has its sequence (another writer appended first) inserts nothing and returns no row,
/// instead of a unique violation: the violation's ERROR, DETAIL and STATEMENT lines in the
/// server log, hundreds a second under contention, fill the log pipe and stall every backend.
pub(crate) const INSERT_EVENT: Sql = Sql {
    sqlite: "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, \
             event_type, payload, timestamp, actor_id, actor_session_id, source_ip, user_agent, \
             timestamp_utc_us, causation_id, correlation_id, integrity_signature, \
             integrity_key_id) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
    postgres: "INSERT INTO events (event_id, aggregate_type, aggregate_id, sequence, \
               event_type, payload, \"timestamp\", actor_id, actor_session_id, source_ip, \
               user_agent, timestamp_utc_us, causation_id, correlation_id, \
               integrity_signature, integrity_key_id) \
               VALUES ($1, $2, $3, $4, $5, $6::text::json, $7, $8, $9, $10, $11, $12, $13, \
               $14, $15, $16) ON CONFLICT (aggregate_type, aggregate_id, sequence) DO NOTHING \
               RETURNING id",
};

/// 1 when the table named by the bound value exists, else 0.
pub(crate) const TABLE_EXISTS: Sql = Sql {
    sqlite: "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
    postgres: "SELECT CASE WHEN to_regclass($1) IS NULL THEN 0::int8 ELSE 1::int8 END",
};

pub(crate) const PREVIOUS_IN_STREAM: Sql = Sql {
    sqlite: "SELECT sequence, integrity_signature, integrity_key_id FROM events \
             WHERE aggregate_id = ? AND sequence < ? AND aggregate_type = ? \
             ORDER BY sequence DESC LIMIT 1",
    postgres: "SELECT sequence, integrity_signature, integrity_key_id FROM events \
               WHERE aggregate_id = $1 AND sequence < $2 AND aggregate_type = $3 \
               ORDER BY sequence DESC LIMIT 1",
};

pub(crate) const PREVIOUS_IN_ANY: Sql = Sql {
    sqlite: "SELECT sequence, integrity_signature, integrity_key_id FROM events \
             WHERE aggregate_id = ? AND sequence < ? ORDER BY sequence DESC LIMIT 1",
    postgres: "SELECT sequence, integrity_signature, integrity_key_id FROM events \
               WHERE aggregate_id = $1 AND sequence < $2 ORDER BY sequence DESC LIMIT 1",
};

pub(crate) const SIGNATURE_AT: Sql = Sql {
    sqlite: "SELECT integrity_signature FROM events \
             WHERE aggregate_type = ? AND aggregate_id = ? AND sequence = ?",
    postgres: "SELECT integrity_signature FROM events \
               WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
};

pub(crate) const CHAIN_ROW_AT: Sql = Sql {
    sqlite: "SELECT sequence, integrity_signature, integrity_key_id \
             FROM events WHERE aggregate_type = ? AND aggregate_id = ? AND sequence = ?",
    postgres: "SELECT sequence, integrity_signature, integrity_key_id \
               FROM events WHERE aggregate_type = $1 AND aggregate_id = $2 AND sequence = $3",
};

pub(crate) const EVENT_BY_ID: Sql = Sql {
    sqlite: "SELECT aggregate_type, id FROM events WHERE event_id = ?",
    postgres: "SELECT aggregate_type, id FROM events WHERE event_id = $1",
};

pub(crate) const READ_CURSOR: Sql = Sql {
    sqlite: "SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = ?",
    postgres: "SELECT last_event_id FROM event_publication_cursors WHERE aggregate_type = $1",
};

/// Make sure a type's cursor exists below its first event. SQLite commits in id order under
/// its single writer, so an existing cursor is already below and is kept. PostgreSQL commits
/// `BIGSERIAL` ids out of order, so the lower of the two wins, as in `arc_es_postgres`.
pub(crate) const SEED_CURSOR: Sql = Sql {
    sqlite: "INSERT OR IGNORE INTO event_publication_cursors (aggregate_type, last_event_id) \
             VALUES (?, ?)",
    postgres: "INSERT INTO event_publication_cursors (aggregate_type, last_event_id) \
               VALUES ($1, $2) ON CONFLICT (aggregate_type) DO UPDATE \
               SET last_event_id = LEAST(event_publication_cursors.last_event_id, \
               EXCLUDED.last_event_id)",
};

/// Recreate a cursor row a database reset removed.
pub(crate) const RECREATE_CURSOR: Sql = Sql {
    sqlite: "INSERT INTO event_publication_cursors (aggregate_type, last_event_id) \
             VALUES (?, ?)",
    postgres: SEED_CURSOR.postgres,
};

/// The first event after the cursor nobody acknowledged.
pub(crate) const FIRST_UNACKED: Sql = Sql {
    sqlite: "SELECT e.id FROM events e WHERE e.aggregate_type = ? AND e.id > ? \
             AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
             ORDER BY e.id LIMIT 1",
    postgres: "SELECT e.id FROM events e WHERE e.aggregate_type = $1 AND e.id > $2 \
               AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
               ORDER BY e.id LIMIT 1",
};

/// The last event of a type between the cursor and the first unacknowledged event.
pub(crate) const LAST_BEFORE: Sql = Sql {
    sqlite: "SELECT MAX(id) FROM events WHERE aggregate_type = ? AND id > ? AND id < ?",
    postgres: "SELECT MAX(id) FROM events WHERE aggregate_type = $1 AND id > $2 AND id < $3",
};

pub(crate) const MOVE_CURSOR: Sql = Sql {
    sqlite: "UPDATE event_publication_cursors SET last_event_id = ? WHERE aggregate_type = ?",
    postgres: "UPDATE event_publication_cursors SET last_event_id = $1 \
               WHERE aggregate_type = $2",
};

pub(crate) const DELETE_PASSED_ACKS: Sql = Sql {
    sqlite: "DELETE FROM event_publication_acks WHERE id IN (SELECT id FROM events \
             WHERE aggregate_type = ? AND id > ? AND id <= ?)",
    postgres: "DELETE FROM event_publication_acks WHERE id IN (SELECT id FROM events \
               WHERE aggregate_type = $1 AND id > $2 AND id <= $3)",
};

pub(crate) const STREAM_VERSION: Sql = Sql {
    sqlite: "SELECT MAX(sequence) FROM events WHERE aggregate_type = ? AND aggregate_id = ?",
    postgres: "SELECT MAX(sequence) FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
};

/// Which ids of a JSON array of event ids are stored: one bound value on both databases,
/// whatever the batch's size.
pub(crate) const STORED_IDS: Sql = Sql {
    sqlite: "SELECT event_id FROM events WHERE event_id IN (SELECT value FROM json_each(?))",
    postgres: "SELECT event_id FROM events \
               WHERE event_id IN (SELECT json_array_elements_text($1::text::json))",
};

pub(crate) const VERSION: Sql = Sql {
    sqlite: "SELECT MAX(sequence) FROM events WHERE aggregate_id = ?",
    postgres: "SELECT MAX(sequence) FROM events WHERE aggregate_id = $1",
};

/// Replace the stream's stored snapshot (one per stream), unless the stored one is newer.
/// PostgreSQL keeps the state as JSONB, as `arc_es_postgres` does.
pub(crate) const UPSERT_SNAPSHOT: Sql = Sql {
    sqlite: "INSERT INTO snapshots \
             (aggregate_id, aggregate_type, version, state, created_at) VALUES (?, ?, ?, ?, ?) \
             ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE SET version = excluded.version, \
             state = excluded.state, created_at = excluded.created_at \
             WHERE snapshots.version <= excluded.version",
    postgres: "INSERT INTO snapshots \
               (aggregate_id, aggregate_type, version, state, created_at) \
               VALUES ($1, $2, $3, $4::text::jsonb, $5) \
               ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE SET \
               version = EXCLUDED.version, state = EXCLUDED.state, \
               created_at = EXCLUDED.created_at \
               WHERE snapshots.version <= EXCLUDED.version",
};

pub(crate) const SNAPSHOT_OF: Sql = Sql {
    sqlite: "SELECT aggregate_id, aggregate_type, version, state, created_at FROM snapshots \
             WHERE aggregate_id = ? LIMIT 1",
    postgres: "SELECT aggregate_id, aggregate_type, version, state::text AS state, created_at \
               FROM snapshots WHERE aggregate_id = $1 LIMIT 1",
};

pub(crate) const SNAPSHOT_FOR: Sql = Sql {
    sqlite: "SELECT aggregate_id, aggregate_type, version, state, created_at FROM snapshots \
             WHERE aggregate_type = ? AND aggregate_id = ? LIMIT 1",
    postgres: "SELECT aggregate_id, aggregate_type, version, state::text AS state, created_at \
               FROM snapshots WHERE aggregate_type = $1 AND aggregate_id = $2 LIMIT 1",
};

/// A type's unacknowledged events after its cursor, in append order.
pub(crate) const PENDING: Sql = Sql {
    sqlite: "SELECT e.aggregate_id, e.sequence, e.timestamp_utc_us FROM events e \
             WHERE e.aggregate_type = ? AND e.id > ? AND NOT EXISTS \
             (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
             ORDER BY e.id LIMIT ?",
    postgres: "SELECT e.aggregate_id, e.sequence, e.timestamp_utc_us FROM events e \
               WHERE e.aggregate_type = $1 AND e.id > $2 AND NOT EXISTS \
               (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id) \
               ORDER BY e.id LIMIT $3",
};

/// PostgreSQL only: the first statement of a cursor move. The lock waits for every in-flight
/// append, and only a snapshot taken after it sees them; READ COMMITTED takes one per
/// statement, so the move is correct whatever `default_transaction_isolation` says, even if
/// a statement before the lock ever takes a snapshot.
pub(crate) const PG_READ_COMMITTED: &str = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";

/// PostgreSQL only: bound the cursor flush's wait for its table lock, for this transaction.
/// A utility statement, unlike `SELECT set_config(..)`: under a `REPEATABLE READ` or
/// `SERIALIZABLE` default isolation a `SELECT` before the lock would take the transaction's
/// snapshot, and the move would miss an append that committed while it waited.
pub(crate) const PG_FLUSH_LOCK_TIMEOUT: &str = "SET LOCAL lock_timeout = '50ms'";

/// PostgreSQL only: wait for every in-flight append, and keep new ones out, while the cursor
/// moves, so no event with a lower id commits after the cursor passed it.
pub(crate) const PG_LOCK_EVENTS: &str = "LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE";

/// [`PG_LOCK_EVENTS`] without waiting: fails with `55P03` while any append is in flight.
pub(crate) const PG_LOCK_EVENTS_NOWAIT: &str =
    "LOCK TABLE events IN SHARE ROW EXCLUSIVE MODE NOWAIT";

/// PostgreSQL only: whether another session holds a lock on `events` that conflicts with
/// [`PG_LOCK_EVENTS`] (an append's `ROW EXCLUSIVE`, or stronger). Run outside the cursor
/// move's transaction, so the flush skips a move that `NOWAIT` would refuse without the
/// `55P03` ERROR, which the server logs, and which under constant appends is several a
/// second. Only a hint: `NOWAIT` still decides when the probe finds nothing.
pub(crate) const PG_EVENTS_LOCKED: &str = "SELECT EXISTS (SELECT 1 FROM pg_locks \
     WHERE locktype = 'relation' AND granted AND pid <> pg_backend_pid() \
     AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
     AND relation = 'events'::regclass \
     AND mode IN ('RowExclusiveLock', 'ShareUpdateExclusiveLock', 'ShareLock', \
     'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock'))";

/// PostgreSQL only: what identifies the database a connection writes to.
pub(crate) const PG_IDENTITY: &str = "SELECT current_database() || '|' || \
     COALESCE(current_schema(), '') || '|' || COALESCE(host(inet_server_addr()), '') || '|' || \
     COALESCE(inet_server_port()::text, '')";

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: &[(&str, Sql)] = &[
        ("EVENT_AT", EVENT_AT),
        ("EVENTS_FROM", EVENTS_FROM),
        ("STREAM_FROM", STREAM_FROM),
        ("ALL_FROM", ALL_FROM),
        ("INSERT_ACKS", INSERT_ACKS),
        ("INSERT_EVENT", INSERT_EVENT),
        ("TABLE_EXISTS", TABLE_EXISTS),
        ("PREVIOUS_IN_STREAM", PREVIOUS_IN_STREAM),
        ("PREVIOUS_IN_ANY", PREVIOUS_IN_ANY),
        ("SIGNATURE_AT", SIGNATURE_AT),
        ("CHAIN_ROW_AT", CHAIN_ROW_AT),
        ("EVENT_BY_ID", EVENT_BY_ID),
        ("READ_CURSOR", READ_CURSOR),
        ("SEED_CURSOR", SEED_CURSOR),
        ("RECREATE_CURSOR", RECREATE_CURSOR),
        ("FIRST_UNACKED", FIRST_UNACKED),
        ("LAST_BEFORE", LAST_BEFORE),
        ("MOVE_CURSOR", MOVE_CURSOR),
        ("DELETE_PASSED_ACKS", DELETE_PASSED_ACKS),
        ("STREAM_VERSION", STREAM_VERSION),
        ("STORED_IDS", STORED_IDS),
        ("VERSION", VERSION),
        ("UPSERT_SNAPSHOT", UPSERT_SNAPSHOT),
        ("SNAPSHOT_OF", SNAPSHOT_OF),
        ("SNAPSHOT_FOR", SNAPSHOT_FOR),
        ("PENDING", PENDING),
    ];

    /// The `$n` placeholders of a PostgreSQL statement, which must be `$1..=$max`.
    fn postgres_placeholders(sql: &str) -> Vec<usize> {
        let mut found = Vec::new();
        let bytes = sql.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'$' {
                let digits: String = sql[i + 1..]
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                if !digits.is_empty() {
                    found.push(digits.parse().unwrap());
                    i += digits.len();
                }
            }
            i += 1;
        }
        found
    }

    #[test]
    fn each_pair_binds_the_same_number_of_values() {
        for (name, sql) in ALL {
            let sqlite = sql.sqlite.matches('?').count();
            let mut postgres = postgres_placeholders(sql.postgres);
            assert!(
                !sql.postgres.contains('?'),
                "{name}: `?` in the PostgreSQL statement"
            );
            assert!(
                !sql.sqlite.contains('$'),
                "{name}: `$` in the SQLite statement"
            );
            postgres.sort_unstable();
            postgres.dedup();
            assert_eq!(
                postgres,
                (1..=sqlite).collect::<Vec<_>>(),
                "{name}: placeholders differ"
            );
        }
    }

    #[test]
    fn unsupported_drivers_are_refused() {
        assert!(Dialect::of(Driver::MySql).is_err());
        assert!(Dialect::of(Driver::MariaDb).is_err());
    }
}
