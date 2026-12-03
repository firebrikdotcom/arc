//! Serialization for self-initializing PostgreSQL schemas.
//!
//! PostgreSQL's `CREATE TABLE IF NOT EXISTS` (and `CREATE INDEX IF NOT
//! EXISTS`) can still race when several processes initialize the same schema
//! at once: both check the catalog, both try to create the type row, and one
//! fails with a duplicate key on `pg_type_typname_nsp_index`. A transaction-
//! scoped advisory lock makes Arc's self-initializing schemas safe for
//! concurrent startup.

use crate::sqlx;
use crate::sqlx::postgres::PgPool;

/// One lock for all Arc-owned tables in a database.
const ARC_SCHEMA_SETUP_LOCK: i64 = 0x6172_635f_7363_6865; // "arc_sche"

/// Run each DDL statement, in order, while holding Arc's schema-setup advisory
/// lock. The lock and all statements share one transaction.
pub(crate) async fn with_schema_lock(pool: &PgPool, statements: &[&str]) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(ARC_SCHEMA_SETUP_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
    for statement in statements {
        sqlx::raw_sql(sqlx::AssertSqlSafe(*statement))
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(())
}
