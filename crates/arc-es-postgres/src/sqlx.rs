//! The subset of the `sqlx` 0.9 facade this crate uses, taken from `sqlx-core` and
//! `sqlx-postgres` directly.
//!
//! The `sqlx` facade crate lists its MySQL and SQLite drivers as optional dependencies,
//! and Cargo records optional dependencies in `Cargo.lock` even when their features are
//! off. Depending on the facade therefore pins `libsqlite3-sys` below the release Arc's
//! Diesel stack uses (and below the fix for RUSTSEC-2026-0459). The facade only
//! re-exports these items, so the types are identical: an application that depends on
//! the `sqlx` 0.9 facade passes its `sqlx::PgPool` and `&mut sqlx::PgConnection`, and
//! can share a transaction with Arc exactly as before.
#![allow(unused_imports)]

pub(crate) use sqlx_core::connection::Connection;
pub(crate) use sqlx_core::query::query;
pub(crate) use sqlx_core::query_scalar::query_scalar;
pub(crate) use sqlx_core::raw_sql::raw_sql;
pub(crate) use sqlx_core::row::Row;
pub(crate) use sqlx_core::sql_str::AssertSqlSafe;
pub(crate) use sqlx_core::transaction::Transaction;
pub(crate) use sqlx_core::Error;
pub(crate) use sqlx_postgres::{PgConnection, PgDatabaseError, PgExecutor, PgSeverity, Postgres};

pub(crate) mod postgres {
    pub(crate) use sqlx_core::pool::PoolConnection;
    pub(crate) use sqlx_postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
}
