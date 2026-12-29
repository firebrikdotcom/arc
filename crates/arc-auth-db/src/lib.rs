//! Database identity provider for Arc: `users`, `roles`, `user_roles`,
//! `browser_sessions` and `role_changes`, bootstrapped by [`DbIdentityPlugin`] setup.
//!
//! SQLite is always available. PostgreSQL is available with the `postgres`
//! cargo feature; the backend is chosen from the database URL
//! (`postgres://` or `postgresql://` selects PostgreSQL, anything else is a
//! SQLite path).
use arc_auth_core::{
    AuthError, CollectionPage, CollectionQuery, Identity, IdentityStore, RoleActor, RoleChange,
};
use arc_web::{ArcAppBuilder, ArcPlugin, PluginSetupContext};
use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use async_trait::async_trait;
use diesel::{connection::SimpleConnection, prelude::*, sql_query};
use rand::rngs::OsRng;
use std::{
    borrow::Cow,
    io::{self, IsTerminal, Write},
    sync::Arc,
};
use uuid::Uuid;

const IDENTITY_ROLES_MIGRATION: &str =
    include_str!("../migrations/90000000000000_identity_roles/up.sql");
const BROWSER_SESSIONS_MIGRATION: &str =
    include_str!("../migrations/90000000000001_browser_sessions/up.sql");
const ROLE_CHANGES_MIGRATION: &str =
    include_str!("../migrations/90000000000002_role_changes/up.sql");

/// PostgreSQL DDL for the `users`, `roles` and `user_roles` tables (and the
/// seeded `admin`/`user` roles). [`DbIdentityPlugin`] setup applies it; it is
/// exported for applications that manage their Postgres schema themselves.
pub const POSTGRES_IDENTITY_ROLES_MIGRATION: &str =
    include_str!("../migrations/postgres/90000000000000_identity_roles/up.sql");
/// PostgreSQL DDL for the `browser_sessions` table.
pub const POSTGRES_BROWSER_SESSIONS_MIGRATION: &str =
    include_str!("../migrations/postgres/90000000000001_browser_sessions/up.sql");
/// PostgreSQL DDL for the `role_changes` table, the history of role changes.
pub const POSTGRES_ROLE_CHANGES_MIGRATION: &str =
    include_str!("../migrations/postgres/90000000000002_role_changes/up.sql");

/// Refuses a user's change to their own roles when `true`. Off by default. Another value than
/// `true`, `false`, `1` or `0` refuses to start ([`DbIdentityStore::check`]).
pub const BLOCK_OWN_ROLE_CHANGE: &str = "AUTH_BLOCK_OWN_ROLE_CHANGE";

/// Applied to every SQLite connection: wait up to 5 s for a lock held by
/// another connection.
const SQLITE_BUSY_TIMEOUT: &str = "PRAGMA busy_timeout = 5000";

/// Serializes concurrent Postgres schema setup (arbitrary, stable key).
#[cfg(feature = "postgres")]
const POSTGRES_SETUP_LOCK: i64 = 0x6172_635f_6175_7468; // "arc_auth"
/// Serializes the Postgres first-administrator bootstrap (arbitrary, stable key).
#[cfg(feature = "postgres")]
const POSTGRES_BOOTSTRAP_LOCK: i64 = 0x6172_635f_6164_6d6e; // "arc_admn"
/// Serializes Postgres role changes (arbitrary, stable key).
#[cfg(feature = "postgres")]
const POSTGRES_ROLES_LOCK: i64 = 0x6172_635f_726f_6c65; // "arc_role"

/// Storage backend selected from a database URL by Arc's shared resolver
/// (`arc_stack::config`, ADR 0005).
use arc_web::helpers::config::{parse_on_off_setting, DatabaseConfig, DatabaseDriver as Backend};

/// Checks that `DATABASE_DRIVER` (when set and non-empty) is known and agrees
/// with the URL's backend, using the same rule as the rest of Arc. Cargo
/// features are not checked here, so a PostgreSQL URL without this crate's
/// `postgres` feature reports this crate's own feature message.
fn check_driver(driver: Option<&str>, url: &str) -> io::Result<Backend> {
    DatabaseConfig::classify(driver, url)
}

/// Connection to whichever backend the URL names.
enum AnyConnection {
    Sqlite(SqliteConnection),
    #[cfg(feature = "postgres")]
    Postgres(diesel::PgConnection),
}
impl AnyConnection {
    fn establish(url: &str) -> Result<Self, String> {
        match Backend::from_url(url).map_err(|e| e.to_string())? {
            Backend::Sqlite => {
                let mut c = SqliteConnection::establish(url).map_err(|e| e.to_string())?;
                // Wait for a concurrent writer (another login, setup or
                // request) instead of failing at once with `database is
                // locked`.
                c.batch_execute(SQLITE_BUSY_TIMEOUT)
                    .map_err(|e| e.to_string())?;
                Ok(Self::Sqlite(c))
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres => diesel::PgConnection::establish(
                &arc_web::helpers::config::normalize_database_url(url),
            )
            .map(Self::Postgres)
            .map_err(|e| e.to_string()),
            #[cfg(not(feature = "postgres"))]
            Backend::Postgres => Err(
                "PostgreSQL database URLs require arc-auth-db's `postgres` cargo feature".into(),
            ),
        }
    }
    fn install_schema(&mut self) -> QueryResult<()> {
        match self {
            Self::Sqlite(c) => c.install_schema(),
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => c.install_schema(),
        }
    }
    fn check_history_table(&mut self) -> Result<(), AuthError> {
        match self {
            Self::Sqlite(c) => sqlite_ops::check_history_table(c),
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => postgres_ops::check_history_table(c),
        }
    }
    fn has_users(&mut self) -> Result<bool, AuthError> {
        match self {
            Self::Sqlite(c) => sqlite_ops::has_users(c),
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => postgres_ops::has_users(c),
        }
    }
    fn bootstrap_admin(
        &mut self,
        name: &str,
        email: &str,
        password: &str,
    ) -> Result<bool, AuthError> {
        match self {
            Self::Sqlite(c) => sqlite_ops::bootstrap_admin(c, name, email, password),
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => postgres_ops::bootstrap_admin(c, name, email, password),
        }
    }
    #[cfg(test)]
    fn batch_execute(&mut self, sql: &str) -> QueryResult<()> {
        match self {
            Self::Sqlite(c) => c.batch_execute(sql),
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => c.batch_execute(sql),
        }
    }
}

/// Per-backend SQL dialect and transaction behaviour.
trait Dialect: Connection + Sized {
    const POSTGRES: bool;
    /// A transaction that takes the write lock up front where the backend
    /// distinguishes (SQLite `BEGIN IMMEDIATE`).
    fn write_transaction<T, E, F>(&mut self, f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Self) -> Result<T, E>,
        E: From<diesel::result::Error>;
    /// Idempotently create every table this crate owns.
    fn install_schema(&mut self) -> QueryResult<()>;
    /// Inside a [`Self::write_transaction`], serialize the first-administrator
    /// bootstrap against concurrent setups. SQLite's `BEGIN IMMEDIATE` already
    /// does; PostgreSQL takes a transaction-level advisory lock.
    fn serialize_bootstrap(&mut self) -> QueryResult<()>;
    /// Inside a [`Self::write_transaction`], let one role change or (de)activation run at a
    /// time, so each one reads what the previous one left and counts the administrators that
    /// remain.
    fn serialize_role_change(&mut self) -> QueryResult<()>;
}
impl Dialect for SqliteConnection {
    const POSTGRES: bool = false;
    fn write_transaction<T, E, F>(&mut self, f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Self) -> Result<T, E>,
        E: From<diesel::result::Error>,
    {
        self.immediate_transaction(f)
    }
    fn install_schema(&mut self) -> QueryResult<()> {
        // One `BEGIN IMMEDIATE` transaction takes the write lock once,
        // waiting through the busy timeout, and commits the DDL as one unit
        // instead of one autocommit commit per statement, so overlapping
        // setups do not exhaust the busy timeout.
        self.immediate_transaction(|c| {
            c.batch_execute(IDENTITY_ROLES_MIGRATION)?;
            c.batch_execute(BROWSER_SESSIONS_MIGRATION)?;
            c.batch_execute(ROLE_CHANGES_MIGRATION)
        })
    }
    fn serialize_bootstrap(&mut self) -> QueryResult<()> {
        Ok(())
    }
    fn serialize_role_change(&mut self) -> QueryResult<()> {
        Ok(())
    }
}
#[cfg(feature = "postgres")]
impl Dialect for diesel::PgConnection {
    const POSTGRES: bool = true;
    fn write_transaction<T, E, F>(&mut self, f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Self) -> Result<T, E>,
        E: From<diesel::result::Error>,
    {
        // Whatever the server's default is: a statement that waited for an advisory lock
        // must be followed by statements that see what the lock's last holder committed.
        self.build_transaction().read_committed().run(f)
    }
    fn install_schema(&mut self) -> QueryResult<()> {
        self.transaction(|c| {
            sql_query("SELECT pg_advisory_xact_lock($1)")
                .bind::<diesel::sql_types::BigInt, _>(POSTGRES_SETUP_LOCK)
                .execute(c)?;
            c.batch_execute(POSTGRES_IDENTITY_ROLES_MIGRATION)?;
            c.batch_execute(POSTGRES_BROWSER_SESSIONS_MIGRATION)?;
            c.batch_execute(POSTGRES_ROLE_CHANGES_MIGRATION)
        })
    }
    fn serialize_bootstrap(&mut self) -> QueryResult<()> {
        sql_query("SELECT pg_advisory_xact_lock($1)")
            .bind::<diesel::sql_types::BigInt, _>(POSTGRES_BOOTSTRAP_LOCK)
            .execute(self)
            .map(|_| ())
    }
    fn serialize_role_change(&mut self) -> QueryResult<()> {
        sql_query("SELECT pg_advisory_xact_lock($1)")
            .bind::<diesel::sql_types::BigInt, _>(POSTGRES_ROLES_LOCK)
            .execute(self)
            .map(|_| ())
    }
}

/// Statement text for `C`: SQLite SQL as written, or the Postgres variant with
/// `?` placeholders renumbered to `$1, $2, ...`.
fn sql<C: Dialect>(sqlite: &'static str, postgres: &'static str) -> Cow<'static, str> {
    if !C::POSTGRES {
        return Cow::Borrowed(sqlite);
    }
    let mut out = String::with_capacity(postgres.len() + 8);
    let mut n = 0;
    for ch in postgres.chars() {
        if ch == '?' {
            n += 1;
            out.push('$');
            out.push_str(&n.to_string());
        } else {
            out.push(ch);
        }
    }
    Cow::Owned(out)
}
/// Statement whose text is the same on both backends apart from placeholders.
fn same<C: Dialect>(statement: &'static str) -> Cow<'static, str> {
    sql::<C>(statement, statement)
}

const MISSING_HISTORY: &str = "the role_changes table is missing; run `make setup` to create it";

struct BrowserStoreError(AuthError);
impl From<AuthError> for BrowserStoreError {
    fn from(error: AuthError) -> Self {
        Self(error)
    }
}
impl From<diesel::result::Error> for BrowserStoreError {
    fn from(error: diesel::result::Error) -> Self {
        Self(AuthError::Store(error.to_string()))
    }
}

#[derive(Clone)]
pub struct DbIdentityStore {
    database_url: String,
    /// `AUTH_BLOCK_OWN_ROLE_CHANGE`, or the message about its invalid value.
    block_own_role_change: Result<bool, String>,
}
impl DbIdentityStore {
    /// Reads `AUTH_BLOCK_OWN_ROLE_CHANGE` once, here. An invalid value makes [`Self::check`]
    /// (and so [`DbIdentityPlugin`] at `serve`) refuse to start; a store used without that check
    /// refuses changes to one's own roles, as a typing mistake must not switch a protection off.
    pub fn new(database_url: impl Into<String>) -> Self {
        let value = std::env::var_os(BLOCK_OWN_ROLE_CHANGE);
        let value = value.map(|value| value.to_string_lossy().into_owned());
        Self::with_setting(database_url, value.as_deref())
    }
    /// The store with `value` for `AUTH_BLOCK_OWN_ROLE_CHANGE` (`None`: unset).
    fn with_setting(database_url: impl Into<String>, value: Option<&str>) -> Self {
        Self {
            database_url: database_url.into(),
            block_own_role_change: parse_on_off_setting(BLOCK_OWN_ROLE_CHANGE, value)
                .map_err(|error| error.to_string()),
        }
    }
    /// Refuse (`true`) or allow a user's change to their own roles, whatever
    /// `AUTH_BLOCK_OWN_ROLE_CHANGE` says. [`RoleActor::System`] is never refused.
    pub fn with_block_own_role_change(mut self, block: bool) -> Self {
        self.block_own_role_change = Ok(block);
        self
    }
    /// What a start needs: a valid `AUTH_BLOCK_OWN_ROLE_CHANGE`, and the tables that `make setup`
    /// creates, including `role_changes` (added in 0.14), so an app upgraded without running
    /// setup fails here and not at its first role change. [`DbIdentityPlugin`] calls it before
    /// `serve` starts.
    ///
    /// # Errors
    ///
    /// `InvalidInput` with `invalid AUTH_BLOCK_OWN_ROLE_CHANGE `value`; expected true or false`,
    /// or `the role_changes table is missing; run `make setup` to create it`, or a connection
    /// error.
    pub async fn check(&self) -> io::Result<()> {
        if let Err(message) = &self.block_own_role_change {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message.clone()));
        }
        let mut connection = self.connect().map_err(io::Error::other)?;
        connection
            .check_history_table()
            .map_err(|error| match error {
                AuthError::Store(message) if message == MISSING_HISTORY => {
                    io::Error::new(io::ErrorKind::NotFound, message)
                }
                other => io::Error::other(other.to_string()),
            })
    }
    fn connect(&self) -> Result<AnyConnection, AuthError> {
        AnyConnection::establish(&self.database_url).map_err(AuthError::Store)
    }
    /// The setting, or `true` (refuse) when it was invalid.
    fn block_own(&self) -> bool {
        match &self.block_own_role_change {
            Ok(block) => *block,
            Err(message) => {
                tracing::error!("{message}. Changes to one's own roles are refused");
                true
            }
        }
    }
}

#[derive(QueryableByName)]
struct UserRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    email: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    password_hash: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    active: i32,
}
#[derive(QueryableByName)]
struct RoleRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
}
#[derive(QueryableByName)]
struct RoleChangeRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    user_id: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    changed_by: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    changed_by_name: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Text)]
    old_roles: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    new_roles: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    changed_at: i64,
}
#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
fn validate(name: &str, email: &str) -> Result<String, AuthError> {
    if name.trim().is_empty() {
        return Err(AuthError::InvalidInput("name is required".into()));
    }
    let email = email.trim().to_ascii_lowercase();
    if !email
        .split_once('@')
        .is_some_and(|(l, r)| !l.is_empty() && r.contains('.'))
    {
        return Err(AuthError::InvalidInput("valid email is required".into()));
    }
    Ok(email)
}
fn hash(password: &str) -> Result<String, AuthError> {
    Argon2::default()
        .hash_password(password.as_bytes(), &SaltString::generate(&mut OsRng))
        .map(|h| h.to_string())
        .map_err(|e| AuthError::Store(e.to_string()))
}
/// Role names without surrounding spaces, sorted and without repeats.
fn role_names(names: &[String]) -> Vec<String> {
    let names: std::collections::BTreeSet<_> = names.iter().map(|name| name.trim()).collect();
    names.into_iter().map(str::to_owned).collect()
}
fn roles_from_json(value: &str) -> Result<Vec<String>, AuthError> {
    serde_json::from_str(value)
        .map_err(|e| AuthError::Store(format!("unreadable row in role_changes: {e}")))
}
fn store_error(e: diesel::result::Error) -> AuthError {
    AuthError::Store(e.to_string())
}

/// Store operations, instantiated once per backend connection type so each
/// body is checked against a concrete diesel connection.
macro_rules! identity_ops {
    ($module:ident, $conn:ty) => {
        mod $module {
            use super::*;
            type C = $conn;

            const ACTIVE_USER_BY_EMAIL_SQLITE: &str = "SELECT id,name,email,password_hash,active FROM users WHERE email = ? COLLATE NOCASE AND active = 1";
            const ACTIVE_USER_BY_EMAIL_POSTGRES: &str = "SELECT id,name,email,password_hash,active FROM users WHERE lower(email) = lower(?) AND active = 1";

            fn roles(c: &mut C, id: &str) -> Result<Vec<String>, AuthError> {
                sql_query(same::<C>("SELECT roles.name AS name FROM roles JOIN user_roles ON user_roles.role_id = roles.id WHERE user_roles.user_id = ? ORDER BY roles.name"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .load::<RoleRow>(c)
                    .map(|rows| rows.into_iter().map(|r| r.name).collect())
                    .map_err(store_error)
            }
            fn identity(c: &mut C, row: UserRow) -> Result<Identity, AuthError> {
                let assigned = roles(c, &row.id)?;
                Ok(Identity {
                    id: row.id,
                    name: row.name,
                    email: row.email,
                    active: row.active != 0,
                    roles: assigned,
                })
            }
            fn active_user_by_email(
                c: &mut C,
                email: &str,
            ) -> diesel::QueryResult<Option<UserRow>> {
                sql_query(sql::<C>(
                    ACTIVE_USER_BY_EMAIL_SQLITE,
                    ACTIVE_USER_BY_EMAIL_POSTGRES,
                ))
                .bind::<diesel::sql_types::Text, _>(email.trim())
                // `load` steps the statement to its end, so SQLite releases
                // its read lock now rather than when the cached statement is
                // next reset; a lock kept through the Argon2 check would block
                // every concurrent writer.
                .load::<UserRow>(c)
                .map(|rows| rows.into_iter().next())
            }
            fn verify(row: &UserRow, password: &str) -> Result<(), AuthError> {
                let parsed = PasswordHash::new(&row.password_hash)
                    .map_err(|_| AuthError::InvalidCredentials)?;
                Argon2::default()
                    .verify_password(password.as_bytes(), &parsed)
                    .map_err(|_| AuthError::InvalidCredentials)
            }
            fn delete_user_sessions(c: &mut C, id: &str) -> diesel::QueryResult<usize> {
                sql_query(same::<C>("DELETE FROM browser_sessions WHERE user_id=?"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .execute(c)
            }
            /// Every name must be a row of `roles`; the error lists all that are not.
            fn check_roles_exist(c: &mut C, assigned: &[String]) -> Result<(), AuthError> {
                let mut unknown = Vec::new();
                for role in assigned {
                    if role.is_empty() {
                        return Err(AuthError::InvalidInput("a role name is empty".into()));
                    }
                    let known = sql_query(same::<C>(
                        "SELECT COUNT(*) AS count FROM roles WHERE name = ?",
                    ))
                    .bind::<diesel::sql_types::Text, _>(role)
                    .get_result::<Count>(c)
                    .map_err(store_error)?;
                    if known.count == 0 {
                        unknown.push(role.clone());
                    }
                }
                if unknown.is_empty() {
                    Ok(())
                } else {
                    Err(AuthError::UnknownRoles(unknown))
                }
            }
            /// A database set up by an older Arc has no history table yet.
            pub(super) fn check_history_table(c: &mut C) -> Result<(), AuthError> {
                let tables = sql_query(sql::<C>(
                    "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'table' AND name = 'role_changes'",
                    "SELECT COUNT(to_regclass('role_changes')) AS count",
                ))
                .get_result::<Count>(c)
                .map_err(store_error)?;
                if tables.count == 0 {
                    return Err(AuthError::Store(MISSING_HISTORY.into()));
                }
                Ok(())
            }
            /// Replace the roles of `id`, from `old` to `new`, and record it. Runs inside the
            /// caller's write transaction, after [`check_roles_exist`]. Both lists are sorted.
            fn replace_roles(
                c: &mut C,
                id: &str,
                old: &[String],
                new: &[String],
                changed_by: &RoleActor,
            ) -> Result<(), AuthError> {
                check_history_table(c)?;
                sql_query(same::<C>("DELETE FROM user_roles WHERE user_id=?"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .execute(c)
                    .map_err(store_error)?;
                for role in new {
                    let added = sql_query(same::<C>(
                        "INSERT INTO user_roles (user_id,role_id) SELECT ?,id FROM roles WHERE name = ?",
                    ))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .bind::<diesel::sql_types::Text, _>(role)
                    .execute(c)
                    .map_err(store_error)?;
                    // Deleted since the check.
                    if added == 0 {
                        return Err(AuthError::UnknownRoles(vec![role.clone()]));
                    }
                }
                let (kind, actor) = match changed_by {
                    RoleActor::User(id) => ("user", Some(id.as_str())),
                    RoleActor::System => ("system", None),
                };
                sql_query(same::<C>("INSERT INTO role_changes (user_id,changed_by_kind,changed_by,old_roles,new_roles,changed_at) VALUES (?,?,?,?,?,?)"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .bind::<diesel::sql_types::Text, _>(kind)
                    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(actor)
                    .bind::<diesel::sql_types::Text, _>(serde_json::json!(old).to_string())
                    .bind::<diesel::sql_types::Text, _>(serde_json::json!(new).to_string())
                    .bind::<diesel::sql_types::BigInt, _>(now_us())
                    .execute(c)
                    .map(|_| ())
                    .map_err(store_error)
            }

            pub(super) fn get(c: &mut C, id: &str) -> Result<Option<Identity>, AuthError> {
                sql_query(same::<C>(
                    "SELECT id,name,email,password_hash,active FROM users WHERE id = ?",
                ))
                .bind::<diesel::sql_types::Text, _>(id)
                .get_result::<UserRow>(c)
                .optional()
                .map_err(store_error)?
                .map(|row| identity(c, row))
                .transpose()
            }
            pub(super) fn authenticate_browser(
                c: &mut C,
                email: &str,
                password: &str,
                ttl_seconds: u32,
            ) -> Result<(Identity, String), AuthError> {
                // The Argon2 check is slow; run it before taking the write
                // lock so concurrent logins do not queue behind it.
                let verified = active_user_by_email(c, email)
                    .map_err(store_error)?
                    .ok_or(AuthError::InvalidCredentials)?;
                verify(&verified, password)?;
                c.write_transaction::<_, BrowserStoreError, _>(|c| {
                    // Re-read under the lock: the user must still be active
                    // with the password just verified.
                    let row = sql_query(same::<C>(
                        "SELECT id,name,email,password_hash,active FROM users WHERE id = ? AND active = 1",
                    ))
                    .bind::<diesel::sql_types::Text, _>(&verified.id)
                    .get_result::<UserRow>(c)
                    .optional()?
                    .filter(|row| row.password_hash == verified.password_hash)
                    .ok_or(AuthError::InvalidCredentials)?;
                    let user = identity(c, row)?;
                    let id = Uuid::new_v4().to_string();
                    sql_query(same::<C>("DELETE FROM browser_sessions WHERE expires_at <= ?"))
                        .bind::<diesel::sql_types::BigInt, _>(now_us())
                        .execute(c)?;
                    sql_query(same::<C>(
                        "INSERT INTO browser_sessions (id,user_id,expires_at) VALUES (?,?,?)",
                    ))
                    .bind::<diesel::sql_types::Text, _>(&id)
                    .bind::<diesel::sql_types::Text, _>(&user.id)
                    .bind::<diesel::sql_types::BigInt, _>(
                        now_us() + i64::from(ttl_seconds) * 1_000_000,
                    )
                    .execute(c)?;
                    Ok((user, id))
                })
                .map_err(|e| e.0)
            }
            pub(super) fn browser_identity(
                c: &mut C,
                session_id: &str,
            ) -> Result<Option<Identity>, AuthError> {
                c.transaction::<_, BrowserStoreError, _>(|c| {
                    let row = sql_query(same::<C>("SELECT users.id,name,email,password_hash,active FROM users JOIN browser_sessions ON users.id=browser_sessions.user_id WHERE browser_sessions.id=? AND expires_at>? AND active=1"))
                        .bind::<diesel::sql_types::Text, _>(session_id)
                        .bind::<diesel::sql_types::BigInt, _>(now_us())
                        .get_result::<UserRow>(c)
                        .optional()?;
                    Ok(row.map(|row| identity(c, row)).transpose()?)
                })
                .map_err(|e| e.0)
            }
            pub(super) fn revoke_browser_session(
                c: &mut C,
                session_id: &str,
            ) -> Result<(), AuthError> {
                sql_query(same::<C>("DELETE FROM browser_sessions WHERE id=?"))
                    .bind::<diesel::sql_types::Text, _>(session_id)
                    .execute(c)
                    .map_err(store_error)?;
                Ok(())
            }
            pub(super) fn authenticate(
                c: &mut C,
                email: &str,
                password: &str,
            ) -> Result<Identity, AuthError> {
                let row = active_user_by_email(c, email)
                    .map_err(store_error)?
                    .ok_or(AuthError::InvalidCredentials)?;
                verify(&row, password)?;
                identity(c, row)
            }
            pub(super) fn list(c: &mut C) -> Result<Vec<Identity>, AuthError> {
                let rows = sql_query(sql::<C>(
                    "SELECT id,name,email,password_hash,active FROM users ORDER BY email",
                    "SELECT id,name,email,password_hash,active FROM users ORDER BY email COLLATE \"C\"",
                ))
                .load::<UserRow>(c)
                .map_err(store_error)?;
                rows.into_iter().map(|row| identity(c, row)).collect()
            }
            pub(super) fn collection(
                c: &mut C,
                query: &CollectionQuery,
            ) -> Result<CollectionPage<Identity>, AuthError> {
                let filter = query.filter.trim().to_ascii_lowercase();
                let rows = sql_query(sql::<C>(
                    "SELECT id,name,email,'' AS password_hash,active FROM users WHERE instr(lower(name), ?) > 0 OR instr(lower(email), ?) > 0 ORDER BY email COLLATE BINARY, id COLLATE BINARY LIMIT ? OFFSET ?",
                    "SELECT id,name,email,'' AS password_hash,active FROM users WHERE strpos(lower(name), lower(?)) > 0 OR strpos(lower(email), lower(?)) > 0 ORDER BY email COLLATE \"C\", id COLLATE \"C\" LIMIT ? OFFSET ?",
                ))
                .bind::<diesel::sql_types::Text, _>(&filter)
                .bind::<diesel::sql_types::Text, _>(&filter)
                .bind::<diesel::sql_types::BigInt, _>(query.limit as i64 + 1)
                .bind::<diesel::sql_types::BigInt, _>(query.offset as i64)
                .load::<UserRow>(c)
                .map_err(store_error)?;
                let page = CollectionPage::from_rows(rows, query);
                Ok(CollectionPage {
                    rows: page
                        .rows
                        .into_iter()
                        .map(|row| identity(c, row))
                        .collect::<Result<_, _>>()?,
                    has_next: page.has_next,
                })
            }
            pub(super) fn has_users(c: &mut C) -> Result<bool, AuthError> {
                // `load`, not `get_result`: step to the end so SQLite drops
                // the read lock before setup goes on to hash a password.
                Ok(sql_query("SELECT COUNT(*) AS count FROM users")
                    .load::<Count>(c)
                    .map_err(store_error)?
                    .first()
                    .is_some_and(|row| row.count > 0))
            }
            pub(super) fn create_user(
                c: &mut C,
                name: &str,
                email: &str,
                password: &str,
                assigned: &[String],
                created_by: &RoleActor,
            ) -> Result<Identity, AuthError> {
                let email = validate(name, email)?;
                let id = Uuid::new_v4().to_string();
                let password_hash = hash(password)?;
                c.write_transaction::<_, BrowserStoreError, _>(|c| {
                    insert_user(c, &id, name, &email, &password_hash, assigned, created_by)
                        .map_err(BrowserStoreError)
                })
                .map_err(|e| e.0)?;
                get(c, &id)?.ok_or(AuthError::NotFound)
            }
            fn insert_user(
                c: &mut C,
                id: &str,
                name: &str,
                email: &str,
                password_hash: &str,
                assigned: &[String],
                created_by: &RoleActor,
            ) -> Result<(), AuthError> {
                let now = now_us();
                sql_query(same::<C>("INSERT INTO users (id,name,email,password_hash,active,created_at,updated_at) VALUES (?,?,?,?,1,?,?)"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .bind::<diesel::sql_types::Text, _>(name.trim())
                    .bind::<diesel::sql_types::Text, _>(email)
                    .bind::<diesel::sql_types::Text, _>(password_hash)
                    .bind::<diesel::sql_types::BigInt, _>(now)
                    .bind::<diesel::sql_types::BigInt, _>(now)
                    .execute(c)
                    .map_err(|e| match e {
                        diesel::result::Error::DatabaseError(
                            diesel::result::DatabaseErrorKind::UniqueViolation,
                            _,
                        ) => AuthError::DuplicateEmail,
                        e => store_error(e),
                    })?;
                let assigned = role_names(assigned);
                if assigned.is_empty() {
                    return Ok(());
                }
                check_roles_exist(c, &assigned)?;
                replace_roles(c, id, &[], &assigned, created_by)
            }
            /// Create the first administrator unless any user exists, as one
            /// serialized write: SQLite `BEGIN IMMEDIATE` (waiting through
            /// the busy timeout) or a PostgreSQL advisory transaction lock.
            /// Returns whether this call created it.
            pub(super) fn bootstrap_admin(
                c: &mut C,
                name: &str,
                email: &str,
                password: &str,
            ) -> Result<bool, AuthError> {
                let email = validate(name, email)?;
                let password_hash = hash(password)?;
                let id = Uuid::new_v4().to_string();
                c.write_transaction::<_, BrowserStoreError, _>(|c| {
                    c.serialize_bootstrap()?;
                    if has_users(c)? {
                        return Ok(false);
                    }
                    let roles = ["admin".into()];
                    let system = RoleActor::System;
                    insert_user(c, &id, name, &email, &password_hash, &roles, &system)?;
                    Ok(true)
                })
                .map_err(|e| e.0)
            }
            pub(super) fn update_profile(
                c: &mut C,
                id: &str,
                name: &str,
                email: &str,
            ) -> Result<Identity, AuthError> {
                let email = validate(name, email)?;
                sql_query(same::<C>("UPDATE users SET name=?,email=?,updated_at=? WHERE id=?"))
                    .bind::<diesel::sql_types::Text, _>(name.trim())
                    .bind::<diesel::sql_types::Text, _>(&email)
                    .bind::<diesel::sql_types::BigInt, _>(now_us())
                    .bind::<diesel::sql_types::Text, _>(id)
                    .execute(c)
                    .map_err(store_error)?;
                get(c, id)?.ok_or(AuthError::NotFound)
            }
            pub(super) fn change_password(
                c: &mut C,
                id: &str,
                password: &str,
            ) -> Result<(), AuthError> {
                let password_hash = hash(password)?;
                c.transaction::<_, diesel::result::Error, _>(|c| {
                    sql_query(same::<C>(
                        "UPDATE users SET password_hash=?,updated_at=? WHERE id=?",
                    ))
                    .bind::<diesel::sql_types::Text, _>(&password_hash)
                    .bind::<diesel::sql_types::BigInt, _>(now_us())
                    .bind::<diesel::sql_types::Text, _>(id)
                    .execute(c)?;
                    delete_user_sessions(c, id)?;
                    Ok(())
                })
                .map_err(store_error)
            }
            pub(super) fn set_roles(
                c: &mut C,
                id: &str,
                assigned: &[String],
                changed_by: &RoleActor,
                block_own: bool,
            ) -> Result<Identity, AuthError> {
                let new = role_names(assigned);
                c.write_transaction::<_, BrowserStoreError, _>(|c| {
                    c.serialize_role_change()?;
                    let user = get(c, id)?.ok_or(AuthError::NotFound)?;
                    if block_own && matches!(changed_by, RoleActor::User(actor) if actor == id) {
                        return Err(AuthError::OwnRoleChange.into());
                    }
                    // PostgreSQL returns them in its own collation's order.
                    let mut old = user.roles.clone();
                    old.sort();
                    if old == new {
                        return Ok(user);
                    }
                    check_roles_exist(c, &new)?;
                    if !new.iter().any(|role| role == "admin") {
                        ensure_not_final_admin(c, id)?;
                    }
                    replace_roles(c, id, &old, &new, changed_by)?;
                    delete_user_sessions(c, id)?;
                    Ok(get(c, id)?.ok_or(AuthError::NotFound)?)
                })
                .map_err(|e| e.0)
            }
            pub(super) fn role_history(
                c: &mut C,
                id: &str,
                limit: u32,
            ) -> Result<Vec<RoleChange>, AuthError> {
                check_history_table(c)?;
                sql_query(same::<C>("SELECT h.user_id, h.changed_by, users.name AS changed_by_name, h.old_roles, h.new_roles, h.changed_at FROM role_changes h LEFT JOIN users ON users.id = h.changed_by WHERE h.user_id = ? ORDER BY h.id DESC LIMIT ?"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .bind::<diesel::sql_types::BigInt, _>(i64::from(limit))
                    .load::<RoleChangeRow>(c)
                    .map_err(store_error)?
                    .into_iter()
                    .map(|row| {
                        Ok(RoleChange {
                            user_id: row.user_id,
                            changed_by: row.changed_by.map_or(RoleActor::System, RoleActor::User),
                            changed_by_name: row.changed_by_name,
                            old_roles: roles_from_json(&row.old_roles)?,
                            new_roles: roles_from_json(&row.new_roles)?,
                            changed_at_us: row.changed_at,
                        })
                    })
                    .collect()
            }
            pub(super) fn set_active(
                c: &mut C,
                id: &str,
                active: bool,
            ) -> Result<Identity, AuthError> {
                c.write_transaction::<_, BrowserStoreError, _>(|c| {
                    // A role change can take away the other administrator, so they share a lock.
                    c.serialize_role_change()?;
                    if !active {
                        ensure_not_final_admin(c, id)?;
                    }
                    sql_query(same::<C>("UPDATE users SET active=?,updated_at=? WHERE id=?"))
                        .bind::<diesel::sql_types::Integer, _>(i32::from(active))
                        .bind::<diesel::sql_types::BigInt, _>(now_us())
                        .bind::<diesel::sql_types::Text, _>(id)
                        .execute(c)?;
                    delete_user_sessions(c, id)?;
                    Ok(get(c, id)?.ok_or(AuthError::NotFound)?)
                })
                .map_err(|e| e.0)
            }
            fn ensure_not_final_admin(c: &mut C, id: &str) -> Result<(), AuthError> {
                let target = sql_query(same::<C>("SELECT COUNT(*) AS count FROM users JOIN user_roles ON users.id=user_roles.user_id JOIN roles ON roles.id=user_roles.role_id WHERE users.id=? AND users.active=1 AND roles.name='admin'"))
                    .bind::<diesel::sql_types::Text, _>(id)
                    .get_result::<Count>(c)
                    .map_err(store_error)?
                    .count;
                if target == 0 {
                    return Ok(());
                }
                let admins = sql_query("SELECT COUNT(DISTINCT users.id) AS count FROM users JOIN user_roles ON users.id=user_roles.user_id JOIN roles ON roles.id=user_roles.role_id WHERE users.active=1 AND roles.name='admin'")
                    .get_result::<Count>(c)
                    .map_err(store_error)?
                    .count;
                if admins <= 1 {
                    Err(AuthError::InvalidInput(
                        "the final active administrator cannot be deactivated or lose the admin role"
                            .into(),
                    ))
                } else {
                    Ok(())
                }
            }
        }
    };
}
identity_ops!(sqlite_ops, SqliteConnection);
#[cfg(feature = "postgres")]
identity_ops!(postgres_ops, diesel::PgConnection);

/// Connect and run one store operation on the backend the URL selects.
macro_rules! dispatch {
    ($store:expr, $op:ident($($arg:expr),* $(,)?)) => {
        match $store.connect()? {
            AnyConnection::Sqlite(mut c) => sqlite_ops::$op(&mut c $(, $arg)*),
            #[cfg(feature = "postgres")]
            AnyConnection::Postgres(mut c) => postgres_ops::$op(&mut c $(, $arg)*),
        }
    };
}

#[async_trait]
impl IdentityStore for DbIdentityStore {
    async fn authenticate_browser(
        &self,
        email: &str,
        password: &str,
        ttl_seconds: u32,
    ) -> Result<(Identity, String), AuthError> {
        if ttl_seconds == 0 {
            return Err(AuthError::InvalidInput(
                "browser session lifetime must be positive".into(),
            ));
        }
        dispatch!(self, authenticate_browser(email, password, ttl_seconds))
    }
    async fn browser_identity(&self, session_id: &str) -> Result<Option<Identity>, AuthError> {
        dispatch!(self, browser_identity(session_id))
    }
    async fn revoke_browser_session(&self, session_id: &str) -> Result<(), AuthError> {
        dispatch!(self, revoke_browser_session(session_id))
    }
    async fn authenticate(&self, email: &str, password: &str) -> Result<Identity, AuthError> {
        dispatch!(self, authenticate(email, password))
    }
    async fn get(&self, id: &str) -> Result<Option<Identity>, AuthError> {
        dispatch!(self, get(id))
    }
    async fn list(&self) -> Result<Vec<Identity>, AuthError> {
        dispatch!(self, list())
    }
    async fn collection(
        &self,
        query: &CollectionQuery,
    ) -> Result<CollectionPage<Identity>, AuthError> {
        query
            .validate()
            .map_err(|e| AuthError::InvalidInput(e.to_string()))?;
        dispatch!(self, collection(query))
    }
    async fn has_users(&self) -> Result<bool, AuthError> {
        dispatch!(self, has_users())
    }
    async fn create_user(
        &self,
        name: &str,
        email: &str,
        password: &str,
        assigned: &[String],
    ) -> Result<Identity, AuthError> {
        self.create_user_as(name, email, password, assigned, &RoleActor::System)
            .await
    }
    async fn create_user_as(
        &self,
        name: &str,
        email: &str,
        password: &str,
        assigned: &[String],
        created_by: &RoleActor,
    ) -> Result<Identity, AuthError> {
        validate(name, email)?;
        dispatch!(
            self,
            create_user(name, email, password, assigned, created_by)
        )
    }
    async fn update_profile(
        &self,
        id: &str,
        name: &str,
        email: &str,
    ) -> Result<Identity, AuthError> {
        validate(name, email)?;
        dispatch!(self, update_profile(id, name, email))
    }
    async fn change_password(&self, id: &str, password: &str) -> Result<(), AuthError> {
        dispatch!(self, change_password(id, password))
    }
    async fn set_roles(
        &self,
        id: &str,
        assigned: &[String],
        changed_by: &RoleActor,
    ) -> Result<Identity, AuthError> {
        let block_own = self.block_own();
        dispatch!(self, set_roles(id, assigned, changed_by, block_own))
    }
    async fn role_history(&self, id: &str, limit: u32) -> Result<Vec<RoleChange>, AuthError> {
        dispatch!(self, role_history(id, limit))
    }
    async fn set_active(&self, id: &str, active: bool) -> Result<Identity, AuthError> {
        dispatch!(self, set_active(id, active))
    }
}

pub struct DbIdentityPlugin {
    store: Arc<DbIdentityStore>,
}
impl DbIdentityPlugin {
    /// Identity plugin backed by `database_url`: a SQLite path, or (with the
    /// `postgres` feature) a `postgres://` / `postgresql://` connection URL.
    pub fn new(database_url: impl Into<String>) -> Self {
        Self {
            store: Arc::new(DbIdentityStore::new(database_url)),
        }
    }
}
#[async_trait]
impl ArcPlugin for DbIdentityPlugin {
    fn name(&self) -> &'static str {
        "auth-db"
    }
    fn register(&self, builder: ArcAppBuilder) -> ArcAppBuilder {
        builder.register_data(self.store.clone() as Arc<dyn IdentityStore>)
    }
    /// A valid `AUTH_BLOCK_OWN_ROLE_CHANGE`, and the tables of `make setup`
    /// ([`DbIdentityStore::check`]).
    async fn check(&self) -> io::Result<()> {
        self.store.check().await
    }
    async fn setup(&self, context: &PluginSetupContext<'_>) -> io::Result<()> {
        let backend = check_driver(
            std::env::var("DATABASE_DRIVER").ok().as_deref(),
            context.database_url,
        )?;
        let mut c = AnyConnection::establish(context.database_url).map_err(|e| {
            let kind = if cfg!(feature = "postgres") || backend == Backend::Sqlite {
                io::ErrorKind::Other
            } else {
                io::ErrorKind::Unsupported
            };
            io::Error::new(kind, e)
        })?;
        c.install_schema().map_err(io::Error::other)?;
        if c.has_users().map_err(io::Error::other)? {
            return Ok(());
        }
        // Read the values (environment or terminal prompt) before any lock is
        // taken, so a waiting prompt never blocks another setup.
        let name = bootstrap_value("ARC_SETUP_ADMIN_NAME", "Administrator name", false)?;
        let email = bootstrap_value("ARC_SETUP_ADMIN_EMAIL", "Administrator email", false)?;
        let password = bootstrap_value("ARC_SETUP_ADMIN_PASSWORD", "Administrator password", true)?;
        // Exactly one concurrent setup creates the administrator; the others
        // find a user under the lock and stop.
        c.bootstrap_admin(&name, &email, &password)
            .map_err(io::Error::other)?;
        Ok(())
    }
}

fn bootstrap_value(key: &str, label: &str, secret: bool) -> io::Result<String> {
    if let Ok(value) = std::env::var(key) {
        if !value.trim().is_empty() {
            return Ok(value);
        }
    }
    if !io::stdin().is_terminal() {
        return Err(io::Error::other(format!(
            "{key} is required for noninteractive first-administrator setup"
        )));
    }
    let value = if secret {
        rpassword::prompt_password(format!("{label}: "))?
    } else {
        print!("{label}: ");
        io::stdout().flush()?;
        let mut value = String::new();
        io::stdin().read_line(&mut value)?;
        value.trim().to_owned()
    };
    if value.trim().is_empty() {
        Err(io::Error::other(format!("{label} cannot be empty")))
    } else {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_auth_core::RoleActor::System;

    struct RemoveFile(String);
    impl Drop for RemoveFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn permits_short_passwords_for_local_bootstrap() {
        assert_eq!(
            validate("Admin", "admin@example.test").unwrap(),
            "admin@example.test"
        );
        assert!(hash("password").is_ok());
    }

    /// Off unless set; a typing mistake refuses to start, and a store used without the check
    /// refuses changes to one's own roles.
    #[tokio::test]
    async fn the_own_role_setting_is_off_unless_set_and_a_typing_mistake_refuses_to_start() {
        let path = std::env::temp_dir().join(format!("arc-own-role-{}.db", Uuid::new_v4()));
        let url = path.to_str().unwrap().to_string();
        let _remove = RemoveFile(url.clone());
        AnyConnection::establish(&url)
            .unwrap()
            .install_schema()
            .unwrap();
        let store = |value: Option<&str>| DbIdentityStore::with_setting(url.clone(), value);
        for value in [None, Some(""), Some("  "), Some("false"), Some("0")] {
            let store = store(value);
            store.check().await.unwrap();
            assert!(!store.block_own(), "{value:?}");
        }
        for value in [Some("true"), Some(" TRUE "), Some("1")] {
            let store = store(value);
            store.check().await.unwrap();
            assert!(store.block_own(), "{value:?}");
        }
        let mistake = store(Some("ture"));
        let error = mistake.check().await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "invalid AUTH_BLOCK_OWN_ROLE_CHANGE `ture`; expected true or false"
        );
        assert!(mistake.block_own());
        assert!(!mistake.with_block_own_role_change(false).block_own());
    }

    /// An app upgraded without `make setup` fails at its start, not at its first role change.
    #[tokio::test]
    async fn a_missing_history_table_refuses_to_start() {
        let path = std::env::temp_dir().join(format!("arc-no-history-{}.db", Uuid::new_v4()));
        let url = path.to_str().unwrap().to_string();
        let _remove = RemoveFile(url.clone());
        let mut c = AnyConnection::establish(&url).unwrap();
        c.install_schema().unwrap();
        c.batch_execute("DROP TABLE role_changes").unwrap();
        let plugin = DbIdentityPlugin {
            store: Arc::new(DbIdentityStore::new(url.clone()).with_block_own_role_change(false)),
        };
        let error = plugin.check().await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(error.to_string(), MISSING_HISTORY);
        c.install_schema().unwrap();
        plugin.check().await.unwrap();
    }

    #[test]
    fn backend_follows_url_scheme_and_driver_must_agree() {
        let sqlite = "database/database.sqlite";
        let pg = "postgres://u@h/db";
        assert_eq!(Backend::from_url(sqlite).unwrap(), Backend::Sqlite);
        assert_eq!(
            Backend::from_url("file:app.db?mode=rwc").unwrap(),
            Backend::Sqlite
        );
        assert_eq!(Backend::from_url(pg).unwrap(), Backend::Postgres);
        assert_eq!(
            Backend::from_url("PostgreSQL://u@h/db").unwrap(),
            Backend::Postgres
        );
        assert_eq!(check_driver(None, pg).unwrap(), Backend::Postgres);
        assert_eq!(check_driver(Some(""), pg).unwrap(), Backend::Postgres);
        assert_eq!(
            check_driver(Some("sqlite"), sqlite).unwrap(),
            Backend::Sqlite
        );
        assert_eq!(
            check_driver(Some("postgres"), pg).unwrap(),
            Backend::Postgres
        );
        assert_eq!(check_driver(Some("pg"), pg).unwrap(), Backend::Postgres);
        let error = check_driver(Some("postgres"), sqlite).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "DATABASE_DRIVER=postgres does not match DATABASE_URL, which names a sqlite database; set both to the same backend"
        );
        assert!(check_driver(Some("sqlite"), pg).is_err());
        for (driver, url) in [(Some("mysql"), sqlite), (None, "mysql://u@h/db")] {
            assert_eq!(
                check_driver(driver, url).unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
        }
    }

    #[test]
    fn postgres_statements_use_numbered_placeholders() {
        assert_eq!(
            sql::<SqliteConnection>("a=? AND b=?", "x=? AND y=?"),
            "a=? AND b=?"
        );
        #[cfg(feature = "postgres")]
        assert_eq!(
            sql::<diesel::PgConnection>("a=? AND b=?", "x=? AND y=?"),
            "x=$1 AND y=$2"
        );
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn postgres_url_without_feature_reports_the_feature() {
        let store = DbIdentityStore::new("postgres://user@localhost/db");
        let error = store.has_users().await.unwrap_err().to_string();
        assert!(error.contains("postgres"), "{error}");
    }

    /// Shared bounded-collection checks; `c` has the identity schema applied.
    pub(super) async fn exercise_bounded_collection(
        store: &DbIdentityStore,
        c: &mut AnyConnection,
    ) {
        for i in (0..45).rev() {
            c.batch_execute(&format!("INSERT INTO users (id,name,email,password_hash,active,created_at,updated_at) VALUES ('{i:03}','Été 100%_','{i:03}@example.test','unused',1,1,1)"))
                .unwrap();
        }
        let mut query = CollectionQuery::new(20, 0).unwrap();
        query.filter = " ÉTé 100%_ ".into();
        let page = store.collection(&query).await.unwrap();
        assert_eq!(page.rows.len(), 20);
        assert!(page.has_next);
        assert_eq!(page.rows[0].id, "000");
        query.offset = 40;
        let page = store.collection(&query).await.unwrap();
        assert_eq!(page.rows.len(), 5);
        assert!(!page.has_next);
        assert_eq!(page.rows[0].id, "040");
        query.offset = 0;
        query.filter = "003@EXAMPLE.TEST".into();
        assert_eq!(store.collection(&query).await.unwrap().rows[0].id, "003");
        query.filter = "' OR 1=1 --".into();
        assert!(store.collection(&query).await.unwrap().rows.is_empty());
        query.filter = "é".repeat(513);
        assert!(store.collection(&query).await.is_err());
        query.filter.clear();
        for limit in [0, 101, u64::MAX] {
            query.limit = limit;
            assert!(store.collection(&query).await.is_err());
        }
        query.limit = 20;
        query.offset = u64::MAX;
        assert!(store.collection(&query).await.is_err());
    }

    /// Shared browser-session checks: re-applying the session migration keeps
    /// data, and role/active/password changes revoke every session.
    pub(super) async fn exercise_browser_sessions(
        url: &str,
        identity_migration: &str,
        browser_migration: &str,
        history_migration: &str,
    ) {
        let store = DbIdentityStore::new(url);
        let mut c = store.connect().unwrap();
        c.batch_execute(identity_migration).unwrap();
        c.batch_execute(history_migration).unwrap();
        let user = store
            .create_user("User", "user@example.test", "password", &["user".into()])
            .await
            .unwrap();
        for _ in 0..2 {
            c.batch_execute(browser_migration).unwrap();
        }
        assert_eq!(store.get(&user.id).await.unwrap(), Some(user.clone()));
        for change in ["roles", "active", "password"] {
            let (_, first) = store
                .authenticate_browser("user@example.test", "password", 86400)
                .await
                .unwrap();
            let (_, second) = store
                .authenticate_browser("USER@example.test", "password", 86400)
                .await
                .unwrap();
            assert!(DbIdentityStore::new(url)
                .browser_identity(&first)
                .await
                .unwrap()
                .is_some());
            match change {
                "roles" => {
                    store.set_roles(&user.id, &[], &System).await.unwrap();
                    store
                        .set_roles(&user.id, &["user".into()], &System)
                        .await
                        .unwrap();
                }
                "active" => {
                    store.set_active(&user.id, false).await.unwrap();
                    store.set_active(&user.id, true).await.unwrap();
                }
                _ => {
                    store.change_password(&user.id, "password").await.unwrap();
                }
            }
            assert!(store.browser_identity(&first).await.unwrap().is_none());
            assert!(store.browser_identity(&second).await.unwrap().is_none());
        }
        let (_, first) = store
            .authenticate_browser("user@example.test", "password", 86400)
            .await
            .unwrap();
        let (_, second) = store
            .authenticate_browser("user@example.test", "password", 86400)
            .await
            .unwrap();
        store.revoke_browser_session(&first).await.unwrap();
        store.revoke_browser_session(&first).await.unwrap();
        assert!(store.browser_identity(&first).await.unwrap().is_none());
        assert!(store.browser_identity(&second).await.unwrap().is_some());
        c.batch_execute("UPDATE browser_sessions SET expires_at=0")
            .unwrap();
        assert!(store.browser_identity(&second).await.unwrap().is_none());
        assert!(store
            .authenticate_browser("user@example.test", "password", 0)
            .await
            .is_err());
        assert!(store
            .authenticate_browser("user@example.test", "wrong", 60)
            .await
            .is_err());
        assert!(store.browser_identity("unknown").await.unwrap().is_none());
    }

    /// Shared identity-management checks on an installed schema.
    pub(super) async fn exercise_identity_management(store: &DbIdentityStore) {
        assert!(!store.has_users().await.unwrap());
        let admin = store
            .create_user(
                " Admin ",
                " Admin@Example.Test ",
                "secret",
                &["admin".into()],
            )
            .await
            .unwrap();
        assert_eq!(admin.name, "Admin");
        assert_eq!(admin.email, "admin@example.test");
        assert_eq!(admin.roles, vec!["admin".to_string()]);
        assert!(admin.active);
        assert!(store.has_users().await.unwrap());
        assert!(matches!(
            store
                .create_user("Other", "ADMIN@example.test", "x", &[])
                .await,
            Err(AuthError::DuplicateEmail)
        ));
        let user = store
            .create_user(
                "User",
                "user@example.test",
                "pw",
                &["user".into(), "admin".into()],
            )
            .await
            .unwrap();
        assert_eq!(user.roles, vec!["admin".to_string(), "user".to_string()]);
        assert_eq!(
            store
                .authenticate("ADMIN@example.test", "secret")
                .await
                .unwrap(),
            admin
        );
        assert!(matches!(
            store.authenticate("admin@example.test", "nope").await,
            Err(AuthError::InvalidCredentials)
        ));
        let emails: Vec<_> = store
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|i| i.email)
            .collect();
        assert_eq!(emails, ["admin@example.test", "user@example.test"]);
        let renamed = store
            .update_profile(&user.id, "Renamed", "renamed@example.test")
            .await
            .unwrap();
        assert_eq!(renamed.email, "renamed@example.test");
        store
            .set_roles(&user.id, &["user".into()], &System)
            .await
            .unwrap();
        assert!(store.set_active(&admin.id, false).await.is_err());
        assert!(store.set_roles(&admin.id, &[], &System).await.is_err());
        let inactive = store.set_active(&user.id, false).await.unwrap();
        assert!(!inactive.active);
        assert!(store
            .authenticate("renamed@example.test", "pw")
            .await
            .is_err());
        assert!(matches!(
            store.set_active("missing", true).await,
            Err(AuthError::NotFound)
        ));
        store.change_password(&admin.id, "changed").await.unwrap();
        assert!(store
            .authenticate("admin@example.test", "changed")
            .await
            .is_ok());
        assert_eq!(store.get("missing").await.unwrap(), None);
    }

    /// Overlapping first-administrator bootstraps that each name a different
    /// administrator: exactly one creates a user, the rest see it and stop.
    pub(super) async fn exercise_concurrent_bootstrap(url: &str) {
        AnyConnection::establish(url)
            .unwrap()
            .install_schema()
            .unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(6));
        let runs: Vec<_> = (0..6)
            .map(|n| {
                let url = url.to_owned();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut c = AnyConnection::establish(&url).unwrap();
                    barrier.wait();
                    c.bootstrap_admin("Admin", &format!("admin{n}@example.test"), "pw")
                })
            })
            .collect();
        let created = runs
            .into_iter()
            .map(|run| run.join().unwrap().expect("bootstrap must not fail"))
            .filter(|created| *created)
            .count();
        assert_eq!(created, 1);
        let users = DbIdentityStore::new(url).list().await.unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].roles, vec!["admin".to_string()]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn sqlite_concurrent_bootstraps_create_one_admin() {
        let db = sqlite_path("bootstrap-race");
        exercise_concurrent_bootstrap(&db.0).await;
    }

    #[test]
    fn sqlite_connections_wait_for_a_busy_database() {
        let db = sqlite_path("busy");
        // Infallible without the `postgres` feature, two-armed with it.
        #[allow(clippy::infallible_destructuring_match)]
        let mut c = match AnyConnection::establish(&db.0).unwrap() {
            AnyConnection::Sqlite(c) => c,
            #[cfg(feature = "postgres")]
            AnyConnection::Postgres(_) => panic!("expected SQLite"),
        };
        #[derive(QueryableByName)]
        struct Timeout {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            timeout: i64,
        }
        let value = sql_query("PRAGMA busy_timeout")
            .get_result::<Timeout>(&mut c)
            .unwrap();
        assert_eq!(value.timeout, 5000);
    }

    fn sqlite_path(label: &str) -> RemoveFile {
        RemoveFile(
            std::env::temp_dir()
                .join(format!("arc-{label}-{}.sqlite", Uuid::new_v4()))
                .to_string_lossy()
                .into_owned(),
        )
    }

    #[tokio::test]
    async fn bounded_identity_collection_filters_and_orders_in_sql() {
        let db = sqlite_path("bounded");
        let store = DbIdentityStore::new(&db.0);
        let mut c = store.connect().unwrap();
        c.batch_execute(IDENTITY_ROLES_MIGRATION).unwrap();
        exercise_bounded_collection(&store, &mut c).await;
    }

    #[tokio::test]
    async fn migration_upgrade_and_durable_invalidation() {
        let db = sqlite_path("session");
        exercise_browser_sessions(
            &db.0,
            IDENTITY_ROLES_MIGRATION,
            BROWSER_SESSIONS_MIGRATION,
            ROLE_CHANGES_MIGRATION,
        )
        .await;
    }

    #[tokio::test]
    async fn sqlite_identity_management() {
        let db = sqlite_path("identity");
        let store = DbIdentityStore::new(&db.0);
        store.connect().unwrap().install_schema().unwrap();
        exercise_identity_management(&store).await;
    }
}

/// PostgreSQL integration tests. They run only when
/// `ARC_POSTGRES_TEST_DATABASE_URL` names a database the tests may create
/// throwaway schemas in; otherwise they return early.
#[cfg(all(test, feature = "postgres"))]
mod postgres_tests {
    use super::*;

    /// A uniquely named schema, dropped on exit; `url` pins `search_path` to it.
    struct Schema {
        base: String,
        name: String,
        url: String,
    }
    impl Schema {
        fn create() -> Option<Self> {
            let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
            let name = format!("arc_auth_db_test_{}", Uuid::new_v4().simple());
            diesel::PgConnection::establish(&base)
                .expect("connect to ARC_POSTGRES_TEST_DATABASE_URL")
                .batch_execute(&format!("CREATE SCHEMA {name}"))
                .unwrap();
            let separator = if base.contains('?') { '&' } else { '?' };
            let url = format!("{base}{separator}options=-csearch_path%3D{name}");
            Some(Self { base, name, url })
        }
    }
    impl Drop for Schema {
        fn drop(&mut self) {
            if let Ok(mut c) = diesel::PgConnection::establish(&self.base) {
                let _ = c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.name));
            }
        }
    }

    #[tokio::test]
    async fn postgres_bounded_identity_collection() {
        let Some(schema) = Schema::create() else {
            return;
        };
        let store = DbIdentityStore::new(&schema.url);
        let mut c = store.connect().unwrap();
        assert!(matches!(c, AnyConnection::Postgres(_)));
        c.batch_execute(POSTGRES_IDENTITY_ROLES_MIGRATION).unwrap();
        super::tests::exercise_bounded_collection(&store, &mut c).await;
    }

    #[tokio::test]
    async fn postgres_migration_upgrade_and_durable_invalidation() {
        let Some(schema) = Schema::create() else {
            return;
        };
        super::tests::exercise_browser_sessions(
            &schema.url,
            POSTGRES_IDENTITY_ROLES_MIGRATION,
            POSTGRES_BROWSER_SESSIONS_MIGRATION,
            POSTGRES_ROLE_CHANGES_MIGRATION,
        )
        .await;
    }

    #[tokio::test]
    async fn postgres_identity_management() {
        let Some(schema) = Schema::create() else {
            return;
        };
        let store = DbIdentityStore::new(&schema.url);
        store.connect().unwrap().install_schema().unwrap();
        super::tests::exercise_identity_management(&store).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn postgres_concurrent_bootstraps_create_one_admin() {
        let Some(schema) = Schema::create() else {
            return;
        };
        super::tests::exercise_concurrent_bootstrap(&schema.url).await;
    }

    #[tokio::test]
    async fn postgres_plugin_setup_is_idempotent_and_bootstraps_admin() {
        let Some(schema) = Schema::create() else {
            return;
        };
        // Only this test reads these variables.
        std::env::set_var("DATABASE_DRIVER", "postgres");
        std::env::set_var("ARC_SETUP_ADMIN_NAME", "Admin");
        std::env::set_var("ARC_SETUP_ADMIN_EMAIL", "Admin@Example.Test");
        std::env::set_var("ARC_SETUP_ADMIN_PASSWORD", "bootstrap");
        let plugin = DbIdentityPlugin::new(&schema.url);
        let context = PluginSetupContext {
            database_url: &schema.url,
            project_root: std::path::Path::new("."),
        };
        plugin.setup(&context).await.unwrap();
        plugin.setup(&context).await.unwrap();
        let store = DbIdentityStore::new(&schema.url);
        let admin = store
            .authenticate("admin@example.test", "bootstrap")
            .await
            .unwrap();
        assert_eq!(admin.roles, vec!["admin".to_string()]);
        assert_eq!(store.list().await.unwrap().len(), 1);
        std::env::set_var("DATABASE_DRIVER", "sqlite");
        assert!(plugin.setup(&context).await.is_err());
        std::env::remove_var("DATABASE_DRIVER");
    }
}
