//! # Access Logger
//!
//! Generic read-side audit logger. Where `EventStore` records *writes* with
//! [`AuditMetadata`](crate::audit::AuditMetadata), `AccessLogger` records
//! *reads* of sensitive data. These primitives do not establish compliance or
//! provide durable storage by themselves.
//!
//! Reads do not go through the event store. Controllers must explicitly
//! invoke [`AccessLogger::log_access`] before returning data classified as
//! anything beyond [`Sensitivity::Public`].
//!
//! ## Why generic, not PHI-specific
//!
//! The mechanism is the same regardless of regime: log who looked at what,
//! when, and why. [`Sensitivity`] classifies data so a downstream sink can
//! apply deployment-specific routing, separate categories, drop
//! [`Sensitivity::Public`] reads, and so on.
//!
//! ## Lifecycle
//!
//! 1. A read controller resolves the actor (typically the JWT-bound aggregate UUID).
//! 2. Builds an [`AccessedResource`] describing what's about to be returned.
//! 3. Calls `logger.log_access(actor, resource, purpose).await`.
//! 4. Returns the data to the client.
//!
//! Default implementations in tests and non-regulated apps use
//! [`NoOpAccessLogger`] which validates inputs but discards them. Real
//! deployments can select `arc-es-sqlite::SqliteAccessLogger` (one file per
//! server) or `arc-es-postgres::PostgresAccessLogger` (one table shared by
//! every server, with [`AccessLogger::search`]).
//! Coverage remains opt-in at each disclosure boundary.

use crate::audit::now_us;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
use thiserror::Error;
use uuid::Uuid;

/// Errors emitted by [`AccessLogger`] implementations.
///
/// Non-exhaustive: a `match` outside this crate needs a wildcard arm (`_ => ..`), so that a new
/// variant in a later release does not break it.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AccessLogError {
    #[error("access log validation failed: {0}")]
    Validation(String),
    #[error("access log sink failed: {0}")]
    Sink(String),
    /// The sink's database failed. Unlike [`Self::Sink`], whose text can hold
    /// anything, both parts are safe to write to the application's log.
    #[error("access log sink failed: {action} ({reason})")]
    Database {
        action: &'static str,
        reason: AccessLogFailure,
    },
    /// This logger cannot search its entries.
    #[error("this access logger does not support searching")]
    Unsupported,
}

/// Why the database of an access log failed, without SQL, values, host names
/// or credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessLogFailure {
    /// No connection was free, or the database did not answer, in time.
    Timeout,
    /// The connection settings cannot be used.
    Configuration,
    /// The host name could not be resolved.
    Dns,
    /// Nothing listens at the address.
    Refused,
    /// No encrypted connection could be made.
    Tls,
    /// Any other network error.
    Network,
    /// The database answered with this SQLSTATE code.
    SqlState([u8; 5]),
    /// A stored entry does not have the expected form.
    Unreadable,
    Other,
}

impl fmt::Display for AccessLogFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timed out",
            Self::Configuration => "invalid connection settings",
            Self::Dns => "host name not found",
            Self::Refused => "connection refused",
            Self::Tls => "TLS failed",
            Self::Network => "network error",
            Self::SqlState(code) => {
                match code {
                    [b'2', b'8', ..] => f.write_str("authentication failed, ")?,
                    b"57014" => f.write_str("timed out, ")?,
                    _ => {}
                }
                return write!(f, "SQLSTATE {}", String::from_utf8_lossy(code));
            }
            Self::Unreadable => "unexpected data",
            Self::Other => "unknown reason",
        })
    }
}

/// Identity of the entity performing the read.
///
/// `aggregate_id` is the framework-level handle (UUID, `"system"`,
/// `"anonymous"`, or `"legacy-pre-hipaa"` — the same vocabulary as
/// [`AuditMetadata::actor_id`](crate::audit::AuditMetadata::actor_id)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Identity {
    pub actor_id: String,
    pub session_id: Option<String>,
    pub source_ip: Option<String>,
    pub user_agent: Option<String>,
}

impl Identity {
    pub fn new(actor_id: impl Into<String>) -> Self {
        Self {
            actor_id: actor_id.into(),
            session_id: None,
            source_ip: None,
            user_agent: None,
        }
    }
}

/// What controllers should do when an [`AccessLogger`] sink fails.
///
/// Framework defaults: PHI and PCI refuse the response (HTTP 503); other
/// classifications, including PII, warn and allow the response. These are
/// implementation defaults, not a statement of regulatory requirements.
/// See [`FailurePolicy::for_sensitivity`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailurePolicy {
    FailHard,
    FailOpenWarn,
}

impl FailurePolicy {
    /// Default per regime: PHI and PCI fail hard; everything else logs and continues.
    pub fn for_sensitivity(s: Sensitivity) -> Self {
        match s {
            Sensitivity::Phi | Sensitivity::Pci => FailurePolicy::FailHard,
            _ => FailurePolicy::FailOpenWarn,
        }
    }
}

/// Sensitivity tag used for failure policy and sink routing.
///
/// Audit sinks use this to decide retention, routing, and whether to record
/// at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sensitivity {
    /// Protected Health Information (HIPAA §164).
    Phi,
    /// Payment card industry data (PCI-DSS).
    Pci,
    /// Personally identifiable information (GDPR/CCPA).
    Pii,
    /// Trade secrets / internal-only documents.
    Confidential,
    /// Non-public but unregulated business data.
    Internal,
    /// Anything intentionally public (logged for completeness; sinks may downsample).
    Public,
}

impl Sensitivity {
    /// True when reads should be auditable in regulated deployments. Sinks
    /// MAY drop [`Sensitivity::Public`] events to control volume.
    pub fn is_regulated(self) -> bool {
        !matches!(self, Sensitivity::Public)
    }
}

/// Reason the read happened. Maps to HIPAA "purpose of use" categories but is
/// applicable to any regime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurposeOfUse {
    Treatment,
    Payment,
    Operations,
    Emergency,
    UserInitiated,
    AuditReview,
    Other,
}

/// Description of the resource being read.
///
/// `kind` and `identifier` together name the row(s); `fields` enumerates the
/// columns the response will expose; `sensitivity` triggers regime-specific
/// routing in the sink.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccessedResource {
    pub kind: String,
    pub identifier: String,
    pub fields: Vec<String>,
    pub sensitivity: Sensitivity,
}

impl AccessedResource {
    pub fn new(
        kind: impl Into<String>,
        identifier: impl Into<String>,
        sensitivity: Sensitivity,
    ) -> Self {
        Self {
            kind: kind.into(),
            identifier: identifier.into(),
            fields: Vec::new(),
            sensitivity,
        }
    }

    pub fn with_fields<I, S>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.fields = fields.into_iter().map(Into::into).collect();
        self
    }
}

/// Single record produced for every successful `log_access` call.
///
/// Sinks serialize this into their target medium; tests inspect it directly.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccessLogEntry {
    pub access_id: Uuid,
    pub actor: Identity,
    pub resource: AccessedResource,
    pub purpose: PurposeOfUse,
    pub timestamp_utc_us: i64,
    pub correlation_id: Option<Uuid>,
}

impl AccessLogEntry {
    /// Construct an entry from caller inputs. Validates and stamps timestamp.
    pub fn new(
        actor: Identity,
        resource: AccessedResource,
        purpose: PurposeOfUse,
        correlation_id: Option<Uuid>,
    ) -> Result<Self, AccessLogError> {
        if actor.actor_id.trim().is_empty() {
            return Err(AccessLogError::Validation(
                "actor_id must be non-empty (use 'anonymous' or 'system' explicitly)".into(),
            ));
        }
        if resource.kind.trim().is_empty() {
            return Err(AccessLogError::Validation(
                "resource.kind must be non-empty".into(),
            ));
        }
        if resource.identifier.trim().is_empty() {
            return Err(AccessLogError::Validation(
                "resource.identifier must be non-empty".into(),
            ));
        }
        Ok(Self {
            access_id: Uuid::new_v4(),
            actor,
            resource,
            purpose,
            timestamp_utc_us: now_us(),
            correlation_id,
        })
    }
}

/// Largest serialized entry [`AccessLogPrivacy::prepare`] accepts, in bytes.
pub const MAX_ACCESS_LOG_ENTRY_BYTES: usize = 16_384;

/// Which optional request metadata a durable sink keeps. Both are omitted by
/// default. Actor/resource identifiers and field names remain caller-owned:
/// pass opaque IDs, never response values or tokens.
#[derive(Clone, Copy, Debug, Default)]
pub struct AccessLogPrivacy {
    pub include_source_ip: bool,
    pub include_user_agent: bool,
}

impl AccessLogPrivacy {
    /// Build the entry a durable sink stores, and its JSON document. The
    /// session identifier is always dropped (the caller may have supplied a
    /// token), and the source IP and User-Agent unless they are included.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Validation`] for a blank actor or resource, or a
    /// document larger than [`MAX_ACCESS_LOG_ENTRY_BYTES`].
    pub fn prepare(
        self,
        mut actor: Identity,
        resource: AccessedResource,
        purpose: PurposeOfUse,
        correlation_id: Option<Uuid>,
    ) -> Result<(AccessLogEntry, String), AccessLogError> {
        actor.session_id = None;
        if !self.include_source_ip {
            actor.source_ip = None;
        }
        if !self.include_user_agent {
            actor.user_agent = None;
        }
        let entry = AccessLogEntry::new(actor, resource, purpose, correlation_id)?;
        let json = serde_json::to_string(&entry)
            .map_err(|_| AccessLogError::Sink("access log entry is not serializable".into()))?;
        if json.len() > MAX_ACCESS_LOG_ENTRY_BYTES {
            return Err(AccessLogError::Validation(format!(
                "access journal entry exceeds {MAX_ACCESS_LOG_ENTRY_BYTES} bytes"
            )));
        }
        Ok((entry, json))
    }
}

/// Entries per page when [`AccessLogQuery::limit`] is not set.
pub const DEFAULT_ACCESS_LOG_PAGE: u32 = 50;

/// Largest [`AccessLogQuery::limit`].
pub const MAX_ACCESS_LOG_PAGE: u32 = 200;

/// Filters and page for [`AccessLogger::search`]. Filters that are set must
/// all match; with none set every entry matches.
///
/// ```
/// use arc_core::access_log::AccessLogQuery;
///
/// // Who opened patient 42?
/// let query = AccessLogQuery {
///     resource: Some(("Patient".into(), "42".into())),
///     ..AccessLogQuery::default()
/// };
/// assert!(query.validate().is_ok());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessLogQuery {
    /// The record that was read: resource kind and identifier.
    pub resource: Option<(String, String)>,
    /// The person who read it.
    pub actor_id: Option<String>,
    /// Earliest time, inclusive, in UTC microseconds.
    pub from_us: Option<i64>,
    /// Latest time, exclusive, in UTC microseconds.
    pub to_us: Option<i64>,
    /// Entries per page, `1..=`[`MAX_ACCESS_LOG_PAGE`].
    pub limit: u32,
    /// [`AccessLogPage::next`] of the previous page.
    pub after: Option<AccessLogCursor>,
}

impl Default for AccessLogQuery {
    fn default() -> Self {
        Self {
            resource: None,
            actor_id: None,
            from_us: None,
            to_us: None,
            limit: DEFAULT_ACCESS_LOG_PAGE,
            after: None,
        }
    }
}

impl AccessLogQuery {
    /// Check the limit and the date range. Implementations of
    /// [`AccessLogger::search`] call this first.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Validation`] naming the invalid part.
    pub fn validate(&self) -> Result<(), AccessLogError> {
        if self.limit == 0 || self.limit > MAX_ACCESS_LOG_PAGE {
            return Err(AccessLogError::Validation(format!(
                "limit must be 1..={MAX_ACCESS_LOG_PAGE}"
            )));
        }
        if let (Some(from), Some(to)) = (self.from_us, self.to_us) {
            if from >= to {
                return Err(AccessLogError::Validation(
                    "from_us must be before to_us".into(),
                ));
            }
        }
        Ok(())
    }
}

/// One page of [`AccessLogger::search`], newest entry first.
///
/// More fields may be added: build it with [`AccessLogPage::new`], and destructure it with `..`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct AccessLogPage {
    pub entries: Vec<AccessLogEntry>,
    /// Where the next page starts; `None` on the last page.
    pub next: Option<AccessLogCursor>,
}

impl AccessLogPage {
    /// A page with `entries`, newest first, and where the next page starts (`None` on the last).
    #[must_use]
    pub fn new(entries: Vec<AccessLogEntry>, next: Option<AccessLogCursor>) -> Self {
        Self { entries, next }
    }
}

/// Position of an entry in the search order. Send it to clients as text
/// (`Display`) and read it back with `parse()`; the format is not a contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccessLogCursor {
    timestamp_utc_us: i64,
    id: i64,
}

impl AccessLogCursor {
    /// For implementations of [`AccessLogger::search`]: the entry's timestamp
    /// and the sink's own id, which orders entries with the same timestamp.
    pub fn new(timestamp_utc_us: i64, id: i64) -> Self {
        Self {
            timestamp_utc_us,
            id,
        }
    }

    pub fn timestamp_utc_us(&self) -> i64 {
        self.timestamp_utc_us
    }

    pub fn id(&self) -> i64 {
        self.id
    }
}

impl fmt::Display for AccessLogCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.timestamp_utc_us, self.id)
    }
}

impl FromStr for AccessLogCursor {
    type Err = AccessLogError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        text.split_once('.')
            .and_then(|(timestamp, id)| Some(Self::new(timestamp.parse().ok()?, id.parse().ok()?)))
            .ok_or_else(|| AccessLogError::Validation("invalid access log cursor".into()))
    }
}

/// Sink for read-access audit events.
///
/// Implementations:
/// - [`NoOpAccessLogger`] — validates and discards (default in tests, non-PHI apps)
/// - `RecordingAccessLogger` — keeps entries in memory for assertions (test-utils)
///
/// - `arc-es-sqlite::SqliteAccessLogger` — dedicated durable SQLite journal
/// - `arc-es-postgres::PostgresAccessLogger`: one Postgres table shared by every server
#[async_trait]
pub trait AccessLogger: Send + Sync {
    /// Log a read. Implementations validate the input, record it (or not),
    /// and return.
    ///
    /// Callers must apply [`FailurePolicy`] before releasing sensitive data.
    /// The web `record_read` helper fails closed for PHI/PCI and warns while
    /// continuing for other classifications. An `Ok(())` is only as durable
    /// as the chosen implementation: the no-op implementation discards data.
    /// Custom sinks must document their acknowledgement boundary, timeout,
    /// cancellation and retry behavior. Error strings may contain private
    /// implementation details; callers should log only a safe error category.
    async fn log_access(
        &self,
        actor: Identity,
        resource: AccessedResource,
        purpose: PurposeOfUse,
        correlation_id: Option<Uuid>,
    ) -> Result<(), AccessLogError>;

    /// Find entries by record, person and time, newest first. Pass
    /// [`AccessLogPage::next`] as [`AccessLogQuery::after`] for the next page.
    ///
    /// The result is itself sensitive: callers must check that the reader may
    /// see the access log before calling this.
    ///
    /// # Errors
    ///
    /// [`AccessLogError::Validation`] for an invalid query,
    /// [`AccessLogError::Sink`] or [`AccessLogError::Database`] when the search fails, and
    /// [`AccessLogError::Unsupported`] from loggers that cannot search, which
    /// is the default.
    async fn search(&self, query: &AccessLogQuery) -> Result<AccessLogPage, AccessLogError> {
        let _ = query;
        Err(AccessLogError::Unsupported)
    }
}

/// Validates inputs and discards the entry. Default for test apps and any
/// deployment that has not yet wired a real sink.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpAccessLogger;

#[async_trait]
impl AccessLogger for NoOpAccessLogger {
    async fn log_access(
        &self,
        actor: Identity,
        resource: AccessedResource,
        purpose: PurposeOfUse,
        correlation_id: Option<Uuid>,
    ) -> Result<(), AccessLogError> {
        // Build the entry purely for validation side effects.
        let _ = AccessLogEntry::new(actor, resource, purpose, correlation_id)?;
        Ok(())
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Test helpers — captured behind the `test-utils` feature so downstream
// integration tests can assert against recorded entries.
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(any(test, feature = "test-utils"))]
mod recording {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    /// In-memory `AccessLogger` that records every successful entry.
    /// Use `entries()` to assert in tests.
    #[derive(Clone, Default)]
    pub struct RecordingAccessLogger {
        entries: Arc<Mutex<Vec<AccessLogEntry>>>,
    }

    fn position(cursor: &AccessLogCursor) -> (i64, i64) {
        (cursor.timestamp_utc_us, cursor.id)
    }

    impl RecordingAccessLogger {
        pub fn new() -> Self {
            Self::default()
        }

        pub async fn entries(&self) -> Vec<AccessLogEntry> {
            self.entries.lock().await.clone()
        }
    }

    #[async_trait]
    impl AccessLogger for RecordingAccessLogger {
        async fn log_access(
            &self,
            actor: Identity,
            resource: AccessedResource,
            purpose: PurposeOfUse,
            correlation_id: Option<Uuid>,
        ) -> Result<(), AccessLogError> {
            let entry = AccessLogEntry::new(actor, resource, purpose, correlation_id)?;
            self.entries.lock().await.push(entry);
            Ok(())
        }

        async fn search(&self, query: &AccessLogQuery) -> Result<AccessLogPage, AccessLogError> {
            query.validate()?;
            let entries = self.entries.lock().await;
            let mut found: Vec<(AccessLogCursor, &AccessLogEntry)> = (1_i64..)
                .zip(entries.iter())
                .map(|(id, entry)| (AccessLogCursor::new(entry.timestamp_utc_us, id), entry))
                .filter(|(cursor, entry)| {
                    let time = entry.timestamp_utc_us;
                    query.resource.as_ref().is_none_or(|(kind, identifier)| {
                        entry.resource.kind == *kind && entry.resource.identifier == *identifier
                    }) && query
                        .actor_id
                        .as_ref()
                        .is_none_or(|actor| entry.actor.actor_id == *actor)
                        && query.from_us.is_none_or(|from| time >= from)
                        && query.to_us.is_none_or(|to| time < to)
                        && query
                            .after
                            .is_none_or(|after| position(cursor) < position(&after))
                })
                .collect();
            found.sort_by_key(|(cursor, _)| std::cmp::Reverse(position(cursor)));
            let limit = query.limit as usize;
            let next = (found.len() > limit).then(|| found[limit - 1].0);
            found.truncate(limit);
            Ok(AccessLogPage::new(
                found.into_iter().map(|(_, entry)| entry.clone()).collect(),
                next,
            ))
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub use recording::RecordingAccessLogger;

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_actor() -> Identity {
        Identity::new("alice-uuid")
    }

    fn ok_resource() -> AccessedResource {
        AccessedResource::new("UserProfile", "alice-uuid", Sensitivity::Pii)
            .with_fields(["name", "email"])
    }

    #[tokio::test]
    async fn test_noop_logger_accepts_valid_input() {
        let logger = NoOpAccessLogger;
        logger
            .log_access(ok_actor(), ok_resource(), PurposeOfUse::UserInitiated, None)
            .await
            .expect("noop must accept valid input");
    }

    #[tokio::test]
    async fn test_noop_logger_rejects_empty_actor() {
        let logger = NoOpAccessLogger;
        let bad_actor = Identity::new("");
        let err = logger
            .log_access(bad_actor, ok_resource(), PurposeOfUse::UserInitiated, None)
            .await
            .unwrap_err();
        assert!(matches!(err, AccessLogError::Validation(_)));
    }

    #[tokio::test]
    async fn test_noop_logger_rejects_empty_resource_kind() {
        let bad_resource = AccessedResource::new("", "x", Sensitivity::Pii);
        let err = NoOpAccessLogger
            .log_access(ok_actor(), bad_resource, PurposeOfUse::UserInitiated, None)
            .await
            .unwrap_err();
        assert!(matches!(err, AccessLogError::Validation(_)));
    }

    #[tokio::test]
    async fn test_noop_logger_rejects_empty_identifier() {
        let bad_resource = AccessedResource::new("X", "   ", Sensitivity::Pii);
        let err = NoOpAccessLogger
            .log_access(ok_actor(), bad_resource, PurposeOfUse::UserInitiated, None)
            .await
            .unwrap_err();
        assert!(matches!(err, AccessLogError::Validation(_)));
    }

    #[tokio::test]
    async fn test_recording_logger_captures_entries() {
        let logger = RecordingAccessLogger::new();
        let corr = Uuid::new_v4();

        logger
            .log_access(
                ok_actor(),
                ok_resource(),
                PurposeOfUse::Treatment,
                Some(corr),
            )
            .await
            .unwrap();
        logger
            .log_access(
                Identity::new("bob"),
                AccessedResource::new("Order", "ord-1", Sensitivity::Pci),
                PurposeOfUse::Payment,
                None,
            )
            .await
            .unwrap();

        let entries = logger.entries().await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].actor.actor_id, "alice-uuid");
        assert_eq!(entries[0].resource.sensitivity, Sensitivity::Pii);
        assert_eq!(entries[0].purpose, PurposeOfUse::Treatment);
        assert_eq!(entries[0].correlation_id, Some(corr));
        assert!(entries[0].timestamp_utc_us > 0);
        assert_eq!(entries[1].resource.sensitivity, Sensitivity::Pci);
        assert_eq!(entries[1].correlation_id, None);
    }

    #[test]
    fn test_sensitivity_regulated_classification() {
        assert!(Sensitivity::Phi.is_regulated());
        assert!(Sensitivity::Pci.is_regulated());
        assert!(Sensitivity::Pii.is_regulated());
        assert!(Sensitivity::Confidential.is_regulated());
        assert!(Sensitivity::Internal.is_regulated());
        assert!(!Sensitivity::Public.is_regulated());
    }

    #[test]
    fn test_serde_roundtrip() {
        let entry = AccessLogEntry::new(
            ok_actor(),
            ok_resource(),
            PurposeOfUse::Treatment,
            Some(Uuid::new_v4()),
        )
        .unwrap();
        let s = serde_json::to_string(&entry).unwrap();
        let back: AccessLogEntry = serde_json::from_str(&s).unwrap();
        assert_eq!(entry, back);
    }

    #[test]
    fn test_resource_with_fields_chains() {
        let r = AccessedResource::new("Patient", "pat-1", Sensitivity::Phi)
            .with_fields(["vitals", "notes"]);
        assert_eq!(r.fields, vec!["vitals", "notes"]);
    }

    #[test]
    fn test_failure_policy_phi_pci_fail_hard() {
        assert_eq!(
            FailurePolicy::for_sensitivity(Sensitivity::Phi),
            FailurePolicy::FailHard
        );
        assert_eq!(
            FailurePolicy::for_sensitivity(Sensitivity::Pci),
            FailurePolicy::FailHard
        );
    }

    #[test]
    fn test_failure_policy_others_fail_open_warn() {
        for s in [
            Sensitivity::Pii,
            Sensitivity::Confidential,
            Sensitivity::Internal,
            Sensitivity::Public,
        ] {
            assert_eq!(
                FailurePolicy::for_sensitivity(s),
                FailurePolicy::FailOpenWarn,
                "unexpected default policy for {:?}",
                s
            );
        }
    }

    #[test]
    fn query_rejects_bad_limits_ranges_and_cursors() {
        assert!(AccessLogQuery::default().validate().is_ok());
        for limit in [0, MAX_ACCESS_LOG_PAGE + 1] {
            let query = AccessLogQuery {
                limit,
                ..AccessLogQuery::default()
            };
            assert!(matches!(
                query.validate(),
                Err(AccessLogError::Validation(_))
            ));
        }
        for (from, to) in [(5, 5), (6, 5)] {
            let query = AccessLogQuery {
                from_us: Some(from),
                to_us: Some(to),
                ..AccessLogQuery::default()
            };
            assert!(matches!(
                query.validate(),
                Err(AccessLogError::Validation(_))
            ));
        }
        for text in ["", "1", "1.", ".1", "a.b", "1.2.3"] {
            assert!(matches!(
                text.parse::<AccessLogCursor>(),
                Err(AccessLogError::Validation(_))
            ));
        }
        for cursor in [
            AccessLogCursor::new(1_700_000_000_000_000, 7),
            AccessLogCursor::new(-5, i64::MAX),
        ] {
            assert_eq!(
                cursor.to_string().parse::<AccessLogCursor>().unwrap(),
                cursor
            );
        }
    }

    #[tokio::test]
    async fn noop_search_is_unsupported() {
        assert!(matches!(
            NoOpAccessLogger.search(&AccessLogQuery::default()).await,
            Err(AccessLogError::Unsupported)
        ));
    }

    #[tokio::test]
    async fn recording_logger_searches_and_pages_newest_first() {
        let logger = RecordingAccessLogger::new();
        for (actor, record) in [("alice", "1"), ("bob", "1"), ("alice", "2"), ("alice", "1")] {
            logger
                .log_access(
                    Identity::new(actor),
                    AccessedResource::new("Order", record, Sensitivity::Pii),
                    PurposeOfUse::Operations,
                    None,
                )
                .await
                .unwrap();
        }
        let ids: Vec<Uuid> = logger.entries().await.iter().map(|e| e.access_id).collect();
        let mut query = AccessLogQuery {
            resource: Some(("Order".into(), "1".into())),
            limit: 2,
            ..AccessLogQuery::default()
        };
        let first = logger.search(&query).await.unwrap();
        let found: Vec<Uuid> = first.entries.iter().map(|e| e.access_id).collect();
        assert_eq!(found, [ids[3], ids[1]]);
        query.after = first.next;
        let second = logger.search(&query).await.unwrap();
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.entries[0].access_id, ids[0]);
        assert_eq!(second.next, None);

        let query = AccessLogQuery {
            actor_id: Some("bob".into()),
            ..AccessLogQuery::default()
        };
        assert_eq!(logger.search(&query).await.unwrap().entries.len(), 1);
    }

    #[test]
    fn prepare_applies_privacy_and_size_limit() {
        let mut actor = ok_actor();
        actor.session_id = Some("SECRET-TOKEN".into());
        actor.source_ip = Some("192.0.2.1".into());
        actor.user_agent = Some("agent".into());
        let prepare = |privacy: AccessLogPrivacy, actor: Identity| {
            privacy.prepare(actor, ok_resource(), PurposeOfUse::Other, None)
        };
        let (entry, json) = prepare(AccessLogPrivacy::default(), actor.clone()).unwrap();
        assert_eq!(entry.actor, ok_actor());
        assert_eq!(
            serde_json::from_str::<AccessLogEntry>(&json).unwrap(),
            entry
        );
        let all = AccessLogPrivacy {
            include_source_ip: true,
            include_user_agent: true,
        };
        let (entry, _) = prepare(all, actor).unwrap();
        assert_eq!(entry.actor.session_id, None);
        assert_eq!(entry.actor.source_ip.as_deref(), Some("192.0.2.1"));
        assert_eq!(entry.actor.user_agent.as_deref(), Some("agent"));
        assert!(matches!(
            prepare(all, Identity::new("x".repeat(MAX_ACCESS_LOG_ENTRY_BYTES))),
            Err(AccessLogError::Validation(_))
        ));
    }
}
