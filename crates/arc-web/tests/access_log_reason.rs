//! What `record_read` writes to the application's log when the access log fails.
//! Alone in its test binary: a test on another thread without a subscriber can
//! switch the same log statements off for the whole process.

use actix_web::test::TestRequest;
use arc_core::access_log::{
    AccessLogError, AccessLogFailure, AccessLogger, AccessedResource, Identity, PurposeOfUse,
    Sensitivity,
};
use arc_web::helpers::access_log::{record_read, Sensitive};
use std::io::Write;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, text: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(text)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Fails for this reason, or with the free text of a custom sink.
struct Failing(Option<AccessLogFailure>);

#[async_trait::async_trait]
impl AccessLogger for Failing {
    async fn log_access(
        &self,
        _: Identity,
        _: AccessedResource,
        _: PurposeOfUse,
        _: Option<Uuid>,
    ) -> Result<(), AccessLogError> {
        Err(match self.0 {
            Some(reason) => AccessLogError::Database {
                action: "could not save the entry",
                reason,
            },
            None => AccessLogError::Sink("PRIVATE".into()),
        })
    }
}

#[actix_web::test]
async fn access_log_failures_are_logged_with_a_safe_reason() {
    for (failure, reason) in [
        (
            Some(AccessLogFailure::Timeout),
            "could not save the entry (timed out)",
        ),
        (
            Some(AccessLogFailure::SqlState(*b"42501")),
            "could not save the entry (SQLSTATE 42501)",
        ),
        (None, "not given"),
    ] {
        // One is refused, the other released with a warning.
        for sensitivity in [Sensitivity::Phi, Sensitivity::Pii] {
            let captured = Captured::default();
            let writer = captured.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            let _ = record_read(
                &Failing(failure),
                &TestRequest::default().to_http_request(),
                "PRIVATE-ACTOR",
                AccessedResource::new("Profile", "PRIVATE-RECORD", sensitivity),
                PurposeOfUse::UserInitiated,
                Sensitive::new("PRIVATE-DATA", sensitivity),
            )
            .await;
            drop(guard);
            let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
            assert!(log.contains("error_kind=\"sink\""), "{log}");
            assert!(log.contains(reason), "{log}");
            assert!(!log.contains("PRIVATE"), "{log}");
        }
    }
}
