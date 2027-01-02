use actix_web::{HttpResponse, ResponseError};
use arc_core::command_bus::CommandBusError;
use arc_core::event_store::EventStoreError;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("Command failed: {0}")]
    CommandFailed(#[from] CommandBusError),
    #[error("Audit failed: {message}")]
    AuditFailed {
        status: actix_web::http::StatusCode,
        message: String,
    },
}

/// For the event store that a handler uses by itself, above all
/// [`CommandBus::erase_subject`](arc_core::command_bus::CommandBus::erase_subject).
impl From<EventStoreError> for AppError {
    fn from(source: EventStoreError) -> Self {
        Self::CommandFailed(match source {
            EventStoreError::WritesRefused => CommandBusError::WritesRefused,
            source => CommandBusError::AppendFailed {
                aggregate_id: String::new(),
                source,
            },
        })
    }
}

// AppError is already handled by derive(thiserror::Error) for Display
impl ResponseError for AppError {
    fn error_response(&self) -> HttpResponse {
        match self {
            AppError::AuditFailed { status, message } => {
                HttpResponse::build(*status).json(serde_json::json!({
                    "error": "AuditFailed",
                    "message": message
                }))
            }
            AppError::CommandFailed(err) if err.is_writes_refused() => {
                HttpResponse::ServiceUnavailable().json(serde_json::json!({
                    "error": "WritesRefused",
                    "message": "This server accepts no changes at the moment. Nothing was saved."
                }))
            }
            AppError::CommandFailed(err) => match err {
                CommandBusError::HandleFailed { message, .. } => {
                    HttpResponse::UnprocessableEntity().json(serde_json::json!({
                        "error": "ValidationFailed",
                        "message": message
                    }))
                }
                CommandBusError::AppendFailed { source, .. } => match source {
                    EventStoreError::ConcurrencyConflict { .. } => {
                        HttpResponse::Conflict().json(serde_json::json!({
                            "error": "ConcurrencyConflict",
                            "message": "Resource was modified by another request. Please try again."
                        }))
                    }
                    EventStoreError::DuplicateEvent { event_id } => {
                        HttpResponse::Conflict().json(serde_json::json!({
                            "error": "DuplicateEvent",
                            "message": "This event id is already used.",
                            "event_id": event_id
                        }))
                    }
                    EventStoreError::CommitUnknown { .. } => HttpResponse::InternalServerError()
                        .json(serde_json::json!({
                            "error": "CommitUnknown",
                            "message": "The request may or may not have been saved. Check whether it was saved before you try again. Send it again only if it carries its own id, and use the same id: otherwise it can be saved twice."
                        })),
                    _ => HttpResponse::InternalServerError().json(serde_json::json!({
                        "error": "InternalServerError",
                        "message": "Storage error."
                    })),
                },
                CommandBusError::LoadFailed { .. } => {
                    HttpResponse::NotFound().json(serde_json::json!({
                        "error": "NotFound",
                        "message": "Resource not found."
                    }))
                }
                CommandBusError::InvalidAudit { .. } => {
                    HttpResponse::BadRequest().json(serde_json::json!({
                        "error": "InvalidAudit",
                        "message": "Audit metadata for this request is missing or malformed."
                    }))
                }
                // The transaction is saved: a resend would save it twice.
                CommandBusError::CommittedDeliveryFailed { .. } => {
                    HttpResponse::InternalServerError().json(serde_json::json!({
                        "error": "CommittedDeliveryFailed",
                        "message": "The request was saved, but delivering its events failed. Do not send it again."
                    }))
                }
                _ => HttpResponse::InternalServerError().json(serde_json::json!({
                    "error": "InternalServerError",
                    "message": "An unexpected error occurred."
                })),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::http::StatusCode;
    use arc_core::audit::AuditError;

    #[actix_web::test]
    async fn refused_writes_map_to_service_unavailable() {
        for error in [
            AppError::from(CommandBusError::WritesRefused),
            AppError::from(CommandBusError::AppendFailed {
                aggregate_id: "u-1".to_string(),
                source: EventStoreError::WritesRefused,
            }),
            AppError::from(EventStoreError::WritesRefused),
        ] {
            let resp = error.error_response();
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
            let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], "WritesRefused");
        }
        let other = AppError::from(EventStoreError::database("disk full"));
        assert_eq!(
            other.error_response().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn test_invalid_audit_maps_to_bad_request() {
        let err = AppError::CommandFailed(CommandBusError::InvalidAudit {
            aggregate_id: "u-1".to_string(),
            source: AuditError::EmptyActorId,
        });
        let resp = err.error_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_handle_failed_maps_to_unprocessable_entity() {
        let err = AppError::CommandFailed(CommandBusError::handle_failed("u-1", "bad email"));
        assert_eq!(
            err.error_response().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[test]
    fn test_concurrency_conflict_maps_to_conflict() {
        let err = AppError::CommandFailed(CommandBusError::AppendFailed {
            aggregate_id: "u-1".to_string(),
            source: EventStoreError::ConcurrencyConflict {
                aggregate_id: "u-1".to_string(),
                expected: 1,
                actual: 2,
            },
        });
        assert_eq!(err.error_response().status(), StatusCode::CONFLICT);
    }

    #[actix_web::test]
    async fn duplicate_event_maps_to_conflict() {
        let event_id = uuid::Uuid::new_v4();
        let err = AppError::CommandFailed(CommandBusError::AppendFailed {
            aggregate_id: "u-1".to_string(),
            source: EventStoreError::DuplicateEvent { event_id },
        });
        let resp = err.error_response();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "error": "DuplicateEvent",
                "message": "This event id is already used.",
                "event_id": event_id
            })
        );
    }

    #[actix_web::test]
    async fn a_committed_transaction_with_a_failed_delivery_says_it_is_saved() {
        let err = AppError::CommandFailed(CommandBusError::CommittedDeliveryFailed {
            aggregate_id: "u-1".to_string(),
            source: arc_core::event_bus::EventBusError::Other {
                message: "handler down".into(),
            },
        });
        let resp = err.error_response();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], "CommittedDeliveryFailed");
        assert!(!body.to_string().contains("handler down"));
    }

    #[actix_web::test]
    async fn an_unknown_commit_does_not_claim_a_failure() {
        let err = AppError::CommandFailed(CommandBusError::AppendFailed {
            aggregate_id: "u-1".to_string(),
            source: EventStoreError::commit_unknown("connection reset"),
        });
        let resp = err.error_response();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = actix_web::body::to_bytes(resp.into_body()).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], "CommitUnknown");
        // Event ids are random by default: a plain resend would save everything twice.
        assert_eq!(
            body["message"],
            "The request may or may not have been saved. Check whether it was saved before you try again. Send it again only if it carries its own id, and use the same id: otherwise it can be saved twice."
        );
        assert!(!body.to_string().contains("connection reset"));
    }
}
