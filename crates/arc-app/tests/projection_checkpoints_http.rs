//! The Benthos projection endpoint advances checkpoints (ADR 0006, criteria 10 and 14).
#[path = "support/env_guard.rs"]
mod env_guard;
use actix_web::{web, App, HttpServer};
use arc::domain::user::projector::{UserProjector, USERS_VIEW};
use arc::http::controllers::internal_projection_controller::handle_user_projection;
use arc_core::{
    audit::AuditMetadata,
    event::{Event, NewEvent},
    event_store::{EventStore, InMemoryEventStore, VersionCheck},
    projection::{ProjectionEngine, Projector},
    read_model_store::{Checkpoint, CheckpointKey, InMemoryReadModelStore, ReadModelStore},
};
use std::{
    io::{Read, Write},
    sync::Arc,
};

/// Both tests set `INTERNAL_PROJECTION_TOKEN`; run them one at a time.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn user_event(id: &str, sequence: i64) -> Event {
    Event::new(NewEvent {
        aggregate_type: "User",
        aggregate_id: id,
        sequence,
        event_type: "UserRegistered",
        payload: serde_json::json!({"name":"Ada", "email":"ada@example.test", "password_hash":"persisted-hash"}),
    })
    .with_audit(AuditMetadata::test_default())
    .with_stored_timestamp_precision()
}

#[actix_web::test]
async fn deliveries_advance_checkpoints_and_redeliveries_are_204_without_reapplying() {
    let _lock = ENV_LOCK.lock().await;
    let _env = env_guard::EnvGuard::new(&[("INTERNAL_PROJECTION_TOKEN", Some("fixture-token"))]);
    let models = Arc::new(InMemoryReadModelStore::new());
    let event_store = InMemoryEventStore::new();
    let projection = UserProjector::new().name().to_string();
    let mut engine = ProjectionEngine::new(Box::new(event_store.clone()));
    engine.register_projector(
        Box::new(UserProjector::new()),
        models.clone() as Arc<dyn ReadModelStore>,
        USERS_VIEW,
    );
    let engine = web::Data::new(engine);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(engine.clone())
            .service(handle_user_projection)
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);

    let first = user_event("u1", 1);
    event_store
        .append_to("User", "u1", VersionCheck::New, vec![first.clone()])
        .await
        .unwrap();
    let key = CheckpointKey::new(&projection, "User", "u1");

    let response = post(addr, &first).await;
    assert!(response.starts_with("HTTP/1.1 204"), "{response}");
    assert_eq!(
        models.checkpoint(&key).await.unwrap(),
        Some(Checkpoint {
            version: 1,
            last_sequence: 1
        }),
        "the delivery advanced the checkpoint"
    );

    // A redelivery is acknowledged and not applied: the row we removed stays removed.
    models.delete(USERS_VIEW, "u1").await.unwrap();
    let response = post(addr, &first).await;
    assert!(response.starts_with("HTTP/1.1 204"), "{response}");
    assert!(models.get(USERS_VIEW, "u1").await.unwrap().is_none());
    assert_eq!(
        models
            .checkpoint(&key)
            .await
            .unwrap()
            .unwrap()
            .last_sequence,
        1
    );

    // A mismatched event is 400 and moves no checkpoint.
    let mut forged = first.clone();
    forged.aggregate_id = "forged".into();
    let response = post(addr, &forged).await;
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    assert!(models
        .checkpoint(&CheckpointKey::new(&projection, "User", "forged"))
        .await
        .unwrap()
        .is_none());

    // A checkpoint written by a newer projector version is a 500 and nothing is written.
    let second = user_event("u1", 2);
    event_store
        .append_to(
            "User",
            "u1",
            VersionCheck::Expected(1),
            vec![second.clone()],
        )
        .await
        .unwrap();
    models.set_checkpoint(
        key.clone(),
        Checkpoint {
            version: 99,
            last_sequence: 1,
        },
    );
    let response = post(addr, &second).await;
    assert!(response.starts_with("HTTP/1.1 500"), "{response}");
    assert_eq!(
        models.checkpoint(&key).await.unwrap(),
        Some(Checkpoint {
            version: 99,
            last_sequence: 1
        })
    );
    assert!(models.get(USERS_VIEW, "u1").await.unwrap().is_none());
    handle.stop(true).await;
}

/// Records every event applied to it, so the test sees which events a
/// delivery projected (the user projector's authoritative fold hides it).
struct Recorder(Arc<std::sync::Mutex<Vec<i64>>>);

#[async_trait::async_trait]
impl Projector for Recorder {
    fn name(&self) -> &str {
        "Recorder"
    }
    fn handles(&self) -> Vec<String> {
        UserProjector::new().handles()
    }
    async fn apply(
        &self,
        event: &Event,
        _store: &dyn ReadModelStore,
    ) -> arc_core::projection::ProjectionResult<()> {
        self.0.lock().unwrap().push(event.sequence);
        Ok(())
    }
}

fn user_change(id: &str, sequence: i64, event_type: &str, payload: serde_json::Value) -> Event {
    Event::new(NewEvent {
        aggregate_type: "User",
        aggregate_id: id,
        sequence,
        event_type,
        payload,
    })
    .with_audit(AuditMetadata::test_default())
    .with_stored_timestamp_precision()
}

#[actix_web::test]
async fn a_sequence_gap_delivered_to_the_endpoint_is_filled() {
    let _lock = ENV_LOCK.lock().await;
    let _env = env_guard::EnvGuard::new(&[("INTERNAL_PROJECTION_TOKEN", Some("fixture-token"))]);
    let models = Arc::new(InMemoryReadModelStore::new());
    let event_store = InMemoryEventStore::new();
    let applied = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut engine = ProjectionEngine::new(Box::new(event_store.clone()));
    engine.register_projector(
        Box::new(UserProjector::new()),
        models.clone() as Arc<dyn ReadModelStore>,
        USERS_VIEW,
    );
    engine.register_projector(
        Box::new(Recorder(applied.clone())),
        models.clone() as Arc<dyn ReadModelStore>,
        "recorder_view",
    );
    let engine = web::Data::new(engine);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(engine.clone())
            .service(handle_user_projection)
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    actix_web::rt::spawn(server);

    let registered = user_event("u2", 1);
    let renamed = user_change(
        "u2",
        2,
        "ProfileUpdated",
        serde_json::json!({"name": "Grace"}),
    );
    let moved = user_change(
        "u2",
        3,
        "EmailChanged",
        serde_json::json!({"email": "grace@example.test"}),
    );
    event_store
        .append_to(
            "User",
            "u2",
            VersionCheck::New,
            vec![registered.clone(), renamed, moved.clone()],
        )
        .await
        .unwrap();
    let response = post(addr, &registered).await;
    assert!(response.starts_with("HTTP/1.1 204"), "{response}");

    // Sequence 2 was dead-lettered or filtered; 3 arrives with the checkpoint at 1.
    let response = post(addr, &moved).await;
    assert!(response.starts_with("HTTP/1.1 204"), "{response}");
    assert_eq!(
        *applied.lock().unwrap(),
        vec![1, 2, 3],
        "the missing event 2 was loaded and applied before 3"
    );
    for projection in ["UserProjector", "Recorder"] {
        assert_eq!(
            models
                .checkpoint(&CheckpointKey::new(projection, "User", "u2"))
                .await
                .unwrap(),
            Some(Checkpoint {
                version: 1,
                last_sequence: 3
            }),
            "{projection}"
        );
    }
    let row = models.get(USERS_VIEW, "u2").await.unwrap().unwrap();
    assert_eq!(row["name"], "Grace");
    assert_eq!(row["email"], "grace@example.test");
    handle.stop(true).await;
}

async fn post(addr: std::net::SocketAddr, event: &Event) -> String {
    let body = serde_json::to_string(event).unwrap();
    tokio::task::spawn_blocking(move || {
        let mut socket = std::net::TcpStream::connect(addr).unwrap();
        socket.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
        write!(socket,"POST /users/handle HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer fixture-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        let mut response = String::new(); socket.read_to_string(&mut response).unwrap(); response
    }).await.unwrap()
}
