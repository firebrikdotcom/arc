//! The `UserProjector` of this application, and the one that earlier versions of `arc new` generated,
//! when the fields of a user are forgettable (`docs/forgettable-payloads.md`).
use arc_core::aggregate::{Aggregate, Command};
use arc_core::command_bus::{CommandBus, CommandContext};
use arc_core::event::{Event, NewEvent};
use arc_core::event_bus::{EventBus, InProcessEventBus};
use arc_core::event_store::InMemoryEventStore;
use arc_core::personal::Forgettable;
use arc_core::projection::{ProjectionEngine, ProjectionEngineHandler, Projector};
use arc_core::read_model_store::{InMemoryReadModelStore, ReadModelStore};
use serde_json::{json, Value};
use std::sync::Arc;

#[allow(dead_code)]
#[path = "../../arc-cli/templates/src/domain/user/mod.rs"]
mod generated;

/// Saves an event of a user, with every personal field chosen.
#[derive(Clone)]
struct Save(&'static str, Value);

impl Command for Save {
    fn aggregate_id(&self) -> &str {
        "u1"
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct User(i64);

#[async_trait::async_trait]
impl Aggregate for User {
    type Command = Save;
    type Event = ();
    type Error = std::io::Error;
    fn aggregate_type() -> &'static str {
        "User"
    }
    fn version(&self) -> i64 {
        self.0
    }
    async fn handle(&self, Save(event_type, payload): Save) -> Result<Vec<Event>, std::io::Error> {
        Ok(vec![Event::new(NewEvent {
            aggregate_type: "User",
            aggregate_id: "u1",
            sequence: self.0 + 1,
            event_type,
            payload,
        })])
    }
    fn apply(&mut self, event: &Event) {
        self.0 = event.sequence;
    }
    fn forgettable(event: &Event) -> Option<Forgettable> {
        let fields = event.payload.as_object()?.keys().cloned();
        Some(Forgettable::new(event.aggregate_id.clone(), fields))
    }
}

async fn a_user_can_be_erased(projector: impl Projector + 'static) {
    let events = InMemoryEventStore::new().with_forgettable_payloads(true);
    let models = Arc::new(InMemoryReadModelStore::new());
    let mut engine = ProjectionEngine::new(Box::new(events.clone()));
    engine.register_projector(Box::new(projector), models.clone(), "users_view");
    let engine = Arc::new(engine);
    let mut live = InProcessEventBus::new();
    let handler = ProjectionEngineHandler::new(engine.clone());
    live.subscribe(Box::new(handler)).await.unwrap();
    let bus = CommandBus::<User>::new(Box::new(events), Box::new(live));
    let send = async |event_type, payload| {
        bus.dispatch(Save(event_type, payload), CommandContext::for_actor("test"))
            .await
            .unwrap();
        models.get("users_view", "u1").await.unwrap().unwrap()
    };
    let user = json!({ "name": "Ada", "email": "ada@example.com", "password_hash": "hash" });
    assert_eq!(send("UserRegistered", user).await["name"], "Ada");
    let row = send("ProfileUpdated", json!({ "name": "Ada L." })).await;
    assert_eq!(
        (&row["name"], &row["email"]),
        (&json!("Ada L."), &json!("ada@example.com"))
    );

    assert_eq!(bus.erase_subject("u1").await.unwrap().events, 2);
    engine.rebuild_all().await.unwrap();
    let row = models.get("users_view", "u1").await.unwrap().unwrap();
    for field in ["name", "email", "password_hash"] {
        assert_eq!(row[field], "[erased u1]", "{field}");
    }
    // A later event still projects, and only replaces its own field.
    let row = send("EmailChanged", json!({ "email": "new@example.com" })).await;
    assert_eq!(
        (&row["name"], &row["email"]),
        (&json!("[erased u1]"), &json!("new@example.com"))
    );
}

#[tokio::test]
async fn a_user_of_this_application_can_be_erased() {
    a_user_can_be_erased(arc::domain::user::projector::UserProjector).await;
}

#[tokio::test]
async fn a_user_of_an_earlier_generated_application_can_be_erased() {
    a_user_can_be_erased(generated::projector::UserProjector).await;
}
