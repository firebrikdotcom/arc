use super::events::{CREATED, DELETED, RENAMED};
use arc_core::event::Event;
use arc_core::event_store::EventStore;
use arc_core::personal::Personal;
use arc_core::projection::{ProjectionError, ProjectionResult, Projector};
use arc_core::read_model_store::{ReadModelStore, Upsert};
use async_trait::async_trait;
use serde_json::json;

pub const {{CONSTANT}}_VIEW: &str = "{{view}}_view";

pub struct {{Type}}Projector;

#[async_trait]
impl Projector for {{Type}}Projector {
    fn name(&self) -> &str {
        "{{Type}}Projector"
    }

    fn handles(&self) -> Vec<String> {
        vec![
            CREATED.to_string(),
            RENAMED.to_string(),
            DELETED.to_string(),
        ]
    }

    async fn apply(&self, event: &Event, store: &dyn ReadModelStore) -> ProjectionResult<()> {
        match event.event_type.as_str() {
            CREATED => {
                let row = json!({
                    "id": event.aggregate_id,
                    "name": payload_name(event)?,
                    "version": event.sequence,
                });
                store
                    .upsert(Upsert::new({{CONSTANT}}_VIEW, &event.aggregate_id, row))
                    .await
                    .map_err(|error| projection_error(self, event, error.to_string()))?;
            }
            RENAMED => {
                let Some(mut row) = store
                    .get({{CONSTANT}}_VIEW, &event.aggregate_id)
                    .await
                    .map_err(|error| projection_error(self, event, error.to_string()))?
                else {
                    return Ok(());
                };
                row["name"] = json!(payload_name(event)?);
                row["version"] = json!(event.sequence);
                store
                    .upsert(Upsert::new({{CONSTANT}}_VIEW, &event.aggregate_id, row))
                    .await
                    .map_err(|error| projection_error(self, event, error.to_string()))?;
            }
            DELETED => store
                .upsert(Upsert::new({{CONSTANT}}_VIEW, &event.aggregate_id,
                    json!({"id": event.aggregate_id, "version": event.sequence, "_arc_deleted": true})))
                .await
                .map_err(|error| projection_error(self, event, error.to_string()))?,
            _ => {}
        }
        Ok(())
    }

    async fn apply_authoritative(
        &self,
        event: &Event,
        store: &dyn ReadModelStore,
        events: &dyn EventStore,
    ) -> ProjectionResult<()> {
        // Reconcile the complete current stream, not just the delivered
        // delta: routing and concurrent commands can reorder delivery.
        let stream = events.load_stream(&event.aggregate_type, &event.aggregate_id)
            .await.map_err(|error| projection_error(self, event, error.to_string()))?;
        let mut row = None;
        for persisted in &stream {
            match persisted.event_type.as_str() {
                CREATED | RENAMED => row = Some(json!({
                    "id": persisted.aggregate_id,
                    "name": payload_name(persisted)?,
                    "version": persisted.sequence,
                })),
                DELETED => row = Some(json!({
                    "id": persisted.aggregate_id,
                    "version": persisted.sequence,
                    "_arc_deleted": true,
                })),
                _ => {}
            }
        }
        let row = row.ok_or_else(|| ProjectionError::other("resource stream has no projected state"))?;
        store.upsert(Upsert::new({{CONSTANT}}_VIEW, &event.aggregate_id, row))
            .await.map_err(|error| projection_error(self, event, error.to_string()))
    }
}

/// The name, or a text in its place when it was a forgettable field and is gone
/// (docs/forgettable-payloads.md in the Arc repository).
fn payload_name(event: &Event) -> ProjectionResult<String> {
    match serde_json::from_value(event.payload["name"].clone()) {
        Ok(Personal::Value(name)) => Ok(name),
        Ok(Personal::Erased) => Ok("[erased]".to_string()),
        Ok(Personal::Missing) => Ok("[missing]".to_string()),
        _ => Err(ProjectionError::other(
            "event payload missing string field 'name'",
        )),
    }
}

fn projection_error(
    projector: &{{Type}}Projector,
    event: &Event,
    message: String,
) -> ProjectionError {
    ProjectionError::handle_failed(
        projector.name(),
        &event.event_type,
        event.event_id.to_string(),
        message,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arc_core::event::NewEvent;

    #[test]
    fn a_name_that_is_gone_is_shown_as_such() {
        let name = |name: serde_json::Value| {
            payload_name(&Event::new(NewEvent {
                aggregate_type: "{{Type}}",
                aggregate_id: "resource-1",
                sequence: 1,
                event_type: CREATED,
                payload: json!({ "name": name }),
            }))
        };
        assert_eq!(name(json!("First")).unwrap(), "First");
        let erased = json!({ "$arc_personal": "erased" });
        assert_eq!(name(erased).unwrap(), "[erased]");
        let missing = json!({ "$arc_personal": "missing" });
        assert_eq!(name(missing).unwrap(), "[missing]");
        assert!(name(json!(null)).is_err());
    }

    #[test]
    fn handles_every_generated_event() {
        assert_eq!(
            {{Type}}Projector.handles(),
            vec![
                CREATED.to_string(),
                RENAMED.to_string(),
                DELETED.to_string()
            ]
        );
    }
}
