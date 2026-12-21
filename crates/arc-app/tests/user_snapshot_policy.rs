use arc::domain::user::aggregate::UserAggregate;
use arc::domain::user::commands::UserCommand;
use arc::helpers::config::DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS;
use arc_core::command_bus::{CommandBus, CommandContext, SnapshotPolicy};
use arc_core::event_bus::InProcessEventBus;
use arc_core::event_store::InMemoryEventStore;

#[tokio::test]
async fn user_command_bus_snapshots_every_five_events_by_default() {
    assert_eq!(DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS, 5);
    assert_eq!(
        SnapshotPolicy::default(),
        SnapshotPolicy::EveryNEvents(DEFAULT_USER_SNAPSHOT_INTERVAL_EVENTS)
    );
    let bus = CommandBus::<UserAggregate>::new(
        Box::new(InMemoryEventStore::new()),
        Box::new(InProcessEventBus::new()),
    );

    let id = "user-snapshot-default";
    bus.dispatch(
        UserCommand::RegisterUser {
            id: id.to_string(),
            name: "Initial".to_string(),
            email: "initial@example.com".to_string(),
            password_hash: "hash".to_string(),
        },
        CommandContext::for_actor("test"),
    )
    .await
    .unwrap();

    for index in 2..=5 {
        assert!(
            bus.event_store().load_snapshot(id).await.unwrap().is_none(),
            "no snapshot before five events"
        );
        bus.dispatch(
            UserCommand::UpdateProfile {
                id: id.to_string(),
                name: format!("Name {index}"),
            },
            CommandContext::for_actor("test"),
        )
        .await
        .unwrap();
    }

    let snapshot = bus
        .event_store()
        .load_snapshot(id)
        .await
        .unwrap()
        .expect("snapshot after five events");
    assert_eq!(snapshot.aggregate_type, "User");
    assert_eq!(snapshot.version, 5);
    assert_eq!(snapshot.state["revision"], 1);
    assert_eq!(snapshot.state["state"]["name"], "Name 5");
    assert_eq!(snapshot.state["state"]["exists"], true);
    assert_eq!(snapshot.state["state"]["deleted"], false);
}
