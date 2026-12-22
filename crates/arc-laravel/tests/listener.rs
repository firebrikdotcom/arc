//! A `#[listener]` on `ArcEventDispatched`, discovered the way a Laravel app's listeners are.
#[macro_use]
mod common;

use arc_core::command_bus::CommandContext;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{ArcEventDispatched, ArcLaravelEventBus, LaravelEventStore, command_bus};
use common::*;
use laravel::container::Inject;
use laravel::db;
use laravel::event::{Event, listener};

#[listener]
pub async fn on_arc_event(event: Event<ArcEventDispatched>, records: Inject<Records>) {
    records.push(format!("discovered {}", event.event.event_type));
}

backend_tests! {
    #[tokio::test]
    async fn discovered_listeners_receive_committed_arc_events() {
        let db = TestDb::new();
        let app = db
            .configure()
            .with_events(|events, _| {
                events.discover(env!("CARGO_CRATE_NAME"));
            })
            .create();
        migrate(&app).await;
        let store = app.resolve::<LaravelEventStore>().await;
        let bus = app.resolve::<ArcLaravelEventBus>().await;
        let commands: LaravelCommandBus<Account> = command_bus(&store, &bus).unwrap();
        let records = app.resolve::<Records>().await;

        app.scope(async || {
            db::transaction(async |_| {
                create_widget("w").await?;
                commands
                    .dispatch(
                        AccountCommand::Open { id: "l".into() },
                        CommandContext::for_actor("t"),
                    )
                    .await?;
                assert!(records.all().is_empty());
                Ok(())
            })
            .await
            .unwrap();
        })
        .await;

        // `ArcEventDispatched` listeners run after the command returned.
        arc_laravel::wait_for_deliveries().await;
        let all = records.all();
        assert!(
            all.contains(&"discovered AccountOpened".to_owned()),
            "{all:?}"
        );
        assert!(
            all.contains(&"laravel AccountOpened 1 (widgets 1)".to_owned()),
            "{all:?}"
        );
    }
}
