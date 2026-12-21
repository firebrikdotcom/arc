//! The documented wiring: a `CommandBus` singleton and an HTTP handler that writes a Laravel
//! model and dispatches an Arc command in one `db::transaction`.
#[macro_use]
mod common;

use arc_core::command_bus::CommandContext;
use arc_core::event_store::EventStore;
use arc_laravel::LaravelCommandBus;
use arc_laravel::{ArcLaravelEventBus, LaravelEventStore};
use common::*;
use laravel::container::{Container, Inject};
use laravel::db;
use laravel::model::create;
use laravel::routing::{Params, Router};
use laravel::testing::prelude::*;

/// `POST /api/accounts/{id}`: the handler from docs/laravel.md.
pub async fn open_account(
    commands: Inject<LaravelCommandBus<Account>>,
    Params(id): Params<String>,
) -> laravel::Result<String> {
    db::transaction(async |_| {
        create!(Widget { name: &id }).await?;
        commands
            .dispatch(
                AccountCommand::Open { id: id.clone() },
                CommandContext::for_actor("api"),
            )
            .await?;
        Ok(format!("opened {id}"))
    })
    .await
}

fn app(db: &TestDb) -> Application {
    db.configure()
        .with_services(|services| {
            services.singleton(async |app: Container| {
                let store = app.resolve::<LaravelEventStore>().await?;
                let bus = app.resolve::<ArcLaravelEventBus>().await?;
                Ok(arc_laravel::command_bus::<Account>(&store, &bus)?)
            });
        })
        .with_routing(|routing, _| {
            routing.api(|route: &mut Router| {
                route.post("/accounts/{id}", open_account);
            });
        })
        .create()
}

backend_tests! {
    #[tokio::test]
    async fn a_handler_commits_the_model_and_the_events_together() {
        let db = TestDb::new();
        let app = app(&db);
        migrate(&app).await;

        app.post("/api/accounts/acc-9")
            .await
            .assert_ok()
            .assert_see("opened acc-9");
        // Opening twice breaks the aggregate's rule, so the second widget rolls back too.
        app.post("/api/accounts/acc-9").await.assert_server_error();

        app.scope(async || {
            assert_eq!(count("widgets", "").await, 1);
            assert_eq!(count("events", "WHERE aggregate_id = 'acc-9'").await, 1);
            assert_eq!(count("event_publications", "").await, 0);
            // The delivered event is behind the cursor once acknowledgements are flushed.
            let store = app.resolve::<LaravelEventStore>().await;
            store.flush_publication_cursor().await.unwrap();
            assert_eq!(cursor("Account").await, Some(1));
            assert!(
                store
                    .pending_publications("Account", 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
        assert_eq!(
            app.resolve::<Records>().await.all(),
            ["laravel AccountOpened 1 (widgets 1)"]
        );
    }
}
