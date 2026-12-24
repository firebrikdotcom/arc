use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;

use arc_core::command_bus::{CommandBus, CommandBusError, CommandContext};
use arc_core::event::Event as ArcEvent;
use arc_core::event_bus::{EventBus, EventBusResult, EventHandler};
use arc_core::event_store::{EventStore, EventStoreError};
use arc_laravel::{ArcLaravelEventBus, LaravelCommandBus, LaravelEventStore};
use async_trait::async_trait;
use laravel::container::Inject;
use laravel::model::create;
use laravel::prelude::*;
use serde_json::json;

use crate::domain::{Account, AccountCommand};
use crate::listeners::ArcDeliveries;
use crate::models::Customer;

/// The recommended mapping of expected domain outcomes to HTTP: an aggregate that rejects the
/// command is a 422 with its message, a lost optimistic-concurrency race is a 409 the client can
/// retry, and an event that is already stored is a 409 too. Anything else (a busy database that ran out of retries, a bug) stays a 500.
fn domain_error(error: laravel::Error) -> laravel::Error {
    match error.downcast_ref::<CommandBusError>() {
        Some(CommandBusError::HandleFailed { message, .. }) => {
            laravel::abort_with(422, message.clone())
        }
        Some(CommandBusError::AppendFailed {
            source: EventStoreError::ConcurrencyConflict { .. },
            ..
        }) => laravel::abort_with(409, "the account changed, try again"),
        Some(CommandBusError::AppendFailed {
            source: EventStoreError::DuplicateEvent { .. },
            ..
        }) => laravel::abort_with(409, "this request was already saved"),
        _ => error,
    }
}

/// `POST /api/accounts/{id}`: a customers row and an `Open` command commit or roll back
/// together. `arc_laravel::transaction` runs the whole closure again, in a new transaction, when
/// the database was busy (SQLite `BUSY`, PostgreSQL 40001/40P01/55P03), so it holds no side
/// effects other than database writes.
pub async fn open(
    commands: Inject<LaravelCommandBus<Account>>,
    Params(id): Params<String>,
) -> laravel::Result<String> {
    arc_laravel::transaction(async |_| {
        create!(Customer {
            account_id: &id,
            name: "api"
        })
        .await?;
        commands
            .dispatch(
                AccountCommand::Open { id: id.clone() },
                CommandContext::for_actor("api"),
            )
            .await?;
        Ok(format!("opened {id}"))
    })
    .await
    .map_err(domain_error)
}

/// `POST /api/accounts/{id}/deposit/{amount}`: an event-sourced deposit.
pub async fn deposit(
    commands: Inject<LaravelCommandBus<Account>>,
    Params((id, amount)): Params<(String, i64)>,
) -> laravel::Result<String> {
    commands
        .dispatch(
            AccountCommand::Deposit {
                id: id.clone(),
                amount,
            },
            CommandContext::for_actor("api"),
        )
        .await
        .map_err(|error| domain_error(error.into()))?;
    Ok(format!("deposited {amount} into {id}"))
}

/// A before-response bus that never returns: the request sits between its commit and its
/// delivery until it is dropped.
struct Stuck(Arc<Notify>);

#[async_trait]
impl EventBus for Stuck {
    async fn publish(&self, _: Vec<ArcEvent>) -> EventBusResult<()> {
        // Delivery starts after the commit: tell the route, then never return.
        self.0.notify_one();
        std::future::pending::<()>().await;
        Ok(())
    }

    async fn subscribe(&mut self, _: Box<dyn EventHandler>) -> EventBusResult<()> {
        Ok(())
    }
}

/// `POST /api/e2e/dropped/{id}`: opens an account and drops the request right after its commit,
/// as a client that disconnects or a timeout does. The event is committed and never delivered
/// by this process: only the scheduled relay (`relay`) delivers it.
pub async fn dropped(
    store: Inject<LaravelEventStore>,
    bus: Inject<ArcLaravelEventBus>,
    Params(id): Params<String>,
) -> laravel::Result<String> {
    let entered = Arc::new(Notify::new());
    let inner = CommandBus::<Account>::new(Box::new((*store).clone()), Box::new((*bus).clone()))
        .with_durable_publication()?
        .with_before_response(Box::new(Stuck(Arc::clone(&entered))));
    let commands = LaravelCommandBus::new(inner, (*store).clone()).with_event_bus(&bus);
    let open = commands.dispatch(
        AccountCommand::Open { id: id.clone() },
        CommandContext::for_actor("api"),
    );
    // Drop the request once its commit is done (the stuck bus is entered after it); the overall
    // timeout only turns a hang into an error.
    let dropped = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            result = open => result.map(|_| false).map_err(laravel::Error::from),
            () = entered.notified() => Ok(true),
        }
    })
    .await
    .map_err(|_| laravel::Error::msg("the request never reached its delivery"))??;
    Ok(format!("{id} dropped={dropped}"))
}

/// The scheduled relay (`schedule:work`, every 5 seconds): delivers the events nobody delivered,
/// those of dropped requests and crashes, and lets the publication cursor pass them. Without
/// it they wait forever.
pub async fn relay(
    store: Inject<LaravelEventStore>,
    bus: Inject<ArcLaravelEventBus>,
) -> laravel::Result<()> {
    let delivered =
        arc_core::publication::relay_pending_publications(&*store, &*bus, "Account", 100)
            .await
            .map_err(|error| laravel::Error::msg(error.to_string()))?;
    if delivered > 0 {
        store
            .flush_publication_cursor()
            .await
            .map_err(|error| laravel::Error::msg(error.to_string()))?;
        tracing::warn!(delivered, "relay delivered pending events");
    }
    Ok(())
}

/// `GET /api/e2e/status`: how many events the after-response listener has seen.
pub async fn status(deliveries: Inject<ArcDeliveries>) -> Json<serde_json::Value> {
    Json(json!({ "listener_seen": deliveries.len() }))
}

/// `POST /api/accounts/{id}/deposit-tx/{amount}`: a customers row (name `deposit:{amount}`) and a
/// `Deposit` command in one retried transaction, so the load test can check that model rows and
/// events commit or roll back together.
pub async fn deposit_tx(
    commands: Inject<LaravelCommandBus<Account>>,
    Params((id, amount)): Params<(String, i64)>,
) -> laravel::Result<String> {
    let name = format!("deposit:{amount}");
    arc_laravel::transaction(async |_| {
        create!(Customer {
            account_id: &id,
            name: &name
        })
        .await?;
        commands
            .dispatch(
                AccountCommand::Deposit {
                    id: id.clone(),
                    amount,
                },
                CommandContext::for_actor("api"),
            )
            .await?;
        Ok(format!("deposited {amount} into {id}"))
    })
    .await
    .map_err(domain_error)
}

/// `GET /api/accounts/{id}`: the stream's version read as a command would, from the latest
/// snapshot plus the events after it.
pub async fn show(
    store: Inject<LaravelEventStore>,
    Params(id): Params<String>,
) -> laravel::Result<Json<serde_json::Value>> {
    let err = |error: EventStoreError| laravel::Error::msg(error.to_string());
    let snapshot = store.load_snapshot_for("Account", &id).await.map_err(err)?;
    let from = snapshot.as_ref().map_or(0, |s| s.version);
    let tail = store
        .load_stream_from("Account", &id, from + 1)
        .await
        .map_err(err)?;
    let version = tail.last().map_or(from, |event| event.sequence);
    Ok(Json(
        json!({ "id": id, "snapshot_version": from, "version": version, "tail": tail.len() }),
    ))
}

/// `GET /api/e2e/deliveries`: every after-response delivery this process has seen, one per line.
pub async fn deliveries(deliveries: Inject<ArcDeliveries>) -> String {
    deliveries.lines()
}
