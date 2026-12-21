//! Minimal Laravel for Rust app on arc-laravel: a customers table (CRUD) and an `Account`
//! aggregate (event sourcing) written in one transaction, an after-response listener, and a
//! JSON status route. Driven over HTTP by `scripts/test-arc-laravel-e2e.sh`.
pub mod domain;
pub mod http;
pub mod listeners;
pub mod models;

use arc_laravel::{ArcLaravelEventBus, ArcServiceProvider, LaravelEventStore};
use laravel::Application;
use laravel::container::Container;
use laravel::foundation::ApplicationBuilder;
use laravel::prelude::*;

use crate::domain::Account;
use crate::listeners::ArcDeliveries;

laravel::db::migrations!(fn migrations = "database/migrations");

fn routes(route: &mut Router) {
    route.post("/accounts/{id}", http::open);
    route.post("/accounts/{id}/deposit/{amount}", http::deposit);
    route.post("/e2e/dropped/{id}", http::dropped);
    route.get("/e2e/status", http::status);
    // Used by scripts/load-test-arc-laravel.sh.
    route.post("/accounts/{id}/deposit-tx/{amount}", http::deposit_tx);
    route.get("/accounts/{id}", http::show);
    route.get("/e2e/deliveries", http::deliveries);
    route.fallback(async || laravel::abort(404));
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_providers(|providers| {
            providers.add(ArcServiceProvider);
        })
        .with_services(|services| {
            services.instance(ArcDeliveries::default());
            services.singleton(async |app: Container| {
                let store = app.resolve::<LaravelEventStore>().await?;
                let bus = app.resolve::<ArcLaravelEventBus>().await?;
                Ok(arc_laravel::command_bus::<Account>(&store, &bus)?)
            });
        })
        .with_schedule(|schedule, _| {
            // A relay is not optional: events of requests that were dropped after their commit,
            // or that a crash interrupted, are delivered only by it.
            schedule.call(http::relay).every_five_seconds();
        })
        .with_routing(|routing, _| {
            routing.api(routes).health("/up");
        })
}
