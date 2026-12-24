# Testing

## Android scaffold acceptance

The repository script generates a temporary Android app, creates two FFI
resources, and runs binding generation, Rust/JVM tests, APK build, and
dependency-isolation checks:

```bash
bash scripts/check-android-scaffold.sh
```

To include emulator instrumentation and the in-place reinstall persistence
check, select an emulator explicitly:

```bash
ARC_ANDROID_E2E=1 E2E_DEVICE=emulator-5580 bash scripts/check-android-scaffold.sh
```

The opt-in mode rejects physical device serials. Without the opt-in, emulator
instrumentation is reported as not run.

## Run project checks

```bash
make check
make test
npm run test:verification
```

The verification-script regressions exercise every required CI dependency's failure status and
real child-process startup, occupied ports, readiness deadlines, and instance identity. The CI
summary evaluates all declared dependency results, including coverage; skipped and cancelled jobs
fail the summary just like failed jobs.

## Test an endpoint

Actix can test handlers without opening a network port:

```rust
#[cfg(test)]
mod tests {
    use actix_web::{test, App};

    #[actix_web::test]
    async fn health_is_available() {
        let app = test::init_service(
            App::new().configure(crate::routes::config)
        )
        .await;

        let request = test::TestRequest::get()
            .uri("/health")
            .to_request();
        let response = test::call_service(&app, request).await;

        assert!(response.status().is_success());
    }
}
```

Place this at the bottom of `src/routes.rs` or under a dedicated test module.

## Test aggregate rules directly

Aggregate tests do not require a database:

```rust
use arc_core::aggregate::Aggregate;

#[actix_web::test]
async fn product_cannot_be_created_twice() {
    let mut product = ProductAggregate::default();
    let created = product
        .handle(ProductCommand::Create {
            id: "p1".into(),
            name: "Notebook".into(),
        })
        .await
        .unwrap();

    product.apply(&created[0]);

    let duplicate = product
        .handle(ProductCommand::Create {
            id: "p1".into(),
            name: "Notebook".into(),
        })
        .await;

    assert!(matches!(duplicate, Err(ProductError::AlreadyExists)));
}
```

## Reset the database between tests

Give each test its own database: a new SQLite file, or a new PostgreSQL schema that you drop at the
end. Dropping a table, a schema or a database always works.

A test that empties `events` with `DELETE` or `TRUNCATE` fails when
[`ARC_EVENTS_APPEND_ONLY`](append-only-events.md) is on, with `arc: events is append-only`. Never set it
to `true` for that database (it is off by default), or follow
[Change events on purpose](append-only-events.md#change-events-on-purpose).

To start again with an empty SQLite database, stop the app, delete the database file and run
`make setup`. This works with the setting on.

## Which level to test

Prefer testing business rules at the aggregate level, projector transformations separately, and only then the complete HTTP path.
