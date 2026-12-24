//! ADR 0008 acceptance scenarios on a live Postgres (`ARC_POSTGRES_TEST_DATABASE_URL`); they skip
//! when it is not set.
#[macro_use]
#[path = "../../arc-core/tests/support/personal_scenarios.rs"]
mod personal_scenarios;

use arc_core::event_store::{EventStore, EventStoreError, EventStoreResult};
use arc_core::personal::PersonalLookup;
use arc_core::read_model_store::ReadModelStore;
use arc_es_postgres::{PostgresEventStore, PostgresReadModelStore, WriteGuard};
use async_trait::async_trait;
use personal_scenarios::{
    bus, ctx, engine, note, register, Backend, Customer, Customers, Published, Signing, VIEW,
};
use sqlx_core::{query_scalar::query_scalar, raw_sql::raw_sql, sql_str::AssertSqlSafe};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// A schema of its own, dropped at the end.
struct Pg {
    url: String,
    schema: String,
    base: String,
    admin: PostgresEventStore,
}

impl Drop for Pg {
    fn drop(&mut self) {
        let (base, schema) = (self.base.clone(), self.schema.clone());
        // Its own runtime: the test's cannot block here.
        let _ = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let admin = PostgresEventStore::new(&base).await.unwrap();
                let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                let _ = raw_sql(AssertSqlSafe(sql)).execute(admin.pool()).await;
            });
        })
        .join();
    }
}

impl Pg {
    async fn texts(&self, sql: String) -> Vec<String> {
        query_scalar(AssertSqlSafe(sql))
            .fetch_all(self.admin.pool())
            .await
            .unwrap()
    }
}

impl Backend for Pg {
    type Events = PostgresEventStore;
    const SQL: bool = true;

    async fn new() -> Option<Self> {
        let base = std::env::var("ARC_POSTGRES_TEST_DATABASE_URL").ok()?;
        let schema = format!("arc_personal_{}", Uuid::new_v4().simple());
        let setup = PostgresEventStore::new(&base).await.unwrap();
        raw_sql(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(setup.pool())
            .await
            .unwrap();
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
        let admin = PostgresEventStore::new(&url).await.unwrap();
        admin.initialize_schema().await.unwrap();
        PostgresReadModelStore::new(&url)
            .await
            .unwrap()
            .initialize_schema()
            .await
            .unwrap();
        let db = Self {
            url,
            schema,
            base,
            admin,
        };
        db.exec(&format!(
            "CREATE TABLE {VIEW} (id TEXT PRIMARY KEY, version BIGINT NOT NULL, data JSONB NOT NULL)"
        ))
        .await;
        Some(db)
    }
    async fn store(&self, forgettable: bool, signing: Signing) -> PostgresEventStore {
        let store = match signing {
            Signing::None => PostgresEventStore::new(&self.url).await.unwrap(),
            _ => PostgresEventStore::new_with_integrity_key(&self.url, vec![7; 32], "test")
                .await
                .unwrap()
                .with_actor_signing(signing == Signing::V2)
                .unwrap(),
        };
        // With the trigger, an erasure must not touch `events`.
        let store = store
            .with_publication_grace(Duration::ZERO)
            .with_append_only(true)
            .with_forgettable_payloads(forgettable);
        store.initialize_schema().await.unwrap();
        store
    }
    async fn read_models(&self) -> Arc<dyn ReadModelStore> {
        Arc::new(PostgresReadModelStore::new(&self.url).await.unwrap())
    }
    async fn tables(&self) -> Vec<String> {
        self.texts(format!(
            "SELECT tablename::text FROM pg_tables WHERE schemaname = '{}' ORDER BY 1",
            self.schema
        ))
        .await
    }
    async fn dump(&self, table: &str) -> String {
        self.texts(format!(
            "SELECT concat_ws('|', VARIADIC ARRAY(SELECT value FROM json_each_text(row_to_json(t)))) \
             FROM {table} t"
        ))
        .await
        .join("\n")
    }
    async fn exec(&self, sql: &str) {
        let sql = if sql.starts_with("UPDATE events") {
            format!(
                "BEGIN; ALTER TABLE events DISABLE TRIGGER arc_events_append_only; {sql}; \
                 ALTER TABLE events ENABLE TRIGGER arc_events_append_only; COMMIT;"
            )
        } else {
            sql.to_string()
        };
        raw_sql(AssertSqlSafe(sql))
            .execute(self.admin.pool())
            .await
            .unwrap();
    }
}

all_personal_tests!(Pg);
sql_personal_tests!(Pg);

/// `ANALYZE` copies samples of a column to where they outlive an erasure. The personal table has no
/// such copy, and the commands of the guide remove those of a read model.
#[tokio::test]
async fn an_erased_person_is_not_in_the_planner_statistics() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = db.store(true, Signing::None).await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let engine = engine(store.clone(), db.read_models().await, Customers::default());
    for n in 0..60 {
        let command = register(&format!("c{n}"), &format!("person-{n}"), "Zyxgard");
        customers.dispatch(command, ctx()).await.unwrap();
    }
    engine.rebuild_all().await.unwrap();
    let statistics = async |value: &str| {
        db.texts(format!(
            "SELECT DISTINCT tablename::text FROM pg_stats WHERE schemaname = '{}' AND \
             concat(most_common_vals, histogram_bounds) LIKE '%{value}%' ORDER BY 1",
            db.schema
        ))
        .await
    };
    db.exec(&format!("ANALYZE event_personal_data; ANALYZE {VIEW}"))
        .await;
    assert_eq!(statistics("Zyxgard").await, [VIEW]);
    // The person's id is in the events of this aggregate, but nowhere else.
    assert!(statistics("person-").await.is_empty());

    for n in 0..60 {
        let erased = store.erase_subject(&format!("person-{n}")).await.unwrap();
        assert_eq!(erased.events, 1);
    }
    engine.rebuild_all().await.unwrap();
    let guide = include_str!("../../../docs/forgettable-payloads.md");
    let commands: Vec<String> = guide
        .lines()
        .map(|line| line.trim().replace("customers_view", VIEW))
        .filter(|line| line.starts_with("VACUUM (") || line.starts_with("ALTER TABLE customers"))
        .collect();
    let [vacuum_personal, vacuum_view, empty_view] = &commands[..] else {
        panic!("{commands:?}")
    };
    db.exec(vacuum_personal).await;
    assert_eq!(statistics("Zyxgard").await, [VIEW], "only read again");
    db.exec(vacuum_view).await;
    assert!(statistics("Zyxgard").await.is_empty());
    // A table without rows keeps the statistics that it has.
    let samples = "INSERT INTO customers SELECT 'x' || n, 1, '{\"name\": \"Zyxgard\"}' \
                   FROM generate_series(1, 9) n";
    db.exec(&format!(
        "DELETE FROM {VIEW}; {samples}; ANALYZE {VIEW}; DELETE FROM {VIEW}"
    ))
    .await;
    db.exec(vacuum_view).await;
    assert_eq!(statistics("Zyxgard").await, [VIEW]);
    db.exec(empty_view).await;
    assert!(statistics("Zyxgard").await.is_empty());
}

/// When the person's id of a row was changed by hand, `erase_subject` does not find it. The guide has
/// the SQL for that.
#[tokio::test]
async fn a_row_with_a_changed_person_can_be_erased_by_its_event() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = db.store(true, Signing::None).await;
    let events = bus::<Customer>(store.clone(), &Published::default())
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    db.exec("UPDATE event_personal_data SET subject_id = 'other'")
        .await;
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 0);
    let guide = include_str!("../../../docs/forgettable-payloads.md");
    let sql = guide.split("erase it by the event's id:").nth(1).unwrap();
    let sql = sql.split("```").nth(1).unwrap().trim_start_matches("sql");
    db.exec(&sql.replace("EVENT-ID", &events[0].event_id.to_string()))
        .await;
    assert_eq!(lookup(&store, "c1").await, PersonalLookup::Erased);
    assert_eq!(db.dump("event_personal_data").await, "");
}

/// Every start runs `initialize_schema`: it must not wait for a lock on tables that are complete.
#[tokio::test]
async fn a_start_takes_no_lock_on_complete_tables() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = db.store(true, Signing::None).await;
    let mut other = db.admin.pool().begin().await.unwrap();
    // What an autovacuum holds. `ALTER TABLE ... SET STATISTICS` waits for it.
    let lock = "LOCK TABLE event_personal_data IN SHARE UPDATE EXCLUSIVE MODE";
    raw_sql(lock).execute(&mut *other).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), store.initialize_schema())
        .await
        .expect("waits for a lock")
        .unwrap();
    other.rollback().await.unwrap();
}

/// PostgreSQL repeats a value of a row that it refuses, and checkpointed projections write their
/// rows only when they commit.
#[tokio::test]
async fn a_row_that_the_database_refuses_does_not_leak() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = db.store(true, Signing::None).await;
    let engine = engine(store.clone(), db.read_models().await, Customers::default());
    engine.sync_all().await.unwrap();
    db.exec(&format!(
        "ALTER TABLE {VIEW} ADD COLUMN n INT GENERATED ALWAYS AS ((data->>'name')::int) STORED"
    ))
    .await;
    let customers = bus::<Customer>(store.clone(), &Published::default());
    let mut events = Vec::new();
    for command in [register("c1", "p1", "Zyxgard"), note("c1", "p1", "called")] {
        events.extend(customers.dispatch(command, ctx()).await.unwrap());
    }
    let mut errors = vec![engine.process(&events[0]).await.unwrap_err().to_string()];
    // The value is in an event that was missed, not in the delivered one.
    let delivered = engine.process_external_delivery(&events[1]).await;
    errors.push(delivered.unwrap_err().to_string());
    for report in [engine.sync_all().await, engine.catch_up_all().await] {
        errors.push(report.unwrap().failures[0].error.clone());
    }
    errors.push(engine.rebuild_all().await.unwrap_err().to_string());
    for error in errors {
        assert!(
            !error.contains("Zyxgard") && error.contains("left out"),
            "{error}"
        );
    }
}

/// Erasing needs `DELETE` on the personal rows and nothing on `events`; without it, it fails, says
/// so and erases nothing.
#[tokio::test]
async fn erasing_needs_the_delete_right() {
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let owner = db.store(true, Signing::None).await;
    bus::<Customer>(owner.clone(), &Published::default())
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    let (role, schema) = (format!("role_{}", Uuid::new_v4().simple()), &db.schema);
    db.exec(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'test'; GRANT USAGE ON SCHEMA {schema} TO {role}; \
         GRANT SELECT, INSERT ON event_personal_data, event_personal_erasures TO {role};"
    ))
    .await;
    let (_, address) = db.url.split_once('@').unwrap();
    let limited = PostgresEventStore::new(&format!("postgres://{role}:test@{address}"))
        .await
        .unwrap();
    let refused = limited.erase_subject("p1").await;
    let id = owner.stream_all(0).await.unwrap()[0].event_id;
    let before = owner.personal_data(&[id]).await.unwrap();
    db.exec(&format!("GRANT DELETE ON event_personal_data TO {role};"))
        .await;
    let erased = limited.erase_subject("p1").await;
    limited.pool().close().await;
    db.exec(&format!("DROP OWNED BY {role}; DROP ROLE {role};"))
        .await;

    let error = refused.unwrap_err().to_string();
    assert!(
        error.contains("DELETE on event_personal_data") && !error.contains("p1"),
        "{error}"
    );
    assert!(matches!(before[0], PersonalLookup::Stored(_)));
    assert_eq!(erased.unwrap().events, 1);
}

/// An erasure is a write transaction like the others: the write guard can refuse it.
#[tokio::test]
async fn the_write_guard_covers_an_erasure() {
    struct ReadOnly;
    #[async_trait]
    impl WriteGuard for ReadOnly {
        async fn check(&self, _: &mut sqlx_postgres::PgConnection) -> EventStoreResult<()> {
            Err(EventStoreError::other("read only"))
        }
    }
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let store = db.store(true, Signing::None).await;
    bus::<Customer>(store.clone(), &Published::default())
        .dispatch(register("c1", "p1", "Ada"), ctx())
        .await
        .unwrap();
    let guarded = store.clone().with_write_guard(Arc::new(ReadOnly));
    let error = guarded.erase_subject("p1").await.unwrap_err().to_string();
    assert!(error.contains("read only"), "{error}");
    assert_eq!(store.erase_subject("p1").await.unwrap().events, 1);
}

/// The roles of the two guides, with their own SQL: the servers' role does not own `events`, and
/// owns the personal tables, or leaves erasing to a third role.
#[tokio::test]
async fn the_documented_roles_work() {
    let sql_blocks = |guide: &str, heading: &str| -> Vec<String> {
        let section = guide.split(heading).nth(1).unwrap();
        let section = section.split("\n## ").next().unwrap();
        let blocks = section.split("```sql").skip(1);
        blocks
            .map(|block| block.split("```").next().unwrap().to_string())
            .collect()
    };
    let append_only = include_str!("../../../docs/append-only-events.md");
    let guide = include_str!("../../../docs/forgettable-payloads.md");
    let two_roles = sql_blocks(append_only, "\n## A role that does not own");
    let third_role = sql_blocks(guide, "\n### Database rights (PostgreSQL)").remove(0);
    let Some(db) = Pg::new().await else {
        eprintln!("skipped: no live database configured");
        return;
    };
    let id = Uuid::new_v4().simple().to_string();
    let role = |name: &str| format!("arc_{name}_{id}");
    let adapt = |sql: &str| {
        ["owner", "app", "privacy"]
            .iter()
            .fold(sql.replace("public", &db.schema), |sql, name| {
                sql.replace(&format!("arc_{name}"), &role(name))
            })
    };
    let connect = async |name: &str| {
        let url = format!("{}%20-crole%3D{}", db.url, role(name));
        let store = PostgresEventStore::new(&url).await.unwrap();
        store.with_append_only(true).with_forgettable_payloads(true)
    };
    // The owner's tables, handed over; `Pg::new` made some of them as the admin.
    db.exec(&format!("CREATE ROLE {} LOGIN", role("owner")))
        .await;
    db.exec(&adapt(&two_roles[0])).await;
    for table in db.tables().await {
        db.exec(&format!("ALTER TABLE {table} OWNER TO {}", role("owner")))
            .await;
    }
    let owner = connect("owner").await;
    owner.initialize_schema().await.unwrap();
    raw_sql(AssertSqlSafe(adapt(&two_roles[1])))
        .execute(owner.pool())
        .await
        .unwrap();

    let app = connect("app").await;
    app.initialize_schema().await.unwrap();
    let customers = bus::<Customer>(app.clone(), &Published::default());
    let save = async |id: &str| {
        customers
            .dispatch(register(id, "p1", "Ada"), ctx())
            .await
            .unwrap();
        lookup(&app, id).await
    };
    assert!(matches!(save("c1").await, PersonalLookup::Stored(_)));
    assert_eq!(app.erase_subject("p1").await.unwrap().events, 1);
    // Turned on later: the app's role creates the tables.
    db.exec("DROP TABLE event_personal_data, event_personal_erasures")
        .await;
    app.initialize_schema().await.unwrap();
    assert!(matches!(save("c2").await, PersonalLookup::Stored(_)));

    db.exec(&adapt(&third_role)).await;
    app.initialize_schema().await.unwrap();
    assert!(matches!(save("c3").await, PersonalLookup::Stored(_)));
    let refused = app.erase_subject("p1").await.unwrap_err().to_string();
    assert!(
        refused.contains("DELETE on event_personal_data"),
        "{refused}"
    );
    let privacy = connect("privacy").await;
    assert_eq!(privacy.erase_subject("p1").await.unwrap().events, 2);
    assert!(privacy.stream_all(0).await.is_err(), "no right on events");
    assert_eq!(lookup(&app, "c3").await, PersonalLookup::Erased);

    for store in [&owner, &app, &privacy] {
        store.pool().close().await;
    }
    let roles = ["app", "privacy", "owner"].map(role).join(", ");
    db.exec(&format!("DROP OWNED BY {roles}; DROP ROLE {roles}"))
        .await;
}

async fn lookup(store: &PostgresEventStore, id: &str) -> PersonalLookup {
    let events = store.load_stream("Customer", id).await.unwrap();
    let ids = [events[0].event_id];
    store.personal_data(&ids).await.unwrap().remove(0)
}
