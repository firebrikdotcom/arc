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
use personal_scenarios::{bus, ctx, register, Backend, Customer, Published, Signing, VIEW};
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
