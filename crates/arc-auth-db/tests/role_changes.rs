//! Role changes and deactivations on SQLite and PostgreSQL: what is recorded, what is refused,
//! that a change and its history row are saved together, and that one administrator stays.
mod common;

use arc_auth_core::{
    AuthError, Identity, IdentityStore,
    RoleActor::{self, System},
    RoleChange,
};
use arc_auth_db::DbIdentityStore;
use common::execute;
use std::sync::{Arc, Barrier};

fn list(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}
fn by(user: &Identity) -> RoleActor {
    RoleActor::User(user.id.clone())
}
fn is_postgres(url: &str) -> bool {
    url.starts_with("postgres")
}

/// The tables as Arc 0.13 created them, with no `role_changes`.
fn install_0_13(url: &str) {
    if is_postgres(url) {
        execute(url, arc_auth_db::POSTGRES_IDENTITY_ROLES_MIGRATION);
        execute(url, arc_auth_db::POSTGRES_BROWSER_SESSIONS_MIGRATION);
    } else {
        execute(
            url,
            include_str!("../migrations/90000000000000_identity_roles/up.sql"),
        );
        execute(
            url,
            include_str!("../migrations/90000000000001_browser_sessions/up.sql"),
        );
    }
}
fn install_history(url: &str) {
    execute(
        url,
        if is_postgres(url) {
            arc_auth_db::POSTGRES_ROLE_CHANGES_MIGRATION
        } else {
            include_str!("../migrations/90000000000002_role_changes/up.sql")
        },
    );
}
fn remove_history(url: &str) {
    execute(
        url,
        match is_postgres(url) {
            true => include_str!("../migrations/postgres/90000000000002_role_changes/down.sql"),
            false => include_str!("../migrations/90000000000002_role_changes/down.sql"),
        },
    );
}

/// A store with the roles `admin`, `user`, `approver` and `auditor`, and the administrator Ada.
async fn start(url: &str) -> (DbIdentityStore, Identity) {
    install_0_13(url);
    install_history(url);
    execute(
        url,
        "INSERT INTO roles (id, name) VALUES ('r1', 'approver'), ('r2', 'auditor')",
    );
    let store = DbIdentityStore::new(url).with_block_own_role_change(false);
    let ada = add(&store, "Ada", &["admin"]).await;
    (store, ada)
}
async fn add(store: &DbIdentityStore, name: &str, roles: &[&str]) -> Identity {
    let email = format!("{name}@example.test");
    store
        .create_user(name, &email, "password", &list(roles))
        .await
        .unwrap()
}
async fn history(store: &DbIdentityStore, user: &Identity) -> Vec<RoleChange> {
    store.role_history(&user.id, 1000).await.unwrap()
}
async fn sign_in(store: &DbIdentityStore, user: &Identity) -> String {
    store
        .authenticate_browser(&user.email, "password", 600)
        .await
        .unwrap()
        .1
}
async fn signed_in(store: &DbIdentityStore, session: &str) -> bool {
    store.browser_identity(session).await.unwrap().is_some()
}
fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}
/// Oldest change first, each one starts from the roles the previous one left.
fn assert_unbroken(mut changes: Vec<RoleChange>, now: &Identity) {
    changes.reverse();
    let mut roles = Vec::new();
    for change in &changes {
        assert_eq!(change.old_roles, roles, "{changes:#?}");
        assert_ne!(change.old_roles, change.new_roles);
        roles.clone_from(&change.new_roles);
    }
    assert_eq!(roles, now.roles);
}

async fn a_change_records_who_whose_old_new_and_time(url: &str) {
    let (store, ada) = start(url).await;
    let bob = add(&store, "Bob", &["user"]).await;
    let before = now_us();
    let changed = store
        .set_roles(&bob.id, &list(&["user", " approver ", "user"]), &by(&ada))
        .await
        .unwrap();
    let after = now_us();
    assert_eq!(changed.roles, list(&["approver", "user"]));
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(changed));
    let changes = history(&store, &bob).await;
    assert_eq!(changes.len(), 2);
    let last = &changes[0];
    assert!((before..=after).contains(&last.changed_at_us));
    assert_eq!(
        *last,
        RoleChange {
            user_id: bob.id.clone(),
            changed_by: by(&ada),
            changed_by_name: Some("Ada".into()),
            old_roles: list(&["user"]),
            new_roles: list(&["approver", "user"]),
            changed_at_us: last.changed_at_us,
        }
    );
    store.set_roles(&bob.id, &[], &by(&ada)).await.unwrap();
    let changes = history(&store, &bob).await;
    assert_eq!(changes[0].old_roles, list(&["approver", "user"]));
    assert!(changes[0].new_roles.is_empty());
    assert_eq!(store.role_history(&bob.id, 1).await.unwrap(), changes[..1]);
    assert_eq!(history(&store, &ada).await.len(), 1);
}

async fn setup_code_is_the_system_and_an_admin_is_named(url: &str) {
    let (store, ada) = start(url).await;
    let first = &history(&store, &ada).await[0];
    assert_eq!(first.changed_by, System);
    assert_eq!(first.changed_by_name, None);
    assert!(first.old_roles.is_empty());
    assert_eq!(first.new_roles, list(&["admin"]));
    let bob = store
        .create_user_as("Bob", "bob@example.test", "pw", &list(&["user"]), &by(&ada))
        .await
        .unwrap();
    let changes = history(&store, &bob).await;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].changed_by, by(&ada));
    let carl = add(&store, "Carl", &[]).await;
    assert!(history(&store, &carl).await.is_empty());
}

async fn unknown_roles_are_all_named_and_nothing_changes(url: &str) {
    let (store, ada) = start(url).await;
    let bob = add(&store, "Bob", &["user"]).await;
    let session = sign_in(&store, &bob).await;
    let wanted = list(&["owner", "admin", "boss"]);
    let error = store
        .set_roles(&bob.id, &wanted, &by(&ada))
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "roles do not exist: boss, owner");
    assert!(matches!(error, AuthError::UnknownRoles(names) if names == ["boss", "owner"]));
    assert!(store
        .set_roles(&bob.id, &list(&[""]), &System)
        .await
        .is_err());
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(bob.clone()));
    assert_eq!(history(&store, &bob).await.len(), 1);
    assert!(signed_in(&store, &session).await);
    let users = store.list().await.unwrap();
    assert!(matches!(
        store
            .create_user("Dan", "dan@example.test", "pw", &wanted)
            .await,
        Err(AuthError::UnknownRoles(_))
    ));
    assert_eq!(store.list().await.unwrap(), users);
    assert!(matches!(
        store.set_roles("nobody", &list(&["user"]), &System).await,
        Err(AuthError::NotFound)
    ));
}

async fn the_change_and_its_history_row_are_saved_together(url: &str) {
    let (store, ada) = start(url).await;
    let bob = add(&store, "Bob", &["user"]).await;
    let session = sign_in(&store, &bob).await;
    // The session delete runs last: when it fails, the history row must go too.
    execute(url, "ALTER TABLE browser_sessions RENAME TO away");
    assert!(store
        .set_roles(&bob.id, &list(&["auditor"]), &by(&ada))
        .await
        .is_err());
    execute(url, "ALTER TABLE away RENAME TO browser_sessions");
    assert_eq!(history(&store, &bob).await.len(), 1);
    // The history row cannot be written: the roles must stay.
    execute(
        url,
        if is_postgres(url) {
            "ALTER TABLE role_changes ADD CONSTRAINT refuse CHECK (false) NOT VALID"
        } else {
            "CREATE TRIGGER refuse BEFORE INSERT ON role_changes BEGIN SELECT RAISE(ABORT, 'no'); END"
        },
    );
    assert!(store
        .set_roles(&bob.id, &list(&["auditor"]), &by(&ada))
        .await
        .is_err());
    assert!(store
        .create_user("Dan", "dan@example.test", "pw", &list(&["user"]))
        .await
        .is_err());
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(bob.clone()));
    assert_eq!(history(&store, &bob).await.len(), 1);
    assert!(signed_in(&store, &session).await);
    assert_eq!(store.list().await.unwrap().len(), 2);
}

async fn unchanged_roles_write_no_history_and_keep_sessions(url: &str) {
    let (store, ada) = start(url).await;
    // Sorted differently by a locale and by byte order.
    execute(
        url,
        "INSERT INTO roles (id, name) VALUES ('r3', 'Zeta'), ('r4', 'beta')",
    );
    let bob = add(&store, "Bob", &["beta", "Zeta"]).await;
    let session = sign_in(&store, &bob).await;
    store
        .set_roles(&bob.id, &list(&["beta", "Zeta"]), &by(&ada))
        .await
        .unwrap();
    assert_eq!(history(&store, &bob).await.len(), 1);
    assert!(signed_in(&store, &session).await);
}

async fn own_change_is_allowed_by_default_and_refused_when_blocked(url: &str) {
    let (store, ada) = start(url).await;
    let own = list(&["admin", "approver"]);
    store.set_roles(&ada.id, &own, &by(&ada)).await.unwrap();
    assert_eq!(history(&store, &ada).await.len(), 2);

    let store = store.with_block_own_role_change(true);
    let session = sign_in(&store, &ada).await;
    // Gaining a role, losing one, and naming one that does not exist.
    for roles in [&["admin", "auditor"][..], &["admin"], &[], &["boss"]] {
        let error = store
            .set_roles(&ada.id, &list(roles), &by(&ada))
            .await
            .unwrap_err();
        assert!(matches!(error, AuthError::OwnRoleChange), "{error}");
        assert_eq!(
            error.to_string(),
            "you cannot change your own roles; ask another administrator"
        );
    }
    assert_eq!(store.get(&ada.id).await.unwrap().unwrap().roles, own);
    assert_eq!(history(&store, &ada).await.len(), 2);
    assert!(signed_in(&store, &session).await);

    // Other people and setup code are never blocked, but the last administrator stays one.
    let bob = add(&store, "Bob", &["user"]).await;
    for actor in [by(&bob), System] {
        let error = store.set_roles(&ada.id, &[], &actor).await.unwrap_err();
        assert!(error.to_string().contains("final active administrator"));
    }
    assert_eq!(history(&store, &ada).await.len(), 2);
    let both = list(&["admin"]);
    store.set_roles(&bob.id, &both, &by(&ada)).await.unwrap();
    store.set_roles(&ada.id, &[], &by(&bob)).await.unwrap();
    store.set_roles(&ada.id, &own, &System).await.unwrap();
}

async fn a_0_13_database_gets_the_table_without_losing_data(url: &str) {
    install_0_13(url);
    execute(
        url,
        "INSERT INTO users (id,name,email,password_hash,active,created_at,updated_at) VALUES ('u1','Old','old@example.test','x',1,1,1), ('u2','Two','two@example.test','x',1,1,1);
         INSERT INTO user_roles (user_id,role_id) VALUES ('u1','admin'), ('u2','user');
         INSERT INTO browser_sessions (id,user_id,expires_at) VALUES ('s1','u2',9000000000000000)",
    );
    let store = DbIdentityStore::new(url).with_block_own_role_change(false);
    let users = store.list().await.unwrap();
    // Before setup runs again: reading works, changing roles fails and says what to do.
    let refused = [
        store
            .set_roles("u2", &list(&["admin"]), &System)
            .await
            .err(),
        store
            .create_user("New", "new@example.test", "pw", &list(&["user"]))
            .await
            .err(),
        store.role_history("u2", 10).await.err(),
    ];
    for error in refused {
        let error = error.unwrap().to_string();
        assert!(error.contains("run `make setup`"), "{error}");
    }
    assert_eq!(store.list().await.unwrap(), users);

    // Setup needs no administrator here, so it reads no environment beyond the driver.
    for _ in 0..2 {
        use arc_web::ArcPlugin;
        arc_auth_db::DbIdentityPlugin::new(url)
            .setup(&common::context(url))
            .await
            .unwrap();
        assert_eq!(store.list().await.unwrap(), users);
        assert!(signed_in(&store, "s1").await);
    }
    store
        .set_roles("u2", &list(&["admin"]), &System)
        .await
        .unwrap();
    let changes = store.role_history("u2", 10).await.unwrap();
    assert_eq!(changes[0].old_roles, list(&["user"]));
    install_history(url);
    assert_eq!(store.role_history("u2", 10).await.unwrap(), changes);

    // The down migration removes the history and nothing else.
    let users = store.list().await.unwrap();
    remove_history(url);
    assert_eq!(store.list().await.unwrap(), users);
    install_history(url);
    assert!(store.role_history("u2", 10).await.unwrap().is_empty());
}

async fn history_outlives_deleted_users_and_roles(url: &str) {
    let (store, ada) = start(url).await;
    let bob = add(&store, "Bob", &["approver"]).await;
    let carl = add(&store, "Carl", &["admin"]).await;
    store
        .set_roles(&bob.id, &list(&["auditor"]), &by(&carl))
        .await
        .unwrap();
    execute(
        url,
        &format!(
            "DELETE FROM users WHERE id IN ('{}','{}'); DELETE FROM roles WHERE name='approver'",
            bob.id, carl.id
        ),
    );
    assert_eq!(store.list().await.unwrap(), [ada]);
    let changes = history(&store, &bob).await;
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].changed_by, by(&carl));
    assert_eq!(changes[0].changed_by_name, None);
    assert_eq!(changes[0].old_roles, list(&["approver"]));
}

/// Run `f(0)` and `f(1)` at the same time on two threads.
fn at_the_same_time<T: Send + 'static, Fut: std::future::Future<Output = T>>(
    f: impl Fn(usize) -> Fut + Send + Sync + 'static,
) -> Vec<T> {
    let (f, barrier) = (Arc::new(f), Arc::new(Barrier::new(2)));
    let runs: Vec<_> = (0..2)
        .map(|n| {
            let (f, barrier) = (f.clone(), barrier.clone());
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                barrier.wait();
                runtime.block_on(f(n))
            })
        })
        .collect();
    runs.into_iter().map(|run| run.join().unwrap()).collect()
}

async fn simultaneous_changes_leave_an_unbroken_history(url: &str) {
    let (store, ada) = start(url).await;
    let eve = add(&store, "Eve", &["admin"]).await;
    let bob = add(&store, "Bob", &[]).await;
    let (shared, id) = (store.clone(), bob.id.clone());
    let actors = [by(&ada), by(&eve)];
    let sets = [
        [list(&["approver"]), list(&["approver", "user"])],
        [list(&["auditor"]), list(&[])],
    ];
    at_the_same_time(move |n| {
        let (store, id, actor, sets) = (
            shared.clone(),
            id.clone(),
            actors[n].clone(),
            sets[n].clone(),
        );
        async move {
            for round in 0..20 {
                store
                    .set_roles(&id, &sets[round % 2], &actor)
                    .await
                    .unwrap();
            }
        }
    });
    let changes = history(&store, &bob).await;
    assert!(changes.iter().any(|change| change.changed_by == by(&ada)));
    assert!(changes.iter().any(|change| change.changed_by == by(&eve)));
    let bob = store.get(&bob.id).await.unwrap().unwrap();
    assert_unbroken(changes, &bob);
}

async fn two_admins_demoting_each_other_leave_one(url: &str) {
    let (store, ada) = start(url).await;
    let eve = add(&store, "Eve", &["admin"]).await;
    for _ in 0..10 {
        let (shared, pair) = (store.clone(), [ada.clone(), eve.clone()]);
        let results = at_the_same_time(move |n| {
            let (store, actor, target) = (shared.clone(), by(&pair[n]), pair[1 - n].id.clone());
            async move { store.set_roles(&target, &[], &actor).await.is_ok() }
        });
        assert_eq!(results.iter().filter(|ok| **ok).count(), 1);
        for user in [&ada, &eve] {
            store
                .set_roles(&user.id, &list(&["admin"]), &System)
                .await
                .unwrap();
        }
    }
    assert_unbroken(history(&store, &ada).await, &ada);
}

async fn active_admins(store: &DbIdentityStore) -> usize {
    let users = store.list().await.unwrap();
    let admin = |user: &&Identity| user.active && user.roles.iter().any(|role| role == "admin");
    users.iter().filter(admin).count()
}

/// Two administrators act on each other at the same moment. `deactivate[n]` says whether the
/// n-th of them deactivates the other or takes away the `admin` role.
async fn one_admin_stays(url: &str, deactivate: [bool; 2]) {
    let (store, ada) = start(url).await;
    let eve = add(&store, "Eve", &["admin"]).await;
    for round in 0..20 {
        let (shared, pair) = (store.clone(), [ada.clone(), eve.clone()]);
        let refused: Vec<_> = at_the_same_time(move |n| {
            let (store, actor, target) = (shared.clone(), by(&pair[n]), pair[1 - n].id.clone());
            async move {
                if deactivate[n] {
                    store.set_active(&target, false).await
                } else {
                    store.set_roles(&target, &[], &actor).await
                }
            }
        })
        .into_iter()
        .filter_map(Result::err)
        .map(|error| error.to_string())
        .collect();
        assert_eq!(active_admins(&store).await, 1, "round {round}");
        assert_eq!(refused.len(), 1, "round {round}: {refused:?}");
        assert!(
            refused[0].contains("final active administrator"),
            "{refused:?}"
        );
        for user in [&ada, &eve] {
            store.set_active(&user.id, true).await.unwrap();
            store
                .set_roles(&user.id, &list(&["admin"]), &System)
                .await
                .unwrap();
        }
    }
}
async fn two_admins_deactivating_each_other_leave_one(url: &str) {
    one_admin_stays(url, [true, true]).await;
}
async fn a_deactivation_and_a_demotion_at_once_leave_one_admin(url: &str) {
    one_admin_stays(url, [true, false]).await;
}

async fn a_deactivation_and_its_session_delete_are_saved_together(url: &str) {
    let (store, ada) = start(url).await;
    let bob = add(&store, "Bob", &["user"]).await;
    let session = sign_in(&store, &bob).await;
    execute(url, "ALTER TABLE browser_sessions RENAME TO away");
    assert!(store.set_active(&bob.id, false).await.is_err());
    execute(url, "ALTER TABLE away RENAME TO browser_sessions");
    assert_eq!(store.get(&bob.id).await.unwrap(), Some(bob.clone()));
    assert!(signed_in(&store, &session).await);
    assert!(!store.set_active(&bob.id, false).await.unwrap().active);
    assert!(store.set_active(&bob.id, true).await.unwrap().active);
    assert!(!signed_in(&store, &session).await);
    let error = store.set_active(&ada.id, false).await.unwrap_err();
    assert!(error.to_string().contains("final active administrator"));
    for active in [true, false] {
        assert!(matches!(
            store.set_active("nobody", active).await,
            Err(AuthError::NotFound)
        ));
    }
}

on_both_databases!(
    a_change_records_who_whose_old_new_and_time,
    setup_code_is_the_system_and_an_admin_is_named,
    unknown_roles_are_all_named_and_nothing_changes,
    the_change_and_its_history_row_are_saved_together,
    unchanged_roles_write_no_history_and_keep_sessions,
    own_change_is_allowed_by_default_and_refused_when_blocked,
    a_0_13_database_gets_the_table_without_losing_data,
    history_outlives_deleted_users_and_roles,
    simultaneous_changes_leave_an_unbroken_history,
    two_admins_demoting_each_other_leave_one,
    two_admins_deactivating_each_other_leave_one,
    a_deactivation_and_a_demotion_at_once_leave_one_admin,
    a_deactivation_and_its_session_delete_are_saved_together,
);

/// A server whose default isolation level would hide what the other change committed.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_history_is_unbroken_under_a_stricter_default_isolation() {
    if let Some(schema) = common::pg::Schema::create("stricter_default_isolation") {
        let url = format!(
            "{}%20-cdefault_transaction_isolation%3Drepeatable%5C%20read",
            schema.url
        );
        simultaneous_changes_leave_an_unbroken_history(&url).await;
    }
}
