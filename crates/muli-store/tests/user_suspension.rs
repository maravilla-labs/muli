// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Suspension of tenant users in the stores: persisted, per tenant, and
//! visible to the checks authentication paths use.

use muli_core::traits::UserStore;
use muli_core::user::{TenantUser, is_named_user_suspended, is_suspended};
use muli_store::memory::MemoryUserStore;
use muli_store::sqlite::{SqliteStoreFactory, SqliteUserStore};

fn user(tenant: &str, handle: &str) -> TenantUser {
    TenantUser::new(
        tenant.into(),
        handle.into(),
        format!("ext-{handle}"),
        format!("{handle}@example.com"),
    )
}

async fn exercise(store: &dyn UserStore) {
    let mut alice = user("acme-t", "alice");
    let bob = user("acme-t", "bob");
    // The same handle in another tenant is another person.
    let other_alice = user("other-t", "alice");
    for u in [&alice, &bob, &other_alice] {
        store.create_user(u).await.unwrap();
    }

    assert!(!is_suspended(store, "acme-t", &alice.id).await);
    alice.suspend("abuse");
    store.update_user(&alice).await.unwrap();

    // Persisted, with its time and reason.
    let stored = store
        .get_user_in_tenant("acme-t", &alice.id)
        .await
        .unwrap()
        .unwrap();
    assert!(stored.suspended && stored.suspended_at.is_some());
    assert_eq!(stored.suspended_reason, "abuse");

    assert!(is_suspended(store, "acme-t", &alice.id).await);
    // Per tenant: asked under another tenant, the user is simply unknown.
    assert!(!is_suspended(store, "other-t", &alice.id).await);
    assert!(
        store
            .get_user_in_tenant("other-t", &alice.id)
            .await
            .unwrap()
            .is_none()
    );
    // Another user of the tenant, another tenant's namesake, and unknown ids.
    assert!(!is_suspended(store, "acme-t", &bob.id).await);
    assert!(!is_suspended(store, "other-t", &other_alice.id).await);
    assert!(!is_suspended(store, "acme-t", "no-such-user").await);

    // Named by id, handle or external id.
    for who in [alice.id.as_str(), "alice", "ext-alice"] {
        assert!(is_named_user_suspended(store, "acme-t", who).await, "{who}");
        assert!(
            !is_named_user_suspended(store, "other-t", who).await,
            "{who}"
        );
    }
    assert!(!is_named_user_suspended(store, "acme-t", "bob").await);
    assert!(!is_named_user_suspended(store, "acme-t", "").await);

    // Resuming restores it.
    alice.resume();
    store.update_user(&alice).await.unwrap();
    assert!(!is_suspended(store, "acme-t", &alice.id).await);
    assert!(!is_named_user_suspended(store, "acme-t", "alice").await);

    // Updating a user that does not exist is an error, not an insert.
    assert!(store.update_user(&user("acme-t", "ghost")).await.is_err());
}

#[tokio::test]
async fn sqlite_store_persists_suspension_per_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let factory = SqliteStoreFactory::new(dir.path()).await.unwrap();
    exercise(&SqliteUserStore::new(factory)).await;
}

#[tokio::test]
async fn memory_store_persists_suspension_per_tenant() {
    exercise(&MemoryUserStore::new()).await;
}
