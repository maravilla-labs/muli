// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Tenant deletion must purge everything the tenant holds, and nothing else.

use std::sync::Arc;

use muli_core::git::{GitPermission, GitToken, Repository, Webhook, WebhookEvent};
use muli_core::registry::model::{RegistryPermission, RegistryToken};
use muli_core::tenant::Tenant;
use muli_core::traits::{
    GitTokenStore, RegistryTokenStore, RepositoryStore, TenantStore, WebhookStore,
};
use muli_store::sqlite::{
    SqliteGitTokenStore, SqliteRegistryTokenStore, SqliteRepositoryStore, SqliteStoreFactory,
    SqliteWebhookStore,
};

struct Fixture {
    factory: Arc<SqliteStoreFactory>,
    tenants: Arc<dyn TenantStore>,
    repos: SqliteRepositoryStore,
    git_tokens: SqliteGitTokenStore,
    reg_tokens: SqliteRegistryTokenStore,
    hooks: SqliteWebhookStore,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let factory = SqliteStoreFactory::new(dir.path()).await.unwrap();
    Fixture {
        tenants: Arc::new(factory.create_tenant_store()),
        repos: SqliteRepositoryStore::new(factory.clone()),
        git_tokens: SqliteGitTokenStore::new(factory.clone()),
        reg_tokens: SqliteRegistryTokenStore::new(factory.clone()),
        hooks: SqliteWebhookStore::new(factory.clone()),
        factory,
        _dir: dir,
    }
}

/// Populate a tenant with a repository, a git token, a registry token and a webhook.
async fn populate(f: &Fixture, tenant: &str, prefix: &str) -> String {
    f.tenants
        .create_tenant(&Tenant::new(tenant, tenant, ""))
        .await
        .unwrap();
    let repo = Repository::new(
        tenant.into(),
        "acme".into(),
        "site".into(),
        "alice".into(),
        false,
    )
    .unwrap();
    let repo_id = f.repos.create_repository(&repo).await.unwrap();
    f.git_tokens
        .create_token(&GitToken::new(
            tenant.into(),
            format!("{prefix}git"),
            format!("{prefix}git"),
            vec![GitPermission::Pull],
            "t".into(),
            None,
        ))
        .await
        .unwrap();
    f.reg_tokens
        .create_token(&RegistryToken::new(
            tenant.into(),
            format!("{prefix}reg"),
            format!("{prefix}reg"),
            vec![RegistryPermission::Pull],
            "t".into(),
            None,
        ))
        .await
        .unwrap();
    f.hooks
        .create_webhook(&Webhook::new(
            tenant.into(),
            repo_id.clone(),
            "https://example.com/hook".into(),
            "s".into(),
            vec![WebhookEvent::Push],
        ))
        .await
        .unwrap();
    repo_id
}

async fn nothing_visible(f: &Fixture, tenant: &str, prefix: &str, repo_id: &str) {
    assert!(f.repos.get_repository(repo_id).await.unwrap().is_none());
    assert!(f.repos.list_repositories(tenant).await.unwrap().is_empty());
    assert!(
        f.git_tokens
            .get_token_by_prefix(&format!("{prefix}git"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(f.git_tokens.list_tokens(tenant).await.unwrap().is_empty());
    assert!(
        f.reg_tokens
            .get_token_by_prefix(&format!("{prefix}reg"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(f.reg_tokens.list_tokens(tenant).await.unwrap().is_empty());
    assert!(
        f.hooks
            .list_webhooks(tenant, repo_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn purge_removes_tenant_data_and_survives_recreate() {
    let f = fixture().await;
    let repo_id = populate(&f, "acme-t", "a-").await;
    let other_repo = populate(&f, "other-t", "o-").await;

    f.tenants.purge_tenant_data("acme-t").await.unwrap();
    f.tenants.delete_tenant("acme-t").await.unwrap();

    // Recreate the same id: nothing from before is visible.
    f.tenants
        .create_tenant(&Tenant::new("acme-t", "acme-t", ""))
        .await
        .unwrap();
    nothing_visible(&f, "acme-t", "a-", &repo_id).await;

    // The other tenant is untouched.
    assert!(f.repos.get_repository(&other_repo).await.unwrap().is_some());
    assert_eq!(f.git_tokens.list_tokens("other-t").await.unwrap().len(), 1);
    assert_eq!(f.reg_tokens.list_tokens("other-t").await.unwrap().len(), 1);
    assert_eq!(
        f.hooks
            .list_webhooks("other-t", &other_repo)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn purge_is_idempotent_and_accepts_unknown_tenants() {
    let f = fixture().await;
    let repo_id = populate(&f, "acme-t", "a-").await;

    f.tenants.purge_tenant_data("acme-t").await.unwrap();
    f.tenants.purge_tenant_data("acme-t").await.unwrap();
    f.tenants.purge_tenant_data("never-existed").await.unwrap();
    nothing_visible(&f, "acme-t", "a-", &repo_id).await;
    // The tenant record itself is the caller's to delete.
    assert!(f.tenants.get_tenant("acme-t").await.unwrap().is_some());
    f.factory.all_tenant_ids().await.unwrap();
}
