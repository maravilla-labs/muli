// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Tests for the git gRPC service handlers that need no git binary.

use std::sync::Arc;

use tonic::{Code, Request};

use muli_core::git::{
    GitPermission, OwnerType, RepoAccessVerdict, Repository, RepositoryCollaborator,
    check_repo_access,
};
use muli_core::service::RepositoryService;
use muli_core::traits::{CollaboratorStore, RepositoryStore};
use muli_proto::SetRepositoryOwnerRequest;
use muli_proto::git_service_server::GitService;
use muli_store::memory::{
    MemoryCollaboratorStore, MemoryGitTokenStore, MemoryRepositoryStore, MemorySshKeyStore,
    MemoryWebhookStore,
};

use super::GitServiceImpl;

const TENANT: &str = "acme-t";

struct Harness {
    svc: GitServiceImpl,
    repos: Arc<dyn RepositoryStore>,
    collabs: Arc<dyn CollaboratorStore>,
    _dir: tempfile::TempDir,
}

async fn harness() -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        muli_git::storage::FilesystemStorage::new(dir.path().to_str().unwrap())
            .await
            .unwrap(),
    );
    let repos: Arc<dyn RepositoryStore> = Arc::new(MemoryRepositoryStore::new());
    let collabs: Arc<dyn CollaboratorStore> = Arc::new(MemoryCollaboratorStore::new());
    let svc = GitServiceImpl {
        repo_store: repos.clone(),
        token_store: Arc::new(MemoryGitTokenStore::new()),
        ssh_key_store: Arc::new(MemorySshKeyStore::new()),
        webhook_store: Arc::new(MemoryWebhookStore::new()),
        collaborator_store: collabs.clone(),
        git_storage: storage.clone(),
        allow_localhost_webhooks: false,
        repo_service: Arc::new(RepositoryService::new(repos.clone(), storage)),
        tenant_limits_store: None,
        post_push_hooks: None,
    };
    Harness {
        svc,
        repos,
        collabs,
        _dir: dir,
    }
}

async fn private_repo(h: &Harness, name: &str, owner: &str) -> Repository {
    let mut repo = Repository::new(
        TENANT.into(),
        "team".into(),
        name.into(),
        String::new(),
        true,
    )
    .unwrap();
    repo.owner_id = owner.into();
    h.repos.create_repository(&repo).await.unwrap();
    repo
}

fn set_owner(
    repo: &str,
    owner_id: &str,
    owner_type: &str,
    tenant: &str,
) -> Request<SetRepositoryOwnerRequest> {
    let mut req = Request::new(SetRepositoryOwnerRequest {
        tenant_id: TENANT.into(),
        namespace: "team".into(),
        repo: repo.into(),
        owner_id: owner_id.into(),
        owner_type: owner_type.into(),
    });
    req.metadata_mut()
        .insert("x-tenant-id", tenant.parse().unwrap());
    req
}

/// Access as the request path computes it: the repository is read from the
/// store on every check.
async fn can_pull(h: &Harness, repo: &str, user: &str) -> bool {
    let repo = h
        .repos
        .get_repository_by_name(TENANT, "team", repo)
        .await
        .unwrap()
        .unwrap();
    check_repo_access(
        &repo,
        Some(user),
        GitPermission::Pull,
        h.collabs.as_ref(),
        None,
    )
    .await
        == RepoAccessVerdict::Allowed
}

#[tokio::test]
async fn owner_change_takes_effect_immediately_and_only_for_that_repository() {
    let h = harness().await;
    private_repo(&h, "one", "alice").await;
    private_repo(&h, "two", "alice").await;
    assert!(can_pull(&h, "one", "alice").await);
    assert!(!can_pull(&h, "one", "bob").await);

    // alice -> bob
    let out = h
        .svc
        .set_repository_owner(set_owner("one", "bob", "user", TENANT))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (out.owner_id.as_str(), out.owner_type.as_str()),
        ("bob", "user")
    );
    assert!(
        !can_pull(&h, "one", "alice").await,
        "old owner loses access"
    );
    assert!(can_pull(&h, "one", "bob").await);
    // The second repository keeps its owner.
    assert!(can_pull(&h, "two", "alice").await);
    assert!(!can_pull(&h, "two", "bob").await);

    // Idempotent.
    h.svc
        .set_repository_owner(set_owner("one", "bob", "user", TENANT))
        .await
        .unwrap();
    assert!(can_pull(&h, "one", "bob").await);

    // No owner at all.
    h.svc
        .set_repository_owner(set_owner("one", "", "", TENANT))
        .await
        .unwrap();
    assert!(!can_pull(&h, "one", "bob").await);
    assert!(!can_pull(&h, "one", "alice").await);
    assert!(can_pull(&h, "two", "alice").await);
}

#[tokio::test]
async fn organization_owner_grants_no_implicit_user_access() {
    let h = harness().await;
    private_repo(&h, "one", "alice").await;
    // Even an organization owner whose id equals a user id gives that user nothing.
    let out = h
        .svc
        .set_repository_owner(set_owner("one", "alice", "organization", TENANT))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(out.owner_type, "organization");
    assert!(!can_pull(&h, "one", "alice").await);

    // Collaborator access is unaffected by the owner change.
    h.collabs
        .upsert_collaborator(&RepositoryCollaborator::new(
            TENANT.into(),
            h.repos
                .get_repository_by_name(TENANT, "team", "one")
                .await
                .unwrap()
                .unwrap()
                .id,
            "alice".into(),
            vec![GitPermission::Pull],
        ))
        .await
        .unwrap();
    assert!(can_pull(&h, "one", "alice").await);
    assert_eq!(
        h.repos
            .get_repository_by_name(TENANT, "team", "one")
            .await
            .unwrap()
            .unwrap()
            .owner_type,
        OwnerType::Organization
    );
}

#[tokio::test]
async fn set_owner_validates_input_and_tenant() {
    let h = harness().await;
    private_repo(&h, "one", "alice").await;

    let err = h
        .svc
        .set_repository_owner(set_owner("one", "bob", "group", TENANT))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = h
        .svc
        .set_repository_owner(set_owner("missing", "bob", "user", TENANT))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let err = h
        .svc
        .set_repository_owner(set_owner("one", "bob", "user", "other-t"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(
        can_pull(&h, "one", "alice").await,
        "refused calls change nothing"
    );
}
