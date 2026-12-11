// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A suspended user is refused everywhere (HTTP token, HTTP basic auth, SSH key)
//! with the error an unknown credential gets, on repositories they own and on
//! ones they collaborate on, and gets the same access back, with the same
//! credentials, when resumed.

use super::harness::*;
use muli_core::git::{GitPermission, RepositoryCollaborator, SshKey};
use muli_core::traits::UserStore;
use muli_core::user::TenantUser;
use serde_json::json;
use std::process::Stdio;
use tempfile::TempDir;

fn user(id: &str) -> TenantUser {
    let mut u = TenantUser::new(
        TENANT.into(),
        id.into(),
        format!("ext-{id}"),
        format!("{id}@example.com"),
    );
    u.id = id.into();
    u
}

async fn set_suspended(store: &dyn UserStore, id: &str, suspended: bool) {
    let mut u = store.get_user(id).await.unwrap().unwrap();
    if suspended {
        u.suspend("test");
    } else {
        u.resume();
    }
    store.update_user(&u).await.unwrap();
}

/// Create a private repository through the REST API, owned by `owner`.
async fn private_repo(srv: &TestServer, name: &str, owner: &str) -> String {
    let (status, _) = api_post(
        srv,
        "/api/v1/repos",
        json!({"namespace": NAMESPACE, "name": name, "description": "", "is_private": true}),
    )
    .await;
    assert_eq!(status, 201);
    let mut repo = srv
        .repo_store
        .get_repository_by_name(TENANT, NAMESPACE, name)
        .await
        .unwrap()
        .unwrap();
    repo.owner_id = owner.into();
    srv.repo_store.update_repository(&repo).await.unwrap();
    repo.id
}

enum Cred<'a> {
    Bearer(&'a str),
    Basic(&'a str),
}

async fn refs(srv: &TestServer, repo: &str, cred: Cred<'_>) -> (u16, String) {
    let url = format!(
        "http://127.0.0.1:{}/{NAMESPACE}/{repo}.git/info/refs?service=git-upload-pack",
        srv.addr.port()
    );
    let req = reqwest::Client::new().get(url);
    let req = match cred {
        Cred::Bearer(t) => req.header("Authorization", format!("Bearer {t}")),
        Cred::Basic(t) => req.basic_auth("x-token", Some(t)),
    };
    let resp = req.send().await.unwrap();
    (resp.status().as_u16(), resp.text().await.unwrap())
}

#[tokio::test]
async fn http_token_and_basic_auth_of_a_suspended_user_are_refused_until_resumed() {
    let srv = start_server_with_acl().await;
    for id in ["user-1", "user-2"] {
        srv.user_store.create_user(&user(id)).await.unwrap();
    }
    // One repository user-1 owns, one it only collaborates on.
    private_repo(&srv.http, "owned", "user-1").await;
    let shared = private_repo(&srv.http, "shared", "user-2").await;
    srv.collaborator_store
        .upsert_collaborator(&RepositoryCollaborator::new(
            TENANT.into(),
            shared,
            "user-1".into(),
            vec![GitPermission::Pull],
        ))
        .await
        .unwrap();

    let t1 = srv.http.token.clone();
    for repo in ["owned", "shared"] {
        assert_eq!(refs(&srv.http, repo, Cred::Bearer(&t1)).await.0, 200);
        assert_eq!(refs(&srv.http, repo, Cred::Basic(&t1)).await.0, 200);
    }
    let unknown = refs(&srv.http, "owned", Cred::Bearer("no-such-token-0000000000")).await;
    assert_eq!(unknown.0, 401);

    set_suspended(srv.user_store.as_ref(), "user-1", true).await;

    for repo in ["owned", "shared"] {
        for cred in [Cred::Bearer(&t1), Cred::Basic(&t1)] {
            // The same response an unknown token gets: the account is not revealed.
            assert_eq!(refs(&srv.http, repo, cred).await, unknown, "{repo}");
        }
    }
    // Another user is unaffected.
    assert_eq!(
        refs(&srv.http, "shared", Cred::Bearer(USER2_TOKEN)).await.0,
        200
    );

    // Double suspend / resume are no-ops; the same token works again.
    set_suspended(srv.user_store.as_ref(), "user-1", true).await;
    set_suspended(srv.user_store.as_ref(), "user-1", false).await;
    set_suspended(srv.user_store.as_ref(), "user-1", false).await;
    for repo in ["owned", "shared"] {
        assert_eq!(refs(&srv.http, repo, Cred::Bearer(&t1)).await.0, 200);
        assert_eq!(refs(&srv.http, repo, Cred::Basic(&t1)).await.0, 200);
    }
}

#[tokio::test]
async fn ssh_key_of_a_suspended_user_is_refused_until_resumed() {
    if !git_available() {
        eprintln!("SKIP: git binary not found");
        return;
    }
    let has_keygen = std::process::Command::new("ssh-keygen")
        .arg("--help")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok();
    if !has_keygen {
        eprintln!("SKIP: ssh-keygen not found");
        return;
    }

    let srv = start_server_with_ssh().await;
    for id in ["user-1", "user-2"] {
        srv.user_store.create_user(&user(id)).await.unwrap();
    }
    private_repo(&srv.http, "owned", "user-1").await;
    let shared = private_repo(&srv.http, "shared", "user-2").await;
    srv.collaborator_store
        .upsert_collaborator(&RepositoryCollaborator::new(
            TENANT.into(),
            shared,
            "user-1".into(),
            vec![GitPermission::Pull],
        ))
        .await
        .unwrap();

    let key_dir = TempDir::new().unwrap();
    let key_path = key_dir.path().join("id");
    let status = tokio::process::Command::new("ssh-keygen")
        .args(["-t", "ed25519", "-N", "", "-q", "-f"])
        .arg(&key_path)
        .status()
        .await
        .unwrap();
    assert!(status.success());
    let public_key = std::fs::read_to_string(key_dir.path().join("id.pub")).unwrap();
    let fp = tokio::process::Command::new("ssh-keygen")
        .args(["-l", "-E", "sha256", "-f"])
        .arg(key_dir.path().join("id.pub"))
        .output()
        .await
        .unwrap();
    let fingerprint = String::from_utf8_lossy(&fp.stdout)
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_string();
    srv.http
        .ssh_key_store
        .add_key(&SshKey {
            id: uuid::Uuid::new_v4().to_string(),
            tenant_id: TENANT.to_string(),
            user_id: Some("user-1".to_string()),
            fingerprint,
            public_key: public_key.trim().to_string(),
            title: "k".to_string(),
            permissions: vec![GitPermission::Pull, GitPermission::Push],
            created_at: chrono::Utc::now(),
        })
        .await
        .unwrap();

    let ssh_cmd = format!(
        "ssh -i {} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null",
        key_path.display()
    );
    let clone = |repo: &'static str| {
        let url = format!(
            "ssh://git@127.0.0.1:{}/{NAMESPACE}/{repo}.git",
            srv.ssh_addr.port()
        );
        let cmd = ssh_cmd.clone();
        async move {
            let dir = TempDir::new().unwrap();
            tokio::process::Command::new("git")
                .args(["clone", "--no-local", &url, "."])
                .current_dir(dir.path())
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GIT_SSH_COMMAND", cmd)
                .stderr(Stdio::null())
                .status()
                .await
                .unwrap()
                .success()
        }
    };

    assert!(clone("owned").await);
    assert!(clone("shared").await);

    set_suspended(srv.user_store.as_ref(), "user-1", true).await;
    assert!(!clone("owned").await, "suspended: owned repository");
    assert!(!clone("shared").await, "suspended: collaborator repository");

    set_suspended(srv.user_store.as_ref(), "user-1", false).await;
    assert!(clone("owned").await, "resumed: same key works");
    assert!(clone("shared").await);
}
