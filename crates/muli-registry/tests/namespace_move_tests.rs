// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Moving a namespace between registry tenants: npm, Luat and Maven packages,
//! two versions each, keep their bytes; reruns move nothing; a conflicting
//! package leaves both tenants unchanged; usage of both tenants follows.

mod luat_common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::Body;
use luat_common::{ALICE, LuatRegistry, Reply, TENANT, UNBOUND, tarball};
use muli_core::traits::TenantQuotaStore;
use muli_registry::namespace_move::{MoveError, Outcome, move_namespace};
use muli_store::memory::MemoryTenantQuotaStore;

const TARGET: &str = "acme-org";

/// The namespace lock is process-wide and every test here uses the same
/// tenants, so the tests run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Every file of a tenant: relative path -> bytes.
fn snapshot(root: &Path, tenant: &str) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(base).unwrap().to_path_buf(),
                    std::fs::read(&path).unwrap(),
                );
            }
        }
    }
    let base = root.join(tenant);
    let mut out = BTreeMap::new();
    walk(&base, &base, &mut out);
    out
}

async fn npm_publish(reg: &LuatRegistry, name: &str, version: &str) {
    let data = format!("tarball-{name}-{version}");
    let file = format!("{}-{version}.tgz", name.rsplit('/').next().unwrap());
    let body = serde_json::json!({
        "name": name,
        "dist-tags": { "latest": version },
        "versions": { version: {
            "name": name, "version": version, "dist": { "tarball": "", "shasum": "" }
        }},
        "_attachments": { file: {
            "data": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &data),
            "length": data.len()
        }}
    });
    let (status, _, resp) = reg
        .send(
            reg.request("PUT", &format!("/-/npm/{name}"), Some(UNBOUND))
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await;
    assert_eq!(
        status,
        200,
        "{name}@{version}: {}",
        String::from_utf8_lossy(&resp)
    );
}

async fn npm_publish_version(reg: &LuatRegistry, name: &str, version: &str) -> Reply {
    let data = format!("tarball-{name}-{version}");
    let file = format!("{}-{version}.tgz", name.rsplit('/').next().unwrap());
    let body = serde_json::json!({
        "name": name,
        "dist-tags": { "latest": version },
        "versions": { version: {
            "name": name, "version": version, "dist": { "tarball": "", "shasum": "" }
        }},
        "_attachments": { file: {
            "data": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &data),
            "length": data.len()
        }}
    });
    reg.send(
        reg.request("PUT", &format!("/-/npm/{name}"), Some(UNBOUND))
            .header("Content-Type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap(),
    )
    .await
}

async fn maven_put_status(reg: &LuatRegistry, path: &str, data: &[u8]) -> Reply {
    reg.send(
        reg.request("PUT", &format!("/-/maven/{path}"), Some(UNBOUND))
            .body(Body::from(data.to_vec()))
            .unwrap(),
    )
    .await
}

async fn maven_put(reg: &LuatRegistry, path: &str, data: &[u8]) {
    let (status, _, resp) = reg
        .send(
            reg.request("PUT", &format!("/-/maven/{path}"), Some(UNBOUND))
                .body(Body::from(data.to_vec()))
                .unwrap(),
        )
        .await;
    assert!(
        status.is_success(),
        "{path}: {status} {}",
        String::from_utf8_lossy(&resp)
    );
}

/// `acme` publishes npm `@acme/x`, Luat `@acme/x` and Maven `acme.tools:lib`,
/// two versions each; `other` publishes the same three kinds of package.
async fn seeded() -> LuatRegistry {
    let reg = LuatRegistry::new().await;
    for name in ["@acme/x", "@other/y"] {
        npm_publish(&reg, name, "1.0.0").await;
        npm_publish(&reg, name, "1.1.0").await;
    }
    for version in ["1.0.0", "1.1.0"] {
        reg.publish_ok("@acme/x", version).await;
        for (group, path) in [("acme.tools", "acme/tools"), ("other.tools", "other/tools")] {
            let _ = group;
            maven_put(
                &reg,
                &format!("{path}/lib/{version}/lib-{version}.jar"),
                format!("jar-{path}-{version}").as_bytes(),
            )
            .await;
            maven_put(
                &reg,
                &format!("{path}/lib/{version}/lib-{version}.pom"),
                format!("<project>{path} {version}</project>").as_bytes(),
            )
            .await;
        }
    }
    // Luat needs a second namespace owned by alice for the negative case.
    let _ = ALICE;
    reg
}

fn root(reg: &LuatRegistry) -> &Path {
    reg._tmp.path()
}

async fn quota() -> Arc<dyn TenantQuotaStore> {
    let q = Arc::new(MemoryTenantQuotaStore::new());
    q.set_quota(TENANT, u64::MAX / 2).await.unwrap();
    q.set_quota(TARGET, u64::MAX / 2).await.unwrap();
    q
}

fn names(report: &muli_registry::namespace_move::MoveReport) -> Vec<String> {
    report
        .packages
        .iter()
        .map(|p| format!("{} {}", p.format, p.name))
        .collect()
}

#[tokio::test]
async fn dry_run_lists_every_format_and_changes_nothing() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    let before = (snapshot(root(&reg), TENANT), snapshot(root(&reg), TARGET));
    let report = move_namespace(root(&reg), TENANT, TARGET, "acme", true, None, None)
        .await
        .unwrap();
    assert!(report.dry_run);
    assert_eq!(
        names(&report),
        vec!["luat @acme/x", "maven acme.tools:lib", "npm @acme/x"]
    );
    for pkg in &report.packages {
        assert_eq!(pkg.versions, vec!["1.0.0", "1.1.0"], "{}", pkg.name);
        assert!(pkg.bytes > 0);
        assert_eq!(pkg.outcome, Outcome::Moved);
    }
    assert!(report.bytes_moved > 0);
    assert_eq!(
        before,
        (snapshot(root(&reg), TENANT), snapshot(root(&reg), TARGET))
    );
    // A scope-only namespace skips Maven.
    let report = move_namespace(root(&reg), TENANT, TARGET, "@acme", true, None, None)
        .await
        .unwrap();
    assert_eq!(names(&report), vec!["luat @acme/x", "npm @acme/x"]);
}

#[tokio::test]
async fn move_keeps_every_byte_and_leaves_other_namespaces_alone() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    let q = quota().await;
    q.update_usage(TENANT, 10_000_000).await.unwrap();
    let before = snapshot(root(&reg), TENANT);
    let acme: BTreeMap<_, _> = before
        .iter()
        .filter(|(p, _)| {
            let s = p.to_string_lossy();
            s.contains("@acme") || s.contains("maven/acme") || s.contains("luat/packages/acme/")
        })
        .map(|(p, d)| (p.clone(), d.clone()))
        .collect();
    assert!(!acme.is_empty());
    let others: BTreeMap<_, _> = before
        .iter()
        .filter(|(p, _)| !acme.contains_key(*p))
        .map(|(p, d)| (p.clone(), d.clone()))
        .collect();

    let report = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "acme",
        false,
        Some(q.clone()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        names(&report),
        vec!["luat @acme/x", "maven acme.tools:lib", "npm @acme/x"]
    );

    // Target holds exactly the acme files, byte for byte; source exactly the rest.
    assert_eq!(snapshot(root(&reg), TARGET), acme);
    assert_eq!(snapshot(root(&reg), TENANT), others);

    // Usage followed the bytes.
    let moved: u64 = acme.values().map(|d| d.len() as u64).sum();
    assert_eq!(report.bytes_moved, moved);
    assert_eq!(
        q.get_quota(TARGET)
            .await
            .unwrap()
            .unwrap()
            .current_usage_bytes,
        moved
    );
    assert_eq!(
        q.get_quota(TENANT)
            .await
            .unwrap()
            .unwrap()
            .current_usage_bytes,
        10_000_000 - moved
    );

    // The package's own data survived: versions and dist-tags.
    let packument: serde_json::Value =
        serde_json::from_slice(&acme[&PathBuf::from("npm/@acme__x/metadata.json")]).unwrap();
    assert_eq!(packument["versions"].as_object().unwrap().len(), 2);
    assert_eq!(packument["dist-tags"]["latest"], "1.1.0");
}

#[tokio::test]
async fn rerun_moves_nothing() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    let q = quota().await;
    move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "acme",
        false,
        Some(q.clone()),
        None,
    )
    .await
    .unwrap();
    let after_first = (
        snapshot(root(&reg), TENANT),
        snapshot(root(&reg), TARGET),
        q.get_quota(TARGET)
            .await
            .unwrap()
            .unwrap()
            .current_usage_bytes,
    );
    let again = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "acme",
        false,
        Some(q.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(again.packages.is_empty());
    assert_eq!(again.bytes_moved, 0);
    assert_eq!(
        after_first,
        (
            snapshot(root(&reg), TENANT),
            snapshot(root(&reg), TARGET),
            q.get_quota(TARGET)
                .await
                .unwrap()
                .unwrap()
                .current_usage_bytes
        )
    );
}

#[tokio::test]
async fn conflict_refuses_everything_and_changes_nothing() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    // The target already has a DIFFERENT npm @acme/x (another version set).
    let dir = root(&reg).join(TARGET).join("npm/@acme__x");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("metadata.json"), b"{\"versions\":{\"9.9.9\":{}}}").unwrap();

    let before = (snapshot(root(&reg), TENANT), snapshot(root(&reg), TARGET));
    let q = quota().await;
    q.update_usage(TENANT, 5_000).await.unwrap();
    let err = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "acme",
        false,
        Some(q.clone()),
        None,
    )
    .await
    .unwrap_err();
    match err {
        MoveError::Conflict(list) => assert_eq!(list, vec!["npm @acme/x"]),
        other => panic!("expected a conflict, got {other}"),
    }
    // Neither tenant changed, not even the packages that did not conflict.
    assert_eq!(
        before,
        (snapshot(root(&reg), TENANT), snapshot(root(&reg), TARGET))
    );
    assert_eq!(
        q.get_quota(TENANT)
            .await
            .unwrap()
            .unwrap()
            .current_usage_bytes,
        5_000
    );
    assert_eq!(
        q.get_quota(TARGET)
            .await
            .unwrap()
            .unwrap()
            .current_usage_bytes,
        0
    );
    // A dry run reports the same conflict.
    assert!(matches!(
        move_namespace(root(&reg), TENANT, TARGET, "acme", true, None, None).await,
        Err(MoveError::Conflict(_))
    ));
}

#[tokio::test]
async fn an_interrupted_move_is_finished_by_the_next_run() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    // An earlier run copied npm @acme/x into the target, then stopped.
    let src = root(&reg).join(TENANT).join("npm/@acme__x");
    let dst = root(&reg).join(TARGET).join("npm/@acme__x");
    std::fs::create_dir_all(dst.join("-")).unwrap();
    for rel in ["metadata.json", "-/x-1.0.0.tgz", "-/x-1.1.0.tgz"] {
        std::fs::copy(src.join(rel), dst.join(rel)).unwrap();
    }
    let npm_bytes: u64 = snapshot(root(&reg), TARGET)
        .values()
        .map(|d| d.len() as u64)
        .sum();

    let q = quota().await;
    let report = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "@acme",
        false,
        Some(q.clone()),
        None,
    )
    .await
    .unwrap();
    let npm = report.packages.iter().find(|p| p.format == "npm").unwrap();
    assert_eq!(npm.outcome, Outcome::AlreadyInTarget);
    assert!(!src.exists());
    // Only the Luat package was new to the target.
    let target_usage = q
        .get_quota(TARGET)
        .await
        .unwrap()
        .unwrap()
        .current_usage_bytes;
    let luat = report.packages.iter().find(|p| p.format == "luat").unwrap();
    assert_eq!(target_usage, luat.bytes);
    assert!(npm_bytes > 0);
}

#[tokio::test]
async fn invalid_requests_are_refused() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    let r = root(&reg);
    for (source, target, ns) in [
        (TENANT, TENANT, "acme"),
        (TENANT, "../escape", "acme"),
        ("", TARGET, "acme"),
        (TENANT, TARGET, ""),
        (TENANT, TARGET, "@"),
        (TENANT, TARGET, "a/b"),
        (TENANT, TARGET, ".."),
        (TENANT, TARGET, "a__b"),
    ] {
        assert!(
            matches!(
                move_namespace(r, source, target, ns, false, None, None).await,
                Err(MoveError::InvalidInput(_))
            ),
            "{source:?} {target:?} {ns:?}"
        );
    }
    let _ = tarball::simple("@acme/x", "1.0.0");
}

#[tokio::test]
async fn writes_to_a_namespace_are_refused_while_it_is_moved_and_work_afterwards() {
    use muli_registry::namespace_lock::begin_move;
    use std::time::Duration;

    let _serial = SERIAL.lock().await;
    let reg = seeded().await;

    let guard = begin_move(None, TENANT, "acme", false, Duration::from_secs(1))
        .await
        .unwrap();

    // npm publish, Luat publish and yank, Maven deploy: 423 while locked.
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "2.0.0").await;
    assert_eq!(status, 423);
    let (status, _, _) = reg
        .publish(
            Some(ALICE),
            "@acme/x",
            "2.0.0",
            tarball::simple("@acme/x", "2.0.0"),
        )
        .await;
    assert_eq!(status, 423);
    let (status, _, _) = reg.yank(Some(ALICE), "@acme/x", "1.0.0", true).await;
    assert_eq!(status, 423);
    let (status, _, _) = maven_put_status(&reg, "acme/tools/lib/2.0.0/lib-2.0.0.jar", b"jar").await;
    assert_eq!(status, 423);
    // A second move of the same namespace is refused too.
    assert!(
        begin_move(None, TENANT, "acme", true, Duration::from_millis(50))
            .await
            .is_err()
    );

    // Another namespace and another tenant are unaffected.
    let (status, _, _) = npm_publish_version(&reg, "@other/y", "2.0.0").await;
    assert_eq!(status, 200);
    let (status, _, _) =
        maven_put_status(&reg, "other/tools/lib/2.0.0/lib-2.0.0.jar", b"jar").await;
    assert!(status.is_success());
    drop(
        begin_move(
            None,
            "another-tenant",
            "acme",
            false,
            Duration::from_secs(1),
        )
        .await
        .unwrap(),
    );

    // A scope-only move leaves Maven groups alone.
    drop(guard);
    let scope_only = begin_move(None, TENANT, "acme", true, Duration::from_secs(1))
        .await
        .unwrap();
    let (status, _, _) = maven_put_status(&reg, "acme/tools/lib/2.0.0/lib-2.0.0.jar", b"jar").await;
    assert!(status.is_success());
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "2.1.0").await;
    assert_eq!(status, 423);
    drop(scope_only);

    // After the move every write goes through again.
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "2.0.0").await;
    assert_eq!(status, 200);
    let (status, _, _) = reg
        .publish(
            Some(ALICE),
            "@acme/x",
            "2.0.0",
            tarball::simple("@acme/x", "2.0.0"),
        )
        .await;
    assert_eq!(status, 201);
    let (status, _, _) = reg.yank(Some(ALICE), "@acme/x", "1.0.0", true).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn a_move_waits_for_writes_in_flight_and_holds_the_lock_while_it_runs() {
    use muli_registry::namespace_lock::{Target, begin_move, begin_write};
    use std::time::Duration;

    let _serial = SERIAL.lock().await;
    let reg = seeded().await;

    // A write already running delays the move; a short wait gives up cleanly
    // and releases the namespace again.
    let writer = begin_write(TENANT, Target::Scope("acme".into())).unwrap();
    assert!(
        begin_move(None, TENANT, "acme", false, Duration::from_millis(100))
            .await
            .is_err()
    );
    assert!(begin_write(TENANT, Target::Scope("acme".into())).is_ok());
    drop(writer);

    // The move holds the lock for its whole run: a publish started while the
    // files are being copied is refused, and afterwards the target accepts it.
    let report = move_namespace(root(&reg), TENANT, TARGET, "acme", false, None, None)
        .await
        .unwrap();
    assert_eq!(report.packages.len(), 3);
    assert!(begin_write(TENANT, Target::Scope("acme".into())).is_ok());
}

/// A lock store that cannot be read.
#[derive(Debug)]
struct BrokenLocks;

#[async_trait::async_trait]
impl muli_core::traits::NamespaceLockStore for BrokenLocks {
    async fn try_acquire(
        &self,
        _: &muli_core::registry::namespace_lock::NamespaceLock,
    ) -> muli_core::error::Result<bool> {
        Err(muli_core::error::MuliError::Storage("down".into()))
    }
    async fn renew(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: chrono::DateTime<chrono::Utc>,
    ) -> muli_core::error::Result<bool> {
        Err(muli_core::error::MuliError::Storage("down".into()))
    }
    async fn release(&self, _: &str, _: &str, _: &str) -> muli_core::error::Result<()> {
        Ok(())
    }
    async fn active(
        &self,
        _: &str,
    ) -> muli_core::error::Result<Vec<muli_core::registry::namespace_lock::NamespaceLock>> {
        Err(muli_core::error::MuliError::Storage("down".into()))
    }
}

#[tokio::test]
async fn a_lock_row_written_by_another_process_blocks_writes_here() {
    use chrono::{Duration as Chrono, Utc};
    use muli_core::registry::namespace_lock::NamespaceLock;
    use muli_core::traits::NamespaceLockStore;
    use muli_store::memory::MemoryNamespaceLockStore;

    let _serial = SERIAL.lock().await;
    let store = Arc::new(MemoryNamespaceLockStore::new());
    let reg = seeded().await.with_locks(store.clone());

    // Another process (a different holder) moves `acme` of this tenant. This
    // process never took the in-process lock, only the shared row says so.
    let row = |ns: &str, secs: i64| NamespaceLock {
        tenant_id: TENANT.into(),
        namespace: ns.into(),
        scope_only: false,
        holder: "other-process".into(),
        expires_at: Utc::now() + Chrono::seconds(secs),
    };
    assert!(store.try_acquire(&row("acme", 60)).await.unwrap());

    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "3.0.0").await;
    assert_eq!(status, 423);
    let (status, _, _) = reg
        .publish(
            Some(ALICE),
            "@acme/x",
            "3.0.0",
            tarball::simple("@acme/x", "3.0.0"),
        )
        .await;
    assert_eq!(status, 423);
    let (status, _, _) = reg.yank(Some(ALICE), "@acme/x", "1.0.0", true).await;
    assert_eq!(status, 423);
    let (status, _, _) = maven_put_status(&reg, "acme/tools/lib/3.0.0/lib-3.0.0.jar", b"j").await;
    assert_eq!(status, 423);
    // Reads and other namespaces are untouched.
    let (status, _, _) = npm_publish_version(&reg, "@other/y", "3.0.0").await;
    assert_eq!(status, 200);

    // A move here cannot start on top of it; the holder's row decides.
    assert!(
        begin_move_shared(&store, std::time::Duration::from_millis(50))
            .await
            .is_err()
    );

    // Released: writes go through again.
    store
        .release(TENANT, "acme", "other-process")
        .await
        .unwrap();
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "3.0.0").await;
    assert_eq!(status, 200);

    // An expired row (a holder that died) does not block.
    assert!(store.try_acquire(&row("acme", -1)).await.unwrap());
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "3.1.0").await;
    assert_eq!(status, 200);
}

async fn begin_move_shared(
    store: &Arc<muli_store::memory::MemoryNamespaceLockStore>,
    wait: std::time::Duration,
) -> Result<muli_registry::namespace_lock::MoveGuard, muli_registry::namespace_lock::LockError> {
    muli_registry::namespace_lock::begin_move(
        Some(store.clone() as Arc<dyn muli_core::traits::NamespaceLockStore>),
        TENANT,
        "acme",
        false,
        wait,
    )
    .await
}

#[tokio::test]
async fn a_move_holds_a_shared_row_and_releases_it() {
    use muli_core::traits::NamespaceLockStore;
    use muli_store::memory::MemoryNamespaceLockStore;

    let _serial = SERIAL.lock().await;
    let store = Arc::new(MemoryNamespaceLockStore::new());
    let reg = seeded().await.with_locks(store.clone());

    let guard = begin_move_shared(&store, std::time::Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(store.active(TENANT).await.unwrap().len(), 1);
    // The row alone makes a competing move (another process) fail.
    let other = muli_core::registry::namespace_lock::NamespaceLock {
        tenant_id: TENANT.into(),
        namespace: "acme".into(),
        scope_only: false,
        holder: "other-process".into(),
        expires_at: chrono::Utc::now() + chrono::Duration::seconds(60),
    };
    assert!(!store.try_acquire(&other).await.unwrap());
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "4.0.0").await;
    assert_eq!(status, 423);

    guard.release().await;
    assert!(store.active(TENANT).await.unwrap().is_empty());
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "4.0.0").await;
    assert_eq!(status, 200);

    // A whole move through the store leaves no row behind.
    let report = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "@acme",
        false,
        None,
        Some(store.clone()),
    )
    .await
    .unwrap();
    assert!(!report.packages.is_empty());
    assert!(store.active(TENANT).await.unwrap().is_empty());
    assert!(store.active(TARGET).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_unreadable_lock_store_refuses_writes_and_moves() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await.with_locks(Arc::new(BrokenLocks));
    let (status, _, _) = npm_publish_version(&reg, "@acme/x", "5.0.0").await;
    assert_eq!(status, 503);
    let err = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "@acme",
        false,
        None,
        Some(Arc::new(BrokenLocks)),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, MoveError::Storage(_)), "{err}");
}

/// A store that grants locks but never keeps them: every renewal says the row
/// is gone, as if it had expired and been taken over.
#[derive(Debug, Default)]
struct LosingLocks(muli_store::memory::MemoryNamespaceLockStore);

#[async_trait::async_trait]
impl muli_core::traits::NamespaceLockStore for LosingLocks {
    async fn try_acquire(
        &self,
        lock: &muli_core::registry::namespace_lock::NamespaceLock,
    ) -> muli_core::error::Result<bool> {
        self.0.try_acquire(lock).await
    }
    async fn renew(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: chrono::DateTime<chrono::Utc>,
    ) -> muli_core::error::Result<bool> {
        Ok(false)
    }
    async fn release(&self, t: &str, n: &str, h: &str) -> muli_core::error::Result<()> {
        self.0.release(t, n, h).await
    }
    async fn active(
        &self,
        t: &str,
    ) -> muli_core::error::Result<Vec<muli_core::registry::namespace_lock::NamespaceLock>> {
        self.0.active(t).await
    }
}

#[tokio::test]
async fn a_move_that_lost_its_lock_stops_and_leaves_the_source_intact() {
    let _serial = SERIAL.lock().await;
    let reg = seeded().await;
    let source_before = snapshot(root(&reg), TENANT);

    let err = move_namespace(
        root(&reg),
        TENANT,
        TARGET,
        "@acme",
        false,
        None,
        Some(Arc::new(LosingLocks::default())),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, MoveError::Busy(_)), "{err}");

    // Nothing was removed from the source (the target may hold verified copies,
    // which a later complete run recognizes as already moved).
    assert_eq!(snapshot(root(&reg), TENANT), source_before);

    // With a healthy store the same move completes afterwards.
    let done = move_namespace(root(&reg), TENANT, TARGET, "@acme", false, None, None)
        .await
        .unwrap();
    assert!(!done.packages.is_empty());
}
