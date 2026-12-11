// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Moving a namespace's packages from one registry tenant to another.
//!
//! Packages are directories under `{root}/{tenant}/`, so a package moves as a
//! whole directory: copied next to its final place, renamed into it, compared
//! with the source byte by byte, and only then removed from the source. File
//! contents and modification times are preserved, so versions, digests,
//! tarballs, metadata, dist-tags and publish dates are unchanged.
//!
//! Which packages a `namespace` selects:
//!
//! - `@acme`: the npm scope `@acme` and the Luat scope `@acme`.
//! - `acme` (no `@`): the same two scopes, and every Maven artifact whose
//!   group id is `acme` or starts with `acme.`.
//!
//! Container images and Cargo crates are not moved: images share
//! content-addressed blobs across repositories and crates have no namespace.
//!
//! The move is safe to repeat. A package that already exists in the target is
//! checked against the source: identical contents mean an earlier run was
//! interrupted (the source copy is then removed), different contents are a
//! conflict, and any conflict refuses the whole move before anything changes.
//! Publishing to the namespace should be paused while a move runs.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sha2::{Digest, Sha256};
use thiserror::Error;
use tracing::warn;

use muli_core::traits::{NamespaceLockStore, TenantQuotaStore};

use crate::namespace_lock::LockError;
use crate::storage::{FilesystemStorage, StorageError};

/// One package selected for the move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageMove {
    /// `npm`, `luat` or `maven`.
    pub format: &'static str,
    /// `@acme/ui`, `@acme/ui` (Luat) or `com.acme:lib`.
    pub name: String,
    /// Directory relative to the tenant root.
    pub path: PathBuf,
    /// Total size of the package's files.
    pub bytes: u64,
    /// Versions the package holds.
    pub versions: Vec<String>,
    /// What happened (or, in a dry run, would happen) to it.
    pub outcome: Outcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Copied to the target and removed from the source.
    Moved,
    /// An identical copy was already in the target (an interrupted earlier
    /// run); the source copy is removed.
    AlreadyInTarget,
}

#[derive(Debug, Default)]
pub struct MoveReport {
    pub dry_run: bool,
    pub packages: Vec<PackageMove>,
    /// Bytes added to the target tenant's usage.
    pub bytes_moved: u64,
}

#[derive(Debug, Error)]
pub enum MoveError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// Packages that exist in the target with different contents. Nothing was
    /// changed.
    #[error("conflict: {} package(s) already exist in the target with different contents: {}", .0.len(), .0.join(", "))]
    Conflict(Vec<String>),
    #[error("verification failed for {0}: the copy in the target differs from the source")]
    Verification(String),
    /// The namespace is locked by another move, or writes did not drain.
    #[error("busy: {0}")]
    Busy(String),
    #[error("storage error: {0}")]
    Storage(String),
}

impl From<std::io::Error> for MoveError {
    fn from(e: std::io::Error) -> Self {
        MoveError::Storage(e.to_string())
    }
}

impl From<StorageError> for MoveError {
    fn from(e: StorageError) -> Self {
        MoveError::Storage(e.to_string())
    }
}

fn valid_component(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && !s.contains("..")
        && !s.contains(['/', '\\', '\0', ':'])
        && s.len() <= 128
}

/// Move every package of `namespace` from `source` to `target`.
///
/// With `dry_run` nothing is touched and the report lists what would move.
/// Usage counters of both tenants are adjusted in `quota` (when given) as each
/// package completes.
pub async fn move_namespace(
    root: &Path,
    source: &str,
    target: &str,
    namespace: &str,
    dry_run: bool,
    quota: Option<Arc<dyn TenantQuotaStore>>,
    locks: Option<Arc<dyn NamespaceLockStore>>,
) -> Result<MoveReport, MoveError> {
    if !valid_component(source) || !valid_component(target) {
        return Err(MoveError::InvalidInput("invalid tenant id".into()));
    }
    if source == target {
        return Err(MoveError::InvalidInput(
            "source and target tenant are the same".into(),
        ));
    }
    let scope_only = namespace.starts_with('@');
    let bare = namespace.trim_start_matches('@');
    // `__` is how npm stores the slash of a scoped name on disk.
    if !valid_component(bare) || bare.contains("__") {
        return Err(MoveError::InvalidInput(format!(
            "invalid namespace {namespace:?}"
        )));
    }

    let source_root = root.join(source);
    let target_root = root.join(target);
    let storage = FilesystemStorage::new(root).await?;

    // Publishes, yanks and deploys to the namespace (in either tenant) are
    // refused with 423 until the move is over; writes already running finish
    // first.
    let wait = std::time::Duration::from_secs(30);
    let mut _locks = Vec::new();
    for tenant in [source, target].into_iter().filter(|_| !dry_run) {
        _locks.push(
            crate::namespace_lock::begin_move(locks.clone(), tenant, bare, scope_only, wait)
                .await
                .map_err(|e| match e {
                    LockError::AlreadyMoving => {
                        MoveError::Busy("another move of this namespace is running".into())
                    }
                    LockError::Store(m) => MoveError::Storage(m),
                    LockError::WritersBusy => {
                        MoveError::Busy("writes to the namespace did not finish in time".into())
                    }
                })?,
        );
    }

    let mut selected = select_packages(&storage, &source_root, source, bare, scope_only).await?;
    selected.sort_by(|a, b| (a.format, &a.name).cmp(&(b.format, &b.name)));

    // Pre-flight: classify every package before touching anything.
    let mut conflicts = Vec::new();
    for pkg in &mut selected {
        let src = source_root.join(&pkg.path);
        let dst = target_root.join(&pkg.path);
        let (src_tree, dst_tree) =
            blocking(move || Ok((tree(&src)?, tree_if_exists(&dst)?))).await?;
        pkg.bytes = src_tree.values().map(|f| f.size).sum();
        match dst_tree {
            None => pkg.outcome = Outcome::Moved,
            Some(t) if t == src_tree => pkg.outcome = Outcome::AlreadyInTarget,
            Some(_) => conflicts.push(format!("{} {}", pkg.format, pkg.name)),
        }
    }
    if !conflicts.is_empty() {
        return Err(MoveError::Conflict(conflicts));
    }

    let mut report = MoveReport {
        dry_run,
        ..Default::default()
    };
    if dry_run {
        report.bytes_moved = selected
            .iter()
            .filter(|p| p.outcome == Outcome::Moved)
            .map(|p| p.bytes)
            .sum();
        report.packages = selected;
        return Ok(report);
    }

    for pkg in selected {
        let src = source_root.join(&pkg.path);
        let dst = target_root.join(&pkg.path);
        if pkg.outcome == Outcome::Moved {
            let (s, d) = (src.clone(), dst.clone());
            blocking(move || copy_into_place(&s, &d)).await?;
        }
        // Verify the target against the source before removing the source.
        let (s, d) = (src.clone(), dst.clone());
        let same = blocking(move || Ok(tree(&s)? == tree(&d)?)).await?;
        if !same {
            return Err(MoveError::Verification(format!(
                "{} {}",
                pkg.format, pkg.name
            )));
        }
        // The source is only removed while the namespace lock is still ours: if
        // it was lost, another process may have written to the namespace since
        // the copy was verified.
        for held in &_locks {
            if !held.still_held().await {
                return Err(MoveError::Busy(
                    "the namespace lock was lost; the source was left intact".into(),
                ));
            }
        }
        let s = src.clone();
        blocking(move || remove_package(&s)).await?;
        prune_empty_parents(&src, &source_root).await;

        if let Some(quota) = &quota {
            // Bytes the target did not hold yet; the source gives up all of them.
            let added = if pkg.outcome == Outcome::Moved {
                pkg.bytes
            } else {
                0
            };
            adjust(quota, target, added as i64).await;
            adjust(quota, source, -(pkg.bytes as i64)).await;
        }
        if pkg.outcome == Outcome::Moved {
            report.bytes_moved += pkg.bytes;
        }
        report.packages.push(pkg);
    }
    for held in _locks {
        held.release().await;
    }
    Ok(report)
}

async fn adjust(quota: &Arc<dyn TenantQuotaStore>, tenant: &str, delta: i64) {
    if delta == 0 {
        return;
    }
    if let Err(e) = quota.adjust_usage(tenant, delta).await {
        warn!(tenant, delta, error = %e, "namespace move: failed to adjust registry usage");
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, MoveError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| MoveError::Storage(e.to_string()))?
        .map_err(MoveError::from)
}

// ---------------------------------------------------------------------------
// Selecting packages
// ---------------------------------------------------------------------------

async fn select_packages(
    storage: &FilesystemStorage,
    source_root: &Path,
    source: &str,
    bare: &str,
    scope_only: bool,
) -> Result<Vec<PackageMove>, MoveError> {
    let mut out = Vec::new();

    // npm: `{root}/npm/@scope__name/`
    let npm_root = source_root.join("npm");
    let prefix = format!("@{bare}__");
    for entry in list_dirs(&npm_root)? {
        let Some(dir) = entry.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(name) = dir.strip_prefix(&prefix) {
            let package = format!("@{bare}/{name}");
            out.push(PackageMove {
                format: "npm",
                versions: npm_versions(&entry),
                name: package,
                path: PathBuf::from("npm").join(dir),
                bytes: 0,
                outcome: Outcome::Moved,
            });
        }
    }

    // Luat: `{root}/luat/packages/{scope}/{name}/`
    let luat_scope = source_root.join("luat").join("packages").join(bare);
    for entry in list_dirs(&luat_scope)? {
        let Some(name) = entry.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        out.push(PackageMove {
            format: "luat",
            versions: luat_versions(&entry),
            name: format!("@{bare}/{name}"),
            path: PathBuf::from("luat").join("packages").join(bare).join(name),
            bytes: 0,
            outcome: Outcome::Moved,
        });
    }

    // Maven: `{root}/maven/{group/path}/{artifact}/`
    if !scope_only {
        let group_prefix = format!("{bare}.");
        for artifact in crate::maven::storage::list_artifacts(storage, source).await? {
            if artifact.group_id != bare && !artifact.group_id.starts_with(&group_prefix) {
                continue;
            }
            let path: PathBuf = std::iter::once("maven".to_string())
                .chain(artifact.group_id.split('.').map(str::to_string))
                .chain(std::iter::once(artifact.artifact_id.clone()))
                .collect();
            out.push(PackageMove {
                format: "maven",
                name: format!("{}:{}", artifact.group_id, artifact.artifact_id),
                path,
                bytes: 0,
                versions: artifact.versions.clone(),
                outcome: Outcome::Moved,
            });
        }
    }
    Ok(out)
}

fn list_dirs(dir: &Path) -> Result<Vec<PathBuf>, MoveError> {
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for entry in rd {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            out.push(entry.path());
        }
    }
    Ok(out)
}

fn npm_versions(dir: &Path) -> Vec<String> {
    let Ok(data) = std::fs::read(dir.join("metadata.json")) else {
        return Vec::new();
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&data) else {
        return Vec::new();
    };
    let mut versions: Vec<String> = value["versions"]
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    versions.sort();
    versions
}

fn luat_versions(dir: &Path) -> Vec<String> {
    let Ok(rd) = std::fs::read_dir(dir.join("versions")) else {
        return Vec::new();
    };
    let mut versions: Vec<String> = rd
        .flatten()
        .filter_map(|e| {
            e.file_name()
                .to_str()
                .and_then(|n| n.strip_suffix(".tgz"))
                .map(str::to_string)
        })
        .collect();
    versions.sort();
    versions
}

// ---------------------------------------------------------------------------
// File trees
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
struct FileInfo {
    size: u64,
    sha256: [u8; 32],
}

/// Every file under `dir` (relative path -> size and SHA-256). Symbolic links
/// are refused: a package directory never contains one, and following one
/// could leave the tenant's tree.
fn tree(dir: &Path) -> std::io::Result<BTreeMap<PathBuf, FileInfo>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        for entry in std::fs::read_dir(&current)? {
            let entry = entry?;
            let path = entry.path();
            let ty = entry.file_type()?;
            if ty.is_symlink() {
                return Err(std::io::Error::other(format!(
                    "symbolic link in package: {}",
                    path.display()
                )));
            }
            if ty.is_dir() {
                stack.push(path);
            } else {
                let data = std::fs::read(&path)?;
                let rel = path.strip_prefix(dir).unwrap_or(&path).to_path_buf();
                out.insert(
                    rel,
                    FileInfo {
                        size: data.len() as u64,
                        sha256: Sha256::digest(&data).into(),
                    },
                );
            }
        }
    }
    Ok(out)
}

fn tree_if_exists(dir: &Path) -> std::io::Result<Option<BTreeMap<PathBuf, FileInfo>>> {
    match std::fs::symlink_metadata(dir) {
        Ok(_) => tree(dir).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Copy `src` to a temporary sibling of `dst` and rename it into place, so the
/// target never holds a half-copied package. File modification times are kept.
fn copy_into_place(src: &Path, dst: &Path) -> std::io::Result<()> {
    let parent = dst
        .parent()
        .ok_or_else(|| std::io::Error::other("package path has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let staging = parent.join(format!(
        ".move-{}-{}",
        std::process::id(),
        dst.file_name().and_then(|n| n.to_str()).unwrap_or("pkg")
    ));
    if staging.exists() {
        std::fs::remove_dir_all(&staging)?;
    }
    let result = copy_tree(src, &staging).and_then(|_| std::fs::rename(&staging, dst));
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    result
}

fn copy_tree(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let ty = entry.file_type()?;
        if ty.is_symlink() {
            return Err(std::io::Error::other("symbolic link in package"));
        }
        if ty.is_dir() {
            copy_tree(&from, &to)?;
        } else {
            std::fs::copy(&from, &to)?;
            if let Ok(modified) = entry.metadata().and_then(|m| m.modified()) {
                let _ = std::fs::File::options()
                    .write(true)
                    .open(&to)
                    .and_then(|f| f.set_modified(modified));
            }
        }
    }
    Ok(())
}

fn remove_package(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Remove the now-empty directories a Maven or Luat package left behind, up to
/// (not including) the tenant root.
async fn prune_empty_parents(removed: &Path, tenant_root: &Path) {
    let mut dir = removed.parent().map(Path::to_path_buf);
    while let Some(d) = dir {
        if d == tenant_root || !d.starts_with(tenant_root) {
            break;
        }
        // `remove_dir` only succeeds on an empty directory.
        if std::fs::remove_dir(&d).is_err() {
            break;
        }
        dir = d.parent().map(Path::to_path_buf);
    }
}
