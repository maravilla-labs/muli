// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Removal of a tenant's files from disk.
//!
//! Database rows are purged by `TenantStore::purge_tenant_data`; this module
//! removes everything the tenant keeps on the filesystem: bare git repositories
//! and LFS objects, registry packages and blobs, release assets, pipeline
//! artifacts and caches.

use std::path::{Path, PathBuf};

use muli_core::error::{MuliError, Result};

/// Filesystem roots under which a tenant keeps data, each as `{root}/{tenant}`.
#[derive(Debug, Clone)]
pub struct TenantDataRoots {
    roots: Vec<PathBuf>,
}

impl TenantDataRoots {
    /// Build the root list from the configured locations.
    pub fn new(data_dir: &Path, git_root: &Path, registry_root: &Path) -> Self {
        Self {
            roots: vec![
                // Bare repositories and LFS objects.
                git_root.to_path_buf(),
                // Registry blobs, manifests and every package format.
                registry_root.to_path_buf(),
                data_dir.join("releases").join("assets"),
                data_dir.join("pipeline").join("artifacts"),
                data_dir.join("pipeline").join("cache"),
            ],
        }
    }

    /// Remove the tenant's directory under every root. Idempotent; returns only
    /// after the data is gone, or with an error if any removal failed.
    pub async fn purge(&self, tenant_id: &str) -> Result<()> {
        validate_tenant_component(tenant_id)?;
        for root in &self.roots {
            let dir = root.join(tenant_id);
            match tokio::fs::remove_dir_all(&dir).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(MuliError::Storage(format!("remove {}: {e}", dir.display())));
                }
            }
        }
        Ok(())
    }
}

/// A tenant id must be a single, plain path component before it is joined to a
/// root and removed recursively.
fn validate_tenant_component(tenant_id: &str) -> Result<()> {
    if tenant_id.is_empty()
        || tenant_id == "."
        || tenant_id.contains("..")
        || tenant_id.contains('/')
        || tenant_id.contains('\\')
        || tenant_id.contains('\0')
    {
        return Err(MuliError::Storage(format!(
            "invalid tenant_id: {tenant_id}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn purge_removes_only_that_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let git = data.join("git");
        let reg = data.join("registry");
        let roots = TenantDataRoots::new(data, &git, &reg);

        for t in ["acme", "other"] {
            for base in [
                git.clone(),
                reg.clone(),
                data.join("releases/assets"),
                data.join("pipeline/artifacts"),
                data.join("pipeline/cache"),
            ] {
                let f = base.join(t).join("sub").join("file");
                tokio::fs::create_dir_all(f.parent().unwrap())
                    .await
                    .unwrap();
                tokio::fs::write(&f, b"x").await.unwrap();
            }
        }

        roots.purge("acme").await.unwrap();
        assert!(!git.join("acme").exists());
        assert!(!reg.join("acme").exists());
        assert!(!data.join("releases/assets/acme").exists());
        assert!(!data.join("pipeline/artifacts/acme").exists());
        assert!(!data.join("pipeline/cache/acme").exists());
        assert!(git.join("other/sub/file").exists());
        assert!(reg.join("other/sub/file").exists());

        // Second purge is a no-op.
        roots.purge("acme").await.unwrap();
    }

    #[tokio::test]
    async fn purge_rejects_path_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let roots = TenantDataRoots::new(dir.path(), &dir.path().join("g"), &dir.path().join("r"));
        for bad in ["", ".", "..", "../x", "a/b", "a\\b"] {
            assert!(roots.purge(bad).await.is_err(), "{bad:?}");
        }
    }
}
