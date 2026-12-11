// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! A lock held on a registry namespace of one tenant while it is moved to
//! another tenant. Stored in the shared database, so every registry process
//! sees it; the holder renews it while the move runs and it expires on its own
//! if the holder dies.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceLock {
    pub tenant_id: String,
    /// The namespace without a leading `@`.
    pub namespace: String,
    /// `@acme`: the npm and Luat scope only, not Maven group ids.
    pub scope_only: bool,
    /// Who holds the lock (one value per move).
    pub holder: String,
    pub expires_at: DateTime<Utc>,
}

impl NamespaceLock {
    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        self.expires_at > now
    }

    /// Whether a write to the npm or Luat scope `scope` (no `@`) is covered.
    pub fn covers_scope(&self, scope: &str) -> bool {
        self.namespace == scope
    }

    /// Whether a write to the Maven group id `group` is covered.
    pub fn covers_group(&self, group: &str) -> bool {
        !self.scope_only
            && (self.namespace == group
                || group
                    .strip_prefix(self.namespace.as_str())
                    .is_some_and(|rest| rest.starts_with('.')))
    }

    /// Whether two locks on the same tenant would cover some of the same
    /// packages (equal namespaces, or one a dotted prefix of the other).
    pub fn overlaps(&self, other: &NamespaceLock) -> bool {
        self.tenant_id == other.tenant_id
            && (self.namespace == other.namespace
                || dotted_prefix(&self.namespace, &other.namespace)
                || dotted_prefix(&other.namespace, &self.namespace))
    }
}

fn dotted_prefix(prefix: &str, name: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lock(ns: &str, scope_only: bool) -> NamespaceLock {
        NamespaceLock {
            tenant_id: "t".into(),
            namespace: ns.into(),
            scope_only,
            holder: "h".into(),
            expires_at: Utc::now() + chrono::Duration::seconds(60),
        }
    }

    #[test]
    fn coverage_follows_the_namespace_form() {
        let bare = lock("acme", false);
        assert!(bare.covers_scope("acme"));
        assert!(!bare.covers_scope("acme-corp"));
        assert!(bare.covers_group("acme") && bare.covers_group("acme.tools"));
        assert!(!bare.covers_group("acmecorp") && !bare.covers_group("other.acme"));
        let scope = lock("acme", true);
        assert!(scope.covers_scope("acme"));
        assert!(!scope.covers_group("acme.tools"));
    }

    #[test]
    fn overlap_needs_the_same_tenant_and_related_names() {
        assert!(lock("acme", false).overlaps(&lock("acme.tools", false)));
        assert!(lock("acme.tools", true).overlaps(&lock("acme", false)));
        assert!(!lock("acme", false).overlaps(&lock("acmecorp", false)));
        let mut other = lock("acme", false);
        other.tenant_id = "u".into();
        assert!(!lock("acme", false).overlaps(&other));
    }
}
