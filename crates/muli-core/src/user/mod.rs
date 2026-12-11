// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! User accounts: profile, SSH keys, and authentication.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A user identity within a tenant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantUser {
    pub id: String,
    pub tenant_id: String,
    /// Unique handle within the tenant (maps to repo namespace).
    pub handle: String,
    /// External ID from the calling platform (e.g., staticlab user ObjectId).
    pub external_id: String,
    pub email: String,
    pub created_at: DateTime<Utc>,
    /// A suspended user cannot authenticate anywhere (SSH keys, git and
    /// registry tokens, HTTP basic auth). Keys, tokens, collaborator entries
    /// and owned repositories stay stored, so resuming restores access.
    #[serde(default)]
    pub suspended: bool,
    /// When the user was suspended; `None` while active.
    #[serde(default)]
    pub suspended_at: Option<DateTime<Utc>>,
    /// Operator-supplied reason for the suspension (informational).
    #[serde(default)]
    pub suspended_reason: String,
}

impl TenantUser {
    pub fn new(tenant_id: String, handle: String, external_id: String, email: String) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            tenant_id,
            handle,
            external_id,
            email,
            created_at: Utc::now(),
            suspended: false,
            suspended_at: None,
            suspended_reason: String::new(),
        }
    }

    /// Mark the user suspended. Returns `false` (and changes nothing) when the
    /// user already is, so a repeated suspension keeps its original time and
    /// reason.
    pub fn suspend(&mut self, reason: &str) -> bool {
        if self.suspended {
            return false;
        }
        self.suspended = true;
        self.suspended_at = Some(Utc::now());
        self.suspended_reason = reason.to_string();
        true
    }

    /// Clear the suspension. Returns `false` when the user was not suspended.
    pub fn resume(&mut self) -> bool {
        if !self.suspended {
            return false;
        }
        self.suspended = false;
        self.suspended_at = None;
        self.suspended_reason.clear();
        true
    }
}

/// Whether `user_id` of `tenant_id` is suspended.
///
/// Authentication paths call this for every credential that names a user. An
/// id without a user record is not suspended (embedders may bind credentials
/// to ids Muli holds no record for). A store error counts as suspended: a
/// credential is never honored on a failed check.
pub async fn is_suspended(
    store: &dyn crate::traits::UserStore,
    tenant_id: &str,
    user_id: &str,
) -> bool {
    match store.get_user_in_tenant(tenant_id, user_id).await {
        Ok(Some(user)) => user.suspended,
        Ok(None) => false,
        Err(e) => {
            tracing::warn!(error = %e, "user suspension check failed; refusing the credential");
            true
        }
    }
}

/// Whether `who` names a suspended user of the tenant, by user id, handle or
/// external id (callers that act "for" someone, such as a manual pipeline
/// trigger, may name them any of these ways). Unknown names are not suspended;
/// a store error counts as suspended.
pub async fn is_named_user_suspended(
    store: &dyn crate::traits::UserStore,
    tenant_id: &str,
    who: &str,
) -> bool {
    if who.is_empty() {
        return false;
    }
    let found = async {
        if let Some(u) = store.get_user_in_tenant(tenant_id, who).await? {
            return Ok(Some(u));
        }
        if let Some(u) = store.get_user_by_handle(tenant_id, who).await? {
            return Ok(Some(u));
        }
        store.get_user_by_external_id(tenant_id, who).await
    }
    .await;
    match found {
        Ok(user) => user.is_some_and(|u| u.suspended),
        Err(e) => {
            tracing::warn!(error = %e, "user suspension check failed; refusing");
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_user_new_sets_defaults() {
        let user = TenantUser::new(
            "tenant-1".into(),
            "senol".into(),
            "ext-abc123".into(),
            "senol@example.com".into(),
        );
        assert!(!user.id.is_empty());
        assert_eq!(user.tenant_id, "tenant-1");
        assert_eq!(user.handle, "senol");
        assert_eq!(user.external_id, "ext-abc123");
        assert_eq!(user.email, "senol@example.com");
        assert!(!user.suspended);
        assert!(user.suspended_at.is_none());
    }

    /// A store that cannot be read.
    struct BrokenStore;

    #[async_trait::async_trait]
    impl crate::traits::UserStore for BrokenStore {
        async fn create_user(&self, _: &TenantUser) -> crate::error::Result<String> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn get_user(&self, _: &str) -> crate::error::Result<Option<TenantUser>> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn update_user(&self, _: &TenantUser) -> crate::error::Result<()> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn get_user_by_handle(
            &self,
            _: &str,
            _: &str,
        ) -> crate::error::Result<Option<TenantUser>> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn get_user_by_external_id(
            &self,
            _: &str,
            _: &str,
        ) -> crate::error::Result<Option<TenantUser>> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn delete_user(&self, _: &str) -> crate::error::Result<()> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
        async fn list_users(&self, _: &str) -> crate::error::Result<Vec<TenantUser>> {
            Err(crate::error::MuliError::Internal("down".into()))
        }
    }

    #[tokio::test]
    async fn a_read_error_fails_closed_but_a_missing_user_does_not() {
        // Real read error: treated as suspended.
        assert!(is_suspended(&BrokenStore, "t", "u1").await);
        assert!(is_named_user_suspended(&BrokenStore, "t", "alice").await);
        // No such record is not an error and not a suspension.
        let empty = {
            struct Empty;
            #[async_trait::async_trait]
            impl crate::traits::UserStore for Empty {
                async fn create_user(&self, _: &TenantUser) -> crate::error::Result<String> {
                    unreachable!()
                }
                async fn get_user(&self, _: &str) -> crate::error::Result<Option<TenantUser>> {
                    Ok(None)
                }
                async fn update_user(&self, _: &TenantUser) -> crate::error::Result<()> {
                    unreachable!()
                }
                async fn get_user_by_handle(
                    &self,
                    _: &str,
                    _: &str,
                ) -> crate::error::Result<Option<TenantUser>> {
                    Ok(None)
                }
                async fn get_user_by_external_id(
                    &self,
                    _: &str,
                    _: &str,
                ) -> crate::error::Result<Option<TenantUser>> {
                    Ok(None)
                }
                async fn delete_user(&self, _: &str) -> crate::error::Result<()> {
                    unreachable!()
                }
                async fn list_users(&self, _: &str) -> crate::error::Result<Vec<TenantUser>> {
                    unreachable!()
                }
            }
            Empty
        };
        assert!(!is_suspended(&empty, "t", "u1").await);
        assert!(!is_named_user_suspended(&empty, "t", "alice").await);
    }

    #[test]
    fn suspend_and_resume_are_idempotent() {
        let mut user = TenantUser::new("t".into(), "alice".into(), "e".into(), "a@x".into());
        assert!(user.suspend("first"));
        let at = user.suspended_at;
        assert!(user.suspended && at.is_some());
        // A second suspension keeps the original time and reason.
        assert!(!user.suspend("second"));
        assert_eq!(user.suspended_at, at);
        assert_eq!(user.suspended_reason, "first");

        assert!(user.resume());
        assert!(!user.suspended && user.suspended_at.is_none());
        assert!(user.suspended_reason.is_empty());
        assert!(!user.resume());
    }

    #[test]
    fn records_stored_before_suspension_existed_load_as_active() {
        let json = r#"{"id":"u1","tenant_id":"t","handle":"alice","external_id":"e",
                       "email":"a@x","created_at":"2026-01-01T00:00:00Z"}"#;
        let user: TenantUser = serde_json::from_str(json).unwrap();
        assert!(!user.suspended);
        assert!(user.suspended_at.is_none());
        assert!(user.suspended_reason.is_empty());
    }
}
