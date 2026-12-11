// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Registry token, tenant, and quota storage traits.

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::error::Result;
use crate::registry::model::{RegistryToken, RegistryVisibilityLevel, TenantQuota};
use crate::registry::namespace_lock::NamespaceLock;
use crate::tenant::Tenant;

/// Persistent storage for registry authentication tokens.
#[async_trait]
pub trait RegistryTokenStore: Send + Sync {
    /// Store a new token record.
    async fn create_token(&self, token: &RegistryToken) -> Result<String>;

    /// Look up a non-revoked, non-expired token by its prefix (used during authentication).
    /// The caller must verify the full token against the Argon2id hash.
    async fn get_token_by_prefix(&self, token_prefix: &str) -> Result<Option<RegistryToken>>;

    /// Look up a token by its ID.
    async fn get_token_by_id(&self, token_id: &str) -> Result<Option<RegistryToken>>;

    /// List all tokens belonging to a tenant.
    async fn list_tokens(&self, tenant_id: &str) -> Result<Vec<RegistryToken>>;

    /// Mark a token as revoked.
    async fn revoke_token(&self, token_id: &str) -> Result<()>;

    /// Remove tokens that have passed their expiration date.
    async fn delete_expired_tokens(&self) -> Result<u64>;

    /// Update the expiration time for a token (used during token rotation).
    async fn set_token_expiry(&self, token_id: &str, expires_at: DateTime<Utc>) -> Result<()>;
}

/// Persistent storage for tenant quota configuration and usage tracking.
#[async_trait]
pub trait TenantQuotaStore: Send + Sync {
    /// Get the quota for a tenant.
    async fn get_quota(&self, tenant_id: &str) -> Result<Option<TenantQuota>>;

    /// Set (create or update) the maximum storage for a tenant.
    async fn set_quota(&self, tenant_id: &str, max_storage_bytes: u64) -> Result<()>;

    /// Update the current usage counter for a tenant (absolute set, for reconciliation).
    async fn update_usage(&self, tenant_id: &str, current_usage_bytes: u64) -> Result<()>;

    /// Atomically adjust the current usage by a signed delta (positive for writes,
    /// negative for deletes). Floors at 0 to prevent underflow.
    async fn adjust_usage(&self, tenant_id: &str, delta: i64) -> Result<()>;

    /// Atomically check quota and reserve `additional_bytes` in a single operation.
    ///
    /// Returns `Ok(true)` if the reservation succeeded (usage incremented),
    /// `Ok(false)` if it would exceed the quota (usage unchanged).
    /// If no quota is configured for the tenant, the reservation always succeeds
    /// without modifying the store (unlimited).
    async fn try_reserve(&self, tenant_id: &str, additional_bytes: u64) -> Result<bool>;
}

/// Persistent storage for per-tenant registry read visibility.
#[async_trait]
pub trait RegistryVisibilityStore: Send + Sync {
    /// Get a tenant's visibility. `None` means no record → treat as `Private`.
    async fn get_visibility(&self, tenant_id: &str) -> Result<Option<RegistryVisibilityLevel>>;

    /// Set (create or update) a tenant's visibility.
    async fn set_visibility(
        &self,
        tenant_id: &str,
        visibility: RegistryVisibilityLevel,
    ) -> Result<()>;
}

/// Persistent storage for tenants (global, not scoped to a tenant DB).
#[async_trait]
pub trait TenantStore: Send + Sync {
    /// Create a new tenant record.
    async fn create_tenant(&self, tenant: &Tenant) -> Result<()>;

    /// Get a tenant by its ID (slug).
    async fn get_tenant(&self, id: &str) -> Result<Option<Tenant>>;

    /// List all tenants.
    async fn list_tenants(&self) -> Result<Vec<Tenant>>;

    /// Delete a tenant by its ID.
    async fn delete_tenant(&self, id: &str) -> Result<()>;

    /// Remove every row the tenant holds in the store (repositories, tokens,
    /// users, webhooks, pipelines, releases, jobs, quotas, limits, ...), except
    /// the tenant record itself. Idempotent: purging an unknown or already
    /// purged tenant succeeds. Files on disk are the caller's concern.
    async fn purge_tenant_data(&self, id: &str) -> Result<()>;
}

/// Persistent storage for the locks held while a registry namespace is moved
/// between tenants (see [`NamespaceLock`]). Shared by every registry process.
#[async_trait]
pub trait NamespaceLockStore: Send + Sync {
    /// Take the lock. Returns `false` (and changes nothing) when another
    /// holder has an unexpired lock that overlaps it. The same holder may
    /// take the same lock again (it is refreshed).
    async fn try_acquire(&self, lock: &NamespaceLock) -> Result<bool>;

    /// Push the expiry of the holder's lock to `expires_at`. Returns `false`
    /// when the holder no longer has it.
    async fn renew(
        &self,
        tenant_id: &str,
        namespace: &str,
        holder: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<bool>;

    /// Drop the holder's lock (a no-op when it has none).
    async fn release(&self, tenant_id: &str, namespace: &str, holder: &str) -> Result<()>;

    /// The unexpired locks of a tenant.
    async fn active(&self, tenant_id: &str) -> Result<Vec<NamespaceLock>>;
}
