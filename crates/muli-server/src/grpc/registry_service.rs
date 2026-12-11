// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Registry token management gRPC service.

use std::sync::Arc;

use chrono::{Duration, Utc};
use tonic::{Request, Response, Status};
use tracing::info;

use muli_core::registry::model::{RegistryToken, RegistryVisibilityLevel};
use muli_core::traits::{RegistryTokenStore, RegistryVisibilityStore, TenantQuotaStore, UserStore};

use muli_proto::registry_service_server::RegistryService;
use muli_proto::{
    CreateRegistryTokenRequest, CreateRegistryTokenResponse, GetRegistryUsageRequest,
    GetRegistryUsageResponse, GetRegistryVisibilityRequest, GetRegistryVisibilityResponse,
    GetTenantQuotaRequest, GetTenantQuotaResponse, ListRegistryTokensRequest,
    ListRegistryTokensResponse, MoveRegistryNamespaceRequest, MoveRegistryNamespaceResponse,
    MovedRegistryPackage, RegistryTokenInfo, RevokeRegistryTokenRequest,
    RevokeRegistryTokenResponse, RotateRegistryTokenRequest, RotateRegistryTokenResponse,
    SetRegistryVisibilityRequest, SetRegistryVisibilityResponse, SetTenantQuotaRequest,
    SetTenantQuotaResponse,
};

use super::conversions::{core_registry_permission_to_proto, proto_registry_permission_to_core};
use super::util::{
    datetime_to_proto, extract_tenant_id, generate_token, hash_token, token_prefix, validate_tenant,
};

/// Most entries a token scope may hold.
const MAX_SCOPE_ENTRIES: usize = 64;
/// Longest single scope entry.
const MAX_SCOPE_ENTRY_LEN: usize = 214;

/// Validate and normalize the requested scope: entries are trimmed, blanks are
/// rejected, duplicates dropped. A bare `@` or an `@ns/...` entry is not a
/// namespace, so it is refused rather than silently matching the wrong thing.
fn validate_scope(entries: &[String]) -> Result<Vec<String>, Status> {
    if entries.len() > MAX_SCOPE_ENTRIES {
        return Err(Status::invalid_argument(format!(
            "scope may hold at most {MAX_SCOPE_ENTRIES} entries"
        )));
    }
    let mut out: Vec<String> = Vec::new();
    for raw in entries {
        let entry = raw.trim();
        if entry.is_empty() || entry == "@" || entry.len() > MAX_SCOPE_ENTRY_LEN {
            return Err(Status::invalid_argument(format!(
                "invalid scope entry {raw:?}"
            )));
        }
        if entry.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(Status::invalid_argument(format!(
                "invalid scope entry {raw:?}"
            )));
        }
        if entry.starts_with('@') && entry.contains('/') {
            return Err(Status::invalid_argument(format!(
                "scope entry {raw:?} must be a namespace such as \"@acme\" or a name prefix"
            )));
        }
        if !out.iter().any(|e| e == entry) {
            out.push(entry.to_string());
        }
    }
    Ok(out)
}

pub struct RegistryServiceImpl {
    pub token_store: Arc<dyn RegistryTokenStore>,
    pub quota_store: Arc<dyn TenantQuotaStore>,
    pub visibility_store: Arc<dyn RegistryVisibilityStore>,
    /// Resolves `user_id` on token creation so a token can only be bound to a
    /// user of the tenant it is issued for.
    pub user_store: Arc<dyn UserStore>,
    /// Registry storage root, for namespace moves.
    pub registry_root: std::path::PathBuf,
    /// Shared move locks, so every registry process refuses writes to the
    /// namespace being moved.
    pub namespace_locks: Arc<dyn muli_core::traits::NamespaceLockStore>,
}

impl RegistryServiceImpl {
    /// Look up a token by ID and verify it belongs to the caller tenant.
    async fn find_owned_token(
        &self,
        caller_tenant: &str,
        token_id: &str,
    ) -> Result<RegistryToken, Status> {
        let token = self
            .token_store
            .get_token_by_id(token_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get token: {e}")))?;

        match token {
            Some(t) if t.tenant_id == caller_tenant => Ok(t),
            _ => Err(Status::permission_denied(format!(
                "token {token_id} does not belong to tenant {caller_tenant}"
            ))),
        }
    }
}

#[tonic::async_trait]
impl RegistryService for RegistryServiceImpl {
    async fn create_registry_token(
        &self,
        request: Request<CreateRegistryTokenRequest>,
    ) -> Result<Response<CreateRegistryTokenResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        if req.tenant_id.is_empty() {
            return Err(Status::invalid_argument("tenant_id is required"));
        }
        if req.permissions.is_empty() {
            return Err(Status::invalid_argument(
                "at least one permission is required",
            ));
        }

        let mut core_permissions = Vec::new();
        for p in &req.permissions {
            core_permissions.push(proto_registry_permission_to_core(*p)?);
        }

        let plaintext = generate_token();
        let token_hash = hash_token(&plaintext).await;
        let prefix = token_prefix(&plaintext);

        let expires_at = req
            .ttl_seconds
            .filter(|&ttl| ttl > 0)
            .map(|ttl| Utc::now() + Duration::seconds(ttl as i64));

        let mut token = RegistryToken::new(
            req.tenant_id.clone(),
            token_hash,
            prefix,
            core_permissions,
            req.description,
            expires_at,
        );
        token = token.with_scope(validate_scope(&req.scope)?);
        if let Some(user_id) = req.user_id.filter(|u| !u.is_empty()) {
            let user = self
                .user_store
                .get_user(&user_id)
                .await
                .map_err(|e| Status::internal(format!("Failed to look up user: {e}")))?;
            match user {
                Some(u) if u.tenant_id == req.tenant_id => token = token.with_user(u.id),
                _ => {
                    return Err(Status::invalid_argument(format!(
                        "user {user_id} does not exist in tenant {}",
                        req.tenant_id
                    )));
                }
            }
        }

        let token_id = self
            .token_store
            .create_token(&token)
            .await
            .map_err(|e| Status::internal(format!("Failed to create token: {e}")))?;

        info!(
            operation = "create_registry_token",
            tenant_id = %req.tenant_id,
            token_id = %token_id,
            "audit: registry token created"
        );

        Ok(Response::new(CreateRegistryTokenResponse {
            token_id,
            plaintext_token: plaintext,
        }))
    }

    async fn list_registry_tokens(
        &self,
        request: Request<ListRegistryTokensRequest>,
    ) -> Result<Response<ListRegistryTokensResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        let tokens = self
            .token_store
            .list_tokens(&req.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to list tokens: {e}")))?;

        let token_infos: Vec<RegistryTokenInfo> = tokens
            .into_iter()
            .map(|t| RegistryTokenInfo {
                id: t.id,
                permissions: t
                    .permissions
                    .iter()
                    .map(core_registry_permission_to_proto)
                    .collect(),
                description: t.description,
                created_at: Some(datetime_to_proto(t.created_at)),
                expires_at: t.expires_at.map(datetime_to_proto),
                revoked: t.revoked,
                user_id: t.user_id,
                scope: t.scope,
            })
            .collect();

        Ok(Response::new(ListRegistryTokensResponse {
            tokens: token_infos,
        }))
    }

    async fn revoke_registry_token(
        &self,
        request: Request<RevokeRegistryTokenRequest>,
    ) -> Result<Response<RevokeRegistryTokenResponse>, Status> {
        let caller_tenant = extract_tenant_id(&request)?;
        let req = request.into_inner();

        if req.token_id.is_empty() {
            return Err(Status::invalid_argument("token_id is required"));
        }

        self.find_owned_token(&caller_tenant, &req.token_id).await?;

        self.token_store
            .revoke_token(&req.token_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to revoke token: {e}")))?;

        info!(
            operation = "revoke_registry_token",
            tenant_id = %caller_tenant,
            token_id = %req.token_id,
            "audit: registry token revoked"
        );

        Ok(Response::new(RevokeRegistryTokenResponse {}))
    }

    async fn rotate_registry_token(
        &self,
        request: Request<RotateRegistryTokenRequest>,
    ) -> Result<Response<RotateRegistryTokenResponse>, Status> {
        let caller_tenant = extract_tenant_id(&request)?;
        let req = request.into_inner();

        if req.token_id.is_empty() {
            return Err(Status::invalid_argument("token_id is required"));
        }

        let old_token = self.find_owned_token(&caller_tenant, &req.token_id).await?;

        if old_token.revoked {
            return Err(Status::failed_precondition("cannot rotate a revoked token"));
        }

        let plaintext = generate_token();
        let token_hash = hash_token(&plaintext).await;
        let prefix = token_prefix(&plaintext);

        let mut new_token = RegistryToken::new(
            caller_tenant.clone(),
            token_hash,
            prefix,
            old_token.permissions.clone(),
            format!("rotated from {}", req.token_id),
            old_token.expires_at,
        );
        // A rotated token keeps acting for the same user.
        new_token.user_id = old_token.user_id.clone();
        // ...and keeps its scope, so rotation never widens a token.
        new_token.scope = old_token.scope.clone();

        let new_token_id = self
            .token_store
            .create_token(&new_token)
            .await
            .map_err(|e| Status::internal(format!("Failed to create rotated token: {e}")))?;

        let grace_seconds = req.grace_period_seconds.unwrap_or(3600);
        let grace_expiry = Utc::now() + Duration::seconds(grace_seconds as i64);

        let should_set = old_token
            .expires_at
            .map(|existing| grace_expiry < existing)
            .unwrap_or(true);

        if should_set {
            self.token_store
                .set_token_expiry(&req.token_id, grace_expiry)
                .await
                .map_err(|e| Status::internal(format!("Failed to set old token expiry: {e}")))?;
        }

        info!(
            operation = "rotate_registry_token",
            tenant_id = %caller_tenant,
            old_token_id = %req.token_id,
            new_token_id = %new_token_id,
            grace_period_seconds = grace_seconds,
            "audit: registry token rotated"
        );

        Ok(Response::new(RotateRegistryTokenResponse {
            token_id: new_token_id,
            plaintext_token: plaintext,
        }))
    }

    async fn get_registry_usage(
        &self,
        request: Request<GetRegistryUsageRequest>,
    ) -> Result<Response<GetRegistryUsageResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        let quota = self
            .quota_store
            .get_quota(&req.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get quota: {e}")))?;

        let storage_bytes = quota.as_ref().map(|q| q.current_usage_bytes).unwrap_or(0);

        Ok(Response::new(GetRegistryUsageResponse {
            storage_bytes,
            blob_count: 0,
            manifest_count: 0,
            repository_count: 0,
        }))
    }

    async fn set_tenant_quota(
        &self,
        request: Request<SetTenantQuotaRequest>,
    ) -> Result<Response<SetTenantQuotaResponse>, Status> {
        // Quota management is an administrative operation.
        // Tenants must not be able to set their own quota to arbitrary values.
        let caller_tenant = extract_tenant_id(&request)?;
        let req = request.into_inner();

        if req.tenant_id.is_empty() {
            return Err(Status::invalid_argument("tenant_id is required"));
        }

        // Reject self-service quota changes — only an admin (different tenant)
        // should be able to set quotas. Since we don't have a dedicated admin role
        // yet, prevent tenants from modifying their own quota.
        if req.tenant_id == caller_tenant {
            return Err(Status::permission_denied(
                "tenants cannot set their own quota; contact an administrator",
            ));
        }

        if req.max_storage_bytes == 0 {
            return Err(Status::invalid_argument(
                "max_storage_bytes must be greater than 0",
            ));
        }

        self.quota_store
            .set_quota(&req.tenant_id, req.max_storage_bytes)
            .await
            .map_err(|e| Status::internal(format!("Failed to set quota: {e}")))?;

        info!(
            operation = "set_tenant_quota",
            tenant_id = %req.tenant_id,
            caller_tenant = %caller_tenant,
            max_storage_bytes = req.max_storage_bytes,
            "audit: tenant quota set"
        );

        Ok(Response::new(SetTenantQuotaResponse {}))
    }

    async fn get_tenant_quota(
        &self,
        request: Request<GetTenantQuotaRequest>,
    ) -> Result<Response<GetTenantQuotaResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        let quota = self
            .quota_store
            .get_quota(&req.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get quota: {e}")))?;

        match quota {
            Some(q) => Ok(Response::new(GetTenantQuotaResponse {
                max_storage_bytes: q.max_storage_bytes,
                current_usage_bytes: q.current_usage_bytes,
            })),
            None => Ok(Response::new(GetTenantQuotaResponse {
                max_storage_bytes: 0,
                current_usage_bytes: 0,
            })),
        }
    }

    async fn set_registry_visibility(
        &self,
        request: Request<SetRegistryVisibilityRequest>,
    ) -> Result<Response<SetRegistryVisibilityResponse>, Status> {
        // Reachable only with the control-plane API key (gRPC auth interceptor);
        // the control plane authorizes the org before calling this. Unknown
        // visibility strings fail closed to `private`.
        let caller_tenant = extract_tenant_id(&request)?;
        let req = request.into_inner();
        if req.tenant_id.is_empty() {
            return Err(Status::invalid_argument("tenant_id is required"));
        }
        let visibility = RegistryVisibilityLevel::parse_lenient(&req.visibility);

        self.visibility_store
            .set_visibility(&req.tenant_id, visibility)
            .await
            .map_err(|e| Status::internal(format!("Failed to set visibility: {e}")))?;

        info!(
            operation = "set_registry_visibility",
            tenant_id = %req.tenant_id,
            caller_tenant = %caller_tenant,
            visibility = visibility.as_str(),
            "audit: registry visibility set"
        );

        Ok(Response::new(SetRegistryVisibilityResponse {}))
    }

    async fn get_registry_visibility(
        &self,
        request: Request<GetRegistryVisibilityRequest>,
    ) -> Result<Response<GetRegistryVisibilityResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let visibility = self
            .visibility_store
            .get_visibility(&req.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get visibility: {e}")))?
            .unwrap_or_default();
        Ok(Response::new(GetRegistryVisibilityResponse {
            visibility: visibility.as_str().to_string(),
        }))
    }

    async fn move_registry_namespace(
        &self,
        request: Request<MoveRegistryNamespaceRequest>,
    ) -> Result<Response<MoveRegistryNamespaceResponse>, Status> {
        use muli_registry::namespace_move::{MoveError, Outcome, move_namespace};

        // Administrative, like quota changes: a tenant must not move its own
        // packages (or pull another tenant's into itself), so the caller may be
        // neither side of the move.
        let caller_tenant = extract_tenant_id(&request)?;
        let req = request.into_inner();
        if req.source_tenant_id.is_empty()
            || req.target_tenant_id.is_empty()
            || req.namespace.is_empty()
        {
            return Err(Status::invalid_argument(
                "source_tenant_id, target_tenant_id and namespace are required",
            ));
        }
        if caller_tenant == req.source_tenant_id || caller_tenant == req.target_tenant_id {
            return Err(Status::permission_denied(
                "tenants cannot move their own namespaces; contact an administrator",
            ));
        }

        let report = move_namespace(
            &self.registry_root,
            &req.source_tenant_id,
            &req.target_tenant_id,
            &req.namespace,
            req.dry_run,
            Some(self.quota_store.clone()),
            Some(self.namespace_locks.clone()),
        )
        .await
        .map_err(|e| match e {
            MoveError::InvalidInput(m) => Status::invalid_argument(m),
            MoveError::Conflict(_) => Status::failed_precondition(e.to_string()),
            MoveError::Busy(_) => Status::aborted(e.to_string()),
            MoveError::Verification(_) | MoveError::Storage(_) => Status::internal(e.to_string()),
        })?;

        info!(
            operation = "move_registry_namespace",
            caller_tenant = %caller_tenant,
            source_tenant_id = %req.source_tenant_id,
            target_tenant_id = %req.target_tenant_id,
            namespace = %req.namespace,
            dry_run = req.dry_run,
            packages = report.packages.len(),
            bytes_moved = report.bytes_moved,
            "audit: registry namespace moved"
        );

        Ok(Response::new(MoveRegistryNamespaceResponse {
            dry_run: report.dry_run,
            bytes_moved: report.bytes_moved,
            packages: report
                .packages
                .into_iter()
                .map(|p| MovedRegistryPackage {
                    format: p.format.to_string(),
                    name: p.name,
                    versions: p.versions,
                    bytes: p.bytes,
                    already_in_target: p.outcome == Outcome::AlreadyInTarget,
                })
                .collect(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muli_proto::{ListRegistryTokensRequest, RegistryPermission, RotateRegistryTokenRequest};
    use muli_store::memory::{
        MemoryRegistryTokenStore, MemoryRegistryVisibilityStore, MemoryTenantQuotaStore,
        MemoryUserStore,
    };

    fn service() -> RegistryServiceImpl {
        RegistryServiceImpl {
            token_store: Arc::new(MemoryRegistryTokenStore::new()),
            quota_store: Arc::new(MemoryTenantQuotaStore::new()),
            visibility_store: Arc::new(MemoryRegistryVisibilityStore::new()),
            user_store: Arc::new(MemoryUserStore::new()),
            registry_root: std::env::temp_dir().join("muli-registry-service-tests"),
            namespace_locks: Arc::new(muli_store::memory::MemoryNamespaceLockStore::new()),
        }
    }

    fn as_tenant<T>(msg: T, tenant: &str) -> Request<T> {
        let mut req = Request::new(msg);
        req.metadata_mut()
            .insert("x-tenant-id", tenant.parse().unwrap());
        req
    }

    fn create_req(scope: &[&str]) -> CreateRegistryTokenRequest {
        CreateRegistryTokenRequest {
            tenant_id: "acme-t".into(),
            permissions: vec![RegistryPermission::Pull as i32],
            description: "ci".into(),
            ttl_seconds: None,
            user_id: None,
            scope: scope.iter().map(|s| s.to_string()).collect(),
        }
    }

    async fn list(svc: &RegistryServiceImpl, tenant: &str) -> Vec<RegistryTokenInfo> {
        svc.list_registry_tokens(as_tenant(
            ListRegistryTokensRequest {
                tenant_id: tenant.into(),
            },
            tenant,
        ))
        .await
        .unwrap()
        .into_inner()
        .tokens
    }

    #[tokio::test]
    async fn scope_is_stored_listed_and_kept_by_rotation() {
        let svc = service();
        let scoped = svc
            .create_registry_token(as_tenant(create_req(&["@acme", "ui-", "@acme"]), "acme-t"))
            .await
            .unwrap()
            .into_inner();
        let unscoped = svc
            .create_registry_token(as_tenant(create_req(&[]), "acme-t"))
            .await
            .unwrap()
            .into_inner();

        let tokens = list(&svc, "acme-t").await;
        let by_id = |id: &str| tokens.iter().find(|t| t.id == id).unwrap();
        // Duplicates collapse; order is kept.
        assert_eq!(by_id(&scoped.token_id).scope, vec!["@acme", "ui-"]);
        assert!(by_id(&unscoped.token_id).scope.is_empty());

        // Rotation keeps the scope; it never widens a token.
        let rotated = svc
            .rotate_registry_token(as_tenant(
                RotateRegistryTokenRequest {
                    token_id: scoped.token_id.clone(),
                    grace_period_seconds: Some(60),
                },
                "acme-t",
            ))
            .await
            .unwrap()
            .into_inner();
        let tokens = list(&svc, "acme-t").await;
        let new = tokens.iter().find(|t| t.id == rotated.token_id).unwrap();
        assert_eq!(new.scope, vec!["@acme", "ui-"]);

        // Another tenant's listing shows none of these.
        assert!(list(&svc, "other-t").await.is_empty());
    }

    #[tokio::test]
    async fn invalid_scope_entries_are_rejected() {
        let svc = service();
        for bad in [
            vec![""],
            vec!["  "],
            vec!["@"],
            vec!["@acme/x"],
            vec!["a b"],
        ] {
            let err = svc
                .create_registry_token(as_tenant(create_req(&bad), "acme-t"))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{bad:?}");
        }
        assert!(list(&svc, "acme-t").await.is_empty());
    }

    // ---- namespace moves -------------------------------------------------

    fn service_in(root: &std::path::Path) -> RegistryServiceImpl {
        let mut s = service();
        s.registry_root = root.to_path_buf();
        s
    }

    fn write(root: &std::path::Path, tenant: &str, rel: &str, data: &str) {
        let path = root.join(tenant).join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }

    fn move_req(
        source: &str,
        target: &str,
        ns: &str,
        dry_run: bool,
    ) -> MoveRegistryNamespaceRequest {
        MoveRegistryNamespaceRequest {
            source_tenant_id: source.into(),
            target_tenant_id: target.into(),
            namespace: ns.into(),
            dry_run,
        }
    }

    #[tokio::test]
    async fn move_namespace_is_admin_only_and_moves_only_that_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for (scope, v) in [("acme", "1.0.0"), ("acme", "1.1.0"), ("globex", "1.0.0")] {
            write(
                root,
                "shared",
                &format!("npm/@{scope}__ui/-/ui-{v}.tgz"),
                &format!("{scope}-{v}"),
            );
        }
        write(
            root,
            "shared",
            "npm/@acme__ui/metadata.json",
            r#"{"versions":{"1.0.0":{},"1.1.0":{}}}"#,
        );
        let svc = service_in(root);

        // The source and the target tenant cannot call it for themselves.
        for caller in ["shared", "acme-org"] {
            let err = svc
                .move_registry_namespace(as_tenant(
                    move_req("shared", "acme-org", "@acme", false),
                    caller,
                ))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{caller}");
        }
        assert!(root.join("shared/npm/@acme__ui").exists());

        // Missing fields and a bad namespace are refused.
        for bad in [
            move_req("", "acme-org", "@acme", false),
            move_req("shared", "acme-org", "", false),
        ] {
            let err = svc
                .move_registry_namespace(as_tenant(bad, "admin"))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
        let err = svc
            .move_registry_namespace(as_tenant(
                move_req("shared", "acme-org", "a/b", false),
                "admin",
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        // A dry run lists and changes nothing.
        let dry = svc
            .move_registry_namespace(as_tenant(
                move_req("shared", "acme-org", "@acme", true),
                "admin",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(dry.dry_run);
        assert_eq!(dry.packages.len(), 1);
        assert_eq!(dry.packages[0].name, "@acme/ui");
        assert_eq!(dry.packages[0].versions, vec!["1.0.0", "1.1.0"]);
        assert!(!root.join("acme-org").exists());

        // The real move takes @acme only; @globex stays in the source.
        let done = svc
            .move_registry_namespace(as_tenant(
                move_req("shared", "acme-org", "@acme", false),
                "admin",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(done.packages.len(), 1);
        assert!(!done.packages[0].already_in_target);
        assert!(root.join("acme-org/npm/@acme__ui/-/ui-1.1.0.tgz").exists());
        assert!(!root.join("shared/npm/@acme__ui").exists());
        assert!(root.join("shared/npm/@globex__ui/-/ui-1.0.0.tgz").exists());

        // A rerun moves nothing.
        let again = svc
            .move_registry_namespace(as_tenant(
                move_req("shared", "acme-org", "@acme", false),
                "admin",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(again.packages.is_empty());
        assert_eq!(again.bytes_moved, 0);
    }

    #[tokio::test]
    async fn move_namespace_conflict_is_a_failed_precondition_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            root,
            "shared",
            "npm/@acme__ui/metadata.json",
            r#"{"versions":{"1.0.0":{}}}"#,
        );
        write(
            root,
            "acme-org",
            "npm/@acme__ui/metadata.json",
            r#"{"versions":{"2.0.0":{}}}"#,
        );
        let svc = service_in(root);
        let err = svc
            .move_registry_namespace(as_tenant(
                move_req("shared", "acme-org", "@acme", false),
                "admin",
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("npm @acme/ui"));
        assert!(root.join("shared/npm/@acme__ui/metadata.json").exists());
        assert_eq!(
            std::fs::read_to_string(root.join("acme-org/npm/@acme__ui/metadata.json")).unwrap(),
            r#"{"versions":{"2.0.0":{}}}"#
        );
    }
}
