// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Registry authentication middleware.

use std::sync::Arc;

use axum::{
    extract::Request,
    http::{Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use muli_core::auth::extract_any_token;
use muli_core::token_hash;
use tracing::{debug, warn};

use muli_core::registry::model::{RegistryPermission, RegistryToken, RegistryVisibilityLevel};
use muli_core::traits::{RegistryTokenStore, RegistryVisibilityStore, UserStore};

use crate::metrics::RegistryMetrics;
use crate::tenant::TenantContext;

/// Registry authentication configuration.
#[derive(Clone)]
pub struct RegistryAuth {
    pub token_store: Arc<dyn RegistryTokenStore>,
    /// Per-tenant read visibility. A `Public` tenant serves reads with no token;
    /// `Authenticated`/`Private` still require a valid tenant token (the breadth of
    /// who is *issued* one is decided upstream at token issuance). When `None`, all
    /// tenants use `default_visibility` — i.e. exactly today's behaviour.
    pub visibility_store: Option<Arc<dyn RegistryVisibilityStore>>,
    /// Fallback visibility when a tenant has no record (default `Private`).
    pub default_visibility: RegistryVisibilityLevel,
    /// When set, a token bound to a suspended user is refused like an unknown
    /// token.
    pub user_store: Option<Arc<dyn UserStore>>,
}

impl RegistryAuth {
    /// Construct with no visibility store — every tenant is `Private` (today's
    /// behaviour). Opt into per-tenant visibility with `with_visibility`.
    pub fn new(token_store: Arc<dyn RegistryTokenStore>) -> Self {
        Self {
            token_store,
            visibility_store: None,
            default_visibility: RegistryVisibilityLevel::Private,
            user_store: None,
        }
    }

    /// Refuse tokens whose user is suspended (see `muli_core::user::is_suspended`).
    pub fn with_user_store(mut self, store: Arc<dyn UserStore>) -> Self {
        self.user_store = Some(store);
        self
    }

    /// Whether `token` is bound to a suspended user of its tenant.
    async fn token_user_suspended(&self, token: &RegistryToken) -> bool {
        match (&self.user_store, token.user_id.as_deref()) {
            (Some(store), Some(uid)) if !uid.is_empty() => {
                muli_core::user::is_suspended(store.as_ref(), &token.tenant_id, uid).await
            }
            _ => false,
        }
    }

    /// Enable per-tenant read visibility, with `default` used when a tenant has no
    /// stored record.
    pub fn with_visibility(
        mut self,
        store: Arc<dyn RegistryVisibilityStore>,
        default: RegistryVisibilityLevel,
    ) -> Self {
        self.visibility_store = Some(store);
        self.default_visibility = default;
        self
    }
}

/// The verified token of an authenticated request, inserted into the request
/// extensions by `auth_middleware`. Absent on anonymous reads of a public
/// registry (and when no `RegistryAuth` is configured).
#[derive(Clone, Debug)]
pub struct AuthenticatedToken(pub RegistryToken);

impl AuthenticatedToken {
    /// Whether the token may see or publish the package `name`. An unscoped
    /// token may touch every package of its tenant.
    pub fn allows_package(&self, name: &str) -> bool {
        self.0.allows_package(name)
    }
}

/// Whether the package filter of an optional authenticated token lets `name`
/// through. Anonymous reads (public registries) have no token and no scope.
pub fn token_allows(token: &Option<axum::Extension<AuthenticatedToken>>, name: &str) -> bool {
    token.as_ref().is_none_or(|t| t.0.allows_package(name))
}

/// Percent-decode one raw path segment exactly once. `None` when it is not
/// valid UTF-8 or still contains `%` afterwards (a double-encoded escape): the
/// router decodes captures once, so anything else could reach a handler as
/// text the scope check never saw.
fn decode_segment(raw: &str) -> Option<String> {
    let decoded = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .ok()?
        .into_owned();
    (!decoded.contains('%')).then_some(decoded)
}

/// The package a registry path addresses, for the formats whose names a token
/// scope can restrict (npm and Luat). `None` for a path that names no package
/// or does not have exactly the shape of an npm or Luat route; a scoped token
/// is refused on those.
///
/// Accepted shapes (segments after the prefix; every segment is decoded once):
///
/// - npm, `/-/npm/`: `{package}`, `{package}/-/{file}`, `@{scope}/{name}`,
///   `@{scope}/{name}/-/{file}` (a client may also send `@scope%2fname` as
///   `{package}`)
/// - Luat, `/index/`: `@{scope}/{name}`
/// - Luat, `/api/v1/packages/`: `@{scope}/{name}`, `.../{version}`,
///   `.../{version}/download|yank|unyank`
fn scoped_package(path: &str) -> Option<String> {
    let (rest, npm) = if let Some(r) = path.strip_prefix("/-/npm/") {
        (r, true)
    } else if let Some(r) = path.strip_prefix("/index/") {
        (r, false)
    } else if let Some(r) = path.strip_prefix("/api/v1/packages/") {
        (r, false)
    } else {
        return None;
    };
    let luat_api = path.starts_with("/api/v1/packages/");
    let segments: Vec<String> = rest
        .split('/')
        .map(decode_segment)
        .collect::<Option<Vec<_>>>()?;
    if segments.iter().any(String::is_empty) {
        return None;
    }
    let seg = |i: usize| segments.get(i).map(String::as_str);

    let name = if npm {
        let (name, tail) = if seg(0)?.starts_with('@') && !seg(0)?.contains('/') {
            (format!("{}/{}", seg(0)?, seg(1)?), 2)
        } else {
            (seg(0)?.to_string(), 1)
        };
        match segments.len() - tail {
            0 => {}
            2 if seg(tail) == Some("-") => {}
            _ => return None,
        }
        // npm stores `@scope/name` as `scope__name`; a name containing `__`
        // could address another namespace's directory.
        if name.contains("__") {
            return None;
        }
        name
    } else {
        // Luat names are always `@scope/name`, in exactly these shapes.
        if segments.iter().any(|s| s.contains('/')) || !seg(0)?.starts_with('@') {
            return None;
        }
        let valid = if luat_api {
            match segments.len() {
                2 | 3 => true,
                4 => matches!(seg(3), Some("download" | "yank" | "unyank")),
                _ => false,
            }
        } else {
            segments.len() == 2
        };
        if !valid {
            return None;
        }
        format!("{}/{}", seg(0)?, seg(1)?)
    };
    Some(name)
}

/// Paths a scoped token may use without naming a package (search results are
/// filtered by the handlers, the others reveal nothing).
fn is_package_free_path(path: &str) -> bool {
    matches!(
        path,
        "/-/ping" | "/-/whoami" | "/-/v1/search" | "/api/v1/packages" | "/api/v1/me"
    )
}

/// Enforces a token's scope (see `RegistryToken::scope`). Runs inside
/// [`auth_middleware`], which supplies the token.
///
/// A scoped token is limited to npm and Luat package names it covers, on every
/// read and publish. Other formats (container images, crates, Maven) are not
/// scope-aware, so a scoped token is refused there rather than silently
/// allowed to bypass its scope.
pub async fn scope_middleware(request: Request, next: Next) -> Response {
    let token = request.extensions().get::<AuthenticatedToken>().cloned();
    let Some(AuthenticatedToken(token)) = token.filter(|t| t.0.is_scoped()) else {
        return next.run(request).await;
    };
    let path = request.uri().path().to_string();
    let luat = crate::luat::is_luat_path(&path);
    if is_package_free_path(&path) {
        return next.run(request).await;
    }
    match scoped_package(&path) {
        Some(name) if token.allows_package(&name) => next.run(request).await,
        Some(_) => {
            warn!(token_id = %token.id, "auth: package outside token scope");
            forbidden_response("token scope does not include this package", luat)
        }
        None => {
            warn!(token_id = %token.id, "auth: scoped token used on an unscoped format");
            forbidden_response("scoped tokens are limited to npm and Luat packages", luat)
        }
    }
}

/// Hash a plaintext token with Argon2id.
pub fn hash_token(plaintext: &str) -> String {
    token_hash::hash_token(plaintext).expect("Argon2id hashing failed")
}

/// Extract the lookup prefix from a plaintext token.
pub fn token_prefix(plaintext: &str) -> String {
    token_hash::token_prefix(plaintext)
}

/// Determine the required permission based on the HTTP method.
///
/// Luat yank is a `DELETE` but is "authenticated like publish" by the Luat
/// protocol (nothing is deleted), so it needs `Push`, not `Admin`.
fn required_permission(method: &Method, path: &str) -> RegistryPermission {
    if crate::luat::is_luat_path(path) && *method == Method::DELETE {
        return RegistryPermission::Push;
    }
    match *method {
        Method::GET | Method::HEAD => RegistryPermission::Pull,
        Method::PUT | Method::POST | Method::PATCH => RegistryPermission::Push,
        Method::DELETE => RegistryPermission::Admin,
        _ => RegistryPermission::Admin,
    }
}

pub async fn auth_middleware(request: Request, next: Next) -> Response {
    // Skip auth for /v2/ version check endpoint (OCI spec requires unauthenticated access)
    if request.uri().path() == "/v2/" {
        return next.run(request).await;
    }

    let auth = match request.extensions().get::<RegistryAuth>() {
        Some(a) => a.clone(),
        None => return next.run(request).await,
    };

    let metrics = request.extensions().get::<RegistryMetrics>().cloned();
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    // Identity endpoints are GETs that must still see a token, even on a
    // public registry: their whole answer is "who does this token belong to".
    let is_read =
        matches!(method, Method::GET | Method::HEAD) && !crate::luat::is_identity_path(&path);
    // Luat clients expect `{"error": "..."}` bodies; every other format keeps
    // the OCI-style error shape it always had.
    let luat = crate::luat::is_luat_path(&path);

    debug!(%method, %path, "auth: processing request");

    let tenant_ctx = request.extensions().get::<TenantContext>().cloned();

    let tenant_id = tenant_ctx
        .as_ref()
        .map(|t| t.tenant_id.as_str())
        .unwrap_or("unknown");

    // A Public registry serves READS with no token. Writes always fall through to
    // the token path below. `Authenticated`/`Private` also fall through — their
    // breadth is enforced at token issuance, not here — so from muli's side they
    // are "a valid tenant token is required", exactly as before this feature.
    if is_read {
        let visibility = match &auth.visibility_store {
            Some(store) => store
                .get_visibility(tenant_id)
                .await
                .ok()
                .flatten()
                .unwrap_or(auth.default_visibility),
            None => auth.default_visibility,
        };
        if visibility == RegistryVisibilityLevel::Public {
            debug!(tenant_id, "auth: anonymous read allowed (public registry)");
            return next.run(request).await;
        }
    }

    // Extract token (Bearer, Basic, or raw)
    let plaintext = match extract_any_token(request.headers()) {
        Some(t) => t,
        None => {
            warn!(%path, tenant_id, "auth: no token in request");
            if let Some(metrics) = &metrics {
                metrics.record_auth_failure(tenant_id, "missing_token");
            }
            return unauthorized_response("missing_token", luat);
        }
    };

    // Prefix lookup + Argon2id verify
    let prefix = token_hash::token_prefix(&plaintext);
    let token = match auth.token_store.get_token_by_prefix(&prefix).await {
        Ok(Some(t)) => {
            let hash = t.token_hash.clone();
            let pt = plaintext.clone();
            let valid = tokio::task::spawn_blocking(move || token_hash::verify_token(&pt, &hash))
                .await
                .unwrap_or(false);
            if !valid {
                warn!(
                    tenant_id,
                    "auth: token prefix matched but Argon2id verification failed"
                );
                if let Some(metrics) = &metrics {
                    metrics.record_auth_failure(tenant_id, "invalid_token");
                }
                return unauthorized_response("token_not_found", luat);
            }
            t
        }
        Ok(None) => {
            warn!(tenant_id, "auth: token prefix not found in store");
            if let Some(metrics) = &metrics {
                metrics.record_auth_failure(tenant_id, "invalid_token");
            }
            return unauthorized_response("token_not_found", luat);
        }
        Err(e) => {
            warn!(tenant_id, error = %e, "auth: token store lookup failed");
            if let Some(metrics) = &metrics {
                metrics.record_auth_failure(tenant_id, "store_error");
            }
            return unauthorized_response("store_error", luat);
        }
    };

    // Check token validity (expiration and revocation)
    if !token.is_valid() {
        let reason = if token.revoked {
            "revoked_token"
        } else {
            "expired_token"
        };
        warn!(tenant_id, token_id = %token.id, reason, "auth: token invalid");
        if let Some(metrics) = &metrics {
            metrics.record_auth_failure(tenant_id, reason);
        }
        return unauthorized_response(reason, luat);
    }

    // A suspended user's tokens are refused exactly like unknown ones, so the
    // response does not reveal that the account exists.
    if auth.token_user_suspended(&token).await {
        warn!(tenant_id, "auth: token refused");
        if let Some(metrics) = &metrics {
            metrics.record_auth_failure(tenant_id, "invalid_token");
        }
        return unauthorized_response("token_not_found", luat);
    }

    // Verify tenant_id matches
    if let Some(ctx) = &tenant_ctx
        && token.tenant_id != ctx.tenant_id
    {
        warn!(request_tenant = tenant_id, token_tenant = %token.tenant_id, "auth: tenant mismatch");
        if let Some(metrics) = &metrics {
            metrics.record_auth_failure(tenant_id, "tenant_mismatch");
        }
        return forbidden_response("token does not belong to this tenant", luat);
    }

    // Check permission
    let required = required_permission(&method, &path);
    // The identity endpoint only answers "whose token is this", so any valid
    // tenant token may ask, whatever its permissions.
    if !crate::luat::is_identity_path(&path) && !token.has_permission(required) {
        warn!(tenant_id, required = ?required, "auth: insufficient permission");
        if let Some(metrics) = &metrics {
            metrics.record_auth_failure(tenant_id, "insufficient_permission");
        }
        return forbidden_response("insufficient permissions", luat);
    }

    let mut request = request;
    request.extensions_mut().insert(AuthenticatedToken(token));
    next.run(request).await
}

fn unauthorized_response(reason: &str, luat: bool) -> Response {
    if luat {
        let mut resp = crate::common::error_json(
            StatusCode::UNAUTHORIZED,
            &format!("authentication required ({reason})"),
        );
        resp.headers_mut().insert(
            "WWW-Authenticate",
            axum::http::HeaderValue::from_static("Bearer realm=\"muli-registry\""),
        );
        return resp;
    }
    let body = serde_json::json!({
        "errors": [{
            "code": "UNAUTHORIZED",
            "message": "authentication required",
            "detail": reason
        }]
    });
    (
        StatusCode::UNAUTHORIZED,
        [("WWW-Authenticate", "Basic realm=\"muli-registry\"")],
        axum::Json(body),
    )
        .into_response()
}

fn forbidden_response(message: &str, luat: bool) -> Response {
    if luat {
        return crate::common::error_json(StatusCode::FORBIDDEN, message);
    }
    let body = serde_json::json!({
        "errors": [{
            "code": "DENIED",
            "message": message,
            "detail": null
        }]
    });
    (StatusCode::FORBIDDEN, axum::Json(body)).into_response()
}

#[cfg(test)]
#[path = "auth_tests.rs"]
mod tests;
