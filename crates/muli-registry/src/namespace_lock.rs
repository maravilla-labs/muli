// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Per-(tenant, namespace) lock held while a namespace is moved between
//! tenants (see [`crate::namespace_move`]).
//!
//! Writes that change a package (npm publish, Luat publish / yank / unyank,
//! Maven deploy) take a [`WriteGuard`] for the package's namespace and tenant.
//! While a move holds the namespace of that tenant, they are refused with
//! `423 Locked` ("retry"); a move waits for writes already in flight before it
//! starts copying, so a package never changes under the move.
//!
//! The lock is a row in the shared database ([`NamespaceLockStore`]), so every
//! registry process sees it; the move renews it while it runs and it expires by
//! itself if the process dies. Writes already in flight are drained per
//! process only: another process may finish a write that passed its check just
//! before the row appeared (the move's verification step catches a package
//! that changed meanwhile).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use axum::Extension;
use axum::http::StatusCode;
use axum::response::Response;
use chrono::Utc;
use muli_core::registry::namespace_lock::NamespaceLock;
use muli_core::traits::NamespaceLockStore;
use tracing::warn;

use crate::common::error_json;

/// What a write touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// An npm or Luat scope, without the `@`.
    Scope(String),
    /// A Maven group id.
    Group(String),
}

#[derive(Debug, Clone)]
struct Moving {
    tenant: String,
    /// Namespace without `@`.
    bare: String,
    /// `@acme`: npm and Luat scope only (no Maven groups).
    scope_only: bool,
}

impl Moving {
    fn covers(&self, tenant: &str, target: &Target) -> bool {
        if self.tenant != tenant {
            return false;
        }
        match target {
            Target::Scope(s) => *s == self.bare,
            Target::Group(g) => {
                !self.scope_only
                    && (*g == self.bare
                        || g.strip_prefix(&self.bare)
                            .is_some_and(|rest| rest.starts_with('.')))
            }
        }
    }
}

#[derive(Default)]
struct State {
    moving: Vec<Moving>,
    writers: Vec<(String, Target)>,
}

fn state() -> MutexGuard<'static, State> {
    static STATE: OnceLock<Mutex<State>> = OnceLock::new();
    STATE
        .get_or_init(|| Mutex::new(State::default()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// The shared lock store as handlers receive it.
pub type LockStore = Option<Extension<Arc<dyn NamespaceLockStore>>>;

/// How long a move's lock row lives without renewal.
const LOCK_TTL: Duration = Duration::from_secs(60);
/// How often a running move renews its row.
const RENEW_EVERY: Duration = Duration::from_secs(15);

/// The response for a write refused because its namespace is being moved.
pub fn locked_response() -> Response {
    error_json(
        StatusCode::LOCKED,
        "namespace is being moved, retry shortly",
    )
}

/// Held by a write while it changes a package.
#[derive(Debug)]
pub struct WriteGuard {
    entry: Option<(String, Target)>,
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            let mut st = state();
            if let Some(i) = st.writers.iter().position(|w| *w == entry) {
                st.writers.swap_remove(i);
            }
        }
    }
}

/// Register a write to `target` in `tenant`, or refuse it with 423 while a
/// move holds that namespace.
#[allow(clippy::result_large_err)] // a Response, built once per refused request
pub fn begin_write(tenant: &str, target: Target) -> Result<WriteGuard, Response> {
    let mut st = state();
    if st.moving.iter().any(|m| m.covers(tenant, &target)) {
        return Err(locked_response());
    }
    let entry = (tenant.to_string(), target);
    st.writers.push(entry.clone());
    Ok(WriteGuard { entry: Some(entry) })
}

/// Like [`begin_write`], and also refused while a move on ANY registry process
/// holds a lock row for the namespace. A store that cannot be read refuses the
/// write (503) rather than risk writing into a namespace being moved.
pub async fn begin_write_shared(
    locks: &LockStore,
    tenant: &str,
    target: Target,
) -> Result<WriteGuard, Response> {
    let guard = begin_write(tenant, target.clone())?;
    let Some(Extension(store)) = locks else {
        return Ok(guard);
    };
    match store.active(tenant).await {
        Ok(active) => {
            let covered = active.iter().any(|l| match &target {
                Target::Scope(s) => l.covers_scope(s),
                Target::Group(g) => l.covers_group(g),
            });
            if covered {
                Err(locked_response())
            } else {
                Ok(guard)
            }
        }
        Err(e) => {
            warn!(error = %e, "namespace lock state unavailable; refusing write");
            Err(error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "namespace lock state unavailable, retry shortly",
            ))
        }
    }
}

/// Held by a move on one tenant's namespace.
pub struct MoveGuard {
    tenant: String,
    bare: String,
    scope_only: bool,
    remote: Option<Remote>,
}

struct Remote {
    store: Arc<dyn NamespaceLockStore>,
    holder: String,
    renewer: tokio::task::JoinHandle<()>,
    /// Set once the row is known to be gone (renewal said so, or no renewal
    /// succeeded for a whole TTL, after which another process may hold it).
    lost: Arc<AtomicBool>,
    last_ok: Arc<Mutex<Instant>>,
}

fn mark_ok(last_ok: &Mutex<Instant>) {
    *last_ok.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
}

impl std::fmt::Debug for MoveGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoveGuard")
            .field("tenant", &self.tenant)
            .field("namespace", &self.bare)
            .field("shared", &self.remote.is_some())
            .finish()
    }
}

impl MoveGuard {
    /// Whether the move still holds its shared lock, confirmed with the store
    /// right now. `false` means the row was lost, or it could not be renewed
    /// for longer than its lifetime (so it may have expired and another
    /// process may be writing): the move must stop before changing anything
    /// else. Always `true` without a shared store.
    pub async fn still_held(&self) -> bool {
        let Some(remote) = &self.remote else {
            return true;
        };
        if remote.lost.load(Ordering::SeqCst) {
            return false;
        }
        let until = Utc::now() + chrono::Duration::from_std(LOCK_TTL).unwrap_or_default();
        match remote
            .store
            .renew(&self.tenant, &self.bare, &remote.holder, until)
            .await
        {
            Ok(true) => {
                mark_ok(&remote.last_ok);
                true
            }
            Ok(false) => {
                remote.lost.store(true, Ordering::SeqCst);
                false
            }
            Err(e) => {
                warn!(error = %e, "failed to confirm the namespace lock row");
                let age = remote
                    .last_ok
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .elapsed();
                if age >= LOCK_TTL {
                    remote.lost.store(true, Ordering::SeqCst);
                    false
                } else {
                    true
                }
            }
        }
    }

    /// Release the shared row now (also done, in the background, on drop).
    pub async fn release(mut self) {
        if let Some(remote) = self.remote.take() {
            remote.renewer.abort();
            if let Err(e) = remote
                .store
                .release(&self.tenant, &self.bare, &remote.holder)
                .await
            {
                warn!(error = %e, "failed to release the namespace lock row (it will expire)");
            }
        }
    }
}

impl Drop for MoveGuard {
    fn drop(&mut self) {
        if let Some(remote) = self.remote.take() {
            remote.renewer.abort();
            let (tenant, bare) = (self.tenant.clone(), self.bare.clone());
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = remote.store.release(&tenant, &bare, &remote.holder).await;
                });
            }
        }
        let mut st = state();
        if let Some(i) = st.moving.iter().position(|m| {
            m.tenant == self.tenant && m.bare == self.bare && m.scope_only == self.scope_only
        }) {
            st.moving.swap_remove(i);
        }
    }
}

/// Why a move could not take the lock.
#[derive(Debug, PartialEq, Eq)]
pub enum LockError {
    /// Another move holds an overlapping namespace of the tenant.
    AlreadyMoving,
    /// Writes already in flight did not finish in time.
    WritersBusy,
    /// The shared lock store failed.
    Store(String),
}

/// Take the move lock for `bare` (without `@`) of `tenant`, then wait for
/// writes already in flight to finish.
pub async fn begin_move(
    locks: Option<Arc<dyn NamespaceLockStore>>,
    tenant: &str,
    bare: &str,
    scope_only: bool,
    wait: Duration,
) -> Result<MoveGuard, LockError> {
    let mine = Moving {
        tenant: tenant.to_string(),
        bare: bare.to_string(),
        scope_only,
    };
    {
        let mut st = state();
        let overlaps = st.moving.iter().any(|m| {
            m.tenant == mine.tenant
                && (m.bare == mine.bare
                    || m.bare.starts_with(&format!("{}.", mine.bare))
                    || mine.bare.starts_with(&format!("{}.", m.bare)))
        });
        if overlaps {
            return Err(LockError::AlreadyMoving);
        }
        st.moving.push(mine.clone());
    }
    let mut guard = MoveGuard {
        tenant: tenant.to_string(),
        bare: bare.to_string(),
        scope_only,
        remote: None,
    };
    if let Some(store) = locks {
        let holder = uuid::Uuid::new_v4().to_string();
        let row = NamespaceLock {
            tenant_id: tenant.to_string(),
            namespace: bare.to_string(),
            scope_only,
            holder: holder.clone(),
            expires_at: Utc::now() + chrono::Duration::from_std(LOCK_TTL).unwrap_or_default(),
        };
        match store.try_acquire(&row).await {
            Ok(true) => {}
            Ok(false) => return Err(LockError::AlreadyMoving),
            Err(e) => return Err(LockError::Store(e.to_string())),
        }
        let lost = Arc::new(AtomicBool::new(false));
        let last_ok = Arc::new(Mutex::new(Instant::now()));
        let renewer = {
            let (store, tenant, bare, holder) = (
                store.clone(),
                tenant.to_string(),
                bare.to_string(),
                holder.clone(),
            );
            let (lost, last_ok) = (lost.clone(), last_ok.clone());
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(RENEW_EVERY).await;
                    let until =
                        Utc::now() + chrono::Duration::from_std(LOCK_TTL).unwrap_or_default();
                    match store.renew(&tenant, &bare, &holder, until).await {
                        Ok(true) => mark_ok(&last_ok),
                        Ok(false) => {
                            warn!(tenant, namespace = bare, "namespace lock row was lost");
                            lost.store(true, Ordering::SeqCst);
                        }
                        Err(e) => {
                            warn!(error = %e, "failed to renew the namespace lock row");
                            let age = last_ok.lock().unwrap_or_else(|e| e.into_inner()).elapsed();
                            if age >= LOCK_TTL {
                                lost.store(true, Ordering::SeqCst);
                            }
                        }
                    }
                }
            })
        };
        guard.remote = Some(Remote {
            store,
            holder,
            renewer,
            lost,
            last_ok,
        });
    }
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let busy = state()
            .writers
            .iter()
            .any(|(t, target)| mine.covers(t, target));
        if !busy {
            return Ok(guard);
        }
        if tokio::time::Instant::now() >= deadline {
            // `guard` drops here and releases the namespace again.
            return Err(LockError::WritersBusy);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
