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
//! The lock lives in this process. Run one registry process per data
//! directory (as already required for the Luat write lock).

use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;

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

/// Held by a move on one tenant's namespace.
#[derive(Debug)]
pub struct MoveGuard {
    tenant: String,
    bare: String,
    scope_only: bool,
}

impl Drop for MoveGuard {
    fn drop(&mut self) {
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
}

/// Take the move lock for `bare` (without `@`) of `tenant`, then wait for
/// writes already in flight to finish.
pub async fn begin_move(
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
    let guard = MoveGuard {
        tenant: tenant.to_string(),
        bare: bare.to_string(),
        scope_only,
    };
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
