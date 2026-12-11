// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! In-memory registry namespace move locks, for tests.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use muli_core::error::Result;
use muli_core::registry::namespace_lock::NamespaceLock;
use muli_core::traits::NamespaceLockStore;

#[derive(Debug, Clone, Default)]
pub struct MemoryNamespaceLockStore {
    locks: Arc<Mutex<Vec<NamespaceLock>>>,
}

impl MemoryNamespaceLockStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl NamespaceLockStore for MemoryNamespaceLockStore {
    async fn try_acquire(&self, lock: &NamespaceLock) -> Result<bool> {
        let mut locks = self.locks.lock().unwrap();
        let now = Utc::now();
        locks.retain(|l| l.is_active(now));
        if locks
            .iter()
            .any(|l| l.holder != lock.holder && l.overlaps(lock))
        {
            return Ok(false);
        }
        locks.retain(|l| {
            !(l.tenant_id == lock.tenant_id
                && l.namespace == lock.namespace
                && l.holder == lock.holder)
        });
        locks.push(lock.clone());
        Ok(true)
    }

    async fn renew(
        &self,
        tenant_id: &str,
        namespace: &str,
        holder: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<bool> {
        let mut locks = self.locks.lock().unwrap();
        match locks
            .iter_mut()
            .find(|l| l.tenant_id == tenant_id && l.namespace == namespace && l.holder == holder)
        {
            Some(l) => {
                l.expires_at = expires_at;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    async fn release(&self, tenant_id: &str, namespace: &str, holder: &str) -> Result<()> {
        self.locks.lock().unwrap().retain(|l| {
            !(l.tenant_id == tenant_id && l.namespace == namespace && l.holder == holder)
        });
        Ok(())
    }

    async fn active(&self, tenant_id: &str) -> Result<Vec<NamespaceLock>> {
        let now = Utc::now();
        Ok(self
            .locks
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.tenant_id == tenant_id && l.is_active(now))
            .cloned()
            .collect())
    }
}
