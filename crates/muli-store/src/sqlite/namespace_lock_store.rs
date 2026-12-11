// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! SQLite store for registry namespace move locks (shared database).

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use muli_core::error::Result;
use muli_core::registry::namespace_lock::NamespaceLock;
use muli_core::traits::NamespaceLockStore;

use super::factory::SqliteStoreFactory;
use super::util::{dt_to_ms, store_err};

fn ms_to_dt(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

pub struct SqliteNamespaceLockStore {
    factory: Arc<SqliteStoreFactory>,
}

impl SqliteNamespaceLockStore {
    pub fn new(factory: Arc<SqliteStoreFactory>) -> Self {
        Self { factory }
    }
}

fn read_locks(
    c: &rusqlite::Connection,
    tenant_id: &str,
    now_ms: i64,
) -> rusqlite::Result<Vec<NamespaceLock>> {
    let mut stmt = c.prepare(
        "SELECT namespace, scope_only, holder, expires_at FROM namespace_locks
         WHERE tenant_id = ?1 AND expires_at > ?2",
    )?;
    let rows = stmt.query_map(rusqlite::params![tenant_id, now_ms], |row| {
        Ok(NamespaceLock {
            tenant_id: tenant_id.to_string(),
            namespace: row.get(0)?,
            scope_only: row.get::<_, i64>(1)? != 0,
            holder: row.get(2)?,
            expires_at: ms_to_dt(row.get(3)?),
        })
    })?;
    rows.collect()
}

#[async_trait]
impl NamespaceLockStore for SqliteNamespaceLockStore {
    async fn try_acquire(&self, lock: &NamespaceLock) -> Result<bool> {
        let conn = self.factory.global_conn();
        let lock = lock.clone();
        conn.call(move |c| {
            // One immediate transaction: the check and the insert cannot
            // interleave with another process taking an overlapping lock.
            let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let now_ms = dt_to_ms(Utc::now());
            let taken = read_locks(&tx, &lock.tenant_id, now_ms)?
                .iter()
                .any(|other| other.holder != lock.holder && other.overlaps(&lock));
            if taken {
                return Ok(false);
            }
            tx.execute(
                "DELETE FROM namespace_locks WHERE tenant_id = ?1 AND expires_at <= ?2",
                rusqlite::params![lock.tenant_id, now_ms],
            )?;
            tx.execute(
                "INSERT INTO namespace_locks (tenant_id, namespace, scope_only, holder, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(tenant_id, namespace, holder)
                 DO UPDATE SET scope_only = excluded.scope_only, expires_at = excluded.expires_at",
                rusqlite::params![
                    lock.tenant_id,
                    lock.namespace,
                    lock.scope_only as i64,
                    lock.holder,
                    dt_to_ms(lock.expires_at)
                ],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .await
        .map_err(store_err)
    }

    async fn renew(
        &self,
        tenant_id: &str,
        namespace: &str,
        holder: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<bool> {
        let conn = self.factory.global_conn();
        let (t, n, h) = (
            tenant_id.to_string(),
            namespace.to_string(),
            holder.to_string(),
        );
        conn.call(move |c| {
            let changed = c.execute(
                "UPDATE namespace_locks SET expires_at = ?4
                 WHERE tenant_id = ?1 AND namespace = ?2 AND holder = ?3",
                rusqlite::params![t, n, h, dt_to_ms(expires_at)],
            )?;
            Ok(changed > 0)
        })
        .await
        .map_err(store_err)
    }

    async fn release(&self, tenant_id: &str, namespace: &str, holder: &str) -> Result<()> {
        let conn = self.factory.global_conn();
        let (t, n, h) = (
            tenant_id.to_string(),
            namespace.to_string(),
            holder.to_string(),
        );
        conn.call(move |c| {
            c.execute(
                "DELETE FROM namespace_locks WHERE tenant_id = ?1 AND namespace = ?2 AND holder = ?3",
                rusqlite::params![t, n, h],
            )?;
            Ok(())
        })
        .await
        .map_err(store_err)
    }

    async fn active(&self, tenant_id: &str) -> Result<Vec<NamespaceLock>> {
        let conn = self.factory.global_conn();
        let t = tenant_id.to_string();
        conn.call(move |c| Ok(read_locks(c, &t, dt_to_ms(Utc::now()))?))
            .await
            .map_err(store_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lock(tenant: &str, ns: &str, holder: &str, secs: i64) -> NamespaceLock {
        NamespaceLock {
            tenant_id: tenant.into(),
            namespace: ns.into(),
            scope_only: false,
            holder: holder.into(),
            expires_at: Utc::now() + chrono::Duration::seconds(secs),
        }
    }

    async fn store() -> (SqliteNamespaceLockStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let factory = SqliteStoreFactory::new(dir.path()).await.unwrap();
        (SqliteNamespaceLockStore::new(factory), dir)
    }

    #[tokio::test]
    async fn a_second_holder_is_refused_until_release_or_expiry() {
        let (s, _d) = store().await;
        assert!(s.try_acquire(&lock("t", "acme", "a", 60)).await.unwrap());
        // Same holder refreshes; another holder (also on an overlapping name)
        // is refused; another tenant is independent.
        assert!(s.try_acquire(&lock("t", "acme", "a", 60)).await.unwrap());
        assert!(!s.try_acquire(&lock("t", "acme", "b", 60)).await.unwrap());
        assert!(
            !s.try_acquire(&lock("t", "acme.tools", "b", 60))
                .await
                .unwrap()
        );
        assert!(s.try_acquire(&lock("u", "acme", "b", 60)).await.unwrap());
        assert!(s.try_acquire(&lock("t", "other", "b", 60)).await.unwrap());
        assert_eq!(s.active("t").await.unwrap().len(), 2);

        s.release("t", "acme", "a").await.unwrap();
        assert!(s.try_acquire(&lock("t", "acme", "b", 60)).await.unwrap());

        // An expired lock no longer blocks and is not active.
        assert!(s.try_acquire(&lock("t", "old", "a", -5)).await.unwrap());
        assert!(s.try_acquire(&lock("t", "old", "b", 60)).await.unwrap());
        assert!(
            s.active("t")
                .await
                .unwrap()
                .iter()
                .all(|l| l.namespace != "old" || l.holder == "b")
        );
    }

    #[tokio::test]
    async fn renew_only_works_for_the_holder() {
        let (s, _d) = store().await;
        s.try_acquire(&lock("t", "acme", "a", 1)).await.unwrap();
        let later = Utc::now() + chrono::Duration::seconds(120);
        assert!(s.renew("t", "acme", "a", later).await.unwrap());
        assert!(!s.renew("t", "acme", "b", later).await.unwrap());
        assert!(!s.renew("t", "missing", "a", later).await.unwrap());
        assert!(
            s.active("t").await.unwrap()[0].expires_at
                > Utc::now() + chrono::Duration::seconds(100)
        );
    }
}
