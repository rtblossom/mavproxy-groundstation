use std::path::Path;
use std::sync::Arc;

use rusqlite::Connection;
use tokio::sync::Mutex;

use crate::model::RawRow;

pub mod claim;
pub mod insert;
pub mod schema;

/// Async facade over a single SQLite connection. All operations dispatch onto
/// a blocking pool so the Tokio runtime is never blocked on disk IO.
#[derive(Clone)]
pub struct Queue {
    conn: Arc<Mutex<Connection>>,
}

#[derive(Debug, Clone, Default)]
pub struct StateCounts {
    pub queued: u64,
    pub sending: u64,
    pub failed: u64,
}

#[derive(Debug)]
pub struct QueuedRow {
    pub id: i64,
    pub row: RawRow,
}

impl Queue {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let mut conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        schema::migrate(&mut conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn insert_batch(&self, rows: Vec<RawRow>) -> anyhow::Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            insert::insert_batch(&mut guard, &rows)
        })
        .await??;
        Ok(())
    }

    pub async fn claim_batch(
        &self,
        worker_id: String,
        limit: usize,
    ) -> anyhow::Result<Vec<QueuedRow>> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            claim::claim_batch(&mut guard, &worker_id, limit)
        })
        .await?
    }

    pub async fn ack_batch(&self, ids: Vec<i64>) -> anyhow::Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            claim::ack_batch(&mut guard, &ids)
        })
        .await??;
        Ok(())
    }

    pub async fn mark_failed(&self, ids: Vec<i64>, error: String) -> anyhow::Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            claim::mark_failed(&mut guard, &ids, &error)
        })
        .await??;
        Ok(())
    }

    pub async fn requeue_failed(&self, max_retries: u32) -> anyhow::Result<usize> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.blocking_lock();
            claim::requeue_failed(&mut guard, max_retries)
        })
        .await?
    }

    pub async fn count_by_state(&self) -> anyhow::Result<StateCounts> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let guard = conn.blocking_lock();
            claim::count_by_state(&guard)
        })
        .await?
    }

    pub async fn vacuum(&self) -> anyhow::Result<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let guard = conn.blocking_lock();
            guard.execute_batch(
                "PRAGMA wal_checkpoint(TRUNCATE); PRAGMA incremental_vacuum;",
            )?;
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(())
    }
}

pub(crate) fn fmt_ts(ts: time::OffsetDateTime) -> String {
    ts.format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

pub(crate) fn parse_ts(s: &str) -> Option<time::OffsetDateTime> {
    time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
}
