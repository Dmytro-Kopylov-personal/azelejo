use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::simulation::TickEpochRecord;
use serde_json;

pub const TICK_HISTORY_CAPACITY: usize = 500;

/// Ring buffer backend for `/tick-history` and invariant checks.
pub trait TickEpochHistory: Send {
    fn push(&mut self, record: TickEpochRecord);

    /// All records in ascending epoch order.
    fn all(&self) -> Vec<TickEpochRecord>;

    fn latest(&self, limit: usize) -> Vec<TickEpochRecord>;
}

pub type TickHistoryHandle = Arc<tokio::sync::Mutex<Box<dyn TickEpochHistory>>>;

pub fn new_memory_tick_history() -> TickHistoryHandle {
    Arc::new(tokio::sync::Mutex::new(Box::new(TickHistory::new())))
}

pub fn new_sqlite_tick_history(
    conn: Arc<Mutex<rusqlite::Connection>>,
) -> Result<TickHistoryHandle> {
    SqliteTickEpochHistory::open(Arc::clone(&conn))?;
    Ok(Arc::new(tokio::sync::Mutex::new(Box::new(
        SqliteTickEpochHistory { conn },
    ))))
}

/// Ring buffer stored in RAM only.
pub struct TickHistory {
    records: VecDeque<TickEpochRecord>,
}

impl TickHistory {
    pub fn new() -> Self {
        Self {
            records: VecDeque::with_capacity(TICK_HISTORY_CAPACITY),
        }
    }
}

impl Default for TickHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl TickEpochHistory for TickHistory {
    fn push(&mut self, record: TickEpochRecord) {
        if self.records.len() >= TICK_HISTORY_CAPACITY {
            self.records.pop_front();
        }
        self.records.push_back(record);
    }

    fn all(&self) -> Vec<TickEpochRecord> {
        self.records.iter().cloned().collect()
    }

    fn latest(&self, limit: usize) -> Vec<TickEpochRecord> {
        let skip = self.records.len().saturating_sub(limit);
        self.records.iter().skip(skip).cloned().collect()
    }
}

/// Persists epoch records into the sandbox SQLite file (survives restarts).
pub struct SqliteTickEpochHistory {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteTickEpochHistory {
    pub fn open(conn: Arc<Mutex<rusqlite::Connection>>) -> Result<()> {
        {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            db.execute_batch(
                r"
            CREATE TABLE IF NOT EXISTS tick_epoch_history (
              epoch INTEGER PRIMARY KEY NOT NULL,
              payload BLOB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tick_epoch_history_epoch_desc
              ON tick_epoch_history (epoch DESC);
            ",
            )
            .map_err(|e| AzulejosError::Storage(format!("tick_epoch_history schema: {e}")))?;
        }
        Ok(())
    }

    fn trim_excess_locked(db: &rusqlite::Connection) -> std::result::Result<(), rusqlite::Error> {
        let count: i64 = db.query_row("SELECT COUNT(*) FROM tick_epoch_history", [], |row| {
            row.get(0)
        })?;
        if count > TICK_HISTORY_CAPACITY as i64 {
            let trim = count - TICK_HISTORY_CAPACITY as i64;
            db.execute(
                "DELETE FROM tick_epoch_history WHERE epoch IN (
                     SELECT epoch FROM tick_epoch_history ORDER BY epoch ASC LIMIT ?1)",
                rusqlite::params![trim],
            )?;
        }
        Ok(())
    }

    pub fn load_all_blocking(
        conn: &Arc<Mutex<rusqlite::Connection>>,
    ) -> Result<Vec<TickEpochRecord>> {
        let arc = Arc::clone(conn);
        let db = arc
            .lock()
            .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
        let mut stmt = db
            .prepare("SELECT payload FROM tick_epoch_history ORDER BY epoch ASC")
            .map_err(|e| AzulejosError::Storage(format!("tick history stmt: {e}")))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, Vec<u8>>(0))
            .map_err(|e| AzulejosError::Storage(format!("tick history q: {e}")))?;
        Ok(rows
            .filter_map(|r| r.ok())
            .filter_map(|b| serde_json::from_slice(&b).ok())
            .collect())
    }
}

impl TickEpochHistory for SqliteTickEpochHistory {
    fn push(&mut self, record: TickEpochRecord) {
        let blob = match serde_json::to_vec(&record) {
            Ok(b) => b,
            Err(e) => {
                tracing::error!(epoch = record.epoch, error = %e, "tick history serialize failed");
                return;
            }
        };
        let epoch = i64::try_from(record.epoch).unwrap_or(i64::MAX);
        let conn = Arc::clone(&self.conn);
        let result: std::result::Result<(), String> = (|| {
            let db = conn
                .lock()
                .map_err(|_| "sqlite mutex poisoned".to_string())?;
            db.execute(
                "INSERT OR REPLACE INTO tick_epoch_history (epoch, payload) VALUES (?1, ?2)",
                rusqlite::params![epoch, blob],
            )
            .map_err(|e| e.to_string())?;
            Self::trim_excess_locked(&db).map_err(|e| e.to_string())?;
            Ok(())
        })();
        if let Err(ref e) = result {
            tracing::error!(epoch = record.epoch, error = %e, "tick history sqlite write failed");
        }
    }

    fn all(&self) -> Vec<TickEpochRecord> {
        Self::load_all_blocking(&self.conn).unwrap_or_default()
    }

    fn latest(&self, limit: usize) -> Vec<TickEpochRecord> {
        let conn = Arc::clone(&self.conn);
        match (|| -> Result<Vec<TickEpochRecord>> {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            let mut stmt = db
                .prepare("SELECT payload FROM tick_epoch_history ORDER BY epoch DESC LIMIT ?1")
                .map_err(|e| AzulejosError::Storage(format!("tick history stmt: {e}")))?;
            let lim = i64::try_from(limit).unwrap_or(i64::MAX);
            let rows = stmt
                .query_map(rusqlite::params![lim], |row| row.get::<_, Vec<u8>>(0))
                .map_err(|e| AzulejosError::Storage(format!("tick history q: {e}")))?;
            let mut v: Vec<TickEpochRecord> = rows
                .filter_map(|r| r.ok())
                .filter_map(|b| serde_json::from_slice(&b).ok())
                .collect();
            v.reverse();
            Ok(v)
        })() {
            Ok(v) => v,
            Err(e) => {
                tracing::error!(error = %e, "tick history latest read failed");
                Vec::new()
            }
        }
    }
}
