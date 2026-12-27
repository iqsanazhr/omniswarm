use std::fs;
use std::path::Path;

use rusqlite::{Connection, params};
use thiserror::Error;

pub const SCHEMA_VERSION: i64 = 2;

const SCHEMA_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS skills_meta (
    name        TEXT PRIMARY KEY,
    root_kind   TEXT NOT NULL,
    trust_tier  TEXT NOT NULL,
    path        TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL,
    mtime_ns    INTEGER NOT NULL,
    size_bytes  INTEGER NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS skills_fts USING fts5(
    name,
    description,
    tokenize='porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS skills_trigram USING fts5(
    name,
    description,
    tokenize='trigram'
);

CREATE TABLE IF NOT EXISTS context_blobs (
    ref_id     TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    source     TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    byte_len   INTEGER NOT NULL,
    content    TEXT NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS context_fts USING fts5(
    ref_id UNINDEXED,
    content,
    tokenize='porter unicode61'
);

CREATE TABLE IF NOT EXISTS approvals (
    id          TEXT PRIMARY KEY,
    tool_name   TEXT NOT NULL,
    args_json   TEXT NOT NULL,
    risk_tier   TEXT NOT NULL,
    status      TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    expires_at  INTEGER NOT NULL,
    decided_at  INTEGER,
    decision_by TEXT
);

CREATE TABLE IF NOT EXISTS audit_events (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    ts     INTEGER NOT NULL,
    action TEXT NOT NULL,
    actor  TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id         TEXT PRIMARY KEY,
    command    TEXT NOT NULL,
    cwd        TEXT NOT NULL,
    status     TEXT NOT NULL,
    pid        INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    exit_code  INTEGER,
    log_path   TEXT
);

CREATE TABLE IF NOT EXISTS undo_snapshots (
    id          TEXT PRIMARY KEY,
    tool_name   TEXT NOT NULL,
    target_path TEXT NOT NULL,
    backup_path TEXT,
    existed     INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    size_bytes  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    id                   TEXT PRIMARY KEY,
    provider             TEXT NOT NULL DEFAULT 'gemini',
    label                TEXT NOT NULL,
    cookie_str           TEXT NOT NULL,
    sapisid              TEXT,
    sapisid_1p           TEXT,
    sapisid_3p           TEXT,
    auth_user            TEXT,
    xsrf_token           TEXT,
    gemini_bl            TEXT,
    cookie_hash          TEXT NOT NULL UNIQUE,
    tier                 TEXT NOT NULL DEFAULT 'unknown',
    status               TEXT NOT NULL DEFAULT 'active',
    enabled              INTEGER NOT NULL DEFAULT 1,
    priority             INTEGER NOT NULL DEFAULT 100,
    max_concurrency      INTEGER NOT NULL DEFAULT 2,
    soft_limit_hourly    INTEGER NOT NULL DEFAULT 0,
    soft_limit_daily     INTEGER NOT NULL DEFAULT 0,
    auto_switch_soft     INTEGER NOT NULL DEFAULT 1,
    consecutive_429      INTEGER NOT NULL DEFAULT 0,
    cooldown_until       INTEGER,
    last_synced_at       INTEGER,
    last_health_check_at INTEGER,
    last_error           TEXT,
    catalog_json         TEXT,
    created_at           INTEGER NOT NULL,
    updated_at           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS account_usage_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ts              INTEGER NOT NULL,
    account_id      TEXT NOT NULL,
    model_id        TEXT NOT NULL,
    thinking_level  TEXT,
    status_code     INTEGER NOT NULL,
    latency_ms      INTEGER NOT NULL DEFAULT 0,
    chars_in        INTEGER NOT NULL DEFAULT 0,
    chars_out       INTEGER NOT NULL DEFAULT 0,
    error_kind      TEXT
);

CREATE INDEX IF NOT EXISTS idx_usage_events_ts ON account_usage_events(ts);
CREATE INDEX IF NOT EXISTS idx_usage_events_acc_ts ON account_usage_events(account_id, ts);
"#;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("failed to create database directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

pub struct OmniDb {
    conn: Connection,
}

impl OmniDb {
    pub fn open(path: &Path) -> Result<Self, DbError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self, DbError> {
        conn.execute_batch(
            "PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -2000;
             PRAGMA mmap_size = 0;
             PRAGMA wal_autocheckpoint = 256;",
        )?;
        conn.execute_batch(SCHEMA_DDL)?;
        // Safe idempotent migration: add `provider` column for existing databases.
        let has_provider: bool = conn
            .prepare("PRAGMA table_info(accounts)")
            .and_then(|mut st| {
                let names: Vec<String> = st
                    .query_map([], |r| r.get::<_, String>(1))?
                    .flatten()
                    .collect();
                Ok(names.iter().any(|n| n == "provider"))
            })
            .unwrap_or(true);
        if !has_provider {
            let _ = conn.execute(
                "ALTER TABLE accounts ADD COLUMN provider TEXT NOT NULL DEFAULT 'gemini'",
                [],
            );
        }
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', ?1)",
            params![SCHEMA_VERSION.to_string()],
        )?;
        Ok(Self { conn })
    }

    pub fn prune_old_usage_events(&self, cutoff_ts: i64) -> Result<usize, DbError> {
        let deleted = self.conn.execute(
            "DELETE FROM account_usage_events WHERE ts < ?1",
            params![cutoff_ts],
        )?;
        Ok(deleted)
    }

    pub fn auto_vacuum_mode(&self) -> Result<i64, DbError> {
        Ok(self.conn.query_row("PRAGMA auto_vacuum", [], |r| r.get(0))?)
    }

    pub fn freelist_count(&self) -> Result<i64, DbError> {
        Ok(self.conn.query_row("PRAGMA freelist_count", [], |r| r.get(0))?)
    }

    pub fn vacuum_to_incremental(&self) -> Result<(i64, i64), DbError> {
        let before = self.freelist_count().unwrap_or(0);
        self.conn.execute_batch(
            "PRAGMA auto_vacuum = INCREMENTAL;
             VACUUM;
             PRAGMA wal_checkpoint(TRUNCATE);
             PRAGMA shrink_memory;",
        )?;
        let after = self.freelist_count().unwrap_or(0);
        Ok((before, after))
    }

    pub fn maintenance_compact(
        &self,
        context_cutoff_ts: i64,
        max_audit_rows: usize,
    ) -> Result<usize, DbError> {
        let now_ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        self.maintenance_compact_with_retention(
            context_cutoff_ts,
            max_audit_rows,
            now_ts - 7 * 86_400,
            100,
            now_ts - 86_400,
        )
    }

    pub fn maintenance_compact_with_retention(
        &self,
        context_cutoff_ts: i64,
        max_audit_rows: usize,
        jobs_cutoff_ts: i64,
        min_keep_jobs: usize,
        revoked_jti_cutoff_ts: i64,
    ) -> Result<usize, DbError> {
        let mut removed = 0usize;
        let _ = self.conn.execute(
            "DELETE FROM context_fts WHERE ref_id IN (SELECT ref_id FROM context_blobs WHERE created_at < ?1)",
            params![context_cutoff_ts],
        );
        removed += self.conn.execute(
            "DELETE FROM context_blobs WHERE created_at < ?1",
            params![context_cutoff_ts],
        )?;
        if max_audit_rows > 0 {
            removed += self.conn.execute(
                "DELETE FROM audit_events WHERE id NOT IN (SELECT id FROM audit_events ORDER BY id DESC LIMIT ?1)",
                params![max_audit_rows as i64],
            )?;
        }
        removed += self.conn.execute(
            "DELETE FROM jobs
             WHERE status NOT IN ('queued', 'running')
               AND updated_at < ?1
               AND id NOT IN (SELECT id FROM jobs ORDER BY updated_at DESC LIMIT ?2)",
            params![jobs_cutoff_ts, min_keep_jobs as i64],
        )?;
        removed += self.conn.execute(
            "DELETE FROM meta
             WHERE key LIKE 'revoked_jti:%'
               AND CAST(value AS INTEGER) < ?1",
            params![revoked_jti_cutoff_ts],
        )?;
        let _ = self.conn.execute_batch(
            "PRAGMA incremental_vacuum(256);
             PRAGMA wal_checkpoint(TRUNCATE);
             PRAGMA shrink_memory;",
        );
        Ok(removed)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn sqlite_version() -> &'static str {
        rusqlite::version()
    }

    pub fn verify_fts5(&self) -> Result<bool, DbError> {
        let porter_ok: i64 = self.conn.query_row(
            "SELECT count(*) FROM skills_fts WHERE skills_fts MATCH 'probe'",
            [],
            |r| r.get(0),
        )?;
        let trigram_ok: i64 = self.conn.query_row(
            "SELECT count(*) FROM skills_trigram WHERE skills_trigram MATCH 'pro'",
            [],
            |r| r.get(0),
        )?;
        Ok(porter_ok >= 0 && trigram_ok >= 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_in_memory_schema_and_fts5_porter_and_trigram() {
        let db = OmniDb::open_in_memory().expect("open in-memory db");
        assert!(db.verify_fts5().expect("fts5 probe"));

        let conn = db.conn();
        conn.execute(
            "INSERT INTO skills_meta (name, root_kind, trust_tier, path, description, mtime_ns, size_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                "anti-sycophancy",
                "global",
                "read_only",
                "/skills/anti-sycophancy/SKILL.md",
                "Systematic debugging and anti-sycophancy verification — bahasa & Unicode ✓",
                123_456_789_i64,
                512_i64
            ],
        )
        .expect("insert skills_meta");

        conn.execute(
            "INSERT INTO skills_fts (name, description) VALUES (?1, ?2)",
            params![
                "anti-sycophancy",
                "Systematic debugging and anti-sycophancy verification — bahasa & Unicode ✓"
            ],
        )
        .expect("insert skills_fts");

        conn.execute(
            "INSERT INTO skills_trigram (name, description) VALUES (?1, ?2)",
            params![
                "anti-sycophancy",
                "Systematic debugging and anti-sycophancy verification — bahasa & Unicode ✓"
            ],
        )
        .expect("insert skills_trigram");

        let porter_hit: String = conn
            .query_row(
                "SELECT name FROM skills_fts WHERE skills_fts MATCH 'debugging'",
                [],
                |r| r.get(0),
            )
            .expect("porter match");
        assert_eq!(porter_hit, "anti-sycophancy");

        let trigram_hit: String = conn
            .query_row(
                "SELECT name FROM skills_trigram WHERE skills_trigram MATCH '\"anti-syc\"'",
                [],
                |r| r.get(0),
            )
            .expect("trigram match");
        assert_eq!(trigram_hit, "anti-sycophancy");
    }

    #[test]
    fn test_file_db_wal_mode_cache_cap_and_idempotent_reopen() {
        let mut path = std::env::temp_dir();
        path.push(format!("gemini_omni_test_{}.db", std::process::id()));
        let wal_path = path.with_extension("db-wal");
        let shm_path = path.with_extension("db-shm");

        {
            let db = OmniDb::open(&path).expect("open file db");
            let mode: String = db
                .conn()
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .expect("journal_mode");
            assert_eq!(mode.to_lowercase(), "wal");

            let cache_size: i64 = db
                .conn()
                .query_row("PRAGMA cache_size", [], |r| r.get(0))
                .expect("cache_size");
            assert_eq!(cache_size, -2000);
        }

        {
            let db2 = OmniDb::open(&path).expect("reopen file db idempotently");
            let ver: String = db2
                .conn()
                .query_row(
                    "SELECT value FROM meta WHERE key = 'schema_version'",
                    [],
                    |r| r.get(0),
                )
                .expect("schema_version");
            assert_eq!(ver, SCHEMA_VERSION.to_string());
        }

        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(&wal_path);
        let _ = fs::remove_file(&shm_path);
    }

    #[test]
    fn test_schema_v2_accounts_and_usage_prune() {
        let db = OmniDb::open_in_memory().expect("open in-memory");
        let ver: String = db
            .conn()
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .expect("schema_version");
        assert_eq!(ver, "2");

        db.conn()
            .execute(
                "INSERT INTO account_usage_events (ts, account_id, model_id, status_code, latency_ms, chars_in, chars_out)
                 VALUES (1000, 'acc-1', 'gemini-4-neon', 200, 350, 42, 120),
                        (2000, 'acc-1', 'gemini-4-neon', 429, 100, 10, 0)",
                [],
            )
            .expect("insert usage");
        let deleted = db.prune_old_usage_events(1500).expect("prune");
        assert_eq!(deleted, 1);
        let remaining: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM account_usage_events", [], |r| r.get(0))
            .expect("count");
        assert_eq!(remaining, 1);

        let mmap: i64 = db
            .conn()
            .query_row("PRAGMA mmap_size", [], |r| r.get(0))
            .unwrap_or(0);
        assert_eq!(mmap, 0);

        db.conn()
            .execute(
                "INSERT INTO context_blobs (ref_id, session_id, source, created_at, byte_len, content)
                 VALUES ('ctx_old', 's1', 'tool', 100, 3, 'old'),
                        ('ctx_new', 's1', 'tool', 5000, 3, 'new')",
                [],
            )
            .expect("insert blobs");
        db.conn()
            .execute(
                "INSERT INTO context_fts (ref_id, content) VALUES ('ctx_old', 'old'), ('ctx_new', 'new')",
                [],
            )
            .expect("insert fts");
        for i in 0..5 {
            db.conn()
                .execute(
                    "INSERT INTO audit_events (ts, action, actor, detail) VALUES (?1, 'test', 'sys', 'd')",
                    params![1000 + i],
                )
                .expect("insert audit");
        }
        let cleaned = db.maintenance_compact(1000, 2).expect("maintenance");
        assert_eq!(cleaned, 4);
        let blobs_left: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM context_blobs", [], |r| r.get(0))
            .expect("blobs");
        let audit_left: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM audit_events", [], |r| r.get(0))
            .expect("audit");
        assert_eq!(blobs_left, 1);
        assert_eq!(audit_left, 2);
    }

    #[test]
    fn test_auto_vacuum_incremental_and_jobs_jti_pruning() {
        let db = OmniDb::open_in_memory().expect("open in-memory");
        assert_eq!(db.auto_vacuum_mode().unwrap(), 2);

        // Insert 4 jobs: 1 running (old), 2 terminal (old), 1 terminal (new)
        db.conn()
            .execute_batch(
                "INSERT INTO jobs (id, command, cwd, status, created_at, updated_at) VALUES
                 ('j_run', 'sleep', '.', 'running', 100, 100),
                 ('j_old1', 'echo', '.', 'succeeded', 100, 100),
                 ('j_old2', 'echo', '.', 'failed', 100, 200),
                 ('j_new', 'echo', '.', 'succeeded', 5000, 5000);
                 INSERT INTO meta (key, value) VALUES
                 ('revoked_jti:old', '100'),
                 ('revoked_jti:fresh', '5000');",
            )
            .unwrap();

        let removed = db
            .maintenance_compact_with_retention(1000, 100, 1000, 1, 1000)
            .unwrap();
        assert_eq!(removed, 3); // j_old1, j_old2, revoked_jti:old

        let jobs_left: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(jobs_left, 2); // j_run + j_new

        let jti_left: i64 = db
            .conn()
            .query_row(
                "SELECT count(*) FROM meta WHERE key LIKE 'revoked_jti:%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(jti_left, 1);

        let schema_ok: i64 = db
            .conn()
            .query_row(
                "SELECT count(*) FROM meta WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(schema_ok, 1);

        let mut db_path = std::env::temp_dir();
        db_path.push(format!("omni_vacuum_test_{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db_path);
        let fdb = OmniDb::open(&db_path).unwrap();
        let (_before, after) = fdb.vacuum_to_incremental().unwrap();
        assert_eq!(after, 0);
        drop(fdb);
        let _ = std::fs::remove_file(&db_path);
    }
}
