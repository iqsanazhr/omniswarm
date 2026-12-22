use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use omni_core::OmniDb;
use rusqlite::params;
use serde::Serialize;
use uuid::Uuid;

const MAX_UNDO_BYTES: u64 = 50 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct UndoEntry {
    pub id: String,
    pub tool_name: String,
    pub target_path: String,
    pub backup_path: Option<String>,
    pub existed: bool,
    pub created_at: i64,
    pub size_bytes: u64,
}

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub struct UndoManager {
    undo_dir: PathBuf,
    max_snapshots: usize,
}

impl UndoManager {
    pub fn new(undo_dir: PathBuf, max_snapshots: usize) -> Self {
        let _ = fs::create_dir_all(&undo_dir);
        Self {
            undo_dir,
            max_snapshots: max_snapshots.max(1),
        }
    }

    pub fn snapshot(
        &self,
        db: &Arc<Mutex<OmniDb>>,
        tool_name: &str,
        target: &Path,
    ) -> Option<String> {
        let id = format!("undo_{}", &Uuid::new_v4().simple().to_string()[..10]);
        let now = unix_secs();
        let existed = target.exists();
        let mut backup_path: Option<String> = None;
        let mut size_bytes = 0u64;

        if existed
            && target.is_file()
            && let Ok(meta) = fs::metadata(target)
        {
            size_bytes = meta.len();
            if size_bytes <= MAX_UNDO_BYTES {
                let dst = self.undo_dir.join(&id);
                if fs::copy(target, &dst).is_ok() {
                    backup_path = Some(dst.display().to_string());
                }
            }
        }

        if let Ok(guard) = db.lock() {
            let _ = guard.conn().execute(
                "INSERT INTO undo_snapshots (id, tool_name, target_path, backup_path, existed, created_at, size_bytes)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    id,
                    tool_name,
                    target.display().to_string(),
                    backup_path,
                    if existed { 1_i64 } else { 0_i64 },
                    now,
                    size_bytes as i64,
                ],
            );
            self.prune_locked(&guard);
        }

        Some(id)
    }

    fn prune_locked(&self, db: &OmniDb) {
        let Ok(mut stmt) = db
            .conn()
            .prepare("SELECT id, backup_path FROM undo_snapshots ORDER BY created_at DESC")
        else {
            return;
        };
        let rows: Vec<(String, Option<String>)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .collect();

        for (old_id, bpath) in rows.into_iter().skip(self.max_snapshots) {
            if let Some(p) = bpath {
                let _ = fs::remove_file(p);
            }
            let _ = db
                .conn()
                .execute("DELETE FROM undo_snapshots WHERE id = ?1", params![old_id]);
        }
    }

    pub fn list(&self, db: &Arc<Mutex<OmniDb>>) -> Vec<UndoEntry> {
        let Ok(guard) = db.lock() else {
            return Vec::new();
        };
        let Ok(mut stmt) = guard.conn().prepare(
            "SELECT id, tool_name, target_path, backup_path, existed, created_at, size_bytes
             FROM undo_snapshots ORDER BY created_at DESC",
        ) else {
            return Vec::new();
        };
        stmt.query_map([], |r| {
            Ok(UndoEntry {
                id: r.get(0)?,
                tool_name: r.get(1)?,
                target_path: r.get(2)?,
                backup_path: r.get(3)?,
                existed: r.get::<_, i64>(4)? != 0,
                created_at: r.get(5)?,
                size_bytes: r.get::<_, i64>(6)?.max(0) as u64,
            })
        })
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .collect()
    }

    pub fn restore(&self, db: &Arc<Mutex<OmniDb>>, id: &str) -> Result<String, String> {
        let entry = self
            .list(db)
            .into_iter()
            .find(|e| e.id == id)
            .ok_or_else(|| format!("Undo snapshot '{id}' not found."))?;
        let target = Path::new(&entry.target_path);

        if !entry.existed {
            if target.is_file() {
                fs::remove_file(target).map_err(|e| e.to_string())?;
            }
            return Ok(format!("Removed newly created file {}", entry.target_path));
        }

        let bpath = entry
            .backup_path
            .ok_or_else(|| "Snapshot has no backup file (directory or >50MB).".to_owned())?;
        if let Some(parent) = target.parent() {
            let _ = fs::create_dir_all(parent);
        }
        fs::copy(&bpath, target).map_err(|e| e.to_string())?;
        Ok(format!("Restored {} from {id}", entry.target_path))
    }
}
