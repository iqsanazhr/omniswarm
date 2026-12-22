use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use omni_core::OmniDb;
use omni_core::security::SecretScrubber;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::oneshot;
use uuid::Uuid;

const MAX_MEM_JOBS: usize = 128;
const MAX_RING_LINES: usize = 512;

#[derive(Debug, Error)]
pub enum ProcError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("{0}")]
    Message(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::TimedOut | Self::Cancelled
        )
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct JobRecord {
    pub id: String,
    pub command: String,
    pub cwd: String,
    pub status: JobStatus,
    pub pid: Option<u32>,
    pub created_at: i64,
    pub updated_at: i64,
    pub exit_code: Option<i32>,
    pub log_path: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunResult {
    pub job_id: String,
    pub status: JobStatus,
    pub exit_code: Option<i32>,
    pub output: String,
    pub handed_off: bool,
}

struct ManagedJob {
    record: JobRecord,
    tail: VecDeque<String>,
    cancel_tx: Option<oneshot::Sender<()>>,
    #[cfg(windows)]
    _win_job: Option<win32job::Job>,
}

pub fn filter_subprocess_env(extra: Option<&BTreeMap<String, String>>) -> BTreeMap<String, String> {
    const SAFE_KEYS: &[&str] = &[
        "PATH",
        "SYSTEMROOT",
        "COMSPEC",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "HOME",
        "LANG",
        "TERM",
        "PATHEXT",
        "WINDIR",
        "SYSTEMDRIVE",
        "PROGRAMDATA",
        "PSMODULEPATH",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
        "COMMONPROGRAMFILES",
        "APPDATA",
        "LOCALAPPDATA",
        "HOMEDRIVE",
        "HOMEPATH",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "NVM_HOME",
        "NVM_SYMLINK",
        "NODE_PATH",
    ];
    let mut env = BTreeMap::new();
    for (k, v) in std::env::vars() {
        let ku = k.to_ascii_uppercase();
        if SAFE_KEYS.contains(&ku.as_str()) {
            env.insert(k, v);
        }
    }
    if let Some(ext) = extra {
        for (k, v) in ext {
            let ku = k.to_ascii_uppercase();
            if ku.contains("GEMINI_AGENT_TOKEN") || ku.contains("ADMIN_TOKEN") {
                continue;
            }
            env.insert(k.clone(), v.clone());
        }
    }
    env
}

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub struct ProcessSupervisor {
    logs_dir: PathBuf,
    jobs: Arc<Mutex<HashMap<String, ManagedJob>>>,
}

impl ProcessSupervisor {
    pub fn new(logs_dir: PathBuf) -> Self {
        let _ = fs::create_dir_all(&logs_dir);
        Self {
            logs_dir,
            jobs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn run_command_with_soft_timeout(
        &self,
        command: &str,
        cwd: &Path,
        soft_timeout_sec: u64,
        hard_timeout_sec: u64,
        scrubber: Arc<SecretScrubber>,
        db: Option<Arc<Mutex<OmniDb>>>,
    ) -> Result<RunResult, ProcError> {
        let (job_id, done_rx) =
            self.spawn_job_inner(command, cwd, hard_timeout_sec, scrubber, db)?;

        let wait_dur = Duration::from_secs(soft_timeout_sec.max(1));
        if tokio::time::timeout(wait_dur, done_rx).await.is_ok() {
            let output = self.get_job_output(&job_id, 50_000).unwrap_or_default();
            let rec = self
                .get_job(&job_id)
                .ok_or_else(|| ProcError::Message("job vanished".to_owned()))?;
            return Ok(RunResult {
                job_id,
                status: rec.status,
                exit_code: rec.exit_code,
                output,
                handed_off: false,
            });
        }

        // Soft-timeout handoff: keep running in background, return partial output + job_id!
        let partial = self.get_job_output(&job_id, 8_000).unwrap_or_default();
        Ok(RunResult {
            job_id,
            status: JobStatus::Running,
            exit_code: None,
            output: partial,
            handed_off: true,
        })
    }

    pub fn start_job(
        &self,
        command: &str,
        cwd: &Path,
        hard_timeout_sec: u64,
        scrubber: Arc<SecretScrubber>,
        db: Option<Arc<Mutex<OmniDb>>>,
    ) -> Result<String, ProcError> {
        let (job_id, _done_rx) =
            self.spawn_job_inner(command, cwd, hard_timeout_sec, scrubber, db)?;
        Ok(job_id)
    }

    fn spawn_job_inner(
        &self,
        command: &str,
        cwd: &Path,
        hard_timeout_sec: u64,
        scrubber: Arc<SecretScrubber>,
        db: Option<Arc<Mutex<OmniDb>>>,
    ) -> Result<(String, oneshot::Receiver<()>), ProcError> {
        let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..10]);
        let log_path = self.logs_dir.join(format!("{job_id}.log"));
        let now = unix_secs();

        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("powershell.exe");
            c.args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-Command",
                command,
            ]);
            #[cfg(windows)]
            c.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
            c
        } else {
            let mut c = Command::new("sh");
            c.args(["-c", command]);
            c
        };

        cmd.current_dir(cwd)
            .env_clear()
            .envs(filter_subprocess_env(None))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn()?;
        let pid = child.id();

        #[cfg(windows)]
        let win_job = {
            let mut assigned = None;
            if let Ok(job) = win32job::Job::create() {
                let mut info = win32job::ExtendedLimitInfo::new();
                info.limit_kill_on_job_close();
                if job.set_extended_limit_info(&info).is_ok()
                    && let Some(raw_h) = child.raw_handle()
                {
                    let _ = job.assign_process(raw_h as isize);
                    assigned = Some(job);
                }
            }
            assigned
        };

        let record = JobRecord {
            id: job_id.clone(),
            command: scrubber.sanitize(command),
            cwd: cwd.display().to_string(),
            status: JobStatus::Running,
            pid,
            created_at: now,
            updated_at: now,
            exit_code: None,
            log_path: log_path.display().to_string(),
        };
        persist_job_db(&db, &record);

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = oneshot::channel::<()>();

        {
            let mut guard = self
                .jobs
                .lock()
                .map_err(|_| ProcError::Message("jobs lock poisoned".to_owned()))?;
            evict_finished_jobs(&mut guard);
            guard.insert(
                job_id.clone(),
                ManagedJob {
                    record,
                    tail: VecDeque::new(),
                    cancel_tx: Some(cancel_tx),
                    #[cfg(windows)]
                    _win_job: win_job,
                },
            );
        }

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let jobs_ref = Arc::clone(&self.jobs);
        let jid = job_id.clone();

        tokio::spawn(async move {
            let log_file = Arc::new(Mutex::new(
                OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&log_path)
                    .ok(),
            ));

            let out_task = stdout.map(|s| {
                let jobs_c = Arc::clone(&jobs_ref);
                let jid_c = jid.clone();
                let sc_c = Arc::clone(&scrubber);
                let lf_c = Arc::clone(&log_file);
                tokio::spawn(async move {
                    drain_pipe(s, jobs_c, jid_c, sc_c, lf_c).await;
                })
            });
            let err_task = stderr.map(|s| {
                let jobs_c = Arc::clone(&jobs_ref);
                let jid_c = jid.clone();
                let sc_c = Arc::clone(&scrubber);
                let lf_c = Arc::clone(&log_file);
                tokio::spawn(async move {
                    drain_pipe(s, jobs_c, jid_c, sc_c, lf_c).await;
                })
            });

            let hard_dur = Duration::from_secs(hard_timeout_sec.max(1));
            let (final_status, exit_code) = tokio::select! {
                _ = &mut cancel_rx => {
                    terminate_tree(&mut child, pid).await;
                    (JobStatus::Cancelled, None)
                }
                _ = tokio::time::sleep(hard_dur) => {
                    terminate_tree(&mut child, pid).await;
                    (JobStatus::TimedOut, None)
                }
                wait_res = child.wait() => {
                    match wait_res {
                        Ok(st) => {
                            let code = st.code();
                            let js = if st.success() { JobStatus::Succeeded } else { JobStatus::Failed };
                            (js, code)
                        }
                        Err(_) => (JobStatus::Failed, None),
                    }
                }
            };

            let forced_stop = matches!(final_status, JobStatus::Cancelled | JobStatus::TimedOut);
            let drain_wait = if forced_stop {
                Duration::from_millis(400)
            } else {
                Duration::from_millis(800)
            };
            if let Some(t) = out_task {
                let handle = t.abort_handle();
                if tokio::time::timeout(drain_wait, t).await.is_err() {
                    handle.abort();
                }
            }
            if let Some(t) = err_task {
                let handle = t.abort_handle();
                if tokio::time::timeout(drain_wait, t).await.is_err() {
                    handle.abort();
                }
            }

            if let Ok(mut guard) = jobs_ref.lock()
                && let Some(mj) = guard.get_mut(&jid)
            {
                mj.record.status = final_status;
                mj.record.exit_code = exit_code;
                mj.record.updated_at = unix_secs();
                mj.cancel_tx = None;
                #[cfg(windows)]
                {
                    mj._win_job = None;
                }
                persist_job_db(&db, &mj.record);
            }
            let _ = done_tx.send(());
        });

        Ok((job_id, done_rx))
    }

    pub fn stop_job(&self, job_id: &str) -> bool {
        let Ok(mut guard) = self.jobs.lock() else {
            return false;
        };
        let Some(mj) = guard.get_mut(job_id) else {
            return false;
        };
        #[cfg(windows)]
        let _dropped_job = mj._win_job.take();
        if let Some(tx) = mj.cancel_tx.take() {
            let _ = tx.send(());
            return true;
        }
        false
    }

    pub fn get_job(&self, job_id: &str) -> Option<JobRecord> {
        self.jobs
            .lock()
            .ok()?
            .get(job_id)
            .map(|mj| mj.record.clone())
    }

    pub fn list_jobs(&self) -> Vec<JobRecord> {
        let mut list: Vec<JobRecord> = self
            .jobs
            .lock()
            .map(|g| g.values().map(|mj| mj.record.clone()).collect())
            .unwrap_or_default();
        list.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        list
    }

    pub fn get_job_output(&self, job_id: &str, max_chars: usize) -> Option<String> {
        let guard = self.jobs.lock().ok()?;
        let mj = guard.get(job_id)?;
        let joined: String = mj.tail.iter().cloned().collect::<Vec<_>>().join("\n");
        if joined.len() <= max_chars {
            Some(joined)
        } else {
            let mut start = joined.len() - max_chars;
            while start < joined.len() && !joined.is_char_boundary(start) {
                start += 1;
            }
            Some(joined[start..].to_owned())
        }
    }

    pub fn prune_old_logs(&self, max_age_secs: u64) -> usize {
        let active_ids: std::collections::HashSet<String> = self
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, m)| !m.record.status.is_terminal())
            .map(|(id, _)| id.clone())
            .collect();
        let Ok(entries) = fs::read_dir(&self.logs_dir) else {
            return 0;
        };
        let now = SystemTime::now();
        let max_age = Duration::from_secs(max_age_secs);
        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(stem) = fname.strip_suffix(".log") else {
                continue;
            };
            if !stem.starts_with("job_") || active_ids.contains(stem) {
                continue;
            }
            let is_old = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|mt| now.duration_since(mt).ok())
                .map(|age| age >= max_age)
                .unwrap_or(false);
            if is_old && fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}

async fn drain_pipe<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
    jobs: Arc<Mutex<HashMap<String, ManagedJob>>>,
    job_id: String,
    scrubber: Arc<SecretScrubber>,
    log_file: Arc<Mutex<Option<fs::File>>>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let clean = scrubber.sanitize(&line);
        if let Ok(mut lf_guard) = log_file.lock()
            && let Some(ref mut f) = *lf_guard
        {
            let _ = writeln!(f, "{clean}");
        }
        if let Ok(mut j_guard) = jobs.lock()
            && let Some(mj) = j_guard.get_mut(&job_id)
        {
            if mj.tail.len() >= MAX_RING_LINES {
                mj.tail.pop_front();
            }
            mj.tail.push_back(clean);
        }
    }
}

async fn terminate_tree(child: &mut tokio::process::Child, pid: Option<u32>) {
    let _ = child.kill().await;
    #[cfg(windows)]
    if let Some(p) = pid
        && child.try_wait().ok().flatten().is_none()
    {
        let mut tk = Command::new("taskkill");
        tk.args(["/PID", &p.to_string(), "/T", "/F"])
            .creation_flags(0x0800_0000)
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let _ = tokio::time::timeout(Duration::from_millis(1200), tk.status()).await;
    }
    let _ = pid;
    let _ = tokio::time::timeout(Duration::from_millis(800), child.wait()).await;
}

fn evict_finished_jobs(map: &mut HashMap<String, ManagedJob>) {
    if map.len() < MAX_MEM_JOBS {
        return;
    }
    let mut finished: Vec<(String, i64)> = map
        .iter()
        .filter(|(_, mj)| mj.record.status.is_terminal())
        .map(|(k, mj)| (k.clone(), mj.record.updated_at))
        .collect();
    finished.sort_by_key(|(_, ts)| *ts);
    for (k, _) in finished.into_iter().take(map.len() / 2) {
        map.remove(&k);
    }
}

fn persist_job_db(db: &Option<Arc<Mutex<OmniDb>>>, rec: &JobRecord) {
    let Some(db_arc) = db else {
        return;
    };
    if let Ok(guard) = db_arc.lock() {
        let _ = guard.conn().execute(
            "INSERT INTO jobs (id, command, cwd, status, pid, created_at, updated_at, exit_code, log_path)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(id) DO UPDATE SET
               status = excluded.status,
               pid = excluded.pid,
               updated_at = excluded.updated_at,
               exit_code = excluded.exit_code",
            params![
                rec.id,
                rec.command,
                rec.cwd,
                rec.status.as_str(),
                rec.pid.map(i64::from),
                rec.created_at,
                rec.updated_at,
                rec.exit_code,
                rec.log_path,
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_env_filter_sanitized_logs_and_soft_timeout_handoff() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("omni_proc_test_{}", std::process::id()));
        let sup = ProcessSupervisor::new(base.join("logs"));
        let scrubber = Arc::new(SecretScrubber::new(&["secret_val_9999".to_owned()]));

        // 1. Fast command + secret redaction on disk log
        let res = sup
            .run_command_with_soft_timeout(
                "echo token=secret_val_9999",
                Path::new("."),
                15,
                30,
                Arc::clone(&scrubber),
                None,
            )
            .await
            .unwrap();
        assert!(
            !res.handed_off,
            "expected fast command to finish before soft timeout; status={:?} exit={:?} output={:?}",
            res.status, res.exit_code, res.output
        );
        assert_eq!(res.status, JobStatus::Succeeded);
        assert!(res.output.contains("[REDACTED]"));
        assert!(!res.output.contains("secret_val_9999"));
        let log_txt =
            fs::read_to_string(base.join("logs").join(format!("{}.log", res.job_id))).unwrap();
        assert!(!log_txt.contains("secret_val_9999"));

        // 2. Soft timeout handoff + stop_job
        let cmd_slow = if cfg!(windows) {
            "Start-Sleep -Seconds 10"
        } else {
            "sleep 10"
        };
        let res2 = sup
            .run_command_with_soft_timeout(cmd_slow, Path::new("."), 1, 15, scrubber, None)
            .await
            .unwrap();
        assert!(res2.handed_off);
        assert_eq!(res2.status, JobStatus::Running);
        assert!(sup.stop_job(&res2.job_id));
        let mut final_status = JobStatus::Running;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Some(rec) = sup.get_job(&res2.job_id)
                && rec.status == JobStatus::Cancelled
            {
                final_status = rec.status;
                break;
            }
        }
        assert_eq!(final_status, JobStatus::Cancelled);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn test_filter_subprocess_env_preserves_windows_system_keys_and_strips_tokens() {
        let mut extra = BTreeMap::new();
        extra.insert("GEMINI_AGENT_TOKEN".to_owned(), "secret-agent".to_owned());
        extra.insert("ADMIN_TOKEN".to_owned(), "secret-admin".to_owned());
        extra.insert("CUSTOM_SAFE".to_owned(), "ok".to_owned());
        let env = filter_subprocess_env(Some(&extra));
        assert!(!env.contains_key("GEMINI_AGENT_TOKEN"));
        assert!(!env.contains_key("ADMIN_TOKEN"));
        assert_eq!(env.get("CUSTOM_SAFE").map(String::as_str), Some("ok"));
        if cfg!(windows) {
            let has_sysdrive = env.keys().any(|k| k.eq_ignore_ascii_case("SYSTEMDRIVE"));
            let has_progdata = env.keys().any(|k| k.eq_ignore_ascii_case("PROGRAMDATA"));
            assert!(has_sysdrive, "SYSTEMDRIVE missing from filtered env");
            assert!(has_progdata, "PROGRAMDATA missing from filtered env");
        }
    }

    #[test]
    fn test_prune_old_logs_removes_stale_job_logs_only() {
        let base = std::env::temp_dir().join(format!("omni_log_prune_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let sup = ProcessSupervisor::new(base.join("logs"));
        fs::write(base.join("logs").join("job_old.log"), "old").unwrap();
        fs::write(base.join("logs").join("keep_other.log"), "keep").unwrap();
        let removed = sup.prune_old_logs(0);
        assert_eq!(removed, 1);
        assert!(!base.join("logs").join("job_old.log").exists());
        assert!(base.join("logs").join("keep_other.log").exists());
        let _ = fs::remove_dir_all(&base);
    }
}
