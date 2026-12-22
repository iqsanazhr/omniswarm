use std::path::Path;
use std::sync::{Arc, Mutex};

use hmac::{Hmac, Mac};
use omni_core::OmniDb;
use omni_core::config::OmniConfig;
use omni_core::security::{CommandGuard, SecretScrubber, check_path_access, constant_time_eq};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::supervisor::{ProcError, ProcessSupervisor, RunResult};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Shell,
    Workflow,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledTask {
    pub id: String,
    pub name: String,
    pub kind: TaskKind,
    pub schedule_interval_sec: u64,
    pub command_or_prompt: String,
    pub cwd: String,
    pub skill_name: Option<String>,
    pub max_steps: u32,
    pub max_tokens: u32,
    pub enabled: bool,
    pub hmac_sig: String,
}

fn canonical_task_payload(task: &ScheduledTask) -> String {
    format!(
        "{}|{}|{:?}|{}|{}|{}|{}|{}|{}|{}",
        task.id,
        task.name,
        task.kind,
        task.schedule_interval_sec,
        task.command_or_prompt,
        task.cwd,
        task.skill_name.as_deref().unwrap_or(""),
        task.max_steps,
        task.max_tokens,
        task.enabled
    )
}

pub fn sign_task(task: &ScheduledTask, key: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key accepts any size");
    mac.update(canonical_task_payload(task).as_bytes());
    let bytes = mac.finalize().into_bytes();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn verify_task(task: &ScheduledTask, key: &[u8]) -> bool {
    if task.hmac_sig.trim().is_empty() {
        return false;
    }
    let expected = sign_task(task, key);
    constant_time_eq(&expected, &task.hmac_sig)
}

pub async fn execute_shell_task_guarded(
    task: &ScheduledTask,
    hmac_key: &[u8],
    base_dir: &Path,
    config: &OmniConfig,
    supervisor: &ProcessSupervisor,
    scrubber: Arc<SecretScrubber>,
    db: Option<Arc<Mutex<OmniDb>>>,
) -> Result<RunResult, ProcError> {
    if !verify_task(task, hmac_key) {
        return Err(ProcError::Message(
            "ERROR: Task integrity HMAC verification failed.".to_owned(),
        ));
    }
    let guard = CommandGuard::new(&config.security.command_denylist_regex)
        .map_err(|e| ProcError::Message(e.to_string()))?;
    guard
        .check(&task.command_or_prompt)
        .map_err(|e| ProcError::Message(e.to_string()))?;
    let checked_cwd = check_path_access(&task.cwd, base_dir, config, false)
        .map_err(|e| ProcError::Message(e.to_string()))?;

    supervisor
        .run_command_with_soft_timeout(
            &task.command_or_prompt,
            &checked_cwd,
            config.server.sync_command_soft_timeout,
            60,
            scrubber,
            db,
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_hmac_detects_tampering() {
        let key = b"super-secret-hmac-key-32-bytes!!";
        let mut t = ScheduledTask {
            id: "t1".to_owned(),
            name: "check".to_owned(),
            kind: TaskKind::Shell,
            schedule_interval_sec: 300,
            command_or_prompt: "echo ok".to_owned(),
            cwd: ".".to_owned(),
            skill_name: None,
            max_steps: 4,
            max_tokens: 2048,
            enabled: true,
            hmac_sig: String::new(),
        };
        t.hmac_sig = sign_task(&t, key);
        assert!(verify_task(&t, key));

        t.command_or_prompt = "rm -rf /".to_owned();
        assert!(!verify_task(&t, key));
    }
}
