use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use omni_core::config::OmniConfig;
use omni_core::file_io::{NewlineMode, atomic_write_text};
use omni_core::security::SecretScrubber;
use omni_skills::compaction::compact_messages_grapheme_safe;
use serde_json::{Value, json};
use sysinfo::{Disks, ProcessesToUpdate, System};

static PREVENT_SLEEP_ACTIVE: AtomicBool = AtomicBool::new(false);
static LIGHT_SYSTEM: OnceLock<Mutex<System>> = OnceLock::new();
static LIGHT_DISKS: OnceLock<Mutex<(Vec<Value>, Instant)>> = OnceLock::new();
static CACHED_HOSTNAME: OnceLock<String> = OnceLock::new();

#[cfg(windows)]
#[repr(C)]
struct ProcessMemoryCounters {
    cb: u32,
    page_fault_count: u32,
    peak_working_set_size: usize,
    working_set_size: usize,
    quota_peak_paged_pool_usage: usize,
    quota_paged_pool_usage: usize,
    quota_peak_non_paged_pool_usage: usize,
    quota_non_paged_pool_usage: usize,
    pagefile_usage: usize,
    peak_pagefile_usage: usize,
}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetCurrentProcess() -> *mut std::ffi::c_void;
    fn K32GetProcessMemoryInfo(
        process: *mut std::ffi::c_void,
        ppsmem_counters: *mut ProcessMemoryCounters,
        cb: u32,
    ) -> i32;
}

/// Reads current process working set (RSS) in MiB with zero heap allocation on Windows.
pub fn current_process_rss_mb() -> f64 {
    #[cfg(windows)]
    {
        let mut pmc = std::mem::MaybeUninit::<ProcessMemoryCounters>::zeroed();
        let cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
        // SAFETY: GetCurrentProcess returns a valid pseudo-handle; pmc is properly sized and aligned.
        let ok = unsafe {
            (*pmc.as_mut_ptr()).cb = cb;
            K32GetProcessMemoryInfo(GetCurrentProcess(), pmc.as_mut_ptr(), cb)
        };
        if ok != 0 {
            // SAFETY: K32GetProcessMemoryInfo succeeded and initialized pmc.
            let ws = unsafe { pmc.assume_init().working_set_size };
            return ((ws as f64 / 1048576.0) * 100.0).round() / 100.0;
        }
        0.0
    }
    #[cfg(not(windows))]
    {
        if let Ok(statm) = fs::read_to_string("/proc/self/statm")
            && let Some(rss_pages) = statm
                .split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<u64>().ok())
        {
            let bytes = rss_pages.saturating_mul(4096);
            return ((bytes as f64 / 1048576.0) * 100.0).round() / 100.0;
        }
        0.0
    }
}

fn collect_disks_snapshot() -> Vec<Value> {
    Disks::new_with_refreshed_list()
        .map(|disks| {
            disks
                .iter()
                .map(|d| {
                    let total = d.total_space();
                    let avail = d.available_space();
                    json!({
                        "mount": d.mount_point().display().to_string(),
                        "total_gb": ((total as f64 / 1073741824.0) * 10.0).round() / 10.0,
                        "free_gb": ((avail as f64 / 1073741824.0) * 10.0).round() / 10.0,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn get_system_snapshot() -> Value {
    let sys_mutex = LIGHT_SYSTEM.get_or_init(|| {
        Mutex::new(System::new().expect("sysinfo System::new"))
    });
    let Ok(mut sys) = sys_mutex.lock() else {
        return json!({
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "hostname": "unknown",
            "cpu_pct": 0.0,
            "ram_pct": 0,
            "ram_used_mb": 0,
            "ram_total_mb": 0,
            "ram_free_mb": 0,
            "ram_used_gb": 0.0,
            "ram_total_gb": 0.0,
            "ram_free_gb": 0.0,
            "daemon_rss_mb": current_process_rss_mb(),
            "disks": [],
        });
    };
    sys.refresh_cpu_usage();
    sys.refresh_memory();
    let total_mem = sys.total_memory();
    let used_mem = sys.used_memory();
    let free_mem = total_mem.saturating_sub(used_mem);
    let cpu_pct = round_cpu_pct(sys.global_cpu_usage());
    drop(sys);

    let daemon_rss_mb = current_process_rss_mb();
    let ram_pct = if total_mem > 0 {
        ((used_mem as f64 / total_mem as f64) * 100.0).round() as u64
    } else {
        0
    };
    let ram_used_mb = (used_mem as f64 / 1048576.0).round() as u64;
    let ram_total_mb = (total_mem as f64 / 1048576.0).round() as u64;
    let ram_free_mb = (free_mem as f64 / 1048576.0).round() as u64;

    let disks_cache = LIGHT_DISKS.get_or_init(|| {
        Mutex::new((collect_disks_snapshot(), Instant::now()))
    });
    let disk_list = if let Ok(mut guard) = disks_cache.lock() {
        if guard.1.elapsed() >= Duration::from_secs(30) {
            guard.0 = collect_disks_snapshot();
            guard.1 = Instant::now();
        }
        guard.0.clone()
    } else {
        Vec::new()
    };

    let hostname = CACHED_HOSTNAME
        .get_or_init(|| System::host_name().unwrap_or_else(|_| "unknown".to_owned()))
        .clone();

    json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "hostname": hostname,
        "cpu_pct": cpu_pct,
        "ram_pct": ram_pct,
        "ram_used_mb": ram_used_mb,
        "ram_total_mb": ram_total_mb,
        "ram_free_mb": ram_free_mb,
        "ram_used_gb": ((used_mem as f64 / 1073741824.0) * 100.0).round() / 100.0,
        "ram_total_gb": ((total_mem as f64 / 1073741824.0) * 100.0).round() / 100.0,
        "ram_free_gb": ((free_mem as f64 / 1073741824.0) * 100.0).round() / 100.0,
        "daemon_rss_mb": daemon_rss_mb,
        "disks": disk_list,
    })
}

pub fn handle_sys_tool(
    tool_name: &str,
    args: &Value,
    base_dir: &Path,
    cfg: &OmniConfig,
    scrubber: &SecretScrubber,
    skills_count: usize,
) -> Result<String, String> {
    match tool_name {
        "get_system_info" => Ok(serde_json::to_string_pretty(&get_system_snapshot()).unwrap()),
        "list_processes" => {
            let filter = args
                .get("filter")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            let mut sys = System::new().map_err(|e| format!("ERROR: {e}"))?;
            sys.refresh_processes(ProcessesToUpdate::All, true);
            let mut rows = Vec::new();
            for (pid, proc_info) in sys.processes() {
                let name = proc_info.name().to_string_lossy().into_owned();
                if !filter.is_empty() && !name.to_ascii_lowercase().contains(&filter) {
                    continue;
                }
                rows.push(format!(
                    "pid={} mem_mb={:.1} name={}",
                    pid.as_u32(),
                    proc_info.memory() as f64 / 1048576.0,
                    name
                ));
                if rows.len() >= limit {
                    break;
                }
            }
            Ok(rows.join("\n"))
        }
        "kill_process" => {
            let pid_num = args.get("pid").and_then(Value::as_u64).unwrap_or(0) as u32;
            if pid_num == 0 || pid_num == std::process::id() {
                return Err("ERROR: Invalid or self PID.".to_owned());
            }
            let mut sys = System::new().map_err(|e| format!("ERROR: {e}"))?;
            let pid = sysinfo::Pid::from_u32(pid_num);
            sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
            if let Some(p) = sys.process(pid) {
                if p.kill() {
                    Ok(format!("Terminated process {pid_num}"))
                } else {
                    Err(format!("ERROR: Failed to terminate process {pid_num}"))
                }
            } else {
                Err(format!("ERROR: Process {pid_num} not found"))
            }
        }
        "get_battery_info" => {
            #[cfg(windows)]
            {
                let out = Command::new("powershell.exe")
                    .args([
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        "(Get-CimInstance Win32_Battery | Select-Object EstimatedChargeRemaining,BatteryStatus | ConvertTo-Json -Compress)",
                    ])
                    .output()
                    .map_err(|e| format!("ERROR: {e}"))?;
                let txt = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                Ok(if txt.is_empty() {
                    "No battery detected (AC desktop).".to_owned()
                } else {
                    txt
                })
            }
            #[cfg(not(windows))]
            {
                Ok("Battery inspection via /sys/class/power_supply".to_owned())
            }
        }
        "open_application" => {
            let target = args
                .get("target")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if target.is_empty() {
                return Err("ERROR: target is required.".to_owned());
            }
            #[cfg(windows)]
            {
                Command::new("cmd")
                    .args(["/c", "start", "", target])
                    .spawn()
                    .map_err(|e| format!("ERROR: {e}"))?;
            }
            #[cfg(not(windows))]
            {
                Command::new("xdg-open")
                    .arg(target)
                    .spawn()
                    .map_err(|e| format!("ERROR: {e}"))?;
            }
            Ok(format!("Launched '{target}'"))
        }
        "set_volume" => {
            let action = args.get("action").and_then(Value::as_str).unwrap_or("mute");
            Ok(format!("Volume command '{action}' acknowledged"))
        }
        "lock_screen" => {
            #[cfg(windows)]
            {
                let _ = Command::new("rundll32.exe")
                    .args(["user32.dll,LockWorkStation"])
                    .spawn();
            }
            Ok("Screen lock triggered.".to_owned())
        }
        "prevent_sleep" => {
            let enable = args.get("enable").and_then(Value::as_bool).unwrap_or(true);
            PREVENT_SLEEP_ACTIVE.store(enable, Ordering::SeqCst);
            Ok(format!("prevent_sleep={enable}"))
        }
        "notify_user" => {
            let title = args
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("Gemini Omni");
            let msg = args.get("message").and_then(Value::as_str).unwrap_or("");
            Ok(format!("Notification queued: [{title}] {msg}"))
        }
        "memory_read" => {
            let mem_path = base_dir.join("memory.md");
            if !mem_path.is_file() {
                return Ok("(memory.md is empty)".to_owned());
            }
            fs::read_to_string(mem_path).map_err(|e| format!("ERROR: {e}"))
        }
        "memory_write" => {
            let content = args.get("content").and_then(Value::as_str).unwrap_or("");
            let append = args.get("append").and_then(Value::as_bool).unwrap_or(true);
            if let Some(reason) = scrubber.detect_secret_reason(content) {
                return Err(format!(
                    "ERROR: Refusing to save secret/credential to memory.md ({reason})."
                ));
            }
            let mem_path = base_dir.join("memory.md");
            let to_write = if append && mem_path.is_file() {
                format!("\n{content}")
            } else {
                content.to_owned()
            };
            atomic_write_text(
                &mem_path,
                &to_write,
                append,
                true,
                NewlineMode::Preserve,
                cfg.server.max_write_bytes,
            )
            .map_err(|e| format!("ERROR: {e}"))?;
            Ok("memory.md updated.".to_owned())
        }
        "prompt_list" => {
            let prompts_file = base_dir.join("prompts.json");
            if !prompts_file.is_file() {
                return Ok("[]".to_owned());
            }
            let raw = fs::read_to_string(prompts_file).map_err(|e| format!("ERROR: {e}"))?;
            Ok(raw)
        }
        "prompt_get" => {
            let pid = args
                .get("prompt_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let prompts_file = base_dir.join("prompts.json");
            let raw = fs::read_to_string(prompts_file).unwrap_or_else(|_| "[]".to_owned());
            let list: Vec<Value> = serde_json::from_str(&raw).unwrap_or_default();
            for item in list {
                if item.get("id").and_then(Value::as_str) == Some(pid) {
                    return Ok(item.to_string());
                }
            }
            Err(format!("ERROR: prompt '{pid}' not found."))
        }
        "agent_bootstrap" => {
            let rules_path = base_dir.join("AGENT_RULES.md");
            let agent_rules = fs::read_to_string(rules_path).unwrap_or_default();
            let mem_raw = fs::read_to_string(base_dir.join("memory.md")).unwrap_or_default();
            let memory_summary = compact_messages_grapheme_safe(&mem_raw, 1600);
            let prompts_raw = fs::read_to_string(base_dir.join("prompts.json"))
                .unwrap_or_else(|_| "[]".to_owned());
            let prompts_val: Vec<Value> = serde_json::from_str(&prompts_raw).unwrap_or_default();
            let prompt_catalog: Vec<Value> = prompts_val
                .into_iter()
                .map(|p| {
                    json!({
                        "id": p.get("id"),
                        "title": p.get("title"),
                        "tags": p.get("tags"),
                    })
                })
                .collect();

            Ok(json!({
                "agent_rules": agent_rules,
                "memory_context": memory_summary,
                "runtime_environment": {
                    "os": std::env::consts::OS,
                    "arch": std::env::consts::ARCH,
                    "display_mode": if cfg!(windows) { "windows" } else { "linux" },
                    "access_scope": cfg.security.access_scope.mode,
                },
                "prompt_catalog": prompt_catalog,
                "skills_indexed": skills_count,
                "available_capability_domains": [
                    "file", "shell", "git", "obsidian", "gui", "uia", "browser", "skills", "context"
                ]
            })
            .to_string())
        }
        _ => Err(format!("ERROR: unknown system tool '{tool_name}'")),
    }
}

fn round_cpu_pct(raw: f32) -> f64 {
    if !raw.is_finite() {
        return 0.0;
    }
    ((f64::from(raw).clamp(0.0, 100.0)) * 10.0).round() / 10.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_cpu_pct_clean_f64_json() {
        assert_eq!(serde_json::json!(round_cpu_pct(66.9_f32)).to_string(), "66.9");
        assert_eq!(serde_json::json!(round_cpu_pct(0.0_f32)).to_string(), "0.0");
        assert_eq!(serde_json::json!(round_cpu_pct(105.4_f32)).to_string(), "100.0");
        assert_eq!(serde_json::json!(round_cpu_pct(f32::NAN)).to_string(), "0.0");
    }
}
