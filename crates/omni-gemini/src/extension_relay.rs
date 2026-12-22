use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use uuid::Uuid;

/// Outbound StreamGenerate job dispatched from `gemini-omni` to the connected Chrome extension.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayJobRequest {
    pub job_id: String,
    pub auth_user: Option<String>,
    pub url: String,
    pub body: String,
    pub jspb_header: String,
    pub referer: String,
    pub model: String,
    pub account_id: Option<String>,
    #[serde(default)]
    pub task_mode: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

/// Inbound streaming events posted back by the Chrome extension for an in-flight job.
#[derive(Debug, Clone)]
pub enum RelayChunkEvent {
    Chunk(String),
    Done { status: u16 },
    Error { status: u16, message: String },
}

/// Guard that automatically removes a disconnected SSE extension client on drop.
pub struct RelayClientGuard {
    hub: Arc<ExtensionRelayHub>,
    client_id: String,
}

impl Drop for RelayClientGuard {
    fn drop(&mut self) {
        self.hub.unregister_client(&self.client_id);
    }
}

/// Guard that automatically cleans up a pending job entry on drop/timeout.
pub struct RelayJobGuard {
    hub: Arc<ExtensionRelayHub>,
    job_id: String,
}

impl Drop for RelayJobGuard {
    fn drop(&mut self) {
        self.hub.cancel_job(&self.job_id);
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RelayStats {
    pub connected: bool,
    pub clients: usize,
    pub jobs_dispatched: u64,
    pub jobs_succeeded: u64,
    pub jobs_failed: u64,
    pub last_error: Option<String>,
    pub last_model: Option<String>,
}

/// In-memory hub bridging `GeminiWebClient` (Rust) and the Chrome Extension (`background.js`)
/// over localhost SSE (`GET /api/relay/stream`) + HTTP POST chunk callbacks.
pub struct ExtensionRelayHub {
    clients: Mutex<HashMap<String, mpsc::Sender<RelayJobRequest>>>,
    pending: Mutex<HashMap<String, mpsc::Sender<RelayChunkEvent>>>,
    stats: Mutex<RelayStats>,
}

impl Default for ExtensionRelayHub {
    fn default() -> Self {
        Self::new()
    }
}

impl ExtensionRelayHub {
    pub fn new() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            stats: Mutex::new(RelayStats::default()),
        }
    }

    pub fn stats_snapshot(&self) -> RelayStats {
        let clients = self.connected_count();
        let mut snap = self
            .stats
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        snap.connected = clients > 0;
        snap.clients = clients;
        snap
    }

    pub fn register_client(
        self: &Arc<Self>,
    ) -> (String, mpsc::Receiver<RelayJobRequest>, RelayClientGuard) {
        let client_id = Uuid::new_v4().to_string();
        let (tx, rx) = mpsc::channel(32);
        if let Ok(mut g) = self.clients.lock() {
            // Keep only the newest live extension connection so reloaded/stale
            // SSE sockets can never hijack dispatched jobs.
            g.clear();
            g.insert(client_id.clone(), tx);
        }
        let guard = RelayClientGuard {
            hub: Arc::clone(self),
            client_id: client_id.clone(),
        };
        (client_id, rx, guard)
    }

    pub fn record_note(&self, msg: String) {
        if let Ok(mut s) = self.stats.lock() {
            s.last_error = Some(msg);
        }
    }

    pub fn unregister_client(&self, client_id: &str) {
        if let Ok(mut g) = self.clients.lock() {
            g.remove(client_id);
        }
    }

    pub fn connected_count(&self) -> usize {
        if let Ok(mut g) = self.clients.lock() {
            g.retain(|_, sender| !sender.is_closed());
            g.len()
        } else {
            0
        }
    }

    pub fn is_connected(&self) -> bool {
        self.connected_count() > 0
    }

    pub fn dispatch_job(
        self: &Arc<Self>,
        req: RelayJobRequest,
    ) -> Result<(mpsc::Receiver<RelayChunkEvent>, RelayJobGuard), String> {
        let sender = {
            let mut g = self
                .clients
                .lock()
                .map_err(|_| "relay clients lock poisoned".to_owned())?;
            g.retain(|_, s| !s.is_closed());
            g.values().next().cloned()
        };
        let Some(client_tx) = sender else {
            return Err("no extension relay client connected".to_owned());
        };

        let job_id = req.job_id.clone();
        let model_name = req.model.clone();
        let (chunk_tx, chunk_rx) = mpsc::channel(256);
        {
            let mut p = self
                .pending
                .lock()
                .map_err(|_| "relay pending lock poisoned".to_owned())?;
            p.insert(job_id.clone(), chunk_tx);
        }

        if let Err(e) = client_tx.try_send(req) {
            self.cancel_job(&job_id);
            return Err(format!("extension relay dispatch failed: {e}"));
        }

        if let Ok(mut s) = self.stats.lock() {
            s.jobs_dispatched += 1;
            s.last_model = Some(model_name);
        }

        let guard = RelayJobGuard {
            hub: Arc::clone(self),
            job_id,
        };
        Ok((chunk_rx, guard))
    }

    pub fn push_chunk(&self, job_id: &str, data: String) -> bool {
        let tx = self
            .pending
            .lock()
            .ok()
            .and_then(|g| g.get(job_id).cloned());
        if let Some(tx) = tx {
            tx.try_send(RelayChunkEvent::Chunk(data)).is_ok()
        } else {
            false
        }
    }

    pub fn finish_job(&self, job_id: &str, status: u16) -> bool {
        if let Ok(mut s) = self.stats.lock() {
            if (200..300).contains(&status) {
                s.jobs_succeeded += 1;
                s.last_error = None;
            } else {
                s.jobs_failed += 1;
                s.last_error = Some(format!("relay finished with HTTP {status}"));
            }
        }
        let tx = self.pending.lock().ok().and_then(|mut g| g.remove(job_id));
        if let Some(tx) = tx {
            tx.try_send(RelayChunkEvent::Done { status }).is_ok()
        } else {
            false
        }
    }

    pub fn fail_job(&self, job_id: &str, status: u16, message: String) -> bool {
        if let Ok(mut s) = self.stats.lock() {
            s.jobs_failed += 1;
            s.last_error = Some(format!("HTTP {status}: {message}"));
        }
        let tx = self.pending.lock().ok().and_then(|mut g| g.remove(job_id));
        if let Some(tx) = tx {
            tx.try_send(RelayChunkEvent::Error { status, message })
                .is_ok()
        } else {
            false
        }
    }

    pub fn cancel_job(&self, job_id: &str) {
        if let Ok(mut g) = self.pending.lock() {
            g.remove(job_id);
        }
    }
}
