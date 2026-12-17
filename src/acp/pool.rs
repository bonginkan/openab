use crate::acp::connection::{AcpConnection, PendingMap, PendingResponse};
use crate::acp::protocol::ConfigOption;
use crate::config::AgentConfig;
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{oneshot, Mutex, RwLock};
use tokio::time::Instant;
use tracing::{info, warn};

type CancelHandle = (
    Arc<Mutex<tokio::process::ChildStdin>>,
    String,
    Arc<AtomicU64>,
    PendingMap,
    bool,
);

/// Combined state protected by a single lock to prevent deadlocks.
/// Lock ordering: never await a per-connection mutex while holding `state`.
struct PoolState {
    /// Active connections: thread_key → AcpConnection handle.
    active: HashMap<String, Arc<Mutex<AcpConnection>>>,
    /// Lock-free side-channel handles:
    /// thread_key -> (stdin, session_id, request_id_allocator, pending_registry,
    /// supports_steering).
    /// Stored separately so cancel can work without locking the connection.
    cancel_handles: HashMap<String, CancelHandle>,
    /// Suspended sessions: thread_key → ACP sessionId.
    /// Used at runtime to decide which thread can be resumed via `session/load`
    /// because it no longer has a live in-memory connection.
    suspended: HashMap<String, String>,
    /// Persisted resumable sessions: thread_key → ACP sessionId.
    /// Includes both suspended sessions and active sessions so a process restart
    /// can recover any live thread via `session/load`.
    persisted: HashMap<String, String>,
    /// Serializes create/resume work per thread so rapid same-thread requests
    /// cannot race each other into duplicate `session/load` attempts.
    creating: HashMap<String, Arc<Mutex<()>>>,
}

pub struct SessionPool {
    state: RwLock<PoolState>,
    config: AgentConfig,
    max_sessions: usize,
    mapping_path: PathBuf,
}

/// Outcome of `SessionPool::acquire`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionAcquire {
    /// A live connection for the thread was already running.
    Reused,
    /// The thread's saved session was restored via `session/load`.
    Resumed,
    /// A new session was started (`session/new`).
    Created,
    /// Resume-only request and no existing session could be used.
    Unavailable,
}

impl SessionAcquire {
    /// True when the session continues existing work (not a new session).
    pub fn is_existing(self) -> bool {
        matches!(self, Self::Reused | Self::Resumed)
    }
}

type EvictionCandidate = (String, Arc<Mutex<AcpConnection>>, Instant, Option<String>);

fn remove_if_same_handle<T>(
    map: &mut HashMap<String, Arc<Mutex<T>>>,
    key: &str,
    expected: &Arc<Mutex<T>>,
) -> Option<Arc<Mutex<T>>> {
    let should_remove = map
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(current, expected));
    if should_remove {
        map.remove(key)
    } else {
        None
    }
}

fn get_or_insert_gate(map: &mut HashMap<String, Arc<Mutex<()>>>, key: &str) -> Arc<Mutex<()>> {
    map.entry(key.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

impl SessionPool {
    pub fn new(config: AgentConfig, max_sessions: usize) -> Self {
        let openab_dir = std::env::var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/tmp"))
            .join(".openab");
        let _ = std::fs::create_dir_all(&openab_dir);
        let mapping_path = openab_dir.join("thread_map.json");
        let suspended = Self::load_mapping(&mapping_path);
        Self {
            state: RwLock::new(PoolState {
                active: HashMap::new(),
                cancel_handles: HashMap::new(),
                persisted: suspended.clone(),
                suspended,
                creating: HashMap::new(),
            }),
            config,
            max_sessions,
            mapping_path,
        }
    }

    fn load_mapping(path: &Path) -> HashMap<String, String> {
        match std::fs::read_to_string(path) {
            Ok(data) => serde_json::from_str(&data).unwrap_or_else(|e| {
                warn!(path = %path.display(), error = %e, "corrupt thread_map.json, starting fresh");
                HashMap::new()
            }),
            Err(_) => HashMap::new(),
        }
    }

    fn save_mapping(&self, persisted: &HashMap<String, String>) {
        let data = match serde_json::to_string_pretty(persisted) {
            Ok(d) => d,
            Err(e) => {
                warn!(error = %e, "failed to serialize thread mapping");
                return;
            }
        };
        let tmp = self.mapping_path.with_extension("json.tmp");
        if let Err(e) =
            std::fs::write(&tmp, &data).and_then(|_| std::fs::rename(&tmp, &self.mapping_path))
        {
            warn!(path = %self.mapping_path.display(), error = %e, "failed to persist thread mapping");
        }
    }

    /// Thread keys (e.g. `discord:<channel_id>`) that have a persisted
    /// resumable session. Lets adapters treat those threads as already
    /// participated-in across a process restart, since the in-memory
    /// participation caches start empty.
    pub async fn persisted_thread_keys(&self) -> Vec<String> {
        let state = self.state.read().await;
        state.persisted.keys().cloned().collect()
    }

    async fn spawn_initialized_connection(&self) -> Result<AcpConnection> {
        let mut conn = AcpConnection::spawn(
            &self.config.command,
            &self.config.args,
            &self.config.working_dir,
            &self.config.env,
            &self.config.inherit_env,
        )
        .await?;
        conn.initialize(self.codex_message_phases()).await?;
        Ok(conn)
    }

    pub(crate) fn codex_message_phases(&self) -> bool {
        self.config.codex_message_phases
    }

    pub async fn get_or_create(&self, thread_id: &str) -> Result<()> {
        self.acquire(thread_id, true).await.map(|_| ())
    }

    /// Make the thread's session available for a turn.
    ///
    /// With `allow_new == false` only an existing session may be used: a live
    /// connection is reused, or a saved session is restored via
    /// `session/load`. When neither is possible (no saved session, the agent
    /// cannot load sessions, or the load fails) this returns
    /// `SessionAcquire::Unavailable` and never runs `session/new`.
    pub async fn acquire(&self, thread_id: &str, allow_new: bool) -> Result<SessionAcquire> {
        let create_gate = {
            let mut state = self.state.write().await;
            get_or_insert_gate(&mut state.creating, thread_id)
        };
        let _create_guard = create_gate.lock().await;

        let (existing, saved_session_id) = {
            let state = self.state.read().await;
            (
                state.active.get(thread_id).cloned(),
                state.suspended.get(thread_id).cloned(),
            )
        };

        let had_existing = existing.is_some();
        let mut saved_session_id = saved_session_id;
        if let Some(conn) = existing.clone() {
            let conn = conn.lock().await;
            if conn.alive() {
                return Ok(SessionAcquire::Reused);
            }
            if saved_session_id.is_none() {
                saved_session_id = conn.acp_session_id.clone();
            }
        }

        // Snapshot active handles so we can inspect them outside the state lock.
        let snapshot: Vec<(String, Arc<Mutex<AcpConnection>>)> = {
            let state = self.state.read().await;
            state
                .active
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };

        let mut eviction_candidate: Option<EvictionCandidate> = None;
        let mut skipped_locked_candidates = 0usize;
        for (key, conn) in snapshot {
            if key == thread_id {
                continue;
            }
            let conn_handle = Arc::clone(&conn);
            let Ok(conn) = conn.try_lock() else {
                skipped_locked_candidates += 1;
                continue;
            };
            let candidate = (
                key,
                conn_handle,
                conn.last_active,
                conn.acp_session_id.clone(),
            );
            match &eviction_candidate {
                Some((_, _, oldest_last_active, _)) if candidate.2 >= *oldest_last_active => {}
                _ => eviction_candidate = Some(candidate),
            }
        }

        if !allow_new && saved_session_id.is_none() {
            info!(thread_id, "no existing session to resume; not creating one");
            return Ok(SessionAcquire::Unavailable);
        }

        // Build the replacement connection outside the state lock so one stuck
        // initialization does not block all unrelated sessions.
        let mut new_conn = self.spawn_initialized_connection().await?;

        let mut resumed = false;
        if let Some(ref sid) = saved_session_id {
            if new_conn.supports_load_session {
                match new_conn.session_load(sid, &self.config.working_dir).await {
                    Ok(()) => {
                        info!(thread_id, session_id = %sid, "session resumed via session/load");
                        resumed = true;
                    }
                    Err(e) if !allow_new => {
                        warn!(thread_id, session_id = %sid, error = %e, "session/load failed; resume-only request, not creating a new session");
                        return Ok(SessionAcquire::Unavailable);
                    }
                    Err(e) => {
                        warn!(thread_id, session_id = %sid, error = %e, "session/load failed, creating new session on a fresh agent process");
                        // The agent may still be replaying the stored session
                        // after the load timed out. Do not reuse that process
                        // for the new session; dropping it kills the process.
                        new_conn = self.spawn_initialized_connection().await?;
                    }
                }
            }
        }

        if !resumed && !allow_new {
            info!(
                thread_id,
                "agent cannot restore the saved session; not creating one"
            );
            return Ok(SessionAcquire::Unavailable);
        }

        if !resumed {
            new_conn.session_new(&self.config.working_dir).await?;
            // Surface the reset banner both for restored sessions and for stale
            // live entries that died before we could recover a resumable
            // session id. In both cases the caller is continuing after an
            // unexpected session loss.
            if had_existing || saved_session_id.is_some() {
                new_conn.session_reset = true;
            }
        }

        let cancel_handle = new_conn.cancel_handle();
        let request_id_allocator = new_conn.request_id_allocator();
        let pending_handle = new_conn.pending_handle();
        let cancel_session_id = new_conn.acp_session_id.clone().unwrap_or_default();
        let supports_steering = new_conn.supports_steering;
        let new_conn = Arc::new(Mutex::new(new_conn));

        let mut state = self.state.write().await;

        // Another task may have created a healthy connection while we were
        // initializing this one.
        if let Some(existing) = state.active.get(thread_id).cloned() {
            let Ok(existing) = existing.try_lock() else {
                return Ok(SessionAcquire::Reused);
            };
            if existing.alive() {
                return Ok(SessionAcquire::Reused);
            }
            warn!(thread_id, "stale connection, rebuilding");
            drop(existing);
            state.active.remove(thread_id);
            state.cancel_handles.remove(thread_id);
        }

        if state.active.len() >= self.max_sessions {
            if let Some((key, expected_conn, _, sid)) = eviction_candidate {
                if remove_if_same_handle(&mut state.active, &key, &expected_conn).is_some() {
                    state.cancel_handles.remove(&key);
                    info!(evicted = %key, "pool full, suspending oldest idle session");
                    if let Some(sid) = sid {
                        state.persisted.insert(key.clone(), sid.clone());
                        state.suspended.insert(key, sid);
                    } else {
                        state.persisted.remove(&key);
                    }
                } else {
                    warn!(evicted = %key, "pool full but eviction candidate changed before removal");
                }
            } else if skipped_locked_candidates > 0 {
                warn!(
                    max_sessions = self.max_sessions,
                    skipped_locked_candidates,
                    "pool full but all other sessions were busy during eviction scan"
                );
            }
        }

        if state.active.len() >= self.max_sessions {
            return Err(anyhow!("pool exhausted ({} sessions)", self.max_sessions));
        }

        if cancel_session_id.is_empty() {
            state.persisted.remove(thread_id);
        } else {
            state
                .persisted
                .insert(thread_id.to_string(), cancel_session_id.clone());
        }
        state.suspended.remove(thread_id);
        state.active.insert(thread_id.to_string(), new_conn);
        if !cancel_session_id.is_empty() {
            state.cancel_handles.insert(
                thread_id.to_string(),
                (
                    cancel_handle,
                    cancel_session_id,
                    request_id_allocator,
                    pending_handle,
                    supports_steering,
                ),
            );
        }
        self.save_mapping(&state.persisted);
        Ok(if resumed {
            SessionAcquire::Resumed
        } else {
            SessionAcquire::Created
        })
    }

    /// Get mutable access to a connection. Caller must have called get_or_create first.
    ///
    /// Only the per-connection `Mutex` is held during `f`; the pool-level
    /// `RwLock` is acquired briefly (read-only) to look up the `Arc` and then
    /// released, so other connections can be used concurrently.
    pub async fn with_connection<F, R>(&self, thread_id: &str, f: F) -> Result<R>
    where
        F: for<'a> FnOnce(
            &'a mut AcpConnection,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<R>> + Send + 'a>,
        >,
    {
        let conn = {
            let state = self.state.read().await;
            state
                .active
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no connection for thread {thread_id}"))?
        };

        let mut conn = conn.lock().await;
        f(&mut conn).await
    }

    /// Get cached configOptions for a session (e.g. available models).
    pub async fn get_config_options(&self, thread_id: &str) -> Vec<ConfigOption> {
        let state = self.state.read().await;
        let conn = match state.active.get(thread_id) {
            Some(c) => c.clone(),
            None => return Vec::new(),
        };
        drop(state);
        let conn = conn.lock().await;
        conn.config_options.clone()
    }

    /// Set a config option (e.g. model) via ACP and return updated options.
    pub async fn set_config_option(
        &self,
        thread_id: &str,
        config_id: &str,
        value: &str,
    ) -> Result<Vec<ConfigOption>> {
        let conn = {
            let state = self.state.read().await;
            state
                .active
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no connection for thread {thread_id}"))?
        };
        let mut conn = conn.lock().await;
        conn.set_config_option(config_id, value).await
    }

    /// Cancel the current in-flight operation for a session.
    /// Uses pre-stored cancel handles to avoid locking the connection (which is held during streaming).
    pub async fn cancel_session(&self, thread_id: &str) -> Result<()> {
        let (stdin, session_id, _, _, _) = {
            let state = self.state.read().await;
            state
                .cancel_handles
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no session for thread {thread_id}"))?
        };
        let data = serde_json::to_string(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": session_id}
        }))?;
        tracing::info!(session_id, "sending session/cancel");
        use tokio::io::AsyncWriteExt;
        let mut w = stdin.lock().await;
        w.write_all(data.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        Ok(())
    }

    /// Forward a steer prompt to a session's agent without locking the connection.
    ///
    /// Writes the steer request directly to the agent's stdin via the same
    /// lock-free `cancel_handles` path `cancel_session` uses. This lets a steer reach
    /// the agent while a turn is in flight — `with_connection` holds the per-connection
    /// `Mutex` for the entire turn, so the steer prompt cannot go through that path
    /// concurrently. Agents that advertise `_meta.steering.supported`
    /// (claude-agent-acp) get `_session/steering`; others get a second
    /// `session/prompt`, which the patched codex-acp fork injects into the
    /// running turn instead of starting a new one.
    ///
    /// The request id is registered as silent pending so the agent's JSON-RPC
    /// response is consumed without being mistaken for the in-flight prompt's
    /// completion. The steer's text notifications still flow through the active
    /// subscriber.
    pub async fn steer_session(
        &self,
        thread_id: &str,
        content_blocks: &[crate::acp::ContentBlock],
    ) -> Result<()> {
        let (stdin, session_id, next_id, pending, supports_steering) = {
            let state = self.state.read().await;
            state
                .cancel_handles
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no session for thread {thread_id}"))?
        };
        let request_id = next_id.fetch_add(1, Ordering::Relaxed);
        let prompt_json: Vec<serde_json::Value> =
            content_blocks.iter().map(|b| b.to_json()).collect();
        let method = crate::acp::connection::steer_method(supports_steering);
        let data = serde_json::to_string(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": {"sessionId": session_id, "prompt": prompt_json},
        }))?;
        tracing::info!(session_id, request_id, method, "sending mid-turn steer");
        use tokio::io::AsyncWriteExt;
        let (resp_tx, resp_rx) = oneshot::channel();
        // Take the writer first and check the turn while holding it, so the turn
        // cannot end between the check and the write while this waits for stdin.
        let mut w = stdin.lock().await;
        {
            // The dispatcher keeps a turn "in flight" until its answer is posted,
            // but the agent's turn ends when it answers the prompt. A steer sent
            // after that has no turn to join: claude-agent-acp drops it and a
            // codex-acp starts an unread turn of its own. Refuse it so the caller
            // buffers the message for the next turn instead.
            let mut map = pending.lock().await;
            if !crate::acp::connection::agent_turn_open(&map) {
                return Err(anyhow!("agent turn already ended for thread {thread_id}"));
            }
            map.insert(request_id, PendingResponse::silent(resp_tx));
        }

        let write_result: std::io::Result<()> = async {
            w.write_all(data.as_bytes()).await?;
            w.write_all(b"\n").await?;
            w.flush().await
        }
        .await;
        drop(w);
        if let Err(e) = write_result {
            pending.lock().await.remove(&request_id);
            return Err(e.into());
        }

        tokio::spawn(async move {
            match resp_rx.await {
                Ok(resp) if resp.error.is_some() => {
                    warn!(
                        request_id,
                        error = ?resp.error,
                        "mid-turn steer response resolved with error"
                    );
                }
                Ok(resp) if crate::acp::connection::steer_outcome_failed(resp.result.as_ref()) => {
                    warn!(
                        request_id,
                        method,
                        result = ?resp.result,
                        "mid-turn steer rejected by agent"
                    );
                }
                Ok(_) => {
                    tracing::debug!(request_id, "mid-turn steer response consumed");
                }
                Err(_) => {
                    warn!(
                        request_id,
                        "mid-turn steer response channel closed before resolution"
                    );
                }
            }
        });
        Ok(())
    }

    /// Reset a session: cancel any in-flight operation, remove the active connection,
    /// and clear all suspended state. The ACP process will be killed once the last
    /// Arc reference is dropped (after streaming finishes). The next message will
    /// trigger a fresh `get_or_create` with a new ACP session.
    pub async fn reset_session(&self, thread_id: &str) -> Result<()> {
        // Send session/cancel via the lock-free stdin handle first.
        // This stops in-flight streaming even while with_connection() holds the
        // connection mutex, so the old process finishes promptly.
        if let Some((stdin, session_id, _, _, _)) = {
            let state = self.state.read().await;
            state.cancel_handles.get(thread_id).cloned()
        } {
            let data = serde_json::to_string(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": session_id}
            }))?;
            tracing::info!(session_id, "reset: sending session/cancel");
            use tokio::io::AsyncWriteExt;
            let mut w = stdin.lock().await;
            let _ = w.write_all(data.as_bytes()).await;
            let _ = w.write_all(b"\n").await;
            let _ = w.flush().await;
        }

        let mut state = self.state.write().await;
        let had_active = state.active.remove(thread_id).is_some();
        state.cancel_handles.remove(thread_id);
        state.suspended.remove(thread_id);
        state.persisted.remove(thread_id);
        state.creating.remove(thread_id);
        self.save_mapping(&state.persisted);
        if had_active {
            info!(thread_id, "session reset");
            Ok(())
        } else {
            Err(anyhow!("no session for thread {thread_id}"))
        }
    }

    pub async fn cleanup_idle(&self, ttl_secs: u64) {
        let cutoff = Instant::now() - std::time::Duration::from_secs(ttl_secs);

        let snapshot: Vec<(String, Arc<Mutex<AcpConnection>>)> = {
            let state = self.state.read().await;
            state
                .active
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };

        let mut stale = Vec::new();
        for (key, conn) in snapshot {
            // Skip active sessions for this cleanup round instead of waiting on
            // their per-connection mutex. A busy session is not idle.
            let conn_handle = Arc::clone(&conn);
            let Ok(conn) = conn.try_lock() else {
                continue;
            };
            if conn.last_active < cutoff || !conn.alive() {
                stale.push((key, conn_handle, conn.acp_session_id.clone()));
            }
        }

        if stale.is_empty() {
            return;
        }

        let mut state = self.state.write().await;
        for (key, expected_conn, sid) in stale {
            if remove_if_same_handle(&mut state.active, &key, &expected_conn).is_some() {
                info!(thread_id = %key, "cleaning up idle session");
                state.cancel_handles.remove(&key);
                if let Some(sid) = sid {
                    state.persisted.insert(key.clone(), sid.clone());
                    state.suspended.insert(key, sid);
                } else {
                    state.persisted.remove(&key);
                }
            }
        }
        self.save_mapping(&state.persisted);
    }

    pub async fn shutdown(&self) {
        // Snapshot active handles, then drop state lock before awaiting
        // per-connection mutexes (lock ordering: never hold state while
        // awaiting a connection lock).
        let snapshot: Vec<(String, Arc<Mutex<AcpConnection>>)> = {
            let state = self.state.read().await;
            state
                .active
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };

        let mut session_ids: Vec<(String, String)> = Vec::new();
        for (key, conn) in snapshot {
            let conn = conn.lock().await;
            if let Some(sid) = conn.acp_session_id.clone() {
                session_ids.push((key, sid));
            }
        }

        let mut state = self.state.write().await;
        for (key, sid) in session_ids {
            state.persisted.insert(key.clone(), sid.clone());
            state.suspended.insert(key, sid);
        }
        self.save_mapping(&state.persisted);
        let count = state.active.len();
        state.active.clear();
        state.cancel_handles.clear();
        info!(count, "pool shutdown complete");
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{get_or_insert_gate, remove_if_same_handle};
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[test]
    fn remove_if_same_handle_removes_matching_entry() {
        let expected = Arc::new(Mutex::new(1_u8));
        let mut map = HashMap::from([("thread".to_string(), Arc::clone(&expected))]);

        let removed = remove_if_same_handle(&mut map, "thread", &expected);

        assert!(removed.is_some());
        assert!(map.is_empty());
    }

    #[test]
    fn remove_if_same_handle_keeps_replaced_entry() {
        let stale = Arc::new(Mutex::new(1_u8));
        let fresh = Arc::new(Mutex::new(2_u8));
        let mut map = HashMap::from([("thread".to_string(), Arc::clone(&fresh))]);

        let removed = remove_if_same_handle(&mut map, "thread", &stale);

        assert!(removed.is_none());
        let current = map.get("thread").expect("entry should remain");
        assert!(Arc::ptr_eq(current, &fresh));
    }

    #[test]
    fn get_or_insert_gate_reuses_gate_for_same_thread() {
        let mut map = HashMap::new();

        let first = get_or_insert_gate(&mut map, "thread");
        let second = get_or_insert_gate(&mut map, "thread");

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn persisted_mapping_can_include_active_and_suspended_sessions() {
        let persisted = HashMap::from([
            ("active-thread".to_string(), "session-active".to_string()),
            (
                "suspended-thread".to_string(),
                "session-suspended".to_string(),
            ),
        ]);

        let serialized =
            serde_json::to_string_pretty(&persisted).expect("serialize persisted mapping");
        let roundtrip: HashMap<String, String> =
            serde_json::from_str(&serialized).expect("deserialize persisted mapping");

        assert_eq!(
            roundtrip.get("active-thread"),
            Some(&"session-active".to_string())
        );
        assert_eq!(
            roundtrip.get("suspended-thread"),
            Some(&"session-suspended".to_string())
        );
    }

    /// Minimal ACP agent. Each process numbers itself from a shared counter.
    /// After a failed or unanswered `session/load` it replays the stored
    /// session into the next prompt, as a timed-out load can.
    #[cfg(unix)]
    const FAKE_AGENT: &str = r#"
n=$(( $(cat "$FAKE_DIR/spawns" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$FAKE_DIR/spawns"
if [ -n "$FAKE_FAIL_FROM_SPAWN" ] && [ "$n" -ge "$FAKE_FAIL_FROM_SPAWN" ]; then exit 1; fi
sid=""
replay=""
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/^.*"id":\([0-9][0-9]*\).*$/\1/p')
  method=$(printf '%s\n' "$line" | sed -n 's/^.*"method":"\([^"]*\)".*$/\1/p')
  echo "$n $method" >> "$FAKE_DIR/log"
  case "$method" in
    initialize)
      if [ "$FAKE_AIR_COMMENTARY" = "yes" ]; then
        case "$line" in *'"jetbrains":{"air":{"version":1}}'*) ;; *) exit 1 ;; esac
      fi
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"fake"}}}\n' "$id" ;;
    session/load)
      case "$FAKE_LOAD" in
        ok) sid=saved-session; printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
        reject) replay=1; printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"load rejected"}}\n' "$id" ;;
        *) replay=1 ;;
      esac ;;
    session/new)
      sid="fresh-$n"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid" ;;
    session/prompt)
      if [ "$FAKE_PROMPT_END" = "disconnect" ]; then
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"unfinished buffered output"}}}}\n' "$sid"
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","_meta":{"openai/codex-message-phase":"commentary"},"content":{"type":"text","text":"unsent commentary"}}}}\n' "$sid"
        kill -TERM "$$"
      fi
      if [ -n "$replay" ]; then
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"saved-session","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"replayed history"}}}}\n'
      fi
      if [ "$FAKE_COMMENTARY" = "yes" ]; then
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","_meta":{"openai/codex-message-phase":"commentary"},"content":{"type":"text","text":"checkpoint before final"}}}}\n' "$sid"
      fi
      if [ "$FAKE_AIR_COMMENTARY" = "yes" ]; then
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","_meta":{"jetbrains":{"air":{"version":1,"phase":"commentary"}}},"content":{"type":"text","text":"checkpoint during the wait"}}}}\n' "$sid"
        sleep 3
      fi
      if [ -n "$FAKE_PROMPT_SLEEP" ]; then sleep "$FAKE_PROMPT_SLEEP"; fi
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"answer from %s"}}}}\n' "$sid" "$n"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id" ;;
  esac
done
"#;

    #[cfg(unix)]
    const THREAD: &str = "discord:thread";

    /// Fake pool whose `THREAD` has a saved session (`saved-session`).
    #[cfg(unix)]
    pub(crate) fn fake_pool(dir: &std::path::Path, env: &[(&str, &str)]) -> super::SessionPool {
        fake_pool_with_saved(dir, env, true)
    }

    /// Fake pool; `THREAD` has a saved session only when `saved` is true.
    #[cfg(unix)]
    pub(crate) fn fake_pool_with_saved(
        dir: &std::path::Path,
        env: &[(&str, &str)],
        saved: bool,
    ) -> super::SessionPool {
        let script = dir.join("fake-agent.sh");
        std::fs::write(&script, FAKE_AGENT).unwrap();
        let codex_message_phases = env.contains(&("FAKE_AIR_COMMENTARY", "yes"));
        let mut env: HashMap<String, String> = env
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        env.insert("FAKE_DIR".into(), dir.to_string_lossy().into_owned());
        let saved = if saved {
            HashMap::from([(THREAD.to_string(), "saved-session".to_string())])
        } else {
            HashMap::new()
        };
        super::SessionPool {
            state: tokio::sync::RwLock::new(super::PoolState {
                active: HashMap::new(),
                cancel_handles: HashMap::new(),
                persisted: saved.clone(),
                suspended: saved,
                creating: HashMap::new(),
            }),
            config: crate::config::AgentConfig {
                command: "/bin/sh".into(),
                args: vec![script.to_string_lossy().into_owned()],
                working_dir: dir.to_string_lossy().into_owned(),
                env,
                inherit_env: Vec::new(),
                codex_message_phases,
            },
            max_sessions: 4,
            mapping_path: dir.join("thread_map.json"),
        }
    }

    /// Runs one prompt on the thread's connection and returns its session id
    /// and every streamed text chunk, without any adapter-side filtering.
    #[cfg(unix)]
    async fn prompt_once(pool: &super::SessionPool) -> (Option<String>, Vec<String>) {
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let mut conn = conn.lock().await;
        let (mut rx, request_id) = conn
            .session_prompt(vec![crate::acp::ContentBlock::Text { text: "hi".into() }])
            .await
            .unwrap();
        let mut texts = Vec::new();
        loop {
            let msg = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
                .await
                .expect("prompt timed out")
                .expect("agent closed the prompt stream");
            if msg.id == Some(request_id) {
                break;
            }
            if let Some(text) = msg
                .params
                .as_ref()
                .and_then(|params| params.pointer("/update/content/text"))
                .and_then(serde_json::Value::as_str)
            {
                texts.push(text.to_string());
            }
        }
        conn.prompt_done().await;
        (conn.acp_session_id.clone(), texts)
    }

    #[cfg(unix)]
    pub(crate) fn agent_log(dir: &std::path::Path) -> Vec<String> {
        std::fs::read_to_string(dir.join("log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_after_the_agent_answered_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);

        pool.get_or_create(THREAD).await.unwrap();
        prompt_once(&pool).await;

        let steer = vec![crate::acp::ContentBlock::Text {
            text: "late".into(),
        }];
        assert!(pool.steer_session(THREAD, &steer).await.is_err());
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            agent_log(dir.path()),
            ["1 initialize", "1 session/load", "1 session/prompt"]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_while_the_agent_turn_runs_is_sent() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "1")],
        );

        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let (mut rx, request_id) = conn
            .lock()
            .await
            .session_prompt(vec![crate::acp::ContentBlock::Text { text: "hi".into() }])
            .await
            .unwrap();

        let steer = vec![crate::acp::ContentBlock::Text {
            text: "more".into(),
        }];
        pool.steer_session(THREAD, &steer).await.unwrap();

        loop {
            let msg = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
                .await
                .expect("prompt timed out")
                .expect("agent closed the prompt stream");
            if msg.id == Some(request_id) {
                break;
            }
        }
        conn.lock().await.prompt_done().await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            agent_log(dir.path()),
            [
                "1 initialize",
                "1 session/load",
                "1 session/prompt",
                "1 session/prompt"
            ]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_waiting_for_stdin_when_the_turn_ends_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "1")],
        );

        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let (mut rx, request_id) = conn
            .lock()
            .await
            .session_prompt(vec![crate::acp::ContentBlock::Text { text: "hi".into() }])
            .await
            .unwrap();

        // Hold the writer so the steer waits for it while the turn is still open.
        let stdin = pool
            .state
            .read()
            .await
            .cancel_handles
            .get(THREAD)
            .cloned()
            .unwrap()
            .0;
        let held = stdin.lock().await;
        let steer_pool = std::sync::Arc::new(pool);
        let steering = {
            let pool = steer_pool.clone();
            tokio::spawn(async move {
                let steer = vec![crate::acp::ContentBlock::Text {
                    text: "late".into(),
                }];
                pool.steer_session(THREAD, &steer).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        loop {
            let msg = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
                .await
                .expect("prompt timed out")
                .expect("agent closed the prompt stream");
            if msg.id == Some(request_id) {
                break;
            }
        }
        drop(held);

        assert!(steering.await.unwrap().is_err());
        conn.lock().await.prompt_done().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejected_load_creates_session_on_fresh_process() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "reject")]);

        pool.get_or_create(THREAD).await.unwrap();
        let (session_id, texts) = prompt_once(&pool).await;

        assert_eq!(session_id.as_deref(), Some("fresh-2"));
        assert_eq!(texts, vec!["answer from 2".to_string()]);
        assert_eq!(
            agent_log(dir.path()),
            [
                "1 initialize",
                "1 session/load",
                "2 initialize",
                "2 session/new",
                "2 session/prompt"
            ]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_load_creates_session_on_fresh_process() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "silent")]);

        pool.get_or_create(THREAD).await.unwrap();
        let (session_id, texts) = prompt_once(&pool).await;

        assert_eq!(session_id.as_deref(), Some("fresh-2"));
        assert_eq!(texts, vec!["answer from 2".to_string()]);
        assert_eq!(
            agent_log(dir.path()),
            [
                "1 initialize",
                "1 session/load",
                "2 initialize",
                "2 session/new",
                "2 session/prompt"
            ]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn successful_load_keeps_process_and_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);

        pool.get_or_create(THREAD).await.unwrap();
        let (session_id, texts) = prompt_once(&pool).await;

        assert_eq!(session_id.as_deref(), Some("saved-session"));
        assert_eq!(texts, vec!["answer from 1".to_string()]);
        assert_eq!(
            agent_log(dir.path()),
            ["1 initialize", "1 session/load", "1 session/prompt"]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fresh_process_failure_after_rejected_load_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "reject"), ("FAKE_FAIL_FROM_SPAWN", "2")],
        );

        assert!(pool.get_or_create(THREAD).await.is_err());
        assert!(!pool.state.read().await.active.contains_key(THREAD));
        assert_eq!(agent_log(dir.path()), ["1 initialize", "1 session/load"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resume_only_without_saved_session_starts_no_agent() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool_with_saved(dir.path(), &[("FAKE_LOAD", "ok")], false);

        let acquired = pool.acquire(THREAD, false).await.unwrap();

        assert_eq!(acquired, super::SessionAcquire::Unavailable);
        assert!(!pool.state.read().await.active.contains_key(THREAD));
        assert!(agent_log(dir.path()).is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resume_only_rejected_load_creates_no_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "reject")]);

        let acquired = pool.acquire(THREAD, false).await.unwrap();

        assert_eq!(acquired, super::SessionAcquire::Unavailable);
        assert!(!pool.state.read().await.active.contains_key(THREAD));
        // The saved session stays resumable for a later ordinary message.
        assert!(pool.state.read().await.suspended.contains_key(THREAD));
        assert_eq!(agent_log(dir.path()), ["1 initialize", "1 session/load"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resume_only_restores_saved_session_and_reuses_live_one() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);

        assert_eq!(
            pool.acquire(THREAD, false).await.unwrap(),
            super::SessionAcquire::Resumed
        );
        assert_eq!(
            pool.acquire(THREAD, false).await.unwrap(),
            super::SessionAcquire::Reused
        );
        let (session_id, _) = prompt_once(&pool).await;
        assert_eq!(session_id.as_deref(), Some("saved-session"));
        assert_eq!(
            agent_log(dir.path()),
            ["1 initialize", "1 session/load", "1 session/prompt"]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ordinary_acquire_without_saved_session_creates_one() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool_with_saved(dir.path(), &[], false);

        assert_eq!(
            pool.acquire(THREAD, true).await.unwrap(),
            super::SessionAcquire::Created
        );
        assert_eq!(agent_log(dir.path()), ["1 initialize", "1 session/new"]);
    }
}
