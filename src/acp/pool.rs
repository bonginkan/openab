use crate::acp::connection::{
    not_stopped_in_time, AcpConnection, PendingMap, PendingResponse, RequestTimeout, StdinWriter,
    STOP_TIMEOUT,
};
use crate::acp::protocol::ConfigOption;
use crate::config::AgentConfig;
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{oneshot, Mutex, OwnedMutexGuard, RwLock};
use tokio::time::Instant;
use tracing::{info, warn};

type CancelHandle = (
    Arc<StdinWriter<tokio::process::ChildStdin>>,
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
    /// Per-thread start lock. A start holds it from its check for retired
    /// agents until its connection is placed, so rapid same-thread requests
    /// cannot race each other into duplicate `session/load` attempts. Every
    /// removal of a thread's connection takes it too, so no agent is retired
    /// for a thread between that check and the spawn. An entry is only
    /// forgotten while no task holds or waits on it.
    creating: HashMap<String, Arc<Mutex<()>>>,
}

pub struct SessionPool {
    state: RwLock<PoolState>,
    /// Connections taken out of the pool whose agent is not yet confirmed
    /// gone. A plain mutex, so a drop guard can add to it.
    retired: RetiredMap,
    /// How long a start waits for the thread's retired agents to be confirmed
    /// gone, a turn still holding one included.
    stop_timeout: std::time::Duration,
    /// How long a reset waits for a start in progress for its thread.
    reset_timeout: std::time::Duration,
    /// Threads whose later messages wait for a `/reset` in progress.
    reset_holds: Arc<ResetHolds>,
    config: AgentConfig,
    max_sessions: usize,
    mapping_path: PathBuf,
}

/// Thread key → connections removed from the pool (reset, idle cleanup,
/// eviction, a failed or abandoned start) whose agent's exit is not yet
/// confirmed. A start for the thread waits until they are all confirmed gone.
type RetiredMap = Arc<std::sync::Mutex<HashMap<String, Vec<Arc<Mutex<AcpConnection>>>>>>;

fn lock_retired(
    retired: &RetiredMap,
) -> std::sync::MutexGuard<'_, HashMap<String, Vec<Arc<Mutex<AcpConnection>>>>> {
    retired
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Take `conn` out of service for `thread_id`. Its agent is stopped in the
/// background from now on, and the next start for the thread waits until the
/// stop is confirmed (see [`stop_retired`]).
fn retire(retired: &RetiredMap, thread_id: &str, conn: Arc<Mutex<AcpConnection>>) {
    lock_retired(retired)
        .entry(thread_id.to_string())
        .or_default()
        .push(Arc::clone(&conn));
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let retired = Arc::clone(retired);
    let thread_id = thread_id.to_string();
    runtime.spawn(async move {
        if let Err(e) = stop_retired_conn(&retired, &thread_id, &conn, None).await {
            warn!(thread_id, error = %e, "retired agent not confirmed stopped; the next start for this thread retries");
        }
    });
}

/// Stop one retired agent and, once its exit is confirmed, forget it. With a
/// `(deadline, bound)`, waiting for a turn that still holds the connection
/// counts against the deadline, and the agent stays retired if its exit is
/// not confirmed by then.
async fn stop_retired_conn(
    retired: &RetiredMap,
    thread_id: &str,
    conn: &Arc<Mutex<AcpConnection>>,
    deadline: Option<(Instant, std::time::Duration)>,
) -> Result<()> {
    match deadline {
        None => conn.lock().await.stop().await?,
        Some((deadline, bound)) => {
            let Ok(mut conn) = tokio::time::timeout_at(deadline, conn.lock()).await else {
                return Err(not_stopped_in_time(bound));
            };
            conn.stop_by(deadline, bound).await?;
        }
    }
    let mut map = lock_retired(retired);
    if let Some(conns) = map.get_mut(thread_id) {
        conns.retain(|c| !Arc::ptr_eq(c, conn));
        if conns.is_empty() {
            map.remove(thread_id);
        }
    }
    Ok(())
}

/// Wait, for at most `bound` in all, until every agent retired for
/// `thread_id` is confirmed gone. An error means one may still be running,
/// and no agent may be started for the thread.
async fn stop_retired(
    retired: &RetiredMap,
    thread_id: &str,
    bound: std::time::Duration,
) -> Result<()> {
    let deadline = Instant::now() + bound;
    let conns = lock_retired(retired)
        .get(thread_id)
        .cloned()
        .unwrap_or_default();
    for conn in conns {
        stop_retired_conn(retired, thread_id, &conn, Some((deadline, bound))).await?;
    }
    Ok(())
}

/// An agent started for `thread_id` that is not in the pool yet. Dropped
/// before it is placed (an error return, or the starting task was aborted),
/// it is retired, so the next start for the thread waits for its exit.
struct Unplaced<'a> {
    retired: &'a RetiredMap,
    thread_id: &'a str,
    conn: Option<AcpConnection>,
}

impl<'a> Unplaced<'a> {
    fn new(retired: &'a RetiredMap, thread_id: &'a str, conn: AcpConnection) -> Self {
        Self {
            retired,
            thread_id,
            conn: Some(conn),
        }
    }

    /// Hand the connection over to the pool.
    fn place(mut self) -> AcpConnection {
        self.conn
            .take()
            .expect("an unplaced connection holds its agent")
    }

    /// Stop the agent and confirm that it exited. If that fails, it stays
    /// retired for its thread.
    async fn stop(mut self) -> Result<()> {
        if let Some(conn) = self.conn.as_mut() {
            conn.stop().await?;
        }
        self.conn = None;
        Ok(())
    }
}

impl std::ops::Deref for Unplaced<'_> {
    type Target = AcpConnection;

    fn deref(&self) -> &AcpConnection {
        self.conn
            .as_ref()
            .expect("an unplaced connection holds its agent")
    }
}

impl std::ops::DerefMut for Unplaced<'_> {
    fn deref_mut(&mut self) -> &mut AcpConnection {
        self.conn
            .as_mut()
            .expect("an unplaced connection holds its agent")
    }
}

impl Drop for Unplaced<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            retire(self.retired, self.thread_id, Arc::new(Mutex::new(conn)));
        }
    }
}

/// A session to evict from a full pool: its thread key, its connection held
/// so no turn starts on it, and its thread's start lock, if it has one.
/// Upper bound for a reset, waiting for a start in progress included.
const RESET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// What a reset that ran out of time was still waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResetWait {
    /// The agent's stdin, to write session/cancel.
    Cancel,
    /// A start for the thread in progress.
    Start,
}

/// A reset that did not finish in time. Nothing was reset; the session is
/// as it was.
#[derive(Debug)]
pub(crate) struct ResetTimeout {
    pub(crate) timeout: std::time::Duration,
    pub(crate) waiting_for: ResetWait,
}

impl std::fmt::Display for ResetTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.timeout.as_secs();
        match self.waiting_for {
            ResetWait::Cancel => {
                write!(
                    f,
                    "the agent did not take the cancel request within {secs}s"
                )
            }
            ResetWait::Start => {
                write!(
                    f,
                    "the agent for this thread was still starting after {secs}s"
                )
            }
        }
    }
}

impl std::error::Error for ResetTimeout {}

impl ResetTimeout {
    /// The `/reset` reply for this outcome, `dropped` buffered messages having
    /// been discarded before it.
    pub(crate) fn reply(&self, dropped: usize) -> String {
        let dropped = if dropped > 0 {
            format!(" Dropped {dropped} buffered message(s).")
        } else {
            String::new()
        };
        format!("⏳ Session not reset: {self}.{dropped} Try /reset again in a moment.")
    }
}

/// Threads with a `/reset` in progress, each with the number of its holds.
#[derive(Default)]
struct ResetHolds {
    held: std::sync::Mutex<HashMap<String, usize>>,
    released: tokio::sync::Notify,
}

impl ResetHolds {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, usize>> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_held(&self, thread_id: &str) -> bool {
        self.lock().contains_key(thread_id)
    }

    /// Returns once no `/reset` holds `thread_id`.
    async fn wait(&self, thread_id: &str) {
        loop {
            let released = self.released.notified();
            tokio::pin!(released);
            // Registered before the check, so a release in between wakes it.
            released.as_mut().enable();
            if !self.is_held(thread_id) {
                return;
            }
            released.await;
        }
    }
}

/// Holds one thread's later messages while its `/reset` runs; see
/// [`SessionPool::hold_for_reset`]. Dropping it releases them.
pub struct ResetHold {
    holds: Arc<ResetHolds>,
    thread_id: String,
}

impl Drop for ResetHold {
    fn drop(&mut self) {
        {
            let mut held = self.holds.lock();
            if let Some(count) = held.get_mut(&self.thread_id) {
                *count -= 1;
                if *count == 0 {
                    held.remove(&self.thread_id);
                }
            }
        }
        self.holds.released.notify_waiters();
    }
}

type EvictionCandidate = (
    String,
    OwnedMutexGuard<AcpConnection>,
    Option<OwnedMutexGuard<()>>,
);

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

/// Run one agent startup attempt (spawn + initialize) and, if it fails with a
/// request timeout, run it once more. A failed attempt must stop its agent and
/// confirm it exited before returning; if it cannot, it returns that error
/// instead of the timeout, so no retry starts. Errors other than a timeout are
/// returned as-is without a retry.
async fn start_with_retry<T, F, Fut>(mut attempt: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    const ATTEMPTS: u32 = 2;
    let mut attempt_no = 1;
    loop {
        let started = Instant::now();
        let err = match attempt().await {
            Ok(value) => return Ok(value),
            Err(e) => e,
        };
        let Some(timeout) = err.downcast_ref::<RequestTimeout>() else {
            return Err(err);
        };
        let elapsed_secs = started.elapsed().as_secs();
        warn!(
            attempt = attempt_no,
            elapsed_secs,
            error = %err,
            "agent startup timed out"
        );
        if attempt_no >= ATTEMPTS {
            return Err(anyhow!(
                "agent did not start in time ({} timed out after {} s, retried once)",
                timeout.method,
                timeout.timeout.as_secs()
            ));
        }
        attempt_no += 1;
    }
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
            retired: RetiredMap::default(),
            stop_timeout: STOP_TIMEOUT,
            reset_timeout: RESET_TIMEOUT,
            reset_holds: Arc::default(),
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

    /// Spawn an agent for `thread_id` and run `initialize`, retrying once on
    /// a timeout.
    async fn spawn_initialized_connection<'a>(
        &'a self,
        thread_id: &'a str,
    ) -> Result<Unplaced<'a>> {
        let codex_message_phases = self.codex_message_phases();
        start_with_retry(|| async {
            let conn = AcpConnection::spawn(
                &self.config.command,
                &self.config.args,
                &self.config.working_dir,
                &self.config.env,
                &self.config.inherit_env,
            )
            .await?;
            let mut conn = Unplaced::new(&self.retired, thread_id, conn);
            if let Err(e) = conn.initialize(codex_message_phases).await {
                conn.stop()
                    .await
                    .map_err(|stop_err| anyhow!("{stop_err} (startup failed: {e})"))?;
                return Err(e);
            }
            Ok(conn)
        })
        .await
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_reset_timeout(&mut self, timeout: std::time::Duration) {
        self.reset_timeout = timeout;
    }

    pub(crate) fn codex_message_phases(&self) -> bool {
        self.config.codex_message_phases
    }

    /// Holds the later messages of `thread_id` until the returned guard is
    /// dropped: their start, [`Self::get_or_create`], waits for it, so they
    /// reach the session that follows the reset and not the one it removes.
    /// Take it as soon as a `/reset` is accepted, before anything that can
    /// wait, and drop it once the reset is done or has failed.
    pub fn hold_for_reset(&self, thread_id: &str) -> ResetHold {
        *self
            .reset_holds
            .lock()
            .entry(thread_id.to_string())
            .or_default() += 1;
        ResetHold {
            holds: Arc::clone(&self.reset_holds),
            thread_id: thread_id.to_string(),
        }
    }

    pub async fn get_or_create(&self, thread_id: &str) -> Result<()> {
        let create_gate = {
            let mut state = self.state.write().await;
            get_or_insert_gate(&mut state.creating, thread_id)
        };
        // A broken connection this start found while it could not take the
        // start lock; see below.
        let mut broken: Option<Arc<Mutex<AcpConnection>>> = None;
        let (_create_guard, existing, saved_session_id) = loop {
            // A `/reset` accepted for the thread holds its later messages
            // until it is done, so they reach the session that follows it.
            self.reset_holds.wait(thread_id).await;
            let create_guard = create_gate.lock().await;
            if self.reset_holds.is_held(thread_id) {
                continue;
            }

            // An agent removed from this thread must be gone before another
            // starts for it. Every removal of the thread's connection takes
            // the start lock held from here, so none is retired between this
            // check and the spawn below.
            stop_retired(&self.retired, thread_id, self.stop_timeout).await?;

            let (existing, saved_session_id) = {
                let state = self.state.read().await;
                (
                    state.active.get(thread_id).cloned(),
                    state.suspended.get(thread_id).cloned(),
                )
            };
            let Some(conn) = existing else {
                break (create_guard, None, saved_session_id);
            };
            if broken
                .take()
                .is_some_and(|broken| Arc::ptr_eq(&broken, &conn))
            {
                // Still the broken connection. The starts waiting for it only
                // take it to find it unusable and never wait for the start
                // lock while they hold it, so wait for it under the start
                // lock and replace it. A turn still on it is waited for only
                // so long, then this start waits again without the start lock.
                match tokio::time::timeout(self.stop_timeout, Arc::clone(&conn).lock_owned()).await
                {
                    Ok(conn) => break (create_guard, Some(conn), saved_session_id),
                    Err(_) => continue,
                }
            }
            match Arc::clone(&conn).try_lock_owned() {
                Ok(conn) => break (create_guard, Some(conn), saved_session_id),
                Err(_) => {
                    // A turn holds the connection, maybe for long. Wait for
                    // it without the start lock, so a reset of the thread is
                    // not held up. Once the lock is ours, keep it while
                    // checking: handing it back and trying again would let
                    // the starts waiting for it pass it among themselves
                    // without end.
                    drop(create_guard);
                    let held = Arc::clone(&conn).lock_owned().await;
                    let current = self
                        .state
                        .read()
                        .await
                        .active
                        .get(thread_id)
                        .is_some_and(|active| Arc::ptr_eq(active, &conn));
                    if !current || self.reset_holds.is_held(thread_id) {
                        // Removed or replaced, or a reset is pending: check
                        // again from the start.
                        continue;
                    }
                    if held.alive() {
                        return Ok(());
                    }
                    // Broken: replace it, keeping it so the other starts
                    // waiting for it cannot pass it among themselves. The
                    // start lock comes first in lock order, so only try it;
                    // if another task has it, wait for the start lock alone
                    // and take the connection under it.
                    let Ok(create_guard) = create_gate.try_lock() else {
                        broken = Some(conn);
                        continue;
                    };
                    if self.reset_holds.is_held(thread_id) {
                        continue;
                    }
                    stop_retired(&self.retired, thread_id, self.stop_timeout).await?;
                    let (current, saved_session_id) = {
                        let state = self.state.read().await;
                        (
                            state
                                .active
                                .get(thread_id)
                                .is_some_and(|active| Arc::ptr_eq(active, &conn)),
                            state.suspended.get(thread_id).cloned(),
                        )
                    };
                    if !current {
                        continue;
                    }
                    break (create_guard, Some(held), saved_session_id);
                }
            }
        };

        let had_existing = existing.is_some();
        let replaced = existing
            .as_ref()
            .map(|conn| Arc::clone(OwnedMutexGuard::mutex(conn)));
        let mut saved_session_id = saved_session_id;
        if let Some(mut conn) = existing {
            if conn.alive() {
                return Ok(());
            }
            if saved_session_id.is_none() {
                saved_session_id = conn.acp_session_id.clone();
            }
            // A connection with an unusable stdin can still have a running
            // agent; it must be gone before its replacement starts.
            conn.stop().await?;
        }

        // Build the replacement connection outside the state lock so one stuck
        // initialization does not block all unrelated sessions.
        let mut new_conn = self.spawn_initialized_connection(thread_id).await?;

        let mut resumed = false;
        if let Some(ref sid) = saved_session_id {
            if new_conn.supports_load_session {
                match new_conn.session_load(sid, &self.config.working_dir).await {
                    Ok(()) => {
                        info!(thread_id, session_id = %sid, "session resumed via session/load");
                        resumed = true;
                    }
                    Err(e) => {
                        warn!(thread_id, session_id = %sid, error = %e, "session/load failed, creating new session on a fresh agent process");
                        // The agent may still be replaying the stored session
                        // after the load timed out. Do not reuse that process
                        // for the new session; stop it and confirm it exited
                        // before starting the fresh one.
                        new_conn.stop().await?;
                        new_conn = self.spawn_initialized_connection(thread_id).await?;
                    }
                }
            }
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

        // Until `new_conn` is placed, an early return retires its agent.
        let mut state = self.state.write().await;

        // Another task may have created a healthy connection while we were
        // initializing this one. The broken connection this start stopped is
        // replaced whoever holds it now: the starts waiting for it only take
        // it to find it unusable.
        if let Some(existing) = state.active.get(thread_id).cloned() {
            if !replaced
                .as_ref()
                .is_some_and(|replaced| Arc::ptr_eq(replaced, &existing))
            {
                let Ok(existing) = existing.try_lock() else {
                    return Ok(());
                };
                if existing.alive() {
                    return Ok(());
                }
            }
            warn!(thread_id, "stale connection, rebuilding");
            if let Some(stale) = state.active.remove(thread_id) {
                retire(&self.retired, thread_id, stale);
            }
            state.cancel_handles.remove(thread_id);
        }

        if state.active.len() >= self.max_sessions {
            // Pick the session to evict now rather than before the start: one
            // that was idle then may have begun a turn since. A session whose
            // connection is in use, or whose thread has a start in progress,
            // is not evicted. The guards are held until it is retired.
            let state = &mut *state;
            let mut candidate: Option<EvictionCandidate> = None;
            let mut skipped_busy = 0usize;
            for (key, conn) in &state.active {
                if key == thread_id {
                    continue;
                }
                let Ok(conn) = Arc::clone(conn).try_lock_owned() else {
                    skipped_busy += 1;
                    continue;
                };
                let start_guard = match state.creating.get(key) {
                    Some(gate) => match Arc::clone(gate).try_lock_owned() {
                        Ok(guard) => Some(guard),
                        Err(_) => {
                            skipped_busy += 1;
                            continue;
                        }
                    },
                    None => None,
                };
                if candidate
                    .as_ref()
                    .is_some_and(|(_, oldest, _)| oldest.last_active <= conn.last_active)
                {
                    continue;
                }
                candidate = Some((key.clone(), conn, start_guard));
            }
            if let Some((key, conn, _start_guard)) = candidate {
                let sid = conn.acp_session_id.clone();
                if let Some(evicted) = state.active.remove(&key) {
                    retire(&self.retired, &key, evicted);
                }
                state.cancel_handles.remove(&key);
                info!(evicted = %key, "pool full, suspending oldest idle session");
                if let Some(sid) = sid {
                    state.persisted.insert(key.clone(), sid.clone());
                    state.suspended.insert(key, sid);
                } else {
                    state.persisted.remove(&key);
                }
            } else if skipped_busy > 0 {
                warn!(
                    max_sessions = self.max_sessions,
                    skipped_busy, "pool full but all other sessions were busy"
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
        state.active.insert(
            thread_id.to_string(),
            Arc::new(Mutex::new(new_conn.place())),
        );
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
        Ok(())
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
        stdin.write_line(&data).await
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
        // A message held for a reset waits for the session after it; one
        // steered now would reach the agent being reset.
        if self.reset_holds.is_held(thread_id) {
            return Err(anyhow!("a reset is in progress for thread {thread_id}"));
        }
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
        let (resp_tx, resp_rx) = oneshot::channel();
        // Check the turn after taking the writer, so the turn cannot end
        // between the check and the write while this waits for stdin.
        let write_result = stdin
            .write_line_if(&data, || async {
                // A reset accepted, or the connection replaced, while this
                // waited for the writer: the agent is not the thread's next.
                let current = self
                    .state
                    .read()
                    .await
                    .cancel_handles
                    .get(thread_id)
                    .is_some_and(|handle| Arc::ptr_eq(&handle.0, &stdin));
                if !current || self.reset_holds.is_held(thread_id) {
                    return Err(anyhow!(
                        "the session for thread {thread_id} is being reset or was replaced"
                    ));
                }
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
                Ok(())
            })
            .await;
        if let Err(e) = write_result {
            pending.lock().await.remove(&request_id);
            return Err(e);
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
    /// and clear all suspended state. The removed agent is retired: it is
    /// stopped once any turn still holding it ends, and the next message's
    /// `get_or_create`, which starts a new ACP session, waits until its exit
    /// is confirmed.
    ///
    /// The reset waits at most `reset_timeout` in all. If session/cancel is
    /// not written or a start for the thread is still in progress by then,
    /// it fails with [`ResetTimeout`] and changes nothing.
    pub async fn reset_session(&self, thread_id: &str) -> Result<()> {
        let deadline = Instant::now() + self.reset_timeout;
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
            // Bounded, and fails at once on an unusable stdin, so a stuck
            // agent cannot hold up the reset. A failed write means the agent
            // is gone or unusable, and the reset goes on. A write that did not
            // finish by the deadline may still be pending on the agent's
            // stdin, so the reset stops here and changes nothing; a write cut
            // off mid-line leaves the connection unusable, and the next start
            // for the thread replaces it.
            if tokio::time::timeout_at(deadline, stdin.write_line(&data))
                .await
                .is_err()
            {
                warn!(thread_id, "reset timed out writing session/cancel");
                return Err(ResetTimeout {
                    timeout: self.reset_timeout,
                    waiting_for: ResetWait::Cancel,
                }
                .into());
            }
        }

        // Wait for a start in progress for the thread, one whose task was
        // aborted but not yet dropped included (dropping it retires its
        // agent), so the removal below cannot fall between that start's
        // check for retired agents and its spawn.
        let start_gate = {
            let mut state = self.state.write().await;
            get_or_insert_gate(&mut state.creating, thread_id)
        };
        let Ok(_start_guard) = tokio::time::timeout_at(deadline, start_gate.lock()).await else {
            warn!(thread_id, "reset timed out waiting for a start in progress");
            return Err(ResetTimeout {
                timeout: self.reset_timeout,
                waiting_for: ResetWait::Start,
            }
            .into());
        };

        let mut state = self.state.write().await;
        let removed = state.active.remove(thread_id);
        let had_active = removed.is_some();
        if let Some(old) = removed {
            retire(&self.retired, thread_id, old);
        }
        state.cancel_handles.remove(thread_id);
        state.suspended.remove(thread_id);
        state.persisted.remove(thread_id);
        // Forget the start lock unless another task holds or waits on it
        // (the map's entry and `start_gate` are the only references then).
        if state
            .creating
            .get(thread_id)
            .is_some_and(|gate| Arc::ptr_eq(gate, &start_gate))
            && Arc::strong_count(&start_gate) == 2
        {
            state.creating.remove(thread_id);
        }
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
                stale.push((
                    key,
                    conn_handle,
                    conn.last_active,
                    conn.acp_session_id.clone(),
                ));
            }
        }

        if stale.is_empty() {
            return;
        }

        let mut state = self.state.write().await;
        for (key, expected_conn, picked_last_active, sid) in stale {
            // A thread with a start in progress keeps its connection for this
            // round: removing it then could put an agent next to it.
            let _start_guard = match state.creating.get(&key) {
                Some(gate) => match Arc::clone(gate).try_lock_owned() {
                    Ok(guard) => Some(guard),
                    Err(_) => continue,
                },
                None => None,
            };
            // So does one that a turn took since it was picked: it is in use,
            // or it was used. Held until it is retired, so no turn starts on it.
            let Ok(conn_guard) = Arc::clone(&expected_conn).try_lock_owned() else {
                continue;
            };
            if conn_guard.last_active != picked_last_active {
                continue;
            }
            if let Some(idle) = remove_if_same_handle(&mut state.active, &key, &expected_conn) {
                retire(&self.retired, &key, idle);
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
    use super::{get_or_insert_gate, remove_if_same_handle, start_with_retry};
    use crate::acp::connection::RequestTimeout;
    use anyhow::anyhow;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
echo $$ > "$FAKE_DIR/pid-$n"
if [ -n "$FAKE_IGNORE_TERM" ]; then
  trap '' TERM
  sleep 600 &
  echo $! > "$FAKE_DIR/child-$n"
fi
k=1
while [ "$k" -lt "$n" ]; do
  for f in "pid-$k" "child-$k"; do
    if [ -f "$FAKE_DIR/$f" ] && kill -0 "$(cat "$FAKE_DIR/$f")" 2>/dev/null; then
      echo "$n started while $f ran" >> "$FAKE_DIR/overlap"
    fi
  done
  k=$((k + 1))
done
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
      if [ "$FAKE_STALL_INIT" = "$n" ]; then continue; fi
      if [ "$FAKE_SLOW_INIT" = "$n" ]; then sleep 1; fi
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"fake"}}}\n' "$id" ;;
    session/load)
      case "$FAKE_LOAD" in
        ok) sid=saved-session; printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id" ;;
        reject) replay=1; printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"load rejected"}}\n' "$id" ;;
        *) replay=1 ;;
      esac ;;
    session/new)
      if [ "$FAKE_REJECT_NEW" = "$n" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32000,"message":"new rejected"}}\n' "$id"
        continue
      fi
      sid="fresh-$n"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
      if [ "$FAKE_STALL_AFTER_NEW" = "$n" ]; then sleep 600; fi ;;
    session/prompt)
      printf '%s %s\n' "$n" "$line" >> "$FAKE_DIR/prompts"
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

    #[cfg(unix)]
    pub(crate) fn fake_pool(dir: &std::path::Path, env: &[(&str, &str)]) -> super::SessionPool {
        let script = dir.join("fake-agent.sh");
        std::fs::write(&script, FAKE_AGENT).unwrap();
        let codex_message_phases = env.contains(&("FAKE_AIR_COMMENTARY", "yes"));
        let mut env: HashMap<String, String> = env
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        env.insert("FAKE_DIR".into(), dir.to_string_lossy().into_owned());
        let saved = HashMap::from([(THREAD.to_string(), "saved-session".to_string())]);
        super::SessionPool {
            state: tokio::sync::RwLock::new(super::PoolState {
                active: HashMap::new(),
                cancel_handles: HashMap::new(),
                persisted: saved.clone(),
                suspended: saved,
                creating: HashMap::new(),
            }),
            retired: super::RetiredMap::default(),
            stop_timeout: super::STOP_TIMEOUT,
            reset_timeout: super::RESET_TIMEOUT,
            reset_holds: Arc::default(),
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
    pub(crate) async fn prompt_once(pool: &super::SessionPool) -> (Option<String>, Vec<String>) {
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

    /// Whether the process whose pid the fake agent wrote to `name` is running.
    #[cfg(unix)]
    fn pid_alive(dir: &std::path::Path, name: &str) -> bool {
        let pid: i32 = std::fs::read_to_string(dir.join(name))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        unsafe { libc::kill(pid, 0) == 0 }
    }

    #[cfg(unix)]
    fn agent_log(dir: &std::path::Path) -> Vec<String> {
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

    /// A steer that waits for the writer while a reset of the thread is
    /// accepted, or while the thread's connection is replaced, is refused
    /// although the old agent's turn is still open, so it does not reach the
    /// agent being reset or replaced.
    #[cfg(unix)]
    async fn steer_waiting_for_stdin_is_refused_when_the_session_goes(reset: bool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "2")],
        ));
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let (_rx, _request_id) = conn
            .lock()
            .await
            .session_prompt(vec![crate::acp::ContentBlock::Text { text: "hi".into() }])
            .await
            .unwrap();
        let stdin = stdin_of(&pool, THREAD).await;
        let held = stdin.lock().await;
        let steering = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move {
                let steer = vec![crate::acp::ContentBlock::Text {
                    text: "late".into(),
                }];
                pool.steer_session(THREAD, &steer).await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let _hold = if reset {
            Some(pool.hold_for_reset(THREAD))
        } else {
            pool.state.write().await.cancel_handles.remove(THREAD);
            None
        };
        drop(held);
        assert!(steering.await.unwrap().is_err());
        conn.lock().await.stop().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_waiting_for_stdin_when_a_reset_is_accepted_is_refused() {
        steer_waiting_for_stdin_is_refused_when_the_session_goes(true).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_waiting_for_stdin_when_the_connection_is_replaced_is_refused() {
        steer_waiting_for_stdin_is_refused_when_the_session_goes(false).await;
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

    /// An agent that ignores SIGTERM, with a child that does too, must be
    /// gone before the fresh agent for a rejected load starts.
    #[cfg(unix)]
    #[tokio::test]
    async fn rejected_load_stops_old_agent_before_starting_fresh_one() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "reject"), ("FAKE_IGNORE_TERM", "yes")],
        );

        pool.get_or_create(THREAD).await.unwrap();

        assert_eq!(
            std::fs::read_to_string(dir.path().join("overlap")).ok(),
            None,
            "fresh agent started while the old one ran"
        );
        assert!(!pid_alive(dir.path(), "pid-1"));
        assert!(!pid_alive(dir.path(), "child-1"));
        assert_eq!(
            agent_log(dir.path()),
            [
                "1 initialize",
                "1 session/load",
                "2 initialize",
                "2 session/new"
            ]
        );

        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        conn.lock().await.stop().await.unwrap();
        assert!(!pid_alive(dir.path(), "child-2"));
    }

    /// When exit cannot be confirmed in time, stopping fails with an error
    /// that is not a timeout, so `start_with_retry` does not start another.
    #[cfg(unix)]
    #[tokio::test]
    async fn agent_not_confirmed_gone_is_reported_as_not_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let mut conn = conn.lock().await;

        // Shorter than the SIGTERM grace, and the agent ignores SIGTERM.
        let err = conn
            .stop_within(std::time::Duration::from_millis(300))
            .await
            .expect_err("the agent is still running");
        assert!(err
            .to_string()
            .starts_with("the old agent could not be stopped"));
        assert!(err.downcast_ref::<RequestTimeout>().is_none());
        assert!(pid_alive(dir.path(), "pid-1"));

        conn.stop().await.unwrap();
        assert!(!pid_alive(dir.path(), "pid-1"));
        assert!(!pid_alive(dir.path(), "child-1"));
    }

    /// The agent stops reading stdin after `session/new`. A large prompt write
    /// is cut off by the write deadline and cleans up after itself; cancel,
    /// steer and reset then return at once, and the next prompt runs on a
    /// fresh agent.
    #[cfg(unix)]
    #[tokio::test]
    async fn stalled_prompt_write_does_not_block_cancel_reset_or_next_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_STALL_AFTER_NEW", "1")]);
        pool.state.write().await.suspended.clear();
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let pending = {
            let conn = conn.lock().await;
            conn.cancel_handle()
                .set_write_timeout(std::time::Duration::from_millis(300));
            conn.pending_handle()
        };

        let prompt = vec![crate::acp::ContentBlock::Text {
            text: "x".repeat(1 << 20),
        }];
        let err = conn
            .lock()
            .await
            .session_prompt(prompt)
            .await
            .expect_err("the prompt write stalls");
        assert!(err
            .to_string()
            .starts_with("timeout writing to agent stdin"));
        assert!(pending.lock().await.is_empty());
        assert!(!conn.lock().await.alive());

        let quick = std::time::Duration::from_secs(2);
        let steer = vec![crate::acp::ContentBlock::Text {
            text: "more".into(),
        }];
        let cancel = tokio::time::timeout(quick, pool.cancel_session(THREAD)).await;
        assert!(cancel.expect("cancel returns").is_err());
        let steered = tokio::time::timeout(quick, pool.steer_session(THREAD, &steer)).await;
        assert!(steered.expect("steer returns").is_err());
        tokio::time::timeout(quick, pool.reset_session(THREAD))
            .await
            .expect("reset returns")
            .unwrap();
        drop(conn);

        pool.get_or_create(THREAD).await.unwrap();
        let (session_id, texts) = prompt_once(&pool).await;
        assert_eq!(session_id.as_deref(), Some("fresh-2"));
        assert_eq!(texts, vec!["answer from 2".to_string()]);
    }

    /// Lines the fake agent `new` wrote because agent `old`, or the child it
    /// started, was still running when `new` started.
    #[cfg(unix)]
    fn overlaps(dir: &std::path::Path, new: u32, old: u32) -> Vec<String> {
        std::fs::read_to_string(dir.join("overlap"))
            .unwrap_or_default()
            .lines()
            .filter(|line| {
                *line == format!("{new} started while pid-{old} ran")
                    || *line == format!("{new} started while child-{old} ran")
            })
            .map(str::to_string)
            .collect()
    }

    /// Asserts that agent `old` and its child were gone when agent `new`
    /// started, and are gone now.
    #[cfg(unix)]
    fn assert_no_overlap(dir: &std::path::Path, new: u32, old: u32) {
        assert_eq!(
            overlaps(dir, new, old),
            Vec::<String>::new(),
            "agent {new} started while agent {old} ran"
        );
        assert!(!pid_alive(dir, &format!("pid-{old}")));
        assert!(!pid_alive(dir, &format!("child-{old}")));
    }

    /// SIGKILLs the process group of the fake agent whose pid is in `name`.
    #[cfg(unix)]
    fn kill_group(dir: &std::path::Path, name: &str) {
        let pid: i32 = std::fs::read_to_string(dir.join(name))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: a plain signal to the test's own agent group.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }

    /// Stops every agent still in the pool, so no test leaves one running.
    #[cfg(unix)]
    pub(crate) async fn stop_active(pool: &super::SessionPool) {
        let conns: Vec<_> = pool.state.read().await.active.values().cloned().collect();
        for conn in conns {
            conn.lock().await.stop().await.unwrap();
        }
    }

    /// C1-c: an agent that ignores SIGTERM must be gone before the agent that
    /// replaces it after a reset starts.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_waits_for_old_agent_before_respawn() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.get_or_create(THREAD).await.unwrap();

        pool.reset_session(THREAD).await.unwrap();
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c: the same after an idle cleanup removed the connection.
    #[cfg(unix)]
    #[tokio::test]
    async fn idle_cleanup_waits_for_old_agent_before_respawn() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.get_or_create(THREAD).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        pool.cleanup_idle(0).await;
        assert!(!pool.state.read().await.active.contains_key(THREAD));
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c: the same after a full pool evicted the connection.
    #[cfg(unix)]
    #[tokio::test]
    async fn full_pool_eviction_waits_for_old_agent_before_respawn() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.max_sessions = 1;
        pool.get_or_create(THREAD).await.unwrap();
        pool.get_or_create("discord:other").await.unwrap();
        assert!(!pool.state.read().await.active.contains_key(THREAD));

        // Agent 3 replaces agent 1 for THREAD and evicts agent 2.
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 3, 1);
        stop_active(&pool).await;
        kill_group(dir.path(), "pid-2");
    }

    /// C1-c: the same after the agent rejected `session/new`.
    #[cfg(unix)]
    #[tokio::test]
    async fn rejected_session_new_waits_for_old_agent_before_respawn() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_REJECT_NEW", "1"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.state.write().await.suspended.clear();

        assert!(pool.get_or_create(THREAD).await.is_err());
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c: the same after the task starting the agent was aborted during
    /// `initialize`.
    #[cfg(unix)]
    #[tokio::test]
    async fn aborted_initialize_waits_for_old_agent_before_respawn() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_STALL_INIT", "1"), ("FAKE_IGNORE_TERM", "yes")],
        ));
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !agent_log(dir.path()).contains(&"1 initialize".to_string()) {
            assert!(
                std::time::Instant::now() < deadline,
                "agent 1 never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        starting.abort();
        assert!(starting.await.unwrap_err().is_cancelled());

        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c: when the old agent's exit cannot be confirmed, the next start
    /// for its thread fails, each time, instead of starting an agent next to
    /// it. Once it is confirmed, the start goes ahead.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_fails_while_old_agent_cannot_be_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.get_or_create(THREAD).await.unwrap();
        // Shorter than the SIGTERM grace, and the agent ignores SIGTERM.
        pool.stop_timeout = std::time::Duration::from_millis(100);

        pool.reset_session(THREAD).await.unwrap();
        for _ in 0..2 {
            let err = pool
                .get_or_create(THREAD)
                .await
                .expect_err("the old agent is still running");
            assert!(err
                .to_string()
                .starts_with("the old agent could not be stopped"));
            assert!(pid_alive(dir.path(), "pid-1"));
            // No second agent was spawned.
            assert_eq!(
                std::fs::read_to_string(dir.path().join("spawns"))
                    .unwrap()
                    .trim(),
                "1"
            );
        }

        pool.stop_timeout = super::STOP_TIMEOUT;
        pool.get_or_create(THREAD).await.unwrap();
        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// Waits until the fake agents' log has `line`.
    #[cfg(unix)]
    pub(crate) async fn wait_for_log(dir: &std::path::Path, line: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !agent_log(dir).iter().any(|l| l == line) {
            assert!(
                std::time::Instant::now() < deadline,
                "no {line:?} in the log"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Puts a retired agent for THREAD in the pool whose connection the
    /// caller holds, so a start for THREAD waits in its check for retired
    /// agents until the guard is dropped.
    #[cfg(unix)]
    async fn hold_start_in_retired_check(
        pool: &super::SessionPool,
        dir: &std::path::Path,
    ) -> tokio::sync::OwnedMutexGuard<crate::acp::connection::AcpConnection> {
        let decoy = crate::acp::connection::AcpConnection::spawn(
            "/bin/sh",
            &["-c".into(), "exec sleep 600".into()],
            &dir.to_string_lossy(),
            &HashMap::new(),
            &[],
        )
        .await
        .unwrap();
        let decoy = Arc::new(Mutex::new(decoy));
        let held = Arc::clone(&decoy).lock_owned().await;
        super::lock_retired(&pool.retired)
            .entry(THREAD.to_string())
            .or_default()
            .push(decoy);
        held
    }

    /// C1-c ordering A: the task starting an agent is aborted during
    /// `initialize` and the thread is reset at once, before the aborted task
    /// has been dropped. The next start must wait for that agent.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_right_after_aborting_a_start_waits_for_its_agent() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[
                ("FAKE_LOAD", "ok"),
                ("FAKE_STALL_INIT", "2"),
                ("FAKE_IGNORE_TERM", "yes"),
            ],
        ));
        pool.get_or_create(THREAD).await.unwrap();
        pool.reset_session(THREAD).await.unwrap();
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        wait_for_log(dir.path(), "2 initialize").await;

        // As the reset command does: abort, without waiting, then reset.
        starting.abort();
        let _ = pool.reset_session(THREAD).await;
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 3, 2);
        stop_active(&pool).await;
    }

    /// C1-c ordering B: idle cleanup removes the thread's connection while a
    /// start for the thread is past its check for retired agents. The start
    /// must not run an agent next to the removed one.
    #[cfg(unix)]
    #[tokio::test]
    async fn idle_cleanup_during_a_start_does_not_overlap_agents() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        ));
        pool.get_or_create(THREAD).await.unwrap();
        let held = hold_start_in_retired_check(&pool, dir.path()).await;
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        pool.cleanup_idle(0).await;
        drop(held);
        starting.await.unwrap().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        pool.cleanup_idle(0).await;
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c ordering B: the same with a reset.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_during_a_start_does_not_overlap_agents() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        ));
        pool.get_or_create(THREAD).await.unwrap();
        let held = hold_start_in_retired_check(&pool, dir.path()).await;
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let resetting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.reset_session(THREAD).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(held);
        starting.await.unwrap().unwrap();
        resetting.await.unwrap().unwrap();
        pool.get_or_create(THREAD).await.unwrap();

        assert_no_overlap(dir.path(), 2, 1);
        stop_active(&pool).await;
    }

    /// C1-c: a turn that keeps the removed connection busy must not hold up
    /// the next start past the stop deadline. The start fails, without
    /// starting an agent, and succeeds once the turn has ended.
    #[cfg(unix)]
    #[tokio::test]
    async fn respawn_fails_in_time_while_a_turn_holds_the_old_agent() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);
        pool.get_or_create(THREAD).await.unwrap();
        let old = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let turn = old.lock().await;

        pool.reset_session(THREAD).await.unwrap();
        let started = std::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            pool.get_or_create(THREAD),
        )
        .await
        .expect("the start waited past the stop deadline")
        .expect_err("the old agent is still in use");
        assert!(started.elapsed() < std::time::Duration::from_secs(12));
        assert!(err
            .to_string()
            .starts_with("the old agent could not be stopped"));
        assert!(pid_alive(dir.path(), "pid-1"));
        assert_eq!(
            std::fs::read_to_string(dir.path().join("spawns"))
                .unwrap()
                .trim(),
            "1"
        );

        drop(turn);
        pool.get_or_create(THREAD).await.unwrap();
        assert_eq!(overlaps(dir.path(), 2, 1), Vec::<String>::new());
        assert!(!pid_alive(dir.path(), "pid-1"));
        stop_active(&pool).await;
    }

    /// A full pool must not evict a session that began a turn while the new
    /// agent was starting: the start is refused instead, and the busy session
    /// stays in the pool.
    #[cfg(unix)]
    #[tokio::test]
    async fn full_pool_does_not_evict_a_session_that_became_busy() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok"), ("FAKE_SLOW_INIT", "2")]);
        pool.max_sessions = 1;
        let pool = Arc::new(pool);
        pool.get_or_create("discord:other").await.unwrap();
        let other = pool
            .state
            .read()
            .await
            .active
            .get("discord:other")
            .cloned()
            .unwrap();

        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        wait_for_log(dir.path(), "2 initialize").await;
        let turn = other.lock().await;

        let err = tokio::time::timeout(std::time::Duration::from_secs(15), starting)
            .await
            .expect("the start hung")
            .unwrap()
            .expect_err("the only other session is busy");
        assert!(err.to_string().starts_with("pool exhausted"));
        assert!(pool
            .state
            .read()
            .await
            .active
            .get("discord:other")
            .is_some_and(|conn| Arc::ptr_eq(conn, &other)));
        assert!(pid_alive(dir.path(), "pid-1"));

        drop(turn);
        stop_active(&pool).await;
    }

    /// A start waiting for a connection that a turn holds, the turn and the
    /// start both outside the dispatcher (two cron fires on one thread), must
    /// not hold up a reset of the thread. After the turn, the start runs a
    /// fresh agent, once the old one is gone.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_is_not_held_up_by_a_start_waiting_for_a_busy_connection() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create(THREAD).await.unwrap();
        let old = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let turn = old.lock().await;
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        tokio::time::timeout(
            std::time::Duration::from_secs(12),
            pool.reset_session(THREAD),
        )
        .await
        .expect("the reset waited past its deadline")
        .unwrap();

        drop(turn);
        starting.await.unwrap().unwrap();
        assert_eq!(overlaps(dir.path(), 2, 1), Vec::<String>::new());
        assert!(!pid_alive(dir.path(), "pid-1"));
        stop_active(&pool).await;
    }

    /// A reset while a start for the thread is in progress past the reset
    /// deadline fails with its own error, not "no session", and changes
    /// nothing; the start completes, and a later reset goes ahead.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_times_out_while_a_start_is_in_progress() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok"), ("FAKE_SLOW_INIT", "1")]);
        pool.reset_timeout = std::time::Duration::from_millis(200);
        let pool = Arc::new(pool);
        let starting = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.get_or_create(THREAD).await })
        };
        wait_for_log(dir.path(), "1 initialize").await;

        let started = std::time::Instant::now();
        let err = pool
            .reset_session(THREAD)
            .await
            .expect_err("the start is still in progress");
        assert!(started.elapsed() < std::time::Duration::from_millis(900));
        assert!(err.downcast_ref::<super::ResetTimeout>().is_some());

        starting.await.unwrap().unwrap();
        assert!(pool.state.read().await.active.contains_key(THREAD));
        assert!(pid_alive(dir.path(), "pid-1"));
        pool.reset_session(THREAD).await.unwrap();
        assert!(!pool.state.read().await.active.contains_key(THREAD));
    }

    /// Idle cleanup picks a connection, a turn starts on it, then cleanup
    /// goes on: the connection is in use and must stay in the pool.
    #[cfg(unix)]
    #[tokio::test]
    async fn idle_cleanup_keeps_a_connection_a_turn_took_after_it_was_picked() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        // Cleanup picks the idle connection, then waits for the state lock.
        let reading = pool.state.read().await;
        let cleaning = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move { pool.cleanup_idle(0).await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut turn = conn.lock().await;
        turn.last_active = tokio::time::Instant::now();
        drop(reading);
        cleaning.await.unwrap();

        assert!(pool
            .state
            .read()
            .await
            .active
            .get(THREAD)
            .is_some_and(|active| Arc::ptr_eq(active, &conn)));
        pool.cancel_session(THREAD).await.unwrap();
        drop(turn);
        stop_active(&pool).await;
    }

    /// The stdin handle `reset_session` writes session/cancel to.
    #[cfg(unix)]
    pub(crate) async fn stdin_of(
        pool: &super::SessionPool,
        thread_id: &str,
    ) -> Arc<crate::acp::connection::StdinWriter<tokio::process::ChildStdin>> {
        let state = pool.state.read().await;
        Arc::clone(&state.cancel_handles.get(thread_id).unwrap().0)
    }

    /// Holds the start lock of `thread_id`, as a start in progress does.
    #[cfg(unix)]
    pub(crate) async fn hold_start_lock(
        pool: &super::SessionPool,
        thread_id: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = get_or_insert_gate(&mut pool.state.write().await.creating, thread_id);
        gate.lock_owned().await
    }

    /// `waiters` starts for the thread wait while a turn holds its connection,
    /// as cron fires on one thread do, on a single-threaded runtime. Each must
    /// get through and run its own prompt once the turn ends.
    #[cfg(unix)]
    async fn waiting_starts_each_get_through(waiters: usize) {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let turn = conn.lock().await;
        let fires: Vec<_> = (0..waiters)
            .map(|_| {
                let pool = Arc::clone(&pool);
                tokio::spawn(async move {
                    pool.get_or_create(THREAD).await.unwrap();
                    prompt_once(&pool).await;
                })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(turn);

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            for fire in fires {
                fire.await.unwrap();
            }
        })
        .await
        .expect("a waiting start never got through");
        let prompts = agent_log(dir.path())
            .iter()
            .filter(|line| *line == "1 session/prompt")
            .count();
        assert_eq!(prompts, waiters);
        stop_active(&pool).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn two_waiting_starts_each_get_through() {
        waiting_starts_each_get_through(2).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn three_waiting_starts_each_get_through() {
        waiting_starts_each_get_through(3).await;
    }

    /// `waiters` starts wait for the connection a turn holds when its agent
    /// becomes unusable: it disconnects, or a write to its stdin is cut off
    /// mid-line. On a single-threaded runtime, every waiter must get through
    /// and exactly one replacement agent must start.
    #[cfg(unix)]
    async fn waiting_starts_replace_a_broken_connection_once(waiters: usize, disconnect: bool) {
        let dir = tempfile::tempdir().unwrap();
        let env: &[(&str, &str)] = if disconnect {
            &[("FAKE_LOAD", "ok")]
        } else {
            &[("FAKE_LOAD", "ok"), ("FAKE_STALL_AFTER_NEW", "1")]
        };
        let pool = Arc::new(fake_pool(dir.path(), env));
        if !disconnect {
            pool.state.write().await.suspended.clear();
        }
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let mut turn = conn.lock().await;
        let fires: Vec<_> = (0..waiters)
            .map(|_| {
                let pool = Arc::clone(&pool);
                tokio::spawn(async move {
                    pool.get_or_create(THREAD).await.unwrap();
                    prompt_once(&pool).await;
                })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        if disconnect {
            kill_group(dir.path(), "pid-1");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while turn.alive() {
                assert!(std::time::Instant::now() < deadline, "agent 1 never went");
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        } else {
            turn.cancel_handle()
                .set_write_timeout(std::time::Duration::from_millis(300));
            let prompt = vec![crate::acp::ContentBlock::Text {
                text: "x".repeat(1 << 20),
            }];
            turn.session_prompt(prompt)
                .await
                .expect_err("the prompt write stalls");
            assert!(!turn.alive());
        }
        drop(turn);

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            for fire in fires {
                fire.await.unwrap();
            }
        })
        .await
        .expect("a waiting start never got through");
        let spawns = std::fs::read_to_string(dir.path().join("spawns")).unwrap();
        assert_eq!(spawns.trim(), "2");
        let prompts = agent_log(dir.path())
            .iter()
            .filter(|line| *line == "2 session/prompt")
            .count();
        assert_eq!(prompts, waiters);
        stop_active(&pool).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn two_waiting_starts_replace_a_disconnected_agent_once() {
        waiting_starts_replace_a_broken_connection_once(2, true).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn three_waiting_starts_replace_a_disconnected_agent_once() {
        waiting_starts_replace_a_broken_connection_once(3, true).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn two_waiting_starts_replace_an_agent_cut_off_mid_write_once() {
        waiting_starts_replace_a_broken_connection_once(2, false).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn three_waiting_starts_replace_an_agent_cut_off_mid_write_once() {
        waiting_starts_replace_a_broken_connection_once(3, false).await;
    }

    /// A reset whose session/cancel cannot be written by the deadline fails
    /// with its own error and changes nothing: the connection and its cancel
    /// registration stay, and a later cancel still reaches the agent.
    #[cfg(unix)]
    #[tokio::test]
    async fn reset_fails_when_its_cancel_cannot_be_written_in_time() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);
        pool.reset_timeout = std::time::Duration::from_millis(250);
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let stdin = stdin_of(&pool, THREAD).await;

        let held = stdin.lock().await;
        let started = std::time::Instant::now();
        let err = pool
            .reset_session(THREAD)
            .await
            .expect_err("the cancel was not written");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(err.downcast_ref::<super::ResetTimeout>().is_some());
        drop(held);

        {
            let state = pool.state.read().await;
            assert!(state
                .active
                .get(THREAD)
                .is_some_and(|active| Arc::ptr_eq(active, &conn)));
            assert!(state.cancel_handles.contains_key(THREAD));
        }
        assert!(super::lock_retired(&pool.retired).is_empty());
        pool.cancel_session(THREAD).await.unwrap();
        stop_active(&pool).await;
    }

    /// Messages for the thread after a `/reset` was accepted wait for it and
    /// reach the session that follows: one that starts afterwards, and one
    /// that was already waiting for the connection a turn held.
    #[cfg(unix)]
    #[tokio::test]
    async fn messages_after_an_accepted_reset_reach_the_next_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        let message = || {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move {
                pool.get_or_create(THREAD).await.unwrap();
                prompt_once(&pool).await;
            })
        };
        let turn = conn.lock().await;
        let waiting = message();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let hold = pool.hold_for_reset(THREAD);
        let later = message();
        // The reset's session/cancel ends the turn before the reset goes on.
        drop(turn);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(!waiting.is_finished() && !later.is_finished());
        assert!(!agent_log(dir.path()).contains(&"1 session/prompt".to_string()));

        pool.reset_session(THREAD).await.unwrap();
        drop(hold);
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            waiting.await.unwrap();
            later.await.unwrap();
        })
        .await
        .expect("a held message never went on");
        let log = agent_log(dir.path());
        assert!(!log.contains(&"1 session/prompt".to_string()), "{log:?}");
        let prompts = log
            .iter()
            .filter(|line| *line == "2 session/prompt")
            .count();
        assert_eq!(prompts, 2, "{log:?}");
        stop_active(&pool).await;
    }

    /// C1-b: the child was reaped elsewhere, so `try_wait` reports ECHILD,
    /// while a process it started is still in its group. Stopping must keep
    /// going until the group is gone instead of reporting success.
    #[cfg(unix)]
    #[tokio::test]
    async fn stop_waits_for_the_group_when_the_child_was_reaped_elsewhere() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_IGNORE_TERM", "yes")],
        );
        pool.get_or_create(THREAD).await.unwrap();
        let pid: i32 = std::fs::read_to_string(dir.path().join("pid-1"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: plain signal and wait calls on the test's own child.
        unsafe {
            assert_eq!(libc::kill(pid, libc::SIGKILL), 0);
            let mut status = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        }
        assert!(pid_alive(dir.path(), "child-1"));

        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
        conn.lock().await.stop().await.unwrap();
        assert!(!pid_alive(dir.path(), "child-1"));
    }

    /// M1: a prompt whose task is aborted while it waits for the agent's
    /// stdin must not leave its turn open. Otherwise a steer after the next
    /// reply is taken as part of a turn and sent as an extra prompt.
    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_aborted_while_waiting_for_stdin_leaves_no_open_turn() {
        let dir = tempfile::tempdir().unwrap();
        let pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);
        pool.get_or_create(THREAD).await.unwrap();
        let conn = pool.state.read().await.active.get(THREAD).cloned().unwrap();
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
        let sending = {
            let conn = Arc::clone(&conn);
            tokio::spawn(async move {
                conn.lock()
                    .await
                    .session_prompt(vec![crate::acp::ContentBlock::Text {
                        text: "aborted".into(),
                    }])
                    .await
                    .map(|_| ())
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        sending.abort();
        assert!(sending.await.unwrap_err().is_cancelled());
        drop(held);

        prompt_once(&pool).await;
        let pending = conn.lock().await.pending_handle();
        assert!(pending.lock().await.is_empty());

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

    fn init_timeout() -> anyhow::Error {
        RequestTimeout {
            method: "initialize".into(),
            written: true,
            timeout: std::time::Duration::from_secs(30),
        }
        .into()
    }

    /// Stands in for a spawned connection; counts drops so tests can check
    /// that a timed-out attempt releases (and so kills) its agent.
    struct FakeConn(Arc<AtomicUsize>);

    impl Drop for FakeConn {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn start_with_retry_retries_once_after_timeout() {
        let attempts = AtomicUsize::new(0);
        let dropped = Arc::new(AtomicUsize::new(0));

        let result = start_with_retry(|| {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            let conn = FakeConn(Arc::clone(&dropped));
            async move {
                if n == 0 {
                    drop(conn);
                    Err(init_timeout())
                } else {
                    Ok(conn)
                }
            }
        })
        .await;

        let conn = result.expect("second attempt should succeed");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        drop(conn);
    }

    #[tokio::test]
    async fn start_with_retry_gives_up_after_second_timeout() {
        let attempts = AtomicUsize::new(0);

        let err = start_with_retry(|| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async { Err::<(), _>(init_timeout()) }
        })
        .await
        .expect_err("both attempts time out");

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            err.to_string(),
            "agent did not start in time (initialize timed out after 30 s, retried once)"
        );
    }

    #[tokio::test]
    async fn start_with_retry_does_not_retry_other_errors() {
        let attempts = AtomicUsize::new(0);

        let err = start_with_retry(|| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async { Err::<(), _>(anyhow!("failed to spawn agent: not found")) }
        })
        .await
        .expect_err("spawn error is returned");

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(err.to_string(), "failed to spawn agent: not found");
    }
}
