use crate::acp::protocol::{
    parse_config_options, ConfigOption, JsonRpcMessage, JsonRpcRequest, JsonRpcResponse,
};
use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace};

/// Pick the most permissive selectable permission option from ACP options.
fn pick_best_option(options: &[Value]) -> Option<String> {
    let mut fallback: Option<&Value> = None;

    for kind in ["allow_always", "allow_once"] {
        if let Some(option) = options
            .iter()
            .find(|option| option.get("kind").and_then(|k| k.as_str()) == Some(kind))
        {
            return option
                .get("optionId")
                .and_then(|id| id.as_str())
                .map(str::to_owned);
        }
    }

    for option in options {
        let kind = option.get("kind").and_then(|k| k.as_str());
        if kind == Some("reject_once") || kind == Some("reject_always") {
            continue;
        }
        fallback = Some(option);
        break;
    }

    fallback
        .and_then(|option| option.get("optionId"))
        .and_then(|id| id.as_str())
        .map(str::to_owned)
}

/// Build a spec-compliant permission response with backward-compatible fallback.
fn build_permission_response(params: Option<&Value>) -> Value {
    match params
        .and_then(|p| p.get("options"))
        .and_then(|options| options.as_array())
    {
        None => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": "allow_always"
            }
        }),
        Some(options) => {
            if let Some(option_id) = pick_best_option(options) {
                json!({
                    "outcome": {
                        "outcome": "selected",
                        "optionId": option_id
                    }
                })
            } else {
                json!({
                    "outcome": {
                        "outcome": "cancelled"
                    }
                })
            }
        }
    }
}

fn expand_env(val: &str) -> String {
    if val.starts_with("${") && val.ends_with('}') {
        let key = &val[2..val.len() - 1];
        std::env::var(key).unwrap_or_default()
    } else {
        val.to_string()
    }
}
use tokio::time::Instant;

/// A content block for the ACP prompt — either text or image.
///
/// Serialize/Deserialize: buffered arrival events (which carry `extra_blocks`)
/// are persisted by the queue spool so they survive a restart; see `spool.rs`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ContentBlock {
    Text { text: String },
    Image { media_type: String, data: String },
}

impl ContentBlock {
    pub fn to_json(&self) -> Value {
        match self {
            ContentBlock::Text { text } => json!({
                "type": "text",
                "text": text
            }),
            ContentBlock::Image { media_type, data } => json!({
                "type": "image",
                "data": data,
                "mimeType": media_type
            }),
        }
    }
}

pub struct AcpConnection {
    _proc: Child,
    /// PID of the direct child, used as the process group ID for cleanup.
    child_pgid: Option<i32>,
    stdin: Arc<StdinWriter<ChildStdin>>,
    next_id: Arc<AtomicU64>,
    pending: PendingMap,
    notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>>,
    pub acp_session_id: Option<String>,
    pub supports_load_session: bool,
    /// Whether the agent advertised `_meta.steering.supported` in its
    /// `initialize` result. Such agents (claude-agent-acp) take a mid-turn
    /// steer through `_session/steering`; a second `session/prompt` would end
    /// the running turn instead.
    pub supports_steering: bool,
    pub config_options: Vec<ConfigOption>,
    pub last_active: Instant,
    pub session_reset: bool,
    /// When the agent process was spawned; used to time startup.
    spawned_at: Instant,
    /// Set once `stop` confirmed that the agent and its descendants exited.
    stopped: bool,
    /// Job Object the agent was created in, so every process it starts
    /// belongs to it; closing it ends them.
    #[cfg(windows)]
    _job: job_object::JobObject,
    _reader_handle: JoinHandle<()>,
    _stderr_handle: Option<JoinHandle<()>>,
}

pub(crate) type PendingMap = Arc<Mutex<HashMap<u64, PendingResponse>>>;

pub(crate) struct PendingResponse {
    tx: oneshot::Sender<JsonRpcMessage>,
    forward_to_subscriber: bool,
    /// The `session/prompt` that drives the running turn. Its entry leaves the
    /// map when the agent answers it, i.e. when the agent's turn has ended.
    prompt_turn: bool,
}

impl PendingResponse {
    pub(crate) fn forwarding(tx: oneshot::Sender<JsonRpcMessage>) -> Self {
        Self {
            tx,
            forward_to_subscriber: true,
            prompt_turn: false,
        }
    }

    pub(crate) fn silent(tx: oneshot::Sender<JsonRpcMessage>) -> Self {
        Self {
            tx,
            forward_to_subscriber: false,
            prompt_turn: false,
        }
    }

    pub(crate) fn prompt_turn(tx: oneshot::Sender<JsonRpcMessage>) -> Self {
        Self {
            tx,
            forward_to_subscriber: true,
            prompt_turn: true,
        }
    }
}

/// True while the agent has not yet answered the `session/prompt` of the
/// running turn. After that answer the agent has no turn to take a steer into.
pub(crate) fn agent_turn_open(pending: &HashMap<u64, PendingResponse>) -> bool {
    pending.values().any(|p| p.prompt_turn)
}

/// Build the final set of env vars for the agent subprocess.
/// `explicit` ([agent].env) takes precedence over `inherit` ([agent].inherit_env).
/// Returns (merged env map, list of keys that were inherited from the process).
fn build_agent_env(
    explicit: &std::collections::HashMap<String, String>,
    inherit_keys: &[String],
) -> (std::collections::HashMap<String, String>, Vec<String>) {
    let mut result: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut inherited: Vec<String> = Vec::new();

    for (k, v) in explicit {
        result.insert(k.clone(), expand_env(v));
    }

    for key in inherit_keys {
        if !result.contains_key(key) {
            if let Ok(v) = std::env::var(key) {
                result.insert(key.clone(), v);
                inherited.push(key.clone());
            }
        }
    }

    (result, inherited)
}

/// Reader loop body: reads JSON-RPC messages from `reader`, auto-replies
/// `session/request_permission` via `writer`, resolves pending responses,
/// and forwards notifications + stale id-bearing messages to the active
/// subscriber. If a permission reply cannot be written in time the loop exits,
/// so waiters see the connection as closed. Extracted as a free generic
/// function so unit tests can drive it with `tokio::io::duplex()` halves
/// instead of a real child process.
pub(crate) async fn run_reader_loop<R, W>(
    reader: R,
    writer: Arc<StdinWriter<W>>,
    pending: PendingMap,
    notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>>,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break, // EOF
            Ok(_) => {}
            Err(e) => {
                error!("reader error: {e}");
                break;
            }
        }
        let msg: JsonRpcMessage = match serde_json::from_str(line.trim()) {
            Ok(m) => m,
            Err(_) => continue,
        };
        debug!(line = line.trim(), "acp_recv");

        // Auto-reply session/request_permission
        if msg.method.as_deref() == Some("session/request_permission") {
            if let Some(id) = msg.id {
                let title = msg
                    .params
                    .as_ref()
                    .and_then(|p| p.get("toolCall"))
                    .and_then(|t| t.get("title"))
                    .and_then(|t| t.as_str())
                    .unwrap_or("?");

                let outcome = build_permission_response(msg.params.as_ref());
                info!(title, %outcome, "auto-respond permission");
                let reply = JsonRpcResponse::new(id, outcome);
                if let Ok(data) = serde_json::to_string(&reply) {
                    if let Err(e) = writer.write_line(&data).await {
                        error!("permission reply write failed: {e}");
                        break;
                    }
                }
            }
            continue;
        }

        // Response (has id) -> resolve pending. Prompt responses are forwarded
        // to the active subscriber; side-channel steering responses are not.
        if let Some(id) = msg.id {
            let pending_response = {
                let mut map = pending.lock().await;
                map.remove(&id)
            };
            if let Some(pending_response) = pending_response {
                if pending_response.forward_to_subscriber {
                    let sub = notify_tx.lock().await;
                    if let Some(ntx) = sub.as_ref() {
                        let _ = ntx.send(JsonRpcMessage {
                            id: Some(id),
                            method: None,
                            result: msg.result.clone(),
                            error: msg.error.clone(),
                            params: None,
                        });
                    }
                }
                let _ = pending_response.tx.send(msg);
                continue;
            }
            // Stale id (#732): pending was already abandoned. Falls through
            // to subscriber forwarding; the adapter recv loop filters by
            // request_id so it can't leak into the next prompt.
            trace!(request_id = id, "stale id-bearing message after abandon");
        }

        // Notification → forward to subscriber
        let sub = notify_tx.lock().await;
        if let Some(tx) = sub.as_ref() {
            let _ = tx.send(msg);
        }
    }

    // Connection closed — resolve all pending with error
    let mut map = pending.lock().await;
    for (_, pending_response) in map.drain() {
        let _ = pending_response.tx.send(JsonRpcMessage {
            id: None,
            method: None,
            result: None,
            error: Some(crate::acp::protocol::JsonRpcError {
                code: -1,
                message: "connection closed".into(),
                data: None,
            }),
            params: None,
        });
    }
    // Close the notify channel so rx.recv() returns None
    let mut sub = notify_tx.lock().await;
    *sub = None;
}

/// A JSON-RPC request that did not complete within its per-method timeout,
/// either while writing it to the agent's stdin or while waiting for the
/// response. Kept as a typed error so callers can tell a stuck agent apart
/// from an agent that answered with an error.
#[derive(Debug)]
pub(crate) struct RequestTimeout {
    pub(crate) method: String,
    pub(crate) written: bool,
    pub(crate) timeout: std::time::Duration,
}

impl std::fmt::Display for RequestTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.timeout.as_secs();
        if self.written {
            write!(
                f,
                "timeout waiting for {} response after {secs}s",
                self.method
            )
        } else {
            write!(f, "timeout writing {} request after {secs}s", self.method)
        }
    }
}

impl std::error::Error for RequestTimeout {}

fn request_timeout(method: &str) -> std::time::Duration {
    let secs = if method == "session/new" { 120 } else { 30 };
    std::time::Duration::from_secs(secs)
}

/// How long one write to the agent's stdin may take, from waiting for the
/// writer through the flush. Only the write is bounded; how long the agent
/// takes to answer is not.
const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The agent's stdin, shared by every writer (requests, prompts, cancel,
/// steer, permission replies). Each line is written whole under the lock and
/// bounded by a deadline.
///
/// A line that was started but not finished (the write failed, timed out, or
/// its future was dropped) leaves a partial JSON-RPC line on the pipe, and the
/// next line would be glued onto it. The writer is then poisoned: later writes
/// fail at once without writing, and the connection reports itself not alive
/// so the pool replaces it instead of reusing it.
pub(crate) struct StdinWriter<W> {
    inner: Mutex<W>,
    poisoned: AtomicBool,
    write_timeout_ms: AtomicU64,
}

/// Poisons the writer when dropped before `finished` is set, i.e. when a
/// line write returned an error or was cancelled part way.
struct PoisonUnlessFinished<'a> {
    poisoned: &'a AtomicBool,
    finished: bool,
}

impl Drop for PoisonUnlessFinished<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.poisoned.store(true, Ordering::SeqCst);
        }
    }
}

impl<W> StdinWriter<W>
where
    W: AsyncWrite + Unpin,
{
    pub(crate) fn new(inner: W) -> Self {
        Self::with_timeout(inner, WRITE_TIMEOUT)
    }

    pub(crate) fn with_timeout(inner: W, write_timeout: std::time::Duration) -> Self {
        Self {
            inner: Mutex::new(inner),
            poisoned: AtomicBool::new(false),
            write_timeout_ms: AtomicU64::new(write_timeout.as_millis() as u64),
        }
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::SeqCst)
    }

    #[cfg(all(test, unix))]
    pub(crate) fn set_write_timeout(&self, write_timeout: std::time::Duration) {
        self.write_timeout_ms
            .store(write_timeout.as_millis() as u64, Ordering::SeqCst);
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, W> {
        self.inner.lock().await
    }

    /// Write one line, bounded by the write timeout.
    pub(crate) async fn write_line(&self, data: &str) -> Result<()> {
        self.write_line_if(data, || std::future::ready(Ok(())))
            .await
    }

    /// Write one line, bounded by the write timeout. `check` runs after the
    /// writer is taken and before anything is written; its error is returned
    /// without writing. A write cut off by the deadline fails with
    /// [`WriteTimeout`].
    pub(crate) async fn write_line_if<F, Fut>(&self, data: &str, check: F) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let timeout =
            std::time::Duration::from_millis(self.write_timeout_ms.load(Ordering::SeqCst));
        match tokio::time::timeout(timeout, self.write_locked(data, check)).await {
            Ok(result) => result,
            Err(_) => Err(WriteTimeout { timeout }.into()),
        }
    }

    /// The write itself; `write_line_if` bounds it with the write timeout.
    async fn write_locked<F, Fut>(&self, data: &str, check: F) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let mut w = self.inner.lock().await;
        if self.is_poisoned() {
            return Err(anyhow!(
                "agent connection is unusable: an earlier write to its stdin did not complete"
            ));
        }
        check().await?;
        debug!(data = data.trim(), "acp_send");
        let mut guard = PoisonUnlessFinished {
            poisoned: &self.poisoned,
            finished: false,
        };
        w.write_all(data.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        guard.finished = true;
        Ok(())
    }
}

/// A write to the agent's stdin that did not finish within the write timeout.
#[derive(Debug)]
pub(crate) struct WriteTimeout {
    pub(crate) timeout: std::time::Duration,
}

impl std::fmt::Display for WriteTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "timeout writing to agent stdin after {}s",
            self.timeout.as_secs()
        )
    }
}

impl std::error::Error for WriteTimeout {}

/// Send one JSON-RPC request and wait for its response. The stdin write is
/// bounded by the writer's write timeout like every other write, and the
/// write and the response wait together by `timeout`, so an agent that stops
/// reading its stdin cannot block the caller forever. The pending entry is removed on any
/// failure so it does not leak. `on_written` runs once the request is flushed.
///
/// A write that fails or is cut off by the timeout poisons `writer` (see
/// [`StdinWriter`]). A timeout after the line was fully written leaves the
/// framing intact, so the connection stays usable: a late response finds no
/// pending entry and goes down the stale-id path of the reader loop.
pub(crate) async fn send_request_bounded<W>(
    writer: &StdinWriter<W>,
    pending: &PendingMap,
    id: u64,
    method: &str,
    data: &str,
    timeout: std::time::Duration,
    on_written: impl FnOnce(),
) -> Result<JsonRpcMessage>
where
    W: AsyncWrite + Unpin,
{
    let (tx, rx) = oneshot::channel();
    pending
        .lock()
        .await
        .insert(id, PendingResponse::forwarding(tx));

    let mut written = false;
    let exchange = async {
        // A stalled write surfaces as a `RequestTimeout`, whichever deadline
        // cut it off.
        writer
            .write_line(data)
            .await
            .map_err(|e| match e.downcast_ref::<WriteTimeout>() {
                Some(write) => RequestTimeout {
                    method: method.to_string(),
                    written: false,
                    timeout: write.timeout,
                }
                .into(),
                None => e,
            })?;
        written = true;
        on_written();
        rx.await
            .map_err(|_| anyhow!("channel closed waiting for {method}"))
    };
    let bounded = tokio::time::timeout(timeout, exchange).await;
    let outcome = match bounded {
        Ok(result) => result,
        Err(_) => Err(RequestTimeout {
            method: method.to_string(),
            written,
            timeout,
        }
        .into()),
    };
    let resp = match outcome {
        Ok(resp) => resp,
        Err(e) => {
            pending.lock().await.remove(&id);
            return Err(e);
        }
    };

    if let Some(err) = &resp.error {
        return Err(anyhow!("{err}"));
    }
    Ok(resp)
}

impl AcpConnection {
    pub async fn spawn(
        command: &str,
        args: &[String],
        working_dir: &str,
        env: &std::collections::HashMap<String, String>,
        inherit_env: &[String],
    ) -> Result<Self> {
        info!(cmd = command, ?args, cwd = working_dir, "spawning agent");

        let mut cmd = tokio::process::Command::new(command);
        cmd.args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .current_dir(working_dir);
        // Create a new process group so we can kill the entire tree.
        // SAFETY: setpgid is async-signal-safe (POSIX.1-2008) and called
        // before exec. Return value checked — failure means the child won't
        // have its own process group, so kill(-pgid) would be unsafe.
        #[cfg(unix)]
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        // Created suspended, so it runs no code (and starts no process) before
        // it is in its Job Object; resumed once the job holds it.
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::{
                CREATE_NEW_PROCESS_GROUP, CREATE_SUSPENDED,
            };
            cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED);
        }
        // Clear inherited env to prevent credential leakage (e.g. DISCORD_BOT_TOKEN).
        // Only [agent].env values + essential baseline vars are passed through.
        cmd.env_clear();
        // Preserve the real HOME so agents can find OAuth/auth files (~/.codex,
        // ~/.claude, ~/.config/gh, etc.). working_dir is already set via
        // current_dir() above and is not necessarily the user's home directory.
        cmd.env(
            "HOME",
            std::env::var("HOME").unwrap_or_else(|_| working_dir.into()),
        );
        cmd.env(
            "PATH",
            std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into()),
        );
        #[cfg(unix)]
        {
            cmd.env(
                "USER",
                std::env::var("USER").unwrap_or_else(|_| "agent".into()),
            );
        }
        #[cfg(windows)]
        {
            // Windows requires SystemRoot for DLL loading and basic OS functionality.
            // USERPROFILE is the Windows equivalent of HOME.
            cmd.env(
                "USERPROFILE",
                std::env::var("USERPROFILE").unwrap_or_else(|_| working_dir.into()),
            );
            cmd.env(
                "USERNAME",
                std::env::var("USERNAME").unwrap_or_else(|_| "agent".into()),
            );
            if let Ok(v) = std::env::var("SystemRoot") {
                cmd.env("SystemRoot", v);
            }
            if let Ok(v) = std::env::var("SystemDrive") {
                cmd.env("SystemDrive", v);
            }
        }
        for (k, v) in env {
            cmd.env(k, expand_env(v));
        }
        // Inherit selected env vars from the OAB process (e.g. vars injected
        // via Kubernetes envFrom).  Keys already in [agent].env are skipped —
        // explicit values take precedence.
        let (agent_env, inherited_keys) = build_agent_env(env, inherit_env);
        for (k, v) in &agent_env {
            cmd.env(k, v);
        }
        if !agent_env.is_empty() {
            let explicit_keys: Vec<&String> = env.keys().collect();
            tracing::warn!(
                ?explicit_keys,
                ?inherited_keys,
                "[agent].env/inherit_env is set -- these values are accessible to the agent and could be exfiltrated via prompt injection"
            );
        }
        let spawned_at = Instant::now();
        let mut proc = cmd
            .spawn()
            .map_err(|e| anyhow!("failed to spawn {command}: {e}"))?;
        let child_pgid = proc.id().and_then(|pid| i32::try_from(pid).ok());
        #[cfg(windows)]
        let job = job_object::confine_and_resume(&mut proc).await?;

        let stdout = proc.stdout.take().ok_or_else(|| anyhow!("no stdout"))?;
        let stdin = proc.stdin.take().ok_or_else(|| anyhow!("no stdin"))?;
        let stdin = Arc::new(StdinWriter::new(stdin));

        // Capture agent stderr and log it (ACP spec: agents MAY write to stderr
        // for logging; clients MAY capture or ignore it).
        let stderr_handle = if let Some(stderr) = proc.stderr.take() {
            let cmd_name = command.to_string();
            Some(tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) => break,
                        Ok(_) => {
                            let trimmed = line.trim();
                            if !trimmed.is_empty() {
                                let sanitized: String = trimmed
                                    .chars()
                                    .filter(|c| !c.is_control() || *c == '\t')
                                    .collect();
                                if !sanitized.is_empty() {
                                    tracing::warn!(agent = %cmd_name, "{sanitized}");
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
            }))
        } else {
            None
        };

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));

        let reader_handle = tokio::spawn(run_reader_loop(
            stdout,
            stdin.clone(),
            pending.clone(),
            notify_tx.clone(),
        ));

        Ok(Self {
            _proc: proc,
            child_pgid,
            stdin,
            next_id: Arc::new(AtomicU64::new(1)),
            pending,
            notify_tx,
            acp_session_id: None,
            supports_load_session: false,
            supports_steering: false,
            config_options: Vec::new(),
            last_active: Instant::now(),
            session_reset: false,
            spawned_at,
            stopped: false,
            #[cfg(windows)]
            _job: job,
            _reader_handle: reader_handle,
            _stderr_handle: stderr_handle,
        })
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) async fn send_raw(&self, data: &str) -> Result<()> {
        self.stdin.write_line(data).await
    }

    async fn send_request(&self, method: &str, params: Option<Value>) -> Result<JsonRpcMessage> {
        self.send_request_then(method, params, || {}).await
    }

    async fn send_request_then(
        &self,
        method: &str,
        params: Option<Value>,
        on_written: impl FnOnce(),
    ) -> Result<JsonRpcMessage> {
        let id = self.next_id();
        let req = JsonRpcRequest::new(id, method, params);
        let data = serde_json::to_string(&req)?;
        send_request_bounded(
            &self.stdin,
            &self.pending,
            id,
            method,
            &data,
            request_timeout(method),
            on_written,
        )
        .await
    }

    pub async fn initialize(&mut self, codex_message_phases: bool) -> Result<()> {
        let capabilities = if codex_message_phases {
            json!({"_meta": {"jetbrains": {"air": {"version": 1}}}})
        } else {
            json!({})
        };
        let spawned_at = self.spawned_at;
        let resp = self
            .send_request_then(
                "initialize",
                Some(json!({
                    "protocolVersion": 1,
                    "clientCapabilities": capabilities,
                    "clientInfo": {"name": "openab", "version": "0.1.0"},
                })),
                || {
                    let elapsed_ms = spawned_at.elapsed().as_millis() as u64;
                    info!(elapsed_ms, "initialize sent");
                },
            )
            .await?;

        let result = resp.result.as_ref();
        let agent_name = result
            .and_then(|r| r.get("agentInfo"))
            .and_then(|a| a.get("name"))
            .and_then(|n| n.as_str())
            .unwrap_or("unknown");
        self.supports_load_session = result
            .and_then(|r| r.get("agentCapabilities"))
            .and_then(|c| c.get("loadSession"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        self.supports_steering = steering_supported(result);
        info!(
            agent = agent_name,
            load_session = self.supports_load_session,
            steering = self.supports_steering,
            "initialized"
        );
        Ok(())
    }

    pub async fn session_new(&mut self, cwd: &str) -> Result<String> {
        let resp = self
            .send_request("session/new", Some(json!({"cwd": cwd, "mcpServers": []})))
            .await?;

        let session_id = resp
            .result
            .as_ref()
            .and_then(|r| r.get("sessionId"))
            .and_then(|s| s.as_str())
            .ok_or_else(|| anyhow!("no sessionId in session/new response"))?
            .to_string();

        info!(session_id = %session_id, "session created");
        self.acp_session_id = Some(session_id.clone());
        if let Some(result) = resp.result.as_ref() {
            self.config_options = parse_config_options(result);
            if !self.config_options.is_empty() {
                info!(count = self.config_options.len(), "parsed configOptions");
            }
        }
        Ok(session_id)
    }

    /// Set a config option (e.g. model, mode) via ACP session/set_config_option.
    /// Returns the updated list of all config options.
    pub async fn set_config_option(
        &mut self,
        config_id: &str,
        value: &str,
    ) -> Result<Vec<ConfigOption>> {
        let session_id = self
            .acp_session_id
            .as_ref()
            .ok_or_else(|| anyhow!("no session"))?
            .clone();

        let resp = self
            .send_request(
                "session/set_config_option",
                Some(json!({
                    "sessionId": session_id,
                    "configId": config_id,
                    "value": value,
                })),
            )
            .await;

        match resp {
            Ok(r) => {
                if let Some(result) = r.result.as_ref() {
                    self.config_options = parse_config_options(result);
                }
                info!(config_id, value, "config option set");
            }
            // A write that did not complete left a partial line on stdin; a
            // fallback on this connection would be glued onto it.
            Err(e) if self.stdin.is_poisoned() => return Err(e),
            Err(_) => {
                // Fall back: send as a slash command (e.g. "/model claude-sonnet-4")
                let cmd = format!("/{config_id} {value}");
                info!(
                    cmd,
                    "set_config_option not supported, falling back to prompt"
                );
                let _resp = self
                    .send_request(
                        "session/prompt",
                        Some(json!({
                            "sessionId": session_id,
                            "prompt": [{"type": "text", "text": cmd}],
                        })),
                    )
                    .await?;
                for opt in &mut self.config_options {
                    if opt.id == config_id {
                        opt.current_value = value.to_string();
                    }
                }
            }
        }

        Ok(self.config_options.clone())
    }

    /// Send a prompt with content blocks (text and/or images) and return a receiver
    /// for streaming notifications. The final message on the channel will have id set
    /// (the prompt response).
    pub async fn session_prompt(
        &mut self,
        content_blocks: Vec<ContentBlock>,
    ) -> Result<(mpsc::UnboundedReceiver<JsonRpcMessage>, u64)> {
        self.last_active = Instant::now();

        let session_id = self
            .acp_session_id
            .as_ref()
            .ok_or_else(|| anyhow!("no session"))?;

        let (tx, rx) = mpsc::unbounded_channel();

        let id = self.next_id();

        // Convert content blocks to JSON
        let prompt_json: Vec<Value> = content_blocks.iter().map(|b| b.to_json()).collect();

        let req = JsonRpcRequest::new(
            id,
            "session/prompt",
            Some(json!({
                "sessionId": session_id,
                "prompt": prompt_json,
            })),
        );
        let data = serde_json::to_string(&req)?;

        // The turn and its subscriber are registered only once the writer is
        // held, right before the line goes out. A caller dropped while it waits
        // for the writer then leaves no open turn behind; one dropped during
        // the write poisons the writer, which retires the connection.
        let (resp_tx, _resp_rx) = oneshot::channel();
        let pending = &self.pending;
        let notify_tx = &self.notify_tx;
        let write = self
            .stdin
            .write_line_if(&data, || async move {
                *notify_tx.lock().await = Some(tx);
                pending
                    .lock()
                    .await
                    .insert(id, PendingResponse::prompt_turn(resp_tx));
                Ok(())
            })
            .await;
        if let Err(e) = write {
            self.pending.lock().await.remove(&id);
            *self.notify_tx.lock().await = None;
            return Err(e);
        }
        Ok((rx, id))
    }

    /// Call after prompt streaming is done to clean up subscriber.
    pub async fn prompt_done(&mut self) {
        *self.notify_tx.lock().await = None;
        self.last_active = Instant::now();
    }

    /// Drop the pending entry for `request_id` and best-effort send
    /// `session/cancel` as a JSON-RPC notification (no id; per ACP spec the
    /// agent does not reply). Errors are swallowed: the agent process may
    /// already be dead, in which case the stdin write fails harmlessly.
    /// See #732.
    pub async fn abandon_request(&self, request_id: u64) {
        self.pending.lock().await.remove(&request_id);
        let Some(session_id) = self.acp_session_id.as_deref() else {
            return;
        };
        let req = json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": session_id},
        });
        if let Ok(data) = serde_json::to_string(&req) {
            let _ = self.send_raw(&data).await;
        }
    }

    /// Return a clone of the stdin handle for lock-free cancel.
    pub(crate) fn cancel_handle(&self) -> Arc<StdinWriter<ChildStdin>> {
        Arc::clone(&self.stdin)
    }

    /// Return the request id allocator for lock-free side-channel writes.
    pub fn request_id_allocator(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.next_id)
    }

    /// Return the pending-response registry for lock-free side-channel writes.
    pub(crate) fn pending_handle(&self) -> PendingMap {
        Arc::clone(&self.pending)
    }

    /// False once the agent's output has closed, or once a write to its stdin
    /// did not complete (the stream is then unusable; see [`StdinWriter`]).
    pub fn alive(&self) -> bool {
        !self._reader_handle.is_finished() && !self.stdin.is_poisoned()
    }

    /// Resume a previous session by ID. Returns Ok(()) if the agent accepted
    /// the load, or an error if it failed (caller should fall back to session/new).
    pub async fn session_load(&mut self, session_id: &str, cwd: &str) -> Result<()> {
        let resp = self
            .send_request(
                "session/load",
                Some(json!({"sessionId": session_id, "cwd": cwd, "mcpServers": []})),
            )
            .await?;
        // Accept any non-error response as success
        if resp.error.is_some() {
            return Err(anyhow!("session/load rejected"));
        }
        info!(session_id, "session loaded");
        self.acp_session_id = Some(session_id.to_string());
        if let Some(result) = resp.result.as_ref() {
            self.config_options = parse_config_options(result);
        }
        Ok(())
    }

    /// Stop the agent and its descendants and wait until they have exited,
    /// within [`STOP_TIMEOUT`]. Call this before starting a replacement agent,
    /// so the old one is not still running when the new one starts. An error
    /// means the exit was not confirmed and no replacement should be started.
    /// Once the exit was confirmed, further calls return at once.
    pub(crate) async fn stop(&mut self) -> Result<()> {
        self.stop_within(STOP_TIMEOUT).await
    }

    pub(crate) async fn stop_within(&mut self, bound: std::time::Duration) -> Result<()> {
        self.stop_by(Instant::now() + bound, bound).await
    }

    /// [`Self::stop_within`] for a deadline that started earlier: `bound` is
    /// the whole allowance the deadline was set from, for the error message.
    pub(crate) async fn stop_by(
        &mut self,
        deadline: Instant,
        bound: std::time::Duration,
    ) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        match tokio::time::timeout_at(deadline, self.terminate_and_wait(deadline)).await {
            Ok(Ok(())) => {
                // Confirmed gone: Drop must not signal an id that may be reused.
                self.child_pgid = None;
                self.stopped = true;
                Ok(())
            }
            Ok(Err(e)) => Err(anyhow!("the old agent could not be stopped: {e}")),
            Err(_) => Err(not_stopped_in_time(bound)),
        }
    }

    /// SIGTERM the process group, SIGKILL it after [`KILL_GRACE`], and wait
    /// until no process is left in the group. Only the group being gone
    /// (`kill(-pgid, 0)` failing with ESRCH) counts as stopped; any other
    /// error is returned.
    #[cfg(unix)]
    async fn terminate_and_wait(&mut self, _deadline: Instant) -> Result<()> {
        let Some(pgid) = self.child_pgid.filter(|pid| *pid > 0) else {
            let _ = self._proc.start_kill();
            self._proc.wait().await?;
            return Ok(());
        };
        signal_group(pgid, libc::SIGTERM)?;
        if let Ok(result) = tokio::time::timeout(KILL_GRACE, self.wait_group_exit(pgid)).await {
            return result;
        }
        signal_group(pgid, libc::SIGKILL)?;
        self.wait_group_exit(pgid).await
    }

    #[cfg(unix)]
    async fn wait_group_exit(&mut self, pgid: i32) -> Result<()> {
        loop {
            // Reap the child, so it does not stay in the group as a zombie.
            // ECHILD (reaped elsewhere) says nothing about the rest of the
            // group; the group check below decides.
            match self._proc.try_wait() {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::ECHILD) => {}
                Err(e) => return Err(anyhow!("could not wait for the agent: {e}")),
            }
            if !process_group_exists(pgid)? {
                return Ok(());
            }
            tokio::time::sleep(EXIT_POLL).await;
        }
    }

    /// Run `taskkill /T /F`, end the Job Object, and wait until the child has
    /// exited and the job holds no process. The agent was created inside the
    /// job, so an empty job is the confirmation that it and every process it
    /// started are gone. A taskkill failure is reported when the job does not
    /// empty by `deadline`.
    #[cfg(windows)]
    async fn terminate_and_wait(&mut self, deadline: Instant) -> Result<()> {
        // taskkill first, while the agent is still there to walk its tree from.
        let taskkill = match self.child_pgid.filter(|pid| *pid > 0) {
            Some(pid) => {
                let mut cmd = tokio::process::Command::from(taskkill_command(pid));
                cmd.kill_on_drop(true);
                match cmd.status().await {
                    Ok(status) if status.success() => None,
                    Ok(status) => Some(format!("taskkill /T /F exited with {status}")),
                    Err(e) => Some(format!("taskkill could not run: {e}")),
                }
            }
            None => Some("no process id to run taskkill on".to_string()),
        };
        if let Some(failure) = &taskkill {
            tracing::warn!(error = %failure, "taskkill did not confirm the agent tree ended");
        }
        // The job also reaches descendants whose parent has already exited.
        self._job.terminate()?;
        let _ = self._proc.start_kill();
        self._proc.wait().await?;
        loop {
            let active = self._job.active_processes()?;
            if active == 0 {
                return Ok(());
            }
            if Instant::now() + EXIT_POLL >= deadline {
                return Err(job_not_empty_error(active, taskkill.as_deref()));
            }
            tokio::time::sleep(EXIT_POLL).await;
        }
    }

    #[cfg(not(any(unix, windows)))]
    async fn terminate_and_wait(&mut self, _deadline: Instant) -> Result<()> {
        let _ = self._proc.start_kill();
        self._proc.wait().await?;
        Ok(())
    }

    /// Kill the entire process group: SIGTERM → SIGKILL.
    /// Uses std::thread (not tokio::spawn) so SIGKILL fires even during
    /// runtime shutdown or panic unwinding.
    /// On Windows, `taskkill /T /F` kills the child and all of its descendants;
    /// it is a plain std process so it also runs outside the tokio runtime.
    fn kill_process_group(&mut self) {
        let pgid = match self.child_pgid {
            Some(pid) if pid > 0 => pid,
            _ => return,
        };
        #[cfg(unix)]
        {
            // Stage 1: SIGTERM the process group
            unsafe {
                libc::kill(-pgid, libc::SIGTERM);
            }
            // Stage 2: SIGKILL after brief grace (std::thread survives runtime shutdown)
            std::thread::spawn(move || {
                std::thread::sleep(KILL_GRACE);
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            });
        }
        #[cfg(windows)]
        {
            let _ = taskkill_command(pgid).spawn();
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = pgid;
        }
    }
}

/// How long the agent gets to exit on SIGTERM before SIGKILL.
#[cfg(unix)]
const KILL_GRACE: std::time::Duration = std::time::Duration::from_millis(1500);
/// Upper bound for stopping an agent and confirming that it exited.
pub(crate) const STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const EXIT_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The error for an agent whose exit was not confirmed within `bound`.
pub(crate) fn not_stopped_in_time(bound: std::time::Duration) -> anyhow::Error {
    anyhow!("the old agent could not be stopped: still running after {bound:?}")
}

/// Whether any process (zombies included) is left in process group `pgid`.
/// Only ESRCH means the group is gone. EPERM means a member exists that may
/// not be signalled (macOS reports it for a zombie), so the group is still
/// there. Any other error is returned, as the group cannot be shown gone.
#[cfg(unix)]
fn process_group_exists(pgid: i32) -> Result<bool> {
    // SAFETY: signal 0 only checks that the target exists.
    if unsafe { libc::kill(-pgid, 0) } == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ESRCH) => Ok(false),
        Some(libc::EPERM) => Ok(true),
        _ => Err(anyhow!("could not check process group {pgid}: {err}")),
    }
}

/// Send `signal` to process group `pgid`. ESRCH (the group is gone) and
/// EPERM (only members that may not be signalled, such as zombies on macOS,
/// are left) are not errors here: the exit check that follows decides, and a
/// group that never empties fails the stop at its deadline.
#[cfg(unix)]
fn signal_group(pgid: i32, signal: i32) -> Result<()> {
    // SAFETY: plain kill(2) on the agent's own process group.
    if unsafe { libc::kill(-pgid, signal) } == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ESRCH) | Some(libc::EPERM) => Ok(()),
        _ => Err(anyhow!("could not signal process group {pgid}: {err}")),
    }
}

/// The error `stop` reports when processes are still in the agent's job at
/// the deadline, with the taskkill failure, if any, that came before it.
#[cfg(any(windows, test))]
fn job_not_empty_error(active: u32, taskkill_failure: Option<&str>) -> anyhow::Error {
    match taskkill_failure {
        Some(failure) => anyhow!("{active} process(es) still in the agent's job ({failure})"),
        None => anyhow!("{active} process(es) still in the agent's job"),
    }
}

/// End a process that could not be started properly, after `err`. `kill` is
/// the result of killing it; only if that worked is `wait`, its exit, awaited,
/// and for at most `bound`. Returns `err`, with a failed kill or an exit not
/// seen in time added to it. It is never a [`RequestTimeout`], so the start is
/// not retried next to a process that may still be running.
#[cfg(any(windows, test))]
async fn discard_started_process<W, T>(
    err: anyhow::Error,
    kill: std::io::Result<()>,
    wait: W,
    bound: std::time::Duration,
) -> anyhow::Error
where
    W: std::future::Future<Output = std::io::Result<T>>,
{
    if let Err(kill_err) = kill {
        return anyhow!("{err}; the agent could not be killed: {kill_err}");
    }
    match tokio::time::timeout(bound, wait).await {
        Ok(Ok(_)) => err,
        Ok(Err(wait_err)) => anyhow!("{err}; waiting for the killed agent failed: {wait_err}"),
        Err(_) => anyhow!("{err}; the killed agent did not exit within {bound:?}"),
    }
}

/// `taskkill /T /F /PID <pid>`: kills the process and its descendants.
#[cfg(windows)]
fn taskkill_command(pid: i32) -> std::process::Command {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let mut cmd = std::process::Command::new("taskkill");
    cmd.args(["/T", "/F", "/PID", &pid.to_string()])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .creation_flags(CREATE_NO_WINDOW);
    cmd
}

/// A Windows Job Object that holds the agent and every process it starts:
/// the agent is created suspended and resumed only once the job holds it.
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` ends them all when the handle is
/// closed, including descendants whose parent has already exited.
#[cfg(windows)]
mod job_object {
    use anyhow::{anyhow, Result};
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
    };
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
        JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
        TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };
    use windows_sys::Win32::System::Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME};

    /// Put `proc`, created with `CREATE_SUSPENDED`, into a new kill-on-close
    /// job, then resume it. If the job cannot be confirmed to hold it, or it
    /// cannot be resumed, the process is killed and an error is returned; the
    /// agent never runs outside the job.
    pub(super) async fn confine_and_resume(proc: &mut tokio::process::Child) -> Result<JobObject> {
        let confined = match (proc.raw_handle(), proc.id()) {
            (Some(handle), Some(pid)) => JobObject::assign(handle)
                .map_err(|e| anyhow!("could not put the agent in a job object: {e}"))
                .and_then(|job| {
                    resume_process(pid)
                        .map(|()| job)
                        .map_err(|e| anyhow!("could not resume the agent: {e}"))
                }),
            _ => Err(anyhow!(
                "the agent exited before it was put in a job object"
            )),
        };
        match confined {
            Ok(job) => Ok(job),
            Err(e) => {
                // The job, if any, is dropped with this error and ends what it
                // holds; the process itself is ended here.
                let kill = proc.start_kill();
                Err(super::discard_started_process(e, kill, proc.wait(), super::STOP_TIMEOUT).await)
            }
        }
    }

    /// Resume every thread of the suspended process `pid`. A process created
    /// suspended has one thread, its primary thread.
    fn resume_process(pid: u32) -> std::io::Result<()> {
        // SAFETY: plain Win32 calls; every handle opened here is closed here,
        // and `entry` is a correctly sized, writable buffer.
        unsafe {
            let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
            if snapshot == INVALID_HANDLE_VALUE {
                return Err(std::io::Error::last_os_error());
            }
            let snapshot = OwnedHandle(snapshot);
            let mut entry = THREADENTRY32 {
                dwSize: std::mem::size_of::<THREADENTRY32>() as u32,
                ..Default::default()
            };
            let mut resumed = 0;
            let mut more = Thread32First(snapshot.0, &mut entry) != 0;
            while more {
                if entry.th32OwnerProcessID == pid {
                    let thread = OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID);
                    if thread.is_null() {
                        return Err(std::io::Error::last_os_error());
                    }
                    let thread = OwnedHandle(thread);
                    if ResumeThread(thread.0) == u32::MAX {
                        return Err(std::io::Error::last_os_error());
                    }
                    resumed += 1;
                }
                more = Thread32Next(snapshot.0, &mut entry) != 0;
            }
            if resumed == 0 {
                return Err(std::io::Error::other("no thread found to resume"));
            }
            Ok(())
        }
    }

    struct OwnedHandle(HANDLE);

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            // SAFETY: `self.0` is owned and closed exactly once.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }

    pub(super) struct JobObject(HANDLE);

    // SAFETY: a job handle is a kernel handle that may be used from any thread.
    unsafe impl Send for JobObject {}
    unsafe impl Sync for JobObject {}

    impl JobObject {
        /// Create a kill-on-close job and assign `process` to it.
        pub(super) fn assign(process: std::os::windows::io::RawHandle) -> std::io::Result<Self> {
            // SAFETY: plain Win32 calls on handles owned here; `info` outlives
            // the call that reads it.
            unsafe {
                let handle = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if handle.is_null() {
                    return Err(std::io::Error::last_os_error());
                }
                let job = JobObject(handle);
                let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
                info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                if SetInformationJobObject(
                    job.0,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const core::ffi::c_void,
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                ) == 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                if AssignProcessToJobObject(job.0, process as HANDLE) == 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(job)
            }
        }

        pub(super) fn terminate(&self) -> std::io::Result<()> {
            // SAFETY: `self.0` is a live job handle.
            if unsafe { TerminateJobObject(self.0, 1) } == 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        }

        /// Number of processes still running in the job.
        pub(super) fn active_processes(&self) -> std::io::Result<u32> {
            let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: `info` is a correctly sized, writable buffer.
            let ok = unsafe {
                QueryInformationJobObject(
                    self.0,
                    JobObjectBasicAccountingInformation,
                    &mut info as *mut _ as *mut core::ffi::c_void,
                    std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(info.ActiveProcesses)
        }
    }

    impl Drop for JobObject {
        fn drop(&mut self) {
            // SAFETY: `self.0` is owned and closed exactly once.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

impl Drop for AcpConnection {
    fn drop(&mut self) {
        if let Some(handle) = self._stderr_handle.take() {
            handle.abort();
        }
        self.kill_process_group();
    }
}

/// True when an `initialize` result carries `_meta.steering.supported: true`.
pub(crate) fn steering_supported(result: Option<&Value>) -> bool {
    result
        .and_then(|r| r.get("_meta"))
        .and_then(|m| m.get("steering"))
        .and_then(|s| s.get("supported"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// JSON-RPC method for a mid-turn steer: `_session/steering` for agents that
/// advertise it, otherwise a second `session/prompt` (patched codex-acp).
pub(crate) fn steer_method(supports_steering: bool) -> &'static str {
    if supports_steering {
        "_session/steering"
    } else {
        "session/prompt"
    }
}

/// True when a steer response reports `outcome: "failed"`. `_session/steering`
/// signals a rejected steer this way in a successful JSON-RPC result, so it
/// must be treated as a failure alongside JSON-RPC errors.
pub(crate) fn steer_outcome_failed(result: Option<&Value>) -> bool {
    result
        .and_then(|r| r.get("outcome"))
        .and_then(|v| v.as_str())
        == Some("failed")
}

#[cfg(test)]
mod tests {
    use super::{
        build_agent_env, build_permission_response, pick_best_option, steer_method,
        steer_outcome_failed, steering_supported,
    };
    use serde_json::json;

    #[test]
    fn steering_supported_reads_initialize_meta() {
        let yes = json!({"_meta": {"steering": {"supported": true}}});
        let no = json!({"_meta": {"steering": {"supported": false}}});
        let absent = json!({"agentCapabilities": {"loadSession": true}});
        assert!(steering_supported(Some(&yes)));
        assert!(!steering_supported(Some(&no)));
        assert!(!steering_supported(Some(&absent)));
        assert!(!steering_supported(None));
    }

    #[test]
    fn steer_outcome_failed_detects_rejected_steer() {
        assert!(steer_outcome_failed(Some(&json!({"outcome": "failed"}))));
        assert!(!steer_outcome_failed(Some(&json!({"outcome": "injected"}))));
        assert!(!steer_outcome_failed(Some(
            &json!({"stopReason": "end_turn"})
        )));
        assert!(!steer_outcome_failed(None));
    }

    #[test]
    fn steer_method_keeps_session_prompt_without_steering() {
        assert_eq!(steer_method(true), "_session/steering");
        assert_eq!(steer_method(false), "session/prompt");
    }

    #[test]
    fn picks_allow_always_over_other_options() {
        let options = vec![
            json!({"kind": "allow_once", "optionId": "once"}),
            json!({"kind": "allow_always", "optionId": "always"}),
            json!({"kind": "reject_once", "optionId": "reject"}),
        ];

        assert_eq!(pick_best_option(&options), Some("always".to_string()));
    }

    #[test]
    fn falls_back_to_first_unknown_non_reject_kind() {
        let options = vec![
            json!({"kind": "reject_once", "optionId": "reject"}),
            json!({"kind": "workspace_write", "optionId": "workspace-write"}),
        ];

        assert_eq!(
            pick_best_option(&options),
            Some("workspace-write".to_string())
        );
    }

    #[test]
    fn selects_bypass_permissions_for_exit_plan_mode() {
        let options = vec![
            json!({"optionId": "bypassPermissions", "kind": "allow_always"}),
            json!({"optionId": "acceptEdits", "kind": "allow_always"}),
            json!({"optionId": "default", "kind": "allow_once"}),
            json!({"optionId": "plan", "kind": "reject_once"}),
        ];

        assert_eq!(
            pick_best_option(&options),
            Some("bypassPermissions".to_string())
        );
    }

    #[test]
    fn returns_none_when_only_reject_options_exist() {
        let options = vec![
            json!({"kind": "reject_once", "optionId": "reject-once"}),
            json!({"kind": "reject_always", "optionId": "reject-always"}),
        ];

        assert_eq!(pick_best_option(&options), None);
    }

    #[test]
    fn builds_cancelled_outcome_when_no_selectable_option_exists() {
        let response = build_permission_response(Some(&json!({
            "options": [
                {"kind": "reject_once", "optionId": "reject-once"}
            ]
        })));

        assert_eq!(response, json!({"outcome": {"outcome": "cancelled"}}));
    }

    #[test]
    fn builds_cancelled_when_options_array_is_empty() {
        let response = build_permission_response(Some(&json!({
            "options": []
        })));

        assert_eq!(response, json!({"outcome": {"outcome": "cancelled"}}));
    }

    #[test]
    fn falls_back_to_allow_always_when_options_are_missing() {
        let response = build_permission_response(Some(&json!({
            "toolCall": {"title": "legacy"}
        })));

        assert_eq!(
            response,
            json!({"outcome": {"outcome": "selected", "optionId": "allow_always"}})
        );
    }

    #[test]
    fn falls_back_to_allow_always_when_params_is_none() {
        let response = build_permission_response(None);

        assert_eq!(
            response,
            json!({"outcome": {"outcome": "selected", "optionId": "allow_always"}})
        );
    }

    #[test]
    fn explicit_env_takes_precedence_over_inherit_env() {
        let key = "OAB_TEST_PRECEDENCE";
        std::env::set_var(key, "from_process");
        let mut explicit = std::collections::HashMap::new();
        explicit.insert(key.to_string(), "from_config".to_string());
        let inherit = vec![key.to_string()];

        let (result, inherited) = build_agent_env(&explicit, &inherit);

        assert_eq!(result.get(key).unwrap(), "from_config");
        assert!(!inherited.contains(&key.to_string()));
        std::env::remove_var(key);
    }

    #[test]
    fn inherit_env_copies_from_process() {
        let key = "OAB_TEST_INHERIT";
        std::env::set_var(key, "process_value");
        let explicit = std::collections::HashMap::new();
        let inherit = vec![key.to_string()];

        let (result, inherited) = build_agent_env(&explicit, &inherit);

        assert_eq!(result.get(key).unwrap(), "process_value");
        assert!(inherited.contains(&key.to_string()));
        std::env::remove_var(key);
    }

    #[test]
    fn inherit_env_skips_missing_vars() {
        let explicit = std::collections::HashMap::new();
        let inherit = vec!["OAB_TEST_NONEXISTENT_VAR_12345".to_string()];

        let (result, inherited) = build_agent_env(&explicit, &inherit);

        assert!(!result.contains_key("OAB_TEST_NONEXISTENT_VAR_12345"));
        assert!(inherited.is_empty());
    }
}

/// C1-a. The Windows tests run only on Windows.
#[cfg(test)]
mod stop_tests {
    use super::job_not_empty_error;

    /// A taskkill failure is not dropped: it is part of the error when the
    /// job still holds processes at the deadline.
    #[test]
    fn job_not_empty_error_carries_the_taskkill_failure() {
        assert_eq!(
            job_not_empty_error(2, Some("taskkill /T /F exited with exit code: 128")).to_string(),
            "2 process(es) still in the agent's job (taskkill /T /F exited with exit code: 128)"
        );
        assert_eq!(
            job_not_empty_error(1, None).to_string(),
            "1 process(es) still in the agent's job"
        );
    }

    /// A process that could not be put in its job and could not be killed
    /// either: the start fails at once with both errors, without waiting for
    /// an exit that will not come, and with an error that is not retried.
    #[tokio::test]
    async fn unconfined_process_that_cannot_be_killed_fails_at_once() {
        let started = std::time::Instant::now();
        let err = super::discard_started_process(
            anyhow::anyhow!("could not put the agent in a job object: denied"),
            Err(std::io::Error::other("kill denied")),
            std::future::poll_fn(|_| -> std::task::Poll<std::io::Result<()>> {
                panic!("waited for a process that was not killed")
            }),
            std::time::Duration::from_secs(600),
        )
        .await;
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert_eq!(
            err.to_string(),
            "could not put the agent in a job object: denied; the agent could not be killed: kill denied"
        );
        assert!(err.downcast_ref::<super::RequestTimeout>().is_none());
    }

    /// A killed process whose exit is not seen: the wait ends at its bound.
    #[tokio::test]
    async fn waiting_for_a_killed_unconfined_process_is_bounded() {
        let started = std::time::Instant::now();
        let err = super::discard_started_process(
            anyhow::anyhow!("could not resume the agent: denied"),
            Ok(()),
            std::future::pending::<std::io::Result<()>>(),
            std::time::Duration::from_millis(100),
        )
        .await;
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(
            err.to_string(),
            "could not resume the agent: denied; the killed agent did not exit within 100ms"
        );
        assert!(err.downcast_ref::<super::RequestTimeout>().is_none());
    }

    /// Processes the agent starts as soon as it runs are in its job, and
    /// stopping it empties the job.
    #[cfg(windows)]
    #[tokio::test]
    async fn processes_started_at_once_are_in_the_job_and_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = super::AcpConnection::spawn(
            "cmd",
            &[
                "/c".to_string(),
                "start /b ping -n 600 127.0.0.1 >NUL & ping -n 600 127.0.0.1 >NUL".to_string(),
            ],
            &dir.path().to_string_lossy(),
            &std::collections::HashMap::new(),
            &[],
        )
        .await
        .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while conn._job.active_processes().unwrap() < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "the pings never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        conn.stop().await.unwrap();
        assert_eq!(conn._job.active_processes().unwrap(), 0);
    }
}

#[cfg(test)]
mod reader_loop_tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::io::{duplex, AsyncWriteExt};
    use tokio::sync::{mpsc, oneshot, Mutex};

    /// #732 stale-id path: when a response arrives for an id the broker has
    /// already abandoned, the reader must (a) not crash, (b) leave `pending`
    /// untouched, and (c) still forward the message to whoever is currently
    /// subscribed — the adapter recv loop is responsible for filtering by
    /// request_id so the stray response never leaks into the next prompt.
    #[tokio::test]
    async fn stale_id_response_is_forwarded_without_pending_entry() {
        let (mut agent_stdout_writer, agent_stdout_reader) = duplex(8 * 1024);
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(8 * 1024);

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));

        let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
        *notify_tx.lock().await = Some(sub_tx);

        let writer = Arc::new(StdinWriter::new(agent_stdin_writer));
        let handle = tokio::spawn(run_reader_loop(
            agent_stdout_reader,
            writer,
            pending.clone(),
            notify_tx.clone(),
        ));

        let stale = b"{\"jsonrpc\":\"2.0\",\"id\":42,\"result\":{\"stopReason\":\"ok\"}}\n";
        agent_stdout_writer.write_all(stale).await.unwrap();
        agent_stdout_writer.flush().await.unwrap();

        let forwarded = tokio::time::timeout(std::time::Duration::from_secs(2), sub_rx.recv())
            .await
            .expect("subscriber should receive stale message before timeout")
            .expect("subscriber channel should not be closed");
        assert_eq!(forwarded.id, Some(42));
        assert!(pending.lock().await.is_empty());

        drop(agent_stdout_writer);
        handle.await.unwrap();
    }

    /// Matched-id path: when a response's id is in forwarding `pending`, the loop must
    /// resolve the oneshot AND forward a copy to the subscriber so the
    /// adapter's recv loop sees the completion. Guards against regressions
    /// that would suppress the forward branch while keeping resolve.
    #[tokio::test]
    async fn matched_id_response_resolves_pending_and_forwards() {
        let (mut agent_stdout_writer, agent_stdout_reader) = duplex(8 * 1024);
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(8 * 1024);

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));

        let (resp_tx, resp_rx) = oneshot::channel();
        pending
            .lock()
            .await
            .insert(7, PendingResponse::forwarding(resp_tx));

        let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
        *notify_tx.lock().await = Some(sub_tx);

        let writer = Arc::new(StdinWriter::new(agent_stdin_writer));
        let handle = tokio::spawn(run_reader_loop(
            agent_stdout_reader,
            writer,
            pending.clone(),
            notify_tx.clone(),
        ));

        let payload = b"{\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"stopReason\":\"end_turn\"}}\n";
        agent_stdout_writer.write_all(payload).await.unwrap();
        agent_stdout_writer.flush().await.unwrap();

        let resolved = tokio::time::timeout(std::time::Duration::from_secs(2), resp_rx)
            .await
            .expect("oneshot should resolve")
            .expect("oneshot should not be cancelled");
        assert_eq!(resolved.id, Some(7));

        let forwarded = tokio::time::timeout(std::time::Duration::from_secs(2), sub_rx.recv())
            .await
            .expect("subscriber should receive forwarded copy")
            .expect("subscriber channel should not be closed");
        assert_eq!(forwarded.id, Some(7));
        assert!(pending.lock().await.is_empty());

        drop(agent_stdout_writer);
        handle.await.unwrap();
    }

    /// Side-channel steer responses must resolve their pending receiver without
    /// being forwarded as a stale id-bearing response to the active prompt turn.
    #[tokio::test]
    async fn silent_pending_response_resolves_without_forwarding() {
        let (mut agent_stdout_writer, agent_stdout_reader) = duplex(8 * 1024);
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(8 * 1024);

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));

        let (resp_tx, resp_rx) = oneshot::channel();
        pending
            .lock()
            .await
            .insert(9, PendingResponse::silent(resp_tx));

        let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
        *notify_tx.lock().await = Some(sub_tx);

        let writer = Arc::new(StdinWriter::new(agent_stdin_writer));
        let handle = tokio::spawn(run_reader_loop(
            agent_stdout_reader,
            writer,
            pending.clone(),
            notify_tx.clone(),
        ));

        let payload = b"{\"jsonrpc\":\"2.0\",\"id\":9,\"result\":{\"stopReason\":\"end_turn\"}}\n";
        agent_stdout_writer.write_all(payload).await.unwrap();
        agent_stdout_writer.flush().await.unwrap();

        let resolved = tokio::time::timeout(std::time::Duration::from_secs(2), resp_rx)
            .await
            .expect("oneshot should resolve")
            .expect("oneshot should not be cancelled");
        assert_eq!(resolved.id, Some(9));

        let forwarded =
            tokio::time::timeout(std::time::Duration::from_millis(100), sub_rx.recv()).await;
        assert!(forwarded.is_err());
        assert!(pending.lock().await.is_empty());

        drop(agent_stdout_writer);
        handle.await.unwrap();
    }

    /// An agent that never reads its stdin must not block a request forever:
    /// the write itself is bounded by the request timeout, and the pending
    /// entry is removed.
    #[tokio::test]
    async fn blocked_stdin_write_is_bounded_by_request_timeout() {
        // A 1-byte pipe whose read half is never read fills up immediately.
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(1);
        let writer = StdinWriter::new(agent_stdin_writer);
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let mut written = false;

        let err = send_request_bounded(
            &writer,
            &pending,
            1,
            "initialize",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}",
            std::time::Duration::from_millis(100),
            || written = true,
        )
        .await
        .expect_err("blocked write should time out");

        let timeout = err
            .downcast_ref::<RequestTimeout>()
            .expect("error should be a RequestTimeout");
        assert!(!timeout.written);
        assert!(!written);
        assert_eq!(
            err.to_string(),
            "timeout writing initialize request after 0s"
        );
        assert!(pending.lock().await.is_empty());
    }

    /// A request that is written but never answered times out with the
    /// response-phase error and does not leave its pending entry behind.
    #[tokio::test]
    async fn unanswered_request_times_out_and_clears_pending() {
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(8 * 1024);
        let writer = StdinWriter::new(agent_stdin_writer);
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let mut written = false;

        let err = send_request_bounded(
            &writer,
            &pending,
            2,
            "initialize",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"initialize\"}",
            std::time::Duration::from_millis(100),
            || written = true,
        )
        .await
        .expect_err("unanswered request should time out");

        let timeout = err
            .downcast_ref::<RequestTimeout>()
            .expect("error should be a RequestTimeout");
        assert!(timeout.written);
        assert!(written);
        assert!(err
            .to_string()
            .starts_with("timeout waiting for initialize response"));
        assert!(pending.lock().await.is_empty());
        // The line went out whole, so the stream is still usable.
        assert!(!writer.is_poisoned());
    }

    /// A timeout that cuts a write off part way leaves a partial line on the
    /// pipe. The writer is poisoned, and the next request (e.g. the
    /// set_config_option fallback) fails at once without writing anything.
    #[tokio::test]
    async fn cut_off_write_poisons_the_writer_and_later_requests_fail_fast() {
        use tokio::io::AsyncReadExt;
        // The 1-byte pipe takes the first byte; the rest of the line stalls.
        let (agent_stdin_writer, mut agent_stdin_reader) = duplex(1);
        let writer = StdinWriter::new(agent_stdin_writer);
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));

        let err = send_request_bounded(
            &writer,
            &pending,
            1,
            "session/set_config_option",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"session/set_config_option\"}",
            std::time::Duration::from_millis(100),
            || {},
        )
        .await
        .expect_err("stalled write should time out");
        assert!(!err.downcast_ref::<RequestTimeout>().unwrap().written);
        assert!(writer.is_poisoned());

        let started = std::time::Instant::now();
        let err = send_request_bounded(
            &writer,
            &pending,
            2,
            "session/prompt",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/prompt\"}",
            std::time::Duration::from_secs(5),
            || panic!("a poisoned writer must not write"),
        )
        .await
        .expect_err("poisoned writer refuses the request");
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(err.to_string().contains("unusable"));
        assert!(pending.lock().await.is_empty());

        // Only the first byte of the cut-off line ever reached the agent.
        let mut buf = [0u8; 16];
        let n = agent_stdin_reader.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"{");
        let more = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            agent_stdin_reader.read(&mut buf),
        )
        .await;
        assert!(more.is_err(), "nothing else may be written");
    }

    /// Every write has a deadline (prompt, cancel, steer go through the same
    /// writer); a stalled or failed write poisons the writer, and later writes
    /// fail at once.
    #[tokio::test]
    async fn stalled_or_failed_write_is_bounded_and_poisons_the_writer() {
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(1);
        let writer =
            StdinWriter::with_timeout(agent_stdin_writer, std::time::Duration::from_millis(100));
        let prompt = "x".repeat(1 << 20);
        let err = writer
            .write_line(&prompt)
            .await
            .expect_err("stalled write should time out");
        assert_eq!(err.to_string(), "timeout writing to agent stdin after 0s");
        assert!(writer.is_poisoned());
        let started = std::time::Instant::now();
        assert!(writer
            .write_line("{\"method\":\"session/cancel\"}")
            .await
            .is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(1));

        // A closed stdin fails the write and poisons the writer too.
        let (agent_stdin_writer, agent_stdin_reader) = duplex(64);
        drop(agent_stdin_reader);
        let writer = StdinWriter::new(agent_stdin_writer);
        assert!(writer.write_line("{}").await.is_err());
        assert!(writer.is_poisoned());
    }

    /// A permission reply the agent does not read must not stall the receive
    /// loop: the loop exits, and waiters are told the connection closed.
    #[tokio::test]
    async fn stalled_permission_reply_ends_the_reader_loop() {
        let (mut agent_stdout_writer, agent_stdout_reader) = duplex(64 * 1024);
        // The agent never reads its stdin.
        let (agent_stdin_writer, _agent_stdin_reader) = duplex(1);
        let writer = Arc::new(StdinWriter::with_timeout(
            agent_stdin_writer,
            std::time::Duration::from_millis(100),
        ));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (tx, rx) = oneshot::channel();
        pending
            .lock()
            .await
            .insert(7, PendingResponse::forwarding(tx));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));
        let handle = tokio::spawn(run_reader_loop(
            agent_stdout_reader,
            writer.clone(),
            pending.clone(),
            notify_tx,
        ));

        let option_id = "o".repeat(16 * 1024);
        let request = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"session/request_permission\",\"params\":{{\"options\":[{{\"kind\":\"allow_once\",\"optionId\":\"{option_id}\"}}]}}}}\n"
        );
        agent_stdout_writer
            .write_all(request.as_bytes())
            .await
            .unwrap();
        agent_stdout_writer
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n")
            .await
            .unwrap();
        agent_stdout_writer.flush().await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), handle)
            .await
            .expect("reader loop should exit")
            .unwrap();
        let resp = rx.await.expect("waiter is told");
        assert_eq!(
            resp.error.expect("disconnect error").message,
            "connection closed"
        );
        assert!(writer.is_poisoned());
    }

    /// A request answered through the reader loop resolves normally.
    #[tokio::test]
    async fn answered_request_resolves_within_timeout() {
        let (mut agent_stdout_writer, agent_stdout_reader) = duplex(8 * 1024);
        let (agent_stdin_writer, agent_stdin_reader) = duplex(8 * 1024);
        let writer = Arc::new(StdinWriter::new(agent_stdin_writer));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let notify_tx: Arc<Mutex<Option<mpsc::UnboundedSender<JsonRpcMessage>>>> =
            Arc::new(Mutex::new(None));
        let handle = tokio::spawn(run_reader_loop(
            agent_stdout_reader,
            writer.clone(),
            pending.clone(),
            notify_tx,
        ));

        let request = send_request_bounded(
            &writer,
            &pending,
            3,
            "initialize",
            "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"initialize\"}",
            std::time::Duration::from_secs(2),
            || {},
        );
        let answer = async {
            // Reply only after the request has been received, as an agent would.
            let mut line = String::new();
            BufReader::new(agent_stdin_reader)
                .read_line(&mut line)
                .await
                .unwrap();
            assert!(line.contains("\"id\":3"));
            agent_stdout_writer
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{}}\n")
                .await
                .unwrap();
            agent_stdout_writer.flush().await.unwrap();
        };
        let (resp, ()) = tokio::join!(request, answer);

        assert_eq!(resp.expect("request should resolve").id, Some(3));
        assert!(pending.lock().await.is_empty());

        drop(agent_stdout_writer);
        handle.await.unwrap();
    }
}

#[cfg(all(test, unix))]
#[tokio::test]
#[ignore = "requires OPENAB_SESSION_ADAPTER and an active OPENAB_SESSION_SOCKET"]
async fn live_session_adapter_model_selection() {
    let adapter = std::env::var("OPENAB_SESSION_ADAPTER").expect("set OPENAB_SESSION_ADAPTER");
    assert!(std::path::Path::new(&adapter).is_absolute());
    let socket = std::env::var("OPENAB_SESSION_SOCKET").expect("set OPENAB_SESSION_SOCKET");
    let env = std::collections::HashMap::from([("OPENAB_SESSION_SOCKET".to_string(), socket)]);
    let cwd = std::env::current_dir().unwrap();
    let cwd = cwd.to_str().unwrap();
    let mut connection = AcpConnection::spawn("node", &[adapter], cwd, &env, &[])
        .await
        .unwrap();
    connection.initialize(false).await.unwrap();
    let session_id = connection.session_new(cwd).await.unwrap();
    let model_option = connection
        .config_options
        .iter()
        .find(|option| option.category.as_deref() == Some("model"))
        .expect("session reports a model option");
    let config_id = model_option.id.clone();
    let models = model_option
        .options
        .iter()
        .map(|option| option.value.as_str())
        .collect::<Vec<_>>();
    assert_eq!(models, ["astra", "qwen", "deepseek"]);

    for model in ["qwen", "deepseek", "astra"] {
        // Require an ACP reply so the slash-command fallback cannot mask a failed selection.
        let response = connection
            .send_request(
                "session/set_config_option",
                Some(json!({ "sessionId": session_id, "configId": config_id, "value": model })),
            )
            .await
            .unwrap();
        let options =
            parse_config_options(response.result.as_ref().expect("model selection result"));
        let selected = options
            .iter()
            .find(|option| option.id == config_id)
            .unwrap();
        assert_eq!(selected.current_value, model);
    }
    connection.stop().await.unwrap();
}
