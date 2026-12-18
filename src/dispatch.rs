//! Turn-boundary message batching dispatcher.
//!
//! See ADR: docs/adr/turn-boundary-batching.md for full design rationale.
//!
//! # Invariants
//! - I1: First message after idle has zero added latency.
//! - I2: At most one in-flight ACP turn per thread.
//! - I3: Broker structural fidelity — no merging, splitting, reordering, or
//!   semantic transformation of arrival events.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use async_trait::async_trait;
use tracing::{debug, error, info, info_span, warn};

use crate::acp::ContentBlock;
use crate::adapter::{AdapterRouter, ChannelRef, ChatAdapter, MessageRef};
use crate::config::ReactionsConfig;
use crate::error_display::format_user_error;
use crate::reactions::StatusReactionController;
use crate::spool::{now_ms, PersistedMessage, QueueSpool};

type ActiveReactions = HashMap<String, Arc<StatusReactionController>>;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// One arrival event buffered for a future ACP turn.
pub struct BufferedMessage {
    /// Serialised SenderContext JSON (already built by the platform adapter).
    pub sender_json: String,
    /// Author display name — denormalised from `sender_json` so observability
    /// fields (per-event tracing in `dispatch_batch`) don't pay a JSON parse.
    /// Per ADR §2.3 each arrival event carries its sender name.
    pub sender_name: String,
    /// User-visible prompt text (verbatim, never transformed).
    pub prompt: String,
    /// Attachment blocks (images, STT transcripts) in arrival order.
    pub extra_blocks: Vec<ContentBlock>,
    /// Anchor for reactions (👀 / ❌).
    pub trigger_msg: MessageRef,
    /// Broker receive time — used for `buffer_wait_ms` observability.
    pub arrived_at: Instant,
    /// Rough token estimate for `max_batch_tokens` cap.
    pub estimated_tokens: usize,
    /// Snapshot at submit time. Captured per-message so a batch reflects the
    /// freshest known state; `dispatch_batch` reads `batch.last()`.
    pub other_bot_present: bool,
    /// Id of this message's durable spool entry, when a `QueueSpool` is wired.
    /// `None` for a fresh message before `submit` persists it, and for messages
    /// that are never buffered (immediate-steer). Set to the persisted id once
    /// buffered; carried so the consumer can ack (remove) it on pickup, and so a
    /// message replayed from the spool skips re-persisting.
    pub spool_id: Option<u64>,
    /// Marks this message as waiting for a turn in its session, so a later
    /// message is not steered into the running turn ahead of it (I3). `None`
    /// from the adapters; set by `submit` when the message is buffered and
    /// cleared when the consumer takes it into a batch.
    pub queued: Option<QueuedMark>,
    /// The thread's [`Dispatcher::reset_epoch`] when the message was received.
    /// A message received before a reset of its thread is dropped instead of
    /// reaching the session after the reset. `None` skips the check, as for a
    /// message whose thread is created for it.
    pub reset_epoch: Option<u64>,
}

/// Per session key, how many live marks count it (see [`QueuedMark`]).
type SessionCounts = HashMap<String, usize>;
/// Per session key, the number of buffered messages not yet taken into a turn.
type QueuedCounts = SessionCounts;
/// Per session key, the number of batches taken and not yet answered.
type InFlightCounts = SessionCounts;

/// Counts one buffered message as waiting for a turn in its session for as
/// long as it lives, so a message that is cancelled or dropped with its
/// consumer stops counting too.
pub struct QueuedMark {
    counts: Arc<Mutex<SessionCounts>>,
    session_key: String,
}

impl QueuedMark {
    fn enter(counts: &Arc<Mutex<SessionCounts>>, session_key: String) -> Self {
        // SAFETY: no .await while this guard is held.
        *counts
            .lock()
            .unwrap()
            .entry(session_key.clone())
            .or_insert(0) += 1;
        Self {
            counts: Arc::clone(counts),
            session_key,
        }
    }
}

impl Drop for QueuedMark {
    fn drop(&mut self) {
        // SAFETY: no .await while this guard is held.
        let mut counts = self.counts.lock().unwrap();
        if let Some(count) = counts.get_mut(&self.session_key) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.session_key);
            }
        }
    }
}

/// How `thread_key` is built for the dispatcher's per-thread map.
///
/// - `Thread`: one mpsc per thread → all senders in a thread share one batch → one
///   ACP turn per batch (cheaper, but risks silent drop when the agent's single reply
///   forgets to address some senders).
/// - `Lane`: one mpsc per (thread, sender) → each sender batches independently and
///   gets a dedicated ACP turn. Sessions are still shared per-thread; turns serialise
///   through the shared session.
///
/// Derived from `config::MessageProcessingMode` in `main.rs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchGrouping {
    Thread,
    Lane,
}

/// Error returned by `Dispatcher::submit`.
#[derive(Debug)]
pub enum DispatchError {
    /// The per-thread consumer task has exited unexpectedly.
    ConsumerDead,
}

impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConsumerDead => write!(f, "dispatch consumer exited unexpectedly"),
        }
    }
}

impl std::error::Error for DispatchError {}

// ---------------------------------------------------------------------------
// Internal types
// ---------------------------------------------------------------------------

struct ThreadHandle {
    tx: tokio::sync::mpsc::Sender<BufferedMessage>,
    consumer: tokio::task::JoinHandle<()>,
    /// Race-safe eviction counter (§2.5). Plain u64 — all reads/writes under per_thread lock.
    generation: u64,
    channel_id: String,
    adapter_kind: String,
}

/// Per dispatcher key, the thread's consumer.
type ThreadHandles = HashMap<String, ThreadHandle>;

impl ThreadHandle {
    /// Approximate number of messages still buffered in the mpsc — used for
    /// shutdown / cancel logging. Not exact: tokio's mpsc has no sync `.len()`.
    fn pending_count(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }
}

/// Outcome of [`Dispatcher::hand_over`].
enum HandOver {
    /// Sent to the consumer, or dropped as received before a reset.
    Done,
    /// The consumer has exited or was replaced; the message comes back with
    /// that consumer's generation, for eviction.
    ConsumerGone(Box<BufferedMessage>, u64),
}

/// See `Dispatcher::before_hand_over`.
#[cfg(test)]
type HandOverHook = Box<dyn FnOnce(&Dispatcher) + Send>;

// ---------------------------------------------------------------------------
// DispatchTarget — trait seam between Dispatcher and AdapterRouter
// ---------------------------------------------------------------------------

/// Surface that `consumer_loop` / `dispatch_batch` need from the underlying
/// router. Extracted as a trait so the dispatcher can be unit-tested without
/// spinning up a real `SessionPool` (which forks ACP CLI subprocesses).
/// `AdapterRouter` is the production implementor; tests use a mock that
/// records calls.
#[async_trait]
pub trait DispatchTarget: Send + Sync + 'static {
    fn reactions_config(&self) -> &ReactionsConfig;

    /// Ensure the ACP session for `session_key` exists (idempotent).
    async fn ensure_session(&self, session_key: &str) -> Result<()>;

    /// Drive one ACP turn with the pre-packed `content_blocks`.
    #[allow(clippy::too_many_arguments)]
    async fn stream_prompt_blocks(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        session_key: &str,
        content_blocks: Vec<ContentBlock>,
        thread_channel: &ChannelRef,
        reactions: Arc<StatusReactionController>,
        other_bot_present: bool,
    ) -> Result<()>;

    /// Forward a steer prompt to a session's in-flight turn without serializing
    /// behind the per-connection turn mutex. Used by the immediate-steer path.
    async fn steer_prompt_blocks(
        &self,
        session_key: &str,
        content_blocks: Vec<ContentBlock>,
    ) -> Result<()>;
}

#[async_trait]
impl DispatchTarget for AdapterRouter {
    fn reactions_config(&self) -> &ReactionsConfig {
        AdapterRouter::reactions_config(self)
    }

    async fn ensure_session(&self, session_key: &str) -> Result<()> {
        self.pool().get_or_create(session_key).await
    }

    async fn stream_prompt_blocks(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        session_key: &str,
        content_blocks: Vec<ContentBlock>,
        thread_channel: &ChannelRef,
        reactions: Arc<StatusReactionController>,
        other_bot_present: bool,
    ) -> Result<()> {
        AdapterRouter::stream_prompt_blocks(
            self,
            adapter,
            session_key,
            content_blocks,
            thread_channel,
            reactions,
            other_bot_present,
        )
        .await
    }

    async fn steer_prompt_blocks(
        &self,
        session_key: &str,
        content_blocks: Vec<ContentBlock>,
    ) -> Result<()> {
        AdapterRouter::steer_prompt_blocks(self, session_key, content_blocks).await
    }
}

// ---------------------------------------------------------------------------
// Dispatcher
// ---------------------------------------------------------------------------

/// Default idle timeout for per-thread consumer tasks in batched modes (Thread / Lane).
/// When no message arrives within this window the consumer exits, allowing `per_thread`
/// map cleanup on the next `submit` (via `SendError` → `try_evict_locked`). Prevents
/// unbounded task/memory growth from one-shot thread keys (e.g. Slack non-thread messages).
///
/// Batched modes need a longer window so a lane that's between trigger arrivals isn't
/// torn down and respawned on every message.
pub const DEFAULT_CONSUMER_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Idle timeout for per-message mode (cap=1, no batching). Per-message dispatchers
/// don't benefit from holding consumers across message gaps — there is no batch
/// window to preserve — so a much shorter timeout reduces idle resource footprint
/// from one-shot thread keys (Little's Law: steady-state idle count = arrival rate
/// × idle window).
pub const PER_MESSAGE_CONSUMER_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolve `(cap, grouping, idle_timeout)` for a given processing mode.
///
/// Per-message mode forces cap=1 + Thread grouping + the short per-message idle
/// (one-shot threads shouldn't pin a consumer for 5 min); Thread / Lane modes
/// use the configured `max_buffered` and the default idle window.
pub fn dispatch_params(
    mode: &crate::config::MessageProcessingMode,
    max_buffered: usize,
) -> (usize, BatchGrouping, Duration) {
    use crate::config::MessageProcessingMode;
    match mode {
        MessageProcessingMode::Message => {
            (1, BatchGrouping::Thread, PER_MESSAGE_CONSUMER_IDLE_TIMEOUT)
        }
        MessageProcessingMode::Thread => (
            max_buffered,
            BatchGrouping::Thread,
            DEFAULT_CONSUMER_IDLE_TIMEOUT,
        ),
        MessageProcessingMode::Lane => (
            max_buffered,
            BatchGrouping::Lane,
            DEFAULT_CONSUMER_IDLE_TIMEOUT,
        ),
    }
}

/// Per-thread message dispatcher for batched mode.
///
/// Constructed once in `main.rs` and shared via `Arc`. Platform adapters call
/// `submit()` from their per-message `tokio::spawn`'d tasks.
pub struct Dispatcher {
    /// std::sync::Mutex — critical section has no .await; tokio::Mutex buys nothing here.
    /// Shared with each consumer, which leaves it under the lock when it idles out.
    per_thread: Arc<Mutex<ThreadHandles>>,
    /// Monotonic counter for `ThreadHandle.generation` (§2.5). Pre-fetched on
    /// every `submit` and consumed only when a fresh handle is inserted; wasted
    /// values are fine because generations need only be monotonic, not contiguous.
    next_generation: AtomicU64,
    target: Arc<dyn DispatchTarget>,
    max_buffered_messages: usize,
    max_batch_tokens: usize,
    grouping: BatchGrouping,
    idle_timeout: Duration,
    /// When true, a message arriving while a turn is in flight for its thread is
    /// forwarded immediately as a steer prompt (concurrent with the running turn)
    /// rather than buffered for the next turn. Default off — see `SteeringConfig`.
    immediate_steer: bool,
    /// Per session key, the batches consumers have taken and not yet answered
    /// (counted by `consumer_loop` around `dispatch_batch`). Keyed by *session* key
    /// (`<platform>:<thread_id>`), not the dispatcher key, because the ACP session
    /// is shared per-thread across lanes: in per-lane mode a second batch waits
    /// there for the running turn. Only consulted when `immediate_steer` is on.
    in_flight: Arc<Mutex<InFlightCounts>>,
    /// Buffered messages per session key that no turn has taken yet. While a
    /// session has any, a new message is buffered behind them, not steered.
    queued: Arc<Mutex<QueuedCounts>>,
    /// Per session key, how many times the thread has been reset (see
    /// `cancel_buffered_thread`). Missing means never.
    reset_epochs: Mutex<HashMap<String, u64>>,
    /// Active reaction controller per in-flight session. Used by mid-turn
    /// steering to move status reactions to the newest triggering message.
    active_reactions: Arc<Mutex<ActiveReactions>>,
    /// Durable backlog. When set, `submit` persists each buffered message and the
    /// consumer removes it on pickup, so a restart replays what was still queued.
    /// `None` disables persistence (default; Slack/Gateway lanes today).
    spool: Option<Arc<QueueSpool>>,
    /// Runs once in `hand_over` between finding the consumer and handing the
    /// message over.
    #[cfg(test)]
    before_hand_over: Mutex<Option<HandOverHook>>,
}

impl Dispatcher {
    /// Construct a dispatcher with an explicit consumer idle timeout. Per-mode
    /// callers in `main.rs` pass `PER_MESSAGE_CONSUMER_IDLE_TIMEOUT` for cap=1
    /// dispatchers and `DEFAULT_CONSUMER_IDLE_TIMEOUT` for batched modes.
    pub fn with_idle_timeout(
        target: Arc<dyn DispatchTarget>,
        max_buffered_messages: usize,
        max_batch_tokens: usize,
        grouping: BatchGrouping,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            per_thread: Arc::new(Mutex::new(ThreadHandles::new())),
            next_generation: AtomicU64::new(0),
            target,
            max_buffered_messages,
            max_batch_tokens,
            grouping,
            idle_timeout,
            immediate_steer: false,
            in_flight: Arc::new(Mutex::new(InFlightCounts::new())),
            queued: Arc::new(Mutex::new(QueuedCounts::new())),
            reset_epochs: Mutex::new(HashMap::new()),
            active_reactions: Arc::new(Mutex::new(ActiveReactions::new())),
            spool: None,
            #[cfg(test)]
            before_hand_over: Mutex::new(None),
        }
    }

    /// Attach a durable queue spool (builder style). With a spool wired, buffered
    /// messages survive a process restart; without one, behaviour is unchanged.
    pub fn with_spool(mut self, spool: Arc<QueueSpool>) -> Self {
        self.spool = Some(spool);
        self
    }

    /// Enable immediate-steer mode on this dispatcher (builder style). When set,
    /// a message arriving while a turn is in flight for its thread is forwarded
    /// straight to the agent as a steer prompt instead of being buffered (see
    /// `SteeringConfig::immediate_steer`).
    pub fn with_immediate_steer(mut self, enabled: bool) -> Self {
        self.immediate_steer = enabled;
        self
    }

    /// Build the dispatcher key for a (platform, thread, sender) tuple.
    ///
    /// In `Thread` mode the sender is ignored; in `Lane` mode the sender is appended
    /// so each (thread, sender) pair gets its own mpsc and consumer.
    ///
    /// Note: this is the *dispatcher* key, not the *session pool* key. Session pool keys
    /// are always `<platform>:<thread_id>` regardless of grouping (the ACP session is
    /// shared per-thread by design).
    pub fn key(&self, platform: &str, thread_id: &str, sender_id: &str) -> String {
        match self.grouping {
            BatchGrouping::Thread => format!("{platform}:{thread_id}"),
            BatchGrouping::Lane => format!("{platform}:{thread_id}:{sender_id}"),
        }
    }

    /// Build the shared session pool key for a routed channel.
    ///
    /// Unlike dispatcher keys, session keys never include sender identity.
    /// They track the logical conversation thread across all grouping modes.
    fn session_key(thread_channel: &ChannelRef) -> String {
        let logical_thread_id = thread_channel
            .thread_id
            .as_deref()
            .unwrap_or(&thread_channel.channel_id);
        format!("{}:{}", thread_channel.platform, logical_thread_id)
    }

    /// The thread's current reset epoch, for [`BufferedMessage::reset_epoch`].
    /// An adapter takes it when it receives a message, in the order it
    /// receives messages and resets of the thread.
    pub fn reset_epoch(&self, platform: &str, thread_id: &str) -> u64 {
        // SAFETY: no .await while this guard is held.
        self.reset_epochs
            .lock()
            .unwrap()
            .get(&format!("{platform}:{thread_id}"))
            .copied()
            .unwrap_or(0)
    }

    /// Drops `msg` if it was received before the latest reset of its thread,
    /// so it does not reach the session after the reset. Returns the message
    /// otherwise.
    fn unless_received_before_reset(
        &self,
        thread_channel: &ChannelRef,
        msg: BufferedMessage,
    ) -> Option<BufferedMessage> {
        let Some(epoch) = msg.reset_epoch else {
            return Some(msg);
        };
        let session_key = Dispatcher::session_key(thread_channel);
        let current = {
            // SAFETY: no .await while this guard is held.
            self.reset_epochs
                .lock()
                .unwrap()
                .get(&session_key)
                .copied()
                .unwrap_or(0)
        };
        if epoch == current {
            return Some(msg);
        }
        info!(
            session_key = %session_key,
            sender = %msg.sender_name,
            "dropped a message received before the thread was reset"
        );
        if let (Some(spool), Some(id)) = (self.spool.as_ref(), msg.spool_id) {
            spool.remove(id);
        }
        None
    }

    /// Submit one arrival event for the given thread.
    ///
    /// - If the thread has no active consumer, one is spawned lazily.
    /// - If the channel is full, this future parks until space is available
    ///   (backpressure — no data loss, no error).
    /// - If the consumer has died (`SendError`), surfaces ❌ + ⚠️ and returns
    ///   `Err(DispatchError::ConsumerDead)` (§2.5).
    ///
    /// `adapter` is passed per-call (not stored on `Dispatcher`) because the
    /// Discord adapter is constructed inside serenity's `ready` callback via
    /// `OnceLock` — after the Dispatcher is built in `main.rs`.
    ///
    /// A message received before a reset of its thread is dropped, whether it
    /// arrives here late, falls back from a refused steer, or is re-sent after
    /// its consumer was cancelled.
    pub async fn submit(
        &self,
        thread_key: String,
        thread_channel: ChannelRef,
        adapter: Arc<dyn ChatAdapter>,
        msg: BufferedMessage,
    ) -> Result<(), DispatchError> {
        let Some(msg) = self.unless_received_before_reset(&thread_channel, msg) else {
            return Ok(());
        };
        // Immediate-steer fast path: if a turn is already in flight for this
        // thread's session, forward the message straight to the agent as a steer
        // prompt (concurrent with the running turn) instead of buffering it for
        // the next turn. A message that arrived earlier and still waits for a
        // turn goes first (I3), so while the session has one this message is
        // buffered behind it. That includes a batch another lane has taken and
        // that waits for the shared session behind the running turn, so the turn
        // is steered only while it is the session's one batch in flight. When the
        // flag is off this branch is never taken and the I2 batching path below
        // is unchanged.
        if self.immediate_steer {
            let session_key = Dispatcher::session_key(&thread_channel);
            let in_flight = {
                // SAFETY: no .await while these guards are held.
                !self.queued.lock().unwrap().contains_key(&session_key)
                    && self.in_flight.lock().unwrap().get(&session_key) == Some(&1)
            };
            if in_flight {
                let active_reactions = {
                    // SAFETY: no .await while this guard is held.
                    self.active_reactions
                        .lock()
                        .unwrap()
                        .get(&session_key)
                        .cloned()
                };
                // Clone extra_blocks (may hold base64 image data) so `msg` stays
                // intact for the fallback-to-buffered path if the steer write fails.
                let blocks = AdapterRouter::pack_arrival_event(
                    &msg.sender_json,
                    &msg.prompt,
                    msg.extra_blocks.clone(),
                );
                match self.target.steer_prompt_blocks(&session_key, blocks).await {
                    Ok(()) => {
                        if let Some(reactions) = active_reactions {
                            reactions.move_to_message(msg.trigger_msg.clone()).await;
                        } else {
                            // The turn is in flight but the controller has not been
                            // registered yet; still mark the steered message as picked up.
                            let _ = adapter
                                .add_reaction(
                                    &msg.trigger_msg,
                                    &self.target.reactions_config().emojis.queued,
                                )
                                .await;
                        }
                        info!(
                            session_key = %session_key,
                            sender = %msg.sender_name,
                            "forwarded in-flight message as mid-turn steer prompt"
                        );
                        // A replayed message can arrive while a turn is in flight;
                        // steering handles it, so drop its spool entry now.
                        if let (Some(spool), Some(id)) = (self.spool.as_ref(), msg.spool_id) {
                            spool.remove(id);
                        }
                        return Ok(());
                    }
                    Err(e) => {
                        // Steer failed (e.g. no cancel handle yet, or the turn just
                        // ended between the in_flight check and this write). Fall
                        // through to the normal buffered path so the message is not
                        // lost — it will dispatch in the next turn.
                        warn!(
                            session_key = %session_key,
                            error = %e,
                            "mid-turn steer failed; falling back to buffered dispatch"
                        );
                    }
                }
            }
        }

        let Some(mut msg) = self.unless_received_before_reset(&thread_channel, msg) else {
            return Ok(());
        };

        // Persist to the durable spool before buffering, so a restart replays it.
        // Fresh messages (`spool_id == None`) are appended; a message replayed from
        // the spool already has an id and is not re-persisted.
        if msg.spool_id.is_none() {
            if let Some(spool) = self.spool.as_ref() {
                let persisted = PersistedMessage {
                    id: 0, // assigned by append
                    thread_key: thread_key.clone(),
                    thread_channel: thread_channel.clone(),
                    adapter_kind: adapter.platform().to_string(),
                    sender_json: msg.sender_json.clone(),
                    sender_name: msg.sender_name.clone(),
                    prompt: msg.prompt.clone(),
                    extra_blocks: msg.extra_blocks.clone(),
                    trigger_msg: msg.trigger_msg.clone(),
                    estimated_tokens: msg.estimated_tokens,
                    other_bot_present: msg.other_bot_present,
                    enqueued_at_ms: now_ms(),
                };
                msg.spool_id = Some(spool.append(persisted));
            }
        }
        msg.queued = Some(QueuedMark::enter(
            &self.queued,
            Dispatcher::session_key(&thread_channel),
        ));

        let failed_msg = match self
            .hand_over(&thread_key, &thread_channel, &adapter, msg)
            .await
        {
            HandOver::Done => return Ok(()),
            HandOver::ConsumerGone(msg, generation) => {
                // Consumer has exited between our check and the send — race-safe
                // eviction under lock (§2.5), then transparent retry once.
                // SAFETY: no .await while this guard is held.
                let mut map = self.per_thread.lock().unwrap();
                Self::try_evict_locked(&mut map, &thread_key, generation);
                *msg
            }
        };

        // Retry: spawn a fresh consumer and re-send. If this also fails,
        // surface the error to the user.
        let HandOver::ConsumerGone(failed_msg, retry_gen) = self
            .hand_over(&thread_key, &thread_channel, &adapter, failed_msg)
            .await
        else {
            return Ok(());
        };
        // Retry also failed — truly unexpected. Surface error.
        {
            // SAFETY: no .await while this guard is held.
            let mut map = self.per_thread.lock().unwrap();
            Self::try_evict_locked(&mut map, &thread_key, retry_gen);
        }
        // Delivery failed for good — drop its spool entry so a poison
        // message does not replay on every restart.
        if let (Some(spool), Some(id)) = (self.spool.as_ref(), failed_msg.spool_id) {
            spool.remove(id);
        }
        let _ = adapter
            .add_reaction(
                &failed_msg.trigger_msg,
                &self.target.reactions_config().emojis.error,
            )
            .await;
        let _ = adapter
            .send_message(
                &thread_channel,
                &format!(
                    "⚠️ {}",
                    format_user_error("dispatch consumer exited unexpectedly")
                ),
            )
            .await;
        Err(DispatchError::ConsumerDead)
    }

    /// The sender and generation of `thread_key`'s consumer, spawning one if
    /// there is none or it has exited.
    fn consumer_for(
        &self,
        thread_key: &str,
        thread_channel: &ChannelRef,
        adapter: &Arc<dyn ChatAdapter>,
    ) -> (tokio::sync::mpsc::Sender<BufferedMessage>, u64) {
        // Pre-fetch a generation in case we end up inserting a fresh handle.
        // Wasted if the entry already exists; generations need only be monotonic.
        let next_g = self.next_generation.fetch_add(1, Ordering::Relaxed);

        // SAFETY: no .await while this guard is held — guard drops at end of function.
        let mut map = self.per_thread.lock().unwrap();

        // Proactive stale-entry cleanup: if the consumer has exited (idle
        // timeout or unexpected), remove the entry so `or_insert_with`
        // creates a fresh one. Prevents map leak from one-shot thread keys
        // and avoids the first-message-after-idle being treated as an error.
        if let Some(handle) = map.get(thread_key) {
            if handle.consumer.is_finished() {
                map.remove(thread_key);
            }
        }

        let entry = map.entry(thread_key.to_string()).or_insert_with(|| {
            let cap = self.max_buffered_messages;
            let (tx, rx) = tokio::sync::mpsc::channel(cap);
            let consumer = tokio::spawn(consumer_loop(
                thread_key.to_string(),
                thread_channel.clone(),
                rx,
                Arc::clone(&self.target),
                Arc::clone(adapter),
                cap,
                self.max_batch_tokens,
                self.idle_timeout,
                Arc::clone(&self.in_flight),
                Arc::clone(&self.active_reactions),
                self.spool.clone(),
                Arc::clone(&self.per_thread),
                next_g,
            ));
            ThreadHandle {
                tx,
                consumer,
                generation: next_g,
                channel_id: thread_channel.channel_id.clone(),
                adapter_kind: adapter.platform().to_string(),
            }
        });
        (entry.tx.clone(), entry.generation)
    }

    /// Hands `msg` to `thread_key`'s consumer, spawning one if needed. Waits
    /// for room (backpressure) outside the `per_thread` lock, then checks for a
    /// reset and sends under it. A reset bumps the epoch and removes the
    /// consumers under the same lock, so it comes either before the check,
    /// which drops the message, or after the send, which cancels the message
    /// with the rest of the consumer's buffer. A consumer that idles out also
    /// leaves under this lock, and only while no room is reserved.
    async fn hand_over(
        &self,
        thread_key: &str,
        thread_channel: &ChannelRef,
        adapter: &Arc<dyn ChatAdapter>,
        msg: BufferedMessage,
    ) -> HandOver {
        let (tx, generation) = self.consumer_for(thread_key, thread_channel, adapter);
        let Ok(permit) = tx.reserve().await else {
            return HandOver::ConsumerGone(Box::new(msg), generation);
        };
        #[cfg(test)]
        self.run_before_hand_over();
        // SAFETY: no .await while this guard is held.
        let map = self.per_thread.lock().unwrap();
        let Some(msg) = self.unless_received_before_reset(thread_channel, msg) else {
            return HandOver::Done;
        };
        if map
            .get(thread_key)
            .is_none_or(|handle| handle.generation != generation || handle.consumer.is_finished())
        {
            // Removed or replaced (a reset, or it left on idle), or it ended
            // (a panic), while this waited for room: its buffer is gone or
            // being dropped, so the message goes to the next consumer.
            return HandOver::ConsumerGone(Box::new(msg), generation);
        }
        permit.send(msg);
        HandOver::Done
    }

    #[cfg(test)]
    fn run_before_hand_over(&self) {
        let hook = self.before_hand_over.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(self);
        }
    }

    /// Drop all per-thread handles whose key belongs to `(platform, thread_id)`,
    /// regardless of grouping, and abort each consumer (§2.5 / §4.4). Returns
    /// the total number of buffered messages discarded across all lanes.
    ///
    /// Matches both Thread keys (`<platform>:<thread_id>`) and Lane keys
    /// (`<platform>:<thread_id>:<sender_id>`). Used by `/reset` and
    /// `/cancel-all` to clear the entire thread, not just one lane.
    ///
    /// Disjoint from SendError recovery: removal happens *before* abort, so any
    /// fresh `submit` after this returns lands on a lazily-constructed new handle
    /// instead of observing `SendError`.
    pub fn cancel_buffered_thread(&self, platform: &str, thread_id: &str) -> usize {
        let prefix = format!("{platform}:{thread_id}");
        let lane_prefix = format!("{prefix}:");
        // SAFETY: no .await while this guard is held — function is sync.
        let mut map = self.per_thread.lock().unwrap();
        // Messages received before this point and not yet buffered are dropped
        // when they reach a consumer, so none reaches the session after the
        // reset. Bumped under `per_thread`, as `hand_over` checks it there.
        *self
            .reset_epochs
            .lock()
            .unwrap()
            .entry(prefix.clone())
            .or_insert(0) += 1;
        let keys: Vec<String> = map
            .keys()
            .filter(|k| k.as_str() == prefix || k.starts_with(&lane_prefix))
            .cloned()
            .collect();
        // Purge the spool for these keys: cancelled messages leave the mpsc
        // without a consumer pickup, so without this they would replay on restart.
        if let Some(spool) = self.spool.as_ref() {
            spool.remove_matching(|pm| {
                pm.thread_key == prefix || pm.thread_key.starts_with(&lane_prefix)
            });
        }
        let mut dropped = 0;
        for k in keys {
            if let Some(handle) = map.remove(&k) {
                dropped += handle.pending_count();
                handle.consumer.abort();
            }
        }
        dropped
    }

    /// §2.5 race-safe eviction. Caller must hold the `per_thread` mutex.
    /// Removes the entry only if its generation matches `my_generation` —
    /// protects against evicting a fresh handle that another `submit` lazily
    /// inserted between this caller's failed `tx.send` and this call.
    /// Returns true if the entry was removed.
    fn try_evict_locked(
        map: &mut HashMap<String, ThreadHandle>,
        thread_key: &str,
        my_generation: u64,
    ) -> bool {
        if let Some(handle) = map.get(thread_key) {
            if handle.generation == my_generation {
                map.remove(thread_key);
                return true;
            }
        }
        false
    }

    /// Remove map entries whose consumer task has finished (idle timeout or
    /// unexpected exit). Called periodically from the cleanup task in main.rs
    /// to prevent unbounded map growth from one-shot thread keys that never
    /// receive a second `submit()`. Returns the number of entries swept.
    pub fn sweep_stale(&self) -> usize {
        // SAFETY: no .await while this guard is held — function is sync.
        let mut map = self.per_thread.lock().unwrap();
        let before = map.len();
        map.retain(|_, handle| !handle.consumer.is_finished());
        before - map.len()
    }

    /// Log buffered-message counts and drop all handles (called on SIGTERM).
    ///
    /// With a spool wired, the still-buffered messages remain persisted and are
    /// replayed on the next start, so their loss here is not terminal; without a
    /// spool they are dropped as before.
    pub fn shutdown(&self) {
        // SAFETY: no .await while this guard is held — function is sync.
        let persisted = self.spool.is_some();
        let mut map = self.per_thread.lock().unwrap();
        for (thread_id, handle) in map.iter() {
            let pending = handle.pending_count();
            if pending > 0 {
                if persisted {
                    info!(
                        thread_id = %thread_id,
                        channel   = %handle.channel_id,
                        adapter   = %handle.adapter_kind,
                        buffered_pending = pending,
                        "shutdown left pending messages buffered; they will replay from the spool",
                    );
                } else {
                    warn!(
                        thread_id = %thread_id,
                        channel   = %handle.channel_id,
                        adapter   = %handle.adapter_kind,
                        buffered_lost = pending,
                        "shutdown dropped pending messages without dispatch",
                    );
                }
            }
            handle.consumer.abort();
        }
        map.clear();
    }
}

// ---------------------------------------------------------------------------
// consumer_loop
// ---------------------------------------------------------------------------

/// RAII guard: counts a batch as in flight for its session from the moment a
/// consumer takes it until its turn is answered, so the immediate-steer path in
/// `submit` knows when a turn is running, and whether another lane's batch is
/// still waiting for the shared session. Drop runs even if `dispatch_batch`
/// panics, preventing a stuck count.
struct InFlightGuard {
    _batch: QueuedMark,
}

impl InFlightGuard {
    fn enter(counts: &Arc<Mutex<InFlightCounts>>, session_key: String) -> Self {
        Self {
            _batch: QueuedMark::enter(counts, session_key),
        }
    }
}

struct ActiveReactionGuard {
    map: Arc<Mutex<ActiveReactions>>,
    session_key: String,
    reactions: Arc<StatusReactionController>,
}

impl ActiveReactionGuard {
    fn enter(
        map: &Arc<Mutex<ActiveReactions>>,
        session_key: String,
        reactions: Arc<StatusReactionController>,
    ) -> Self {
        // SAFETY: no .await while this guard is held.
        map.lock()
            .unwrap()
            .insert(session_key.clone(), reactions.clone());
        Self {
            map: Arc::clone(map),
            session_key,
            reactions,
        }
    }
}

impl Drop for ActiveReactionGuard {
    fn drop(&mut self) {
        // SAFETY: no .await while this guard is held.
        let mut map = self.map.lock().unwrap();
        if let Some(current) = map.get(&self.session_key) {
            if !Arc::ptr_eq(current, &self.reactions) {
                return;
            }
            map.remove(&self.session_key);
        }
    }
}

/// Remove a message's durable spool entry once a consumer has picked it up for
/// dispatch. After this point the message is "started", so it must not replay on
/// restart. No-op when no spool is wired or the message was never persisted.
fn ack_pickup(spool: &Option<Arc<QueueSpool>>, msg: &BufferedMessage) {
    if let (Some(s), Some(id)) = (spool.as_ref(), msg.spool_id) {
        s.remove(id);
    }
}

/// Build the next dispatch batch from `first` plus whatever is already queued,
/// honoring `max_batch` and `max_tokens`.
///
/// Each message is acked off the spool only as it enters the batch, because at
/// that point it is about to be dispatched. A message that would exceed the
/// token cap is returned as `pending` WITHOUT acking: it has not entered any
/// batch, so its spool entry must survive a restart and replay. It is acked
/// later, when it becomes the `first` of the next batch. Acking it here (before
/// the cap check) would drop the disk entry for a message that is neither
/// dispatched nor buffered anywhere durable — a kill before the next batch would
/// lose it, defeating the durable spool.
fn drain_batch(
    mut first: BufferedMessage,
    rx: &mut tokio::sync::mpsc::Receiver<BufferedMessage>,
    spool: &Option<Arc<QueueSpool>>,
    max_batch: usize,
    max_tokens: usize,
) -> (Vec<BufferedMessage>, Option<BufferedMessage>) {
    ack_pickup(spool, &first);
    first.queued = None;
    let mut cumulative_tokens = first.estimated_tokens;
    let mut batch = vec![first];
    let mut pending = None;

    while batch.len() < max_batch {
        match rx.try_recv() {
            Ok(mut more) => {
                if cumulative_tokens + more.estimated_tokens > max_tokens {
                    // Token cap — carry to the next batch (FIFO preserved). Left
                    // on the spool until it is actually dispatched.
                    pending = Some(more);
                    break;
                }
                ack_pickup(spool, &more);
                more.queued = None;
                cumulative_tokens += more.estimated_tokens;
                batch.push(more);
            }
            Err(_) => break,
        }
    }
    (batch, pending)
}

// Pause only the probe's second message at an actual preemption point.
#[cfg(all(test, unix))]
pub(crate) static REVIEW9_STAGE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Thread keys whose consumer's idle timer has expired, for tests to wait on.
#[cfg(test)]
static IDLED: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[allow(clippy::too_many_arguments)]
async fn consumer_loop(
    thread_key: String,
    thread_channel: ChannelRef,
    mut rx: tokio::sync::mpsc::Receiver<BufferedMessage>,
    target: Arc<dyn DispatchTarget>,
    adapter: Arc<dyn ChatAdapter>,
    max_batch: usize,
    max_tokens: usize,
    idle_timeout: Duration,
    in_flight: Arc<Mutex<InFlightCounts>>,
    active_reactions: Arc<Mutex<ActiveReactions>>,
    spool: Option<Arc<QueueSpool>>,
    registry: Arc<Mutex<ThreadHandles>>,
    generation: u64,
) {
    // `pending` holds a message that exceeded the token cap for the current batch;
    // it becomes the first message of the next batch, preserving FIFO.
    let mut pending: Option<BufferedMessage> = None;

    loop {
        // I1: block until at least one message arrives (zero latency for first message).
        // Idle timeout: if no message arrives within `idle_timeout` the consumer
        // leaves `registry` and exits, freeing the task and mpsc. The next `submit`
        // for this thread_key lazily spawns a fresh consumer.
        let first = match pending.take() {
            Some(msg) => msg,
            None => match tokio::time::timeout(idle_timeout, rx.recv()).await {
                // Acked inside `drain_batch` as it enters the batch, not here —
                // otherwise a token-capped follow-up would be acked before we
                // know it is dispatched.
                Ok(Some(msg)) => msg,
                Ok(None) => {
                    // All senders dropped → shutdown() or cancel_buffered_thread().
                    break;
                }
                Err(_elapsed) => {
                    #[cfg(test)]
                    IDLED.lock().unwrap().push(thread_key.clone());
                    // `hand_over` sends under this lock. A sender that has
                    // reserved room, or sent, keeps this consumer, which then
                    // receives the message; any other finds it gone and goes
                    // to a new consumer, so no accepted message is lost.
                    {
                        // SAFETY: no .await while this guard is held.
                        let mut map = registry.lock().unwrap();
                        if let Some(handle) = map.get(&thread_key) {
                            if handle.generation == generation {
                                if handle.tx.capacity() < handle.tx.max_capacity() {
                                    continue;
                                }
                                map.remove(&thread_key);
                            }
                        }
                    }
                    debug!(
                        thread_key = %thread_key,
                        channel = %thread_channel.channel_id,
                        "consumer idle timeout, exiting"
                    );
                    break;
                }
            },
        };

        // Mark this thread's session in-flight for the duration of the turn so
        // `submit`'s immediate-steer path can detect it and forward concurrent
        // arrivals as steer prompts. Cleared on guard drop (incl. panic). Taken
        // before `drain_batch` clears the batch's queued marks, so a taken
        // message never counts as neither waiting nor in flight.
        let _guard = InFlightGuard::enter(&in_flight, Dispatcher::session_key(&thread_channel));

        // Greedy drain up to max_batch messages or max_tokens. A token-capped
        // message comes back as `pending` still on the spool, so a restart before
        // its batch replays it.
        let (batch, next_pending) = drain_batch(first, &mut rx, &spool, max_batch, max_tokens);
        pending = next_pending;
        #[cfg(all(test, unix))]
        if batch[0].prompt.contains("review9B2") {
            REVIEW9_STAGE.store(1, Ordering::SeqCst);
            tokio::task::block_in_place(|| {
                let deadline = Instant::now() + Duration::from_secs(6);
                while REVIEW9_STAGE.load(Ordering::SeqCst) < 2 {
                    assert!(Instant::now() < deadline, "B3 did not finish submit");
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }

        // §2.6: read the freshest snapshot in the batch (batch is non-empty).
        let bot_present = batch.last().unwrap().other_bot_present;

        dispatch_batch(
            &thread_key,
            &thread_channel,
            &target,
            &adapter,
            batch,
            bot_present,
            &active_reactions,
        )
        .await;
    }
}

// ---------------------------------------------------------------------------
// dispatch_batch
// ---------------------------------------------------------------------------

async fn dispatch_batch(
    thread_key: &str,
    thread_channel: &ChannelRef,
    target: &Arc<dyn DispatchTarget>,
    adapter: &Arc<dyn ChatAdapter>,
    batch: Vec<BufferedMessage>,
    other_bot_present: bool,
    active_reactions: &Arc<Mutex<ActiveReactions>>,
) {
    let dispatch_start = Instant::now();
    let batch_size = batch.len();
    let session_key = Dispatcher::session_key(thread_channel);

    // Apply 👀 reaction to every message in the batch before dispatch (§6.7).
    // Sequential — batches are typically small (≤ low single digits) so the
    // serialization cost is sub-second and not user-visible; sequential keeps the
    // dispatch path free of `futures_util::join_all` and easier to reason about.
    let queued_emoji = &target.reactions_config().emojis.queued;
    for msg in batch.iter() {
        let _ = adapter.add_reaction(&msg.trigger_msg, queued_emoji).await;
    }

    // Collect per-event observability data (before consuming the batch).
    let tokens_per_event: Vec<usize> = batch.iter().map(|m| m.estimated_tokens).collect();
    let wait_ms: Vec<u128> = batch
        .iter()
        .map(|m| m.arrived_at.elapsed().as_millis())
        .collect();
    let senders: Vec<String> = batch.iter().map(|m| m.sender_name.clone()).collect();

    // Anchor reactions on the last message in the batch (before consuming).
    let trigger_msg = batch.last().unwrap().trigger_msg.clone();

    // Pack all arrival events into one Vec<ContentBlock> (§3.3).
    // Uses into_iter() to avoid deep-copying extra_blocks (may contain base64 image data).
    let mut content_blocks: Vec<ContentBlock> = Vec::new();
    for msg in batch {
        let mut event_blocks =
            AdapterRouter::pack_arrival_event(&msg.sender_json, &msg.prompt, msg.extra_blocks);
        content_blocks.append(&mut event_blocks);
    }
    let packed_block_count = content_blocks.len();

    // Ensure session exists.
    if let Err(e) = target.ensure_session(&session_key).await {
        let user_msg = format_user_error(&e.to_string());
        let _ = adapter
            .send_message(thread_channel, &format!("⚠️ {user_msg}"))
            .await;
        error!("pool error in dispatch_batch: {e}");
        return;
    }

    let reactions_config = target.reactions_config().clone();
    let reactions = Arc::new(StatusReactionController::new(
        reactions_config.enabled,
        adapter.clone(),
        trigger_msg,
        reactions_config.emojis.clone(),
        reactions_config.timing.clone(),
    ));
    // 👀 already applied above; tell the controller so later transitions can
    // remove or move the anchor reaction without issuing a duplicate add.
    reactions.track_existing_queued().await;
    let _active_reactions_guard =
        ActiveReactionGuard::enter(active_reactions, session_key.clone(), reactions.clone());

    let result = target
        .stream_prompt_blocks(
            adapter,
            &session_key,
            content_blocks,
            thread_channel,
            reactions.clone(),
            other_bot_present,
        )
        .await;

    match &result {
        Ok(()) => reactions.set_done().await,
        Err(_) => reactions.set_error().await,
    }

    let hold_ms = if result.is_ok() {
        reactions_config.timing.done_hold_ms
    } else {
        reactions_config.timing.error_hold_ms
    };
    if reactions_config.remove_after_reply {
        let reactions = reactions;
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(hold_ms)).await;
            reactions.clear().await;
        });
    }

    if let Err(ref e) = result {
        let _ = adapter
            .send_message(thread_channel, &format!("⚠️ {e}"))
            .await;
    }

    let agent_dispatch_ms = dispatch_start.elapsed().as_millis();
    let span = info_span!(
        "dispatch",
        channel = %thread_channel.channel_id,
        adapter = adapter.platform(),
    );
    let _enter = span.enter();
    info!(
        thread_key         = %thread_key,
        events_per_dispatch = batch_size,
        packed_block_count  = packed_block_count,
        agent_dispatch_ms   = agent_dispatch_ms,
        tokens_per_event    = ?tokens_per_event,
        wait_ms             = ?wait_ms,
        senders             = ?senders,
        "batch dispatched",
    );
}

// ---------------------------------------------------------------------------
// Token estimation
// ---------------------------------------------------------------------------

/// Rough char-to-token ratio for English-ish text. Coarse on purpose — the goal
/// is a guard rail for `max_batch_tokens`, not an exact pre-flight.
const CHARS_PER_TOKEN_ESTIMATE: usize = 4;
/// Conservative per-image token budget. Larger than typical Claude image cost
/// so the cap trips before we hand the model an oversized batch.
const TOKENS_PER_IMAGE_ESTIMATE: usize = 512;

/// Rough token estimate for a buffered message (used for `max_batch_tokens` cap).
/// Intentionally coarse — the goal is a guard rail, not an exact pre-flight.
pub fn estimate_tokens(prompt: &str, extra_blocks: &[ContentBlock]) -> usize {
    let text_tokens = prompt.len() / CHARS_PER_TOKEN_ESTIMATE + 1;
    let block_tokens: usize = extra_blocks
        .iter()
        .map(|b| match b {
            ContentBlock::Text { text } => text.len() / CHARS_PER_TOKEN_ESTIMATE + 1,
            ContentBlock::Image { .. } => TOKENS_PER_IMAGE_ESTIMATE,
        })
        .sum();
    text_tokens + block_tokens
}

/// Keeps the messages of a thread in the order they were received while each
/// one is handled in its own task (I3). The receive loop calls [`Self::next`]
/// for every message before spawning its task; the task waits on the returned
/// [`ArrivalTurn`] before it submits, so it reaches the dispatcher after the
/// message received before it. Messages for other threads do not wait.
///
/// The dispatcher keeps the order from there: a message is not steered into a
/// turn while an earlier one of its session still waits for a turn
/// ([`QueuedMark`]), and one received before a reset of its thread does not
/// reach the session after it ([`BufferedMessage::reset_epoch`]).
#[derive(Default)]
pub struct ArrivalOrder {
    last: HashMap<String, tokio::sync::oneshot::Receiver<()>>,
}

impl ArrivalOrder {
    /// Takes the next place in `key`'s order.
    pub fn next(&mut self, key: String) -> ArrivalTurn {
        self.last.retain(|_, done| {
            matches!(
                done.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            )
        });
        let (done, done_rx) = tokio::sync::oneshot::channel();
        ArrivalTurn {
            previous: self.last.insert(key, done_rx),
            _done: done,
        }
    }
}

/// A message's place in its thread's order. Dropping it lets the next message
/// of the thread go on.
pub struct ArrivalTurn {
    previous: Option<tokio::sync::oneshot::Receiver<()>>,
    _done: tokio::sync::oneshot::Sender<()>,
}

impl ArrivalTurn {
    /// Waits until the message received before this one in the thread has
    /// been handled.
    pub async fn wait_for_previous(&mut self) {
        if let Some(previous) = self.previous.take() {
            let _ = previous.await;
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// On one worker the task spawned last runs first; the turns put the
    /// messages of a thread back in the order they were received, and a
    /// message of another thread does not wait for them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn arrival_order_keeps_each_thread_in_order() {
        let mut order = ArrivalOrder::default();
        let handled = Arc::new(Mutex::new(Vec::new()));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let mut release_rx = Some(release_rx);
        let mut tasks = tokio::task::JoinSet::new();
        for (thread, n) in [("a", 1), ("a", 2), ("b", 1), ("a", 3)] {
            let mut turn = order.next(thread.to_string());
            let handled = Arc::clone(&handled);
            let hold = if (thread, n) == ("a", 1) {
                release_rx.take()
            } else {
                None
            };
            tasks.spawn(async move {
                turn.wait_for_previous().await;
                if let Some(hold) = hold {
                    let _ = hold.await;
                }
                handled.lock().unwrap().push(format!("{thread}{n}"));
            });
        }
        while handled.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(*handled.lock().unwrap(), ["b1"]);
        release_tx.send(()).unwrap();
        while tasks.join_next().await.is_some() {}
        assert_eq!(*handled.lock().unwrap(), ["b1", "a1", "a2", "a3"]);
    }

    #[test]
    fn estimate_tokens_empty() {
        assert!(estimate_tokens("", &[]) >= 1);
    }

    #[test]
    fn estimate_tokens_text() {
        // 400 chars ≈ 100 tokens
        let s = "a".repeat(400);
        assert_eq!(estimate_tokens(&s, &[]), 101);
    }

    #[test]
    fn estimate_tokens_image_block() {
        let blocks = vec![ContentBlock::Image {
            media_type: "image/png".into(),
            data: "base64data".into(),
        }];
        assert_eq!(estimate_tokens("", &blocks), 1 + 512);
    }

    #[test]
    fn pack_arrival_event_single() {
        let blocks =
            AdapterRouter::pack_arrival_event(r#"{"schema":"openab.sender.v1"}"#, "hello", vec![]);
        // sender_context delimiter + prompt = 2 blocks
        assert_eq!(blocks.len(), 2);
        if let ContentBlock::Text { text } = &blocks[0] {
            assert!(text.contains("<sender_context>"));
            assert!(text.contains("</sender_context>"));
            assert!(
                text.ends_with("</sender_context>\n\n"),
                "delimiter should preserve a visible blank line before following text"
            );
            // Header is delimiter only — prompt lives in its own block.
            assert!(!text.contains("hello"));
        } else {
            panic!("expected Text delimiter block");
        }
        if let ContentBlock::Text { text } = &blocks[1] {
            assert_eq!(text, "hello");
        } else {
            panic!("expected Text prompt block");
        }

        let flattened = blocks
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>();
        assert!(
            flattened.contains("</sender_context>\n\nhello"),
            "flattened text must not glue sender_context and prompt together"
        );
    }

    #[test]
    fn pack_arrival_event_with_extra_blocks() {
        let extra = vec![
            ContentBlock::Text {
                text: "[Voice transcript]: hi".into(),
            },
            ContentBlock::Image {
                media_type: "image/png".into(),
                data: "abc".into(),
            },
        ];
        let blocks = AdapterRouter::pack_arrival_event("{}", "prompt", extra);
        // delimiter + transcript + prompt + image = 4 blocks
        assert_eq!(blocks.len(), 4);
        assert!(
            matches!(&blocks[0], ContentBlock::Text { text } if text.contains("<sender_context>"))
        );
        assert!(
            matches!(&blocks[1], ContentBlock::Text { text } if text.contains("Voice transcript"))
        );
        assert!(matches!(&blocks[2], ContentBlock::Text { text } if text == "prompt"));
        assert!(matches!(&blocks[3], ContentBlock::Image { .. }));
    }

    #[test]
    fn pack_arrival_event_batch_n2() {
        // Two arrival events concatenated → 2 (header + prompt) pairs = 4 blocks.
        let mut all: Vec<ContentBlock> = Vec::new();
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"ts":"T1"}"#,
            "msg1",
            vec![],
        ));
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"ts":"T2"}"#,
            "msg2",
            vec![],
        ));
        assert_eq!(all.len(), 4);
        if let ContentBlock::Text { text } = &all[0] {
            assert!(text.contains(r#""ts":"T1""#));
            assert!(!text.contains("msg1"));
        }
        if let ContentBlock::Text { text } = &all[1] {
            assert_eq!(text, "msg1");
        }
        if let ContentBlock::Text { text } = &all[2] {
            assert!(text.contains(r#""ts":"T2""#));
            assert!(!text.contains("msg2"));
        }
        if let ContentBlock::Text { text } = &all[3] {
            assert_eq!(text, "msg2");
        }
    }

    // ADR §3.6 Scenario B — text in one message, image in the next, same author.
    // Broker preserves structural truth: image stays in M2 alone, both messages
    // carry the same sender_id so the agent can semantically link them.
    #[test]
    fn pack_arrival_event_scenario_b_image_in_separate_message() {
        let mut all: Vec<ContentBlock> = Vec::new();
        // M1 (alice): "see this image"
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T1"}"#,
            "see this image",
            vec![],
        ));
        // M2 (alice): image, no text
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T2"}"#,
            "",
            vec![ContentBlock::Image {
                media_type: "image/png".into(),
                data: "imgB".into(),
            }],
        ));
        // header(M1) + prompt(M1) + header(M2) + image(M2) = 4 blocks
        // (M2 has empty prompt, so its prompt block is omitted)
        assert_eq!(all.len(), 4);
        if let ContentBlock::Text { text } = &all[0] {
            assert!(text.contains(r#""sender_id":"A""#));
            assert!(text.contains(r#""ts":"T1""#));
        } else {
            panic!("expected Text delimiter for M1");
        }
        if let ContentBlock::Text { text } = &all[1] {
            assert_eq!(text, "see this image");
        } else {
            panic!("expected Text prompt for M1");
        }
        if let ContentBlock::Text { text } = &all[2] {
            assert!(text.contains(r#""ts":"T2""#));
        } else {
            panic!("expected Text delimiter for M2");
        }
        // M2's image follows immediately after its delimiter (no prompt block).
        assert!(matches!(&all[3], ContentBlock::Image { .. }));
    }

    // ADR §3.6 Scenario C — fragmented multi-author batch.
    // Repeated sender_id is preserved across non-adjacent messages; bob's interjection
    // is kept as-is (no silent drop, no temporal reorder).
    #[test]
    fn pack_arrival_event_scenario_c_multi_author_interleaved() {
        let mut all: Vec<ContentBlock> = Vec::new();
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T1"}"#,
            "see this image",
            vec![],
        ));
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"B","ts":"T2"}"#,
            "what?",
            vec![],
        ));
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T3"}"#,
            "",
            vec![ContentBlock::Image {
                media_type: "image/png".into(),
                data: "imgC".into(),
            }],
        ));
        // M1: header + prompt = 2 blocks
        // M2: header + prompt = 2 blocks
        // M3: header + image = 2 blocks (empty prompt → no prompt block)
        // total = 6
        assert_eq!(all.len(), 6);
        let h1 = match &all[0] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected Text delimiter for M1"),
        };
        let p1 = match &all[1] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected Text prompt for M1"),
        };
        let h2 = match &all[2] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected Text delimiter for M2"),
        };
        let p2 = match &all[3] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected Text prompt for M2"),
        };
        let h3 = match &all[4] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected Text delimiter for M3"),
        };
        assert!(h1.contains(r#""sender_id":"A""#) && h1.contains(r#""ts":"T1""#));
        assert_eq!(p1, "see this image");
        assert!(h2.contains(r#""sender_id":"B""#) && h2.contains(r#""ts":"T2""#));
        assert_eq!(p2, "what?");
        assert!(h3.contains(r#""sender_id":"A""#) && h3.contains(r#""ts":"T3""#));
        // M3's image attached to M3 only.
        assert!(matches!(&all[5], ContentBlock::Image { .. }));
    }

    // ADR §3.6 Scenario D — voice-only message in a batch.
    // Within each arrival, transcript Text blocks precede the prompt block so the
    // agent sees voice content before any typed text. The sender_context delimiter
    // still opens each arrival.
    #[test]
    fn pack_arrival_event_scenario_d_voice_only() {
        let mut all: Vec<ContentBlock> = Vec::new();
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T1"}"#,
            "look at this",
            vec![ContentBlock::Image {
                media_type: "image/png".into(),
                data: "scr".into(),
            }],
        ));
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"A","ts":"T2"}"#,
            "",
            vec![ContentBlock::Text {
                text: "[Voice message transcript]: hey can we sync about the deploy".into(),
            }],
        ));
        all.extend(AdapterRouter::pack_arrival_event(
            r#"{"sender_id":"B","ts":"T3"}"#,
            "what?",
            vec![],
        ));
        // M1: header + prompt + image = 3
        // M2: header + transcript = 2 (empty prompt → no prompt block)
        // M3: header + prompt = 2
        // total = 7
        assert_eq!(all.len(), 7);
        if let ContentBlock::Text { text } = &all[0] {
            assert!(text.contains(r#""ts":"T1""#));
            assert!(!text.contains("look at this"));
        }
        if let ContentBlock::Text { text } = &all[1] {
            assert_eq!(text, "look at this");
        }
        assert!(matches!(&all[2], ContentBlock::Image { .. }));
        if let ContentBlock::Text { text } = &all[3] {
            assert!(text.contains(r#""ts":"T2""#));
        }
        // Transcript precedes prompt (and prompt is omitted here because empty).
        if let ContentBlock::Text { text } = &all[4] {
            assert!(text.contains("Voice message transcript"));
            assert!(text.contains("sync about the deploy"));
        } else {
            panic!("expected transcript Text block after M2 delimiter");
        }
        if let ContentBlock::Text { text } = &all[5] {
            assert!(text.contains(r#""sender_id":"B""#));
        }
        if let ContentBlock::Text { text } = &all[6] {
            assert_eq!(text, "what?");
        }
    }

    // Token-cap math: a single message that already exceeds max_batch_tokens still
    // dispatches alone (the consumer_loop logic admits the first message before
    // checking the cap). Verifies estimate_tokens scales with input length.
    #[test]
    fn estimate_tokens_oversized_single_message() {
        // ~24k token text (96000 chars / 4 chars-per-token).
        let big = "x".repeat(96_000);
        let est = estimate_tokens(&big, &[]);
        assert!(est > 24_000, "expected >24k tokens, got {est}");
    }

    // Cumulative token math: two messages whose sum exceeds max_batch_tokens.
    // The consumer_loop reads first, then peeks at the next; if cumulative tokens
    // > cap, the second is held over to the next batch (FIFO preserved).
    #[test]
    fn estimate_tokens_cumulative_exceeds_cap() {
        let max_tokens = 24_000_usize;
        let m1 = estimate_tokens(&"a".repeat(80_000), &[]);
        let m2 = estimate_tokens(&"b".repeat(50_000), &[]);
        assert!(m1 < max_tokens);
        assert!(m1 + m2 > max_tokens, "{m1} + {m2} should exceed cap");
    }

    // ADR §2.5 race-safe eviction. The full SendError path requires a real
    // AdapterRouter (concrete struct, not a trait — no easy mock seam), so we
    // unit-test the eviction predicate in isolation. End-to-end consumer-death
    // recovery is exercised by the manual staging smoke documented in the ADR.
    fn dummy_handle(generation: u64) -> ThreadHandle {
        let (tx, _rx) = tokio::sync::mpsc::channel::<BufferedMessage>(1);
        let consumer = tokio::spawn(async {});
        ThreadHandle {
            tx,
            consumer,
            generation,
            channel_id: "C".into(),
            adapter_kind: "discord".into(),
        }
    }

    #[tokio::test]
    async fn try_evict_locked_removes_when_generation_matches() {
        let mut map: HashMap<String, ThreadHandle> = HashMap::new();
        map.insert("t".into(), dummy_handle(7));
        assert!(Dispatcher::try_evict_locked(&mut map, "t", 7));
        assert!(map.is_empty());
    }

    // The bug §2.5 prevents: a stale producer (my_gen=7) observing SendError
    // must not remove a freshly inserted handle (gen=8) created by another
    // submit between the failed send and the eviction attempt.
    #[tokio::test]
    async fn try_evict_locked_keeps_when_generation_differs() {
        let mut map: HashMap<String, ThreadHandle> = HashMap::new();
        map.insert("t".into(), dummy_handle(8));
        assert!(!Dispatcher::try_evict_locked(&mut map, "t", 7));
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("t").unwrap().generation, 8);
    }

    #[tokio::test]
    async fn try_evict_locked_returns_false_when_absent() {
        let mut map: HashMap<String, ThreadHandle> = HashMap::new();
        assert!(!Dispatcher::try_evict_locked(&mut map, "missing", 0));
    }

    // BatchGrouping → thread_key shape.
    fn make_dispatcher(grouping: BatchGrouping) -> Dispatcher {
        // The router is wrapped in Arc but never used by `key()` itself; we use
        // a dummy AdapterRouter built via the same path main.rs would use.
        // For a pure-keying test we'd ideally not need it, but the constructor demands one.
        // Construct a minimal router via the public test helpers in adapter.rs if available;
        // otherwise we fall back to building one with a dummy SessionPool.
        use crate::acp::SessionPool;
        let agent_cfg = crate::config::AgentConfig {
            command: "/bin/true".into(),
            args: vec![],
            working_dir: "/tmp".into(),
            env: std::collections::HashMap::new(),
            inherit_env: vec![],
            codex_message_phases: false,
        };
        let pool = Arc::new(SessionPool::new(agent_cfg, 1));
        let router = Arc::new(AdapterRouter::new(
            pool,
            crate::config::ReactionsConfig::default(),
            crate::config::LiveStatusConfig::default(),
            crate::markdown::TableMode::Off,
            crate::config::default_liveness_check_secs(),
            crate::config::AttachmentsConfig::default(),
            "/tmp".into(),
        ));
        Dispatcher::with_idle_timeout(router, 10, 24_000, grouping, DEFAULT_CONSUMER_IDLE_TIMEOUT)
    }

    #[tokio::test]
    async fn key_per_thread_ignores_sender() {
        let d = make_dispatcher(BatchGrouping::Thread);
        assert_eq!(d.key("discord", "T1", "userA"), "discord:T1");
        assert_eq!(d.key("discord", "T1", "userB"), "discord:T1");
    }

    #[tokio::test]
    async fn key_per_lane_includes_sender() {
        let d = make_dispatcher(BatchGrouping::Lane);
        assert_eq!(d.key("discord", "T1", "userA"), "discord:T1:userA");
        assert_eq!(d.key("discord", "T1", "userB"), "discord:T1:userB");
        // Different threads remain distinct.
        assert_eq!(d.key("slack", "T2", "userA"), "slack:T2:userA");
    }

    fn insert_dummy_handle(d: &Dispatcher, key: &str) {
        let (tx, _rx) = tokio::sync::mpsc::channel::<BufferedMessage>(10);
        let consumer = tokio::spawn(async {});
        let handle = ThreadHandle {
            tx,
            consumer,
            generation: 0,
            channel_id: "c".into(),
            adapter_kind: "discord".into(),
        };
        d.per_thread.lock().unwrap().insert(key.to_string(), handle);
    }

    #[tokio::test]
    async fn cancel_buffered_thread_drops_per_thread_key() {
        let d = make_dispatcher(BatchGrouping::Thread);
        insert_dummy_handle(&d, "discord:T1");
        insert_dummy_handle(&d, "discord:T2"); // different thread, must survive
        assert_eq!(d.cancel_buffered_thread("discord", "T1"), 0); // no buffered msgs
        let map = d.per_thread.lock().unwrap();
        assert!(!map.contains_key("discord:T1"));
        assert!(map.contains_key("discord:T2"));
    }

    #[tokio::test]
    async fn cancel_buffered_thread_drops_all_lanes() {
        let d = make_dispatcher(BatchGrouping::Lane);
        insert_dummy_handle(&d, "discord:T1:userA");
        insert_dummy_handle(&d, "discord:T1:userB");
        insert_dummy_handle(&d, "discord:T2:userA"); // different thread
        insert_dummy_handle(&d, "slack:T1:userA"); // different platform
        d.cancel_buffered_thread("discord", "T1");
        let map = d.per_thread.lock().unwrap();
        assert!(!map.contains_key("discord:T1:userA"));
        assert!(!map.contains_key("discord:T1:userB"));
        assert!(map.contains_key("discord:T2:userA"));
        assert!(map.contains_key("slack:T1:userA"));
    }

    #[tokio::test]
    async fn cancel_buffered_thread_does_not_match_thread_id_prefix() {
        // T1 must not match T10 / T11 (substring trap).
        let d = make_dispatcher(BatchGrouping::Lane);
        insert_dummy_handle(&d, "discord:T1:userA");
        insert_dummy_handle(&d, "discord:T10:userA");
        d.cancel_buffered_thread("discord", "T1");
        let map = d.per_thread.lock().unwrap();
        assert!(!map.contains_key("discord:T1:userA"));
        assert!(map.contains_key("discord:T10:userA"));
    }

    // Long-running consumer that parks until aborted — used by sweep_stale /
    // shutdown tests to exercise the "still alive" path.
    fn alive_consumer_handle() -> ThreadHandle {
        let (tx, _rx) = tokio::sync::mpsc::channel::<BufferedMessage>(10);
        let consumer = tokio::spawn(async {
            std::future::pending::<()>().await;
        });
        ThreadHandle {
            tx,
            consumer,
            generation: 0,
            channel_id: "c".into(),
            adapter_kind: "discord".into(),
        }
    }

    #[tokio::test]
    async fn sweep_stale_removes_finished_consumers() {
        let d = make_dispatcher(BatchGrouping::Thread);
        insert_dummy_handle(&d, "discord:T1");
        insert_dummy_handle(&d, "discord:T2");
        // Yield so the empty-body spawned tasks actually run to completion
        // before is_finished() is checked.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let swept = d.sweep_stale();
        assert_eq!(swept, 2);
        assert!(d.per_thread.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sweep_stale_keeps_running_consumers() {
        let d = make_dispatcher(BatchGrouping::Thread);
        let abort = {
            let h = alive_consumer_handle();
            let a = h.consumer.abort_handle();
            d.per_thread.lock().unwrap().insert("alive".into(), h);
            a
        };
        let swept = d.sweep_stale();
        assert_eq!(swept, 0);
        assert!(d.per_thread.lock().unwrap().contains_key("alive"));
        // Cleanup so the parked task doesn't linger across tests.
        abort.abort();
    }

    #[tokio::test]
    async fn shutdown_clears_all_handles() {
        let d = make_dispatcher(BatchGrouping::Thread);
        insert_dummy_handle(&d, "k1");
        insert_dummy_handle(&d, "k2");
        insert_dummy_handle(&d, "k3");
        d.shutdown();
        assert!(d.per_thread.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn shutdown_aborts_running_consumers() {
        let d = make_dispatcher(BatchGrouping::Thread);
        let abort = {
            let h = alive_consumer_handle();
            let a = h.consumer.abort_handle();
            d.per_thread.lock().unwrap().insert("k".into(), h);
            a
        };
        d.shutdown();
        // Give the runtime a tick to process abort + map drop.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(abort.is_finished());
    }

    // -----------------------------------------------------------------------
    // consumer_loop / dispatch_batch integration tests (NIT 2)
    //
    // These drive `consumer_loop` directly with a pre-populated mpsc, using
    // `MockDispatchTarget` to record the calls that would otherwise hit a
    // real `AdapterRouter` (and through it, ACP CLI subprocesses). This
    // gives deterministic coverage of the orchestration paths the existing
    // unit tests don't reach: greedy drain, token-cap overflow, idle timeout.
    // -----------------------------------------------------------------------

    /// One recorded `stream_prompt_blocks` invocation.
    #[derive(Clone)]
    struct RecordedDispatch {
        block_count: usize,
        other_bot_present: bool,
    }

    /// Mock `DispatchTarget` — records calls; never touches a real session pool.
    struct MockDispatchTarget {
        reactions: ReactionsConfig,
        calls: Mutex<Vec<RecordedDispatch>>,
        /// Block counts of recorded `steer_prompt_blocks` invocations.
        steers: Mutex<Vec<usize>>,
        /// If set, `ensure_session` returns this error once.
        ensure_err: Mutex<Option<String>>,
        /// If set, `stream_prompt_blocks` returns this error once.
        stream_err: Mutex<Option<String>>,
        /// If set, `steer_prompt_blocks` returns this error once.
        steer_err: Mutex<Option<String>>,
    }

    impl MockDispatchTarget {
        fn new() -> Self {
            Self {
                reactions: ReactionsConfig::default(),
                calls: Mutex::new(Vec::new()),
                steers: Mutex::new(Vec::new()),
                ensure_err: Mutex::new(None),
                stream_err: Mutex::new(None),
                steer_err: Mutex::new(None),
            }
        }

        fn calls(&self) -> Vec<RecordedDispatch> {
            self.calls.lock().unwrap().clone()
        }

        fn steers(&self) -> Vec<usize> {
            self.steers.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DispatchTarget for MockDispatchTarget {
        fn reactions_config(&self) -> &ReactionsConfig {
            &self.reactions
        }

        async fn ensure_session(&self, _session_key: &str) -> Result<()> {
            if let Some(msg) = self.ensure_err.lock().unwrap().take() {
                return Err(anyhow::anyhow!(msg));
            }
            Ok(())
        }

        async fn stream_prompt_blocks(
            &self,
            _adapter: &Arc<dyn ChatAdapter>,
            _session_key: &str,
            content_blocks: Vec<ContentBlock>,
            _thread_channel: &ChannelRef,
            _reactions: Arc<StatusReactionController>,
            other_bot_present: bool,
        ) -> Result<()> {
            self.calls.lock().unwrap().push(RecordedDispatch {
                block_count: content_blocks.len(),
                other_bot_present,
            });
            if let Some(msg) = self.stream_err.lock().unwrap().take() {
                return Err(anyhow::anyhow!(msg));
            }
            Ok(())
        }

        async fn steer_prompt_blocks(
            &self,
            _session_key: &str,
            content_blocks: Vec<ContentBlock>,
        ) -> Result<()> {
            self.steers.lock().unwrap().push(content_blocks.len());
            if let Some(msg) = self.steer_err.lock().unwrap().take() {
                return Err(anyhow::anyhow!(msg));
            }
            Ok(())
        }
    }

    /// Mock `ChatAdapter` — every method is a no-op success. The dispatch loop
    /// invokes `add_reaction` (queued 👀), `platform`, and on the error path
    /// `send_message`; nothing else needs real behavior here.
    struct MockChatAdapter;

    #[async_trait]
    impl ChatAdapter for MockChatAdapter {
        fn platform(&self) -> &'static str {
            "mock"
        }
        fn message_limit(&self) -> usize {
            2000
        }

        async fn send_message(&self, channel: &ChannelRef, _content: &str) -> Result<MessageRef> {
            Ok(MessageRef {
                channel: channel.clone(),
                message_id: "mock-msg".into(),
            })
        }

        async fn create_thread(
            &self,
            channel: &ChannelRef,
            _trigger_msg: &MessageRef,
            _title: &str,
        ) -> Result<ChannelRef> {
            Ok(channel.clone())
        }

        async fn add_reaction(&self, _msg: &MessageRef, _emoji: &str) -> Result<()> {
            Ok(())
        }
        async fn remove_reaction(&self, _msg: &MessageRef, _emoji: &str) -> Result<()> {
            Ok(())
        }
        fn use_streaming(&self, _other_bot_present: bool) -> bool {
            false
        }
    }

    fn make_channel(thread: &str) -> ChannelRef {
        ChannelRef {
            platform: "mock".into(),
            channel_id: thread.into(),
            thread_id: Some(thread.into()),
            parent_id: None,
            origin_event_id: None,
        }
    }

    fn make_msg(prompt: &str, tokens: usize) -> BufferedMessage {
        BufferedMessage {
            sender_json: r#"{"schema":"openab.sender.v1","sender_id":"u","sender_name":"u"}"#
                .into(),
            sender_name: "u".into(),
            prompt: prompt.into(),
            extra_blocks: vec![],
            trigger_msg: MessageRef {
                channel: make_channel("T"),
                message_id: format!("m-{prompt}"),
            },
            arrived_at: Instant::now(),
            estimated_tokens: tokens,
            other_bot_present: false,
            spool_id: None,
            queued: None,
            reset_epoch: None,
        }
    }

    /// Persist a spool entry mirroring `msg` and return its id, so a
    /// `BufferedMessage` and its durable entry share a `spool_id`.
    fn persist_msg(spool: &QueueSpool, msg: &BufferedMessage) -> u64 {
        spool.append(PersistedMessage {
            id: 0,
            thread_key: "mock:T".to_string(),
            thread_channel: make_channel("T"),
            adapter_kind: "mock".to_string(),
            sender_json: msg.sender_json.clone(),
            sender_name: msg.sender_name.clone(),
            prompt: msg.prompt.clone(),
            extra_blocks: msg.extra_blocks.clone(),
            trigger_msg: msg.trigger_msg.clone(),
            estimated_tokens: msg.estimated_tokens,
            other_bot_present: msg.other_bot_present,
            enqueued_at_ms: now_ms(),
        })
    }

    fn spool_temp_path(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!("openab-dispatch-{tag}-{nanos}.json"))
    }

    /// Pre-load `msgs` into a fresh mpsc, drop the sender, and run
    /// `consumer_loop` to completion. Returns the recorded dispatches.
    async fn run_consumer_with_messages(
        msgs: Vec<BufferedMessage>,
        max_batch: usize,
        max_tokens: usize,
    ) -> Vec<RecordedDispatch> {
        let mock = Arc::new(MockDispatchTarget::new());
        let target: Arc<dyn DispatchTarget> = mock.clone();
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(msgs.len().max(1));
        for m in msgs {
            tx.send(m).await.unwrap();
        }
        drop(tx);

        consumer_loop(
            "mock:T".into(),
            make_channel("T"),
            rx,
            target,
            adapter,
            max_batch,
            max_tokens,
            Duration::from_secs(60),
            Arc::new(Mutex::new(InFlightCounts::new())),
            Arc::new(Mutex::new(ActiveReactions::new())),
            None,
            Arc::new(Mutex::new(ThreadHandles::new())),
            0,
        )
        .await;

        mock.calls()
    }

    #[tokio::test]
    async fn consumer_dispatches_single_message_as_one_batch() {
        let calls = run_consumer_with_messages(vec![make_msg("hi", 10)], 10, 24_000).await;
        assert_eq!(calls.len(), 1);
        // pack_arrival_event with no extra_blocks → delimiter + prompt = 2 blocks.
        assert_eq!(calls[0].block_count, 2);
        assert!(!calls[0].other_bot_present);
    }

    #[tokio::test]
    async fn consumer_greedy_drain_combines_queued_messages_into_one_batch() {
        // 3 messages already in the queue when the consumer wakes → greedy
        // drain pulls all 3, packs them into one batch, dispatches once.
        let calls = run_consumer_with_messages(
            vec![make_msg("a", 50), make_msg("b", 50), make_msg("c", 50)],
            10,
            24_000,
        )
        .await;
        assert_eq!(calls.len(), 1, "expected a single batched dispatch");
        // 3 arrivals × (delimiter + prompt) = 6 blocks.
        assert_eq!(calls[0].block_count, 6);
    }

    #[tokio::test]
    async fn consumer_token_cap_splits_batch_preserving_fifo() {
        // max_tokens=100, two 80-token messages → cumulative 160 > 100, so
        // msg2 becomes `pending` and is dispatched in the next batch.
        let calls =
            run_consumer_with_messages(vec![make_msg("a", 80), make_msg("b", 80)], 10, 100).await;
        assert_eq!(calls.len(), 2, "token cap should split into two batches");
        // Each batch holds one arrival → delimiter + prompt = 2 blocks.
        assert_eq!(calls[0].block_count, 2);
        assert_eq!(calls[1].block_count, 2);
    }

    #[tokio::test]
    async fn token_capped_pending_survives_on_the_spool_until_dispatched() {
        // A message the token cap carries to the next batch must NOT be acked off
        // the spool while pending: a restart before it is dispatched has to
        // replay it (MISAMI blocker on #15).
        let path = spool_temp_path("pending");
        let spool = Arc::new(QueueSpool::open_at(path.clone()));

        // Two 80-token messages, cap 100 → the second is token-capped to pending.
        let mut m1 = make_msg("a", 80);
        m1.spool_id = Some(persist_msg(&spool, &m1));
        let mut m2 = make_msg("b", 80);
        m2.spool_id = Some(persist_msg(&spool, &m2));
        assert_eq!(spool.len(), 2);

        let (tx, mut rx) = tokio::sync::mpsc::channel::<BufferedMessage>(4);
        tx.send(m2).await.unwrap();
        drop(tx);

        let spool_opt = Some(spool.clone());
        let (batch, pending) = drain_batch(m1, &mut rx, &spool_opt, 10, 100);

        assert_eq!(
            batch.len(),
            1,
            "token cap keeps the second message out of the batch"
        );
        assert!(
            pending.is_some(),
            "the second message is carried over as pending"
        );

        // m1 dispatched → acked off the spool; m2 pending → still persisted.
        let survivors: Vec<String> = spool.entries().iter().map(|p| p.prompt.clone()).collect();
        assert_eq!(
            survivors,
            vec!["b".to_string()],
            "pending message must survive on the spool"
        );

        // Restart: reopen the same file; the pending message replays.
        drop(pending);
        drop(spool_opt);
        drop(spool);
        let reopened = QueueSpool::open_at(path.clone());
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.entries()[0].prompt, "b");

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn token_capped_message_is_acked_after_it_is_finally_dispatched() {
        // Moving the ack out of the cap path must not leak: once the pending
        // message becomes the first of the next batch it is acked, so a clean run
        // leaves nothing to replay.
        let path = spool_temp_path("acked");
        let spool = Arc::new(QueueSpool::open_at(path.clone()));
        let mut m1 = make_msg("a", 80);
        m1.spool_id = Some(persist_msg(&spool, &m1));
        let mut m2 = make_msg("b", 80);
        m2.spool_id = Some(persist_msg(&spool, &m2));
        assert_eq!(spool.len(), 2);

        let mock = Arc::new(MockDispatchTarget::new());
        let target: Arc<dyn DispatchTarget> = mock.clone();
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(4);
        tx.send(m1).await.unwrap();
        tx.send(m2).await.unwrap();
        drop(tx);

        consumer_loop(
            "mock:T".into(),
            make_channel("T"),
            rx,
            target,
            adapter,
            10,
            100,
            Duration::from_secs(60),
            Arc::new(Mutex::new(InFlightCounts::new())),
            Arc::new(Mutex::new(ActiveReactions::new())),
            Some(spool.clone()),
            Arc::new(Mutex::new(ThreadHandles::new())),
            0,
        )
        .await;

        assert_eq!(mock.calls().len(), 2, "token cap split into two batches");
        assert_eq!(
            spool.len(),
            0,
            "nothing should remain to replay after a clean run"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn consumer_exits_after_idle_timeout_with_no_messages() {
        // No messages ever arrive; consumer should exit once `idle_timeout`
        // elapses. Keep `tx` alive so the exit path is the timeout, not the
        // "all senders dropped" branch.
        let mock = Arc::new(MockDispatchTarget::new());
        let target: Arc<dyn DispatchTarget> = mock.clone();
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(1);
        let consumer = tokio::spawn(consumer_loop(
            "mock:T".into(),
            make_channel("T"),
            rx,
            target,
            adapter,
            10,
            24_000,
            Duration::from_millis(50),
            Arc::new(Mutex::new(InFlightCounts::new())),
            Arc::new(Mutex::new(ActiveReactions::new())),
            None,
            Arc::new(Mutex::new(ThreadHandles::new())),
            0,
        ));
        // Wait enough for the timeout branch + a tick for the task to finish.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            consumer.is_finished(),
            "consumer should exit after idle timeout"
        );
        // No dispatches should have been recorded.
        assert!(mock.calls().is_empty());
        drop(tx);
    }

    #[tokio::test]
    async fn submit_evicts_dead_handle_and_retries_with_fresh_consumer() {
        // §2.5: if `tx.send()` returns `SendError` (consumer's rx dropped
        // mid-flight), `submit` evicts the stale entry under lock and spawns
        // a fresh consumer. Manufacture this state by inserting a handle
        // whose consumer is still parked but whose rx has been dropped.
        let mock = Arc::new(MockDispatchTarget::new());
        let target: Arc<dyn DispatchTarget> = mock.clone();
        let d = Dispatcher::with_idle_timeout(
            target,
            10,
            24_000,
            BatchGrouping::Thread,
            DEFAULT_CONSUMER_IDLE_TIMEOUT,
        );
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);

        let key = "mock:T".to_string();
        let parked = {
            let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(10);
            drop(rx); // closes the channel → next tx.send() yields SendError
            let consumer = tokio::spawn(std::future::pending::<()>());
            let abort = consumer.abort_handle();
            let handle = ThreadHandle {
                tx,
                consumer,
                generation: 999,
                channel_id: "T".into(),
                adapter_kind: "mock".into(),
            };
            d.per_thread.lock().unwrap().insert(key.clone(), handle);
            abort
        };

        d.submit(key, make_channel("T"), adapter, make_msg("hello", 10))
            .await
            .expect("retry should spawn a fresh consumer");
        // Give the freshly spawned consumer time to drain + dispatch.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let calls = mock.calls();
        assert_eq!(
            calls.len(),
            1,
            "fresh consumer should have dispatched the retry"
        );
        // pack_arrival_event with no extra_blocks → delimiter + prompt = 2 blocks.
        assert_eq!(calls[0].block_count, 2);

        parked.abort();
    }

    // -----------------------------------------------------------------------
    // Immediate-steer mode
    // -----------------------------------------------------------------------

    fn steer_dispatcher(mock: Arc<MockDispatchTarget>, enabled: bool) -> Dispatcher {
        let target: Arc<dyn DispatchTarget> = mock;
        Dispatcher::with_idle_timeout(
            target,
            10,
            24_000,
            BatchGrouping::Thread,
            DEFAULT_CONSUMER_IDLE_TIMEOUT,
        )
        .with_immediate_steer(enabled)
    }

    // When immediate-steer is ON and a turn is in flight for the thread's session,
    // submit forwards the message as a steer prompt (no buffering, no new turn).
    #[tokio::test]
    async fn submit_steers_when_in_flight_and_enabled() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);

        // Manufacture the in-flight state for the session key the channel maps to.
        let session_key = Dispatcher::session_key(&make_channel("T"));
        d.in_flight.lock().unwrap().insert(session_key, 1);

        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("steer me", 10),
        )
        .await
        .expect("submit should succeed via steer path");

        // Steer recorded; no batched dispatch (no consumer spawned).
        let steers = mock.steers();
        assert_eq!(steers.len(), 1, "expected one steer prompt");
        // delimiter + prompt = 2 blocks.
        assert_eq!(steers[0], 2);
        assert!(
            mock.calls().is_empty(),
            "steer must not start a batched turn"
        );
    }

    // When immediate-steer is OFF, an in-flight session still buffers (I2 preserved).
    #[tokio::test]
    async fn submit_buffers_when_in_flight_but_steer_disabled() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), false);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);

        // Even if a session were marked in-flight, the disabled flag means submit
        // never consults it and follows the buffered path (spawns a consumer).
        let session_key = Dispatcher::session_key(&make_channel("T"));
        d.in_flight.lock().unwrap().insert(session_key, 1);

        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("buffer me", 10),
        )
        .await
        .expect("submit should buffer");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            mock.steers().is_empty(),
            "steer must not fire when disabled"
        );
        assert_eq!(mock.calls().len(), 1, "message should dispatch as a turn");
    }

    // When immediate-steer is ON but no turn is in flight, submit takes the normal
    // buffered path (the first message after idle still starts a turn — I1).
    #[tokio::test]
    async fn submit_buffers_when_enabled_but_idle() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);

        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("first", 10),
        )
        .await
        .expect("submit should buffer");
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(mock.steers().is_empty(), "no steer when not in flight");
        assert_eq!(mock.calls().len(), 1, "idle message starts a turn");
    }

    // Steer write failure falls back to the buffered path so the message survives.
    #[tokio::test]
    async fn submit_falls_back_to_buffer_when_steer_errors() {
        let mock = Arc::new(MockDispatchTarget::new());
        *mock.steer_err.lock().unwrap() = Some("stdin closed".into());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);

        let session_key = Dispatcher::session_key(&make_channel("T"));
        d.in_flight.lock().unwrap().insert(session_key, 1);

        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("steer or buffer", 10),
        )
        .await
        .expect("submit should fall back to buffer on steer error");
        tokio::time::sleep(Duration::from_millis(50)).await;

        // One steer attempt was made, then the message was buffered + dispatched.
        assert_eq!(mock.steers().len(), 1, "one failed steer attempt");
        assert_eq!(mock.calls().len(), 1, "fallback buffered dispatch");
    }

    // The InFlightGuard set/clear contract: consumer_loop marks the session
    // in-flight during dispatch and clears it after, so steer detection works
    // end-to-end without a manually seeded flag.
    #[tokio::test]
    async fn in_flight_guard_clears_after_dispatch() {
        let set: Arc<Mutex<InFlightCounts>> = Arc::new(Mutex::new(InFlightCounts::new()));
        {
            let _g = InFlightGuard::enter(&set, "mock:T".into());
            assert_eq!(set.lock().unwrap().get("mock:T"), Some(&1));
        }
        assert!(
            set.lock().unwrap().is_empty(),
            "guard drop must clear the flag"
        );
    }

    // A message still waiting for a turn goes first (I3): while one does, a
    // later message for the session is buffered behind it instead of being
    // steered into the running turn. Once none waits, steering resumes.
    #[tokio::test]
    async fn submit_buffers_behind_a_message_still_waiting_for_a_turn() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let session_key = Dispatcher::session_key(&make_channel("T"));
        d.in_flight.lock().unwrap().insert(session_key.clone(), 1);
        let waiting = QueuedMark::enter(&d.queued, session_key.clone());

        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter.clone(),
            make_msg("later", 10),
        )
        .await
        .expect("submit should buffer");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(mock.steers().is_empty(), "the later message overtook");
        assert_eq!(mock.calls().len(), 1, "the later message waits for a turn");

        drop(waiting);
        assert!(d.queued.lock().unwrap().is_empty());
        d.in_flight.lock().unwrap().insert(session_key, 1);
        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("steer me", 10),
        )
        .await
        .expect("submit should steer");
        assert_eq!(mock.steers().len(), 1, "nothing waits, so it steers");
    }

    // Messages a reset cancels stop counting as waiting, so steering resumes
    // for the session after the reset.
    #[tokio::test]
    async fn cancelled_messages_stop_holding_back_steers() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let session_key = Dispatcher::session_key(&make_channel("T"));
        let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(4);
        let mut buffered = make_msg("buffered", 10);
        buffered.queued = Some(QueuedMark::enter(&d.queued, session_key.clone()));
        tx.send(buffered).await.unwrap();
        let consumer = tokio::spawn(async move {
            let _rx = rx;
            std::future::pending::<()>().await;
        });
        d.per_thread.lock().unwrap().insert(
            "mock:T".into(),
            ThreadHandle {
                tx,
                consumer,
                generation: 0,
                channel_id: "T".into(),
                adapter_kind: "mock".into(),
            },
        );

        assert_eq!(d.cancel_buffered_thread("mock", "T"), 1);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !d.queued.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "the cancelled message still counts"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        d.in_flight.lock().unwrap().insert(session_key, 1);
        d.submit(
            "mock:T".into(),
            make_channel("T"),
            adapter,
            make_msg("steer me", 10),
        )
        .await
        .expect("submit should steer");
        assert_eq!(mock.steers().len(), 1);
    }

    // A message received before a reset of its thread is dropped, not steered
    // or buffered into the session after the reset; one received after it
    // goes through.
    #[tokio::test]
    async fn messages_received_before_a_reset_are_dropped() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), true);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let mut before = make_msg("before", 10);
        before.reset_epoch = Some(d.reset_epoch("mock", "T"));
        d.cancel_buffered_thread("mock", "T");
        let mut after = make_msg("after", 10);
        after.reset_epoch = Some(d.reset_epoch("mock", "T"));

        d.in_flight
            .lock()
            .unwrap()
            .insert(Dispatcher::session_key(&make_channel("T")), 1);
        let mut steered = make_msg("before, steered", 10);
        steered.reset_epoch = before.reset_epoch;
        d.submit("mock:T".into(), make_channel("T"), adapter.clone(), steered)
            .await
            .unwrap();
        assert!(
            mock.steers().is_empty(),
            "a message from before the reset steered"
        );
        d.in_flight.lock().unwrap().clear();

        for msg in [before, after] {
            d.submit("mock:T".into(), make_channel("T"), adapter.clone(), msg)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(mock.calls().len(), 1, "only the message after the reset");
    }

    // A message whose consumer has gone is re-sent to a fresh one. A reset
    // landing between finding that consumer and handing the message over drops
    // the message instead of delivering it to the session after the reset.
    #[tokio::test]
    async fn a_reset_before_a_resend_drops_the_message() {
        let mock = Arc::new(MockDispatchTarget::new());
        let d = steer_dispatcher(mock.clone(), false);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        // A consumer that stopped receiving but has not finished, so the first
        // send fails and the message is re-sent.
        let (tx, rx) = tokio::sync::mpsc::channel::<BufferedMessage>(4);
        drop(rx);
        d.per_thread.lock().unwrap().insert(
            "mock:T".into(),
            ThreadHandle {
                tx,
                consumer: tokio::spawn(std::future::pending::<()>()),
                generation: u64::MAX,
                channel_id: "T".into(),
                adapter_kind: "mock".into(),
            },
        );
        *d.before_hand_over.lock().unwrap() = Some(Box::new(|d: &Dispatcher| {
            d.cancel_buffered_thread("mock", "T");
        }));
        let mut old = make_msg("old", 10);
        old.reset_epoch = Some(d.reset_epoch("mock", "T"));
        d.submit("mock:T".into(), make_channel("T"), adapter.clone(), old)
            .await
            .unwrap();
        let mut new = make_msg("new", 10);
        new.reset_epoch = Some(d.reset_epoch("mock", "T"));
        assert_eq!(new.reset_epoch, Some(1), "the reset did not run");
        d.submit("mock:T".into(), make_channel("T"), adapter, new)
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while mock.calls().is_empty() {
            assert!(Instant::now() < deadline, "nothing was dispatched");
            tokio::task::yield_now().await;
        }
        let blocks: Vec<usize> = mock.calls().iter().map(|c| c.block_count).collect();
        assert_eq!(blocks, [2], "only the message after the reset");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn review8_reset_between_check_and_registration() {
        let mock = Arc::new(MockDispatchTarget::new());
        let dir = tempfile::tempdir().unwrap();
        let spool = Arc::new(QueueSpool::open_at(dir.path().join("queue.json")));
        let d = Arc::new(steer_dispatcher(mock.clone(), false).with_spool(spool.clone()));
        let mut old = make_msg("old", 10);
        old.reset_epoch = Some(d.reset_epoch("mock", "T"));
        let send = {
            let hold = d.queued.lock().unwrap();
            let sender = d.clone();
            let send = tokio::spawn(async move {
                sender
                    .submit(
                        "mock:T".into(),
                        make_channel("T"),
                        Arc::new(MockChatAdapter),
                        old,
                    )
                    .await
                    .unwrap();
            });
            let deadline = Instant::now() + Duration::from_secs(4);
            while spool.len() == 0 {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            d.cancel_buffered_thread("mock", "T");
            assert_eq!(spool.len(), 0);
            drop(hold);
            send
        };
        send.await.unwrap();
        let mut new = make_msg("new", 10);
        new.reset_epoch = Some(d.reset_epoch("mock", "T"));
        d.submit(
            "mock:T".into(),
            make_channel("T"),
            Arc::new(MockChatAdapter),
            new,
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let blocks: usize = mock.calls().iter().map(|x| x.block_count).sum();
        println!("EPOCH dispatched_blocks={blocks} expected=2");
        assert_eq!(blocks, 2);
    }

    #[tokio::test]
    async fn review8_token_cap_count() {
        let counts = Arc::new(Mutex::new(QueuedCounts::new()));
        let key = "mock:T".to_owned();
        let (tx, mut rx) = tokio::sync::mpsc::channel(3);
        for i in 1..=3 {
            let mut msg = make_msg(&i.to_string(), 80);
            msg.queued = Some(QueuedMark::enter(&counts, key.clone()));
            tx.send(msg).await.unwrap();
        }
        drop(tx);
        let (a, p) = drain_batch(rx.recv().await.unwrap(), &mut rx, &None, 10, 100);
        assert_eq!(a.len(), 1);
        assert_eq!(counts.lock().unwrap()[&key], 2);
        let (b, p) = drain_batch(p.unwrap(), &mut rx, &None, 10, 100);
        assert_eq!(b.len(), 1);
        assert_eq!(counts.lock().unwrap()[&key], 1);
        drop(p);
        assert!(counts.lock().unwrap().is_empty());
    }

    // A permit has been reserved, but the consumer's idle timer expires
    // before the sender takes per_thread. No reset or replacement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn review9_idle_exit_after_reserve() {
        idle_exit_after_reserve("idle", false).await;
    }

    // As above, with a reset of the thread before the hand-over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn idle_exit_after_reserve_and_a_reset() {
        idle_exit_after_reserve("idle-reset", true).await;
    }

    /// A consumer's idle timer expires while a sender holds room it reserved
    /// in the consumer's buffer. Without a reset the message is delivered,
    /// once; with one it is dropped and only the message after the reset is.
    async fn idle_exit_after_reserve(thread: &'static str, reset: bool) {
        let mock = Arc::new(MockDispatchTarget::new());
        let mut d = steer_dispatcher(mock.clone(), false);
        d.idle_timeout = Duration::from_millis(80);
        let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter);
        let key = format!("mock:{thread}");
        let idled = key.clone();
        *d.before_hand_over.lock().unwrap() = Some(Box::new(move |d: &Dispatcher| {
            let deadline = Instant::now() + Duration::from_secs(3);
            while !IDLED.lock().unwrap().contains(&idled) {
                assert!(Instant::now() < deadline, "the consumer did not idle out");
                std::thread::sleep(Duration::from_millis(1));
            }
            if reset {
                d.cancel_buffered_thread("mock", thread);
            }
        }));
        let mut old = make_msg("keep-me", 10);
        old.reset_epoch = Some(d.reset_epoch("mock", thread));
        d.submit(key.clone(), make_channel(thread), adapter.clone(), old)
            .await
            .unwrap();
        if reset {
            let mut new = make_msg("after", 10);
            new.reset_epoch = Some(d.reset_epoch("mock", thread));
            assert_eq!(new.reset_epoch, Some(1), "the reset did not run");
            d.submit(key, make_channel(thread), adapter, new)
                .await
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_millis(750);
        while mock.calls().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let blocks: Vec<usize> = mock.calls().iter().map(|c| c.block_count).collect();
        println!("IDLE reset={reset} submit=Ok delivered={blocks:?}");
        assert_eq!(blocks, [2], "accepted message was lost on idle exit");
    }
}
