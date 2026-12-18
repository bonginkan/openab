use crate::acp::ContentBlock;
use crate::adapter::{ChannelRef, ChatAdapter, MessageRef, OutboundAttachment, SenderContext};
use crate::bot_turns::{BotTurnTracker, TurnAction, TurnSeverity};
use crate::config::{AllowBots, AllowUsers, ContextRecoveryConfig, SttConfig};
use crate::context_recovery::{
    slack_message_links, ContextCollector, RecoveredContext, RecoveredMessage, SlackMessageLink,
};
use crate::ingress_audit::{IngressAuditGuard, IngressAuditRecord, IngressDecision};
use crate::media;
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite;
use tracing::{debug, error, info, warn};

const SLACK_API: &str = "https://slack.com/api";
/// Deadline for one Slack Web API call, from connecting until the response
/// body is read. A message's handling waits on these calls (user names, bot
/// identity, context recovery) while the thread's later messages wait for it.
const SLACK_API_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const SLACK_EVENT_DEDUPE_TTL: std::time::Duration = std::time::Duration::from_secs(600);
// Slack returns at most 100 messages for a time-bounded history query. After-side
// context is only usable when this complete page reaches the target boundary.
const SLACK_CONTEXT_AFTER_FETCH_LIMIT: &str = "100";

#[derive(Debug, Clone)]
struct SlackCompletedUploadFile {
    id: String,
    title: String,
}

/// Map Unicode emoji to Slack short names for reactions API.
/// Only covers the default `[reactions.emojis]` set. Custom emoji configured
/// outside this map will fall back to `grey_question`.
fn unicode_to_slack_emoji(unicode: &str) -> &str {
    match unicode {
        "👀" => "eyes",
        "🤔" => "thinking_face",
        "🔥" => "fire",
        "👨\u{200d}💻" => "technologist",
        "⚡" => "zap",
        "🆗" => "ok",
        "😱" => "scream",
        "🚫" => "no_entry_sign",
        "😊" => "blush",
        "😎" => "sunglasses",
        "🫡" => "saluting_face",
        "🤓" => "nerd_face",
        "😏" => "smirk",
        "✌\u{fe0f}" => "v",
        "💪" => "muscle",
        "🦾" => "mechanical_arm",
        "🥱" => "yawning_face",
        "😨" => "fearful",
        "✅" => "white_check_mark",
        "❌" => "x",
        "🔧" => "wrench",
        "🎤" => "microphone",
        _ => "grey_question",
    }
}

// --- SlackAdapter: implements ChatAdapter for Slack ---

/// TTL for cached user display names (5 minutes).
const USER_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

/// Maximum entries in the participation cache before eviction.
const PARTICIPATION_CACHE_MAX: usize = 1000;

pub struct SlackAdapter {
    client: reqwest::Client,
    /// Base URL of the Slack Web API.
    api_base: String,
    /// Deadline for each Web API call.
    api_timeout: std::time::Duration,
    bot_token: String,
    bot_user_id: tokio::sync::OnceCell<String>,
    workspace_host: tokio::sync::OnceCell<String>,
    user_cache: tokio::sync::Mutex<HashMap<String, (String, tokio::time::Instant)>>,
    /// Cache: Bot ID (B...) → Bot User ID (U...) for trusted_bot_ids matching.
    bot_id_cache: tokio::sync::Mutex<HashMap<String, String>>,
    /// Positive-only cache: thread_ts → cached_at for threads where bot has participated.
    participated_threads: tokio::sync::Mutex<HashMap<String, tokio::time::Instant>>,
    /// Positive-only cache: thread_ts → cached_at for threads where other bots have posted.
    /// Like participation, a thread becoming multi-bot is irreversible (bot messages don't disappear).
    multibot_threads: tokio::sync::Mutex<HashMap<String, tokio::time::Instant>>,
    /// TTL for participation cache entries (matches session_ttl_hours from config).
    session_ttl: std::time::Duration,
}

impl SlackAdapter {
    pub fn new(
        bot_token: String,
        session_ttl: std::time::Duration,
        _allow_bot_messages: AllowBots,
    ) -> Self {
        Self {
            client: reqwest::Client::new(),
            api_base: SLACK_API.to_string(),
            api_timeout: SLACK_API_TIMEOUT,
            bot_token,
            bot_user_id: tokio::sync::OnceCell::new(),
            workspace_host: tokio::sync::OnceCell::new(),
            user_cache: tokio::sync::Mutex::new(HashMap::new()),
            bot_id_cache: tokio::sync::Mutex::new(HashMap::new()),
            participated_threads: tokio::sync::Mutex::new(HashMap::new()),
            multibot_threads: tokio::sync::Mutex::new(HashMap::new()),
            session_ttl,
        }
    }

    /// Returns the bot token for use in API calls outside the adapter.
    pub fn bot_token(&self) -> &str {
        &self.bot_token
    }

    /// Eagerly record that another bot has posted in a thread. Called from the
    /// event loop when a bot message arrives, so multibot detection doesn't
    /// depend on fetching thread history. Idempotent.
    async fn note_other_bot_in_thread(&self, thread_ts: &str) {
        let mut cache = self.multibot_threads.lock().await;
        cache
            .entry(thread_ts.to_string())
            .or_insert_with(tokio::time::Instant::now);
        enforce_cache_bounds(&mut cache, self.session_ttl);
    }

    /// Get the bot's own Slack user ID (cached after first call).
    async fn get_bot_user_id(&self) -> Option<&str> {
        self.bot_user_id
            .get_or_try_init(|| async {
                let resp = self
                    .api_post("auth.test", serde_json::json!({}))
                    .await
                    .map_err(|e| anyhow!("auth.test failed: {e}"))?;
                resp["user_id"]
                    .as_str()
                    .map(|s| s.to_string())
                    .ok_or_else(|| anyhow!("no user_id in auth.test response"))
            })
            .await
            .inspect_err(|e| warn!(error = %e, "bot user ID unavailable; mention detection may suppress bot messages under Mentions mode"))
            .ok()
            .map(|s| s.as_str())
    }

    async fn get_workspace_host(&self) -> Option<&str> {
        self.workspace_host
            .get_or_try_init(|| async {
                let response = self
                    .api_post("auth.test", serde_json::json!({}))
                    .await
                    .map_err(|error| anyhow!("auth.test failed: {error}"))?;
                let url = response["url"]
                    .as_str()
                    .ok_or_else(|| anyhow!("no url in auth.test response"))?;
                let parsed = reqwest::Url::parse(url)?;
                let host = parsed
                    .host_str()
                    .and_then(|host| host.strip_suffix(".slack.com"))
                    .filter(|host| !host.is_empty())
                    .ok_or_else(|| anyhow!("auth.test returned a non-Slack workspace URL"))?;
                Ok::<String, anyhow::Error>(host.to_ascii_lowercase())
            })
            .await
            .inspect_err(|error| {
                warn!(error = %error, "Slack workspace identity unavailable for context recovery")
            })
            .ok()
            .map(String::as_str)
    }

    async fn api_post(&self, method: &str, body: serde_json::Value) -> Result<serde_json::Value> {
        let resp = self
            .client
            .post(format!("{}/{method}", self.api_base))
            .timeout(self.api_timeout)
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .header("Content-Type", "application/json; charset=utf-8")
            .json(&body)
            .send()
            .await?;

        let json: serde_json::Value = resp.json().await?;
        if json["ok"].as_bool() != Some(true) {
            return Err(anyhow!(slack_api_error_message(method, &json)));
        }
        Ok(json)
    }

    async fn api_post_form(
        &self,
        method: &str,
        form: &[(&str, String)],
    ) -> Result<serde_json::Value> {
        let resp = self
            .client
            .post(format!("{}/{method}", self.api_base))
            .timeout(self.api_timeout)
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .form(form)
            .send()
            .await?;

        let json: serde_json::Value = resp.json().await?;
        if json["ok"].as_bool() != Some(true) {
            return Err(anyhow!(slack_api_error_message(method, &json)));
        }
        Ok(json)
    }

    /// Call a Slack API method using GET with query parameters.
    /// Required for read methods like conversations.replies that don't accept JSON body.
    async fn api_get(&self, method: &str, params: &[(&str, &str)]) -> Result<serde_json::Value> {
        let resp = self
            .client
            .get(format!("{}/{method}", self.api_base))
            .timeout(self.api_timeout)
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .query(params)
            .send()
            .await?;

        let json: serde_json::Value = resp.json().await?;
        if json["ok"].as_bool() != Some(true) {
            return Err(anyhow!(slack_api_error_message(method, &json)));
        }
        Ok(json)
    }

    /// Resolve a Slack user ID to display name via users.info API.
    /// Results are cached for 5 minutes to avoid hitting Slack rate limits.
    async fn resolve_user_name(&self, user_id: &str) -> Option<String> {
        // Check cache first
        {
            let cache = self.user_cache.lock().await;
            if let Some((name, ts)) = cache.get(user_id) {
                if ts.elapsed() < USER_CACHE_TTL {
                    return Some(name.clone());
                }
            }
        }

        let resp = self
            .api_post("users.info", serde_json::json!({ "user": user_id }))
            .await
            .ok()?;
        let user = resp.get("user")?;
        let profile = user.get("profile")?;
        let display = profile
            .get("display_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty());
        let real = profile
            .get("real_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty());
        let name = user.get("name").and_then(|v| v.as_str());
        let resolved = display.or(real).or(name)?.to_string();

        // Cache the result
        self.user_cache.lock().await.insert(
            user_id.to_string(),
            (resolved.clone(), tokio::time::Instant::now()),
        );

        Some(resolved)
    }

    /// Resolve a Bot ID (B...) to Bot User ID (U...) via bots.info API.
    /// Cached permanently (bot IDs don't change).
    async fn resolve_bot_user_id(&self, bot_id: &str) -> Option<String> {
        if bot_id.is_empty() {
            return None;
        }

        {
            let cache = self.bot_id_cache.lock().await;
            if let Some(user_id) = cache.get(bot_id) {
                return Some(user_id.clone());
            }
        }

        let resp = self
            .api_post("bots.info", serde_json::json!({ "bot": bot_id }))
            .await
            .inspect_err(|e| {
                warn!(
                    bot_id,
                    error = %e,
                    "failed to resolve Slack bot ID via bots.info"
                )
            })
            .ok()?;
        let user_id = resp.get("bot")?.get("user_id")?.as_str()?.to_string();

        self.bot_id_cache
            .lock()
            .await
            .insert(bot_id.to_string(), user_id.clone());

        Some(user_id)
    }

    async fn trusted_bot_ids_contains(
        &self,
        trusted_bot_ids: &HashSet<String>,
        event_bot_id: &str,
    ) -> bool {
        if trusted_bot_ids.is_empty() {
            return true;
        }
        if bot_id_matches_trusted(trusted_bot_ids, event_bot_id, None) {
            return true;
        }
        let resolved = self.resolve_bot_user_id(event_bot_id).await;
        bot_id_matches_trusted(trusted_bot_ids, event_bot_id, resolved.as_deref())
    }

    /// Check whether the bot has participated in a Slack thread and whether
    /// other bots have also posted in it.
    /// Returns `(involved, other_bot_present)`.
    /// Involved = parent message @mentions the bot OR any message in thread is from the bot.
    /// Fail-closed: returns `(false, false)` on API error (consistent with Discord's approach).
    /// Caches positive results only — both states are irreversible.
    async fn bot_participated_in_thread(&self, channel: &str, thread_ts: &str) -> (bool, bool) {
        let cached_involved = {
            let cache = self.participated_threads.lock().await;
            cache
                .get(thread_ts)
                .is_some_and(|ts| ts.elapsed() < self.session_ttl)
        };
        let cached_multibot = {
            let cache = self.multibot_threads.lock().await;
            cache
                .get(thread_ts)
                .is_some_and(|ts| ts.elapsed() < self.session_ttl)
        };

        // Eager multibot detection from message events populates the cache
        // before this runs. When already involved and cached, skip the fetch.
        if cached_involved {
            return (true, cached_multibot);
        }

        let bot_id = match self.get_bot_user_id().await {
            Some(id) => id,
            None => {
                warn!("cannot resolve bot user ID, rejecting (fail-closed)");
                return (false, false);
            }
        };

        let resp = self
            .api_get(
                "conversations.replies",
                &[
                    ("channel", channel),
                    ("ts", thread_ts),
                    ("limit", "200"),
                    ("inclusive", "true"),
                ],
            )
            .await;

        let json = match resp {
            Ok(json) => json,
            Err(e) => {
                warn!(channel, thread_ts, error = %e, "failed to fetch thread replies, rejecting (fail-closed)");
                return (false, false);
            }
        };
        let Some(messages) = json["messages"].as_array() else {
            return (false, false);
        };

        let parent_mentions_bot = messages
            .first()
            .and_then(|m| m["text"].as_str())
            .is_some_and(|text| text_mentions_uid(text, bot_id));

        let bot_posted = messages.iter().any(|m| m["user"].as_str() == Some(bot_id));

        let involved = parent_mentions_bot || bot_posted;
        let other_bot_present = cached_multibot
            || messages.iter().any(|m| {
                let is_bot_msg =
                    m["bot_id"].is_string() || m["subtype"].as_str() == Some("bot_message");
                is_bot_msg && m["user"].as_str() != Some(bot_id)
            });

        if involved {
            self.cache_participation(thread_ts).await;
        }
        if other_bot_present && !cached_multibot {
            self.note_other_bot_in_thread(thread_ts).await;
        }

        (involved, other_bot_present)
    }

    /// Insert a positive participation entry, enforcing cache bounds.
    async fn cache_participation(&self, thread_ts: &str) {
        let mut cache = self.participated_threads.lock().await;
        cache.insert(thread_ts.to_string(), tokio::time::Instant::now());
        enforce_cache_bounds(&mut cache, self.session_ttl);
    }

    async fn request_external_upload_url(
        &self,
        filename: &str,
        length: usize,
    ) -> Result<(String, String)> {
        let length = length.to_string();
        let resp = self
            .api_post_form(
                "files.getUploadURLExternal",
                &[("filename", filename.to_string()), ("length", length)],
            )
            .await?;
        let upload_url = resp["upload_url"]
            .as_str()
            .ok_or_else(|| anyhow!("no upload_url in files.getUploadURLExternal response"))?;
        let file_id = resp["file_id"]
            .as_str()
            .ok_or_else(|| anyhow!("no file_id in files.getUploadURLExternal response"))?;
        Ok((upload_url.to_string(), file_id.to_string()))
    }

    async fn upload_external_file_bytes(&self, upload_url: &str, data: Vec<u8>) -> Result<()> {
        let resp = self
            .client
            .post(upload_url)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(data)
            .send()
            .await?;
        let status = resp.status();
        anyhow::ensure!(
            status.is_success(),
            "Slack external file upload failed: HTTP {status}"
        );
        Ok(())
    }
}

/// Shared eviction policy for positive-only caches.
/// First drops expired entries; if still over, drops the oldest half.
fn enforce_cache_bounds(
    cache: &mut HashMap<String, tokio::time::Instant>,
    ttl: std::time::Duration,
) {
    if cache.len() <= PARTICIPATION_CACHE_MAX {
        return;
    }
    cache.retain(|_, ts| ts.elapsed() < ttl);
    if cache.len() > PARTICIPATION_CACHE_MAX {
        let mut entries: Vec<_> = cache.iter().map(|(k, v)| (k.clone(), *v)).collect();
        entries.sort_by_key(|(_, ts)| *ts);
        let evict_count = entries.len() / 2;
        for (key, _) in entries.into_iter().take(evict_count) {
            cache.remove(&key);
        }
    }
}

#[async_trait]
impl ChatAdapter for SlackAdapter {
    fn platform(&self) -> &'static str {
        "slack"
    }

    fn message_limit(&self) -> usize {
        4000
    }

    async fn send_message(&self, channel: &ChannelRef, content: &str) -> Result<MessageRef> {
        let mrkdwn = markdown_to_mrkdwn(content);
        let mut body = serde_json::json!({
            "channel": channel.channel_id,
            "text": mrkdwn,
        });
        if let Some(thread_ts) = &channel.thread_id {
            body["thread_ts"] = serde_json::Value::String(thread_ts.clone());
        }
        let resp = self.api_post("chat.postMessage", body).await?;
        let ts = resp["ts"]
            .as_str()
            .ok_or_else(|| anyhow!("no ts in chat.postMessage response"))?;
        Ok(MessageRef {
            channel: ChannelRef {
                platform: "slack".into(),
                channel_id: channel.channel_id.clone(),
                thread_id: channel.thread_id.clone(),
                parent_id: None,
                origin_event_id: None,
            },
            message_id: ts.to_string(),
        })
    }

    async fn send_attachments(
        &self,
        channel: &ChannelRef,
        content: &str,
        attachments: Vec<OutboundAttachment>,
        reply_to_message_id: Option<&str>,
    ) -> Result<MessageRef> {
        anyhow::ensure!(!attachments.is_empty(), "no Slack attachments to upload");

        let mut completed_files = Vec::with_capacity(attachments.len());
        for attachment in attachments {
            let (upload_url, file_id) = self
                .request_external_upload_url(&attachment.filename, attachment.data.len())
                .await?;
            self.upload_external_file_bytes(&upload_url, attachment.data)
                .await?;
            completed_files.push(SlackCompletedUploadFile {
                id: file_id,
                title: attachment.filename,
            });
        }

        let thread_ts = slack_upload_thread_ts(channel.thread_id.as_deref(), reply_to_message_id);
        let body =
            slack_complete_upload_body(&channel.channel_id, thread_ts, content, &completed_files);
        let resp = self.api_post("files.completeUploadExternal", body).await?;
        let message_id = extract_slack_file_share_ts(&resp, &channel.channel_id)
            .or(thread_ts)
            .or_else(|| {
                resp["files"]
                    .as_array()
                    .and_then(|files| files.first())
                    .and_then(|file| file["id"].as_str())
            })
            .unwrap_or_default()
            .to_string();

        Ok(MessageRef {
            channel: ChannelRef {
                platform: "slack".into(),
                channel_id: channel.channel_id.clone(),
                thread_id: channel.thread_id.clone(),
                parent_id: None,
                origin_event_id: None,
            },
            message_id,
        })
    }

    async fn create_thread(
        &self,
        channel: &ChannelRef,
        trigger_msg: &MessageRef,
        _title: &str,
    ) -> Result<ChannelRef> {
        // Slack threads are implicit — posting with thread_ts creates/continues a thread.
        Ok(ChannelRef {
            platform: "slack".into(),
            channel_id: channel.channel_id.clone(),
            thread_id: Some(trigger_msg.message_id.clone()),
            parent_id: None,
            origin_event_id: None,
        })
    }

    async fn add_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()> {
        let name = unicode_to_slack_emoji(emoji);
        match self
            .api_post(
                "reactions.add",
                serde_json::json!({
                    "channel": msg.channel.channel_id,
                    "timestamp": msg.message_id,
                    "name": name,
                }),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("already_reacted") => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn remove_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()> {
        let name = unicode_to_slack_emoji(emoji);
        match self
            .api_post(
                "reactions.remove",
                serde_json::json!({
                    "channel": msg.channel.channel_id,
                    "timestamp": msg.message_id,
                    "name": name,
                }),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("no_reaction") => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn edit_message(&self, msg: &MessageRef, content: &str) -> Result<()> {
        let mrkdwn = markdown_to_mrkdwn(content);
        self.api_post(
            "chat.update",
            serde_json::json!({
                "channel": msg.channel.channel_id,
                "ts": msg.message_id,
                "text": mrkdwn,
            }),
        )
        .await?;
        Ok(())
    }

    fn use_streaming(&self, other_bot_present: bool) -> bool {
        !other_bot_present
    }
}

// --- Socket Mode event loop ---

/// Hard cap on consecutive bot messages in a thread. Prevents runaway loops.
const MAX_CONSECUTIVE_BOT_TURNS: usize = 1000;

/// Run the Slack adapter using Socket Mode (persistent WebSocket, no public URL needed).
/// Reconnects automatically on disconnect.
#[allow(clippy::too_many_arguments)]
pub async fn run_slack_adapter(
    adapter: Arc<SlackAdapter>,
    app_token: String,
    allow_all_channels: bool,
    allow_all_users: bool,
    allowed_channels: HashSet<String>,
    allowed_users: HashSet<String>,
    allow_bot_messages: AllowBots,
    trusted_bot_ids: HashSet<String>,
    allow_user_messages: AllowUsers,
    max_bot_turns: u32,
    bot_turn_window_secs: u64,
    stt_config: SttConfig,
    context_recovery: ContextRecoveryConfig,
    inbound_attachment_content_blocks: bool,
    mut shutdown_rx: watch::Receiver<bool>,
    dispatcher: Arc<crate::dispatch::Dispatcher>,
) -> Result<()> {
    let bot_token = adapter.bot_token().to_string();
    let bot_turns = Arc::new(tokio::sync::Mutex::new(BotTurnTracker::with_window(
        max_bot_turns,
        std::time::Duration::from_secs(bot_turn_window_secs),
    )));
    let mut seen_events: HashMap<String, std::time::Instant> = HashMap::new();
    let mut arrival_order = crate::dispatch::ArrivalOrder::default();

    loop {
        // Check for shutdown before (re)connecting
        if *shutdown_rx.borrow() {
            info!("Slack adapter shutting down");
            return Ok(());
        }

        let ws_url = match get_socket_mode_url(&app_token).await {
            Ok(url) => url,
            Err(e) => {
                error!("failed to get Socket Mode URL: {e}");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };
        info!(url = %ws_url, "connecting to Slack Socket Mode");

        match tokio_tungstenite::connect_async(&ws_url).await {
            Ok((ws_stream, _)) => {
                info!("Slack Socket Mode connected");
                let (mut write, mut read) = ws_stream.split();

                loop {
                    tokio::select! {
                        msg_result = read.next() => {
                            let Some(msg_result) = msg_result else { break };
                            match msg_result {
                                Ok(tungstenite::Message::Text(text)) => {
                                    let envelope: serde_json::Value =
                                        match serde_json::from_str(&text) {
                                            Ok(v) => v,
                                            Err(_) => continue,
                                        };

                                    // Acknowledge the envelope immediately
                                    if let Some(envelope_id) = envelope["envelope_id"].as_str() {
                                        let ack = serde_json::json!({"envelope_id": envelope_id});
                                        let _ = write
                                            .send(tungstenite::Message::Text(ack.to_string()))
                                            .await;
                                    }

                                    // Slash commands and interactive block_actions aren't
                                    // handled on Slack: slash commands are blocked by Slack
                                    // in thread composers, and the channel-level delivery
                                    // lacks the thread_ts needed to route to a session.
                                    // Ack only; ignore payload.
                                    match envelope["type"].as_str() {
                                        Some("slash_commands") | Some("interactive") => {
                                            debug!(
                                                envelope_type = envelope["type"].as_str().unwrap_or(""),
                                                "ignoring Slack envelope type (not supported on this adapter)"
                                            );
                                            continue;
                                        }
                                        _ => {}
                                    }

                                    // Route events
                                    if envelope["type"].as_str() == Some("events_api") {
                                        let mut audit = slack_ingress_audit(&envelope);
                                        if let Some(duplicate_key) =
                                            duplicate_slack_event_key(&mut seen_events, &envelope)
                                        {
                                            info!(
                                                duplicate_key,
                                                envelope_id = envelope["envelope_id"].as_str().unwrap_or(""),
                                                event_id = envelope["payload"]["event_id"].as_str().unwrap_or(""),
                                                retry_attempt = envelope["retry_attempt"].as_i64(),
                                                retry_reason = envelope["retry_reason"].as_str().unwrap_or(""),
                                                "duplicate Slack events_api envelope ignored"
                                            );
                                            audit.finish(IngressDecision::Duplicate);
                                            continue;
                                        }
                                        let event = &envelope["payload"]["event"];
                                        let event_type = event["type"].as_str().unwrap_or("");
                                        match event_type {
                                            "app_mention" => {
                                                // Apply bot gating for app_mention events (same rules as message events)
                                                let is_bot = event["bot_id"].is_string()
                                                    || event["subtype"].as_str() == Some("bot_message");
                                                if is_bot {
                                                    match allow_bot_messages {
                                                        AllowBots::Off => {
                                                            audit.finish(IngressDecision::BotPolicyDenied);
                                                            continue;
                                                        }
                                                        AllowBots::Mentions | AllowBots::All => {
                                                            if !trusted_bot_ids.is_empty() {
                                                                let event_bot_id = event["bot_id"].as_str().unwrap_or("");
                                                                let is_trusted = adapter
                                                                    .trusted_bot_ids_contains(&trusted_bot_ids, event_bot_id)
                                                                    .await;
                                                                if !is_trusted {
                                                                    debug!(event_bot_id, "bot not in trusted_bot_ids, ignoring app_mention");
                                                                    audit.finish(IngressDecision::BotUntrusted);
                                                                    continue;
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                                let event = event.clone();
                                                let adapter = adapter.clone();
                                                let bot_token = bot_token.clone();
                                                let allowed_channels = allowed_channels.clone();
                                                let allowed_users = allowed_users.clone();
                                                let stt_config = stt_config.clone();
                                                let context_recovery = context_recovery.clone();
                                                let dispatcher = dispatcher.clone();
                                                let mut turn = arrival_order.next(arrival_key(&event));
                                                tokio::spawn(async move {
                                                    turn.wait_for_previous().await;
                                                    handle_message(
                                                        &event,
                                                        &adapter,
                                                        &bot_token,
                                                        allow_all_channels,
                                                        allow_all_users,
                                                        &allowed_channels,
                                                        &allowed_users,
                                                        &stt_config,
                                                        &context_recovery,
                                                        inbound_attachment_content_blocks,
                                                        &dispatcher,
                                                        audit,
                                                    )
                                                    .await;
                                                    drop(turn);
                                                });
                                            }
                                            "message" => {
                                                let channel_id = event["channel"].as_str().unwrap_or("");
                                                let has_thread = event["thread_ts"].is_string();
                                                let is_bot = event["bot_id"].is_string()
                                                    || event["subtype"].as_str() == Some("bot_message");
                                                let subtype = event["subtype"].as_str().unwrap_or("");
                                                let msg_text = event["text"].as_str().unwrap_or("");
                                                let bot_uid_opt = adapter.get_bot_user_id().await.map(|s| s.to_string());
                                                let mentions_bot = bot_uid_opt
                                                    .as_ref()
                                                    .is_some_and(|bot_uid| text_mentions_uid(msg_text, bot_uid));
                                                let is_dm = channel_id.starts_with('D');
                                                let event_user_id = event["user"].as_str();
                                                let is_own_bot_msg = is_bot
                                                    && bot_uid_opt.as_deref().is_some()
                                                    && event_user_id == bot_uid_opt.as_deref();

                                                debug!(
                                                    channel_id,
                                                    has_thread,
                                                    is_bot,
                                                    is_dm,
                                                    subtype,
                                                    mentions_bot,
                                                    text = msg_text,
                                                    "message event received"
                                                );

                                                // Skip non-message subtypes
                                                let skip_subtype = matches!(subtype,
                                                    "message_changed" | "message_deleted" |
                                                    "channel_join" | "channel_leave" |
                                                    "channel_topic" | "channel_purpose"
                                                );
                                                if skip_subtype {
                                                    audit.finish(IngressDecision::UnsupportedSubtype);
                                                    continue;
                                                }

                                                // --- Eager multibot detection ---
                                                // Runs before self-check and bot gating so we always detect
                                                // other bots even when allow_bot_messages=Off filters them out.
                                                // Matches Discord #481 ordering.
                                                if is_bot && !is_own_bot_msg {
                                                    if let Some(thread_ts) = event["thread_ts"].as_str() {
                                                        adapter.note_other_bot_in_thread(thread_ts).await;
                                                    }
                                                }

                                                // --- Bot turn tracking ---
                                                // Runs before self-check so ALL bot messages (including own)
                                                // count toward the per-thread limit. Matches Discord #483.
                                                // Keyed on thread_ts when in a thread, else channel:ts.
                                                // Non-thread messages get a unique key per message, so the
                                                // counter never accumulates — intentional, because bot-to-bot
                                                // loops only happen inside threads.
                                                let turn_key = if let Some(thread_ts) = event["thread_ts"].as_str() {
                                                    thread_ts.to_string()
                                                } else {
                                                    format!("{}:{}", channel_id, event["ts"].as_str().unwrap_or(""))
                                                };
                                                {
                                                    let mut tracker = bot_turns.lock().await;
                                                    if is_bot {
                                                        match tracker.classify_bot_message(&turn_key) {
                                                            TurnAction::Continue => {}
                                                            TurnAction::SilentStop => {
                                                                audit.finish(IngressDecision::BotTurnLimit);
                                                                continue;
                                                            }
                                                            TurnAction::WarnAndStop { severity, turns, user_message } => {
                                                                match severity {
                                                                    TurnSeverity::Hard => warn!(channel_id, turns, "hard bot turn limit reached"),
                                                                    TurnSeverity::Soft => info!(channel_id, turns, max = max_bot_turns, "soft bot turn limit reached"),
                                                                }
                                                                audit.finish(IngressDecision::BotTurnLimit);
                                                                let channel_allowed = allow_all_channels
                                                                    || allowed_channels.contains(channel_id);
                                                                if !is_own_bot_msg && channel_allowed {
                                                                    let warn_channel = ChannelRef {
                                                                        platform: "slack".into(),
                                                                        channel_id: channel_id.to_string(),
                                                                        thread_id: event["thread_ts"].as_str().map(|s| s.to_string()),
                                                                        parent_id: None,
                                                                        origin_event_id: None,
                                                                    };
                                                                    let _ = adapter.send_message(&warn_channel, &user_message).await;
                                                                }
                                                                continue;
                                                            }
                                                        }
                                                    } else if is_plain_user_message(subtype, msg_text) {
                                                        tracker.on_human_message(&turn_key);
                                                    }
                                                }

                                                // Ignore own bot messages (after counting toward turns)
                                                if is_own_bot_msg {
                                                    audit.finish(IngressDecision::SelfMessage);
                                                    continue;
                                                }

                                                // Skip messages that @mention the bot — app_mention handles those
                                                // (except in DMs where app_mention doesn't fire)
                                                if mentions_bot && !is_dm {
                                                    audit.finish(IngressDecision::Duplicate);
                                                    continue;
                                                }

                                                // --- Bot message gating ---
                                                if is_bot {
                                                    let event_bot_id = event["bot_id"].as_str().unwrap_or("");
                                                    match allow_bot_messages {
                                                        AllowBots::Off => {
                                                            audit.finish(IngressDecision::BotPolicyDenied);
                                                            continue;
                                                        }
                                                        AllowBots::Mentions => {
                                                            if !mentions_bot {
                                                                audit.finish(IngressDecision::MentionRequired);
                                                                continue;
                                                            }
                                                        }
                                                        AllowBots::All => {
                                                            // Loop protection: count consecutive bot msgs (fail-closed)
                                                            if let Some(thread_ts) = event["thread_ts"].as_str() {
                                                                let cap = MAX_CONSECUTIVE_BOT_TURNS;
                                                                let limit_str = std::cmp::min(cap + 1, 1000).to_string();
                                                                match adapter.api_get(
                                                                    "conversations.replies",
                                                                    &[
                                                                        ("channel", channel_id),
                                                                        ("ts", thread_ts),
                                                                        ("limit", &limit_str),
                                                                        ("inclusive", "true"),
                                                                    ],
                                                                ).await {
                                                                    Ok(resp) => {
                                                                        if let Some(msgs) = resp["messages"].as_array() {
                                                                            let consecutive = msgs.iter().rev()
                                                                                .take_while(|m| {
                                                                                    m["bot_id"].is_string()
                                                                                        || m["subtype"].as_str() == Some("bot_message")
                                                                                })
                                                                                .count();
                                                                            if consecutive >= cap {
                                                                                warn!(channel_id, cap, "bot turn cap reached, ignoring");
                                                                                audit.finish(IngressDecision::BotTurnLimit);
                                                                                continue;
                                                                            }
                                                                        }
                                                                    }
                                                                    Err(e) => {
                                                                        warn!(channel_id, thread_ts, error = %e, "failed to fetch thread for bot loop check, rejecting (fail-closed)");
                                                                        audit.finish(IngressDecision::LoopCheckFailed);
                                                                        continue;
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                    // Check trusted_bot_ids
                                                    if !trusted_bot_ids.is_empty() {
                                                        let is_trusted = adapter
                                                            .trusted_bot_ids_contains(&trusted_bot_ids, event_bot_id)
                                                            .await;
                                                        if !is_trusted {
                                                            debug!(event_bot_id, "bot not in trusted_bot_ids, ignoring");
                                                            audit.finish(IngressDecision::BotUntrusted);
                                                            continue;
                                                        }
                                                    }
                                                    // Bot messages must be in a thread (no top-level bot processing)
                                                    if !has_thread {
                                                        audit.finish(IngressDecision::ThreadRequired);
                                                        continue;
                                                    }
                                                }

                                                // --- User message gating ---
                                                if !is_bot {
                                                    if is_dm {
                                                        // DM: implicit mention — always process
                                                    } else {
                                                        match allow_user_messages {
                                                            AllowUsers::Mentions => {
                                                                if !mentions_bot {
                                                                    audit.finish(IngressDecision::MentionRequired);
                                                                    continue;
                                                                }
                                                            }
                                                            AllowUsers::Involved => {
                                                                if !has_thread {
                                                                    audit.finish(IngressDecision::ThreadRequired);
                                                                    continue;
                                                                }
                                                                let thread_ts = event["thread_ts"].as_str().unwrap_or("");
                                                                let (involved, _) = adapter
                                                                    .bot_participated_in_thread(channel_id, thread_ts)
                                                                    .await;
                                                                if !involved {
                                                                    debug!(channel_id, thread_ts, "bot not involved in thread, ignoring");
                                                                    audit.finish(IngressDecision::BotNotInvolved);
                                                                    continue;
                                                                }
                                                            }
                                                            AllowUsers::MultibotMentions => {
                                                                if !has_thread {
                                                                    audit.finish(IngressDecision::ThreadRequired);
                                                                    continue;
                                                                }
                                                                let thread_ts = event["thread_ts"].as_str().unwrap_or("");
                                                                let (involved, other_bot) = adapter
                                                                    .bot_participated_in_thread(channel_id, thread_ts)
                                                                    .await;
                                                                if !involved {
                                                                    debug!(channel_id, thread_ts, "bot not involved in thread, ignoring");
                                                                    audit.finish(IngressDecision::BotNotInvolved);
                                                                    continue;
                                                                }
                                                                // In multi-bot threads, require @mention — mirrors
                                                                // Discord's `should_process_user_message`. In practice
                                                                // mention-bearing message events are already deduped
                                                                // earlier (app_mention handles the @-path), so this
                                                                // branch rarely sees `mentions_bot == true`, but keep
                                                                // the explicit check so the logic is self-consistent
                                                                // and survives changes to the earlier dedup.
                                                                if other_bot && !mentions_bot {
                                                                    debug!(channel_id, thread_ts, "multi-bot thread without @mention, ignoring");
                                                                    audit.finish(IngressDecision::MultiBotMentionRequired);
                                                                    continue;
                                                                }
                                                            }
                                                        }
                                                    }
                                                }

                                                // Dispatch to handle_message (per-thread serialization comes
                                                // from Dispatcher consumer task in batched mode and from
                                                // pool.with_connection in per-message mode).
                                                let event = event.clone();
                                                let adapter = adapter.clone();
                                                let bot_token = bot_token.clone();
                                                let allowed_channels = allowed_channels.clone();
                                                let allowed_users = allowed_users.clone();
                                                let stt_config = stt_config.clone();
                                                let context_recovery = context_recovery.clone();
                                                let dispatcher = dispatcher.clone();
                                                let mut turn = arrival_order.next(arrival_key(&event));
                                                tokio::spawn(async move {
                                                    turn.wait_for_previous().await;
                                                    handle_message(
                                                        &event,
                                                        &adapter,
                                                        &bot_token,
                                                        allow_all_channels,
                                                        allow_all_users,
                                                        &allowed_channels,
                                                        &allowed_users,
                                                        &stt_config,
                                                        &context_recovery,
                                                        inbound_attachment_content_blocks,
                                                        &dispatcher,
                                                        audit,
                                                    )
                                                    .await;
                                                    drop(turn);
                                                });
                                            }
                                            _ => audit.finish(IngressDecision::UnsupportedEvent),
                                        }
                                    }
                                }
                                Ok(tungstenite::Message::Ping(data)) => {
                                    let _ = write.send(tungstenite::Message::Pong(data)).await;
                                }
                                Ok(tungstenite::Message::Close(_)) => {
                                    warn!("Slack Socket Mode connection closed by server");
                                    break;
                                }
                                Err(e) => {
                                    error!("Socket Mode read error: {e}");
                                    break;
                                }
                                _ => {}
                            }
                        }
                        _ = shutdown_rx.changed() => {
                            info!("Slack adapter received shutdown signal");
                            let _ = write.send(tungstenite::Message::Close(None)).await;
                            return Ok(());
                        }
                    }
                }
            }
            Err(e) => {
                error!("failed to connect to Slack Socket Mode: {e}");
            }
        }

        warn!("reconnecting to Slack Socket Mode in 5s...");
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

fn duplicate_slack_event_key(
    seen_events: &mut HashMap<String, std::time::Instant>,
    envelope: &serde_json::Value,
) -> Option<String> {
    let key = slack_event_dedupe_key(envelope)?;
    let now = std::time::Instant::now();
    seen_events.retain(|_, seen_at| now.duration_since(*seen_at) < SLACK_EVENT_DEDUPE_TTL);
    if seen_events.contains_key(&key) {
        return Some(key);
    }
    seen_events.insert(key, now);
    None
}

fn slack_ingress_audit(envelope: &serde_json::Value) -> IngressAuditGuard {
    let event = &envelope["payload"]["event"];
    let event_type = event["type"].as_str().unwrap_or("unknown");
    let subtype = event["subtype"].as_str();
    let event_kind = subtype.map_or_else(
        || event_type.to_string(),
        |subtype| format!("{event_type}:{subtype}"),
    );
    let event_id = envelope["payload"]["event_id"]
        .as_str()
        .or_else(|| event["event_ts"].as_str())
        .or_else(|| event["ts"].as_str())
        .or_else(|| envelope["envelope_id"].as_str())
        .unwrap_or("");
    let sender_id = event["user"]
        .as_str()
        .or_else(|| event["bot_id"].as_str())
        .unwrap_or("");
    let attachment_count = event["files"].as_array().map_or(0, Vec::len)
        + event["attachments"].as_array().map_or(0, Vec::len);

    IngressAuditGuard::new(IngressAuditRecord::new(
        "slack",
        event_id,
        event["channel"].as_str().unwrap_or(""),
        event["thread_ts"].as_str().map(ToOwned::to_owned),
        envelope["payload"]["team_id"]
            .as_str()
            .map(ToOwned::to_owned),
        sender_id,
        event["bot_id"].is_string() || subtype == Some("bot_message"),
        event["event_ts"]
            .as_str()
            .or_else(|| event["ts"].as_str())
            .map(ToOwned::to_owned),
        event_kind,
        event["text"]
            .as_str()
            .map_or(0, |text| text.chars().count()),
        attachment_count,
    ))
}

fn slack_event_dedupe_key(envelope: &serde_json::Value) -> Option<String> {
    if let Some(event_id) = envelope["payload"]["event_id"].as_str() {
        if !event_id.is_empty() {
            return Some(format!("event:{event_id}"));
        }
    }

    let event = &envelope["payload"]["event"];
    let event_type = event["type"].as_str().unwrap_or("");
    let channel = event["channel"]
        .as_str()
        .or_else(|| event["item"]["channel"].as_str())
        .unwrap_or("");
    let ts = event["ts"]
        .as_str()
        .or_else(|| event["event_ts"].as_str())
        .or_else(|| event["item"]["ts"].as_str())
        .unwrap_or("");
    let actor = event["user"]
        .as_str()
        .or_else(|| event["bot_id"].as_str())
        .unwrap_or("");

    if event_type.is_empty() || channel.is_empty() || ts.is_empty() {
        return None;
    }

    Some(format!(
        "event-fallback:{event_type}:{channel}:{ts}:{actor}"
    ))
}

fn recovered_slack_message(
    channel_id: &str,
    message: &serde_json::Value,
) -> Option<RecoveredMessage> {
    let message_ts = message["ts"].as_str()?;
    let sender_id = message["user"]
        .as_str()
        .or_else(|| message["bot_id"].as_str())
        .map(ToOwned::to_owned);
    let attachment_count = message["files"].as_array().map_or(0, Vec::len)
        + message["attachments"].as_array().map_or(0, Vec::len);
    Some(RecoveredMessage {
        channel_id: channel_id.to_string(),
        thread_id: message["thread_ts"].as_str().map(ToOwned::to_owned),
        message_id: message_ts.to_string(),
        sender_id,
        sender_name: None,
        timestamp: Some(crate::timestamp::slack_ts_to_iso8601(message_ts)),
        content: message["text"].as_str().unwrap_or_default().to_string(),
        attachment_count,
        relations: Vec::new(),
    })
}

fn slack_response_messages(response: &serde_json::Value) -> Vec<serde_json::Value> {
    let mut messages = response["messages"].as_array().cloned().unwrap_or_default();
    messages.sort_by(|left, right| {
        left["ts"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["ts"].as_str().unwrap_or_default())
    });
    messages
}

#[allow(clippy::too_many_arguments)]
fn add_slack_window(
    collector: &mut ContextCollector<'_>,
    channel_id: &str,
    mut messages: Vec<serde_json::Value>,
    target_ts: &str,
    before_limit: usize,
    after_limit: usize,
    target_relation: Option<&str>,
    neighbor_relation: &str,
) -> bool {
    messages.sort_by(|left, right| {
        left["ts"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["ts"].as_str().unwrap_or_default())
    });
    let target_index = messages
        .iter()
        .position(|message| message["ts"].as_str() == Some(target_ts));
    let insertion_index = target_index.unwrap_or_else(|| {
        messages
            .iter()
            .position(|message| message["ts"].as_str().is_some_and(|ts| ts > target_ts))
            .unwrap_or(messages.len())
    });
    let before_start = insertion_index.saturating_sub(before_limit);
    for message in &messages[before_start..insertion_index] {
        if let Some(recovered) = recovered_slack_message(channel_id, message) {
            collector.add(recovered, neighbor_relation);
        }
    }

    if let (Some(index), Some(relation)) = (target_index, target_relation) {
        if let Some(recovered) = recovered_slack_message(channel_id, &messages[index]) {
            collector.add(recovered, relation);
        }
    }

    let after_start = target_index.map_or(insertion_index, |index| index + 1);
    let after_end = (after_start + after_limit).min(messages.len());
    for message in &messages[after_start..after_end] {
        if let Some(recovered) = recovered_slack_message(channel_id, message) {
            collector.add(recovered, neighbor_relation);
        }
    }
    target_index.is_some()
}

#[allow(clippy::too_many_arguments)]
fn add_complete_slack_after_window(
    collector: &mut ContextCollector<'_>,
    channel_id: &str,
    response: &serde_json::Value,
    after_limit: usize,
    neighbor_relation: &str,
    failure_operation: &str,
    source_ref: &str,
) {
    if after_limit == 0 {
        return;
    }
    if response["has_more"].as_bool() != Some(false) {
        collector.failure(
            failure_operation,
            "window_truncated",
            Some(source_ref.to_string()),
        );
        return;
    }

    for message in slack_response_messages(response)
        .into_iter()
        .take(after_limit)
    {
        if let Some(recovered) = recovered_slack_message(channel_id, &message) {
            collector.add(recovered, neighbor_relation);
        }
    }
}

async fn recover_slack_link(
    collector: &mut ContextCollector<'_>,
    adapter: &SlackAdapter,
    link: &SlackMessageLink,
    config: &ContextRecoveryConfig,
) {
    let source_ref = format!("slack:{}:{}", link.channel_id, link.message_ts);
    if let Some(thread_ts) = &link.thread_ts {
        let fetch_limit = config
            .history_limit
            .saturating_mul(4)
            .clamp(50, 200)
            .to_string();
        match adapter
            .api_get(
                "conversations.replies",
                &[
                    ("channel", link.channel_id.as_str()),
                    ("ts", thread_ts.as_str()),
                    ("limit", fetch_limit.as_str()),
                    ("inclusive", "true"),
                ],
            )
            .await
        {
            Ok(response) => {
                let messages = slack_response_messages(&response);
                let root = messages
                    .iter()
                    .find(|message| message["ts"].as_str() == Some(thread_ts.as_str()))
                    .and_then(|message| recovered_slack_message(&link.channel_id, message));
                if let Some(root) = root {
                    collector.add(root, "thread_root");
                } else {
                    collector.failure(
                        "thread_root",
                        "target_not_found",
                        Some(format!("slack:{}:{thread_ts}", link.channel_id)),
                    );
                }
                let found = add_slack_window(
                    collector,
                    &link.channel_id,
                    messages,
                    &link.message_ts,
                    config.link_neighbors,
                    config.link_neighbors,
                    Some("linked_target"),
                    "linked_neighbor",
                );
                let truncated = response["has_more"].as_bool() == Some(true);
                if !found {
                    let code = if truncated {
                        "window_truncated"
                    } else {
                        "target_not_found"
                    };
                    collector.failure("linked_target", code, Some(source_ref));
                } else if truncated {
                    collector.failure("linked_neighbors", "window_truncated", Some(source_ref));
                }
            }
            Err(error) => {
                debug!(
                    channel_id = link.channel_id,
                    message_ts = link.message_ts,
                    error = %error,
                    "Slack context recovery could not fetch linked thread"
                );
                collector.failure("linked_target", "api_error", Some(source_ref));
            }
        }
        return;
    }

    match adapter
        .api_get(
            "conversations.history",
            &[
                ("channel", link.channel_id.as_str()),
                ("oldest", link.message_ts.as_str()),
                ("latest", link.message_ts.as_str()),
                ("inclusive", "true"),
                ("limit", "1"),
            ],
        )
        .await
    {
        Ok(response) => {
            let found = add_slack_window(
                collector,
                &link.channel_id,
                slack_response_messages(&response),
                &link.message_ts,
                0,
                0,
                Some("linked_target"),
                "linked_neighbor",
            );
            if !found {
                collector.failure("linked_target", "target_not_found", Some(source_ref));
                return;
            }
        }
        Err(error) => {
            debug!(
                channel_id = link.channel_id,
                message_ts = link.message_ts,
                error = %error,
                "Slack context recovery could not fetch linked target"
            );
            collector.failure("linked_target", "api_error", Some(source_ref));
            return;
        }
    }

    if config.link_neighbors > 0 {
        let neighbor_limit = config.link_neighbors.to_string();
        let before_params = [
            ("channel", link.channel_id.as_str()),
            ("latest", link.message_ts.as_str()),
            ("inclusive", "false"),
            ("limit", neighbor_limit.as_str()),
        ];
        match adapter
            .api_get("conversations.history", &before_params)
            .await
        {
            Ok(response) => {
                for message in slack_response_messages(&response) {
                    if let Some(recovered) = recovered_slack_message(&link.channel_id, &message) {
                        collector.add(recovered, "linked_neighbor");
                    }
                }
            }
            Err(error) => {
                debug!(
                    channel_id = link.channel_id,
                    message_ts = link.message_ts,
                    direction = "before",
                    error = %error,
                    "Slack context recovery could not fetch linked neighbors"
                );
                collector.failure("linked_neighbors", "api_error", Some(source_ref.clone()));
            }
        }

        let after_params = [
            ("channel", link.channel_id.as_str()),
            ("oldest", link.message_ts.as_str()),
            ("inclusive", "false"),
            ("limit", SLACK_CONTEXT_AFTER_FETCH_LIMIT),
        ];
        match adapter
            .api_get("conversations.history", &after_params)
            .await
        {
            Ok(response) => add_complete_slack_after_window(
                collector,
                &link.channel_id,
                &response,
                config.link_neighbors,
                "linked_neighbor",
                "linked_neighbors",
                &source_ref,
            ),
            Err(error) => {
                debug!(
                    channel_id = link.channel_id,
                    message_ts = link.message_ts,
                    direction = "after",
                    error = %error,
                    "Slack context recovery could not fetch linked neighbors"
                );
                collector.failure("linked_neighbors", "api_error", Some(source_ref));
            }
        }
    }
}

async fn recover_slack_context(
    event: &serde_json::Value,
    adapter: &SlackAdapter,
    config: &ContextRecoveryConfig,
    allow_all_channels: bool,
    allowed_channels: &HashSet<String>,
) -> Option<RecoveredContext> {
    if !config.enabled {
        return None;
    }
    let channel_id = event["channel"].as_str()?;
    let message_ts = event["ts"].as_str()?;
    if config.settle_delay_ms > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(config.settle_delay_ms)).await;
    }

    let mut collector = ContextCollector::new(config);
    if let Some(thread_ts) = event["thread_ts"].as_str() {
        let fetch_limit = config
            .history_limit
            .saturating_mul(4)
            .clamp(50, 200)
            .to_string();
        match adapter
            .api_get(
                "conversations.replies",
                &[
                    ("channel", channel_id),
                    ("ts", thread_ts),
                    ("limit", fetch_limit.as_str()),
                    ("inclusive", "true"),
                ],
            )
            .await
        {
            Ok(response) => {
                let messages = slack_response_messages(&response);
                let root = messages
                    .iter()
                    .find(|message| message["ts"].as_str() == Some(thread_ts))
                    .and_then(|message| recovered_slack_message(channel_id, message));
                if let Some(root) = root {
                    collector.add(root, "thread_root");
                } else {
                    collector.failure(
                        "thread_root",
                        "target_not_found",
                        Some(format!("slack:{channel_id}:{thread_ts}")),
                    );
                }
                let before_limit = config.history_limit.div_ceil(2);
                let after_limit = config.history_limit / 2;
                let found = add_slack_window(
                    &mut collector,
                    channel_id,
                    messages,
                    message_ts,
                    before_limit,
                    after_limit,
                    None,
                    "current_window",
                );
                if response["has_more"].as_bool() == Some(true) {
                    collector.failure(
                        "current_window",
                        "window_truncated",
                        Some(format!("slack:{channel_id}:{message_ts}")),
                    );
                } else if !found {
                    collector.failure(
                        "current_window",
                        "target_not_found",
                        Some(format!("slack:{channel_id}:{message_ts}")),
                    );
                }
            }
            Err(error) => {
                debug!(
                    channel_id,
                    thread_ts,
                    error = %error,
                    "Slack context recovery could not fetch current thread"
                );
                collector.failure(
                    "current_window",
                    "api_error",
                    Some(format!("slack:{channel_id}:{message_ts}")),
                );
            }
        }
    } else {
        let before_limit = config.history_limit.div_ceil(2);
        let after_limit = config.history_limit / 2;
        if before_limit > 0 {
            let before_limit = before_limit.to_string();
            let before_params = [
                ("channel", channel_id),
                ("latest", message_ts),
                ("inclusive", "false"),
                ("limit", before_limit.as_str()),
            ];
            match adapter
                .api_get("conversations.history", &before_params)
                .await
            {
                Ok(response) => {
                    for message in slack_response_messages(&response) {
                        if let Some(recovered) = recovered_slack_message(channel_id, &message) {
                            collector.add(recovered, "current_window");
                        }
                    }
                }
                Err(error) => {
                    debug!(
                        channel_id,
                        message_ts,
                        direction = "before",
                        error = %error,
                        "Slack context recovery could not fetch current window"
                    );
                    collector.failure(
                        "current_window",
                        "api_error",
                        Some(format!("slack:{channel_id}:{message_ts}")),
                    );
                }
            }
        }
        if after_limit > 0 {
            let after_params = [
                ("channel", channel_id),
                ("oldest", message_ts),
                ("inclusive", "false"),
                ("limit", SLACK_CONTEXT_AFTER_FETCH_LIMIT),
            ];
            match adapter
                .api_get("conversations.history", &after_params)
                .await
            {
                Ok(response) => add_complete_slack_after_window(
                    &mut collector,
                    channel_id,
                    &response,
                    after_limit,
                    "current_window",
                    "current_window",
                    &format!("slack:{channel_id}:{message_ts}"),
                ),
                Err(error) => {
                    debug!(
                        channel_id,
                        message_ts,
                        direction = "after",
                        error = %error,
                        "Slack context recovery could not fetch current window"
                    );
                    collector.failure(
                        "current_window",
                        "api_error",
                        Some(format!("slack:{channel_id}:{message_ts}")),
                    );
                }
            }
        }
    }

    let links = slack_message_links(
        event["text"].as_str().unwrap_or_default(),
        config.link_limit,
    );
    let workspace_host = if links.is_empty() {
        None
    } else {
        adapter.get_workspace_host().await
    };
    for link in links {
        if workspace_host != Some(link.workspace.as_str()) {
            collector.failure(
                "linked_target",
                if workspace_host.is_some() {
                    "disallowed_workspace"
                } else {
                    "workspace_unverified"
                },
                Some(format!("slack:{}:{}", link.channel_id, link.message_ts)),
            );
            continue;
        }
        if !allow_all_channels && !allowed_channels.contains(&link.channel_id) {
            collector.failure(
                "linked_target",
                "disallowed_target",
                Some(format!("slack:{}:{}", link.channel_id, link.message_ts)),
            );
            continue;
        }
        recover_slack_link(&mut collector, adapter, &link, config).await;
    }

    collector.finish()
}

/// Call apps.connections.open to get a WebSocket URL for Socket Mode.
async fn get_socket_mode_url(app_token: &str) -> Result<String> {
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{SLACK_API}/apps.connections.open"))
        .header("Authorization", format!("Bearer {app_token}"))
        .header("Content-Type", "application/x-www-form-urlencoded")
        .send()
        .await?;
    let json: serde_json::Value = resp.json().await?;
    if json["ok"].as_bool() != Some(true) {
        let err = json["error"].as_str().unwrap_or("unknown");
        return Err(anyhow!("apps.connections.open: {err}"));
    }
    json["url"]
        .as_str()
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow!("no url in apps.connections.open response"))
}

/// The thread a message event belongs to, for keeping its messages in order:
/// the thread it was posted in, or the thread it starts.
fn arrival_key(event: &serde_json::Value) -> String {
    let channel = event["channel"].as_str().unwrap_or("");
    let thread = event["thread_ts"]
        .as_str()
        .or_else(|| event["ts"].as_str())
        .unwrap_or("");
    format!("{channel}:{thread}")
}

#[allow(clippy::too_many_arguments)]
async fn handle_message(
    event: &serde_json::Value,
    adapter: &Arc<SlackAdapter>,
    bot_token: &str,
    allow_all_channels: bool,
    allow_all_users: bool,
    allowed_channels: &HashSet<String>,
    allowed_users: &HashSet<String>,
    stt_config: &SttConfig,
    context_recovery: &ContextRecoveryConfig,
    inbound_attachment_content_blocks: bool,
    dispatcher: &Arc<crate::dispatch::Dispatcher>,
    mut audit: IngressAuditGuard,
) {
    let channel_id = match event["channel"].as_str() {
        Some(ch) => ch.to_string(),
        None => {
            audit.finish(IngressDecision::MalformedEvent);
            return;
        }
    };
    // Bot messages may lack "user" field — fall back to "bot_id" as sender identifier
    let user_id = match event["user"].as_str().or_else(|| event["bot_id"].as_str()) {
        Some(u) => u.to_string(),
        None => {
            audit.finish(IngressDecision::MalformedEvent);
            return;
        }
    };
    let is_bot_msg =
        event["bot_id"].is_string() || event["subtype"].as_str() == Some("bot_message");
    let text = match event["text"].as_str() {
        Some(t) => t.to_string(),
        None => {
            audit.finish(IngressDecision::MalformedEvent);
            return;
        }
    };
    let ts = match event["ts"].as_str() {
        Some(ts) => ts.to_string(),
        None => {
            audit.finish(IngressDecision::MalformedEvent);
            return;
        }
    };
    let thread_ts = event["thread_ts"].as_str().map(|s| s.to_string());

    // Check allowed channels
    if !allow_all_channels && !allowed_channels.contains(&channel_id) {
        audit.finish(IngressDecision::ChannelDenied);
        return;
    }

    // Check allowed users — skip for bot messages (they go through trusted_bot_ids instead)
    if !is_bot_msg && !allow_all_users && !allowed_users.contains(&user_id) {
        tracing::info!(user_id, "denied Slack user, ignoring");
        audit.finish(IngressDecision::UserDenied);
        let msg_ref = MessageRef {
            channel: ChannelRef {
                platform: "slack".into(),
                channel_id: channel_id.clone(),
                thread_id: thread_ts.clone(),
                parent_id: None,
                origin_event_id: None,
            },
            message_id: ts.clone(),
        };
        let _ = adapter.add_reaction(&msg_ref, "🚫").await;
        return;
    }

    // Resolve mentions: strip only this bot's own trigger mention so the LLM
    // can still @-mention other users in its reply.
    let bot_id = adapter.get_bot_user_id().await;
    let prompt = resolve_slack_mentions(&text, bot_id);

    // Process file attachments (images, audio)
    let files = event["files"].as_array();
    let has_files = files.is_some_and(|f| !f.is_empty());

    if prompt.is_empty() && (!has_files || !inbound_attachment_content_blocks) {
        audit.finish(IngressDecision::EmptyContent);
        return;
    }

    // Match Discord's attachment-count guard while allowing files of any size.
    const TEXT_FILE_COUNT_CAP: u32 = 5;

    let mut extra_blocks = Vec::new();
    let mut echo_entries: Vec<crate::stt::EchoEntry> = Vec::new();
    let mut text_file_count: u32 = 0;
    let mut failed_image_files: Vec<String> = Vec::new();

    if inbound_attachment_content_blocks {
        if let Some(files) = files {
            for file in files {
                let mimetype_raw = file["mimetype"].as_str().unwrap_or("");
                let mimetype = strip_mime_params(mimetype_raw);
                let filename = file["name"].as_str().unwrap_or("file");
                let size = file["size"].as_u64().unwrap_or(0);
                // Slack private files require Bearer token to download
                let url = slack_file_download_url(file);

                if url.is_empty() {
                    continue;
                }

                if media::is_audio_mime(mimetype) {
                    if stt_config.enabled {
                        match media::download_and_transcribe(
                            url,
                            filename,
                            mimetype,
                            size,
                            stt_config,
                            Some(bot_token),
                        )
                        .await
                        {
                            Some(transcript) => {
                                debug!(
                                    filename,
                                    chars = transcript.len(),
                                    "voice transcript injected"
                                );
                                extra_blocks.insert(
                                    0,
                                    ContentBlock::Text {
                                        text: format!("[Voice message transcript]: {transcript}"),
                                    },
                                );
                                echo_entries.push(crate::stt::EchoEntry::Success(transcript));
                            }
                            None => {
                                warn!(filename, "STT failed for voice attachment");
                                echo_entries.push(crate::stt::EchoEntry::Failed);
                            }
                        }
                    } else {
                        debug!(filename, "skipping audio attachment (STT disabled)");
                        let msg_ref = MessageRef {
                            channel: ChannelRef {
                                platform: "slack".into(),
                                channel_id: channel_id.clone(),
                                thread_id: thread_ts.clone(),
                                parent_id: None,
                                origin_event_id: None,
                            },
                            message_id: ts.clone(),
                        };
                        let _ = adapter.add_reaction(&msg_ref, "🎤").await;
                    }
                } else if media::is_text_file(filename, Some(mimetype)) {
                    if text_file_count >= TEXT_FILE_COUNT_CAP {
                        debug!(
                            filename,
                            count = text_file_count,
                            "text file count cap reached, skipping"
                        );
                        continue;
                    }
                    if let Some((block, _)) =
                        media::download_and_read_text_file(url, filename, size, Some(bot_token))
                            .await
                    {
                        text_file_count += 1;
                        debug!(filename, "adding text file attachment");
                        extra_blocks.push(block);
                    }
                } else {
                    match media::download_and_encode_image(
                        url,
                        Some(mimetype),
                        filename,
                        size,
                        Some(bot_token),
                    )
                    .await
                    {
                        Ok(block) => {
                            debug!(filename, "adding image attachment");
                            extra_blocks.push(block);
                        }
                        Err(media::MediaFetchError::NotAnImage) => {}
                        Err(
                            media::MediaFetchError::UnsupportedResponseType { .. }
                            | media::MediaFetchError::InvalidImageBody { .. },
                        ) => {
                            warn!(
                            filename,
                            "image validation failed; server may have returned non-image content"
                        );
                            failed_image_files.push(filename.to_string());
                        }
                        Err(media::MediaFetchError::ProcessingFailed(ref e)) => {
                            warn!(filename, error = %e, "image post-processing failed");
                            failed_image_files.push(filename.to_string());
                        }
                        Err(media::MediaFetchError::HttpStatus(status))
                            if status.is_client_error() =>
                        {
                            warn!(filename, %status, "image download denied");
                            failed_image_files.push(filename.to_string());
                        }
                        Err(e) => {
                            warn!(filename, error = %e, "image download failed");
                            failed_image_files.push(filename.to_string());
                        }
                    }
                }
            }
        }
    } else if has_files {
        debug!("inbound attachment ContentBlocks disabled; not forwarding Slack files to ACP");
    }

    // Notify user if any images couldn't be processed.
    if !failed_image_files.is_empty() {
        let warn_channel = ChannelRef {
            platform: "slack".into(),
            channel_id: channel_id.clone(),
            thread_id: thread_ts.clone().or_else(|| Some(ts.clone())),
            parent_id: None,
            origin_event_id: None,
        };
        let file_list = failed_image_files
            .iter()
            .map(|n| sanitize_slack_filename(n))
            .collect::<Vec<_>>()
            .join("`, `");
        let msg = format!(
            ":warning: I couldn't process the file(s) you shared (`{file_list}`). \
             This can happen when the bot lacks the `files:read` OAuth scope, \
             or the file format isn't supported (PNG/JPEG/GIF/WebP only)."
        );
        if let Err(e) = adapter.send_message(&warn_channel, &msg).await {
            warn!(error = %e, "failed to send image validation warning to user");
        }
    }

    // Resolve Slack display name (best-effort, fallback to user_id)
    let display_name = adapter
        .resolve_user_name(&user_id)
        .await
        .unwrap_or_else(|| user_id.clone());

    let sender = SenderContext {
        schema: "openab.sender.v1".into(),
        sender_id: user_id.clone(),
        sender_name: display_name.clone(),
        display_name,
        channel: "slack".into(),
        channel_id: channel_id.clone(),
        thread_id: thread_ts.clone(),
        is_bot: is_bot_msg,
        timestamp: Some(crate::timestamp::slack_ts_to_iso8601(&ts)),
        message_id: Some(ts.clone()),
        receiver_id: bot_id.map(|id| id.to_string()),
        recovered_context: recover_slack_context(
            event,
            adapter,
            context_recovery,
            allow_all_channels,
            allowed_channels,
        )
        .await,
    };

    let trigger_msg = MessageRef {
        channel: ChannelRef {
            platform: "slack".into(),
            channel_id: channel_id.clone(),
            thread_id: thread_ts.clone(),
            parent_id: None,
            origin_event_id: None,
        },
        message_id: ts.clone(),
    };

    // Determine thread: if already in a thread, continue it; otherwise start a new thread
    let thread_channel = ChannelRef {
        platform: "slack".into(),
        channel_id: channel_id.clone(),
        thread_id: Some(thread_ts.unwrap_or(ts)),
        parent_id: None,
        origin_event_id: None,
    };

    // Serialize sender context with Slack-native key names so agents calling
    // the Slack API directly see "thread_ts" rather than the generic "thread_id".
    let sender_json = {
        let mut v = serde_json::to_value(&sender).unwrap();
        if let Some(obj) = v.as_object_mut() {
            if let Some(tid) = obj.remove("thread_id") {
                obj.insert("thread_ts".to_string(), tid);
            }
        }
        v.to_string()
    };

    let adapter_dyn: Arc<dyn ChatAdapter> = adapter.clone();
    let other_bot_present = {
        let cache = adapter.multibot_threads.lock().await;
        thread_channel.thread_id.as_deref().is_some_and(|ts| {
            cache
                .get(ts)
                .is_some_and(|inst| inst.elapsed() < adapter.session_ttl)
        })
    };

    // Best-effort echo before the agent reply so the user can verify STT.
    crate::stt::post_echo(
        &adapter_dyn,
        &thread_channel,
        &trigger_msg,
        &echo_entries,
        stt_config,
    )
    .await;

    let thread_id = thread_channel
        .thread_id
        .as_deref()
        .unwrap_or(&thread_channel.channel_id);
    let thread_key = dispatcher.key("slack", thread_id, &sender.sender_id);
    let estimated_tokens = crate::dispatch::estimate_tokens(&prompt, &extra_blocks);
    let buf_msg = crate::dispatch::BufferedMessage {
        sender_json,
        sender_name: sender.sender_name.clone(),
        prompt,
        extra_blocks,
        trigger_msg,
        arrived_at: std::time::Instant::now(),
        estimated_tokens,
        other_bot_present,
        spool_id: None,
        queued: None,
        reset_epoch: None,
    };
    match dispatcher
        .submit(thread_key, thread_channel, adapter_dyn, buf_msg)
        .await
    {
        Ok(()) => audit.finish(IngressDecision::Dispatched),
        Err(e) => {
            audit.finish(IngressDecision::DispatchFailed);
            error!("Slack dispatcher submit error: {e}");
        }
    }
}

/// Strip all occurrences of the bot's own `<@BOT_UID>` or `<@BOT_UID|handle>` mention.
/// Other users' mentions stay intact so the LLM can @-mention them back.
/// If the bot UID isn't known, fall back to returning the text trimmed —
/// safer than stripping all mentions and losing user addressability.
fn resolve_slack_mentions(text: &str, bot_id: Option<&str>) -> String {
    let Some(id) = bot_id else {
        return text.trim().to_string();
    };
    let prefix = format!("<@{id}");
    let mut out = String::with_capacity(text.len());
    let mut s = text;
    while let Some(pos) = s.find(&prefix) {
        let after = &s[pos + prefix.len()..];
        match after.as_bytes().first() {
            Some(b'>') => {
                out.push_str(&s[..pos]);
                s = &after[1..];
            }
            Some(b'|') => {
                if let Some(close) = after.find('>') {
                    out.push_str(&s[..pos]);
                    s = &after[close + 1..];
                } else {
                    out.push_str(&s[..pos + prefix.len()]);
                    s = after;
                }
            }
            _ => {
                out.push_str(&s[..pos + prefix.len()]);
                s = after;
            }
        }
    }
    out.push_str(s);
    out.trim().to_string()
}

/// Pick the best download URL for a Slack file object. `url_private_download`
/// streams the raw bytes; `url_private` is the fallback for older file shapes.
/// Returns `""` when neither is present (caller should skip the file).
fn slack_file_download_url(file: &serde_json::Value) -> &str {
    file["url_private_download"]
        .as_str()
        .or_else(|| file["url_private"].as_str())
        .unwrap_or("")
}

/// Strip MIME parameters so type-detection helpers see the bare media type.
/// Delegates to media::strip_mime_params (single source of truth).
/// Needed because Slack occasionally sends `text/plain; charset=utf-8` and
/// `media::is_text_file` expects the bare form.
fn strip_mime_params(mimetype: &str) -> &str {
    media::strip_mime_params(mimetype)
}

/// Sanitize a filename for safe embedding in a Slack mrkdwn message.
///
/// Ampersands (`&`), backticks (`` ` ``), and angle brackets (`<`, `>`) are escaped.
/// `&` is encoded as `&amp;` first because Slack decodes HTML entities before parsing
/// mrkdwn — a filename like `&lt;@here&gt;` would otherwise round-trip back to
/// `<@here>` and trigger a mention ping. Backticks and angle brackets are Slack
/// mrkdwn delimiters; without escaping, `<!here>` or `` `<@U123>` `` would render
/// as mentions or @-here pings.
pub(crate) fn sanitize_slack_filename(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('`', "'")
        .replace('<', "(")
        .replace('>', ")")
}

/// Returns `true` if `text` contains a Slack user mention for `uid`.
///
/// Accepts both `<@U...>` (bare) and `<@U...|handle>` (labelled) wire forms.
/// Slack (and bots addressing peers) can emit the labelled form; `<@UID>` is
/// not a substring of `<@UID|handle>`, so a bare `contains("<@UID>")` silently
/// misses it.
fn text_mentions_uid(text: &str, uid: &str) -> bool {
    let prefix = format!("<@{uid}");
    text.match_indices(&prefix).any(|(i, _)| {
        matches!(
            text.as_bytes().get(i + prefix.len()),
            Some(b'>') | Some(b'|')
        )
    })
}

fn bot_id_matches_trusted(
    trusted_bot_ids: &HashSet<String>,
    event_bot_id: &str,
    resolved_user_id: Option<&str>,
) -> bool {
    if event_bot_id.is_empty() {
        return false;
    }

    trusted_bot_ids.contains(event_bot_id)
        || resolved_user_id.is_some_and(|uid| trusted_bot_ids.contains(uid))
}

fn slack_api_error_message(method: &str, json: &serde_json::Value) -> String {
    let err = json["error"].as_str().unwrap_or("unknown error");
    let mut message = format!("Slack API {method}: {err}");

    let needed = json["needed"].as_str().filter(|s| !s.is_empty());
    let provided = json["provided"].as_str().filter(|s| !s.is_empty());
    let response_messages = json["response_metadata"]["messages"]
        .as_array()
        .into_iter()
        .flat_map(|messages| messages.iter().filter_map(|message| message.as_str()))
        .filter(|message| !message.is_empty())
        .collect::<Vec<_>>();
    let mut details = Vec::new();
    if let Some(needed) = needed {
        details.push(format!("needed: {needed}"));
    }
    if let Some(provided) = provided {
        details.push(format!("provided: {provided}"));
    }
    if !response_messages.is_empty() {
        details.push(format!("messages: {}", response_messages.join("; ")));
    }
    if !details.is_empty() {
        message.push_str(" (");
        message.push_str(&details.join("; "));
        message.push(')');
    }

    if err == "missing_scope"
        && slack_scope_list_contains(needed.unwrap_or_default(), "files:write")
    {
        message.push_str("; add files:write to Slack Bot Token Scopes and reinstall the app");
    }

    message
}

fn slack_scope_list_contains(scopes: &str, target: &str) -> bool {
    scopes.split(',').any(|scope| scope.trim() == target)
}

fn slack_upload_thread_ts<'a>(
    channel_thread_ts: Option<&'a str>,
    reply_to_message_id: Option<&'a str>,
) -> Option<&'a str> {
    channel_thread_ts
        .filter(|ts| !ts.is_empty())
        .or_else(|| reply_to_message_id.filter(|ts| !ts.is_empty()))
}

fn slack_complete_upload_body(
    channel_id: &str,
    thread_ts: Option<&str>,
    content: &str,
    files: &[SlackCompletedUploadFile],
) -> serde_json::Value {
    let uploaded_files: Vec<_> = files
        .iter()
        .map(|file| {
            serde_json::json!({
                "id": file.id,
                "title": file.title,
            })
        })
        .collect();
    let mut body = serde_json::json!({
        "channel_id": channel_id,
        "files": uploaded_files,
    });
    if let Some(thread_ts) = thread_ts.filter(|ts| !ts.is_empty()) {
        body["thread_ts"] = serde_json::Value::String(thread_ts.to_string());
    }
    if !content.is_empty() {
        body["initial_comment"] = serde_json::Value::String(markdown_to_mrkdwn(content));
    }
    body
}

fn extract_slack_file_share_ts<'a>(
    complete_upload_response: &'a serde_json::Value,
    channel_id: &str,
) -> Option<&'a str> {
    if let Some(files) = complete_upload_response["files"].as_array() {
        for file in files {
            if let Some(ts) = extract_slack_file_share_ts_from_file(file, channel_id) {
                return Some(ts);
            }
        }
    }
    extract_slack_file_share_ts_from_file(&complete_upload_response["file"], channel_id)
}

fn extract_slack_file_share_ts_from_file<'a>(
    file: &'a serde_json::Value,
    channel_id: &str,
) -> Option<&'a str> {
    for visibility in ["public", "private"] {
        let Some(shares) = file["shares"][visibility].as_object() else {
            continue;
        };
        if let Some(ts) = shares
            .get(channel_id)
            .and_then(|entries| entries.as_array())
            .and_then(|entries| entries.first())
            .and_then(|entry| entry["ts"].as_str())
        {
            return Some(ts);
        }
        for entries in shares.values() {
            if let Some(ts) = entries
                .as_array()
                .and_then(|entries| entries.first())
                .and_then(|entry| entry["ts"].as_str())
            {
                return Some(ts);
            }
        }
    }
    None
}

/// True only when a Slack non-bot event represents a real user message
/// that should reset the bot-turn counter.
///
/// Many Slack subtypes (pinned_item, channel_name, channel_archive,
/// group_join / group_leave / group_topic / group_purpose, reminder_add,
/// tombstone, …) carry a `user` field so the event loop sees
/// `is_bot == false`, but they represent administrative/system actions,
/// not conversation. Resetting the counter on them would let runaway
/// bot-to-bot loops re-arm whenever any pin / rename / archive happens.
///
/// Mirrors Discord's `MessageType::Regular | InlineReply` + non-empty
/// content gate in `src/discord.rs`. Regression parity for
/// openabdev/openab#497.
fn is_plain_user_message(subtype: &str, text: &str) -> bool {
    if text.is_empty() {
        return false;
    }
    matches!(
        subtype,
        "" | "me_message" | "thread_broadcast" | "file_share",
    )
}

/// Convert Markdown (as output by Claude Code) to Slack mrkdwn format.
fn markdown_to_mrkdwn(text: &str) -> String {
    static BOLD_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\*\*(.+?)\*\*").unwrap());
    static ITALIC_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\*([^*]+?)\*").unwrap());
    static LINK_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\[([^\]]+)\]\(([^)]+)\)").unwrap());
    static HEADING_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"(?m)^#{1,6}\s+(.+)$").unwrap());
    static CODE_BLOCK_LANG_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"```\w+\n").unwrap());

    // Order: bold first (** → placeholder), then italic (* → _), then restore bold
    let text = BOLD_RE.replace_all(text, "\x01$1\x02"); // **bold** → \x01bold\x02
    let text = ITALIC_RE.replace_all(&text, "_${1}_"); // *italic* → _italic_
                                                       // Restore bold: \x01bold\x02 → *bold*
    let text = text.replace(['\x01', '\x02'], "*");
    let text = LINK_RE.replace_all(&text, "<$2|$1>"); // [text](url) → <url|text>
    let text = HEADING_RE.replace_all(&text, "*$1*"); // # heading → *heading*
    let text = CODE_BLOCK_LANG_RE.replace_all(&text, "```\n"); // ```rust → ```
    text.into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::ChatAdapter;
    use serde_json::json;

    fn recovery_config() -> ContextRecoveryConfig {
        ContextRecoveryConfig {
            enabled: true,
            history_limit: 12,
            link_limit: 4,
            link_neighbors: 2,
            max_message_chars: 2_000,
            max_total_chars: 12_000,
            settle_delay_ms: 0,
        }
    }

    #[test]
    fn recovered_message_preserves_thread_and_attachment_count() {
        let message = json!({
            "ts": "1721234567.123456",
            "thread_ts": "1721234000.654321",
            "user": "U123",
            "text": "context",
            "files": [{"id": "F1"}],
            "attachments": [{"id": "A1"}]
        });
        let recovered = recovered_slack_message("C123", &message).unwrap();
        assert_eq!(recovered.message_id, "1721234567.123456");
        assert_eq!(recovered.thread_id.as_deref(), Some("1721234000.654321"));
        assert_eq!(recovered.sender_id.as_deref(), Some("U123"));
        assert_eq!(recovered.attachment_count, 2);
    }

    #[test]
    fn slack_window_selects_target_and_bounded_neighbors() {
        let cfg = recovery_config();
        let mut collector = ContextCollector::new(&cfg);
        let messages = (1..=5)
            .map(|index| {
                json!({
                    "ts": format!("172123400{index}.000001"),
                    "user": "U123",
                    "text": format!("message-{index}")
                })
            })
            .collect();
        assert!(add_slack_window(
            &mut collector,
            "C123",
            messages,
            "1721234003.000001",
            1,
            1,
            Some("linked_target"),
            "linked_neighbor",
        ));
        let context = collector.finish().unwrap();
        let ids: Vec<_> = context
            .messages
            .iter()
            .map(|message| message.message_id.as_str())
            .collect();
        assert_eq!(
            ids,
            vec![
                "1721234002.000001",
                "1721234003.000001",
                "1721234004.000001"
            ]
        );
        assert_eq!(context.messages[1].relations, vec!["linked_target"]);
    }

    #[test]
    fn linked_after_window_does_not_present_distant_messages_when_truncated() {
        let cfg = recovery_config();
        let mut collector = ContextCollector::new(&cfg);
        let response = json!({
            "has_more": true,
            "messages": [
                {"ts": "1721234999.000001", "user": "U123", "text": "distant-20"},
                {"ts": "1721234998.000001", "user": "U123", "text": "distant-19"}
            ]
        });
        add_complete_slack_after_window(
            &mut collector,
            "C123",
            &response,
            2,
            "linked_neighbor",
            "linked_neighbors",
            "slack:C123:1721234000.000001",
        );
        let context = collector.finish().unwrap();
        assert!(context.messages.is_empty());
        assert!(context.incomplete);
        assert_eq!(context.failures[0].operation, "linked_neighbors");
        assert_eq!(context.failures[0].code, "window_truncated");
    }

    #[test]
    fn current_after_window_does_not_present_distant_messages_when_truncated() {
        let cfg = recovery_config();
        let mut collector = ContextCollector::new(&cfg);
        let response = json!({
            "has_more": true,
            "messages": [
                {"ts": "1721234999.000001", "user": "U123", "text": "distant-20"},
                {"ts": "1721234998.000001", "user": "U123", "text": "distant-19"}
            ]
        });
        add_complete_slack_after_window(
            &mut collector,
            "C123",
            &response,
            2,
            "current_window",
            "current_window",
            "slack:C123:1721234000.000001",
        );
        let context = collector.finish().unwrap();
        assert!(context.messages.is_empty());
        assert!(context.incomplete);
        assert_eq!(context.failures[0].operation, "current_window");
        assert_eq!(context.failures[0].code, "window_truncated");
    }

    #[test]
    fn complete_after_window_selects_nearest_messages_in_timestamp_order() {
        let cfg = recovery_config();
        let mut collector = ContextCollector::new(&cfg);
        let response = json!({
            "has_more": false,
            "messages": [
                {"ts": "1721234004.000001", "user": "U123", "text": "after-4"},
                {"ts": "1721234003.000001", "user": "U123", "text": "after-3"},
                {"ts": "1721234002.000001", "user": "U123", "text": "after-2"},
                {"ts": "1721234001.000001", "user": "U123", "text": "after-1"}
            ]
        });
        add_complete_slack_after_window(
            &mut collector,
            "C123",
            &response,
            2,
            "current_window",
            "current_window",
            "slack:C123:1721234000.000001",
        );
        let context = collector.finish().unwrap();
        let ids: Vec<_> = context
            .messages
            .iter()
            .map(|message| message.message_id.as_str())
            .collect();
        assert_eq!(ids, vec!["1721234001.000001", "1721234002.000001"]);
        assert!(!context.incomplete);
    }

    /// Bot's own `<@UID>` trigger mention is stripped.
    #[test]
    fn resolve_mentions_strips_bot_mention() {
        let out = resolve_slack_mentions("<@U1BOT> hello", Some("U1BOT"));
        assert_eq!(out, "hello");
    }

    /// Other users' mentions are preserved so the LLM can address them back —
    /// this is the core fix: the old `strip_slack_mention` wiped all `<@...>`.
    #[test]
    fn resolve_mentions_preserves_other_user_mentions() {
        let out = resolve_slack_mentions("<@U1BOT> say hi to <@U2ALICE>", Some("U1BOT"));
        assert_eq!(out, "say hi to <@U2ALICE>");
    }

    /// Multiple occurrences of the bot mention all get stripped.
    #[test]
    fn resolve_mentions_strips_repeated_bot_mentions() {
        let out = resolve_slack_mentions("<@U1BOT> ping <@U1BOT>", Some("U1BOT"));
        assert_eq!(out, "ping");
    }

    /// When the bot UID is unknown, fall back to preserving the text
    /// (safer than stripping all user mentions).
    #[test]
    fn resolve_mentions_unknown_bot_preserves_all() {
        let out = resolve_slack_mentions("<@U1BOT> hi <@U2ALICE>", None);
        assert_eq!(out, "<@U1BOT> hi <@U2ALICE>");
    }

    /// Labelled form of another user's mention (`<@UID|handle>`) is preserved.
    #[test]
    fn resolve_mentions_preserves_labelled_other_user_mention() {
        let out = resolve_slack_mentions("<@U1BOT> say hi to <@U2ALICE|alice>", Some("U1BOT"));
        assert_eq!(out, "say hi to <@U2ALICE|alice>");
    }

    /// Labelled form `<@UID|handle>` is stripped the same as bare form.
    #[test]
    fn resolve_mentions_strips_labelled_bot_mention() {
        let out = resolve_slack_mentions("<@U1BOT|my-bot> hello", Some("U1BOT"));
        assert_eq!(out, "hello");
    }

    /// Labelled form mid-sentence is stripped and surrounding text preserved.
    #[test]
    fn resolve_mentions_strips_labelled_mid_sentence() {
        let out = resolve_slack_mentions("please ask <@U1BOT|handle> to run", Some("U1BOT"));
        assert_eq!(out, "please ask  to run");
    }

    /// Mixed bare and labelled forms of the same UID in one string are both stripped.
    #[test]
    fn resolve_mentions_strips_mixed_bare_and_labelled() {
        let out = resolve_slack_mentions("<@U1BOT> and <@U1BOT|handle> run", Some("U1BOT"));
        assert_eq!(out, "and  run");
    }

    /// Malformed unclosed `<@UID|label` (no closing `>`) is preserved verbatim.
    #[test]
    fn resolve_mentions_malformed_unclosed_label_preserved() {
        let out = resolve_slack_mentions("ask <@U1BOT|nolabel to run", Some("U1BOT"));
        assert!(out.contains("<@U1BOT"));
    }

    #[test]
    fn resolve_mentions_preserves_longer_uid_prefix() {
        let out = resolve_slack_mentions("<@U1BOTX> hello", Some("U1BOT"));
        assert_eq!(out, "<@U1BOTX> hello");
    }

    #[test]
    fn slack_event_dedupe_key_prefers_payload_event_id() {
        let envelope = json!({
            "payload": {
                "event_id": "Ev123",
                "event": {
                    "type": "message",
                    "channel": "C123",
                    "ts": "111.222",
                    "user": "U123"
                }
            }
        });
        assert_eq!(
            slack_event_dedupe_key(&envelope).as_deref(),
            Some("event:Ev123")
        );
    }

    #[test]
    fn slack_ingress_audit_uses_envelope_fallback_without_content() {
        let envelope = json!({
            "envelope_id": "Ee123",
            "payload": {
                "team_id": "T123",
                "event": {
                    "type": "message",
                    "channel": "C123",
                    "user": "U123",
                    "text": "private message",
                    "files": [{"id": "F1"}]
                }
            }
        });

        let audit = slack_ingress_audit(&envelope);
        let record = audit.snapshot().unwrap();
        assert_eq!(record["event_id"], "Ee123");
        assert_eq!(record["scope_id"], "T123");
        assert_eq!(record["content_chars"], 15);
        assert_eq!(record["attachment_count"], 1);
        assert_eq!(record["route_decision"], "unclassified_drop");
        assert!(record.get("content").is_none());
    }

    #[test]
    fn slack_event_dedupe_key_falls_back_to_message_identity() {
        let envelope = json!({
            "payload": {
                "event": {
                    "type": "message",
                    "channel": "C123",
                    "ts": "111.222",
                    "user": "U123"
                }
            }
        });
        assert_eq!(
            slack_event_dedupe_key(&envelope).as_deref(),
            Some("event-fallback:message:C123:111.222:U123")
        );
    }

    #[test]
    fn duplicate_slack_event_key_rejects_second_seen_event() {
        let envelope = json!({
            "payload": {
                "event_id": "Ev123",
                "event": {
                    "type": "message",
                    "channel": "C123",
                    "ts": "111.222",
                    "user": "U123"
                }
            }
        });
        let mut seen = HashMap::new();
        assert_eq!(duplicate_slack_event_key(&mut seen, &envelope), None);
        assert_eq!(
            duplicate_slack_event_key(&mut seen, &envelope).as_deref(),
            Some("event:Ev123")
        );
    }

    // --- text_mentions_uid tests ---

    #[test]
    fn mentions_uid_bare_form() {
        assert!(text_mentions_uid("<@U123BOT> hello", "U123BOT"));
    }

    #[test]
    fn mentions_uid_labelled_form() {
        assert!(text_mentions_uid("<@U123BOT|my-bot> hello", "U123BOT"));
    }

    #[test]
    fn mentions_uid_labelled_form_mid_sentence() {
        assert!(text_mentions_uid(
            "please ask <@U123BOT|handle> to run",
            "U123BOT"
        ));
    }

    #[test]
    fn mentions_uid_no_match() {
        assert!(!text_mentions_uid("hello world", "U123BOT"));
    }

    #[test]
    fn mentions_uid_no_false_positive_on_uid_prefix() {
        assert!(!text_mentions_uid("<@U123BOT> hello", "U123"));
    }

    #[test]
    fn mentions_uid_second_mention_matches() {
        assert!(text_mentions_uid("<@U999OTHER> and <@U123BOT>", "U123BOT"));
    }

    #[test]
    fn mentions_uid_empty_label_form() {
        assert!(text_mentions_uid("<@U123BOT|> hello", "U123BOT"));
    }

    #[test]
    fn mentions_uid_truncated_no_closing_delimiter() {
        assert!(!text_mentions_uid("<@U123BOT", "U123BOT"));
    }

    // --- is_plain_user_message tests (regression for openabdev/openab#497 parity) ---

    /// Empty message text never counts as a user message (regardless of subtype).
    #[test]
    fn empty_text_is_not_plain_user_message() {
        assert!(!is_plain_user_message("", ""));
        assert!(!is_plain_user_message("me_message", ""));
    }

    /// No subtype + non-empty text = plain user message (the common case).
    #[test]
    fn no_subtype_nonempty_text_is_plain_user_message() {
        assert!(is_plain_user_message("", "hello"));
    }

    /// Whitelisted subtypes with non-empty text are user messages.
    #[test]
    fn whitelisted_subtypes_are_plain_user_messages() {
        assert!(is_plain_user_message("me_message", "waves"));
        assert!(is_plain_user_message("thread_broadcast", "see channel"));
        assert!(is_plain_user_message("file_share", "caption"));
    }

    /// System-ish subtypes (even from real users) are NOT user messages —
    /// resetting the counter on them would let bot-to-bot loops re-arm.
    #[test]
    fn system_subtypes_are_not_plain_user_messages() {
        for subtype in [
            "pinned_item",
            "unpinned_item",
            "channel_name",
            "channel_archive",
            "channel_unarchive",
            "group_join",
            "group_leave",
            "group_topic",
            "group_purpose",
            "reminder_add",
            "tombstone",
        ] {
            assert!(
                !is_plain_user_message(subtype, "some text"),
                "subtype {subtype} must not count as a user message",
            );
        }
    }

    // --- slack_file_download_url tests ---

    /// Prefers url_private_download when both fields are present —
    /// that endpoint always streams raw bytes even for browser-previewed types.
    #[test]
    fn slack_file_url_prefers_download_variant() {
        let file = serde_json::json!({
            "url_private_download": "https://files.slack.com/.../download/log.txt",
            "url_private":          "https://files.slack.com/.../preview/log.txt",
        });
        assert_eq!(
            slack_file_download_url(&file),
            "https://files.slack.com/.../download/log.txt",
        );
    }

    /// Falls back to url_private when url_private_download is absent.
    #[test]
    fn slack_file_url_falls_back_to_private() {
        let file = serde_json::json!({
            "url_private": "https://files.slack.com/.../log.txt",
        });
        assert_eq!(
            slack_file_download_url(&file),
            "https://files.slack.com/.../log.txt",
        );
    }

    /// Externally-backed files with no private URL return empty — caller skips.
    #[test]
    fn slack_file_url_empty_for_external_only() {
        let file = serde_json::json!({
            "external_type": "gdrive",
            "permalink": "https://docs.google.com/...",
        });
        assert_eq!(slack_file_download_url(&file), "");
    }

    // --- sanitize_slack_filename tests ---

    #[test]
    fn sanitize_leaves_normal_filename_unchanged() {
        assert_eq!(sanitize_slack_filename("photo.png"), "photo.png");
        assert_eq!(
            sanitize_slack_filename("my file (1).jpg"),
            "my file (1).jpg"
        );
    }

    #[test]
    fn sanitize_replaces_backtick() {
        assert_eq!(sanitize_slack_filename("file`name.png"), "file'name.png");
    }

    #[test]
    fn sanitize_replaces_angle_brackets() {
        // Angle brackets are Slack mrkdwn delimiters; they must not pass through.
        assert_eq!(sanitize_slack_filename("<@U123>"), "(@U123)");
        assert_eq!(sanitize_slack_filename("<!here>"), "(!here)");
    }

    #[test]
    fn sanitize_combined_injection_attempt() {
        // A filename constructed to inject a Slack @here ping.
        assert_eq!(sanitize_slack_filename("`<!here>`"), "'(!here)'");
    }

    #[test]
    fn sanitize_escapes_ampersand_before_angle_brackets() {
        // Slack mrkdwn decodes HTML entities before markup parsing.
        // "&lt;@here&gt;" would round-trip back to "<@here>" and trigger a mention
        // ping if & is not escaped. The & must be escaped first so downstream
        // Slack entity decoding cannot reconstruct a mrkdwn delimiter.
        assert_eq!(
            sanitize_slack_filename("&lt;@here&gt;"),
            "&amp;lt;@here&amp;gt;"
        );
        assert_eq!(
            sanitize_slack_filename("file&name.png"),
            "file&amp;name.png"
        );
    }

    // --- strip_mime_params tests ---

    /// MIME with charset parameter strips to bare media type.
    #[test]
    fn strip_mime_params_removes_charset() {
        assert_eq!(strip_mime_params("text/plain; charset=utf-8"), "text/plain");
    }

    /// Bare MIME is unchanged.
    #[test]
    fn strip_mime_params_bare_unchanged() {
        assert_eq!(strip_mime_params("image/png"), "image/png");
    }

    /// Empty input is unchanged.
    #[test]
    fn strip_mime_params_empty() {
        assert_eq!(strip_mime_params(""), "");
    }

    /// Surrounding whitespace is trimmed.
    #[test]
    fn strip_mime_params_trims_whitespace() {
        assert_eq!(strip_mime_params("  text/plain  "), "text/plain");
    }

    // --- bot_id_matches_trusted tests ---

    #[test]
    fn trusted_bot_ids_accepts_raw_slack_bot_id() {
        let trusted = HashSet::from(["B123BOT".to_string()]);
        assert!(bot_id_matches_trusted(&trusted, "B123BOT", None));
    }

    #[test]
    fn trusted_bot_ids_accepts_resolved_bot_user_id() {
        let trusted = HashSet::from(["U123BOT".to_string()]);
        assert!(bot_id_matches_trusted(&trusted, "B123BOT", Some("U123BOT")));
    }

    #[test]
    fn trusted_bot_ids_rejects_unknown_bot_when_resolution_fails() {
        let trusted = HashSet::from(["U123BOT".to_string()]);
        assert!(!bot_id_matches_trusted(&trusted, "B999BOT", None));
    }

    #[test]
    fn trusted_bot_ids_rejects_empty_event_bot_id() {
        let trusted = HashSet::from(["".to_string()]);
        assert!(!bot_id_matches_trusted(&trusted, "", None));
    }

    // --- Slack API error formatting tests ---

    #[test]
    fn api_error_message_includes_scope_details_and_upload_hint() {
        let json = serde_json::json!({
            "ok": false,
            "error": "missing_scope",
            "needed": "files:write",
            "provided": "app_mentions:read,chat:write,files:read"
        });

        let message = slack_api_error_message("files.getUploadURLExternal", &json);

        assert!(message.contains("Slack API files.getUploadURLExternal: missing_scope"));
        assert!(message.contains("needed: files:write"));
        assert!(message.contains("provided: app_mentions:read,chat:write,files:read"));
        assert!(message.contains("add files:write to Slack Bot Token Scopes"));
        assert!(message.contains("reinstall the app"));
    }

    #[test]
    fn api_error_message_handles_missing_error_shape() {
        let json = serde_json::json!({ "ok": false });

        assert_eq!(
            slack_api_error_message("chat.postMessage", &json),
            "Slack API chat.postMessage: unknown error"
        );
    }

    #[test]
    fn api_error_message_includes_response_metadata_messages() {
        let json = serde_json::json!({
            "ok": false,
            "error": "invalid_arguments",
            "response_metadata": {
                "messages": [
                    "[ERROR] missing required field: length",
                    "[ERROR] missing required field: filename"
                ]
            }
        });

        let message = slack_api_error_message("files.getUploadURLExternal", &json);

        assert!(message.contains("Slack API files.getUploadURLExternal: invalid_arguments"));
        assert!(message.contains("[ERROR] missing required field: length"));
        assert!(message.contains("[ERROR] missing required field: filename"));
    }

    // --- outbound Slack upload tests ---

    #[test]
    fn upload_thread_ts_prefers_existing_thread() {
        assert_eq!(
            slack_upload_thread_ts(Some("111.000001"), Some("222.000002")),
            Some("111.000001")
        );
    }

    #[test]
    fn upload_thread_ts_falls_back_to_reply_target() {
        assert_eq!(
            slack_upload_thread_ts(None, Some("222.000002")),
            Some("222.000002")
        );
    }

    #[test]
    fn complete_upload_body_sets_channel_thread_comment_and_files() {
        let files = vec![
            SlackCompletedUploadFile {
                id: "F111".into(),
                title: "report.pdf".into(),
            },
            SlackCompletedUploadFile {
                id: "F222".into(),
                title: "chart.png".into(),
            },
        ];
        let body = slack_complete_upload_body("C123", Some("111.000001"), "**done**", &files);

        assert_eq!(body["channel_id"], "C123");
        assert_eq!(body["thread_ts"], "111.000001");
        assert_eq!(body["initial_comment"], "*done*");
        assert_eq!(body["files"][0]["id"], "F111");
        assert_eq!(body["files"][0]["title"], "report.pdf");
        assert_eq!(body["files"][1]["id"], "F222");
        assert_eq!(body["files"][1]["title"], "chart.png");
    }

    #[test]
    fn complete_upload_body_omits_empty_comment_and_thread() {
        let files = vec![SlackCompletedUploadFile {
            id: "F111".into(),
            title: "report.pdf".into(),
        }];
        let body = slack_complete_upload_body("C123", None, "", &files);

        assert!(body.get("thread_ts").is_none());
        assert!(body.get("initial_comment").is_none());
        assert_eq!(body["files"][0]["id"], "F111");
    }

    #[test]
    fn extract_file_share_ts_prefers_target_public_channel() {
        let resp = serde_json::json!({
            "ok": true,
            "files": [{
                "id": "F111",
                "shares": {
                    "public": {
                        "C999": [{ "ts": "999.000009" }],
                        "C123": [{ "ts": "123.000001" }]
                    }
                }
            }]
        });

        assert_eq!(
            extract_slack_file_share_ts(&resp, "C123"),
            Some("123.000001")
        );
    }

    #[test]
    fn extract_file_share_ts_handles_private_share() {
        let resp = serde_json::json!({
            "ok": true,
            "files": [{
                "id": "F111",
                "shares": {
                    "private": {
                        "G123": [{ "ts": "123.000001" }]
                    }
                }
            }]
        });

        assert_eq!(
            extract_slack_file_share_ts(&resp, "G123"),
            Some("123.000001")
        );
    }

    /// Per-thread streaming: ON by default, OFF when another bot is present (#534).
    #[test]
    fn streaming_per_thread() {
        let ttl = std::time::Duration::from_secs(300);
        let adapter = SlackAdapter::new("xoxb-test".into(), ttl, AllowBots::Mentions);

        assert!(
            adapter.use_streaming(false),
            "should stream when no other bot"
        );
        assert!(
            !adapter.use_streaming(true),
            "should NOT stream when other bot present"
        );
    }

    /// Records the prompts dispatched to it, for tests that drive
    /// `handle_message` through a real dispatcher.
    struct RecordingTarget {
        reactions: crate::config::ReactionsConfig,
        prompts: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl crate::dispatch::DispatchTarget for RecordingTarget {
        fn reactions_config(&self) -> &crate::config::ReactionsConfig {
            &self.reactions
        }

        async fn ensure_session(&self, _session_key: &str) -> Result<()> {
            Ok(())
        }

        async fn stream_prompt_blocks(
            &self,
            _adapter: &Arc<dyn ChatAdapter>,
            _session_key: &str,
            content_blocks: Vec<ContentBlock>,
            _thread_channel: &ChannelRef,
            _reactions: Arc<crate::reactions::StatusReactionController>,
            _other_bot_present: bool,
        ) -> Result<()> {
            let text = content_blocks
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<String>();
            self.prompts.lock().unwrap().push(text);
            Ok(())
        }

        async fn steer_prompt_blocks(
            &self,
            _session_key: &str,
            _content_blocks: Vec<ContentBlock>,
        ) -> Result<()> {
            Err(anyhow!("no turn to steer"))
        }
    }

    /// A Slack Web API on a local port that never answers `users.info` for
    /// `held_user` and answers every other call with `ok`. Returns its base URL.
    async fn mock_slack_api(held_user: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 4096];
                    let body_start = loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                        if let Some(i) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&request[..body_start]).to_ascii_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    while request.len() < body_start + length {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let body = String::from_utf8_lossy(&request[body_start..]).into_owned();
                    if head.starts_with("post /users.info") && body.contains(held_user) {
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                        return;
                    }
                    let reply = r#"{"ok":true,"user_id":"UBOT"}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                        reply.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// A user-name lookup that never answers holds up the thread's next
    /// message only until the lookup's deadline: the first message goes on
    /// with the user ID as its name, and both reach the agent once each, in
    /// the order they were received.
    #[tokio::test]
    async fn a_hanging_name_lookup_does_not_hold_up_the_thread() {
        let mut adapter = SlackAdapter::new(
            "xoxb-test".into(),
            std::time::Duration::from_secs(300),
            AllowBots::Mentions,
        );
        adapter.api_base = mock_slack_api("U_HELD").await;
        adapter.api_timeout = std::time::Duration::from_millis(500);
        adapter.user_cache.lock().await.insert(
            "U_KNOWN".into(),
            ("Known".into(), tokio::time::Instant::now()),
        );
        let adapter = Arc::new(adapter);
        let target = Arc::new(RecordingTarget {
            reactions: Default::default(),
            prompts: Default::default(),
        });
        let dispatcher = Arc::new(crate::dispatch::Dispatcher::with_idle_timeout(
            target.clone(),
            1,
            100_000,
            crate::dispatch::BatchGrouping::Thread,
            crate::dispatch::PER_MESSAGE_CONSUMER_IDLE_TIMEOUT,
        ));

        // As the receive loop does: a place in the thread's order, then a task.
        let mut order = crate::dispatch::ArrivalOrder::default();
        for (user, ts, text) in [
            ("U_HELD", "1700000000.000200", "first"),
            ("U_KNOWN", "1700000000.000300", "second"),
        ] {
            let event = json!({
                "type": "message",
                "channel": "C1",
                "user": user,
                "text": text,
                "ts": ts,
                "thread_ts": "1700000000.000100",
            });
            let audit = slack_ingress_audit(&json!({ "payload": { "event": event.clone() } }));
            let mut turn = order.next(arrival_key(&event));
            let (adapter, dispatcher) = (adapter.clone(), dispatcher.clone());
            tokio::spawn(async move {
                turn.wait_for_previous().await;
                handle_message(
                    &event,
                    &adapter,
                    "xoxb-test",
                    true,
                    true,
                    &HashSet::new(),
                    &HashSet::new(),
                    &SttConfig::default(),
                    &ContextRecoveryConfig::default(),
                    true,
                    &dispatcher,
                    audit,
                )
                .await;
                drop(turn);
            });
        }

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while target.prompts.lock().unwrap().len() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "dispatched only {:?}",
                target.prompts.lock().unwrap()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let prompts = target.prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 2, "{prompts:?}");
        assert!(
            prompts[0].contains("first") && prompts[0].contains(r#""sender_name":"U_HELD""#),
            "{prompts:?}"
        );
        assert!(
            prompts[1].contains("second") && prompts[1].contains(r#""sender_name":"Known""#),
            "{prompts:?}"
        );
    }
}
