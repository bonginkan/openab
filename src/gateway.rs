use crate::acp::ContentBlock;
use crate::adapter::{AdapterRouter, ChannelRef, ChatAdapter, MessageRef, SenderContext};
use anyhow::Result;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

/// Timeout for waiting on gateway reply acknowledgement.
const GATEWAY_REPLY_TIMEOUT_SECS: u64 = 5;

// --- Gateway event/reply schemas (mirrors gateway service) ---

#[derive(Clone, Debug, Deserialize)]
struct GatewayEvent {
    #[allow(dead_code)]
    schema: String,
    event_id: String,
    #[allow(dead_code)]
    timestamp: String,
    platform: String,
    channel: GwChannel,
    sender: GwSender,
    content: GwContent,
    #[serde(default)]
    #[allow(dead_code)]
    mentions: Vec<String>,
    message_id: String,
}

#[derive(Clone, Debug, Deserialize)]
struct GwChannel {
    id: String,
    #[serde(rename = "type")]
    channel_type: String,
    thread_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
struct GwSender {
    id: String,
    name: String,
    display_name: String,
    is_bot: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct GwContent {
    #[allow(dead_code)]
    #[serde(rename = "type")]
    content_type: String,
    text: String,
    #[serde(default)]
    attachments: Vec<GwAttachment>,
}

#[derive(Clone, Debug, Deserialize)]
struct GwAttachment {
    #[serde(rename = "type")]
    attachment_type: String,
    filename: String,
    mime_type: String,
    #[serde(default)]
    data: String,
    #[allow(dead_code)]
    size: u64,
    /// Colocate mode: local file path (preferred over base64 `data` when present)
    #[serde(default)]
    path: Option<String>,
}

#[derive(Serialize)]
struct GatewayReply {
    schema: String,
    reply_to: String,
    platform: String,
    channel: ReplyChannel,
    content: ReplyContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    /// When set, the gateway should send this message as a reply/quote to the specified message ID.
    /// Unlike `reply_to` (routing/dedup identifier for the triggering event), this field controls
    /// the visual reply/quote UI on the platform. Falls back to plain send on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    quote_message_id: Option<String>,
}

#[derive(Serialize)]
struct ReplyChannel {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_id: Option<String>,
}

#[derive(Serialize)]
struct ReplyContent {
    #[serde(rename = "type")]
    content_type: String,
    text: String,
}

#[derive(Clone, Debug, Deserialize)]
struct GatewayResponse {
    #[allow(dead_code)]
    schema: String,
    request_id: String,
    success: bool,
    thread_id: Option<String>,
    message_id: Option<String>,
    error: Option<String>,
}

// --- GatewayAdapter: ChatAdapter over WebSocket ---

type PendingRequests = Arc<Mutex<HashMap<String, tokio::sync::oneshot::Sender<GatewayResponse>>>>;
type SharedWsTx = Arc<
    Mutex<
        futures_util::stream::SplitSink<
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
            Message,
        >,
    >,
>;

pub struct GatewayAdapter {
    ws_tx: SharedWsTx,
    pending: PendingRequests,
    platform_name: &'static str,
    streaming: bool,
}

impl GatewayAdapter {
    fn new(
        ws_tx: SharedWsTx,
        pending: PendingRequests,
        platform_name: &'static str,
        streaming: bool,
    ) -> Self {
        Self {
            ws_tx,
            pending,
            platform_name,
            streaming,
        }
    }

    /// Internal helper for send_message / send_message_with_reply.
    async fn send_gateway_reply(
        &self,
        channel: &ChannelRef,
        content: &str,
        quote_message_id: Option<&str>,
    ) -> Result<MessageRef> {
        let req_id = if self.streaming {
            Some(format!("req_{}", uuid::Uuid::new_v4()))
        } else {
            None
        };
        let pending_rx = if let Some(ref id) = req_id {
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.pending.lock().await.insert(id.clone(), tx);
            Some(rx)
        } else {
            None
        };
        let reply = GatewayReply {
            schema: "openab.gateway.reply.v1".into(),
            reply_to: channel.origin_event_id.clone().unwrap_or_default(),
            platform: channel.platform.clone(),
            channel: ReplyChannel {
                id: channel.channel_id.clone(),
                thread_id: channel.thread_id.clone(),
            },
            content: ReplyContent {
                content_type: "text".into(),
                text: content.into(),
            },
            command: None,
            request_id: req_id.clone(),
            quote_message_id: quote_message_id.map(|s| s.to_string()),
        };
        let json = serde_json::to_string(&reply)?;
        if let Err(e) = self.ws_tx.lock().await.send(Message::Text(json)).await {
            if let Some(ref id) = req_id {
                self.pending.lock().await.remove(id);
            }
            return Err(e.into());
        }
        let msg_id = if let (Some(rx), Some(ref id)) = (pending_rx, &req_id) {
            match tokio::time::timeout(
                std::time::Duration::from_secs(GATEWAY_REPLY_TIMEOUT_SECS),
                rx,
            )
            .await
            {
                Ok(Ok(resp)) if resp.success => resp.message_id.unwrap_or_else(|| "gw_sent".into()),
                Ok(Ok(_resp)) => {
                    tracing::warn!(request_id = %id, "gateway replied with failure");
                    "gw_sent".into()
                }
                Ok(Err(_)) => {
                    tracing::warn!(request_id = %id, "gateway response channel closed");
                    "gw_sent".into()
                }
                Err(_) => {
                    tracing::warn!(request_id = %id, "gateway reply timed out");
                    self.pending.lock().await.remove(id);
                    "gw_sent".into()
                }
            }
        } else {
            "gw_sent".into()
        };
        Ok(MessageRef {
            channel: channel.clone(),
            message_id: msg_id,
        })
    }
}

/// Send a fire-and-forget reply via the shared WebSocket (no request-response).
/// Used for slash command responses where we don't need message_id back.
async fn send_fire_and_forget(
    ws_tx: &SharedWsTx,
    channel: &ChannelRef,
    content: &str,
) -> Result<()> {
    let reply = GatewayReply {
        schema: "openab.gateway.reply.v1".into(),
        reply_to: channel.origin_event_id.clone().unwrap_or_default(),
        platform: channel.platform.clone(),
        channel: ReplyChannel {
            id: channel.channel_id.clone(),
            thread_id: channel.thread_id.clone(),
        },
        content: ReplyContent {
            content_type: "text".into(),
            text: content.into(),
        },
        command: None,
        request_id: None,
        quote_message_id: None,
    };
    let json = serde_json::to_string(&reply)?;
    ws_tx.lock().await.send(Message::Text(json)).await?;
    Ok(())
}

/// Handle `/models` or `/agents` text commands for gateway platforms.
/// Returns the response message, or None if the command was not recognized.
///
/// Supported syntax:
///   /model list       — numbered list of available models
///   /model set <name> — switch by exact name or number
///   /models           — alias of /model list
///   /agent list       — numbered list of available agents
///   /agent set <name> — switch by exact name or number
///   /agents           — alias of /agent list
async fn handle_config_command(
    trimmed: &str,
    router: &AdapterRouter,
    thread_key: &str,
) -> Option<String> {
    // Parse command: /model <action> <arg> or /models (alias)
    let (category, label, action, arg) = if trimmed == "/models" {
        ("model", "model", "list", "")
    } else if trimmed == "/agents" {
        ("agent", "agent", "list", "")
    } else if trimmed.starts_with("/model ") {
        let rest = trimmed.strip_prefix("/model ").unwrap().trim();
        let (action, arg) = rest.split_once(' ').unwrap_or((rest, ""));
        ("model", "model", action, arg.trim())
    } else if trimmed.starts_with("/agent ") {
        let rest = trimmed.strip_prefix("/agent ").unwrap().trim();
        let (action, arg) = rest.split_once(' ').unwrap_or((rest, ""));
        ("agent", "agent", action, arg.trim())
    } else if trimmed == "/model" {
        ("model", "model", "list", "")
    } else if trimmed == "/agent" {
        ("agent", "agent", "list", "")
    } else {
        return None;
    };

    // Support both "agent" and "mode" categories (kiro-cli vs cursor-agent)
    let categories: &[&str] = if category == "agent" {
        &["agent", "mode"]
    } else {
        &[category]
    };

    let options = router.pool().get_config_options(thread_key).await;
    let filtered: Vec<_> = options
        .iter()
        .filter(|o| {
            o.category
                .as_deref()
                .is_some_and(|c| categories.contains(&c))
        })
        .collect();

    if filtered.is_empty() {
        return Some(format!(
            "⚠️ No {label} options available. Start a conversation first."
        ));
    }

    // Collect all values with index for numbered list / set-by-number
    let mut all_values: Vec<(String, String, String, bool)> = Vec::new(); // (config_id, value, name, is_current)
    for opt in &filtered {
        for v in &opt.options {
            all_values.push((
                opt.id.clone(),
                v.value.clone(),
                v.name.clone(),
                v.value == opt.current_value,
            ));
        }
    }

    match action {
        "list" => {
            let mut lines = vec![format!("🔧 Available {label}s:")];
            for (i, (_, _, name, is_current)) in all_values.iter().enumerate() {
                let marker = if *is_current { " ✅" } else { "" };
                lines.push(format!("  {}. {}{}", i + 1, name, marker));
            }
            lines.push(format!("\nUsage: /{label} set <number or name>"));
            Some(lines.join("\n"))
        }
        "set" => {
            if arg.is_empty() {
                return Some(format!("Usage: /{label} set <number or name>"));
            }
            // Try number first
            if let Ok(num) = arg.parse::<usize>() {
                if num >= 1 && num <= all_values.len() {
                    let (ref config_id, ref value, ref name, _) = all_values[num - 1];
                    return match router
                        .pool()
                        .set_config_option(thread_key, config_id, value)
                        .await
                    {
                        Ok(_) => Some(format!("✅ Switched to **{name}**")),
                        Err(e) => Some(format!("❌ Failed to switch: {e}")),
                    };
                } else {
                    return Some(format!("⚠️ Invalid number. Use 1–{}.", all_values.len()));
                }
            }
            // Exact match on value or name
            let arg_lower = arg.to_lowercase();
            for (config_id, value, name, _) in &all_values {
                if value.to_lowercase() == arg_lower || name.to_lowercase() == arg_lower {
                    return match router
                        .pool()
                        .set_config_option(thread_key, config_id, value)
                        .await
                    {
                        Ok(_) => Some(format!("✅ Switched to **{name}**")),
                        Err(e) => Some(format!("❌ Failed to switch: {e}")),
                    };
                }
            }
            Some(format!(
                "⚠️ No {label} matching \"{arg}\". Use /{label} list to see options."
            ))
        }
        _ => Some(format!(
            "Unknown action \"{action}\". Usage: /{label} list | /{label} set <name>"
        )),
    }
}

#[async_trait]
impl ChatAdapter for GatewayAdapter {
    fn platform(&self) -> &'static str {
        self.platform_name
    }

    fn message_limit(&self) -> usize {
        4096 // Telegram limit
    }

    async fn send_message(&self, channel: &ChannelRef, content: &str) -> Result<MessageRef> {
        self.send_gateway_reply(channel, content, None).await
    }

    async fn send_message_with_reply(
        &self,
        channel: &ChannelRef,
        content: &str,
        reply_to_message_id: &str,
    ) -> Result<MessageRef> {
        self.send_gateway_reply(channel, content, Some(reply_to_message_id))
            .await
    }

    async fn create_thread(
        &self,
        channel: &ChannelRef,
        _trigger_msg: &MessageRef,
        title: &str,
    ) -> Result<ChannelRef> {
        // Send create_topic command to gateway
        let req_id = format!("req_{}", uuid::Uuid::new_v4());
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending.lock().await.insert(req_id.clone(), tx);

        let reply = GatewayReply {
            schema: "openab.gateway.reply.v1".into(),
            reply_to: String::new(),
            platform: channel.platform.clone(),
            channel: ReplyChannel {
                id: channel.channel_id.clone(),
                thread_id: None,
            },
            content: ReplyContent {
                content_type: "text".into(),
                text: title.into(),
            },
            command: Some("create_topic".into()),
            request_id: Some(req_id.clone()),
            quote_message_id: None,
        };
        let json = serde_json::to_string(&reply)?;
        self.ws_tx.lock().await.send(Message::Text(json)).await?;

        // Wait for response (5s timeout)
        match tokio::time::timeout(std::time::Duration::from_secs(5), rx).await {
            Ok(Ok(resp)) if resp.success => Ok(ChannelRef {
                platform: channel.platform.clone(),
                channel_id: channel.channel_id.clone(),
                thread_id: resp.thread_id,
                parent_id: None,
                origin_event_id: channel.origin_event_id.clone(),
            }),
            Ok(Ok(resp)) => {
                warn!(err = ?resp.error, "create_topic failed, falling back to same channel");
                Ok(channel.clone())
            }
            _ => {
                warn!("create_topic timeout, falling back to same channel");
                self.pending.lock().await.remove(&req_id);
                Ok(channel.clone())
            }
        }
    }

    async fn add_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()> {
        let reply = GatewayReply {
            schema: "openab.gateway.reply.v1".into(),
            reply_to: msg.message_id.clone(),
            platform: msg.channel.platform.clone(),
            channel: ReplyChannel {
                id: msg.channel.channel_id.clone(),
                thread_id: msg.channel.thread_id.clone(),
            },
            content: ReplyContent {
                content_type: "text".into(),
                text: emoji.into(),
            },
            command: Some("add_reaction".into()),
            quote_message_id: None,
            request_id: None,
        };
        let json = serde_json::to_string(&reply)?;
        self.ws_tx.lock().await.send(Message::Text(json)).await?;
        Ok(())
    }

    async fn remove_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()> {
        let reply = GatewayReply {
            schema: "openab.gateway.reply.v1".into(),
            reply_to: msg.message_id.clone(),
            platform: msg.channel.platform.clone(),
            channel: ReplyChannel {
                id: msg.channel.channel_id.clone(),
                thread_id: msg.channel.thread_id.clone(),
            },
            content: ReplyContent {
                content_type: "text".into(),
                text: emoji.into(),
            },
            command: Some("remove_reaction".into()),
            quote_message_id: None,
            request_id: None,
        };
        let json = serde_json::to_string(&reply)?;
        self.ws_tx.lock().await.send(Message::Text(json)).await?;
        Ok(())
    }

    async fn edit_message(&self, msg: &MessageRef, content: &str) -> Result<()> {
        let reply = GatewayReply {
            schema: "openab.gateway.reply.v1".into(),
            reply_to: msg.message_id.clone(),
            platform: msg.channel.platform.clone(),
            channel: ReplyChannel {
                id: msg.channel.channel_id.clone(),
                thread_id: msg.channel.thread_id.clone(),
            },
            content: ReplyContent {
                content_type: "text".into(),
                text: content.into(),
            },
            command: Some("edit_message".into()),
            quote_message_id: None,
            request_id: None,
        };
        let json = serde_json::to_string(&reply)?;
        self.ws_tx.lock().await.send(Message::Text(json)).await?;
        Ok(())
    }

    fn use_streaming(&self, _other_bot_present: bool) -> bool {
        self.streaming
    }
}

// --- Run the gateway adapter (connects to gateway WS, routes events to AdapterRouter) ---

/// Resolved gateway configuration passed to the adapter at startup.
pub struct GatewayParams {
    pub url: String,
    pub platform: String,
    pub token: Option<String>,
    pub bot_username: Option<String>,
    pub allow_all_channels: bool,
    pub allowed_channels: Vec<String>,
    pub allow_all_users: bool,
    pub allowed_users: Vec<String>,
    pub streaming: bool,
    pub stt: crate::config::SttConfig,
    pub inbound_attachment_content_blocks: bool,
}

pub async fn run_gateway_adapter(
    params: GatewayParams,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    dispatcher: Arc<crate::dispatch::Dispatcher>,
    router: Arc<crate::adapter::AdapterRouter>,
) -> Result<()> {
    let platform: &'static str = Box::leak(params.platform.into_boxed_str());

    // Append auth token as query param if configured
    let gateway_url = params.url;
    let bot_username = params.bot_username;
    let allow_all_channels = params.allow_all_channels;
    let allowed_channels = params.allowed_channels;
    let allow_all_users = params.allow_all_users;
    let allowed_users = params.allowed_users;
    let streaming = params.streaming;
    let stt_config = params.stt;
    let inbound_attachment_content_blocks = params.inbound_attachment_content_blocks;

    let connect_url = match &params.token {
        Some(token) => {
            let sep = if gateway_url.contains('?') { "&" } else { "?" };
            format!("{gateway_url}{sep}token={token}")
        }
        None => {
            warn!("gateway.token not set — WebSocket connection is NOT authenticated");
            gateway_url.clone()
        }
    };
    let mut backoff_secs = 1u64;
    const MAX_BACKOFF: u64 = 30;

    loop {
        // Check shutdown before connecting
        if *shutdown_rx.borrow() {
            info!("gateway adapter shutting down");
            return Ok(());
        }

        info!(url = %gateway_url, "connecting to custom gateway");

        let ws_stream = match tokio_tungstenite::connect_async(&connect_url).await {
            Ok((stream, _)) => {
                backoff_secs = 1; // reset on success
                info!("connected to gateway");
                stream
            }
            Err(e) => {
                error!(err = %e, backoff = backoff_secs, "gateway connection failed, retrying");
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown_rx.changed() => { return Ok(()); }
                }
                backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF);
                continue;
            }
        };

        let (ws_tx, mut ws_rx) = ws_stream.split();
        let ws_tx: SharedWsTx = Arc::new(Mutex::new(ws_tx));
        let pending: PendingRequests = Arc::new(Mutex::new(HashMap::new()));
        let adapter: Arc<dyn ChatAdapter> = Arc::new(GatewayAdapter::new(
            ws_tx.clone(),
            pending.clone(),
            platform,
            streaming,
        ));
        let slash_ws_tx = ws_tx.clone(); // for fire-and-forget slash command responses
        let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
        let mut arrival_order = crate::dispatch::ArrivalOrder::default();

        loop {
            tokio::select! {
                    msg = ws_rx.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                let text_str: &str = &text;

                                // Check if it's a response to a pending command
                                if let Ok(resp) = serde_json::from_str::<GatewayResponse>(text_str) {
                                if resp.schema == "openab.gateway.response.v1" {
                                    if let Some(tx) = pending.lock().await.remove(&resp.request_id) {
                                        let _ = tx.send(resp);
                                    }
                                    continue;
                                }
                            }

                            match serde_json::from_str::<GatewayEvent>(text_str) {
                                Ok(event) => {
                                    // TODO: gateway adapters (feishu) do their own bot filtering
                                    // via AllowBots + trusted_bot_ids, but Telegram does not.
                                    // When Feishu lifts the bot-to-bot delivery restriction,
                                    // this guard needs to become adapter-aware (e.g. a field on
                                    // GatewayEvent indicating the adapter already filtered bots).
                                    if event.sender.is_bot {
                                        continue;
                                    }

                                    // Channel allowlist gate
                                    if !allow_all_channels && !allowed_channels.contains(&event.channel.id) {
                                        info!(channel = %event.channel.id, "gateway: channel not in allowed_channels, skipping");
                                        continue;
                                    }

                                    // User allowlist gate
                                    if !allow_all_users && !allowed_users.contains(&event.sender.id) {
                                        info!(sender = %event.sender.id, "gateway: user not in allowed_users, skipping");
                                        continue;
                                    }

                                    // @mention gating: in groups, only respond if bot is mentioned
                                    // DMs (private) and thread replies always pass through
                                    let is_group = event.channel.channel_type == "group"
                                        || event.channel.channel_type == "supergroup";
                                    let in_thread = event.channel.thread_id.is_some();
                                    if is_group && !in_thread {
                                        if let Some(ref bot_name) = bot_username {
                                            let mentioned = event.mentions.iter().any(|m| m == bot_name);
                                            if !mentioned {
                                                continue; // skip non-mentioned group messages
                                            }
                                        }
                                    }

                                    info!(
                                        platform = %event.platform,
                                        sender = %event.sender.name,
                                        channel = %event.channel.id,
                                        "gateway event received"
                                    );

                                    let channel = ChannelRef {
                                        platform: event.platform.clone(),
                                        channel_id: event.channel.id.clone(),
                                        thread_id: event.channel.thread_id.clone(),
                                        parent_id: None,
                                        origin_event_id: Some(event.event_id.clone()),
                                    };

                                    let sender_ctx = SenderContext {
                                        schema: "openab.sender.v1".into(),
                                        sender_id: event.sender.id.clone(),
                                        sender_name: event.sender.name.clone(),
                                        display_name: event.sender.display_name.clone(),
                                        channel: event.channel.channel_type.clone(),
                                        channel_id: event.channel.id.clone(),
                                        thread_id: event.channel.thread_id.clone(),
                                        is_bot: event.sender.is_bot,
                                        // Gateway: use event timestamp if available, else broker receive time
                                        timestamp: Some(if event.timestamp.is_empty() {
                                            crate::timestamp::now_iso8601()
                                        } else {
                                            event.timestamp.clone()
                                        }),
                                        message_id: if event.message_id.is_empty() { None } else { Some(event.message_id.clone()) },
                                        receiver_id: None, // gateway does not yet resolve receiver identity
                                        recovered_context: None,
                                    };
                                    let sender_json = serde_json::to_string(&sender_ctx)
                                        .unwrap_or_default();

                                    let trigger_msg = MessageRef {
                                        channel: channel.clone(),
                                        message_id: event.message_id.clone(),
                                    };

                                    let adapter = adapter.clone();
                                    let prompt = event.content.text.clone();
                                    let sender_name = event.sender.name.clone();
                                    let sender_id = event.sender.id.clone();
                                    let dispatcher = dispatcher.clone();

                                    if prompt.trim().is_empty()
                                        && (!inbound_attachment_content_blocks
                                            || event.content.attachments.is_empty())
                                    {
                                        tracing::debug!(
                                            attachments = event.content.attachments.len(),
                                            "gateway event has no dispatchable text/content"
                                        );
                                        continue;
                                    }

                                    // Convert gateway attachments to ContentBlocks when enabled.
                                    let mut extra_blocks = Vec::new();
                                    if inbound_attachment_content_blocks {
                                        for att in &event.content.attachments {
                                            // Read bytes: prefer file path (colocate), fallback to base64
                                            let bytes_result = if let Some(ref path) = att.path {
                                                tokio::fs::read(path)
                                                    .await
                                                    .map_err(|e| e.to_string())
                                            } else if !att.data.is_empty() {
                                                use base64::Engine;
                                                base64::engine::general_purpose::STANDARD
                                                    .decode(&att.data)
                                                    .map_err(|e| e.to_string())
                                            } else {
                                                Err("no path or data".into())
                                            };

                                            match att.attachment_type.as_str() {
                                                "image" => {
                                                    match bytes_result {
                                                        Ok(bytes) => {
                                                            use base64::Engine;
                                                            let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
                                                            extra_blocks.push(ContentBlock::Image {
                                                                media_type: att.mime_type.clone(),
                                                                data: b64,
                                                            });
                                                        }
                                                        Err(e) => {
                                                            tracing::warn!(filename = %att.filename, error = %e, "gateway image read failed");
                                                        }
                                                    }
                                                }
                                                "text_file" => {
                                                    if let Ok(bytes) = bytes_result {
                                                        let text = String::from_utf8_lossy(&bytes);
                                                        extra_blocks.push(ContentBlock::Text {
                                                            text: format!("```{}\n{}\n```", att.filename, text),
                                                        });
                                                    }
                                                }
                                                "audio" if stt_config.enabled => {
                                                    match bytes_result {
                                                        Ok(bytes) => {
                                                            match crate::stt::transcribe(
                                                                &crate::media::HTTP_CLIENT,
                                                                &stt_config,
                                                                bytes,
                                                                att.filename.clone(),
                                                                &att.mime_type,
                                                            )
                                                            .await
                                                            {
                                                                Some(transcript) => {
                                                                    extra_blocks.push(ContentBlock::Text {
                                                                        text: format!("[Voice message transcript]: {transcript}"),
                                                                    });
                                                                }
                                                                None => {
                                                                    tracing::warn!(filename = %att.filename, "gateway audio STT failed");
                                                                    extra_blocks.push(ContentBlock::Text {
                                                                        text: format!(
                                                                            "[Voice message — transcription failed for {}]",
                                                                            att.filename
                                                                        ),
                                                                    });
                                                                }
                                                            }
                                                        }
                                                        Err(e) => {
                                                            tracing::warn!(filename = %att.filename, error = %e, "gateway audio read failed");
                                                            extra_blocks.push(ContentBlock::Text {
                                                                text: format!(
                                                                    "[Voice message — read failed for {}]",
                                                                    att.filename
                                                                ),
                                                            });
                                                        }
                                                    }
                                                }
                                                "audio" => {
                                                    tracing::debug!(filename = %att.filename, "audio attachment skipped — STT not enabled");
                                                }
                                                _ => {}
                                            }
                                        }
                                    } else if !event.content.attachments.is_empty() {
                                        tracing::debug!(
                                            attachments = event.content.attachments.len(),
                                            "inbound attachment ContentBlocks disabled; not forwarding gateway attachments to ACP"
                                        );
                                    }

                                    // Slash command interception for gateway platforms
                                    // (Feishu/LINE/Telegram don't have native slash commands)
                                    // Use fire-and-forget send — slash command responses don't
                                    // need message_id for streaming edits.
                                    let trimmed = prompt.trim();
                                    if trimmed == "/reset" {
                                        let thread_id_str = event.channel.thread_id.as_deref().unwrap_or(&event.channel.id);
                                        let thread_key = format!("{}:{}", event.platform, thread_id_str);
                                        // Hold the thread's later messages first, so none reaches the
                                        // session being reset, then reset off this loop, so responses
                                        // and messages for other threads keep being handled.
                                        let hold = router.pool().hold_for_reset(&thread_key);
                                        let dropped = dispatcher.cancel_buffered_thread(event.platform.as_str(), thread_id_str);
                                        let pool = Arc::clone(router.pool());
                                        let ws_tx = slash_ws_tx.clone();
                                        tasks.spawn(async move {
                                            // Fire-and-forget reply, so no deadline applies to it; a reset
                                            // that ran out of time is reported as such.
                                            let result = pool.reset_session(&thread_key).await;
                                            drop(hold);
                                            let timeout = result.as_ref().err().and_then(|e| e.downcast_ref::<crate::acp::pool::ResetTimeout>());
                                            let msg = match (timeout, &result, dropped) {
                                                (Some(timeout), _, n) => timeout.reply(n),
                                                (None, Ok(()), 0) => "🔄 Session reset. Start a new conversation!".to_string(),
                                                (None, Ok(()), n) => format!("🔄 Session reset. Dropped {n} buffered message(s). Start a new conversation!"),
                                                (None, Err(_), 0) => "⚠️ No active session to reset.".to_string(),
                                                (None, Err(_), n) => format!("🔄 Dropped {n} buffered message(s). No active session to reset."),
                                            };
                                            let _ = send_fire_and_forget(&ws_tx, &channel, &msg).await;
                                        });
                                        continue;
                                    }
                                    if trimmed == "/cancel" {
                                        let thread_key = format!("{}:{}", event.platform, event.channel.thread_id.as_deref().unwrap_or(&event.channel.id));
                                        let msg = match router.pool().cancel_session(&thread_key).await {
                                            Ok(()) => "🛑 Cancel signal sent.".to_string(),
                                            Err(e) => format!("⚠️ {e}"),
                                        };
                                        let _ = send_fire_and_forget(&slash_ws_tx, &channel, &msg).await;
                                        continue;
                                    }
                                    {
                                        let thread_key = format!("{}:{}", event.platform, event.channel.thread_id.as_deref().unwrap_or(&event.channel.id));
                                        if let Some(msg) = handle_config_command(trimmed, &router, &thread_key).await {
                                            let _ = send_fire_and_forget(&slash_ws_tx, &channel, &msg).await;
                                            continue;
                                        }
                                    }

                                    let thread_id_str = event.channel.thread_id.as_deref().unwrap_or(&event.channel.id);
                                    let mut turn = arrival_order.next(format!("{}:{}", event.platform, thread_id_str));
                                    // Taken on receipt, so a `/reset` received after this message
                                    // drops it.
                                    let mut reset_epoch = Some(dispatcher.reset_epoch(&event.platform, thread_id_str));
                                    tasks.spawn(async move {
                                        turn.wait_for_previous().await;
                                        // If supergroup with no thread_id, create a forum topic
                                        let thread_channel = if event.channel.channel_type == "supergroup"
                                            && channel.thread_id.is_none()
                                        {
                                            let title = crate::format::shorten_thread_name(&prompt);
                                            match adapter.create_thread(&channel, &trigger_msg, &title).await {
                                                Ok(tc) => tc,
                                                Err(e) => {
                                                    warn!("create_thread failed, using channel: {e}");
                                                    channel.clone()
                                                }
                                            }
                                        } else {
                                            channel.clone()
                                        };
                                        // A topic created for this message cannot predate a reset of
                                        // it. Without one (the creation failed or timed out) the
                                        // message stays in the channel, under the channel's epoch.
                                        if thread_channel.thread_id.is_some() && channel.thread_id.is_none() {
                                            reset_epoch = None;
                                        }

                                        let thread_id = thread_channel
                                            .thread_id
                                            .as_deref()
                                            .unwrap_or(&thread_channel.channel_id);
                                        let thread_key = dispatcher.key(
                                            &thread_channel.platform,
                                            thread_id,
                                            &sender_id,
                                        );
                                        let estimated_tokens =
                                            crate::dispatch::estimate_tokens(&prompt, &extra_blocks);
                                        let buf_msg = crate::dispatch::BufferedMessage {
                                            sender_json,
                                            sender_name,
                                            prompt,
                                            extra_blocks,
                                            trigger_msg,
                                            arrived_at: std::time::Instant::now(),
                                            estimated_tokens,
                                            // TODO: implement gateway multibot detection
                                            other_bot_present: false,
                                            spool_id: None,
                                            queued: None,
                                            reset_epoch,
                                        };
                                        #[cfg(all(test,unix))]
                                        let review9_third = buf_msg.prompt.contains("review9B3");
                                        if let Err(e) = dispatcher
                                            .submit(thread_key, thread_channel, adapter, buf_msg)
                                            .await
                                        {
                                            error!("gateway dispatcher submit error: {e}");
                                        }
                                        #[cfg(all(test,unix))]
                                        if review9_third {
                                            crate::dispatch::REVIEW9_STAGE.store(2, std::sync::atomic::Ordering::SeqCst);
                                        }
                                        drop(turn);
                                    });
                                }
                                Err(e) => warn!("invalid gateway event: {e}"),
                            }
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            warn!("gateway WebSocket closed, will reconnect");
                            break;
                        }
                        Some(Err(e)) => {
                            error!("gateway WebSocket error: {e}, will reconnect");
                            break;
                        }
                        _ => {}
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("gateway adapter shutting down, waiting for {} in-flight tasks", tasks.len());
                        while tasks.join_next().await.is_some() {}
                        return Ok(());
                    }
                }
            }
        } // inner loop — break here means reconnect

        // Drain in-flight tasks before reconnecting
        while tasks.join_next().await.is_some() {}

        warn!(backoff = backoff_secs, "reconnecting to gateway");
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)) => {}
            _ = shutdown_rx.changed() => { return Ok(()); }
        }
        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF);
    } // outer reconnect loop
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::acp::pool::tests::{
        fake_pool, hold_start_lock, stdin_of, stop_active, wait_for_log,
    };
    use std::time::Duration;

    type ServerWs = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

    /// Runs the gateway adapter against a local WebSocket server standing in
    /// for the gateway, with agents from `pool`. Returns the server's end.
    async fn connect(
        pool: Arc<crate::acp::SessionPool>,
        dir: &std::path::Path,
        immediate_steer: bool,
        max_buffered_messages: usize,
    ) -> (ServerWs, tokio::sync::watch::Sender<bool>) {
        connect_grouped(
            pool,
            dir,
            immediate_steer,
            max_buffered_messages,
            crate::dispatch::BatchGrouping::Thread,
        )
        .await
    }

    async fn connect_grouped(
        pool: Arc<crate::acp::SessionPool>,
        dir: &std::path::Path,
        immediate_steer: bool,
        max_buffered_messages: usize,
        grouping: crate::dispatch::BatchGrouping,
    ) -> (ServerWs, tokio::sync::watch::Sender<bool>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let router = Arc::new(AdapterRouter::new(
            pool,
            Default::default(),
            Default::default(),
            crate::markdown::TableMode::Off,
            30,
            Default::default(),
            dir.to_string_lossy().into_owned(),
        ));
        let dispatcher = Arc::new(
            crate::dispatch::Dispatcher::with_idle_timeout(
                router.clone(),
                max_buffered_messages,
                100_000,
                grouping,
                Duration::from_secs(60),
            )
            .with_immediate_steer(immediate_steer),
        );
        let params = GatewayParams {
            url: format!("ws://{}/", listener.local_addr().unwrap()),
            platform: "telegram".into(),
            token: Some("test".into()),
            bot_username: None,
            allow_all_channels: true,
            allowed_channels: Vec::new(),
            allow_all_users: true,
            allowed_users: Vec::new(),
            streaming: false,
            stt: Default::default(),
            inbound_attachment_content_blocks: false,
        };
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        tokio::spawn(run_gateway_adapter(params, shutdown_rx, dispatcher, router));
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        (ws, shutdown_tx)
    }

    async fn send_event(
        ws: &mut ServerWs,
        id: &str,
        channel_type: &str,
        thread_id: Option<&str>,
        text: &str,
    ) {
        ws.send(event_frame(id, channel_type, thread_id, text))
            .await
            .unwrap();
    }

    fn event_frame(id: &str, channel_type: &str, thread_id: Option<&str>, text: &str) -> Message {
        let event = serde_json::json!({
            "schema": "openab.gateway.event.v1",
            "event_id": id,
            "timestamp": "",
            "platform": "telegram",
            "channel": {"id": "chat", "type": channel_type, "thread_id": thread_id},
            "sender": {"id": "user", "name": "user", "display_name": "user", "is_bot": false},
            "content": {"type": "text", "text": text},
            "mentions": [],
            "message_id": id,
        });
        Message::Text(event.to_string())
    }

    /// Reads what the adapter sends until `wanted` matches, answering
    /// `create_topic` requests with `topic` as the new thread.
    async fn read_until(
        ws: &mut ServerWs,
        topic: &str,
        wanted: impl Fn(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        loop {
            let Message::Text(text) = ws.next().await.unwrap().unwrap() else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
            if frame["command"] == "create_topic" {
                let response = serde_json::json!({
                    "schema": "openab.gateway.response.v1",
                    "request_id": frame["request_id"],
                    "success": true,
                    "thread_id": topic,
                });
                ws.send(Message::Text(response.to_string())).await.unwrap();
            }
            if wanted(&frame) {
                return frame;
            }
        }
    }

    fn reply_in(frame: &serde_json::Value, thread_id: &str, prefix: &str) -> bool {
        frame["channel"]["thread_id"] == thread_id
            && frame["content"]["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(prefix))
    }

    /// A `/reset` that waits for a start in progress does not hold up the
    /// receive loop: another thread's message, its `create_topic` response
    /// included, is handled at once, and the reset still answers when done.
    #[tokio::test]
    async fn a_pending_reset_does_not_hold_up_other_threads() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]);
        pool.set_reset_timeout(Duration::from_secs(4));
        let pool = Arc::new(pool);
        pool.get_or_create("telegram:A").await.unwrap();
        let start = hold_start_lock(&pool, "telegram:A").await;
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), false, 10).await;

        send_event(&mut ws, "1", "supergroup", Some("A"), "/reset").await;
        send_event(&mut ws, "2", "supergroup", None, "hello from B").await;
        tokio::time::timeout(
            Duration::from_secs(3),
            read_until(&mut ws, "topic-B", |frame| {
                reply_in(frame, "topic-B", "answer from 2")
            }),
        )
        .await
        .expect("thread B was held up by the reset of thread A");

        tokio::time::timeout(
            Duration::from_secs(10),
            read_until(&mut ws, "topic-B", |frame| {
                reply_in(frame, "A", "⏳ Session not reset:")
            }),
        )
        .await
        .expect("the reset never answered");
        drop(start);
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
    }

    /// A message for the thread that arrives while its `/reset` runs off the
    /// receive loop waits for the reset and reaches the new session.
    #[tokio::test]
    async fn message_after_a_reset_reaches_the_next_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create("telegram:A").await.unwrap();
        // The agent takes session/cancel late, so the reset is still running
        // when the message arrives.
        let stdin = stdin_of(&pool, "telegram:A").await;
        let cancel = stdin.lock().await;
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), false, 10).await;

        send_event(&mut ws, "1", "supergroup", Some("A"), "/reset").await;
        send_event(&mut ws, "2", "supergroup", Some("A"), "hello again").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(cancel);

        tokio::time::timeout(
            Duration::from_secs(15),
            read_until(&mut ws, "unused", |frame| {
                reply_in(frame, "A", "answer from ")
            }),
        )
        .await
        .expect("the message was never answered");
        let log = std::fs::read_to_string(dir.path().join("log")).unwrap();
        assert!(!log.lines().any(|line| line == "1 session/prompt"), "{log}");
        assert!(log.lines().any(|line| line == "2 session/prompt"), "{log}");
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
    }

    /// With immediate steering on, two messages for the thread that arrive
    /// while its `/reset` waits for a start both reach the new session, in
    /// order, and neither is steered into the agent being reset.
    #[tokio::test]
    async fn messages_during_a_reset_reach_the_next_session_in_order_with_steering() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "2")],
        ));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), true, 10).await;

        send_event(&mut ws, "1", "supergroup", Some("A"), "old turn").await;
        wait_for_log(dir.path(), "1 session/prompt").await;
        let start = hold_start_lock(&pool, "telegram:A").await;
        send_event(&mut ws, "2", "supergroup", Some("A"), "/reset").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        send_event(&mut ws, "3", "supergroup", Some("A"), "first after reset").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        send_event(&mut ws, "4", "supergroup", Some("A"), "second after reset").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(start);

        let prompts_of_2 = || {
            std::fs::read_to_string(dir.path().join("prompts"))
                .unwrap_or_default()
                .lines()
                .filter(|line| line.starts_with("2 "))
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while prompts_of_2().len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the new session got {:?}",
                prompts_of_2()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let prompts = prompts_of_2();
        assert_eq!(prompts.len(), 2, "{prompts:?}");
        assert!(prompts[0].contains("first after reset"), "{prompts:?}");
        assert!(prompts[1].contains("second after reset"), "{prompts:?}");
        let all = std::fs::read_to_string(dir.path().join("prompts")).unwrap();
        assert!(
            !all.lines()
                .any(|line| line.starts_with("1 ") && line.contains("after reset")),
            "{all}"
        );
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
    }

    /// Two messages for a thread that arrive right behind its `/reset`, all
    /// three in one write, while the reset waits for a start, reach the new
    /// session in the order they arrived, once each, on a runtime with one worker, where the
    /// task spawned last runs first. Another thread is answered meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn back_to_back_messages_during_a_reset_keep_their_order() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), true, 1).await;

        let start = hold_start_lock(&pool, "telegram:A").await;
        ws.feed(event_frame("1", "supergroup", Some("A"), "/reset"))
            .await
            .unwrap();
        ws.feed(event_frame(
            "2",
            "supergroup",
            Some("A"),
            "first after reset",
        ))
        .await
        .unwrap();
        ws.feed(event_frame(
            "3",
            "supergroup",
            Some("A"),
            "second after reset",
        ))
        .await
        .unwrap();
        ws.flush().await.unwrap();
        send_event(&mut ws, "4", "supergroup", Some("B"), "hello from B").await;
        tokio::time::timeout(
            Duration::from_secs(5),
            read_until(&mut ws, "unused", |frame| {
                reply_in(frame, "B", "answer from ")
            }),
        )
        .await
        .expect("thread B was not answered during the reset of thread A");
        drop(start);

        let after_reset = || {
            std::fs::read_to_string(dir.path().join("prompts"))
                .unwrap_or_default()
                .lines()
                .filter(|line| line.contains("after reset"))
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while after_reset().len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the new session got {:?}",
                after_reset()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let prompts = after_reset();
        assert_eq!(prompts.len(), 2, "{prompts:?}");
        assert!(prompts[0].contains("first after reset"), "{prompts:?}");
        assert!(!prompts[0].contains("second after reset"), "{prompts:?}");
        assert!(prompts[1].contains("second after reset"), "{prompts:?}");
        assert!(
            prompts.iter().all(|line| !line.starts_with("1 ")),
            "{prompts:?}"
        );
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
    }

    // When a message is buffered during reset, a later immediate steer must
    // not reach the new agent ahead of the buffered message.
    async fn check_reset_delivery_order(during_reset: usize, steer: bool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "1")],
        ));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), steer, 1).await;
        let start = hold_start_lock(&pool, "telegram:A").await;
        let items = ["itemOne", "itemTwo", "itemThree", "itemFour"];
        ws.feed(event_frame("1", "supergroup", Some("A"), "/reset"))
            .await
            .unwrap();
        for (i, item) in items[..during_reset].iter().enumerate() {
            ws.feed(event_frame(
                &(i + 2).to_string(),
                "supergroup",
                Some("A"),
                item,
            ))
            .await
            .unwrap();
        }
        ws.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(start);
        wait_for_log(dir.path(), "2 session/prompt").await;
        let count = if during_reset == 2 {
            send_event(&mut ws, "4", "supergroup", Some("A"), items[2]).await;
            3
        } else {
            during_reset
        };
        let path = dir.path().join("prompts");
        let deadline = std::time::Instant::now() + Duration::from_secs(12);
        let mut order = Vec::new();
        loop {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            order.clear();
            for line in text.lines() {
                for (idx, item) in items.iter().enumerate() {
                    if line.contains(item) {
                        assert!(line.starts_with("2 "), "unexpected agent: {line}");
                        order.push(idx + 1);
                    }
                }
            }
            if order.len() >= count || std::time::Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
        assert_eq!(order, (1..=count).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn reset_delivery_order_later_steer() {
        check_reset_delivery_order(2, true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn reset_delivery_order_four_in_one_flush() {
        check_reset_delivery_order(4, true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn reset_delivery_order_without_steer() {
        check_reset_delivery_order(4, false).await;
    }

    /// Messages received before a `/reset` do not reach the session after it:
    /// neither a steer that waited for stdin when the reset was accepted (A)
    /// nor a message that still waited for its turn to submit (B). Only the
    /// message received after the reset (C) reaches the new session, once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn messages_received_before_a_reset_do_not_reach_the_next_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[("FAKE_LOAD", "ok"), ("FAKE_PROMPT_SLEEP", "1")],
        ));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) = connect(Arc::clone(&pool), dir.path(), true, 1).await;

        send_event(&mut ws, "1", "supergroup", Some("A"), "old turn").await;
        wait_for_log(dir.path(), "1 session/prompt").await;
        let stdin = stdin_of(&pool, "telegram:A").await;
        let held = stdin.lock().await;
        send_event(&mut ws, "2", "supergroup", Some("A"), "steer A").await;
        tokio::time::timeout(
            Duration::from_secs(10),
            read_until(&mut ws, "unused", |frame| {
                reply_in(frame, "A", "answer from 1")
            }),
        )
        .await
        .expect("the old turn was never answered");
        send_event(&mut ws, "3", "supergroup", Some("A"), "message B").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        send_event(&mut ws, "4", "supergroup", Some("A"), "/reset").await;
        tokio::time::sleep(Duration::from_millis(180)).await;
        drop(held);
        tokio::time::timeout(
            Duration::from_secs(10),
            read_until(&mut ws, "unused", |frame| {
                reply_in(frame, "A", "🔄 Session reset")
            }),
        )
        .await
        .expect("the reset never answered");
        tokio::time::sleep(Duration::from_millis(300)).await;
        send_event(&mut ws, "5", "supergroup", Some("A"), "message C").await;
        tokio::time::timeout(
            Duration::from_secs(10),
            read_until(&mut ws, "unused", |frame| {
                reply_in(frame, "A", "answer from 2")
            }),
        )
        .await
        .expect("message C was never answered");
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let prompts = std::fs::read_to_string(dir.path().join("prompts")).unwrap_or_default();
        let new_session: Vec<&str> = prompts
            .lines()
            .filter(|line| !line.starts_with("1 "))
            .flat_map(|line| {
                ["steer A", "message B", "message C"]
                    .into_iter()
                    .filter(move |text| line.contains(text))
            })
            .collect();
        assert_eq!(new_session, ["message C"], "{prompts}");
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn review8_reset_during_topic_fallback() {
        reset_during_topic_fallback(true).await;
    }

    // As above, with the old message's topic creation timing out instead.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reset_during_a_topic_creation_that_times_out() {
        reset_during_topic_fallback(false).await;
    }

    /// A message in a supergroup's channel waits for its topic while the
    /// channel is reset. The creation fails (`old_fails`) or times out, so the
    /// message falls back to the channel; the session after the reset gets
    /// only the message sent after it.
    async fn reset_during_topic_fallback(old_fails: bool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(dir.path(), &[("FAKE_LOAD", "ok")]));
        pool.get_or_create("telegram:chat").await.unwrap();
        let (mut ws, shutdown) = connect(pool.clone(), dir.path(), true, 1).await;
        send_event(&mut ws, "1", "supergroup", None, "oldItem").await;
        let first = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first: serde_json::Value = serde_json::from_str(first.to_text().unwrap()).unwrap();
        assert_eq!(first["command"], "create_topic");
        send_event(&mut ws, "2", "supergroup", None, "/reset").await;
        tokio::time::timeout(
            Duration::from_secs(3),
            read_until(&mut ws, "unused", |f| {
                f["content"]["text"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("🔄 Session reset"))
            }),
        )
        .await
        .expect("reset did not finish");
        let fail = |id: serde_json::Value| {
            Message::Text(serde_json::json!({"schema":"openab.gateway.response.v1","request_id":id,"success":false,"error":"rejected"}).to_string())
        };
        if old_fails {
            ws.send(fail(first["request_id"].clone())).await.unwrap();
        }
        send_event(&mut ws, "3", "supergroup", None, "newItem").await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let f: serde_json::Value = serde_json::from_str(&text).unwrap();
                if f["command"] == "create_topic" {
                    ws.send(fail(f["request_id"].clone())).await.unwrap();
                    break;
                }
            }
        })
        .await
        .expect("new topic");
        let prompts = tokio::time::timeout(Duration::from_secs(7), async {
            loop {
                let s = std::fs::read_to_string(dir.path().join("prompts")).unwrap_or_default();
                if s.contains("newItem") {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("new prompt");
        let observed: Vec<_> = prompts
            .lines()
            .filter(|ln| ln.starts_with("2 "))
            .flat_map(|ln| {
                ["oldItem", "newItem"]
                    .into_iter()
                    .filter(move |v| ln.contains(v))
            })
            .collect();
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
        println!("FALLBACK agent2={observed:?}");
        assert_eq!(observed, ["newItem"]);
    }

    async fn review8_sender_order(lanes: bool, steer: bool) {
        use crate::dispatch::BatchGrouping;
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[
                ("FAKE_LOAD", "ok"),
                ("FAKE_SLOW_INIT", "2"),
                ("FAKE_PROMPT_SLEEP", "1"),
            ],
        ));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) = connect_grouped(
            pool.clone(),
            dir.path(),
            steer,
            10,
            if lanes {
                BatchGrouping::Lane
            } else {
                BatchGrouping::Thread
            },
        )
        .await;
        send_event(&mut ws, "1", "supergroup", Some("A"), "/reset").await;
        tokio::time::timeout(
            Duration::from_secs(5),
            read_until(&mut ws, "unused", |f| reply_in(f, "A", "🔄 Session reset")),
        )
        .await
        .expect("reset");
        let from_second = |id: &str, body: &str| {
            let frame = event_frame(id, "supergroup", Some("A"), body);
            let mut v: serde_json::Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            v["sender"]["id"] = serde_json::json!("senderB");
            Message::Text(v.to_string())
        };
        send_event(&mut ws, "2", "supergroup", Some("A"), "oneMsg").await;
        wait_for_log(dir.path(), "2 initialize").await;
        ws.send(from_second("3", "twoMsg")).await.unwrap();
        wait_for_log(dir.path(), "2 session/prompt").await;
        ws.send(from_second("4", "threeMsg")).await.unwrap();
        let prompts = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let s = std::fs::read_to_string(dir.path().join("prompts")).unwrap_or_default();
                if s.contains("twoMsg") && s.contains("threeMsg") {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("three prompts");
        let mut order: Vec<_> = ["oneMsg", "twoMsg", "threeMsg"].into_iter().collect();
        order.sort_by_key(|key| prompts.find(key).unwrap());
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
        println!("LANES={lanes} steer={steer} order={order:?}");
        assert_eq!(order, ["oneMsg", "twoMsg", "threeMsg"]);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn review8_lane() {
        review8_sender_order(true, true).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn review8_lane_off() {
        review8_sender_order(true, false).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn review8_thread() {
        review8_sender_order(false, true).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn review9_lane_transition() {
        lane_transition(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn lane_transition_without_steer() {
        lane_transition(false).await;
    }

    /// `REVIEW9_STAGE` is shared, so the variants take turns.
    static LANE_TRANSITION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A sends 1, B sends 2 and 3. B's 2 is paused right after its consumer
    /// takes it, while 1's turn runs; 3 must still come after 2.
    async fn lane_transition(steer: bool) {
        let _turn = LANE_TRANSITION.lock().await;
        use crate::dispatch::REVIEW9_STAGE;
        use std::sync::atomic::Ordering;
        REVIEW9_STAGE.store(0, Ordering::SeqCst);
        use crate::dispatch::BatchGrouping;
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(fake_pool(
            dir.path(),
            &[
                ("FAKE_LOAD", "ok"),
                ("FAKE_SLOW_INIT", "2"),
                ("FAKE_PROMPT_SLEEP", "1"),
            ],
        ));
        pool.get_or_create("telegram:A").await.unwrap();
        let (mut ws, shutdown) =
            connect_grouped(pool.clone(), dir.path(), steer, 10, BatchGrouping::Lane).await;
        send_event(&mut ws, "1", "supergroup", Some("A"), "/reset").await;
        tokio::time::timeout(
            Duration::from_secs(5),
            read_until(&mut ws, "unused", |f| reply_in(f, "A", "🔄 Session reset")),
        )
        .await
        .expect("reset");
        let from_second = |id: &str, body: &str| {
            let frame = event_frame(id, "supergroup", Some("A"), body);
            let mut v: serde_json::Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            v["sender"]["id"] = serde_json::json!("senderB");
            Message::Text(v.to_string())
        };
        send_event(&mut ws, "2", "supergroup", Some("A"), "review9A1").await;
        wait_for_log(dir.path(), "2 initialize").await;
        ws.send(from_second("3", "review9B2")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while REVIEW9_STAGE.load(Ordering::SeqCst) != 1 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("B2 did not reach the end of drain_batch");
        wait_for_log(dir.path(), "2 session/prompt").await;
        ws.send(from_second("4", "review9B3")).await.unwrap();
        let prompts = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let s = std::fs::read_to_string(dir.path().join("prompts")).unwrap_or_default();
                if s.contains("review9B2") && s.contains("review9B3") {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("three prompts");
        let mut order: Vec<_> = ["review9A1", "review9B2", "review9B3"]
            .into_iter()
            .collect();
        order.sort_by_key(|key| prompts.find(key).unwrap());
        shutdown.send(true).unwrap();
        stop_active(&pool).await;
        println!("TRANSITION steer={steer} order={order:?}");
        assert_eq!(order, ["review9A1", "review9B2", "review9B3"]);
    }
}
