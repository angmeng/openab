use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::Serialize;
use std::borrow::Cow;
use std::sync::Arc;
use tracing::{error, warn};

use crate::acp::{
    classify_notification, is_foreign_session_update, parse_turn_result, AcpEvent, ContentBlock,
    SessionPool, TurnResult,
};
use crate::config::{ReactionsConfig, ToolDisplay};
use crate::error_display::{format_coded_error, format_user_error};
use crate::format;
use crate::markdown::{self, TableMode};
use crate::reactions::StatusReactionController;
use crate::relay::{self, RelayContext, RelayDirective};

// --- Output directive parsing ---

/// Parsed directives from agent output header block.
/// Consecutive `[[key:value]]` lines at the start of output are directives.
#[derive(Default, Debug)]
pub struct OutputDirectives {
    /// Message ID to reply to (Discord: message_reference)
    pub reply_to: Option<String>,
}

/// Chunk limit for delivering a reply on `platform`. ACP is a WebSocket transport with
/// no small per-message limit, and its reply route is closed after the first delivered
/// message — so splitting a long reply into multiple messages truncates it over ACP
/// (review F2). ACP therefore delivers whole (`usize::MAX` → a single chunk); every
/// other platform keeps the adapter's chunk limit. Overflow-safe: the only arithmetic on
/// the result is `saturating_sub` (mention-footer reserve).
fn reply_message_limit(platform: &str, adapter_limit: usize) -> usize {
    if platform == "acp" {
        usize::MAX
    } else {
        adapter_limit
    }
}

/// Whether to use cosmetic streaming (placeholder + in-place edits) for
/// `platform`, given the adapter's own preference. Forces send-once for:
///   - `acp`: streams append-only `agent_message_chunk` deltas, not edits.
///   - platforms in `NON_STREAMING_PLATFORMS` — no message-edit API, or an edit
///     API that cannot be driven per-token (e.g. `line`) — see
///     `NON_STREAMING_PLATFORMS` for the per-platform rationale and
///     `platform_supports_streaming`.
///
/// This is the embedded/unified dispatch gate; the WebSocket
/// `run_gateway_adapter` path applies the same `platform_supports_streaming`
/// check but has no `acp` case (ACP is embedded-only). The two gates are
/// siblings: adding a platform to `NON_STREAMING_PLATFORMS` covers both
/// paths, while an embedded-only carve-out belongs here.
fn resolve_streaming(platform: &str, adapter_prefers_streaming: bool) -> bool {
    platform != "acp"
        && crate::gateway::platform_supports_streaming(platform)
        && adapter_prefers_streaming
}

/// Parse `[[key:value]]` directives from the beginning of agent output.
/// Returns parsed directives and the remaining content (directives stripped).
pub fn parse_output_directives(content: &str) -> (OutputDirectives, String) {
    let mut directives = OutputDirectives::default();
    let mut content_start = 0;
    let mut trailing_content: Option<&str> = None;

    for line in content.lines() {
        let trimmed = line.trim();
        // Try to match [[key:value]] at the start of the line (lenient: allows trailing content)
        if let Some(after_open) = trimmed.strip_prefix("[[") {
            if let Some(close_pos) = after_open.find("]]") {
                let inner = &after_open[..close_pos];
                if let Some((key, value)) = inner.split_once(':') {
                    match key.trim() {
                        "reply_to" => {
                            let v = value.trim();
                            // Validate: non-empty, reasonable length, no whitespace/control chars
                            if !v.is_empty()
                                && v.len() <= 64
                                && v.chars().all(|c| {
                                    c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_'
                                })
                            {
                                directives.reply_to = Some(v.to_string());
                            }
                        }
                        _ => {
                            tracing::debug!(key = key.trim(), "unknown output directive ignored");
                        }
                    }
                    // Check for trailing content after ]]
                    let remainder = after_open[close_pos + 2..].trim();
                    if !remainder.is_empty() {
                        trailing_content = Some(remainder);
                        // Advance past this line
                        content_start += line.len();
                        if content.as_bytes().get(content_start) == Some(&b'\r') {
                            content_start += 1;
                        }
                        if content.as_bytes().get(content_start) == Some(&b'\n') {
                            content_start += 1;
                        }
                        break; // Trailing content ends directive header
                    }
                    // Advance past this line + its line ending (handles both \n and \r\n)
                    content_start += line.len();
                    if content.as_bytes().get(content_start) == Some(&b'\r') {
                        content_start += 1;
                    }
                    if content.as_bytes().get(content_start) == Some(&b'\n') {
                        content_start += 1;
                    }
                } else {
                    // [[X]] without colon — not a directive, stop parsing
                    break;
                }
            } else {
                // No closing ]] found — not a directive, stop parsing
                break;
            }
        } else {
            break;
        }
    }

    let remaining = if let Some(trailing) = trailing_content {
        if content_start < content.len() {
            format!("{}\n{}", trailing, &content[content_start..])
        } else {
            trailing.to_string()
        }
    } else if content_start < content.len() {
        content[content_start..].to_string()
    } else {
        String::new()
    };
    (directives, remaining)
}

/// Select the answer text to deliver from the turn's accumulated agent-message
/// buffer.
///
/// `full` is every `agent_message_chunk` concatenated across the turn, which
/// includes the inter-tool narration the agent emits between tool calls ("let
/// me pull the diff", "now reading the validator", ...). `answer_start` is the
/// byte offset where the final answer block begins — set to the buffer length
/// each time a tool call completes, so it ends up pointing just past the last
/// tool.
///
/// When `keep_full` is false we deliver only that final block, dropping the
/// narration so the message reads like the single composed artefact a
/// tool-posted comment is. `keep_full` is true when the reply was streamed
/// (the text was already shown live) or when `[reactions] narration_display` is
/// set; in that case the whole buffer is returned unchanged.
///
/// `answer_start` is always a previous `full.len()`, hence a valid char
/// boundary; the `get(..)` fallback to `full` only guards against a future
/// caller passing a stale offset.
///
/// One refinement (ported 2026-06-10, 0f1f4e9): if the post-last-tool slice is
/// *only* a transient status aside (e.g. "(背景驗證還在跑…)") and the text just
/// before the last tool carries real content, prepend that content so the
/// finding isn't silently replaced by the aside. Without this, a turn that
/// emits the finding, runs a final tool, then tacks on a parenthetical note
/// delivers only the aside — the "answer vanished" worst case. Strictly
/// additive: the aside is preserved, and a substantive (non-parenthetical)
/// final answer is never demoted.
pub fn select_delivery_text(full: &str, answer_start: usize, keep_full: bool) -> Cow<'_, str> {
    if keep_full {
        return Cow::Borrowed(full);
    }
    let Some(post_tool) = full.get(answer_start..) else {
        tracing::warn!(
            answer_start,
            full_len = full.len(),
            "stale answer_start offset; delivering full buffer"
        );
        return Cow::Borrowed(full);
    };
    // Recovery: a tool ran (answer_start > 0) and the post-tool slice is wholly
    // a status aside — pull back the finding emitted before the last tool.
    if answer_start > 0 && is_status_aside(post_tool) {
        let before = &full[..answer_start];
        if is_substantive(before) {
            return Cow::Owned(format!("{}\n\n{}", before.trim_end(), post_tool.trim_start()));
        }
    }
    Cow::Borrowed(post_tool)
}

/// A trailing block that is wholly wrapped in a single pair of (half- or
/// full-width) parentheses — a transient status note like
/// "(background job still running, will report when done)". Under send-once
/// trimming these displace the real finding the model emitted just before the
/// last tool call, so they're recoverable rather than authoritative.
fn is_status_aside(s: &str) -> bool {
    let t = s.trim();
    let first = t.chars().next();
    let last = t.chars().last();
    matches!(first, Some('(') | Some('（')) && matches!(last, Some(')') | Some('）'))
}

/// Heuristic for "this block carries real content, not a one-line narration
/// fragment". 80 chars comfortably clears "收到", "我先看一下", "Let me check X"
/// while admitting a genuine multi-sentence finding.
fn is_substantive(s: &str) -> bool {
    s.trim().chars().count() >= 80
}

/// Resolve the directives and body to deliver for a finished turn.
///
/// Output directives (e.g. `[[reply_to:...]]`) sit at the very start of the
/// turn's output per `docs/output-directives.md`. When `keep_full` is false
/// (send-once trimming) that start can be inter-tool narration that
/// [`select_delivery_text`] discards — so we parse directives from the **full**
/// buffer (preserving them) and then take the body from the delivered slice.
///
/// The delivered slice is re-parsed to strip the directive header only when it
/// still starts at byte 0 (`answer_start == 0` or `keep_full`). When
/// `answer_start > 0` the slice is mid-buffer text; any `[[…]]` there is reply
/// content, not a directive header, and must not be stripped.
///
/// Note: directive preservation assumes the turn buffer starts with the
/// directive. A session-reset turn seeds the buffer with the expiry notice
/// first, so directives are not preserved in that case (pre-existing behaviour).
pub fn split_delivery(
    full: &str,
    answer_start: usize,
    keep_full: bool,
) -> (OutputDirectives, String) {
    let (directives, _) = parse_output_directives(full);
    let delivered = select_delivery_text(full, answer_start, keep_full);
    // Strip the directive header from the body only when the delivered slice
    // begins at byte 0 (no tools ran, or keep_full). When answer_start > 0,
    // delivered is the post-last-tool suffix — don't re-parse it.
    let body = if answer_start == 0 || keep_full {
        parse_output_directives(&delivered).1
    } else {
        delivered.into_owned()
    };
    (directives, body)
}

/// Apply the session-reset re-prepend rule to a finalized turn body.
///
/// The session-reset notice (`"⚠️ _Session expired, starting fresh..._\n\n"`)
/// is pushed at the head of the turn buffer so streaming consumers see it
/// live. When the turn ends in send-once trimming mode (`!keep_full_text`) and
/// a tool ran (`answer_start > 0`), the slice that `select_delivery_text`
/// returns starts *after* the notice — so re-prepend it to keep the user
/// aware their session was reset. In every other corner (no reset, or
/// `keep_full_text`, or no tools ran) the notice is either absent or already
/// included in `body`, and we must not duplicate it.
///
/// Pure helper: deliberately mirrors the inline branch at the end of
/// `AdapterRouter::stream_prompt_blocks` so the four-corner truth table can be
/// exercised in isolation without a live ACP session.
pub(crate) fn finalize_body(
    reset: bool,
    keep_full_text: bool,
    answer_start: usize,
    body: String,
) -> String {
    if reset && !keep_full_text && answer_start > 0 {
        format!("⚠️ _Session expired, starting fresh..._\n\n{body}")
    } else {
        body
    }
}

/// Openers that, when a reply *starts* with one AND the line ends in ':',
/// mark a model-emitted process-narration preamble rather than real content
/// (e.g. "Now the reply (channel → English, mrkdwn, grounded):" or
/// "Reply in-thread:"). Kept tight + lower-cased; matched position-anchored so
/// a reply that merely *mentions* these words later is never touched.
const META_PREAMBLE_OPENERS: &[&str] = &[
    "now the reply",
    "now my reply",
    "reply in-thread",
    "reply in thread",
    "here's the reply",
    "here is the reply",
];

/// Strip a leading process-narration "status line" from a reply when it is the
/// very first content — e.g. "Now the reply (channel → English, mrkdwn,
/// grounded):" or "Reply in-thread:". Also drops a horizontal rule immediately
/// following such a line. Position-sensitive, pure, and idempotent.
///
/// Why this exists (2026-06-16): the preamble both leaks reasoning into the
/// channel AND, once posted, re-enters the model's context as thread history
/// and gets imitated, so the leak compounds across a thread. The offset-based
/// narration trim (`select_delivery_text`) can't catch it — the preamble is
/// glued to the answer in one text block with no tool boundary, so on a no-tool
/// turn the offset stays at 0 and the whole block (preamble + answer) ships.
/// This is the complementary sanitizer: applied to the final reply text after
/// `select_delivery_text`, it strips the preamble even when no tool ran.
/// Stripping it here (send time) and in re-injected thread context breaks the
/// loop at both ends.
/// Root-cause: AI-Memory/shared/2026-06-16-tifa-meta-preamble-leak-rootcause.md.
///
/// Fail-safe: if stripping would empty the message, the original is returned
/// untouched (never silently blank a reply).
pub(crate) fn strip_meta_preamble(text: &str) -> String {
    let mut cur = text;
    let mut stripped_any = false;
    loop {
        let s = cur.trim_start();
        let line_end = s.find('\n').unwrap_or(s.len());
        let first_line = s[..line_end].trim_end();
        let lower = first_line.to_ascii_lowercase();
        let is_opener = first_line.ends_with(':')
            && first_line.chars().count() <= 120
            && META_PREAMBLE_OPENERS.iter().any(|op| lower.starts_with(op));
        // Persona-binding startup leak: the silent `echo "OPENAB_PERSONA_ID=..."`
        // setup step (vault CLAUDE.md) sometimes leaks into the reply as a leading
        // line like "`OPENAB_PERSONA_ID=tifa` — replying." Strip it when it opens
        // the message (tolerate a leading code-fence backtick). Position-anchored
        // so a mid-sentence mention of the var in a genuine answer is untouched.
        let is_persona_echo = first_line
            .trim_start_matches('`')
            .starts_with("OPENAB_PERSONA_ID=");
        let is_preamble = is_opener || is_persona_echo;
        if !is_preamble {
            break;
        }
        stripped_any = true;
        // Advance past the preamble line.
        cur = &s[line_end..];
        // Optionally skip a single following horizontal rule (the model often
        // inserts "---" between the preamble and the real answer).
        let after = cur.trim_start();
        let hr_end = after.find('\n').unwrap_or(after.len());
        if matches!(after[..hr_end].trim(), "---" | "***" | "___") {
            cur = &after[hr_end..];
        }
    }
    if stripped_any && !cur.trim().is_empty() {
        cur.trim_start().to_string()
    } else {
        text.to_string()
    }
}

// --- Platform-agnostic types ---

/// Identifies a channel or thread across platforms.
///
/// Used for **routing**: `channel_id` is the ID the adapter sends messages to.
/// For Discord threads, this is the thread's own channel ID (Discord API
/// requires it for `say`/`edit`). Use `parent_id` to find the parent channel.
///
/// Compare with `SenderContext`, which is **metadata for the agent**: there
/// `channel_id` is the parent channel and `thread_id` is the thread,
/// matching Slack's model for cross-platform consistency.
#[derive(Clone, Debug)]
pub struct ChannelRef {
    pub platform: String,
    pub channel_id: String,
    /// Thread within a channel (e.g. Slack thread_ts, Telegram topic_id).
    /// For Discord, threads are separate channels so this is None.
    pub thread_id: Option<String>,
    /// Parent channel if this is a thread-as-channel (Discord).
    pub parent_id: Option<String>,
    /// Originating gateway event ID, propagated back in `GatewayReply.reply_to`
    /// so the gateway can correlate replies with inbound events (e.g. LINE reply tokens).
    /// Excluded from Hash/Eq — two ChannelRefs pointing to the same channel are
    /// equal regardless of which event they originated from.
    pub origin_event_id: Option<String>,
}

impl PartialEq for ChannelRef {
    fn eq(&self, other: &Self) -> bool {
        self.platform == other.platform
            && self.channel_id == other.channel_id
            && self.thread_id == other.thread_id
            && self.parent_id == other.parent_id
    }
}

impl Eq for ChannelRef {}

impl std::hash::Hash for ChannelRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.platform.hash(state);
        self.channel_id.hash(state);
        self.thread_id.hash(state);
        self.parent_id.hash(state);
    }
}

/// Return the platform-local conversation identifier (the suffix after `<platform>:`)
/// used for session pool keys and dispatcher routing keys.
///
/// For Telegram (`message_thread_id`) and Slack (`thread_ts`), thread IDs are
/// only unique within a single chat/channel, so `channel_id` is included as
/// `<channel_id>:<thread_id>`. Non-thread messages and all other platforms keep
/// `<thread_id>` when present, otherwise `<channel_id>`.
pub fn conversation_id<'a>(
    platform: &str,
    channel_id: &'a str,
    thread_id: Option<&'a str>,
) -> std::borrow::Cow<'a, str> {
    match (platform, thread_id) {
        ("telegram" | "slack", Some(tid)) => std::borrow::Cow::Owned(format!("{channel_id}:{tid}")),
        (_, Some(tid)) => std::borrow::Cow::Borrowed(tid),
        (_, None) => std::borrow::Cow::Borrowed(channel_id),
    }
}

/// Build the canonical session pool key (`<platform>:<conversation_id>`) for a
/// channel or thread.
///
/// Every pool-key construction site (`AdapterRouter::handle_message`,
/// `Dispatcher::session_key`, and gateway slash-command handlers) uses this helper
/// so key formats stay consistent across paths.
pub fn session_pool_key(platform: &str, channel_id: &str, thread_id: Option<&str>) -> String {
    let conv = conversation_id(platform, channel_id, thread_id);
    format!("{platform}:{conv}")
}

impl ChannelRef {
    /// Return the platform-local conversation identifier for this channel or thread.
    pub fn conversation_id(&self) -> std::borrow::Cow<'_, str> {
        conversation_id(&self.platform, &self.channel_id, self.thread_id.as_deref())
    }

    /// Return the canonical session pool key (`<platform>:<conversation_id>`).
    pub fn pool_key(&self) -> String {
        session_pool_key(&self.platform, &self.channel_id, self.thread_id.as_deref())
    }
}

/// Identifies a message across platforms.
#[derive(Clone, Debug)]
pub struct MessageRef {
    pub channel: ChannelRef,
    pub message_id: String,
}

/// Bundles per-message parameters for `AdapterRouter::handle_message`.
///
/// Introduced to reduce parameter count and make the signature extensible
/// (e.g. streaming policy, rate limit hints) without breaking call sites.
pub struct MessageContext {
    pub thread_channel: ChannelRef,
    pub sender_json: String,
    pub prompt: String,
    pub extra_blocks: Vec<ContentBlock>,
    pub trigger_msg: MessageRef,
    pub other_bot_present: bool,
}

/// Sender identity injected into prompts for downstream agent context.
///
/// This is **metadata for the agent** — `channel_id` always refers to the
/// logical parent channel, and `thread_id` identifies the thread (if any).
/// This convention is consistent across platforms (Slack, Discord, Telegram).
///
/// Compare with `ChannelRef`, which is used for **routing**: there
/// `channel_id` is the ID the adapter sends messages to (for Discord
/// threads, that's the thread's own channel ID, not the parent).
#[derive(Clone, Debug, Serialize)]
pub struct SenderContext {
    pub schema: String,
    pub sender_id: String,
    pub sender_name: String,
    pub display_name: String,
    pub channel: String,
    pub channel_id: String,
    /// Thread identifier, if the message is inside a thread.
    /// Slack: thread_ts. Discord: thread channel ID (channel_id holds the parent).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub is_bot: bool,
    /// Platform message creation time (ISO 8601 UTC), if available.
    /// Discord/Slack: platform timestamp. Gateway: broker receive time (best-effort).
    /// Additive optional field — schema version stays openab.sender.v1 (no consumer
    /// breakage). If future additions require breaking changes, bump to v1.1+.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    /// Platform message ID. Agents can use this to reply to a specific message
    /// via the `[[reply_to:<message_id>]]` output directive.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// The platform user ID of the receiving bot/agent.
    /// Enables agents to identify themselves when multiple agents share the same backend.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receiver_id: Option<String>,
}

// --- ChatAdapter trait ---

#[async_trait]
pub trait ChatAdapter: Send + Sync + 'static {
    /// Platform name for logging and session key namespacing.
    fn platform(&self) -> &'static str;

    /// Maximum message length (chars) for this platform; the router splits longer
    /// replies into multiple messages at this bound. Platform-specific (e.g. 2000
    /// for Discord; Slack uses its Block Kit `markdown` block cap).
    fn message_limit(&self) -> usize;

    /// Send a new message, returns a reference to the sent message.
    async fn send_message(&self, channel: &ChannelRef, content: &str) -> Result<MessageRef>;

    /// Create a thread from a trigger message, returns the thread channel ref.
    async fn create_thread(
        &self,
        channel: &ChannelRef,
        trigger_msg: &MessageRef,
        title: &str,
    ) -> Result<ChannelRef>;

    /// Add a reaction/emoji to a message.
    async fn add_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()>;

    /// Remove a reaction/emoji from a message.
    async fn remove_reaction(&self, msg: &MessageRef, emoji: &str) -> Result<()>;

    /// Edit an existing message in-place (for streaming updates).
    /// Default: unsupported (send-once only).
    async fn edit_message(&self, _msg: &MessageRef, _content: &str) -> Result<()> {
        Err(anyhow::anyhow!("edit_message not supported"))
    }

    /// Send a message as a reply to a specific message (Discord: message_reference).
    /// Default: falls back to plain send_message (ignores reply_to).
    async fn send_message_with_reply(
        &self,
        channel: &ChannelRef,
        content: &str,
        reply_to_message_id: &str,
    ) -> Result<MessageRef> {
        let _ = reply_to_message_id; // unused in default impl
        self.send_message(channel, content).await
    }

    /// Rename the thread/channel title. Default: no-op (not all platforms support it).
    async fn rename_thread(&self, _channel: &ChannelRef, _title: &str) -> Result<()> {
        Ok(())
    }

    /// Delete a message. Used to remove streaming placeholders when reply_to is set.
    /// Default: edits to zero-width space (fallback for platforms without delete support).
    async fn delete_message(&self, msg: &MessageRef) -> Result<()> {
        self.edit_message(msg, "\u{200b}").await
    }

    /// Whether this adapter streams via a native streaming API (Slack
    /// chat.startStream) rather than the post+edit loop. Default: false.
    /// `other_bot_present` lets adapters fall back to send-once in multi-bot
    /// threads (mirrors `use_streaming`'s #534 rule).
    fn uses_native_streaming(&self, _other_bot_present: bool) -> bool {
        false
    }

    /// Begin a native stream. The returned MessageRef is the handle for
    /// subsequent `stream_append` / `stream_finish`.
    /// Default: delegate to send_message (only called when uses_native_streaming).
    /// `recipient` is the per-turn `(user_id, team_id)` for platforms (Slack) that
    /// need it for the native stream open; ignored by the default impl.
    async fn stream_begin(
        &self,
        channel: &ChannelRef,
        _recipient: Option<(String, String)>,
    ) -> Result<MessageRef> {
        self.send_message(channel, "…").await
    }

    /// Append an INCREMENTAL delta to a native stream.
    /// Default: best-effort edit (only called when uses_native_streaming).
    async fn stream_append(&self, msg: &MessageRef, delta: &str) -> Result<()> {
        self.edit_message(msg, delta).await
    }

    /// Finish a native stream and write the COMPLETE final content.
    /// Default: delegate to edit_message.
    async fn stream_finish(&self, msg: &MessageRef, final_content: &str) -> Result<()> {
        self.edit_message(msg, final_content).await
    }

    /// Whether this adapter uses a status API (e.g. assistant.threads.setStatus)
    /// instead of emoji reactions for thinking/tool indicators. Independent of
    /// `uses_native_streaming` — status can work without content streaming.
    /// Default: false.
    fn uses_assistant_status(&self) -> bool {
        false
    }

    /// Set an ephemeral status line (e.g. "Thinking…", "Using <tool>…").
    /// Empty string clears it. Default: no-op (platforms without a status API).
    async fn set_status(&self, _channel: &ChannelRef, _status: &str) -> Result<()> {
        Ok(())
    }

    /// Whether this platform renders Markdown tables natively. When `true`, the
    /// router skips the `convert_tables` pre-pass (which rewrites tables into
    /// code blocks / bullet lists for platforms that cannot render them) and
    /// lets the platform render the raw Markdown table itself.
    /// Default: `false` (keep converting). Overridden by Slack (Block Kit
    /// `markdown` blocks / `markdown_text` stream chunks render tables natively).
    /// The `platform` parameter allows shared adapters (e.g. UnifiedGatewayAdapter)
    /// to make per-platform decisions.
    fn renders_native_tables(&self, platform: &str) -> bool {
        let _ = platform;
        false
    }

    /// Whether this adapter should use streaming edit (true) or send-once (false).
    /// `other_bot_present` indicates if another bot has posted in the current thread.
    /// Streaming should be disabled in multi-bot threads to avoid edit interference.
    /// NOTE: Slight race window exists — the multibot cache is checked before
    /// handle_message, so a bot arriving between the check and the response will
    /// not be detected until the next message. This is acceptable: the first
    /// response may stream, but subsequent ones will correctly use send-once.
    fn use_streaming(&self, other_bot_present: bool) -> bool;

    /// Whether to send the "…" placeholder message before streaming starts.
    /// Default: true. Platforms using drafts (e.g. Telegram Rich Messages) can
    /// return false to suppress the placeholder.
    fn show_streaming_placeholder(&self) -> bool {
        true
    }
}

// --- AdapterRouter ---

/// Shared logic for routing messages to ACP agents, managing sessions,
/// streaming edits, and controlling reactions. Platform-independent.
pub struct AdapterRouter {
    pool: Arc<SessionPool>,
    reactions_config: ReactionsConfig,
    table_mode: TableMode,
    prompt_hard_timeout: std::time::Duration,
    /// Polling cadence for the recv-loop liveness check (#732).
    liveness_check_interval: std::time::Duration,
    /// Cross-channel relay registry. `None` = relay disabled or not configured.
    relay_ctx: Option<Arc<RelayContext>>,
    /// Workspace aliases from `[workspace.aliases]` config.
    workspace_aliases: std::collections::HashMap<String, String>,
    /// Bot home directory (security boundary for workspace directives).
    bot_home: std::path::PathBuf,
    /// Per-platform trust gate (L2 scope + L3 identity). Populated via
    /// [`AdapterRouter::with_trust`]; empty default = deny-all per platform
    /// (only consulted by paths wired to the gate — currently the gateway path).
    trust: crate::trust::PlatformTrustConfigs,
    /// Set only when `[agent].session_new_meta` enables Kiro workflows. Turns on
    /// the step-session frame filter and, unless `tail_max` is zero, the relay
    /// of late workflow output. `None` = legacy behaviour.
    workflow_relay: Option<crate::workflow_tail::WorkflowRelayConfig>,
}

/// Silence threshold for the dropped-turn watchdog. If the agent emits content
/// and then goes quiet for this long — with no tool call running — and never
/// sends a stopReason, the recv loop treats the turn as finished and flushes
/// the buffered reply, instead of waiting out `prompt_hard_timeout` (30m).
///
/// Why this exists: `alive()` only detects a *closed* stdout (process exit). A
/// hung-but-alive agent (stdout open, no further output, no stopReason) is
/// invisible to it, so the loop would otherwise block for the full 30m hard
/// ceiling — long enough for a follow-up message to evict this connection and
/// silently drop the fully-composed reply sitting in `text_buf`. That is the
/// 2026-06-05 dropped-turn incident (silent message loss, zero error logged).
///
/// Sized well above any legitimate no-tool gap (model picking its next action
/// takes seconds) but far below the hard ceiling. Gated on `!has_running_tool`
/// so a legitimately slow tool (e.g. a multi-minute bash) is never cut short.
const IDLE_FLUSH_AFTER: std::time::Duration = std::time::Duration::from_secs(120);

impl AdapterRouter {
    pub fn new(
        pool: Arc<SessionPool>,
        reactions_config: ReactionsConfig,
        table_mode: TableMode,
        prompt_hard_timeout_secs: u64,
        liveness_check_secs: u64,
        relay_ctx: Option<Arc<RelayContext>>,
        workspace_aliases: std::collections::HashMap<String, String>,
        bot_home: std::path::PathBuf,
    ) -> Self {
        if liveness_check_secs >= prompt_hard_timeout_secs {
            warn!(
                liveness_check_secs,
                prompt_hard_timeout_secs,
                "pool.liveness_check_secs >= pool.prompt_hard_timeout_secs; \
                 the hard ceiling will only fire after the next liveness tick \
                 and may be effectively bypassed. Lower liveness_check_secs."
            );
        }
        Self {
            pool,
            reactions_config,
            table_mode,
            prompt_hard_timeout: std::time::Duration::from_secs(prompt_hard_timeout_secs),
            liveness_check_interval: std::time::Duration::from_secs(liveness_check_secs),
            relay_ctx,
            workspace_aliases,
            bot_home,
            trust: crate::trust::PlatformTrustConfigs::default(),
            workflow_relay: None,
        }
    }

    /// Cheap relay-enabled check. Called once before the receive loop and
    /// hoisted into a local bool so the hot streaming path doesn't re-read
    /// the Arc on every text chunk.
    fn relay_enabled(&self) -> bool {
        self.relay_ctx.as_ref().is_some_and(|c| c.config.enabled)
    }

    /// The recv-loop hard ceiling (pool.prompt_hard_timeout_secs). Exposed so
    /// the dispatcher's per-lane watchdog (Fix 3) can derive a wall-clock batch
    /// bound that sits just above it.
    pub fn prompt_hard_timeout(&self) -> std::time::Duration {
        self.prompt_hard_timeout
    }

    /// Enable Kiro workflow handling (builder style, before `Arc`-wrapping):
    /// drop `session/update` frames of other sessions and relay late workflow
    /// output. Only call when workflows are enabled in `session/new` meta.
    pub fn with_workflow_relay(mut self, cfg: crate::workflow_tail::WorkflowRelayConfig) -> Self {
        self.workflow_relay = Some(cfg);
        self
    }

    /// Attach the per-platform trust registry (builder style, before `Arc`-wrapping).
    /// Keeps `new()`'s signature stable across its many call sites.
    pub fn with_trust(mut self, trust: crate::trust::PlatformTrustConfigs) -> Self {
        self.trust = trust;
        self
    }

    /// The single ingress trust gate: evaluate L2 (scope) + L3 (identity) for an
    /// inbound message. This is the long-term choke point — dispatch paths should
    /// only be reachable after an `Allow` here. Returns the [`Decision`] so the
    /// caller can echo on `DenyIdentity` (request-access UX) vs silently drop on
    /// `DenyScope`.
    pub fn gate_incoming(
        &self,
        platform: &str,
        channel_id: &str,
        is_dm: bool,
        sender_id: &str,
    ) -> crate::trust::Decision {
        self.trust.decide(platform, channel_id, is_dm, sender_id)
    }

    /// Access the underlying session pool (e.g. for config option queries).
    pub fn pool(&self) -> &Arc<SessionPool> {
        &self.pool
    }

    /// Access the reactions config (used by dispatch.rs).
    pub fn reactions_config(&self) -> &ReactionsConfig {
        &self.reactions_config
    }

    /// Workspace aliases for control directive resolution.
    pub fn workspace_aliases_map(&self) -> std::collections::HashMap<String, String> {
        self.workspace_aliases.clone()
    }

    /// Bot home path for workspace security boundary.
    pub fn bot_home_path(&self) -> std::path::PathBuf {
        self.bot_home.clone()
    }

    /// Pack one arrival event into ContentBlocks. Per-arrival layout:
    ///   Text { "<sender_context>\n{json}\n</sender_context>" }   <- delimiter
    ///   [Text blocks from extra_blocks (e.g. STT transcripts)]
    ///   Text { "{prompt}" }                                       <- omitted if empty
    ///   [non-Text blocks from extra_blocks (e.g. Image)]
    ///
    /// The sender_context block stands alone so it can serve as a structural
    /// delimiter between arrivals in batched dispatch — agents can scan for
    /// `<sender_context>` openers to find arrival boundaries. Within an arrival,
    /// transcript text precedes the typed prompt to match pre-batching adapter
    /// behavior (voice content first), and images trail the prompt as before.
    /// This is the single packing code path for both per-message and batched
    /// dispatch (ADR §3.5). For a batch of N messages, call this N times and
    /// concatenate.
    pub fn pack_arrival_event(
        sender_json: &str,
        prompt: &str,
        extra_blocks: Vec<ContentBlock>,
    ) -> Vec<ContentBlock> {
        let header = format!("<sender_context>\n{}\n</sender_context>", sender_json);
        let (texts, others): (Vec<_>, Vec<_>) = extra_blocks
            .into_iter()
            .partition(|b| matches!(b, ContentBlock::Text { .. }));
        let mut blocks = Vec::with_capacity(2 + texts.len() + others.len());
        blocks.push(ContentBlock::Text { text: header });
        blocks.extend(texts);
        if !prompt.is_empty() {
            blocks.push(ContentBlock::Text {
                text: prompt.to_string(),
            });
        }
        blocks.extend(others);
        blocks
    }

    /// Handle an incoming user message. The adapter is responsible for
    /// filtering, resolving the thread, and building the SenderContext.
    /// This method handles sender context injection, session management, and streaming.
    pub async fn handle_message(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        ctx: MessageContext,
    ) -> Result<()> {
        tracing::debug!(platform = adapter.platform(), "processing message");

        let content_blocks =
            Self::pack_arrival_event(&ctx.sender_json, &ctx.prompt, ctx.extra_blocks);

        let thread_key = ctx.thread_channel.pool_key();

        if let Err(e) = self.pool.get_or_create(&thread_key, None).await {
            let msg = format_user_error(&e.to_string());
            let _ = adapter
                .send_message(&ctx.thread_channel, &format!("⚠️ {msg}"))
                .await;
            error!("pool error: {e}");
            return Err(e);
        }

        // In assistant-status mode (e.g. Slack assistant_mode), status is conveyed
        // via assistant.threads.setStatus, so the emoji-reaction lifecycle is skipped
        // entirely — mirrors dispatch_batch so per-message and batched modes agree.
        let assistant_status = adapter.uses_assistant_status();

        let reactions = Arc::new(StatusReactionController::new(
            self.reactions_config.enabled,
            adapter.clone(),
            ctx.trigger_msg.clone(),
            self.reactions_config.emojis.clone(),
            self.reactions_config.timing.clone(),
        ));
        if !assistant_status {
            reactions.set_queued().await;
        }

        let result = self
            .stream_prompt(
                adapter,
                &thread_key,
                content_blocks,
                &ctx.thread_channel,
                reactions.clone(),
                ctx.other_bot_present,
            )
            .await;

        if !assistant_status {
            match &result {
                Ok(()) => reactions.set_done().await,
                Err(_) => reactions.set_error().await,
            }

            let hold_ms = if result.is_ok() {
                self.reactions_config.timing.done_hold_ms
            } else {
                self.reactions_config.timing.error_hold_ms
            };
            if self.reactions_config.remove_after_reply {
                let reactions = reactions;
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(hold_ms)).await;
                    reactions.clear().await;
                });
            }
        }

        if let Err(ref e) = result {
            let _ = adapter
                .send_message(&ctx.thread_channel, &format!("⚠️ {e}"))
                .await;
        }

        result
    }

    async fn stream_prompt(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        thread_key: &str,
        content_blocks: Vec<ContentBlock>,
        thread_channel: &ChannelRef,
        reactions: Arc<StatusReactionController>,
        other_bot_present: bool,
    ) -> Result<()> {
        self.stream_prompt_blocks(
            adapter,
            thread_key,
            content_blocks,
            thread_channel,
            reactions,
            other_bot_present,
            // handle_message path (e.g. cron) is never Slack assistant-mode native
            // streaming, so no per-turn recipient — degrades to post+edit if it were.
            None,
        )
        .await
    }

    /// Drive one ACP turn with the given pre-packed ContentBlocks.
    /// Called by both `handle_message` (per-message mode) and `dispatch::dispatch_batch`
    /// (batched mode).
    #[allow(clippy::too_many_arguments)]
    pub async fn stream_prompt_blocks(
        &self,
        adapter: &Arc<dyn ChatAdapter>,
        thread_key: &str,
        content_blocks: Vec<ContentBlock>,
        thread_channel: &ChannelRef,
        reactions: Arc<StatusReactionController>,
        other_bot_present: bool,
        recipient: Option<(String, String)>,
    ) -> Result<()> {
        let adapter = adapter.clone();
        let thread_channel = thread_channel.clone();
        let message_limit = reply_message_limit(&thread_channel.platform, adapter.message_limit());
        // Decide streaming explicitly by platform, not by whatever the unified
        // adapter's Telegram flag happens to be. ACP streams append-only deltas
        // (not cosmetic edits); LINE can't sustain in-place edits.
        // See `resolve_streaming`.
        let streaming = resolve_streaming(
            &thread_channel.platform,
            adapter.use_streaming(other_bot_present),
        );
        // Keep the full turn text (incl. inter-tool narration) when streaming
        // (it was already shown live) OR when `[reactions] narration_display` is
        // set. Otherwise a send-once turn delivers only the final answer block.
        // Platform-agnostic — read from the shared reactions config, alongside
        // `tool_display`. `streaming` still drives the placeholder / native-stream
        // paths below; only the final-text selection uses `keep_full_text`.
        let keep_full_text = streaming || self.reactions_config.narration_display;
        let native = adapter.uses_native_streaming(other_bot_present);
        let assistant_status = adapter.uses_assistant_status();
        // Platforms that render Markdown tables natively (e.g. Slack Block Kit
        // `markdown` blocks / `markdown_text` stream chunks) skip the
        // table→code/bullets pre-pass so the raw table renders natively.
        let table_mode = if adapter.renders_native_tables(&thread_channel.platform) {
            TableMode::Off
        } else {
            self.table_mode
        };
        let tool_display = self.reactions_config.tool_display;
        // ACP streams over an append-only `agent_message_chunk`; a re-rendered tool-status
        // prefix from `compose_display` would corrupt the deltas, so ACP streams the raw
        // append-only answer text and surfaces tools separately (review F2 / roadmap).
        let platform_is_acp = thread_channel.platform == "acp";
        let prompt_hard_timeout = self.prompt_hard_timeout;
        let liveness_check_interval = self.liveness_check_interval;
        // Hoist relay state into the closure: bool for the hot streaming path,
        // Arc<RelayContext> for the post-stream dispatch path.
        let relay_enabled = self.relay_enabled();
        let relay_ctx = self.relay_ctx.clone();
        let relay = self.workflow_relay;

        self.pool
            .with_connection(thread_key, |conn| {
                let content_blocks = content_blocks.clone();
                Box::pin(async move {
                    let reset = conn.session_reset;
                    conn.session_reset = false;

                    let (mut rx, request_id) = conn.session_prompt(content_blocks).await?;
                    // This prompt cancelled the previous turn's tail (see
                    // `session_prompt`). Let its final post, if any, land before this reply.
                    if let Some(done) = conn.tail_done.take() {
                        crate::workflow_tail::wait_for_previous_tail(done).await;
                    }
                    let parent_sid = conn.acp_session_id.clone();
                    let mut wf_state = crate::workflow_tail::TurnWorkflowState::default();
                    if assistant_status {
                        let _ = adapter.set_status(&thread_channel, "Thinking…").await;
                    } else {
                        reactions.set_thinking().await;
                    }

                    let mut text_buf = String::new();
                    let mut tool_lines: Vec<ToolEntry> = Vec::new();
                    // Track the latest usage_update for this prompt; used to
                    // append a context-usage footer to the final reply (Slack only).
                    let mut latest_usage: Option<(u64, u64)> = None;
                    // Byte offset into `text_buf` where the final answer block
                    // begins — advanced to the buffer end on every tool
                    // completion so it tracks "just past the last tool". Used by
                    // send-once mode to drop inter-tool narration (see
                    // `select_delivery_text`).
                    let mut answer_start = 0usize;

                    if reset {
                        text_buf.push_str("⚠️ _Session expired, starting fresh..._\n\n");
                    }

                    // Native streaming: defer stream_begin until first Text event
                    // so the thinking phase only shows set_status (no placeholder msg).
                    let mut native_msg: Option<MessageRef> = None;
                    // Once stream_begin fails, stop retrying for this turn to avoid
                    // hammering the API on transient failures.
                    let mut stream_begin_failed = false;
                    // Native delta coalescing state (used only when `native`).
                    let mut native_pending = String::new();
                    let mut native_last_flush = tokio::time::Instant::now();
                    const NATIVE_FLUSH_MS: u128 = 400;

                    // Streaming edit: send placeholder, spawn edit loop
                    let (buf_tx, placeholder_msg, edit_handle) = if streaming && !native {
                        let initial = if reset {
                            "⚠️ _Session expired, starting fresh..._\n\n…".to_string()
                        } else {
                            "…".to_string()
                        };
                        let msg = if adapter.show_streaming_placeholder() {
                            adapter.send_message(&thread_channel, &initial).await?
                        } else {
                            // Dummy ref for edit loop — gateway uses drafts, doesn't need real msg_id
                            MessageRef {
                                message_id: "draft".to_string(),
                                channel: thread_channel.clone(),
                            }
                        };
                        let (tx, rx) = tokio::sync::watch::channel(initial);
                        let edit_handle = spawn_cosmetic_edit_loop(
                            adapter.clone(),
                            msg.clone(),
                            rx,
                            message_limit,
                        );
                        (Some(tx), Some(msg), Some(edit_handle))
                    } else {
                        (None, None, None)
                    };

                    // (#732) Liveness-aware recv loop. Filters stale id-bearing
                    // messages and abandons cleanly on dead agent / hard ceiling
                    // so late responses cannot leak into the next prompt.
                    let mut response_error: Option<String> = None;
                    // True when the dropped-turn watchdog ended our listening early
                    // WITHOUT cancelling the agent's turn. The turn may still be
                    // running, so the session can answer the next prompt with a busy
                    // no-op until it finishes. Logged at finalize so that ⏳ is
                    // attributable rather than mysterious.
                    let mut watchdog_flushed = false;
                    // Per-turn usage from the keyed result. `input_tokens == 0`
                    // means the model was never invoked — a prompt arrived while
                    // the session was mid-turn and ACP returned an instant empty
                    // `end_turn` (busy no-op), distinct from a turn where the model
                    // ran and chose to emit nothing. Drives the busy-noop notice in
                    // the final-compose below; also feeds upstream's silent-failure
                    // diagnostics. See
                    // AI-Memory/shared/2026-06-23-openab-no-response-fix.md (#4).
                    let mut turn_result = TurnResult::default();
                    let prompt_start = tokio::time::Instant::now();
                    // Last sign of life from the agent; drives the dropped-turn
                    // idle watchdog below. Reset only on real forward progress
                    // (reply text / tool start / tool done), not on keepalives.
                    let mut last_activity = prompt_start;
                    // Whether the agent has produced actual reply text. Distinct
                    // from `!text_buf.is_empty()`, which is already true when a
                    // reset banner was pre-seeded above — the idle watchdog must
                    // not fire on the banner alone before any agent output.
                    let mut agent_emitted_text = false;
                    loop {
                        let notification = tokio::select! {
                            // Prefer draining a ready notification over a timeout
                            // tick: if both are ready, consuming the notification
                            // first avoids an idle-flush racing a just-resumed turn.
                            biased;
                            msg = rx.recv() => match msg {
                                Some(n) => n,
                                // EOF before the agent's keyed final response: the stream closed
                                // mid-turn (connection drop / agent exit / abnormal termination —
                                // e.g. a bridged agent crashing on an HTTP 500 / quota exhaustion
                                // exits without ever emitting an ACP error notification). A
                                // *successful* turn is always signalled by the id-bearing JSON-RPC
                                // response to `session/prompt`, which breaks the loop at the id
                                // branch below *before* any EOF — so reaching this arm means the
                                // turn didn't finish. Surface it as an interruption so the user
                                // sees a notice (+ any partial text) rather than a bare
                                // "_(no response)_" or a partial buffer presented as complete.
                                // Pairs with the coded-error path below; both mean "turn didn't
                                // finish". `get_or_insert_with` so an already-set error wins.
                                None => {
                                    response_error.get_or_insert_with(|| {
                                        "Response interrupted — the agent stream closed before \
                                         completing (the connection may have dropped). Say \
                                         \"continue\" to resume.".to_string()
                                    });
                                    break;
                                }
                            },
                            _ = tokio::time::sleep(liveness_check_interval) => {
                                if !conn.alive() {
                                    response_error = Some("Agent process died".into());
                                    conn.abandon_request(request_id).await;
                                    break;
                                }
                                if prompt_start.elapsed() > prompt_hard_timeout {
                                    response_error = Some(format!(
                                        "Agent exceeded hard timeout ({}s)",
                                        prompt_hard_timeout.as_secs(),
                                    ));
                                    conn.abandon_request(request_id).await;
                                    break;
                                }
                                // Dropped-turn watchdog: agent emitted content but
                                // has gone quiet without a stopReason. If no tool is
                                // running, treat it as turn-end and flush text_buf
                                // rather than risk a silent drop on eviction. No
                                // response_error is set, so the buffered reply is
                                // delivered clean. See IDLE_FLUSH_AFTER.
                                //
                                // It does NOT cancel the turn (2026-08-14). The
                                // watchdog cannot tell a hung agent from one that is
                                // legitimately waiting: a `run_in_background` tool
                                // reports pending→completed in the same millisecond,
                                // so `has_running_tool` is false for the whole wait
                                // and nothing resets `last_activity`. Sending
                                // `session/cancel` here used to kill exactly the turn
                                // that was about to report the background result.
                                // Flushing without cancelling keeps that turn alive,
                                // so its report is still delivered when it lands.
                                // Root cause: AI-Memory/shared/2026-08-14-openab-background-task-final-reply-never-delivered.md §4
                                let has_running_tool = tool_lines
                                    .iter()
                                    .any(|e| matches!(e.state, ToolState::Running));
                                if agent_emitted_text
                                    && !has_running_tool
                                    && last_activity.elapsed() > IDLE_FLUSH_AFTER
                                {
                                    warn!(
                                        idle_secs = last_activity.elapsed().as_secs(),
                                        buffered_chars = text_buf.len(),
                                        "agent idle after emitting content without \
                                         stopReason; flushing buffered reply without \
                                         cancelling the turn (dropped-turn watchdog)"
                                    );
                                    // Deliberately NOT abandon_request(): see above.
                                    // The pending entry stays, so if the turn does
                                    // finish later its id-bearing response resolves
                                    // normally instead of arriving as a stale id.
                                    watchdog_flushed = true;
                                    break;
                                }
                                continue;
                            }
                        };
                        if let Some(notification_id) = notification.id {
                            if notification_id.as_u64() != Some(request_id) {
                                // Stale response from a previously-abandoned prompt.
                                // No automated test seam: this path only triggers when a
                                // real subprocess emits a late response after the broker
                                // already called abandon_request — covered by manual
                                // repro against a live agent (see #732 PR description).
                                continue;
                            }
                            if let Some(ref err) = notification.error {
                                response_error = Some(format_coded_error(err.code, &err.message, err.data_message()));
                            } else if let Some(ref result) = notification.result {
                                // Capture the turn's usage from the keyed result.
                                // `input_tokens == 0` tells a busy no-op (model
                                // never ran) apart from a genuine empty turn; the
                                // full TurnResult also feeds silent-failure
                                // diagnostics in the final-compose below.
                                turn_result = parse_turn_result(result);
                            }
                            break;
                        }

                        if let (Some(_), Some(sid)) = (relay, parent_sid.as_deref()) {
                            // Workflow step sessions share this agent process; their
                            // frames must not reach the parent's reply.
                            if is_foreign_session_update(&notification, sid) {
                                continue;
                            }
                            wf_state.observe(&notification, sid);
                        }

                        if let Some(event) = classify_notification(&notification) {
                            // Reset the dropped-turn idle watchdog only on REAL
                            // forward progress — reply text or tool activity — NOT on
                            // empty keepalive thought-chunks. Those otherwise pin the
                            // watchdog open and let a finished reply sit buffered until
                            // the next inbound prompt flushes it. (2026-06-08 stuck-reply
                            // bug — see AI-Memory/shared/2026-06-08-openab-buffered-reply-stuck-bug.md)
                            if matches!(
                                event,
                                AcpEvent::Text(_)
                                    | AcpEvent::ToolStart { .. }
                                    | AcpEvent::ToolDone { .. }
                            ) {
                                last_activity = tokio::time::Instant::now();
                            }
                            match event {
                                AcpEvent::Text(t) => {
                                    text_buf.push_str(&t);
                                    agent_emitted_text = true;
                                    if native {
                                        // Lazy stream_begin: open the stream on first text.
                                        if native_msg.is_none() && !stream_begin_failed {
                                            match adapter.stream_begin(&thread_channel, recipient.clone()).await {
                                                Ok(m) => { native_msg = Some(m); }
                                                Err(e) => {
                                                    tracing::error!(error = ?e, "stream_begin failed on first text; will not retry this turn");
                                                    stream_begin_failed = true;
                                                }
                                            }
                                        }
                                        if let Some(msg) = &native_msg {
                                            native_pending.push_str(&t);
                                            if native_last_flush.elapsed().as_millis()
                                                >= NATIVE_FLUSH_MS
                                                && !native_pending.is_empty()
                                            {
                                                let _ = adapter
                                                    .stream_append(msg, &native_pending)
                                                    .await;
                                                native_pending.clear();
                                                native_last_flush = tokio::time::Instant::now();
                                            }
                                        }
                                    } else if let Some(tx) = &buf_tx {
                                        let _ = tx.send(compose_streaming_display(
                                            platform_is_acp,
                                            &tool_lines,
                                            &text_buf,
                                            relay_enabled,
                                            tool_display,
                                        ));
                                    }
                                }
                                AcpEvent::Thinking => {
                                    if assistant_status {
                                        let _ = adapter
                                            .set_status(&thread_channel, "Thinking…")
                                            .await;
                                    } else {
                                        reactions.set_thinking().await;
                                    }
                                }
                                AcpEvent::ToolStart { id, title } if !title.is_empty() => {
                                    // Live indicator: assistant status line vs emoji reaction.
                                    if assistant_status {
                                        let _ = adapter
                                            .set_status(
                                                &thread_channel,
                                                &format!("Using {title}…"),
                                            )
                                            .await;
                                    } else {
                                        reactions.set_tool(&title).await;
                                    }
                                    // Record the tool in BOTH modes so the finalized message keeps
                                    // a tool summary (compose_display, gated by tool_display). In
                                    // assistant_mode the status line is transient and cleared before
                                    // the reply, so without this the message would retain no record
                                    // of which tools ran.
                                    let title = sanitize_title(&title);
                                    if let Some(slot) =
                                        tool_lines.iter_mut().find(|e| e.id == id)
                                    {
                                        slot.title = title;
                                        slot.state = ToolState::Running;
                                    } else {
                                        tool_lines.push(ToolEntry {
                                            id,
                                            title,
                                            state: ToolState::Running,
                                        });
                                    }
                                    // Post+edit live update (no-op under native streaming: buf_tx is None).
                                    if let Some(tx) = &buf_tx {
                                        let _ = tx.send(compose_streaming_display(
                                            platform_is_acp,
                                            &tool_lines,
                                            &text_buf,
                                            relay_enabled,
                                            tool_display,
                                        ));
                                    }
                                }
                                AcpEvent::ToolDone { id, title, status } => {
                                    // The final answer block is whatever text the agent
                                    // emits AFTER its last tool. Advancing this on every
                                    // completion leaves it pointing just past the last
                                    // tool; send-once delivery slices from here so the
                                    // preceding inter-tool narration is dropped.
                                    answer_start = text_buf.len();
                                    // Live indicator: assistant status line vs emoji reaction.
                                    if assistant_status {
                                        let _ = adapter
                                            .set_status(&thread_channel, "Thinking…")
                                            .await;
                                    } else {
                                        reactions.set_thinking().await;
                                    }
                                    // Update the tool's state in BOTH modes (see ToolStart) so the
                                    // finalized message's tool summary reflects completion/failure.
                                    let new_state = if status == "completed" {
                                        ToolState::Completed
                                    } else {
                                        ToolState::Failed
                                    };
                                    if let Some(slot) =
                                        tool_lines.iter_mut().find(|e| e.id == id)
                                    {
                                        if !title.is_empty() {
                                            slot.title = sanitize_title(&title);
                                        }
                                        slot.state = new_state;
                                    } else if !title.is_empty() {
                                        tool_lines.push(ToolEntry {
                                            id,
                                            title: sanitize_title(&title),
                                            state: new_state,
                                        });
                                    }
                                    if let Some(tx) = &buf_tx {
                                        let _ = tx.send(compose_streaming_display(
                                            platform_is_acp,
                                            &tool_lines,
                                            &text_buf,
                                            relay_enabled,
                                            tool_display,
                                        ));
                                    }
                                }
                                AcpEvent::ConfigUpdate { options } => {
                                    conn.config_options = options;
                                }
                                AcpEvent::UsageUpdate { used, size, .. } => {
                                    latest_usage = Some((used, size));
                                }
                                _ => {}
                            }
                        }
                    }

                    if watchdog_flushed {
                        tracing::info!(
                            request_id,
                            "turn left running after a watchdog flush — the agent was \
                             not cancelled, so it may still be working; the next \
                             prompt can busy-noop until it finishes"
                        );
                    }
                                        // Late workflow output: keep the subscriber and hand the
                    // receiver to a detached tail after the reply is delivered.
                    let tail_cfg = relay.filter(|c| {
                        !c.tail_max.is_zero()
                            && response_error.is_none()
                            && !platform_is_acp
                            && wf_state.armed()
                    });
                    let tail_started = tokio::time::Instant::now();
                    // Hand the receiver to the tail right away so it drains
                    // frames while the original reply is finalized; it posts
                    // only after `gate_tx` fires below.
                    let tail_rx = if tail_cfg.is_some() {
                        Some(conn.prompt_done_keep_subscriber(&mut rx).await)
                    } else {
                        conn.prompt_done().await;
                        None
                    };
                    let mut gate_tx = None;
                    if let (Some(cfg), Some(rx), Some(sid)) = (tail_cfg, tail_rx, parent_sid) {
                        let (g_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
                        gate_tx = Some(g_tx);
                        // Dropping `cancel_tx` (next prompt or connection teardown) cancels the tail.
                        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
                        conn.tail_cancel = Some(cancel_tx);
                        let tail_adapter = adapter.clone();
                        let tail_channel = thread_channel.clone();
                        conn.tail_done = Some(crate::workflow_tail::spawn_tail(
                            rx,
                            sid,
                            std::mem::take(&mut wf_state).into_open(),
                            cfg,
                            tail_started,
                            crate::workflow_tail::TailControl {
                                gate: gate_rx,
                                cancel: cancel_rx,
                            },
                            move |text| {
                                let adapter = tail_adapter.clone();
                                let channel = tail_channel.clone();
                                async move {
                                    let text = format!("_Workflow update:_\n\n{text}");
                                    let chunks = crate::workflow_tail::limit_flush_messages(
                                        format::split_message(&text, message_limit),
                                        crate::workflow_tail::MAX_FLUSH_MESSAGES,
                                        crate::workflow_tail::TRUNCATED_NOTE,
                                    );
                                    for chunk in chunks {
                                        if let Err(e) = adapter.send_message(&channel, &chunk).await
                                        {
                                            warn!(error = ?e, "workflow tail delivery failed");
                                            break;
                                        }
                                    }
                                }
                            },
                        ));
                    }
                    // Stop the cosmetic edit loop and let any in-flight edit
                    // finish before the authoritative finalize write, so in the
                    // normal case a stale preview does not overwrite it. Dropping
                    // buf_tx closes the watch channel; the settle helper waits up
                    // to COSMETIC_EDIT_SETTLE_TIMEOUT, then aborts and joins the
                    // task. On that >3 s timeout path an edit already sent can
                    // still land last; see `settle_cosmetic_edit_task`.
                    drop(buf_tx);
                    if let Some(handle) = edit_handle {
                        settle_cosmetic_edit_task(handle, COSMETIC_EDIT_SETTLE_TIMEOUT).await;
                    }

                    // In send-once mode, deliver only the final answer block —
                    // the text after the last tool call — so inter-tool narration
                    // ("let me pull the diff", "now reading X") never reaches the
                    // message. Streaming modes already showed that text live, so
                    // they keep the whole buffer. Directives are parsed from the
                    // FULL buffer (they sit at output start, which the slice may
                    // drop) so a leading [[reply_to:...]] survives the narration
                    // it was emitted alongside.
                    // Capture file-send markers from the FULL turn buffer before
                    // send-once trimming. An explicit `<<openab-send-file PATH>>`
                    // is an upload intent, not inter-tool narration, so it must
                    // not be discarded by answer-block selection. Re-injected
                    // after the finalize pipeline below if the body lost it.
                    let recovered_send_markers = relay::extract_file_send_marker_lines(&text_buf);
                    if !recovered_send_markers.is_empty() {
                        tracing::info!(
                            count = recovered_send_markers.len(),
                            "finalize: captured file-send marker(s) from full turn buffer"
                        );
                    }
                    let (directives, text_buf) =
                        split_delivery(&text_buf, answer_start, keep_full_text);
                    // The session-reset notice lives at the head of the buffer; a
                    // tool advancing answer_start past it would drop it from the
                    // slice, so re-prepend it to the (directive-stripped) body in
                    // exactly that case. `finalize_body` is the pure helper that
                    // encodes the four-corner truth table so it can be unit-tested.
                    let text_buf = finalize_body(reset, keep_full_text, answer_start, text_buf);

                    // Strip a leading process-narration status line ("Now the
                    // reply (channel → English, mrkdwn, grounded):", "Reply
                    // in-thread:") glued to the answer in one block. The
                    // offset-based trim (select_delivery_text) can't catch it on
                    // a no-tool turn (offset stays 0), so this complementary
                    // sanitizer runs on the final reply text. Also breaks the
                    // self-imitation loop: a stripped preamble never lands in
                    // the channel, so it never re-enters context as thread
                    // history to be copied next turn.
                    let text_buf = strip_meta_preamble(&text_buf);

                    // Cross-channel relay extraction. Runs on the finalized agent
                    // text BEFORE compose_display + split_message. Tool-display
                    // lines never enter relay parsing. See
                    // AI-Memory/shared/proposals/2026-05-26-openab-cross-channel-relay.md
                    // for the full spec.
                    let text_buf = if let Some(ctx) =
                        relay_ctx.as_ref().filter(|c| c.config.enabled)
                    {
                        let result = relay::extract_relay_blocks(&text_buf);

                        if !result.errors.is_empty() {
                            reactions.set_error().await;
                            let detail = result
                                .errors
                                .iter()
                                .map(|e| format!("- {e:?}"))
                                .collect::<Vec<_>>()
                                .join("\n");
                            let _ = adapter
                                .send_message(
                                    &thread_channel,
                                    &format!("⚠️ relay parse error(s):\n{detail}"),
                                )
                                .await;
                        }

                        for block in &result.directives {
                            if let Err(e) =
                                dispatch_relay_block(ctx, &adapter, &thread_channel, block).await
                            {
                                warn!(
                                    error = ?e,
                                    target = %format!("{}:{}", block.target_platform, block.target_alias),
                                    "relay dispatch failed"
                                );
                                let _ = adapter
                                    .send_message(
                                        &thread_channel,
                                        &format!(
                                            "⚠️ relay to `{}:{}` failed: {}",
                                            block.target_platform, block.target_alias, e
                                        ),
                                    )
                                    .await;
                            }
                        }

                        result.residual
                    } else {
                        text_buf
                    };

                    // Strip file-send markers from the delivered TEXT: they are
                    // handled out-of-band via a direct `send_message` below
                    // (bypassing the whole finalize/chunk pipeline), so a transform
                    // can never drop them and they never leak as literal text.
                    let text_buf = if recovered_send_markers.is_empty() {
                        text_buf
                    } else {
                        relay::strip_file_send_markers(&text_buf)
                    };

                    // Build final content
                    let final_content =
                        display_for(platform_is_acp, &tool_lines, &text_buf, false, tool_display);
                    // A busy no-op: a prompt arrived while the session was mid-turn,
                    // so ACP returned an instant empty `end_turn` with the model never
                    // invoked (`inputTokens == 0`). This is NOT "nothing to say" — the
                    // user's message was effectively dropped — so it must surface a
                    // notice, never be suppressed to a bare/silent placeholder.
                    let busy_noop = final_content.is_empty()
                        && response_error.is_none()
                        && !agent_emitted_text
                        && turn_result.input_tokens == Some(0);
                    // Feed the busy-noop-streak hung detector. `conn.activity` is
                    // the same Arc the pool reads lock-free in `cleanup_idle`, so
                    // no plumbing: an ACP wedged on an earlier turn only ever
                    // busy-no-ops, crosses the hung threshold, and is force-evicted;
                    // any real turn here clears the streak.
                    if busy_noop {
                        conn.activity.note_busy_noop();
                    } else {
                        conn.activity.clear_busy_streak();
                    }
                    // A dispatched bot that emits empty output would otherwise post
                    // "_(no response)_". That placeholder is pure noise whenever the
                    // turn legitimately added nothing AND the user still gets an ack:
                    // either a peer bot's dispatch reaction (multi-bot channel) or this
                    // bot's own ✅ status reaction. Suppress the post in those cases,
                    // leaving the reaction as the acknowledgment. Keep the placeholder
                    // only when there is no reaction ack to fall back on. Busy no-ops,
                    // errors, and silent failures always surface regardless — a silent
                    // failure (end_turn with 0 output tokens) is a backend/auth problem
                    // the user must see, NOT a legitimate empty turn; suppressing it to
                    // a bare reaction would swallow the very diagnostic it exists to show.
                    let suppress_send = final_content.is_empty()
                        && response_error.is_none()
                        && !busy_noop
                        && !turn_result.is_silent_failure()
                        && (other_bot_present || reactions.enabled());
                    let final_content = if final_content.is_empty() {
                        if busy_noop {
                            // Busy no-op: a prompt arrived mid-turn, so ACP returned
                            // an instant empty `end_turn` with the model never invoked
                            // (input_tokens == 0). Checked BEFORE the silent-failure
                            // path because 0 input ⇒ 0 output ⇒ is_silent_failure() is
                            // also true here — but this is "still busy", not a backend
                            // failure, so it gets the gentle notice, not the warning.
                            "⏳ 還在忙上一個任務，跑完這個再回你這則。".to_string()
                        } else {
                            if turn_result.is_silent_failure() {
                                warn!(
                                    stop_reason = ?turn_result.stop_reason,
                                    input_tokens = ?turn_result.input_tokens,
                                    output_tokens = ?turn_result.output_tokens,
                                    total_tokens = ?turn_result.total_tokens,
                                    "agent returned empty turn (0 output tokens) — likely provider/model/auth failure"
                                );
                            }
                            classify_empty_turn(response_error.as_deref(), &turn_result)
                        }
                    } else if let Some(err) = response_error {
                        format!("⚠️ {err}\n\n{final_content}")
                    } else {
                        final_content
                    };

                    let final_content = markdown::convert_tables(&final_content, table_mode);

                    // Append context-usage footer (Slack only, threshold-gated).
                    // Per 2026-05-25-openab-context-usage-footer.md proposal.
                    let final_content = if let Some((used, size)) = latest_usage {
                        let threshold = context_footer_threshold();
                        match format_context_footer(adapter.platform(), used, size, threshold) {
                            Some(footer) => format!("{final_content}\n\n{footer}"),
                            None => final_content,
                        }
                    } else {
                        final_content
                    };

                    let chunks = if suppress_send {
                        // Reaction-only ack (empty turn, no error): post nothing and
                        // mark the trigger message "seen, not replying". This finishes
                        // the controller, so the caller's set_done (🆗 + mood face)
                        // becomes a no-op — a deliberate non-reply must not look like
                        // an answer.
                        //
                        // NOT gated on assistant_status, unlike queued/done. Those are
                        // transient progress markers that the assistant status line
                        // replaces; 🤫 is the *only* trace a chose-not-to-reply turn
                        // leaves, and the status line is cleared at turn end. With the
                        // gate, an assistant-mode bot (Tifa, 2026-09-07 #atlas-playground)
                        // went silent with no ack at all — indistinguishable from a
                        // dropped turn. The controller is still config-gated
                        // (`[reactions] enabled`), so this is a no-op where reactions
                        // are off.
                        reactions.set_seen().await;
                        Vec::new()
                    } else if adapter.platform() == "discord" {
                        let mentions = extract_mentions(&final_content);
                        let mention_reserve = mention_footer_len(&mentions);
                        let chunks = format::split_message(
                            &final_content,
                            message_limit.saturating_sub(mention_reserve),
                        );
                        propagate_mentions_to_chunks(chunks, &mentions, message_limit)
                    } else {
                        format::split_message(&final_content, message_limit)
                    };
                    // Track delivery health across all final write paths. Any failure
                    // here means the user's view is incomplete; we propagate Err at the
                    // end of the closure so dispatch surfaces set_error (❌) instead of
                    // silently calling set_done (🆗) over a half-delivered turn.
                    let mut delivery_failed = false;
                    // Clear the assistant status line before delivering the final message.
                    if assistant_status {
                        let _ = adapter.set_status(&thread_channel, "").await;
                    }
                    if native {
                        if let Some(msg) = &native_msg {
                            if !native_pending.is_empty() {
                                if let Err(e) =
                                    adapter.stream_append(msg, &native_pending).await
                                {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "native finalize stream_append failed");
                                    delivery_failed = true;
                                }
                            }
                            // Finalize the streamed message with the first chunk (full-replace),
                            // then post any overflow chunks as new in-thread messages — mirrors
                            // the post+edit path so long replies aren't truncated at message_limit.
                            // NOTE: the reply_to directive is intentionally NOT honored in native
                            // streaming mode — the streamed message is the in-thread reply.
                            match chunks.first() {
                                Some(first) => {
                                    if let Err(e) = adapter.stream_finish(msg, first).await {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "native stream_finish failed");
                                        delivery_failed = true;
                                    }
                                    for chunk in chunks.iter().skip(1) {
                                        if let Err(e) =
                                            adapter.send_message(&thread_channel, chunk).await
                                        {
                                            tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "native overflow chunk send failed");
                                            delivery_failed = true;
                                        }
                                    }
                                }
                                None => {
                                    if let Err(e) =
                                        adapter.stream_finish(msg, &final_content).await
                                    {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "native stream_finish (no chunks) failed");
                                        delivery_failed = true;
                                    }
                                }
                            }
                        } else {
                            // native_msg is None — either no Text event ever arrived
                            // (tool-only or empty turn) so lazy stream_begin never
                            // fired, or stream_begin failed on the first Text event
                            // and we stopped retrying for this turn. In both cases no
                            // native stream was opened, so deliver the final content
                            // (which may be the "_(no response)_" sentinel, or the
                            // accumulated text_buf) as plain in-thread messages so
                            // the turn is never silently dropped.
                            for chunk in &chunks {
                                if let Err(e) =
                                    adapter.send_message(&thread_channel, chunk).await
                                {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, "native fallback chunk send failed");
                                    delivery_failed = true;
                                }
                            }
                        }
                    } else if let Some(msg) = placeholder_msg {
                        if let Some(ref reply_id) = directives.reply_to {
                            // reply_to directive: send reply first, then delete placeholder.
                            // Only delete if send succeeds — preserves placeholder on failure.
                            let mut send_ok = false;
                            let mut first = true;
                            for chunk in &chunks {
                                if first {
                                    match adapter.send_message_with_reply(
                                        &thread_channel,
                                        chunk,
                                        reply_id,
                                    ).await {
                                        Ok(_) => { send_ok = true; }
                                        Err(e) => {
                                            tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "reply_to send failed; preserving placeholder");
                                            delivery_failed = true;
                                        }
                                    }
                                } else if let Err(e) =
                                    adapter.send_message(&thread_channel, chunk).await
                                {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "reply_to overflow chunk send failed");
                                    delivery_failed = true;
                                }
                                first = false;
                            }
                            if send_ok {
                                if let Err(e) = adapter.delete_message(&msg).await {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "delete placeholder failed; placeholder will remain visible");
                                }
                            }
                        } else if adapter.platform() == "discord"
                            && contains_bot_mention(&final_content)
                        {
                            // Discord-specific: bot mention detected. Delete placeholder
                            // and send as new message so Discord emits MESSAGE_CREATE —
                            // otherwise the mentioned bot won't receive the gateway
                            // event since MESSAGE_UPDATE skips notifications (#1110).
                            let mut send_ok = false;
                            if let Some(first) = chunks.first() {
                                match adapter.send_message(&thread_channel, first).await {
                                    Ok(_) => {
                                        send_ok = true;
                                    }
                                    Err(e) => {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "discord bot-mention first chunk send failed");
                                        delivery_failed = true;
                                    }
                                }
                            }
                            for chunk in chunks.iter().skip(1) {
                                if let Err(e) = adapter.send_message(&thread_channel, chunk).await {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "streaming overflow chunk send failed");
                                    delivery_failed = true;
                                }
                            }
                            if send_ok {
                                let _ = adapter.delete_message(&msg).await;
                            }
                        } else {
                            // Normal streaming: edit first chunk into placeholder, send rest.
                            // If placeholder is a dummy "draft" ref (no real message), send as
                            // new message instead — the gateway will persist via sendRichMessage.
                            if msg.message_id == "draft" {
                                for chunk in &chunks {
                                    if let Err(e) =
                                        adapter.send_message(&thread_channel, chunk).await
                                    {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "draft placeholder fallback chunk send failed");
                                        delivery_failed = true;
                                    }
                                }
                            } else if let Some(first) = chunks.first() {
                                // If the placeholder edit fails (e.g. Feishu's
                                // 20-edits-per-message cap was hit during
                                // cosmetic streaming and the gateway reports
                                // edit_cap_reached), fall back to deleting the
                                // half-edited placeholder and sending the first
                                // chunk as a fresh message so the user sees the
                                // complete reply without overlap. If delete
                                // fails the placeholder simply remains — same
                                // UX as pre-recovery, not a hard failure.
                                if let Err(e) = adapter.edit_message(&msg, first).await {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "final streaming edit failed; deleting placeholder and sending fresh");
                                    if let Err(de) = adapter.delete_message(&msg).await {
                                        tracing::warn!(error = ?de, platform = %thread_channel.platform, message_id = %msg.message_id, "delete placeholder failed; user will see overlap");
                                    }
                                    if let Err(e2) =
                                        adapter.send_message(&thread_channel, first).await
                                    {
                                        tracing::error!(error = ?e2, platform = %thread_channel.platform, message_id = %msg.message_id, "fallback send_message also failed");
                                        delivery_failed = true;
                                    }
                                }
                                for chunk in chunks.iter().skip(1) {
                                    if let Err(e) =
                                        adapter.send_message(&thread_channel, chunk).await
                                    {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, message_id = %msg.message_id, "streaming overflow chunk send failed");
                                        delivery_failed = true;
                                    }
                                }
                            }
                        }
                    } else {
                        // Send-once: all chunks as new messages
                        // First chunk uses reply_to directive if present
                        let mut first = true;
                        for chunk in &chunks {
                            if first {
                                if let Some(ref reply_id) = directives.reply_to {
                                    if let Err(e) = adapter.send_message_with_reply(
                                        &thread_channel,
                                        chunk,
                                        reply_id,
                                    ).await {
                                        tracing::warn!(error = ?e, platform = %thread_channel.platform, "send-once reply_to first chunk failed");
                                        delivery_failed = true;
                                    }
                                } else if let Err(e) =
                                    adapter.send_message(&thread_channel, chunk).await
                                {
                                    tracing::warn!(error = ?e, platform = %thread_channel.platform, "send-once first chunk failed");
                                    delivery_failed = true;
                                }
                            } else if let Err(e) =
                                adapter.send_message(&thread_channel, chunk).await
                            {
                                tracing::warn!(error = ?e, platform = %thread_channel.platform, "send-once subsequent chunk failed");
                                delivery_failed = true;
                            }
                            first = false;
                        }
                    }

                    // Out-of-band file-send: deliver each recovered marker as its
                    // OWN message straight through the adapter send hook
                    // (Discord/Slack intercept + upload). This bypasses send-once
                    // trimming and every finalize text transform, so an explicit
                    // `<<openab-send-file PATH>>` upload intent is never dropped.
                    for marker in &recovered_send_markers {
                        tracing::info!(marker = %marker, "finalize: direct-sending file-send marker");
                        if let Err(e) = adapter.send_message(&thread_channel, marker).await {
                            tracing::warn!(error = ?e, platform = %thread_channel.platform, "direct file-send marker delivery failed");
                            delivery_failed = true;
                        }
                    }
                    // Original reply is out: let the tail start posting.
                    if let Some(g) = gate_tx.take() {
                        let _ = g.send(());
                    }

                    if delivery_failed {
                        Err(anyhow::anyhow!(
                            "streaming finalization had delivery failures; user view is incomplete"
                        ))
                    } else {
                        Ok(())
                    }
                })
            })
            .await
    }
}

/// Interval between cosmetic streaming edits of the placeholder message.
const COSMETIC_EDIT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(1500);

/// Upper bound on how long finalize waits for an in-flight cosmetic edit to
/// finish before it aborts the edit task. Gateway acked edits already give up
/// after 800ms and fire-and-forget gateway edits return right after the socket
/// write, so this cap is only reached by HTTP adapters stalled on rate limits
/// or slow API calls (Slack allows 30s per call). It bounds the extra tail
/// latency a finished turn can see.
const COSMETIC_EDIT_SETTLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Spawn the post+edit cosmetic streaming loop. Every `COSMETIC_EDIT_INTERVAL`
/// it edits `msg` with the latest content from `rx`, tail-truncated to fit
/// `limit`. The loop exits when the sender is dropped or after repeated edit
/// failures.
fn spawn_cosmetic_edit_loop(
    edit_adapter: Arc<dyn ChatAdapter>,
    edit_msg: MessageRef,
    rx: tokio::sync::watch::Receiver<String>,
    limit: usize,
) -> tokio::task::JoinHandle<()> {
    let mut buf_rx = rx.clone();
    let mut close_rx = rx;
    tokio::spawn(async move {
        let mut last = String::new();
        // Track consecutive edit failures so we can abort cosmetic
        // streaming when the platform stops accepting edits (e.g.
        // Feishu's 20-edits-per-message hard cap, errcode 230072).
        // Once aborted, the final delivery path still runs and the
        // user sees the complete content at turn end.
        let mut consecutive_failures: u32 = 0;
        const MAX_CONSECUTIVE_FAILURES: u32 = 3;
        loop {
            tokio::select! {
                biased;
                // Closure is checked first so the loop exits as soon as
                // `buf_tx` is dropped instead of finishing the sleep. The
                // old loop already skipped the edit after close (because
                // `has_changed()` errs once closed), but it could keep
                // finalize's settle join waiting for up to one interval.
                _ = async { while close_rx.changed().await.is_ok() {} } => break,
                _ = tokio::time::sleep(COSMETIC_EDIT_INTERVAL) => {}
            }
            if buf_rx.has_changed().unwrap_or(false) {
                let content = buf_rx.borrow_and_update().clone();
                if content != last {
                    let display = if content.chars().count() > limit - 100 {
                        format!("…{}", format::truncate_chars_tail(&content, limit - 100))
                    } else {
                        content.clone()
                    };
                    match edit_adapter.edit_message(&edit_msg, &display).await {
                        Ok(_) => {
                            consecutive_failures = 0;
                            last = content;
                        }
                        Err(e) => {
                            consecutive_failures += 1;
                            tracing::debug!(
                                message_id = %edit_msg.message_id,
                                platform = %edit_msg.channel.platform,
                                error = ?e,
                                consecutive_failures,
                                "mid-stream cosmetic edit failed"
                            );
                            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                                tracing::warn!(
                                    message_id = %edit_msg.message_id,
                                    platform = %edit_msg.channel.platform,
                                    consecutive_failures,
                                    "mid-stream cosmetic edit aborted; \
                                     final content will be delivered at turn end"
                                );
                                break;
                            }
                        }
                    }
                }
            }
            if buf_rx.has_changed().is_err() {
                break;
            }
        }
    })
}

/// Wait for the cosmetic edit task to finish after its sender was dropped, so
/// an in-flight edit completes before the authoritative finalize write.
///
/// If the task does not finish within `timeout`, it is aborted and then
/// joined, so the task is gone when this returns and cannot start or resume
/// an edit afterwards. Residual risk on the timeout path: a request the task
/// already wrote to the wire cannot be recalled, and HTTP adapters may send
/// it on a different pooled connection than the finalize write, so it can
/// still arrive last and leave a stale `...<tail>` preview as the visible
/// message until a later edit.
///
/// Returns `true` if the task finished on its own within `timeout`.
async fn settle_cosmetic_edit_task(
    mut handle: tokio::task::JoinHandle<()>,
    timeout: std::time::Duration,
) -> bool {
    if tokio::time::timeout(timeout, &mut handle).await.is_ok() {
        return true;
    }
    tracing::warn!(
        timeout_ms = timeout.as_millis() as u64,
        "cosmetic edit task did not settle at finalize; aborting"
    );
    handle.abort();
    let _ = handle.await;
    false
}

/// Returns true if `content` contains a Discord user/bot mention (`<@123>`, `<@!123>`)
/// or a role mention (`<@&123>`).
/// Used to detect cross-bot mentions so the streaming path can switch from
/// edit (MESSAGE_UPDATE, no mention notification) to delete+send (MESSAGE_CREATE).
fn contains_bot_mention(content: &str) -> bool {
    let mut i = 0;
    let bytes = content.as_bytes();
    while i + 2 < bytes.len() {
        if bytes[i] == b'<' && bytes[i + 1] == b'@' {
            // Skip optional '!' (nickname mention) or '&' (role mention)
            let start = if i + 2 < bytes.len() && (bytes[i + 2] == b'!' || bytes[i + 2] == b'&') {
                i + 3
            } else {
                i + 2
            };
            if start < bytes.len() && bytes[start].is_ascii_digit() {
                if let Some(end) = content[start..].find('>') {
                    if content[start..start + end]
                        .chars()
                        .all(|c| c.is_ascii_digit())
                    {
                        return true;
                    }
                }
            }
            i = start;
        } else {
            i += 1;
        }
    }
    false
}

/// Flatten a tool-call title into a single line safe for inline-code spans.
fn sanitize_title(title: &str) -> String {
    title
        .replace('\r', "")
        .replace('\n', " ; ")
        .replace('`', "'")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolState {
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone)]
struct ToolEntry {
    id: String,
    title: String,
    state: ToolState,
}

impl ToolEntry {
    fn render(&self) -> String {
        let icon = match self.state {
            ToolState::Running => "🔧",
            ToolState::Completed => "✅",
            ToolState::Failed => "❌",
        };
        let suffix = if self.state == ToolState::Running {
            "..."
        } else {
            ""
        };
        format!("{icon} `{}`{}", self.title, suffix)
    }
}

/// Maximum number of **post-grouping** finished/running lines to show
/// individually during streaming before collapsing into a summary line.
///
/// Gates both the streaming finished-branch and the streaming
/// running-branch, and is compared against grouped-line count (a run of
/// N identical repeats counts as ONE line, not N). Once the grouped-line
/// count itself exceeds this threshold the fallback path still fires —
/// the finished branch shows the raw-count summary `✅ N tool(s) completed`
/// and the running branch shows `🔧 N more running` + the trailing few
/// visible groups.
const TOOL_COLLAPSE_THRESHOLD: usize = 3;

/// Streaming-time wrapper around `compose_display`. Masks in-progress relay
/// blocks from the placeholder edit loop when relay is enabled. Pure
/// fast-path (`Cow::Borrowed`) when disabled or text has no opener marker.
///
/// Centralized so all 3 streaming call sites (`Text`, `ToolStart`, `ToolDone`
/// arms) route through it — otherwise a relay block can leak via tool events.
///
/// ACP-platform short-circuit mirrors `display_for`: an ACP client's
/// `agent_message_chunk` stream is append-only, so a re-rendered tool-status
/// prefix would corrupt the deltas. Relay masking is a Slack/Discord-side
/// concern and does not apply there.
fn compose_streaming_display(
    platform_is_acp: bool,
    tool_lines: &[ToolEntry],
    text_buf: &str,
    relay_enabled: bool,
    tool_display: ToolDisplay,
) -> String {
    if platform_is_acp {
        return text_buf.to_string();
    }
    let masked: Cow<'_, str> = if relay_enabled {
        relay::mask_streaming_relay_blocks(text_buf)
    } else {
        Cow::Borrowed(text_buf)
    };
    compose_display(tool_lines, &masked, true, tool_display)
}

/// Collapse a sequence of tool entries into one entry per **consecutive** run
/// of same `(title, state)` — the tuple carries the count.
///
/// Called ONCE over the full unfiltered `tool_lines` slice so adjacency is
/// evaluated in true call order. Callers then filter the resulting groups by
/// state; this prevents `A(Completed), B(Running), A(Completed)` from folding
/// to `A(Completed)×2` after the caller strips Running entries first.
fn group_entries<'a>(
    entries: impl IntoIterator<Item = &'a ToolEntry>,
) -> Vec<(String, ToolState, usize)> {
    let mut out: Vec<(String, ToolState, usize)> = Vec::new();
    for e in entries {
        match out.last_mut() {
            Some((t, s, n)) if *t == e.title && *s == e.state => *n += 1,
            _ => out.push((e.title.clone(), e.state, 1)),
        }
    }
    out
}

/// Render one grouped entry. Repeats append ` (×N)`; for `Running` the count
/// sits BEFORE the trailing `...` so the string reads
/// ``🔧 `curl` (×3)...`` instead of ``🔧 `curl`... (×3)``.
fn render_group(title: &str, state: ToolState, count: usize) -> String {
    let base = ToolEntry {
        id: String::new(),
        title: title.to_string(),
        state,
    }
    .render();
    if count <= 1 {
        return base;
    }
    if state == ToolState::Running {
        let trimmed = base.trim_end_matches("...");
        format!("{trimmed} (×{count})...")
    } else {
        format!("{base} (×{count})")
    }
}

// --- Empty-turn classification (pure helper, unit-testable) ---

/// Message to show the consumer when a silent failure is detected.
pub(crate) const SILENT_FAILURE_MSG: &str = "⚠️ The agent did not produce a response. This usually indicates a backend configuration issue — not an intentional empty reply. Please try again later.";

/// Classify what to display when the composed body is empty.
/// Returns the final content string for the consumer.
pub(crate) fn classify_empty_turn(
    response_error: Option<&str>,
    turn_result: &TurnResult,
) -> String {
    if let Some(err) = response_error {
        format!("⚠️ {err}")
    } else if turn_result.is_silent_failure() {
        SILENT_FAILURE_MSG.to_string()
    } else {
        "_(no response)_".to_string()
    }
}

/// Content to stream/deliver for a reply. ACP gets the raw append-only answer `text`
/// (its `agent_message_chunk` stream is append-only, so a re-rendered `compose_display`
/// tool-status prefix would corrupt the deltas — review F2); tool activity is surfaced
/// separately as structured `tool_call` updates (roadmap). Every other platform gets the
/// tool-merged display.
fn display_for(
    platform_is_acp: bool,
    tool_lines: &[ToolEntry],
    text: &str,
    streaming: bool,
    tool_display: ToolDisplay,
) -> String {
    if platform_is_acp {
        text.to_string()
    } else {
        compose_display(tool_lines, text, streaming, tool_display)
    }
}

fn compose_display(
    tool_lines: &[ToolEntry],
    text: &str,
    streaming: bool,
    tool_display: ToolDisplay,
) -> String {
    let mut out = String::new();
    if !tool_lines.is_empty() && tool_display != ToolDisplay::None {
        let done = tool_lines
            .iter()
            .filter(|e| e.state == ToolState::Completed)
            .count();
        let failed = tool_lines
            .iter()
            .filter(|e| e.state == ToolState::Failed)
            .count();
        let running = tool_lines
            .iter()
            .filter(|e| e.state == ToolState::Running)
            .count();

        match tool_display {
            ToolDisplay::Compact => {
                // Always show count summary, never per-tool details
                let mut parts = Vec::new();
                if done > 0 {
                    parts.push(format!("✅ {done}"));
                }
                if failed > 0 {
                    parts.push(format!("❌ {failed}"));
                }
                if running > 0 {
                    parts.push(format!("🔧 {running}"));
                }
                if !parts.is_empty() {
                    out.push_str(&format!("{} tool(s)\n", parts.join(" · ")));
                }
            }
            ToolDisplay::Full => {
                // Group once over the FULL sequence so adjacency reflects
                // true call order (a Running entry between two identical
                // Completed entries splits them into two groups, not one).
                let groups = group_entries(tool_lines.iter());
                let finished_groups: Vec<&(String, ToolState, usize)> = groups
                    .iter()
                    .filter(|(_, s, _)| *s != ToolState::Running)
                    .collect();
                let running_groups: Vec<&(String, ToolState, usize)> = groups
                    .iter()
                    .filter(|(_, s, _)| *s == ToolState::Running)
                    .collect();

                if streaming {
                    // Threshold on GROUPED-line count, not raw entries: N
                    // repeats of a single tool count as 1, so 4× the same
                    // tool renders as `✅ X (×4)`. The `>THRESHOLD` fallback
                    // still fires once the number of distinct groups itself
                    // exceeds the threshold — that summary reports raw call
                    // counts (`✅ N · ❌ M tool(s) completed`).
                    if finished_groups.len() <= TOOL_COLLAPSE_THRESHOLD {
                        for (t, s, n) in &finished_groups {
                            out.push_str(&render_group(t, *s, *n));
                            out.push('\n');
                        }
                    } else {
                        let mut parts = Vec::new();
                        if done > 0 {
                            parts.push(format!("✅ {done}"));
                        }
                        if failed > 0 {
                            parts.push(format!("❌ {failed}"));
                        }
                        out.push_str(&format!("{} tool(s) completed\n", parts.join(" · ")));
                    }

                    if running_groups.len() <= TOOL_COLLAPSE_THRESHOLD {
                        for (t, s, n) in &running_groups {
                            out.push_str(&render_group(t, *s, *n));
                            out.push('\n');
                        }
                    } else {
                        // Index by group boundary (never split a run) but
                        // report the summary in tool-call units so the number
                        // matches the sibling finished-fallback summary and
                        // the pre-PR raw-count behaviour that users are used
                        // to. A hidden group of `a×2` contributes 2, not 1.
                        let hidden_groups = running_groups.len() - TOOL_COLLAPSE_THRESHOLD;
                        let hidden_calls: usize = running_groups
                            .iter()
                            .take(hidden_groups)
                            .map(|(_, _, n)| *n)
                            .sum();
                        out.push_str(&format!("🔧 {hidden_calls} more running\n"));
                        for (t, s, n) in running_groups.iter().skip(hidden_groups) {
                            out.push_str(&render_group(t, *s, *n));
                            out.push('\n');
                        }
                    }
                } else {
                    for (t, s, n) in &groups {
                        out.push_str(&render_group(t, *s, *n));
                        out.push('\n');
                    }
                }
            }
            ToolDisplay::None => {} // guarded above, but safe no-op
        }
        if !out.is_empty() {
            out.push('\n');
        }
    }
    out.push_str(text.trim_end());
    out
}

/// Format the context-usage footer per the 2026-05-25 OpenAB proposal.
///
/// Returns `None` when usage is below `threshold_pct`, or when called with
/// non-Slack platform (Discord etc. have their own proposal track).
///
/// Returned string is a single italics line (Slack mrkdwn `_..._`) intended
/// to be appended to the final message body with `\n\n` separator.
pub(crate) fn format_context_footer(
    platform: &str,
    used: u64,
    size: u64,
    threshold_pct: u8,
) -> Option<String> {
    if platform != "slack" {
        return None;
    }
    if size == 0 {
        return None;
    }
    let pct = (used as f64 / size as f64 * 100.0).round() as u64;
    if pct < threshold_pct as u64 {
        return None;
    }
    Some(format!(
        "_⚠ ctx: {pct}% ({used}/{size})_",
        used = format_token_count(used),
        size = format_token_count(size),
    ))
}

/// Format a token count compactly: 84231 → "84k", 1_000_000 → "1M".
fn format_token_count(n: u64) -> String {
    if n >= 1_000_000 {
        let m = n as f64 / 1_000_000.0;
        if (m - m.round()).abs() < 0.05 {
            format!("{}M", m.round() as u64)
        } else {
            format!("{m:.1}M")
        }
    } else if n >= 1_000 {
        format!("{}k", (n as f64 / 1_000.0).round() as u64)
    } else {
        format!("{n}")
    }
}

/// Read `OPENAB_CTX_FOOTER_MIN_PCT` env var, default 70.
/// Setting `100` disables the footer entirely. Setting `0` enables always-show.
pub(crate) fn context_footer_threshold() -> u8 {
    std::env::var("OPENAB_CTX_FOOTER_MIN_PCT")
        .ok()
        .and_then(|s| s.parse::<u8>().ok())
        .filter(|&v| v <= 100)
        .unwrap_or(70)
}

fn extract_mentions(content: &str) -> Vec<String> {
    let mut mentions = Vec::new();
    let mut in_fence = false;

    for line in content.split('\n') {
        if line.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }

        let bytes = line.as_bytes();
        let mut i = 0;
        while i + 2 < bytes.len() {
            if bytes[i] == b'<' && bytes[i + 1] == b'@' {
                let (prefix_end, is_role) = if i + 2 < bytes.len() && bytes[i + 2] == b'&' {
                    (i + 3, true)
                } else if i + 2 < bytes.len() && bytes[i + 2] == b'!' {
                    (i + 3, false)
                } else {
                    (i + 2, false)
                };
                if prefix_end < bytes.len() && bytes[prefix_end].is_ascii_digit() {
                    if let Some(end) = line[prefix_end..].find('>') {
                        if line[prefix_end..prefix_end + end]
                            .chars()
                            .all(|c| c.is_ascii_digit())
                        {
                            let uid = &line[prefix_end..prefix_end + end];
                            let normalized = if is_role {
                                format!("<@&{uid}>")
                            } else {
                                format!("<@{uid}>")
                            };
                            if !mentions.contains(&normalized) {
                                mentions.push(normalized);
                            }
                            i = prefix_end + end + 1;
                            continue;
                        }
                    }
                }
                i = prefix_end;
            } else {
                i += 1;
            }
        }
    }
    mentions
}

fn mention_footer_len(mentions: &[String]) -> usize {
    if mentions.is_empty() {
        return 0;
    }
    1 + mentions.iter().map(|m| m.len()).sum::<usize>() + mentions.len().saturating_sub(1)
}

fn propagate_mentions_to_chunks(
    chunks: Vec<String>,
    mentions: &[String],
    limit: usize,
) -> Vec<String> {
    if mentions.is_empty() || chunks.len() <= 1 {
        return chunks;
    }
    chunks
        .into_iter()
        .map(|chunk| {
            let missing: Vec<&String> = mentions
                .iter()
                .filter(|m| !chunk.contains(m.as_str()))
                .collect();
            if missing.is_empty() {
                chunk
            } else {
                let footer = format!(
                    "\n{}",
                    missing
                        .iter()
                        .map(|m| m.as_str())
                        .collect::<Vec<_>>()
                        .join(" ")
                );
                if chunk.chars().count() + footer.chars().count() <= limit {
                    format!("{chunk}{footer}")
                } else {
                    chunk
                }
            }
        })
        .collect()
}

/// Upper bound on a single relay send_message call. A relay send runs inline on
/// the per-lane consumer loop, so an unbounded hang wedges the whole lane (see
/// Fix 1 note in dispatch_relay_block). 15s comfortably covers a normal Slack/
/// Discord post + retry while still failing loudly if the call never returns.
const RELAY_SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// Forward a single relay block to its peer adapter. Caller (the post-stream
/// hook in `stream_prompt_blocks`) handles error reporting back to the origin
/// channel.
async fn dispatch_relay_block(
    ctx: &RelayContext,
    origin_adapter: &Arc<dyn ChatAdapter>,
    _origin_channel: &ChannelRef,
    block: &RelayDirective,
) -> Result<()> {
    let alias_key = format!("{}:{}", block.target_platform, block.target_alias);
    let alias = ctx
        .config
        .aliases
        .get(&alias_key)
        .ok_or_else(|| anyhow!("unknown relay alias: {}", alias_key))?;

    // Fix 2: same-platform relay (e.g. slack→slack: a Slack thread relaying into
    // another Slack channel like #ai-workflow) uses the ORIGIN adapter directly.
    // Resolving ctx.peer("slack") returns the same shared adapter we're already
    // running on (self-peer) — routing the send back through a Weak::upgrade of
    // ourselves is needless indirection. Only reach for the peer registry when
    // the target is a genuinely different platform.
    let sender: Arc<dyn ChatAdapter> = if block.target_platform == origin_adapter.platform() {
        origin_adapter.clone()
    } else {
        ctx.peer(&block.target_platform)
            .ok_or_else(|| anyhow!("no peer adapter for platform: {}", block.target_platform))?
    };

    if relay::contains_relay_marker(&block.body) {
        return Err(anyhow!(
            "loop-guard: relayed body still contains relay marker"
        ));
    }

    let persona = std::env::var("OPENAB_PERSONA_ID").unwrap_or_else(|_| "unknown".to_string());
    let formatted = relay::format_relay_body(
        &ctx.config.prefix_template,
        &persona,
        origin_adapter.platform(),
        &block.body,
    );

    // Security: strip file-send markers from relay bodies. Slack's send_message
    // extracts and uploads file-send markers; a relayed body containing
    // `<<openab-send-file /path>>` would silently upload when targeting Slack.
    // Stripped uniformly for audit consistency.
    let formatted = relay::strip_file_send_markers(&formatted);

    // When relaying INTO Discord, rewrite plain-text @persona mentions (the
    // origin platform flattens cross-platform mentions to text) into real
    // <@id> mentions, so discord.rs's inbound mention gate actually fires for
    // the target bot. No-op for other target platforms / empty map.
    let formatted = if block.target_platform == "discord" {
        relay::resolve_discord_mentions(&formatted, &ctx.config.discord_mentions)
    } else {
        formatted
    };

    let target = ChannelRef {
        platform: block.target_platform.clone(),
        channel_id: alias.channel_id.clone(),
        thread_id: None,
        parent_id: None,
        origin_event_id: None,
    };

    // Peer-side splitting. Adapters' send_message does NOT split internally
    // (split is normally done by AdapterRouter before adapter.send_message).
    // Since relay bypasses that path, we split here using the sender's own
    // message_limit. Loop send_message over chunks.
    //
    // Fix 1: each send is bounded by RELAY_SEND_TIMEOUT. dispatch_relay_block is
    // awaited inline on the per-lane consumer_loop (dispatch.rs) — a send that
    // never returns would wedge that lane forever, silently queuing every
    // subsequent message on the same (thread, sender) key. The timeout converts
    // a hang into an Err the caller already handles (warn + user-facing ⚠️),
    // guaranteeing the consumer loop drains.
    let chunks = format::split_message(&formatted, sender.message_limit());
    for chunk in &chunks {
        tokio::time::timeout(RELAY_SEND_TIMEOUT, sender.send_message(&target, chunk))
            .await
            .map_err(|_| {
                anyhow!(
                    "relay send timed out after {}s (target {}:{})",
                    RELAY_SEND_TIMEOUT.as_secs(),
                    block.target_platform,
                    block.target_alias
                )
            })??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acp_reply_limit_is_unbounded_others_use_adapter_limit() {
        // ACP delivers whole (no chunking → no truncation, review F2); other platforms
        // keep the adapter's limit.
        assert_eq!(reply_message_limit("acp", 4096), usize::MAX);
        assert_eq!(reply_message_limit("discord", 2000), 2000);
        assert_eq!(reply_message_limit("slack", 4096), 4096);
        // and a long reply under the ACP limit is a single chunk (delivered whole)
        let long = "x".repeat(50_000);
        assert_eq!(
            crate::format::split_message(&long, reply_message_limit("acp", 4096)).len(),
            1
        );
    }

    #[test]
    fn resolve_streaming_forces_send_once_for_acp_and_line() {
        // Editable platforms honor the adapter's own streaming preference.
        assert!(resolve_streaming("discord", true));
        assert!(!resolve_streaming("discord", false));
        assert!(resolve_streaming("telegram", true));
        // ACP streams append-only deltas, not cosmetic edits → always send-once.
        assert!(!resolve_streaming("acp", true));
        // LINE: no edit API → send-once.
        assert!(!resolve_streaming("line", true));
    }

    #[test]
    fn select_delivery_text_send_once_keeps_only_final_block() {
        // Simulates: narration "n1" → tool (answer_start→2) → narration "n2"
        // → tool (answer_start→14) → final answer. In send-once mode only the
        // text after the last tool survives.
        let full = "n1[tool]n2[tool]the final answer";
        let answer_start = "n1[tool]n2[tool]".len();
        assert_eq!(
            select_delivery_text(full, answer_start, false),
            "the final answer"
        );
    }

    #[test]
    fn select_delivery_text_streaming_keeps_full_buffer() {
        // Streaming already showed the text live, so the whole buffer is kept
        // regardless of answer_start.
        let full = "narration then answer";
        assert_eq!(select_delivery_text(full, 10, true), full);
    }

    #[test]
    fn select_delivery_text_send_once_no_tools_keeps_everything() {
        // No tool ever completed → answer_start stays 0 → the whole (tool-free)
        // reply is delivered, including a leading session-reset notice.
        let full = "⚠️ _Session expired, starting fresh..._\n\njust the answer";
        assert_eq!(select_delivery_text(full, 0, false), full);
    }

    #[test]
    fn select_delivery_text_stale_offset_falls_back_to_full() {
        // A byte offset past the end (or a non-char-boundary) must not panic —
        // get(..) returns None and we fall back to the full buffer.
        let full = "abc";
        assert_eq!(select_delivery_text(full, 999, false), full);
        // 1 is a non-boundary inside the multi-byte '✓' (3 bytes); fallback.
        assert_eq!(select_delivery_text("✓x", 1, false), "✓x");
    }

    #[test]
    fn select_delivery_recovers_finding_displaced_by_trailing_status_aside() {
        // Real failure mode (Frieren log, rc=124 turn): the model emits the
        // finding, runs a final tool, then tacks on "(背景驗證還在跑…)". Naive
        // send-once trimming would deliver ONLY the post-tool aside and silently
        // drop the finding. answer_start points just past the finding (the last
        // ToolDone offset), so the slice is the aside alone — recovery pulls the
        // finding back.
        let finding = "止血改下去了，但驗證又掛了，這次是不同原因：rc=124 —— 那是 timeout 的退出碼。\
            content script 裡的 timeout 220 gemini 在 220 秒把它砍了。flash 跑完整新聞 prompt\
            （web search + 最多 15 條 + 查證日期）超過 220 秒沒跑完。換句話說 flash 本身能用，\
            但接 grounding 抓 15 條新聞太慢撞到逾時，我量一下它到底要多久再決定拉長逾時還是砍工作量。";
        let aside = "(背景測時跑著，最長 7 分鐘，完成自動回報)";
        let full = format!("{finding}{aside}");
        let answer_start = finding.len();
        assert_eq!(
            select_delivery_text(&full, answer_start, false),
            format!("{finding}\n\n{aside}")
        );
    }

    #[test]
    fn select_delivery_keeps_aside_when_no_substantive_prior_block() {
        // If the text before the last tool is just narration ("我先看一下"), there's
        // no finding to recover — keep the aside as-is rather than resurfacing
        // narration.
        let before = "我先看一下";
        let aside = "(背景跑著，等等回報)";
        let full = format!("{before}{aside}");
        let answer_start = before.len();
        assert_eq!(select_delivery_text(&full, answer_start, false), aside);
    }

    #[test]
    fn select_delivery_real_final_answer_is_never_demoted() {
        // A substantive (non-parenthetical) final block is the answer — the
        // aside-recovery path must not touch it even if a long prior block exists.
        let before = "收到，先讀 config 拿錨點，然後做三處編輯，重啟前嚴格驗證避免事後不能修。";
        let answer = "結論：bridge 重啟成功，PID 50651，跑在新 binary 上，三處修正都生效了。";
        let full = format!("{before}{answer}");
        let answer_start = before.len();
        assert_eq!(select_delivery_text(&full, answer_start, false), answer);
    }

    #[test]
    fn strip_meta_preamble_removes_now_the_reply_line_and_hr() {
        // The exact 2026-06-16 leak shape (preamble + "---" + answer in one block).
        let got = strip_meta_preamble(
            "Now the reply (channel → English, mrkdwn, grounded):\n\n---\n\nJaz is on leave, so I'm covering the backend.",
        );
        assert_eq!(got, "Jaz is on leave, so I'm covering the backend.");
    }

    #[test]
    fn strip_meta_preamble_removes_reply_in_thread_line() {
        let got = strip_meta_preamble("Reply in-thread:\n\nGot it — no ticket, scope locked.");
        assert_eq!(got, "Got it — no ticket, scope locked.");
    }

    #[test]
    fn strip_meta_preamble_removes_persona_id_startup_leak() {
        // The 2026-06-24 leak shape: silent persona-binding echo leaked as the
        // opening line (with code-fence backticks), answer glued in same block.
        let got = strip_meta_preamble(
            "`OPENAB_PERSONA_ID=tifa` — replying.\n\nTurn-based games we can play: 20 Questions, word chain.",
        );
        assert_eq!(
            got,
            "Turn-based games we can play: 20 Questions, word chain."
        );
        // Also the no-backtick form.
        assert_eq!(
            strip_meta_preamble("OPENAB_PERSONA_ID=tifa — replying.\n\nHi there."),
            "Hi there."
        );
    }

    #[test]
    fn strip_meta_preamble_leaves_normal_reply_untouched() {
        // A real answer that just happens to mention "grounded" / "mrkdwn" later
        // must be fully preserved — the ban is position-sensitive, not word-based.
        let body = "Yes, this is grounded in the actual code. I formatted it for mrkdwn.";
        assert_eq!(strip_meta_preamble(body), body);
    }

    #[test]
    fn strip_meta_preamble_is_idempotent() {
        let once = strip_meta_preamble("Reply in-thread:\n\nthe answer");
        assert_eq!(strip_meta_preamble(&once), once);
    }

    #[test]
    fn strip_meta_preamble_handles_stacked_preambles() {
        let got = strip_meta_preamble("Now the reply:\nReply in-thread:\n\nthe answer");
        assert_eq!(got, "the answer");
    }

    #[test]
    fn strip_meta_preamble_keeps_original_if_only_preamble() {
        // Degenerate: nothing but the preamble. Never silently blank the reply.
        let only = "Reply in-thread:";
        assert_eq!(strip_meta_preamble(only), only);
    }

    #[test]
    fn strip_meta_preamble_does_not_match_preamble_words_mid_reply() {
        // "reply in thread" appearing as prose, not as an opening status line.
        let body = "I'll reply in thread so Jaz can follow it later.";
        assert_eq!(strip_meta_preamble(body), body);
    }

    #[test]
    fn split_delivery_send_once_preserves_leading_directive_across_tools() {
        // Regression: a [[reply_to:...]] emitted at output start, followed by
        // narration + a tool, must survive even though the narration is dropped.
        let full = "[[reply_to:101]]\nlet me check...[tool]the final answer";
        let answer_start = "[[reply_to:101]]\nlet me check...[tool]".len();
        let (directives, body) = split_delivery(full, answer_start, false);
        assert_eq!(directives.reply_to.as_deref(), Some("101"));
        assert_eq!(body, "the final answer");
    }

    #[test]
    fn split_delivery_send_once_no_tools_strips_directive_from_body() {
        // No tool ran (answer_start == 0): the slice still carries the header,
        // so the body must have it stripped while directives are still parsed.
        let full = "[[reply_to:55]]\njust the answer";
        let (directives, body) = split_delivery(full, 0, false);
        assert_eq!(directives.reply_to.as_deref(), Some("55"));
        assert_eq!(body, "just the answer");
    }

    #[test]
    fn split_delivery_streaming_keeps_full_body_and_directive() {
        // Streaming keeps the full buffer; directive parsed and stripped once.
        let full = "[[reply_to:7]]\nnarration then answer";
        let (directives, body) = split_delivery(full, 5, true);
        assert_eq!(directives.reply_to.as_deref(), Some("7"));
        assert_eq!(body, "narration then answer");
    }

    // --- finalize_body: four-corner truth table for the reset re-prepend ---
    //
    // The send-once trimming logic in `stream_prompt_blocks` ends with an
    // inline branch that decides whether to re-prepend the session-reset
    // notice. Extracted into the pure helper `finalize_body` so each corner
    // of (reset, keep_full_text, answer_start) can be exercised without a live
    // ACP session. Mirrors the integration-level concern raised in PR #1115
    // peer review (howie group-review, "Important #3").

    #[test]
    fn finalize_body_reset_send_once_with_tools_prepends_notice() {
        // Reset turn, send-once trimming, a tool advanced answer_start past
        // the notice → the slice no longer contains it → re-prepend.
        let body = "the final answer".to_string();
        let out = finalize_body(true, false, 42, body);
        assert_eq!(
            out, "⚠️ _Session expired, starting fresh..._\n\nthe final answer",
            "send-once + reset + tool ran → notice must be re-prepended"
        );
    }

    #[test]
    fn finalize_body_reset_send_once_no_tools_passes_through() {
        // answer_start == 0 means the slice still equals the full buffer,
        // which already starts with the notice → re-prepending would
        // duplicate it.
        let body = "⚠️ _Session expired, starting fresh..._\n\nthe final answer".to_string();
        let out = finalize_body(true, false, 0, body.clone());
        assert_eq!(
            out, body,
            "send-once + reset + no tools → body already carries notice, pass through"
        );
    }

    #[test]
    fn finalize_body_reset_keep_full_passes_through() {
        // keep_full_text means the slice is the whole buffer (incl. the
        // notice) → must not duplicate, regardless of answer_start.
        let body = "⚠️ _Session expired, starting fresh..._\n\nnarration then answer".to_string();
        let out = finalize_body(true, true, 42, body.clone());
        assert_eq!(
            out, body,
            "keep_full_text → body already carries notice, pass through even with tools"
        );
    }

    #[test]
    fn finalize_body_no_reset_send_once_passes_through() {
        // Non-reset turn: there is no notice to manage regardless of other flags.
        let body = "the final answer".to_string();
        assert_eq!(
            finalize_body(false, false, 42, body.clone()),
            body,
            "no reset → never prepend (send-once + tools)"
        );
    }

    #[test]
    fn finalize_body_no_reset_keep_full_passes_through() {
        // Non-reset turn with keep_full_text: notice is absent, pass through.
        let body = "the final answer".to_string();
        assert_eq!(
            finalize_body(false, true, 0, body.clone()),
            body,
            "no reset → never prepend (keep_full + no tools)"
        );
    }

    /// Compile-time regression guard: use_streaming() is a required trait method
    /// (no default). Any adapter that forgets to implement it will fail to compile.
    /// This test documents the contract — see PR #503 / issue #502 for context.
    #[test]
    fn use_streaming_is_required_method() {
        // If use_streaming() had a default impl, this test module would still
        // compile even if an adapter forgot to override it. The real guard is
        // the trait definition itself — this test exists as documentation and
        // to catch if someone re-adds a default.
        struct TestAdapter;

        #[async_trait]
        impl ChatAdapter for TestAdapter {
            fn platform(&self) -> &'static str {
                "test"
            }
            fn message_limit(&self) -> usize {
                2000
            }
            async fn send_message(&self, _: &ChannelRef, _: &str) -> Result<MessageRef> {
                unimplemented!()
            }
            async fn create_thread(
                &self,
                _: &ChannelRef,
                _: &MessageRef,
                _: &str,
            ) -> Result<ChannelRef> {
                unimplemented!()
            }
            async fn add_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
                Ok(())
            }
            async fn remove_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
                Ok(())
            }
            // use_streaming() MUST be declared — removing this line should fail compilation
            fn use_streaming(&self, _other_bot_present: bool) -> bool {
                false
            }
        }

        let adapter = TestAdapter;
        // Verify the method is callable and returns the declared value
        assert!(!adapter.use_streaming(false));
        // renders_native_tables defaults to false: platforms that don't override
        // it keep the table→code/bullets conversion (e.g. Discord, Gateway).
        assert!(!adapter.renders_native_tables("discord"));
    }

    #[test]
    fn origin_event_id_excluded_from_eq() {
        let a = ChannelRef {
            platform: "line".into(),
            channel_id: "U123".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: Some("evt_aaa".into()),
        };
        let b = ChannelRef {
            platform: "line".into(),
            channel_id: "U123".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: Some("evt_bbb".into()),
        };
        assert_eq!(a, b, "same channel with different event IDs must be equal");
    }

    #[test]
    fn origin_event_id_excluded_from_hash() {
        use std::collections::HashMap;
        let a = ChannelRef {
            platform: "line".into(),
            channel_id: "U123".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: Some("evt_aaa".into()),
        };
        let b = ChannelRef {
            platform: "line".into(),
            channel_id: "U123".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: Some("evt_bbb".into()),
        };
        let mut map = HashMap::new();
        map.insert(a, "first");
        // b should hit the same bucket and overwrite
        map.insert(b, "second");
        assert_eq!(map.len(), 1);
        assert_eq!(map.values().next(), Some(&"second"));
    }

    #[test]
    fn origin_event_id_survives_clone() {
        let ch = ChannelRef {
            platform: "line".into(),
            channel_id: "U123".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: Some("evt_abc".into()),
        };
        // Simulates create_thread propagation: clone preserves origin_event_id
        let thread_ch = ChannelRef {
            thread_id: Some("topic_1".into()),
            origin_event_id: ch.origin_event_id.clone(),
            ..ch.clone()
        };
        assert_eq!(thread_ch.origin_event_id.as_deref(), Some("evt_abc"));
    }

    fn tool(id: &str, title: &str, state: ToolState) -> ToolEntry {
        ToolEntry {
            id: id.into(),
            title: title.into(),
            state,
        }
    }

    #[test]
    fn compose_display_full_shows_complete_title() {
        let tools = vec![tool(
            "1",
            "curl -s https://example.com",
            ToolState::Completed,
        )];
        let out = compose_display(&tools, "done", false, ToolDisplay::Full);
        assert!(out.contains("`curl -s https://example.com`"));
    }

    #[test]
    fn compose_display_compact_shows_count_summary() {
        let tools = vec![
            tool("1", "curl -s https://example.com", ToolState::Completed),
            tool("2", "grep -r pattern src/", ToolState::Completed),
            tool("3", "cat /etc/hosts", ToolState::Failed),
        ];
        let out = compose_display(&tools, "done", false, ToolDisplay::Compact);
        assert!(out.contains("✅ 2"), "expected completed count: {out}");
        assert!(out.contains("❌ 1"), "expected failed count: {out}");
        assert!(out.contains("tool(s)"), "expected tool(s) label: {out}");
        // Must NOT contain individual tool names
        assert!(!out.contains("curl"), "should not show tool names: {out}");
        assert!(!out.contains("grep"), "should not show tool names: {out}");
    }

    #[test]
    fn compose_display_compact_shows_running_count() {
        let tools = vec![
            tool("1", "curl", ToolState::Completed),
            tool("2", "npm install", ToolState::Running),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Compact);
        assert!(out.contains("✅ 1"), "expected completed count: {out}");
        assert!(out.contains("🔧 1"), "expected running count: {out}");
    }

    #[test]
    fn compose_display_full_collapses_consecutive_duplicates() {
        // Claude often calls the same tool multiple times in a row (e.g. three
        // ToolSearch calls to look up related MCP tools). Show one line with a
        // ×N suffix instead of three identical lines.
        let tools = vec![
            tool("1", "ToolSearch", ToolState::Completed),
            tool("2", "ToolSearch", ToolState::Completed),
            tool("3", "ToolSearch", ToolState::Completed),
        ];
        let out = compose_display(&tools, "done", false, ToolDisplay::Full);
        assert!(
            out.contains("`ToolSearch` (×3)"),
            "expected grouped line: {out}"
        );
        // Must render only one tool line, not three
        assert_eq!(out.matches("`ToolSearch`").count(), 1, "output: {out}");
    }

    #[test]
    fn compose_display_full_preserves_order_across_different_titles() {
        // A `curl` between two `grep`s should not merge the grep entries.
        let tools = vec![
            tool("1", "grep", ToolState::Completed),
            tool("2", "curl", ToolState::Completed),
            tool("3", "grep", ToolState::Completed),
        ];
        let out = compose_display(&tools, "done", false, ToolDisplay::Full);
        assert!(
            !out.contains("(×"),
            "should not collapse across order: {out}"
        );
        assert_eq!(out.matches("`grep`").count(), 2, "output: {out}");
        assert_eq!(out.matches("`curl`").count(), 1, "output: {out}");
    }

    #[test]
    fn compose_display_full_groups_mixed_state_runs_separately() {
        // Same title but different states must NOT merge (completed vs failed).
        let tools = vec![
            tool("1", "curl", ToolState::Completed),
            tool("2", "curl", ToolState::Failed),
            tool("3", "curl", ToolState::Failed),
        ];
        let out = compose_display(&tools, "done", false, ToolDisplay::Full);
        assert!(out.contains("✅ `curl`"), "output: {out}");
        assert!(out.contains("❌ `curl` (×2)"), "output: {out}");
    }

    #[test]
    fn compose_display_full_streaming_groups_beyond_threshold_dups() {
        // 5 identical entries: raw count 5 > TOOL_COLLAPSE_THRESHOLD (3), but
        // group count is 1, so the grouped line MUST render — never the
        // generic "5 tool(s) completed" fallback. Regression test for the
        // reviewer's finding that the threshold used to gate on raw count.
        let tools = vec![
            tool("1", "ToolSearch", ToolState::Completed),
            tool("2", "ToolSearch", ToolState::Completed),
            tool("3", "ToolSearch", ToolState::Completed),
            tool("4", "ToolSearch", ToolState::Completed),
            tool("5", "ToolSearch", ToolState::Completed),
        ];
        let out = compose_display(&tools, "done", true, ToolDisplay::Full);
        assert!(
            out.contains("`ToolSearch` (×5)"),
            "expected grouped ×5 line: {out}"
        );
        assert!(
            !out.contains("5 tool(s) completed"),
            "should not fall back to count summary: {out}"
        );
    }

    #[test]
    fn compose_display_full_streaming_running_dups_collapse() {
        // The streaming Running branch also has to collapse identical
        // in-flight tool invocations (rare in claude-agent-acp, common with
        // parallel-tool-call backends). (×N) sits BEFORE the `...` so the
        // marker keeps its "still working" meaning.
        let tools = vec![
            tool("1", "curl", ToolState::Running),
            tool("2", "curl", ToolState::Running),
            tool("3", "curl", ToolState::Running),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Full);
        assert!(
            out.contains("`curl` (×3)..."),
            "expected running (×N) before ...: {out}"
        );
        assert_eq!(out.matches("`curl`").count(), 1, "output: {out}");
    }

    #[test]
    fn compose_display_full_streaming_true_order_preserved_across_state_boundaries() {
        // Reviewer finding #1: A(Completed), B(Running), A(Completed) must
        // NOT collapse into A(×2). Filtering Running out AFTER grouping (as
        // this PR now does) keeps the two A entries as distinct groups so
        // the finished-view still shows two lines, matching true call order.
        let tools = vec![
            tool("1", "ToolSearch", ToolState::Completed),
            tool("2", "Bash", ToolState::Running),
            tool("3", "ToolSearch", ToolState::Completed),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Full);
        assert!(
            !out.contains("(×2)"),
            "must not merge non-adjacent finished entries across a Running: {out}"
        );
        assert_eq!(
            out.matches("`ToolSearch`").count(),
            2,
            "expected two separate ToolSearch lines: {out}"
        );
        assert!(out.contains("`Bash`"), "output: {out}");
    }

    #[test]
    fn compose_display_full_streaming_running_hidden_count_is_tool_calls_not_groups() {
        // Fixture: 7 running entries in 5 groups — a(×2), b(×2), c, d, e.
        // At `TOOL_COLLAPSE_THRESHOLD = 3`, hidden_groups = 2 (`a` + `b`),
        // representing 4 tool calls. The summary must say "4 more running",
        // matching the raw-count units used by the sibling finished-branch
        // fallback and the pre-PR behaviour. Regression test for reviewer
        // finding F1: previously the summary reported hidden group count.
        let tools = vec![
            tool("1", "a", ToolState::Running),
            tool("2", "a", ToolState::Running),
            tool("3", "b", ToolState::Running),
            tool("4", "b", ToolState::Running),
            tool("5", "c", ToolState::Running),
            tool("6", "d", ToolState::Running),
            tool("7", "e", ToolState::Running),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Full);
        assert!(
            out.contains("🔧 4 more running"),
            "hidden summary must count tool calls: {out}"
        );
        assert!(
            !out.contains("🔧 2 more running"),
            "must not report hidden group count: {out}"
        );
        // Visible tail = last THRESHOLD groups = c, d, e (each ×1).
        // Neither hidden group (a, b) should appear in the visible tail.
        assert!(!out.contains("`a`"), "`a` should be hidden: {out}");
        assert!(!out.contains("`b`"), "`b` should be hidden: {out}");
        assert!(out.contains("🔧 `c`..."), "output: {out}");
        assert!(out.contains("🔧 `d`..."), "output: {out}");
        assert!(out.contains("🔧 `e`..."), "output: {out}");
    }

    #[test]
    fn compose_display_full_streaming_hidden_boundary_preserves_group() {
        // Fixture per reviewer F2: `[a, b, b, c, d]` — 5 entries, 4 groups.
        // With correct group-boundary skipping, `a` is hidden and the
        // visible tail is `b(×2), c, d`. A regression to raw-entry skipping
        // would hide `[a, b]` (leaving a bare `b, c, d` and losing the
        // `(×2)` collapse). Pinning the exact strings catches both the raw
        // vs group indexing bug AND F1 (hidden count in tool-call units:
        // 1 group hidden = 1 tool hidden).
        let tools = vec![
            tool("1", "a", ToolState::Running),
            tool("2", "b", ToolState::Running),
            tool("3", "b", ToolState::Running),
            tool("4", "c", ToolState::Running),
            tool("5", "d", ToolState::Running),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Full);
        assert!(
            out.contains("🔧 1 more running"),
            "expected exact hidden count 1: {out}"
        );
        assert!(
            out.contains("🔧 `b` (×2)..."),
            "grouped `b (×2)` must survive in visible tail: {out}"
        );
        assert_eq!(
            out.matches("`b`").count(),
            1,
            "must not split the grouped `b` run across boundary: {out}"
        );
        assert!(out.contains("🔧 `c`..."), "output: {out}");
        assert!(out.contains("🔧 `d`..."), "output: {out}");
        assert!(!out.contains("`a`"), "`a` should be hidden: {out}");
    }

    #[test]
    fn compose_display_full_streaming_finished_fallback_reports_raw_counts() {
        // >TOOL_COLLAPSE_THRESHOLD distinct FINISHED groups triggers the
        // fallback branch that was previously untested (reviewer F5). The
        // summary must report raw call counts (deliberately different units
        // from the group-count threshold gate above it): `a(×2) + b + c + d`
        // = 5 successes, plus a failed `e` = 1 failure. String is exactly
        // "✅ 5 · ❌ 1 tool(s) completed".
        let tools = vec![
            tool("1", "a", ToolState::Completed),
            tool("2", "a", ToolState::Completed),
            tool("3", "b", ToolState::Completed),
            tool("4", "c", ToolState::Completed),
            tool("5", "d", ToolState::Completed),
            tool("6", "e", ToolState::Failed),
        ];
        let out = compose_display(&tools, "answer", true, ToolDisplay::Full);
        assert!(
            out.contains("✅ 5 · ❌ 1 tool(s) completed"),
            "expected raw-count fallback summary: {out}"
        );
        // Individual lines must NOT appear (we're in the fallback branch).
        assert!(!out.contains("`a`"), "individual lines suppressed: {out}");
        assert!(!out.contains("(×2)"), "grouped line suppressed: {out}");
    }

    #[test]
    fn compose_display_full_streaming_finished_at_threshold_shows_lines() {
        // Boundary: EXACTLY `TOOL_COLLAPSE_THRESHOLD` distinct groups still
        // renders individual lines (gate uses `<=`). Companion to the >3
        // fallback test above — together they pin the boundary against a
        // silent `<=` → `<` regression. Reviewer F4.
        let tools = vec![
            tool("1", "a", ToolState::Completed),
            tool("2", "b", ToolState::Completed),
            tool("3", "c", ToolState::Completed),
        ];
        let out = compose_display(&tools, "answer", true, ToolDisplay::Full);
        assert!(out.contains("✅ `a`"), "output: {out}");
        assert!(out.contains("✅ `b`"), "output: {out}");
        assert!(out.contains("✅ `c`"), "output: {out}");
        assert!(
            !out.contains("tool(s) completed"),
            "must not fall through to summary at threshold: {out}"
        );
    }

    #[test]
    fn compose_display_full_streaming_running_at_threshold_shows_lines() {
        // Same boundary check for the running branch.
        let tools = vec![
            tool("1", "a", ToolState::Running),
            tool("2", "b", ToolState::Running),
            tool("3", "c", ToolState::Running),
        ];
        let out = compose_display(&tools, "", true, ToolDisplay::Full);
        assert!(out.contains("🔧 `a`..."), "output: {out}");
        assert!(out.contains("🔧 `b`..."), "output: {out}");
        assert!(out.contains("🔧 `c`..."), "output: {out}");
        assert!(
            !out.contains("more running"),
            "must not fall through to summary at threshold: {out}"
        );
    }

    #[test]
    fn compose_display_none_hides_tools() {
        let tools = vec![tool(
            "1",
            "curl -s https://example.com",
            ToolState::Completed,
        )];
        let out = compose_display(&tools, "response text", false, ToolDisplay::None);
        assert_eq!(out, "response text");
    }

    #[test]
    fn context_footer_skips_below_threshold() {
        // 69% on a 1M window with default 70 threshold → no footer.
        assert!(format_context_footer("slack", 690_000, 1_000_000, 70).is_none());
    }

    #[test]
    fn context_footer_appears_at_or_above_threshold() {
        let out = format_context_footer("slack", 780_000, 1_000_000, 70).unwrap();
        assert!(out.starts_with("_⚠ ctx: 78%"));
        assert!(out.contains("(780k/1M)"));
        assert!(out.ends_with("_"));
    }

    #[test]
    fn context_footer_skipped_for_non_slack() {
        // Proposal scope is Slack only; Discord gets its own track later.
        assert!(format_context_footer("discord", 900_000, 1_000_000, 70).is_none());
    }

    #[test]
    fn context_footer_handles_zero_size_gracefully() {
        // Defensive: don't divide by zero if ACP ever sends size=0.
        assert!(format_context_footer("slack", 1000, 0, 70).is_none());
    }

    #[test]
    fn context_footer_threshold_zero_always_shows() {
        // Edge case: threshold=0 means show even at low usage.
        assert!(format_context_footer("slack", 1000, 1_000_000, 0).is_some());
    }

    #[test]
    fn format_token_count_compact() {
        assert_eq!(format_token_count(999), "999");
        assert_eq!(format_token_count(1_000), "1k");
        assert_eq!(format_token_count(84_231), "84k");
        assert_eq!(format_token_count(999_999), "1000k");
        assert_eq!(format_token_count(1_000_000), "1M");
        assert_eq!(format_token_count(1_500_000), "1.5M");
    }

    #[test]
    fn contains_bot_mention_user() {
        assert!(contains_bot_mention("hello <@1234567890> world"));
    }

    #[test]
    fn contains_bot_mention_nickname() {
        assert!(contains_bot_mention("hey <@!9876543210>"));
    }

    #[test]
    fn contains_bot_mention_role() {
        assert!(contains_bot_mention("calling <@&1496247626675257384>"));
    }

    #[test]
    fn contains_bot_mention_no_match() {
        assert!(!contains_bot_mention("hello world"));
        assert!(!contains_bot_mention("email user@example.com"));
        assert!(!contains_bot_mention("<@not_a_number>"));
        assert!(!contains_bot_mention("<#123456>")); // channel mention
    }

    #[test]
    fn contains_bot_mention_embedded() {
        assert!(contains_bot_mention("請問 <@1501788608439386172> 1+1=?"));
    }
}

#[cfg(test)]
mod directive_tests {
    use super::parse_output_directives;
    use super::{classify_empty_turn, SILENT_FAILURE_MSG};
    use crate::acp::TurnResult;

    #[test]
    fn parse_reply_to_directive() {
        let input = "[[reply_to:1502606076451885136]]\nHello world";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("1502606076451885136".to_string()));
        assert_eq!(content, "Hello world");
    }

    #[test]
    fn parse_no_directives() {
        let input = "Just plain content\nwith multiple lines";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, None);
        assert_eq!(content, input);
    }

    #[test]
    fn parse_multiple_directives() {
        let input = "[[reply_to:123456]]\n[[unknown_key:value]]\nContent here";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("123456".to_string()));
        assert_eq!(content, "Content here");
    }

    #[test]
    fn parse_invalid_reply_to_rejects_whitespace() {
        let input = "[[reply_to:has spaces]]\nContent";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, None);
        assert_eq!(content, "Content");
    }

    #[test]
    fn parse_slack_ts_format_accepted() {
        let input = "[[reply_to:1234567890.123456]]\nContent";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("1234567890.123456".to_string()));
        assert_eq!(content, "Content");
    }

    #[test]
    fn parse_empty_reply_to() {
        let input = "[[reply_to:]]\nContent";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, None);
        assert_eq!(content, "Content");
    }

    #[test]
    fn parse_crlf_line_endings() {
        let input = "[[reply_to:999]]\r\nContent with CRLF";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("999".to_string()));
        assert_eq!(content, "Content with CRLF");
    }

    #[test]
    fn parse_directive_only_no_content() {
        let input = "[[reply_to:123]]";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("123".to_string()));
        assert_eq!(content, "");
    }

    #[test]
    fn parse_non_directive_line_stops_parsing() {
        let input = "Normal first line\n[[reply_to:123]]\nMore content";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, None);
        assert_eq!(content, input);
    }

    #[test]
    fn parse_duplicate_reply_to_last_wins() {
        let input = "[[reply_to:111]]\n[[reply_to:222]]\nContent";
        let (directives, content) = parse_output_directives(input);
        // Last value wins
        assert_eq!(directives.reply_to, Some("222".to_string()));
        assert_eq!(content, "Content");
    }

    #[test]
    fn parse_crlf_multiple_directives() {
        let input = "[[reply_to:456]]\r\n[[unknown:x]]\r\nContent after CRLF";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("456".to_string()));
        assert_eq!(content, "Content after CRLF");
    }

    #[test]
    fn parse_bracket_without_colon_preserved() {
        // [[Note]] has no colon — not a directive, preserved as content
        let input = "[[Summary]]\nThis is body text";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, None);
        assert_eq!(content, input);
    }

    #[test]
    fn parse_reply_to_with_inline_content() {
        // Agent puts content on same line as directive — should still parse
        let input = "[[reply_to:1502724086474870926]]  @BOT I'm on standby";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("1502724086474870926".to_string()));
        assert_eq!(content, "@BOT I'm on standby");
    }

    #[test]
    fn parse_reply_to_inline_with_more_lines() {
        let input = "[[reply_to:123]]  First line\nSecond line\nThird line";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("123".to_string()));
        assert_eq!(content, "First line\nSecond line\nThird line");
    }

    #[test]
    fn parse_reply_to_no_space_before_content() {
        // No space between ]] and content
        let input = "[[reply_to:1502724086474870926]]收到";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("1502724086474870926".to_string()));
        assert_eq!(content, "收到");
    }

    #[test]
    fn parse_reply_to_inline_with_mention() {
        // Real-world case: directive followed by Discord mention
        let input = "[[reply_to:1502724086474870926]]  <@1490365068863606784> 我 standby";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("1502724086474870926".to_string()));
        assert_eq!(content, "<@1490365068863606784> 我 standby");
    }

    #[test]
    fn parse_reply_to_inline_only_spaces() {
        // Trailing spaces only — no real content, should be empty
        let input = "[[reply_to:123]]   ";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("123".to_string()));
        assert_eq!(content, "");
    }

    #[test]
    fn parse_reply_to_with_brackets_in_content() {
        // Content after ]] contains brackets — should not confuse parser
        let input = "[[reply_to:456]]  看看 [[這個]] 怎麼樣";
        let (directives, content) = parse_output_directives(input);
        assert_eq!(directives.reply_to, Some("456".to_string()));
        assert_eq!(content, "看看 [[這個]] 怎麼樣");
    }

    // --- classify_empty_turn: adapter-level finalization tests ---

    #[test]
    fn empty_turn_silent_failure_produces_diagnostic() {
        let tr = TurnResult {
            stop_reason: Some("end_turn".into()),
            output_tokens: Some(0),
            input_tokens: Some(0),
            total_tokens: Some(0),
        };
        let result = classify_empty_turn(None, &tr);
        assert_eq!(result, SILENT_FAILURE_MSG);
    }

    #[test]
    fn empty_turn_silent_failure_nonzero_input_still_diagnostic() {
        let tr = TurnResult {
            stop_reason: Some("end_turn".into()),
            output_tokens: Some(0),
            input_tokens: Some(150),
            total_tokens: Some(150),
        };
        let result = classify_empty_turn(None, &tr);
        assert_eq!(result, SILENT_FAILURE_MSG);
    }

    #[test]
    fn empty_turn_response_error_takes_precedence() {
        let tr = TurnResult {
            stop_reason: Some("end_turn".into()),
            output_tokens: Some(0),
            input_tokens: Some(0),
            total_tokens: Some(0),
        };
        let result = classify_empty_turn(Some("Agent process died"), &tr);
        assert_eq!(result, "⚠️ Agent process died");
    }

    #[test]
    fn empty_turn_missing_usage_shows_no_response() {
        let tr = TurnResult::default();
        let result = classify_empty_turn(None, &tr);
        assert_eq!(result, "_(no response)_");
    }

    #[test]
    fn empty_turn_nonzero_output_shows_no_response() {
        let tr = TurnResult {
            stop_reason: Some("end_turn".into()),
            output_tokens: Some(50),
            input_tokens: Some(10),
            total_tokens: Some(60),
        };
        let result = classify_empty_turn(None, &tr);
        assert_eq!(result, "_(no response)_");
    }

    #[test]
    fn empty_turn_different_stop_reason_shows_no_response() {
        let tr = TurnResult {
            stop_reason: Some("max_tokens".into()),
            output_tokens: Some(0),
            input_tokens: Some(10),
            total_tokens: Some(10),
        };
        let result = classify_empty_turn(None, &tr);
        assert_eq!(result, "_(no response)_");
    }
}

#[cfg(test)]
mod cosmetic_edit_tests {
    //! Deterministic tests for the cosmetic edit loop and the finalize settle
    //! join (`spawn_cosmetic_edit_loop` / `settle_cosmetic_edit_task`). They run
    //! on paused time, so timer-driven paths finish instantly and in a fixed
    //! order.
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::{watch, Notify};
    use tokio::task::JoinHandle;

    /// Records every completed `edit_message` call. While `gate_next` is set,
    /// the next edit signals `started` and then blocks until `release` is
    /// notified, which simulates one slow in-flight request. Later edits (for
    /// example the finalize write) go through immediately.
    struct RecordingAdapter {
        edits: Mutex<Vec<String>>,
        gate_next: AtomicBool,
        started: Notify,
        release: Notify,
    }

    impl RecordingAdapter {
        fn new(gate_next: bool) -> Arc<Self> {
            Arc::new(Self {
                edits: Mutex::new(Vec::new()),
                gate_next: AtomicBool::new(gate_next),
                started: Notify::new(),
                release: Notify::new(),
            })
        }

        fn edits(&self) -> Vec<String> {
            self.edits.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ChatAdapter for RecordingAdapter {
        fn platform(&self) -> &'static str {
            "test"
        }
        fn message_limit(&self) -> usize {
            2000
        }
        async fn send_message(&self, _: &ChannelRef, _: &str) -> Result<MessageRef> {
            unimplemented!()
        }
        async fn create_thread(
            &self,
            _: &ChannelRef,
            _: &MessageRef,
            _: &str,
        ) -> Result<ChannelRef> {
            unimplemented!()
        }
        async fn add_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
            Ok(())
        }
        async fn remove_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
            Ok(())
        }
        async fn edit_message(&self, _: &MessageRef, content: &str) -> Result<()> {
            if self.gate_next.swap(false, Ordering::SeqCst) {
                self.started.notify_one();
                self.release.notified().await;
            }
            self.edits.lock().unwrap().push(content.to_string());
            Ok(())
        }
        fn use_streaming(&self, _other_bot_present: bool) -> bool {
            true
        }
    }

    fn test_msg() -> MessageRef {
        MessageRef {
            channel: ChannelRef {
                platform: "test".into(),
                channel_id: "C1".into(),
                thread_id: None,
                parent_id: None,
                origin_event_id: None,
            },
            message_id: "M1".into(),
        }
    }

    fn spawn_loop(adapter: &Arc<RecordingAdapter>) -> (watch::Sender<String>, JoinHandle<()>) {
        let (tx, rx) = watch::channel(String::new());
        let dyn_adapter: Arc<dyn ChatAdapter> = adapter.clone();
        let handle = spawn_cosmetic_edit_loop(dyn_adapter, test_msg(), rx, 2000);
        (tx, handle)
    }

    /// Closing the channel during the sleep exits the loop immediately: no
    /// edit is sent for the pending value, and settle does not wait out the
    /// rest of the interval.
    #[tokio::test(start_paused = true)]
    async fn close_during_sleep_exits_without_edit() {
        let adapter = RecordingAdapter::new(false);
        let (tx, handle) = spawn_loop(&adapter);
        tx.send("pending".into()).unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        drop(tx);
        let start = tokio::time::Instant::now();
        assert!(settle_cosmetic_edit_task(handle, COSMETIC_EDIT_SETTLE_TIMEOUT).await);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(adapter.edits().is_empty());
    }

    /// An edit that is in flight when the turn ends finishes before settle
    /// returns, so the finalize write that follows is recorded last.
    #[tokio::test(start_paused = true)]
    async fn in_flight_edit_settles_before_finalize() {
        let adapter = RecordingAdapter::new(true);
        let (tx, handle) = spawn_loop(&adapter);
        tx.send("preview".into()).unwrap();
        adapter.started.notified().await;

        drop(tx);
        let releaser = {
            let adapter = adapter.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                adapter.release.notify_one();
            })
        };
        let start = tokio::time::Instant::now();
        assert!(settle_cosmetic_edit_task(handle, COSMETIC_EDIT_SETTLE_TIMEOUT).await);
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        releaser.await.unwrap();

        // Stand-in for the authoritative finalize write.
        adapter.edit_message(&test_msg(), "final").await.unwrap();
        assert_eq!(
            adapter.edits(),
            vec!["preview".to_string(), "final".to_string()]
        );
    }

    /// An edit blocked past the settle cap is aborted and joined: settle
    /// returns at the cap, the task has already dropped its adapter handle,
    /// and the stale edit is never recorded, even if the blocked request is
    /// released later.
    #[tokio::test(start_paused = true)]
    async fn stalled_edit_is_aborted_and_joined_at_cap() {
        let adapter = RecordingAdapter::new(true);
        let (tx, handle) = spawn_loop(&adapter);
        tx.send("stale".into()).unwrap();
        adapter.started.notified().await;

        drop(tx);
        let start = tokio::time::Instant::now();
        assert!(!settle_cosmetic_edit_task(handle, COSMETIC_EDIT_SETTLE_TIMEOUT).await);
        assert_eq!(start.elapsed(), COSMETIC_EDIT_SETTLE_TIMEOUT);
        // The join dropped the task future, so only this test holds the
        // adapter. Without the join, the aborted task could still be alive.
        assert_eq!(Arc::strong_count(&adapter), 1);

        adapter.release.notify_one();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(adapter.edits().is_empty());
    }

    #[test]
    fn telegram_thread_pool_keys_include_chat_id_and_stay_distinct_across_groups() {
        let group_a = ChannelRef {
            platform: "telegram".into(),
            channel_id: "-1001111111111".into(),
            thread_id: Some("42".into()),
            parent_id: None,
            origin_event_id: None,
        };
        let group_b = ChannelRef {
            platform: "telegram".into(),
            channel_id: "-1002222222222".into(),
            thread_id: Some("42".into()),
            parent_id: None,
            origin_event_id: None,
        };
        assert_eq!(group_a.pool_key(), "telegram:-1001111111111:42");
        assert_eq!(group_b.pool_key(), "telegram:-1002222222222:42");
        assert_ne!(group_a.pool_key(), group_b.pool_key());

        // Non-thread Telegram group and DM keep telegram:<chat_id>.
        let non_thread_group = ChannelRef {
            platform: "telegram".into(),
            channel_id: "-1001111111111".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: None,
        };
        let dm = ChannelRef {
            platform: "telegram".into(),
            channel_id: "5123456789".into(),
            thread_id: None,
            parent_id: None,
            origin_event_id: None,
        };
        assert_eq!(non_thread_group.pool_key(), "telegram:-1001111111111");
        assert_eq!(dm.pool_key(), "telegram:5123456789");

        // Slack threads include channel_id because thread_ts is channel-scoped.
        assert_eq!(
            session_pool_key("slack", "C123", Some("1700000000.123456")),
            "slack:C123:1700000000.123456"
        );
        assert_ne!(
            session_pool_key("slack", "C123", Some("1700000000.123456")),
            session_pool_key("slack", "C456", Some("1700000000.123456")),
        );
        assert_eq!(session_pool_key("slack", "C123", None), "slack:C123");

        // Other platforms keep <platform>:<thread_id> or <platform>:<channel_id>.
        assert_eq!(
            session_pool_key("feishu", "oc_1", Some("om_root")),
            "feishu:om_root"
        );
        assert_eq!(session_pool_key("discord", "999", None), "discord:999");
    }
}
