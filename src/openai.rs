use std::convert::Infallible;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::UnboundedReceiverStream;
use uuid::Uuid;

use crate::http::AppState;
use crate::runner::{CompletionStreamEvent, GatewayError};

const SSE_KEEPALIVE_SECONDS: u64 = 15;

const STATELESS_COMPLETION_PREAMBLE: &str = "\
[STATELESS COMPLETION MODE]\n\
You are operating strictly as a stateless LLM completion backend for an external orchestrator.\n\
- Do NOT invoke any built-in tools (no shell commands, file reads/writes, web search, or subagents).\n\
- Follow the <system> instructions below as your sole instructions and required output format.\n\
- Reply directly with only the assistant's next response to the conversation below.\n\n";

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChatCompletionRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub stream_options: Option<StreamOptions>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct StreamOptions {
    #[serde(default)]
    pub include_usage: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChatMessage {
    pub role: String,
    #[serde(default)]
    pub content: Option<MessageContent>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub tool_calls: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(crate) enum MessageContent {
    Text(String),
    Parts(Vec<ContentPart>),
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ContentPart {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub image_url: Option<ImageUrl>,
    #[serde(default)]
    pub input_audio: Option<InputAudio>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InputAudio {
    pub data: String,
    pub format: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(crate) enum ImageUrl {
    Url(String),
    Obj { url: String },
}

impl ImageUrl {
    fn as_str(&self) -> &str {
        match self {
            ImageUrl::Url(s) => s.as_str(),
            ImageUrl::Obj { url } => url.as_str(),
        }
    }
}

fn unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn openai_error_response(status: StatusCode, err_type: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "message": message.into(),
                "type": err_type,
                "param": Value::Null,
                "code": Value::Null,
            }
        })),
    )
        .into_response()
}

fn map_openai_error(err: GatewayError) -> Response {
    let (status, err_type) = match &err {
        GatewayError::FolderAccess(_) => (StatusCode::BAD_REQUEST, "invalid_request_error"),
        GatewayError::SessionNotFound(_) => (StatusCode::NOT_FOUND, "invalid_request_error"),
        GatewayError::TurnTimeout(_) => (StatusCode::GATEWAY_TIMEOUT, "timeout_error"),
        GatewayError::Gateway { .. } => (StatusCode::BAD_GATEWAY, "server_error"),
    };
    openai_error_response(status, err_type, err.to_string())
}

fn map_finish_reason(stop_reason: &str) -> &'static str {
    match stop_reason {
        "max_tokens" | "length" => "length",
        _ => "stop",
    }
}

fn map_usage(usage: Option<&Value>) -> Value {
    let Some(u) = usage else {
        return json!({
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        });
    };
    let prompt = u
        .get("prompt_tokens")
        .or_else(|| u.get("inputTokens"))
        .or_else(|| u.get("input_tokens"))
        .or_else(|| u.get("used"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion = u
        .get("completion_tokens")
        .or_else(|| u.get("outputTokens"))
        .or_else(|| u.get("output_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = u
        .get("total_tokens")
        .or_else(|| u.get("totalTokens"))
        .and_then(Value::as_u64)
        .unwrap_or_else(|| prompt.saturating_add(completion));
    json!({
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
    })
}

fn parse_data_uri_image(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let mut parts = meta.split(';');
    let mime = parts.next()?.trim();
    if mime.is_empty() || !mime.starts_with("image/") {
        return None;
    }
    if !parts.any(|p| p.trim().eq_ignore_ascii_case("base64")) {
        return None;
    }
    let cleaned: String = data.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.is_empty() {
        return None;
    }
    Some((mime.to_string(), cleaned))
}

fn parse_input_audio(audio: &InputAudio) -> Option<(String, String)> {
    let cleaned: String = audio.data.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.is_empty() {
        return None;
    }
    let raw_format = audio
        .format
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let mime = if raw_format.starts_with("audio/") && raw_format.len() > "audio/".len() {
        raw_format
    } else {
        match raw_format.as_str() {
            "wav" => "audio/wav".to_string(),
            "mp3" => "audio/mpeg".to_string(),
            "ogg" | "opus" => "audio/ogg".to_string(),
            "m4a" | "mp4" => "audio/mp4".to_string(),
            "webm" => "audio/webm".to_string(),
            "flac" => "audio/flac".to_string(),
            "aac" => "audio/aac".to_string(),
            _ => return None,
        }
    };
    Some((mime, cleaned))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CanonicalPart {
    Text(String),
    ImageUrl(String),
    InputAudio { format: String, data: String },
    Other { kind: String, text: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CanonicalMessage {
    pub role: String,
    pub name: Option<String>,
    pub tool_call_id: Option<String>,
    pub tool_calls: Option<Value>,
    pub parts: Vec<CanonicalPart>,
}

impl CanonicalMessage {
    pub(crate) fn from_chat_message(msg: &ChatMessage) -> Self {
        let mut parts = Vec::new();
        if let Some(ref content) = msg.content {
            match content {
                MessageContent::Text(s) => push_canonical_text(&mut parts, s),
                MessageContent::Parts(ps) => {
                    for p in ps {
                        match p.kind.as_str() {
                            "text" | "input_text" => {
                                if let Some(ref t) = p.text {
                                    push_canonical_text(&mut parts, t);
                                }
                            }
                            "image_url" | "input_image" => {
                                if let Some(ref img) = p.image_url {
                                    parts.push(CanonicalPart::ImageUrl(img.as_str().to_string()));
                                }
                            }
                            "input_audio" => {
                                if let Some(ref audio) = p.input_audio {
                                    parts.push(CanonicalPart::InputAudio {
                                        format: audio.format.clone(),
                                        data: audio.data.clone(),
                                    });
                                }
                            }
                            _ => {
                                parts.push(CanonicalPart::Other {
                                    kind: p.kind.clone(),
                                    text: p.text.clone(),
                                });
                            }
                        }
                    }
                }
            }
        }
        Self {
            role: msg.role.clone(),
            name: msg.name.clone().filter(|s| !s.is_empty()),
            tool_call_id: msg.tool_call_id.clone().filter(|s| !s.is_empty()),
            tool_calls: msg.tool_calls.clone().filter(|v| !v.is_null()),
            parts,
        }
    }

    pub(crate) fn assistant_reply(content: &str) -> Self {
        let mut parts = Vec::new();
        push_canonical_text(&mut parts, content);
        Self {
            role: "assistant".into(),
            name: None,
            tool_call_id: None,
            tool_calls: None,
            parts,
        }
    }

    fn as_plain_text(&self) -> Option<&str> {
        match self.parts.as_slice() {
            [] => Some(""),
            [CanonicalPart::Text(s)] => Some(s.as_str()),
            _ => None,
        }
    }

    fn metadata_eq(&self, other: &Self) -> bool {
        self.role == other.role
            && self.name == other.name
            && self.tool_call_id == other.tool_call_id
            && self.tool_calls == other.tool_calls
    }

    /// Matches when `self` equals `committed` or is a non-empty prefix of `committed`.
    /// Handles orchestrators (e.g. Agent Zero) that merge ephemeral trailing extras
    /// onto the last user message on turn `t` and strip them on turn `t+1`.
    fn matches_last_user(&self, committed: &Self) -> bool {
        if !self.metadata_eq(committed) {
            return false;
        }
        if self.parts == committed.parts {
            return true;
        }
        let n = self.parts.len();
        if n == 0 || n > committed.parts.len() {
            return false;
        }
        if self.parts[..n - 1] != committed.parts[..n - 1] {
            return false;
        }
        match (&self.parts[n - 1], &committed.parts[n - 1]) {
            (a, b) if a == b => true,
            (CanonicalPart::Text(a), CanonicalPart::Text(b)) => {
                if a.is_empty() {
                    return false;
                }
                if b.starts_with(a.as_str()) {
                    return true;
                }
                let trimmed = a.trim_end();
                !trimmed.is_empty()
                    && b.strip_prefix(trimmed)
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
            }
            _ => false,
        }
    }

    fn matches_assistant_reply(&self, committed: &Self) -> bool {
        if self.role != "assistant" || !self.metadata_eq(committed) {
            return false;
        }
        if self.parts == committed.parts {
            return true;
        }
        if let (Some(a), Some(b)) = (self.as_plain_text(), committed.as_plain_text()) {
            return a.trim() == b.trim();
        }
        false
    }
}

fn push_canonical_text(parts: &mut Vec<CanonicalPart>, text: &str) {
    if text.is_empty() {
        return;
    }
    if let Some(CanonicalPart::Text(prev)) = parts.last_mut() {
        prev.push_str(text);
    } else {
        parts.push(CanonicalPart::Text(text.to_string()));
    }
}

pub(crate) fn canonicalize_messages(messages: &[ChatMessage]) -> Vec<CanonicalMessage> {
    messages
        .iter()
        .map(CanonicalMessage::from_chat_message)
        .collect()
}

pub(crate) fn matches_committed_prefix(
    incoming: &[CanonicalMessage],
    committed: &[CanonicalMessage],
    last_user_idx: usize,
) -> bool {
    if committed.len() != last_user_idx + 2 {
        return false;
    }
    if incoming.len() <= committed.len() {
        return false;
    }
    if incoming[..last_user_idx] != committed[..last_user_idx] {
        return false;
    }
    if !incoming[last_user_idx].matches_last_user(&committed[last_user_idx]) {
        return false;
    }
    incoming[last_user_idx + 1].matches_assistant_reply(&committed[last_user_idx + 1])
}

struct RenderedMessage {
    is_system: bool,
    open_tag: String,
    body: String,
    close_tag: String,
    media_blocks: Vec<Value>,
}

impl RenderedMessage {
    fn from_chat_message(msg: &ChatMessage) -> Self {
        let is_system = matches!(msg.role.as_str(), "system" | "developer");
        let tag = match msg.role.as_str() {
            "system" | "developer" => "system",
            "assistant" => "assistant",
            "tool" => "tool",
            _ => "user",
        };
        let mut open_tag = String::new();
        open_tag.push('<');
        open_tag.push_str(tag);
        if let Some(ref name) = msg.name {
            if !name.is_empty() {
                open_tag.push_str(" name=\"");
                open_tag.push_str(name);
                open_tag.push('"');
            }
        }
        if let Some(ref tcid) = msg.tool_call_id {
            if !tcid.is_empty() {
                open_tag.push_str(" tool_call_id=\"");
                open_tag.push_str(tcid);
                open_tag.push('"');
            }
        }
        open_tag.push_str(">\n");

        let mut body = String::new();
        let mut media_blocks: Vec<Value> = Vec::new();

        if let Some(ref content) = msg.content {
            match content {
                MessageContent::Text(s) => {
                    body.push_str(s);
                }
                MessageContent::Parts(parts) => {
                    for part in parts {
                        match part.kind.as_str() {
                            "text" | "input_text" => {
                                if let Some(ref t) = part.text {
                                    body.push_str(t);
                                }
                            }
                            "image_url" | "input_image" => {
                                if let Some(ref img) = part.image_url {
                                    let url = img.as_str();
                                    if let Some((mime, data)) = parse_data_uri_image(url) {
                                        media_blocks.push(json!({
                                            "type": "image",
                                            "mimeType": mime,
                                            "data": data,
                                        }));
                                        body.push_str("\n[Attached image]\n");
                                    } else {
                                        body.push_str("\n[Image URL: ");
                                        body.push_str(url);
                                        body.push_str("]\n");
                                    }
                                }
                            }
                            "input_audio" => {
                                if let Some(ref audio) = part.input_audio {
                                    if let Some((mime, data)) = parse_input_audio(audio) {
                                        media_blocks.push(json!({
                                            "type": "audio",
                                            "mimeType": mime,
                                            "data": data,
                                        }));
                                        body.push_str("\n[Attached audio]\n");
                                    }
                                }
                            }
                            _ => {
                                if let Some(ref t) = part.text {
                                    body.push_str(t);
                                }
                            }
                        }
                    }
                }
            }
        }

        if let Some(ref tool_calls) = msg.tool_calls {
            if !tool_calls.is_null() {
                body.push_str("\n<tool_calls>");
                body.push_str(&tool_calls.to_string());
                body.push_str("</tool_calls>");
            }
        }

        let close_tag = format!("\n</{tag}>");
        Self {
            is_system,
            open_tag,
            body,
            close_tag,
            media_blocks,
        }
    }

    fn rendered_chars(&self) -> usize {
        self.open_tag.chars().count()
            + self.body.chars().count()
            + self.close_tag.chars().count()
    }

    fn render(&self) -> String {
        let mut out =
            String::with_capacity(self.open_tag.len() + self.body.len() + self.close_tag.len());
        out.push_str(&self.open_tag);
        out.push_str(&self.body);
        out.push_str(&self.close_tag);
        out
    }

    fn render_with_budget(&self, budget: usize) -> (String, usize) {
        if self.rendered_chars() <= budget {
            return (self.render(), 0);
        }
        let tag_overhead = self.open_tag.chars().count() + self.close_tag.chars().count();
        if budget > tag_overhead {
            let (trunc_body, omitted) = middle_truncate_str(&self.body, budget - tag_overhead);
            let mut out = String::with_capacity(
                self.open_tag.len() + trunc_body.len() + self.close_tag.len(),
            );
            out.push_str(&self.open_tag);
            out.push_str(&trunc_body);
            out.push_str(&self.close_tag);
            (out, omitted)
        } else {
            let full = self.render();
            middle_truncate_str(&full, budget)
        }
    }
}

fn char_to_byte_idx(s: &str, char_idx: usize) -> usize {
    if char_idx == 0 {
        return 0;
    }
    s.char_indices()
        .nth(char_idx)
        .map(|(b, _)| b)
        .unwrap_or(s.len())
}

fn middle_truncate_str(s: &str, max_chars: usize) -> (String, usize) {
    let total = s.chars().count();
    if total <= max_chars {
        return (s.to_string(), 0);
    }
    if max_chars == 0 {
        return (String::new(), total);
    }
    let max_marker_len = format!("\n[... omitted {total} chars ...]\n")
        .chars()
        .count();
    if max_chars <= max_marker_len + 2 {
        let drop = total - max_chars;
        let start_byte = char_to_byte_idx(s, drop);
        return (s[start_byte..].to_string(), drop);
    }
    let avail = max_chars - max_marker_len;
    let head_chars = avail / 3;
    let tail_chars = avail - head_chars;
    let omitted = total - head_chars - tail_chars;
    let marker = format!("\n[... omitted {omitted} chars ...]\n");
    let head_end = char_to_byte_idx(s, head_chars);
    let tail_start = char_to_byte_idx(s, total - tail_chars);
    let mut out = String::with_capacity(head_end + marker.len() + (s.len() - tail_start));
    out.push_str(&s[..head_end]);
    out.push_str(&marker);
    out.push_str(&s[tail_start..]);
    (out, omitted)
}

fn allocate_budgets(lens: &[usize], total_budget: usize) -> Vec<usize> {
    let k = lens.len();
    if k == 0 {
        return Vec::new();
    }
    let mut budgets = vec![0usize; k];
    let mut remaining_indices: Vec<usize> = (0..k).collect();
    let mut remaining_budget = total_budget;
    loop {
        if remaining_indices.is_empty() {
            break;
        }
        let share = remaining_budget / remaining_indices.len();
        let mut progressed = false;
        let mut next_remaining = Vec::new();
        for idx in remaining_indices {
            if lens[idx] <= share {
                budgets[idx] = lens[idx];
                remaining_budget = remaining_budget.saturating_sub(lens[idx]);
                progressed = true;
            } else {
                next_remaining.push(idx);
            }
        }
        if !progressed {
            let rem_count = next_remaining.len();
            let base = remaining_budget / rem_count;
            let extra = remaining_budget % rem_count;
            for (pos, idx) in next_remaining.iter().copied().enumerate() {
                budgets[idx] = base + if pos + 1 == rem_count { extra } else { 0 };
            }
            break;
        }
        remaining_indices = next_remaining;
    }
    budgets
}

enum PromptSegment {
    Msg(usize),
    Marker(String),
}

fn build_segments(
    rendered: &[RenderedMessage],
    non_sys_indices: &[usize],
    drop_count: usize,
) -> Vec<PromptSegment> {
    if drop_count == 0 {
        return (0..rendered.len()).map(PromptSegment::Msg).collect();
    }
    let first_dropped = non_sys_indices[0];
    let dropped_set: std::collections::HashSet<usize> =
        non_sys_indices[..drop_count].iter().copied().collect();
    let mut segments = Vec::with_capacity(rendered.len() - drop_count + 1);
    let mut inserted_marker = false;
    for idx in 0..rendered.len() {
        if dropped_set.contains(&idx) {
            if !inserted_marker && idx == first_dropped {
                segments.push(PromptSegment::Marker(format!(
                    "[... {drop_count} earlier messages omitted to stay within prompt character budget ...]"
                )));
                inserted_marker = true;
            }
            continue;
        }
        segments.push(PromptSegment::Msg(idx));
    }
    segments
}

fn segments_char_count(
    preamble: &str,
    rendered: &[RenderedMessage],
    segments: &[PromptSegment],
) -> usize {
    let mut total = preamble.chars().count();
    for (pos, seg) in segments.iter().enumerate() {
        if pos > 0 {
            total += 2; // "\n\n"
        }
        match seg {
            PromptSegment::Msg(i) => total += rendered[*i].rendered_chars(),
            PromptSegment::Marker(m) => total += m.chars().count(),
        }
    }
    total
}

fn assemble_segments(
    preamble: &str,
    rendered: &[RenderedMessage],
    segments: &[PromptSegment],
    msg_budgets: Option<&[usize]>,
) -> (String, Vec<Value>, usize) {
    let mut text = String::from(preamble);
    let mut media_blocks = Vec::new();
    let mut total_omitted_chars = 0usize;
    let mut msg_pos = 0usize;

    for (pos, seg) in segments.iter().enumerate() {
        if pos > 0 {
            text.push_str("\n\n");
        }
        match seg {
            PromptSegment::Msg(i) => {
                if let Some(budgets) = msg_budgets {
                    let (chunk, omitted) = rendered[*i].render_with_budget(budgets[msg_pos]);
                    text.push_str(&chunk);
                    total_omitted_chars += omitted;
                } else {
                    text.push_str(&rendered[*i].render());
                }
                media_blocks.extend(rendered[*i].media_blocks.iter().cloned());
                msg_pos += 1;
            }
            PromptSegment::Marker(m) => {
                text.push_str(m);
            }
        }
    }

    (text, media_blocks, total_omitted_chars)
}

pub(crate) fn build_prompt_blocks_with_budget(
    messages: &[ChatMessage],
    include_preamble: bool,
    max_prompt_chars: usize,
) -> Vec<Value> {
    let preamble = if include_preamble {
        STATELESS_COMPLETION_PREAMBLE
    } else {
        ""
    };
    let rendered: Vec<RenderedMessage> = messages
        .iter()
        .map(RenderedMessage::from_chat_message)
        .collect();

    let all_segments: Vec<PromptSegment> = (0..rendered.len()).map(PromptSegment::Msg).collect();
    let original_chars = segments_char_count(preamble, &rendered, &all_segments);

    if max_prompt_chars == 0 || original_chars <= max_prompt_chars {
        let (text, media_blocks, _) = assemble_segments(preamble, &rendered, &all_segments, None);
        let mut blocks = Vec::with_capacity(1 + media_blocks.len());
        blocks.push(json!({
            "type": "text",
            "text": text.trim_end(),
        }));
        blocks.extend(media_blocks);
        return blocks;
    }

    let non_sys_indices: Vec<usize> = rendered
        .iter()
        .enumerate()
        .filter(|(_, r)| !r.is_system)
        .map(|(i, _)| i)
        .collect();
    let max_droppable = non_sys_indices.len().saturating_sub(1);

    // Stage 1: drop oldest non-system middle messages, preserving system and newest tail.
    let mut chosen_drop = max_droppable;
    let mut fits_after_drop = false;
    for drop_count in 1..=max_droppable {
        let segs = build_segments(&rendered, &non_sys_indices, drop_count);
        if segments_char_count(preamble, &rendered, &segs) <= max_prompt_chars {
            chosen_drop = drop_count;
            fits_after_drop = true;
            break;
        }
    }

    let segments = build_segments(&rendered, &non_sys_indices, chosen_drop);
    let (mut final_text, media_blocks, mut omitted_chars) = if fits_after_drop {
        assemble_segments(preamble, &rendered, &segments, None)
    } else {
        // Stage 2: middle-truncate oversized kept message(s) while preserving head + tail.
        let mut fixed_overhead = preamble.chars().count();
        let mut kept_lens = Vec::new();
        for (pos, seg) in segments.iter().enumerate() {
            if pos > 0 {
                fixed_overhead += 2; // "\n\n"
            }
            match seg {
                PromptSegment::Msg(i) => kept_lens.push(rendered[*i].rendered_chars()),
                PromptSegment::Marker(m) => fixed_overhead += m.chars().count(),
            }
        }
        let msg_budget_total = max_prompt_chars.saturating_sub(fixed_overhead);
        let budgets = allocate_budgets(&kept_lens, msg_budget_total);
        assemble_segments(preamble, &rendered, &segments, Some(&budgets))
    };

    let trimmed = final_text.trim_end().to_string();
    final_text = trimmed;
    if final_text.chars().count() > max_prompt_chars {
        let (clamped, extra_omitted) = middle_truncate_str(&final_text, max_prompt_chars);
        final_text = clamped;
        omitted_chars += extra_omitted;
    }

    let final_chars = final_text.chars().count();
    tracing::warn!(
        original_chars,
        final_chars,
        max_prompt_chars,
        omitted_messages = chosen_drop,
        omitted_chars,
        include_preamble,
        "OpenAI prompt exceeded character budget; middle-truncated while preserving system and tail"
    );

    let mut blocks = Vec::with_capacity(1 + media_blocks.len());
    blocks.push(json!({
        "type": "text",
        "text": final_text,
    }));
    blocks.extend(media_blocks);
    blocks
}

pub(crate) fn build_full_prompt_blocks(
    messages: &[ChatMessage],
    max_prompt_chars: usize,
) -> Vec<Value> {
    build_prompt_blocks_with_budget(messages, true, max_prompt_chars)
}

pub(crate) fn build_delta_prompt_blocks(
    delta_messages: &[ChatMessage],
    max_prompt_chars: usize,
) -> Vec<Value> {
    build_prompt_blocks_with_budget(delta_messages, false, max_prompt_chars)
}

fn format_sse_data(payload: &Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(payload).unwrap_or_else(|_| "{}".into())
    )
}

pub(crate) async fn list_models(State(state): State<AppState>) -> Response {
    match state.manager.list_models().await {
        Ok(models) => {
            let data: Vec<Value> = models
                .into_iter()
                .map(|m| {
                    json!({
                        "id": m.id,
                        "object": "model",
                        "created": 0,
                        "owned_by": "acp-gateway",
                    })
                })
                .collect();
            Json(json!({
                "object": "list",
                "data": data,
            }))
            .into_response()
        }
        Err(err) => map_openai_error(err),
    }
}

pub(crate) async fn chat_completions(
    State(state): State<AppState>,
    Json(req): Json<ChatCompletionRequest>,
) -> Response {
    if req.messages.is_empty() {
        return openai_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "messages must not be empty",
        );
    }

    let requested_model = req
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let requested_effort = req
        .reasoning_effort
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let include_usage = req
        .stream_options
        .as_ref()
        .is_some_and(|o| o.include_usage);
    let messages = req.messages;

    let completion_id = format!("chatcmpl-{}", Uuid::new_v4().simple());
    let created = unix_timestamp();

    if !req.stream {
        match state
            .manager
            .complete_chat(
                messages,
                requested_model.as_deref(),
                requested_effort.as_deref(),
                None,
                None,
            )
            .await
        {
            Ok(res) => {
                let mut message = json!({
                    "role": "assistant",
                    "content": res.content,
                });
                if !res.reasoning.is_empty() {
                    message["reasoning_content"] = json!(res.reasoning);
                }
                let model_name = requested_model.unwrap_or(res.model);
                Json(json!({
                    "id": completion_id,
                    "object": "chat.completion",
                    "created": created,
                    "model": model_name,
                    "choices": [{
                        "index": 0,
                        "message": message,
                        "finish_reason": map_finish_reason(&res.stop_reason),
                    }],
                    "usage": map_usage(res.usage.as_ref()),
                }))
                .into_response()
            }
            Err(err) => map_openai_error(err),
        }
    } else {
        let manager = state.manager.clone();
        let (chunk_tx, mut chunk_rx) = mpsc::unbounded_channel::<CompletionStreamEvent>();
        let (done_tx, mut done_rx) =
            tokio::sync::oneshot::channel::<Result<crate::runner::StatelessCompletionResult, GatewayError>>();
        let (out_tx, out_rx) = mpsc::unbounded_channel::<String>();

        let model_for_worker = requested_model.clone();
        let effort_for_worker = requested_effort.clone();
        let worker = tokio::spawn(async move {
            let res = manager
                .complete_chat(
                    messages,
                    model_for_worker.as_deref(),
                    effort_for_worker.as_deref(),
                    None,
                    Some(chunk_tx),
                )
                .await;
            let _ = done_tx.send(res);
        });

        let fallback_model = requested_model.unwrap_or_else(|| "acp-gateway".into());
        tokio::spawn(async move {
            let mut sent_role = false;
            let mut active_model = fallback_model;

            loop {
                tokio::select! {
                    _ = out_tx.closed() => {
                        worker.abort();
                        return;
                    }
                    recv = tokio::time::timeout(Duration::from_secs(SSE_KEEPALIVE_SECONDS), chunk_rx.recv()) => {
                        match recv {
                            Ok(Some(ev)) => {
                                let mut delta = serde_json::Map::new();
                                if !sent_role {
                                    delta.insert("role".into(), json!("assistant"));
                                    sent_role = true;
                                }
                                match ev {
                                    CompletionStreamEvent::Content(text) => {
                                        delta.insert("content".into(), json!(text));
                                    }
                                    CompletionStreamEvent::Reasoning(text) => {
                                        delta.insert("reasoning_content".into(), json!(text));
                                    }
                                }
                                let chunk = json!({
                                    "id": completion_id,
                                    "object": "chat.completion.chunk",
                                    "created": created,
                                    "model": active_model,
                                    "choices": [{
                                        "index": 0,
                                        "delta": Value::Object(delta),
                                        "finish_reason": Value::Null,
                                    }],
                                });
                                if out_tx.send(format_sse_data(&chunk)).is_err() {
                                    worker.abort();
                                    return;
                                }
                            }
                            Ok(None) => break,
                            Err(_) => {
                                if out_tx.send(": keepalive\n\n".into()).is_err() {
                                    worker.abort();
                                    return;
                                }
                            }
                        }
                    }
                }
            }

            // Wait for worker completion result after chunk_tx closes.
            let final_res = tokio::select! {
                _ = out_tx.closed() => {
                    worker.abort();
                    return;
                }
                res = &mut done_rx => res,
            };

            match final_res {
                Ok(Ok(res)) => {
                    if !res.model.is_empty() && active_model == "acp-gateway" {
                        active_model = res.model;
                    }
                    if !sent_role {
                        let role_chunk = json!({
                            "id": completion_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": active_model,
                            "choices": [{
                                "index": 0,
                                "delta": { "role": "assistant", "content": "" },
                                "finish_reason": Value::Null,
                            }],
                        });
                        if out_tx.send(format_sse_data(&role_chunk)).is_err() {
                            return;
                        }
                    }
                    let finish_chunk = json!({
                        "id": completion_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": active_model,
                        "choices": [{
                            "index": 0,
                            "delta": {},
                            "finish_reason": map_finish_reason(&res.stop_reason),
                        }],
                    });
                    if out_tx.send(format_sse_data(&finish_chunk)).is_err() {
                        return;
                    }
                    if include_usage {
                        let usage_chunk = json!({
                            "id": completion_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": active_model,
                            "choices": [],
                            "usage": map_usage(res.usage.as_ref()),
                        });
                        if out_tx.send(format_sse_data(&usage_chunk)).is_err() {
                            return;
                        }
                    }
                    let _ = out_tx.send("data: [DONE]\n\n".into());
                }
                Ok(Err(err)) => {
                    let err_payload = json!({
                        "error": {
                            "message": err.to_string(),
                            "type": "server_error",
                            "param": Value::Null,
                            "code": Value::Null,
                        }
                    });
                    let _ = out_tx.send(format_sse_data(&err_payload));
                    let _ = out_tx.send("data: [DONE]\n\n".into());
                }
                Err(_) => {
                    let _ = out_tx.send("data: [DONE]\n\n".into());
                }
            }
        });

        let stream = UnboundedReceiverStream::new(out_rx).map(Ok::<String, Infallible>);
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .header("X-Accel-Buffering", "no")
            .body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(role: &str, text: &str) -> ChatMessage {
        ChatMessage {
            role: role.into(),
            content: Some(MessageContent::Text(text.into())),
            name: None,
            tool_call_id: None,
            tool_calls: None,
        }
    }

    fn parts_msg(role: &str, parts: Vec<ContentPart>) -> ChatMessage {
        ChatMessage {
            role: role.into(),
            content: Some(MessageContent::Parts(parts)),
            name: None,
            tool_call_id: None,
            tool_calls: None,
        }
    }

    fn text_part(s: &str) -> ContentPart {
        ContentPart {
            kind: "text".into(),
            text: Some(s.into()),
            image_url: None,
            input_audio: None,
        }
    }

    fn image_part(url: &str) -> ContentPart {
        ContentPart {
            kind: "image_url".into(),
            text: None,
            image_url: Some(ImageUrl::Url(url.into())),
            input_audio: None,
        }
    }

    fn audio_part(format: &str, data: &str) -> ContentPart {
        ContentPart {
            kind: "input_audio".into(),
            text: None,
            image_url: None,
            input_audio: Some(InputAudio {
                data: data.into(),
                format: format.into(),
            }),
        }
    }

    fn prompt_text(blocks: &[Value]) -> &str {
        blocks[0]["text"].as_str().unwrap()
    }

    #[test]
    fn test_prefix_match_standard_openai_multiturn_and_delta_prompt() {
        let turn1 = vec![msg("system", "You are helpful."), msg("user", "Hello")];
        let mut committed = canonicalize_messages(&turn1);
        let last_user_idx = committed.len() - 1;
        committed.push(CanonicalMessage::assistant_reply("  Hi there!\n"));

        let turn2 = vec![
            msg("system", "You are helpful."),
            msg("user", "Hello"),
            msg("assistant", "Hi there!"),
            msg("user", "Follow up"),
        ];
        let incoming = canonicalize_messages(&turn2);
        assert!(matches_committed_prefix(&incoming, &committed, last_user_idx));

        let delta_blocks = build_delta_prompt_blocks(&turn2[last_user_idx + 2..], 180_000);
        let text = prompt_text(&delta_blocks);
        assert!(!text.contains("[STATELESS COMPLETION MODE]"));
        assert!(!text.contains("<system>"));
        assert_eq!(text, "<user>\nFollow up\n</user>");
    }

    #[test]
    fn test_prefix_match_agent_zero_ephemeral_extras_text_and_parts() {
        // 1. Plain text extras appended on turn t and stripped on turn t+1
        let turn1 = vec![
            msg("system", "Agent Zero instructions"),
            msg("user", "Tool output: ok\n\n<extras>current_datetime=2026-01-01</extras>"),
        ];
        let mut committed = canonicalize_messages(&turn1);
        committed.push(CanonicalMessage::assistant_reply("Step 1 done"));

        let turn2 = vec![
            msg("system", "Agent Zero instructions"),
            msg("user", "Tool output: ok"),
            msg("assistant", "Step 1 done"),
            msg("user", "Next tool output\n\n<extras>current_datetime=2026-01-02</extras>"),
        ];
        assert!(matches_committed_prefix(
            &canonicalize_messages(&turn2),
            &committed,
            1
        ));

        // 2. Parts with trailing extra part stripped on turn t+1
        let turn1_parts = vec![
            msg("system", "Sys"),
            parts_msg(
                "user",
                vec![
                    text_part("Describe screenshot"),
                    image_part("data:image/png;base64,AAAA"),
                    text_part("\n<extras>loop_guard</extras>"),
                ],
            ),
        ];
        let mut committed_parts = canonicalize_messages(&turn1_parts);
        committed_parts.push(CanonicalMessage::assistant_reply("Looks good"));

        let turn2_parts = vec![
            msg("system", "Sys"),
            parts_msg(
                "user",
                vec![
                    text_part("Describe screenshot"),
                    image_part("data:image/png;base64,AAAA"),
                ],
            ),
            msg("assistant", "Looks good"),
            msg("user", "Continue"),
        ];
        assert!(matches_committed_prefix(
            &canonicalize_messages(&turn2_parts),
            &committed_parts,
            1
        ));

        // 3. Cross-representation: Parts([text, extra_text]) on turn t -> Text(base) on turn t+1
        let turn1_cross = vec![
            msg("system", "Sys"),
            parts_msg("user", vec![text_part("Base msg"), text_part("\nextra")]),
        ];
        let mut committed_cross = canonicalize_messages(&turn1_cross);
        committed_cross.push(CanonicalMessage::assistant_reply("Ack"));
        let turn2_cross = vec![
            msg("system", "Sys"),
            msg("user", "Base msg"),
            msg("assistant", "Ack"),
            msg("user", "Next"),
        ];
        assert!(matches_committed_prefix(
            &canonicalize_messages(&turn2_cross),
            &committed_cross,
            1
        ));

        // 4. Empty user message is NOT a valid prefix of a non-empty committed message
        let turn2_empty = vec![
            msg("system", "Agent Zero instructions"),
            msg("user", ""),
            msg("assistant", "Step 1 done"),
            msg("user", "Next"),
        ];
        assert!(!matches_committed_prefix(
            &canonicalize_messages(&turn2_empty),
            &committed,
            1
        ));
    }

    #[test]
    fn test_prefix_mismatch_cases() {
        let turn1 = vec![
            msg("system", "Sys v1"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
        ];
        let mut committed = canonicalize_messages(&turn1);
        let last_user_idx = committed.len() - 1;
        committed.push(CanonicalMessage::assistant_reply("a2"));

        // Changed system prompt -> miss
        let changed_sys = vec![
            msg("system", "Sys v2"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "a2"),
            msg("user", "u3"),
        ];
        assert!(!matches_committed_prefix(
            &canonicalize_messages(&changed_sys),
            &committed,
            last_user_idx
        ));

        // Compressed history (shorter than committed) -> miss
        let compressed = vec![
            msg("system", "Sys v1"),
            msg("user", "summary of u1..u2"),
            msg("assistant", "a2"),
            msg("user", "u3"),
        ];
        assert!(!matches_committed_prefix(
            &canonicalize_messages(&compressed),
            &committed,
            last_user_idx
        ));

        // Different assistant reply -> miss
        let diff_reply = vec![
            msg("system", "Sys v1"),
            msg("user", "u1"),
            msg("assistant", "a1"),
            msg("user", "u2"),
            msg("assistant", "different"),
            msg("user", "u3"),
        ];
        assert!(!matches_committed_prefix(
            &canonicalize_messages(&diff_reply),
            &committed,
            last_user_idx
        ));
    }

    #[test]
    fn test_prompt_budget_middle_truncation_preserves_system_and_tail() {
        let messages = vec![
            msg("system", "CRITICAL_SYSTEM_RULES"),
            parts_msg(
                "user",
                vec![
                    text_part(&format!("OLDEST_MSG_1 {}", "a".repeat(300))),
                    image_part("data:image/png;base64,iVBORw0KGgo="),
                ],
            ),
            msg("assistant", &format!("OLD_REPLY_1 {}", "b".repeat(300))),
            msg("user", &format!("MIDDLE_MSG_2 {}", "c".repeat(300))),
            msg("assistant", &format!("MIDDLE_REPLY_2 {}", "d".repeat(300))),
            msg("user", "NEWEST_TOOL_RESULT_AND_LOOP_GUARD_WARNING"),
        ];

        let budget = 1000;
        let blocks = build_full_prompt_blocks(&messages, budget);
        let text = prompt_text(&blocks);

        assert!(
            text.chars().count() <= budget,
            "expected <= {budget}, got {}",
            text.chars().count()
        );
        assert!(text.contains("[STATELESS COMPLETION MODE]"));
        assert!(text.contains("CRITICAL_SYSTEM_RULES"));
        assert!(text.contains("NEWEST_TOOL_RESULT_AND_LOOP_GUARD_WARNING"));
        assert!(text.contains("earlier messages omitted to stay within prompt character budget"));
        assert!(!text.contains("OLDEST_MSG_1"));
        // Dropped oldest message's image block must also be omitted
        assert_eq!(blocks.len(), 1);
    }

    #[test]
    fn test_prompt_budget_oversized_single_message_preserves_tail_and_utf8() {
        let giant_body = format!(
            "HEAD_CONTEXT_START {} 🚀é中 {} TAIL_LOOP_GUARD_END",
            "x".repeat(2000),
            "y".repeat(2000)
        );
        let messages = vec![msg("system", "SYS_PROMPT_KEEP"), msg("user", &giant_body)];

        let budget = 1200;
        let blocks = build_full_prompt_blocks(&messages, budget);
        let text = prompt_text(&blocks);
        assert!(
            text.chars().count() <= budget,
            "expected <= {budget}, got {}",
            text.chars().count()
        );
        assert!(text.contains("SYS_PROMPT_KEEP"));
        assert!(text.contains("HEAD_CONTEXT_START"));
        assert!(text.contains("[... omitted "));
        assert!(text.contains("TAIL_LOOP_GUARD_END"));

        // Delta oversized message also preserves head + tail
        let delta_blocks = build_delta_prompt_blocks(&[msg("user", &giant_body)], 600);
        let delta_text = prompt_text(&delta_blocks);
        assert!(delta_text.chars().count() <= 600);
        assert!(delta_text.contains("HEAD_CONTEXT_START"));
        assert!(delta_text.contains("[... omitted "));
        assert!(delta_text.contains("TAIL_LOOP_GUARD_END"));

        // Budget 0 disables truncation
        let unlimited = build_full_prompt_blocks(&messages, 0);
        assert!(prompt_text(&unlimited).chars().count() > 4000);
    }

    #[test]
    fn test_input_audio_emits_acp_audio_blocks_and_normalizes_formats() {
        let cases = [
            ("ogg", "T2dnUw==", "audio/ogg"),
            ("opus", "T2dnUw==", "audio/ogg"),
            ("wav", "UklGRg==", "audio/wav"),
            ("mp3", "SUQz", "audio/mpeg"),
            ("m4a", "AAAA", "audio/mp4"),
            ("audio/ogg; codecs=opus", "T2dn Uw==\n", "audio/ogg"),
            ("AUDIO/WEBM", "GkXf", "audio/webm"),
        ];

        for (format, data, expected_mime) in cases {
            let messages = vec![parts_msg(
                "user",
                vec![text_part("Transcribe this"), audio_part(format, data)],
            )];
            let blocks = build_full_prompt_blocks(&messages, 180_000);
            assert_eq!(blocks.len(), 2, "expected text + audio block for {format}");
            assert!(prompt_text(&blocks).contains("[Attached audio]"));
            assert_eq!(blocks[1]["type"], "audio");
            assert_eq!(blocks[1]["mimeType"], expected_mime);
            assert_eq!(
                blocks[1]["data"],
                data.chars().filter(|c| !c.is_whitespace()).collect::<String>()
            );
        }

        // Empty base64 data or unsupported formats are ignored safely
        let invalid = vec![parts_msg(
            "user",
            vec![
                text_part("Ignore invalid audio"),
                audio_part("ogg", "   \n "),
                audio_part("unknown_fmt", "AAAA"),
                audio_part("audio/", "AAAA"),
            ],
        )];
        let blocks = build_full_prompt_blocks(&invalid, 180_000);
        assert_eq!(blocks.len(), 1);
        assert!(!prompt_text(&blocks).contains("[Attached audio]"));
    }

    #[test]
    fn test_input_audio_omitted_when_message_dropped_and_distinguished_in_prefix() {
        let messages = vec![
            msg("system", "SYS"),
            parts_msg(
                "user",
                vec![
                    text_part(&format!("OLD_AUDIO {}", "a".repeat(900))),
                    audio_part("ogg", "T2dnUw=="),
                ],
            ),
            msg("assistant", &"b".repeat(900)),
            msg("user", "NEWEST_MSG"),
        ];
        let blocks = build_full_prompt_blocks(&messages, 900);
        assert!(prompt_text(&blocks).contains("NEWEST_MSG"));
        assert!(!prompt_text(&blocks).contains("OLD_AUDIO"));
        // Dropped message's audio block must also be omitted
        assert_eq!(blocks.len(), 1);

        // Session reuse prefix matching distinguishes different audio payloads
        let turn1 = vec![parts_msg("user", vec![audio_part("ogg", "AAAA")])];
        let mut committed = canonicalize_messages(&turn1);
        committed.push(CanonicalMessage::assistant_reply("Done"));

        let turn2_same = vec![
            parts_msg("user", vec![audio_part("ogg", "AAAA")]),
            msg("assistant", "Done"),
            msg("user", "Next"),
        ];
        assert!(matches_committed_prefix(
            &canonicalize_messages(&turn2_same),
            &committed,
            0
        ));

        let turn2_diff = vec![
            parts_msg("user", vec![audio_part("ogg", "BBBB")]),
            msg("assistant", "Done"),
            msg("user", "Next"),
        ];
        assert!(!matches_committed_prefix(
            &canonicalize_messages(&turn2_diff),
            &committed,
            0
        ));
    }
}
