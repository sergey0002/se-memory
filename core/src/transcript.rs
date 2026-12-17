//! Persistent transcript (JSONL) parser for Claude Code and Codex sessions
//! (task 19; reused by the bulk importer in task 22).
//!
//! The parser is defensive by design: harness transcript formats are internal
//! and change between releases. Unknown record types are ignored (never a
//! panic), malformed JSON is reported as an error, and the original record is
//! preserved in [`TranscriptMessage::raw`] for lossless `events.json` storage.
//! Message projections carry `role` (`user|assistant|tool`) and a coarse
//! `kind` in `messages.metadata`; there is no separate `role` column.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;

use crate::ingest::NormalizedEvent;

pub const HARNESS_CLAUDE_CODE: &str = "claude_code";
pub const HARNESS_CODEX: &str = "codex";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid transcript line: {0}")]
pub struct TranscriptParseError(pub String);

#[derive(Debug, Clone, PartialEq)]
pub struct TranscriptMessage {
    pub event_id: String,
    pub harness: String,
    /// External harness session id (the registry key `(harness, external)`).
    pub session_id: String,
    /// External parent session id for subagent/sidechain transcripts.
    pub parent_session_id: Option<String>,
    pub agent_kind: Option<String>,
    pub role: String,
    pub kind: String,
    /// Extracted full text/content of the record. The raw JSON is preserved
    /// in `events.json`; normalization happens later into `normalized_body`.
    pub text: String,
    pub tool_name: Option<String>,
    pub tool_args: Option<Value>,
    pub files: Vec<String>,
    pub ts: i64,
    /// `uuid` (Claude) or `ordinal` (Codex); part of the deterministic id.
    pub record_key: String,
    pub is_sidechain: bool,
    pub cwd: Option<String>,
    pub model: Option<String>,
    pub raw: Value,
}

impl TranscriptMessage {
    /// Normalize into the single ingest write-path event. `chat` is the
    /// session chat identifier resolved/registered by the caller (the
    /// session's external id works because `SessionRegistry` creates a
    /// `chats(chat_type='session')` row with `external_id = external session`).
    pub fn to_normalized_event(&self, chat: &str) -> NormalizedEvent {
        let transcript = json!({
            "role": self.role,
            "kind": self.kind,
            "harness": self.harness,
            "session_id": self.session_id,
            "parent_session_id": self.parent_session_id,
            "agent_kind": self.agent_kind,
            "is_sidechain": self.is_sidechain,
            "record_key": self.record_key,
            "tool_name": self.tool_name,
            "files": self.files,
            "cwd": self.cwd,
            "model": self.model,
        });
        let content = json!({
            "msgtype": "m.text",
            "body": self.text,
            "transcript": transcript,
        });
        NormalizedEvent {
            event_id: self.event_id.clone(),
            chat: chat.to_string(),
            sender: Some(self.role.clone()),
            event_type: "m.room.message".to_string(),
            ts: self.ts,
            state_key: None,
            json: self.raw.clone(),
            content,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompactionRecord {
    pub event_id: String,
    pub harness: String,
    pub session_id: String,
    pub parent_session_id: Option<String>,
    pub agent_kind: Option<String>,
    pub trigger: String,
    pub pre_tokens: Option<i64>,
    pub summary: String,
    pub ts: i64,
    pub record_key: String,
    pub is_sidechain: bool,
    pub raw: Value,
}

impl CompactionRecord {
    /// Store the raw marker as a non-message event (`session.compaction`
    /// has no `messages` projection) while the protocol layer records a
    /// `compaction_events` row with a coverage gap.
    pub fn to_normalized_event(&self, chat: &str) -> NormalizedEvent {
        let transcript = json!({
            "kind": "compaction",
            "trigger": self.trigger,
            "pre_tokens": self.pre_tokens,
            "summary": self.summary,
            "harness": self.harness,
            "session_id": self.session_id,
            "parent_session_id": self.parent_session_id,
            "agent_kind": self.agent_kind,
            "is_sidechain": self.is_sidechain,
            "record_key": self.record_key,
        });
        let content = json!({
            "transcript": transcript,
        });
        NormalizedEvent {
            event_id: self.event_id.clone(),
            chat: chat.to_string(),
            sender: Some("system".to_string()),
            event_type: "session.compaction".to_string(),
            ts: self.ts,
            state_key: None,
            json: self.raw.clone(),
            content,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ParsedItem {
    Message(TranscriptMessage),
    Compaction(CompactionRecord),
}

/// Deterministic `event_id = sha256(session_id + ":" + record_key)` (contract
/// task 19 / audit A5). Stable across restarts, truncation replays and
/// re-imports, so the ingest dedup protects against duplicate writes.
pub fn deterministic_event_id(session_id: &str, record_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(session_id.as_bytes());
    hasher.update(b":");
    hasher.update(record_key.as_bytes());
    hex::encode(hasher.finalize())
}

fn parse_timestamp(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Number(number)) => {
            if let Some(ms) = number.as_i64() {
                if ms.abs() < 10_000_000_000 {
                    ms * 1000
                } else {
                    ms
                }
            } else {
                number
                    .as_f64()
                    .map(|seconds| (seconds * 1000.0) as i64)
                    .unwrap_or(0)
            }
        }
        Some(Value::String(text)) => chrono::DateTime::parse_from_rfc3339(text)
            .map(|parsed| parsed.timestamp_millis())
            .unwrap_or(0),
        _ => 0,
    }
}

fn string_field<'a>(object: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Extract human-readable text from a Claude/Codex content value (string or
/// array of content blocks).
pub fn extract_content_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(block_text)
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(object) => {
            if let Some(text) = string_field(object, "text") {
                return text.to_string();
            }
            if let Some(text) = string_field(object, "message") {
                return text.to_string();
            }
            if let Some(text) = string_field(object, "output") {
                return text.to_string();
            }
            if let Some(content) = object.get("content") {
                return extract_content_text(content);
            }
            String::new()
        }
        _ => String::new(),
    }
}

fn block_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Object(object) => {
            let block_type = object.get("type").and_then(Value::as_str).unwrap_or("");
            if let Some(text) = string_field(object, "text") {
                return Some(text.to_string());
            }
            match block_type {
                "thinking" | "redacted_thinking" => None,
                "image" | "input_image" => Some("[image]".to_string()),
                "tool_result" => object
                    .get("content")
                    .map(extract_content_text)
                    .filter(|text| !text.is_empty()),
                "tool_use" => {
                    let name = object.get("name").and_then(Value::as_str).unwrap_or("tool");
                    let input = object
                        .get("input")
                        .map(|value| serde_json::to_string(value).unwrap_or_default())
                        .unwrap_or_else(|| "{}".to_string());
                    Some(format!("tool_use {name} {input}"))
                }
                _ => object
                    .get("content")
                    .map(extract_content_text)
                    .filter(|text| !text.is_empty()),
            }
        }
        _ => None,
    }
}

fn looks_like_decision(text: &str) -> bool {
    let lower = text.to_lowercase();
    let head: String = lower.chars().take(400).collect();
    [
        "decision:",
        "решение:",
        "decided:",
        "we decided",
        "принято решение",
        "итог:",
    ]
    .iter()
    .any(|marker| head.contains(marker))
}

/// Extract candidate file paths from tool inputs (`file_path`/`path` keys).
pub fn extract_files_from_value(value: &Value) -> Vec<String> {
    let mut files = Vec::new();
    collect_file_values(value, &mut files);
    let mut seen = std::collections::HashSet::new();
    files.retain(|path| seen.insert(path.clone()));
    files
}

fn collect_file_values(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            if (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
            {
                collect_file_values(&parsed, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_file_values(item, out);
            }
        }
        Value::Object(object) => {
            for (key, entry) in object {
                if matches!(
                    key.as_str(),
                    "file_path" | "notebook_path" | "path" | "target_file"
                ) && let Some(path) = entry.as_str()
                {
                    let path = path.trim();
                    if !path.is_empty() && path.len() <= 1024 && !out.iter().any(|p| p == path) {
                        out.push(path.to_string());
                    }
                }
                if matches!(key.as_str(), "input" | "arguments" | "params" | "args") {
                    collect_file_values(entry, out);
                }
            }
        }
        _ => {}
    }
}

fn timestamp_key(raw: &Value, ts: i64) -> String {
    let digest = Sha256::digest(serde_json::to_string(raw).unwrap_or_default().as_bytes());
    format!("raw:{}:{}", ts, &hex::encode(digest)[..16])
}

fn claude_identity(
    object: &serde_json::Map<String, Value>,
    path_context: &ClaudePathContext,
) -> Option<(String, Option<String>, String, bool)> {
    let json_session = string_field(object, "sessionId")
        .or_else(|| string_field(object, "session_id"))
        .map(str::to_string);
    let json_agent = string_field(object, "agentId")
        .or_else(|| string_field(object, "agent_id"))
        .or_else(|| string_field(object, "agent"))
        .map(str::to_string);
    let is_sidechain = object
        .get("isSidechain")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || path_context.subagent_parent.is_some();

    if let Some(parent_from_path) = path_context.subagent_parent.as_deref() {
        // The directory `<parent>/subagents/agent-<id>.jsonl` is authoritative
        // for the parent link (exact subagent JSONL fields are unverified live;
        // Claude Code docs describe the same layout). A differing `sessionId`
        // inside the subagent record does not override the directory parent.
        let parent = Some(parent_from_path.to_string());
        let agent = json_agent
            .or_else(|| path_context.subagent_agent.clone())
            .unwrap_or_else(|| "unknown".to_string());
        return Some((
            format!("{parent_from_path}:agent-{agent}"),
            parent,
            "subagent".to_string(),
            true,
        ));
    }
    let session = json_session.or_else(|| path_context.file_session.clone())?;
    Some((session, None, "main".to_string(), is_sidechain))
}

#[derive(Debug, Clone, Default)]
struct ClaudePathContext {
    file_session: Option<String>,
    subagent_parent: Option<String>,
    subagent_agent: Option<String>,
}

fn claude_path_context(path: Option<&Path>) -> ClaudePathContext {
    let Some(path) = path else {
        return ClaudePathContext::default();
    };
    let components: Vec<String> = path
        .components()
        .filter_map(|component| component.as_os_str().to_str().map(str::to_string))
        .collect();
    let stem = path
        .file_stem()
        .and_then(|value| value.to_str())
        .map(str::to_string);
    for (index, component) in components.iter().enumerate() {
        if component == "subagents" {
            let parent = index
                .checked_sub(1)
                .and_then(|parent_index| components.get(parent_index))
                .cloned()
                .filter(|value| !value.is_empty());
            let agent = stem
                .as_deref()
                .and_then(|name| name.strip_prefix("agent-"))
                .map(str::to_string)
                .or_else(|| stem.clone());
            return ClaudePathContext {
                file_session: None,
                subagent_parent: parent,
                subagent_agent: agent,
            };
        }
    }
    ClaudePathContext {
        file_session: stem.filter(|name| !name.starts_with('.')),
        subagent_parent: None,
        subagent_agent: None,
    }
}

#[derive(Debug, Clone)]
pub struct TranscriptParser {
    harness: String,
    path: Option<std::path::PathBuf>,
    claude_path: ClaudePathContext,
    codex_session_id: Option<String>,
    codex_parent_session_id: Option<String>,
    codex_agent_kind: String,
    codex_cwd: Option<String>,
    codex_model: Option<String>,
}

impl TranscriptParser {
    pub fn new(harness: &str, path: Option<&Path>) -> Self {
        let claude_path = if harness == HARNESS_CLAUDE_CODE {
            claude_path_context(path)
        } else {
            ClaudePathContext::default()
        };
        Self {
            harness: harness.to_string(),
            path: path.map(Path::to_path_buf),
            claude_path,
            codex_session_id: None,
            codex_parent_session_id: None,
            codex_agent_kind: "main".to_string(),
            codex_cwd: None,
            codex_model: None,
        }
    }

    pub fn harness(&self) -> &str {
        &self.harness
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Lightweight context for a file before reading new bytes (used when a
    /// restart begins mid-file: Codex `session_meta` lives at the top).
    pub fn prime_from_prefix(&mut self, prefix: &[u8]) {
        if self.harness != HARNESS_CODEX {
            return;
        }
        for line in prefix.split(|byte| *byte == b'\n').take(64) {
            let Ok(text) = std::str::from_utf8(line) else {
                continue;
            };
            let text = text.trim();
            if text.is_empty() {
                continue;
            }
            let Ok(raw) = serde_json::from_str::<Value>(text) else {
                continue;
            };
            if raw.get("type").and_then(Value::as_str) == Some("session_meta")
                && let Some(payload) = raw.get("payload")
            {
                self.apply_codex_meta(payload);
            }
        }
    }

    pub fn codex_session_context(&self) -> Option<(&str, Option<&str>, &str)> {
        self.codex_session_id.as_deref().map(|session| {
            (
                session,
                self.codex_parent_session_id.as_deref(),
                self.codex_agent_kind.as_str(),
            )
        })
    }

    fn apply_codex_meta(&mut self, payload: &Value) {
        let Some(object) = payload.as_object() else {
            return;
        };
        let id = string_field(object, "id")
            .or_else(|| string_field(object, "thread_id"))
            .map(str::to_string);
        if let Some(id) = id {
            if self.codex_session_id.as_deref() != Some(id.as_str()) {
                // Multiple session_meta lines in one rollout: retain the first
                // id unless a parent link appears.
            }
            self.codex_session_id.get_or_insert(id);
        }
        let parent = string_field(object, "parent_thread_id")
            .or_else(|| string_field(object, "forked_from_id"))
            .or_else(|| {
                object
                    .get("source")
                    .and_then(|source| source.get("subagent"))
                    .and_then(|subagent| subagent.get("thread_spawn"))
                    .and_then(|spawn| spawn.get("parent_thread_id"))
                    .and_then(Value::as_str)
            })
            .or_else(|| {
                object
                    .get("source")
                    .and_then(|source| source.get("subagent"))
                    .and_then(|subagent| subagent.get("parent_thread_id"))
                    .and_then(Value::as_str)
            })
            .map(str::to_string);
        if parent.is_some() {
            self.codex_parent_session_id = parent;
        }
        let thread_source = string_field(object, "thread_source");
        let has_subagent_source = object
            .get("source")
            .and_then(|source| source.get("subagent"))
            .is_some_and(|value| !value.is_null());
        if thread_source == Some("subagent")
            || has_subagent_source
            || self.codex_parent_session_id.is_some()
        {
            self.codex_agent_kind = "subagent".to_string();
        }
        if let Some(cwd) = string_field(object, "cwd") {
            self.codex_cwd = Some(cwd.to_string());
        }
        if let Some(model) = string_field(object, "model") {
            self.codex_model = Some(model.to_string());
        }
    }

    /// Parse one JSONL line. Returns zero or more parsed items; unknown record
    /// types and metadata lines yield `Ok(vec![])`.
    pub fn parse_line(&mut self, line: &str) -> Result<Vec<ParsedItem>, TranscriptParseError> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let raw: Value = serde_json::from_str(trimmed)
            .map_err(|error| TranscriptParseError(format!("malformed JSON: {error}")))?;
        let Some(object) = raw.as_object() else {
            return Err(TranscriptParseError(
                "record is not a JSON object".to_string(),
            ));
        };
        match self.harness.as_str() {
            HARNESS_CLAUDE_CODE => self.parse_claude(object, &raw),
            HARNESS_CODEX => self.parse_codex(object, &raw),
            other => Err(TranscriptParseError(format!(
                "unsupported harness '{other}'"
            ))),
        }
    }

    fn parse_claude(
        &mut self,
        object: &serde_json::Map<String, Value>,
        raw: &Value,
    ) -> Result<Vec<ParsedItem>, TranscriptParseError> {
        let record_type = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let subtype = object.get("subtype").and_then(Value::as_str);

        if type_is_claude_compaction(record_type, subtype) {
            let Some((session_id, parent, agent_kind, is_sidechain)) =
                claude_identity(object, &self.claude_path)
            else {
                return Ok(Vec::new());
            };
            let key = string_field(object, "uuid")
                .map(str::to_string)
                .unwrap_or_else(|| {
                    format!(
                        "compact:{}",
                        timestamp_key(raw, parse_timestamp(object.get("timestamp")))
                    )
                });
            let ts = parse_timestamp(object.get("timestamp"));
            let meta = object.get("compact_metadata");
            let trigger = object
                .get("trigger")
                .and_then(Value::as_str)
                .or_else(|| {
                    meta.and_then(|meta| meta.get("trigger"))
                        .and_then(Value::as_str)
                })
                .unwrap_or("auto")
                .to_string();
            let pre_tokens = object
                .get("pre_tokens")
                .and_then(Value::as_i64)
                .or_else(|| {
                    meta.and_then(|meta| meta.get("pre_tokens"))
                        .and_then(Value::as_i64)
                });
            let summary = string_field(object, "summary")
                .or_else(|| string_field(object, "compact_summary"))
                .unwrap_or("")
                .to_string();
            return Ok(vec![ParsedItem::Compaction(CompactionRecord {
                event_id: deterministic_event_id(&session_id, &key),
                harness: self.harness.clone(),
                session_id,
                parent_session_id: parent,
                agent_kind: Some(agent_kind),
                trigger,
                pre_tokens,
                summary,
                ts,
                record_key: key,
                is_sidechain,
                raw: raw.clone(),
            })]);
        }

        if !matches!(
            record_type,
            "user" | "assistant" | "attachment" | "system" | "tool_use" | "tool_result"
        ) {
            // Service/metadata records (`queue-operation`, `cost-state`,
            // `api-request`, `last-prompt`, ...) are ignored defensively.
            return Ok(Vec::new());
        }
        let Some(uuid) = string_field(object, "uuid") else {
            // Service records without uuid are skipped (task 17).
            return Ok(Vec::new());
        };
        let Some((session_id, parent, agent_kind, is_sidechain)) =
            claude_identity(object, &self.claude_path)
        else {
            return Ok(Vec::new());
        };
        let ts = parse_timestamp(object.get("timestamp"));
        let cwd = string_field(object, "cwd")
            .map(str::to_string)
            .or_else(|| self.claude_cwd_from(raw, object));
        let model = object
            .get("message")
            .and_then(|message| message.get("model"))
            .and_then(Value::as_str)
            .or_else(|| object.get("model").and_then(Value::as_str))
            .map(str::to_string);

        let mut files = Vec::new();
        let mut tool_name = None;
        let mut tool_args = None;
        let role;
        let kind;
        let mut text;

        match record_type {
            "attachment" => {
                role = "tool".to_string();
                kind = "attachment".to_string();
                let attachment = object.get("attachment").cloned().unwrap_or(Value::Null);
                text = extract_attachment_text(&attachment);
                if text.is_empty() {
                    text = "[attachment]".to_string();
                }
            }
            "system" => {
                role = "tool".to_string();
                kind = "system".to_string();
                text = extract_system_text(object, subtype);
            }
            "tool_use" => {
                role = "assistant".to_string();
                kind = "tool_use".to_string();
                tool_name = string_field(object, "name").map(str::to_string);
                tool_args = object
                    .get("input")
                    .or_else(|| object.get("arguments"))
                    .cloned();
                if let Some(args) = &tool_args {
                    files = extract_files_from_value(args);
                }
                text =
                    summarize_tool_use(tool_name.as_deref().unwrap_or("tool"), tool_args.as_ref());
            }
            "tool_result" => {
                role = "tool".to_string();
                kind = "tool_result".to_string();
                text = extract_content_text(object.get("content").unwrap_or(&Value::Null));
                if text.is_empty() {
                    text = "[tool_result]".to_string();
                }
            }
            _ => {
                let is_user = record_type == "user";
                let message = object.get("message").cloned().unwrap_or(Value::Null);
                let content = message
                    .get("content")
                    .cloned()
                    .or_else(|| object.get("content").cloned())
                    .unwrap_or(Value::Null);
                let analysis = analyze_content(&content);
                files.extend(analysis.files.clone());
                tool_args = analysis.tool_args.clone();
                tool_name = analysis.tool_name.clone();
                if !analysis.tool_results.is_empty()
                    && analysis.texts.is_empty()
                    && analysis.tool_uses.is_empty()
                {
                    role = "tool".to_string();
                    kind = "tool_result".to_string();
                    text = analysis.tool_results.join("\n");
                    if text.is_empty() {
                        text = "[tool_result]".to_string();
                    }
                } else if !analysis.tool_uses.is_empty() && analysis.texts.is_empty() {
                    role = "assistant".to_string();
                    kind = "tool_use".to_string();
                    text = analysis.tool_use_text;
                } else if !analysis.texts.is_empty() {
                    role = if is_user {
                        "user".to_string()
                    } else {
                        "assistant".to_string()
                    };
                    text = analysis.texts.join("\n");
                    if !analysis.tool_uses.is_empty() && !analysis.tool_use_text.is_empty() {
                        text.push('\n');
                        text.push_str(&analysis.tool_use_text);
                    }
                    kind = if !is_user && looks_like_decision(&text) {
                        "decision".to_string()
                    } else {
                        "message".to_string()
                    };
                } else {
                    return Ok(Vec::new());
                }
            }
        }
        if text.is_empty() {
            return Ok(Vec::new());
        }
        if role == "tool" && record_type == "system" && kind == "system" {
            // Keep system summaries but they still go through tool-noise budget.
        }
        let message = TranscriptMessage {
            event_id: deterministic_event_id(&session_id, uuid),
            harness: self.harness.clone(),
            session_id,
            parent_session_id: parent,
            agent_kind: Some(agent_kind),
            role,
            kind,
            text,
            tool_name,
            tool_args,
            files,
            ts,
            record_key: uuid.to_string(),
            is_sidechain,
            cwd,
            model,
            raw: raw.clone(),
        };
        Ok(vec![ParsedItem::Message(message)])
    }

    fn claude_cwd_from(
        &self,
        _raw: &Value,
        _object: &serde_json::Map<String, Value>,
    ) -> Option<String> {
        None
    }

    fn parse_codex(
        &mut self,
        object: &serde_json::Map<String, Value>,
        raw: &Value,
    ) -> Result<Vec<ParsedItem>, TranscriptParseError> {
        let record_type = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let payload = object.get("payload").cloned().unwrap_or(Value::Null);
        if record_type == "session_meta" {
            self.apply_codex_meta(&payload);
            return Ok(Vec::new());
        }
        let Some(session_id) = self.codex_session_id.clone() else {
            // Meta line not seen yet; nothing to attach the record to.
            return Ok(Vec::new());
        };
        let ts = parse_timestamp(object.get("timestamp"));
        let key = object
            .get("ordinal")
            .map(|ordinal| match ordinal {
                Value::Number(number) => number.to_string(),
                Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .or_else(|| {
                payload
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .or_else(|| {
                payload
                    .get("call_id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_else(|| timestamp_key(raw, ts));
        let parent = self.codex_parent_session_id.clone();
        let agent_kind = self.codex_agent_kind.clone();
        let is_sidechain = agent_kind == "subagent";
        let make_message = |role: &str,
                            kind: &str,
                            text: String,
                            tool_name: Option<String>,
                            tool_args: Option<Value>,
                            files: Vec<String>| {
            TranscriptMessage {
                event_id: deterministic_event_id(&session_id, &key),
                harness: self.harness.clone(),
                session_id: session_id.clone(),
                parent_session_id: parent.clone(),
                agent_kind: Some(agent_kind.clone()),
                role: role.to_string(),
                kind: kind.to_string(),
                text,
                tool_name,
                tool_args,
                files,
                ts,
                record_key: key.clone(),
                is_sidechain,
                cwd: self.codex_cwd.clone(),
                model: self.codex_model.clone(),
                raw: raw.clone(),
            }
        };

        match record_type {
            "compacted" => {
                let summary = payload
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let trigger = payload
                    .get("trigger")
                    .and_then(Value::as_str)
                    .unwrap_or("auto")
                    .to_string();
                let pre_tokens = payload
                    .get("tokens_before")
                    .and_then(Value::as_i64)
                    .or_else(|| payload.get("pre_tokens").and_then(Value::as_i64));
                Ok(vec![ParsedItem::Compaction(CompactionRecord {
                    event_id: deterministic_event_id(&session_id, &key),
                    harness: self.harness.clone(),
                    session_id,
                    parent_session_id: parent,
                    agent_kind: Some(agent_kind),
                    trigger,
                    pre_tokens,
                    summary,
                    ts,
                    record_key: key,
                    is_sidechain,
                    raw: raw.clone(),
                })])
            }
            "response_item" => {
                let payload_type = payload
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match payload_type {
                    "message" => {
                        let role_raw = payload
                            .get("role")
                            .and_then(Value::as_str)
                            .unwrap_or("assistant");
                        let role = match role_raw {
                            "user" => "user",
                            "assistant" => "assistant",
                            _ => "tool",
                        };
                        let content = payload.get("content").unwrap_or(&Value::Null);
                        let text = extract_content_text(content);
                        if text.is_empty() {
                            return Ok(Vec::new());
                        }
                        let kind = if role == "assistant" && looks_like_decision(&text) {
                            "decision"
                        } else {
                            "message"
                        };
                        Ok(vec![ParsedItem::Message(make_message(
                            role,
                            kind,
                            text,
                            None,
                            None,
                            Vec::new(),
                        ))])
                    }
                    "agent_message" | "assistant_message" | "user_message" => {
                        let text = extract_codex_response_text(&payload);
                        if text.is_empty() {
                            return Ok(Vec::new());
                        }
                        let role = if payload_type == "user_message" {
                            "user"
                        } else {
                            "assistant"
                        };
                        let kind = if role == "assistant" && looks_like_decision(&text) {
                            "decision"
                        } else {
                            "message"
                        };
                        Ok(vec![ParsedItem::Message(make_message(
                            role,
                            kind,
                            text,
                            None,
                            None,
                            Vec::new(),
                        ))])
                    }
                    "function_call" | "custom_tool_call" | "local_shell_call" => {
                        let default_name = if payload_type == "local_shell_call" {
                            "shell"
                        } else {
                            "tool"
                        };
                        let name = payload
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or(default_name)
                            .to_string();
                        let args_value = payload
                            .get("arguments")
                            .cloned()
                            .or_else(|| payload.get("input").cloned())
                            .or_else(|| payload.get("action").cloned())
                            .unwrap_or(Value::Null);
                        let parsed_args = match &args_value {
                            Value::String(text) => serde_json::from_str::<Value>(text)
                                .unwrap_or_else(|_| Value::String(text.clone())),
                            other => other.clone(),
                        };
                        let files = extract_files_from_value(&parsed_args);
                        let text = summarize_tool_use(&name, Some(&args_value));
                        Ok(vec![ParsedItem::Message(make_message(
                            "assistant",
                            "tool_use",
                            text,
                            Some(name),
                            Some(parsed_args),
                            files,
                        ))])
                    }
                    "function_call_output"
                    | "custom_tool_call_output"
                    | "local_shell_call_output" => {
                        let output = payload.get("output").unwrap_or(&Value::Null);
                        let text = if output.is_string() {
                            output.as_str().unwrap_or("").to_string()
                        } else {
                            let extracted = extract_content_text(output);
                            if extracted.is_empty() {
                                serde_json::to_string(output).unwrap_or_default()
                            } else {
                                extracted
                            }
                        };
                        if text.is_empty() {
                            return Ok(Vec::new());
                        }
                        Ok(vec![ParsedItem::Message(make_message(
                            "tool",
                            "tool_result",
                            text,
                            None,
                            None,
                            Vec::new(),
                        ))])
                    }
                    _ => Ok(Vec::new()),
                }
            }
            "event_msg" => {
                let payload_type = payload
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let text = payload
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if text.is_empty() {
                    return Ok(Vec::new());
                }
                match payload_type {
                    "user_message" => Ok(vec![ParsedItem::Message(make_message(
                        "user",
                        "message",
                        text,
                        None,
                        None,
                        Vec::new(),
                    ))]),
                    "agent_message" => {
                        let kind = if looks_like_decision(&text) {
                            "decision"
                        } else {
                            "message"
                        };
                        Ok(vec![ParsedItem::Message(make_message(
                            "assistant",
                            kind,
                            text,
                            None,
                            None,
                            Vec::new(),
                        ))])
                    }
                    _ => Ok(Vec::new()),
                }
            }
            _ => Ok(Vec::new()),
        }
    }
}

fn type_is_claude_compaction(record_type: &str, subtype: Option<&str>) -> bool {
    subtype == Some("compact_boundary")
        || record_type == "compact_boundary"
        || record_type == "compaction"
}

struct ContentAnalysis {
    texts: Vec<String>,
    tool_uses: Vec<String>,
    tool_results: Vec<String>,
    tool_use_text: String,
    tool_name: Option<String>,
    tool_args: Option<Value>,
    files: Vec<String>,
}

fn analyze_content(content: &Value) -> ContentAnalysis {
    let mut analysis = ContentAnalysis {
        texts: Vec::new(),
        tool_uses: Vec::new(),
        tool_results: Vec::new(),
        tool_use_text: String::new(),
        tool_name: None,
        tool_args: None,
        files: Vec::new(),
    };
    match content {
        Value::String(text) => {
            if !text.is_empty() {
                analysis.texts.push(text.clone());
            }
        }
        Value::Array(blocks) => {
            for block in blocks {
                let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
                match block_type {
                    "text" => {
                        if let Some(text) = block.get("text").and_then(Value::as_str)
                            && !text.is_empty()
                        {
                            analysis.texts.push(text.to_string());
                        }
                    }
                    "tool_use" => {
                        let name = block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("tool")
                            .to_string();
                        let input = block.get("input").cloned().unwrap_or(Value::Null);
                        analysis.files.extend(extract_files_from_value(&input));
                        analysis.tool_uses.push(name.clone());
                        analysis
                            .tool_use_text
                            .push_str(&summarize_tool_use(&name, Some(&input)));
                        analysis.tool_use_text.push('\n');
                        if analysis.tool_name.is_none() {
                            analysis.tool_name = Some(name);
                            analysis.tool_args = Some(input);
                        }
                    }
                    "tool_result" => {
                        let result = block
                            .get("content")
                            .map(extract_content_text)
                            .unwrap_or_default();
                        if !result.is_empty() {
                            analysis.tool_results.push(result);
                        }
                    }
                    "image" | "input_image" => analysis.texts.push("[image]".to_string()),
                    "thinking" | "redacted_thinking" => {}
                    _ => {
                        if let Some(text) = block.get("text").and_then(Value::as_str)
                            && !text.is_empty()
                        {
                            analysis.texts.push(text.to_string());
                        } else if let Some(text) = block.get("content").map(extract_content_text)
                            && !text.is_empty()
                        {
                            analysis.texts.push(text);
                        }
                    }
                }
            }
        }
        Value::Object(object) => {
            if let Some(text) = object.get("text").and_then(Value::as_str)
                && !text.is_empty()
            {
                analysis.texts.push(text.to_string());
            }
        }
        _ => {}
    }
    analysis.tool_use_text = analysis.tool_use_text.trim_end().to_string();
    analysis
}

fn extract_codex_response_text(payload: &Value) -> String {
    if let Some(text) = payload
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| payload.get("text").and_then(Value::as_str))
    {
        let text = text.trim();
        if !text.is_empty() {
            return text.to_string();
        }
    }
    payload
        .get("content")
        .map(extract_content_text)
        .unwrap_or_default()
}

fn summarize_tool_use(name: &str, args: Option<&Value>) -> String {
    match args {
        Some(Value::Null) | None => format!("tool_use {name}"),
        Some(value) => {
            let rendered = match value {
                Value::String(text) => text.clone(),
                other => serde_json::to_string(other).unwrap_or_default(),
            };
            format!("tool_use {name} {rendered}")
        }
    }
}

fn extract_attachment_text(attachment: &Value) -> String {
    match attachment {
        Value::String(text) => text.clone(),
        Value::Object(object) => {
            for key in ["text", "content", "data", "message"] {
                if let Some(text) = object.get(key).and_then(Value::as_str) {
                    return text.to_string();
                }
            }
            let kind = object
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("attachment");
            let filename = object
                .get("filename")
                .or_else(|| object.get("path"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if filename.is_empty() {
                format!("[attachment {kind}]")
            } else {
                format!("[attachment {kind} {filename}]")
            }
        }
        _ => String::new(),
    }
}

fn extract_system_text(object: &serde_json::Map<String, Value>, subtype: Option<&str>) -> String {
    if let Some(text) = string_field(object, "summary")
        .or_else(|| string_field(object, "content"))
        .or_else(|| string_field(object, "message"))
    {
        return text.to_string();
    }
    if let Some(content) = object.get("content") {
        let text = extract_content_text(content);
        if !text.is_empty() {
            return text;
        }
    }
    format!("[system {}]", subtype.unwrap_or("event"))
}
