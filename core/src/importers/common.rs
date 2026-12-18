//! Shared importer contract (task 22, spec §8.3, FR-1.5/FR-2.2).
//!
//! Every importer parses its local export into the same `NormalizedEvent`
//! shape as live Matrix events and writes through the single `Ingestor::ingest`
//! path (`provenance = "import"` for the direct importers, and the driver
//! provenance for backfill jobs). Raw source objects are preserved verbatim in
//! `events.json`; only known fields are projected into `messages.metadata`
//! (audit C8). Deterministic ids (`import:{source}:{external_id}`), or the
//! shared transcript hash for Claude bulk, make repeated imports and overlap
//! with the live tailer idempotent (audit B5).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::TailerConfig;
use crate::db::{DbPool, Dialect};
use crate::ingest::{IngestError, Ingestor, NormalizedEvent, deterministic_import_event_id};
use crate::repo::{Chat, FileRecord, Participant, RepoError, Repository, Source};
use crate::sessions::{AgentSession, RegisterSession, SessionError, SessionRegistry};
use crate::tailer::{TailerError, derive_message_fields, record_fallback_compaction_for};
use crate::transcript::{CompactionRecord, TranscriptMessage};

pub const IMPORT_PROVENANCE: &str = "import";
pub const CLAUDE_HARNESS: &str = crate::transcript::HARNESS_CLAUDE_CODE;
pub const CLAUDE_SESSION_SOURCE: &str = "sessions:claude_code";

fn scoped_import_pk(kind: &str, source_id: &str, external_id: &str) -> String {
    let source = source_id.trim();
    let external = external_id.trim();
    if !source.contains(':') && !external.contains(':') {
        let raw = format!("import:{kind}:{source}:{external}");
        if raw.chars().count() <= 255 {
            return raw;
        }
    }
    let mut hasher = Sha256::new();
    hasher.update(source.as_bytes());
    hasher.update([0u8]);
    hasher.update(external.as_bytes());
    format!("import:{kind}:{}", hex::encode(hasher.finalize()))
}

/// Deterministic primary key for an imported chat. It always includes the
/// `source_id` (via a readable prefix or a SHA-256 fallback for ambiguous/long
/// keys) so two sources with the same external chat id never share a PK;
/// `chats.external_id` still stores the original external id.
pub fn import_chat_id(source_id: &str, external_id: &str) -> String {
    scoped_import_pk("chat", source_id, external_id)
}

/// Deterministic primary key for an imported participant, scoped by source in
/// the same way as [`import_chat_id`] so `participants` never collide across
/// sources with overlapping user ids.
pub fn import_participant_id(source_id: &str, external_id: &str) -> String {
    scoped_import_pk("participant", source_id, external_id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ImportKind {
    TelegramDesktop,
    DiscordChatExporter,
    ClaudeJsonl,
}

impl ImportKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ImportKind::TelegramDesktop => "telegram-desktop",
            ImportKind::DiscordChatExporter => "discord-chat-exporter",
            ImportKind::ClaudeJsonl => "claude-jsonl",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "telegram-desktop" | "telegram_desktop" | "telegram" => Some(Self::TelegramDesktop),
            "discord-chat-exporter" | "discord_chat_exporter" | "discord" => {
                Some(Self::DiscordChatExporter)
            }
            "claude-jsonl" | "claude_jsonl" | "claude" | "claude-code" | "claude_code" => {
                Some(Self::ClaudeJsonl)
            }
            _ => None,
        }
    }

    pub fn source_type(self) -> &'static str {
        match self {
            ImportKind::TelegramDesktop => "telegram",
            ImportKind::DiscordChatExporter => "discord",
            ImportKind::ClaudeJsonl => "claude_code",
        }
    }

    pub fn default_source_id(self) -> &'static str {
        match self {
            ImportKind::TelegramDesktop => "telegram_desktop",
            ImportKind::DiscordChatExporter => "discord",
            ImportKind::ClaudeJsonl => CLAUDE_SESSION_SOURCE,
        }
    }

    /// Database source id: Claude sessions always live under the synthetic
    /// `sessions:claude_code` source created by the SessionRegistry (task 18),
    /// so bulk import never creates session chats outside the registry.
    pub fn db_source_id(self, requested: &str) -> String {
        if self == ImportKind::ClaudeJsonl {
            CLAUDE_SESSION_SOURCE.to_string()
        } else {
            requested.trim().to_string()
        }
    }
}

impl fmt::Display for ImportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ImportKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value).ok_or_else(|| {
            format!(
                "unknown import kind '{value}' (expected telegram-desktop|discord-chat-exporter|claude-jsonl)"
            )
        })
    }
}

#[derive(Debug, Clone)]
pub struct ImportOptions {
    pub source_id: String,
    pub path: PathBuf,
    pub files_dir: PathBuf,
    pub server_name: String,
    pub project_id: Option<String>,
    pub chat_filter: Option<String>,
    pub batch_size: usize,
    pub tailer_config: TailerConfig,
    pub max_line_bytes: usize,
}

impl ImportOptions {
    pub fn new(source_id: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            source_id: source_id.into(),
            path: path.into(),
            files_dir: PathBuf::from("data/files"),
            server_name: "localhost".to_string(),
            project_id: None,
            chat_filter: None,
            batch_size: 200,
            tailer_config: TailerConfig::default(),
            max_line_bytes: 16 * 1024 * 1024,
        }
    }

    pub fn with_files_dir(mut self, files_dir: impl Into<PathBuf>) -> Self {
        self.files_dir = files_dir.into();
        self
    }

    pub fn with_server_name(mut self, server_name: impl Into<String>) -> Self {
        self.server_name = server_name.into();
        self
    }

    pub fn with_project(mut self, project_id: Option<String>) -> Self {
        self.project_id = project_id;
        self
    }

    pub fn with_chat_filter(mut self, chat_filter: Option<String>) -> Self {
        self.chat_filter = chat_filter;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_tailer_config(mut self, tailer_config: TailerConfig) -> Self {
        self.max_line_bytes = tailer_config.max_line_bytes;
        self.tailer_config = tailer_config;
        self
    }
}

/// Report of one import run. Logged with `plugin=importers` and surfaced in
/// CLI output; the backfill driver maps the counters into `stats`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    pub kind: String,
    pub source_id: String,
    /// Input files/exports parsed.
    pub sources_imported: usize,
    /// Chats (or sessions) touched by the selected records.
    pub chats: usize,
    pub events_total: usize,
    pub inserted_events: usize,
    pub projected_messages: usize,
    pub skipped_events: usize,
    pub errors: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl ImportReport {
    pub fn summary_line(&self) -> String {
        format!(
            "import kind={} source_id={} sources={} chats={} events={} inserted={} skipped={} errors={}",
            self.kind,
            self.source_id,
            self.sources_imported,
            self.chats,
            self.events_total,
            self.inserted_events,
            self.skipped_events,
            self.errors
        )
    }

    pub fn log(&self) {
        tracing::info!(
            plugin = "importers",
            kind = %self.kind,
            source_id = %self.source_id,
            sources = self.sources_imported,
            chats = self.chats,
            events = self.events_total,
            inserted = self.inserted_events,
            projected = self.projected_messages,
            skipped = self.skipped_events,
            errors = self.errors,
            last_error = self.last_error.as_deref().unwrap_or(""),
            "import completed"
        );
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("invalid import path: {0}")]
    InvalidPath(String),
    #[error("invalid import input: {0}")]
    InvalidInput(String),
    #[error("invalid import option: {0}")]
    InvalidOption(String),
    #[error("import I/O error: {0}")]
    Io(String),
    #[error("import storage error: {0}")]
    Storage(String),
    #[error("import ingest error: {0}")]
    Ingest(String),
}

impl From<RepoError> for ImportError {
    fn from(error: RepoError) -> Self {
        ImportError::Storage(error.to_string())
    }
}

impl From<SessionError> for ImportError {
    fn from(error: SessionError) -> Self {
        ImportError::Storage(error.to_string())
    }
}

impl From<IngestError> for ImportError {
    fn from(error: IngestError) -> Self {
        ImportError::Ingest(error.to_string())
    }
}

impl From<TailerError> for ImportError {
    fn from(error: TailerError) -> Self {
        ImportError::Storage(error.to_string())
    }
}

pub(crate) fn sanitize_error_message(message: &str) -> String {
    use std::sync::LazyLock;
    static URL_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r#"(?i)https?://[^\s<>"']+"#).expect("static URL regex")
    });
    static BEARER_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+").expect("static auth regex")
    });
    static KV_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)\b(token|secret|password|passwd|api[_-]?key|authorization)(\s*[:=]\s*)([^\s,;]+)",
        )
        .expect("static key/value regex")
    });

    let redacted_urls = URL_RE
        .replace_all(message, |caps: &regex::Captures<'_>| {
            // Drop query/fragment and userinfo from diagnostics while keeping
            // enough of the URL to identify the failing endpoint.
            let raw = &caps[0];
            let without_fragment = raw.split('#').next().unwrap_or(raw);
            let without_query = without_fragment
                .split('?')
                .next()
                .unwrap_or(without_fragment);
            if let Some((scheme, rest)) = without_query.split_once("://") {
                let authority_end = rest.find('/').unwrap_or(rest.len());
                let authority = &rest[..authority_end];
                let host = authority
                    .rsplit_once('@')
                    .map(|(_, host)| host)
                    .unwrap_or(authority);
                let path = &rest[authority_end..];
                format!("{scheme}://{host}{path}")
            } else {
                "<url>".to_string()
            }
        })
        .into_owned();
    let redacted_auth = BEARER_RE
        .replace_all(&redacted_urls, "$1 [REDACTED]")
        .into_owned();
    let redacted = KV_RE
        .replace_all(&redacted_auth, "$1$2[REDACTED]")
        .into_owned();
    let collapsed = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > 400 {
        let mut truncated: String = collapsed.chars().take(400).collect();
        truncated.push_str("...(truncated)");
        truncated
    } else {
        collapsed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParticipantSpec {
    pub external_id: String,
    pub display_name: Option<String>,
    pub username: Option<String>,
    pub is_bot: bool,
    pub metadata: Option<Value>,
}

impl ParticipantSpec {
    pub fn new(external_id: impl Into<String>) -> Self {
        Self {
            external_id: external_id.into(),
            display_name: None,
            username: None,
            is_bot: false,
            metadata: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChatSpec {
    pub external_id: String,
    pub chat_type: String,
    pub title: Option<String>,
    pub topic: Option<String>,
    pub metadata: Option<Value>,
}

impl ChatSpec {
    pub fn room(external_id: impl Into<String>) -> Self {
        Self {
            external_id: external_id.into(),
            chat_type: "room".to_string(),
            title: None,
            topic: None,
            metadata: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    File,
}

impl MediaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MediaKind::Image => "image",
            MediaKind::Video => "video",
            MediaKind::Audio => "audio",
            MediaKind::File => "file",
        }
    }

    pub fn msg_type(self) -> &'static str {
        match self {
            MediaKind::Image => "m.image",
            MediaKind::Video => "m.video",
            MediaKind::Audio => "m.audio",
            MediaKind::File => "m.file",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MediaSpec {
    /// Source path/URL as it appears in the export (never secrets, shown in
    /// metadata when the file is metadata-only).
    pub source_path: String,
    /// Resolved local file when it exists inside the export root.
    pub resolved_path: Option<PathBuf>,
    pub filename: Option<String>,
    pub mime_hint: Option<String>,
    pub kind: MediaKind,
    pub size_hint: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSpec {
    pub harness: String,
    pub external_session_id: String,
    pub parent_external_session_id: Option<String>,
    pub agent_kind: Option<String>,
    pub cwd: Option<String>,
    pub model: Option<String>,
    pub started_ts: i64,
    pub title: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) enum PostCommitInfo {
    Transcript(TranscriptMessage),
    Compaction(CompactionRecord),
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedMessage {
    pub chat_external_id: String,
    pub external_id: String,
    pub event_id_override: Option<String>,
    pub sender: Option<ParticipantSpec>,
    pub event_type: String,
    pub ts: i64,
    pub msg_type: Option<String>,
    pub body: Option<String>,
    pub reply_to_external_id: Option<String>,
    pub mentions: Vec<ParticipantSpec>,
    pub media: Vec<MediaSpec>,
    pub extra_content: Map<String, Value>,
    pub raw: Value,
    pub edited_ts: Option<i64>,
    pub post_commit: Option<PostCommitInfo>,
}

impl ParsedMessage {
    pub fn message(
        chat_external_id: impl Into<String>,
        external_id: impl Into<String>,
        ts: i64,
        raw: Value,
    ) -> Self {
        Self {
            chat_external_id: chat_external_id.into(),
            external_id: external_id.into(),
            event_id_override: None,
            sender: None,
            event_type: "m.room.message".to_string(),
            ts,
            msg_type: Some("m.text".to_string()),
            body: Some(String::new()),
            reply_to_external_id: None,
            mentions: Vec::new(),
            media: Vec::new(),
            extra_content: Map::new(),
            raw,
            edited_ts: None,
            post_commit: None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedReaction {
    pub chat_external_id: String,
    pub external_id: String,
    pub target_event_id: String,
    pub sender: ParticipantSpec,
    pub emoji: String,
    pub ts: i64,
    pub raw: Value,
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum ParsedRecord {
    Message(ParsedMessage),
    Reaction(ParsedReaction),
}

impl ParsedRecord {
    pub fn chat_external_id(&self) -> &str {
        match self {
            ParsedRecord::Message(message) => &message.chat_external_id,
            ParsedRecord::Reaction(reaction) => &reaction.chat_external_id,
        }
    }

    pub fn ts(&self) -> i64 {
        match self {
            ParsedRecord::Message(message) => message.ts,
            ParsedRecord::Reaction(reaction) => reaction.ts,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ParsedExport {
    pub chats: Vec<ChatSpec>,
    /// Chat-scoped participants declared by the export (e.g. Telegram
    /// `participants`) as `(chat_external_id, participant)`.
    pub chat_participants: Vec<(String, ParticipantSpec)>,
    pub sessions: Vec<SessionSpec>,
    pub records: Vec<ParsedRecord>,
    pub files: usize,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ImportFilter {
    pub from_ts: Option<i64>,
    pub to_ts: Option<i64>,
    /// Accepted external chat/session ids (aliases resolved from an internal
    /// chat id when needed).
    pub chat_aliases: Vec<String>,
}

impl ImportFilter {
    pub fn matches(&self, record: &ParsedRecord) -> bool {
        if let Some(from_ts) = self.from_ts
            && record.ts() < from_ts
        {
            return false;
        }
        if let Some(to_ts) = self.to_ts
            && record.ts() > to_ts
        {
            return false;
        }
        self.chat_aliases.is_empty()
            || self
                .chat_aliases
                .iter()
                .any(|alias| alias == record.chat_external_id())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedEvent {
    pub event: NormalizedEvent,
    pub chat_external_id: String,
    pub post_commit: Option<PostCommitInfo>,
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedImport {
    pub report: ImportReport,
    pub source_db_id: String,
    pub events: Vec<PreparedEvent>,
    pub sessions: HashMap<String, AgentSession>,
}

#[derive(Debug, Clone)]
struct CasMedia {
    mxc: String,
    sha256: String,
    filename: Option<String>,
    mime: String,
    size: i64,
}

fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339()
}

pub(crate) fn parse_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Number(number)) => {
            if let Some(ms) = number.as_i64() {
                if ms.abs() < 10_000_000_000 {
                    Some(ms * 1000)
                } else {
                    Some(ms)
                }
            } else {
                number.as_f64().map(|seconds| (seconds * 1000.0) as i64)
            }
        }
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(numeric) = trimmed.parse::<i64>() {
                return if numeric.abs() < 10_000_000_000 {
                    Some(numeric * 1000)
                } else {
                    Some(numeric)
                };
            }
            chrono::DateTime::parse_from_rfc3339(trimmed)
                .map(|parsed| parsed.timestamp_millis())
                .ok()
        }
        _ => None,
    }
}

pub(crate) fn json_id_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(boolean) => Some(boolean.to_string()),
        _ => None,
    }
}

pub(crate) fn value_string(value: Option<&Value>) -> Option<String> {
    value.and_then(json_id_string)
}

pub(crate) fn expand_tilde(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed == "~" {
        return std::env::var_os("HOME").map(PathBuf::from);
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        let home = std::env::var_os("HOME")?;
        return Some(PathBuf::from(home).join(rest));
    }
    Some(PathBuf::from(trimmed))
}

pub(crate) fn resolve_safe_relative(base_dir: &Path, raw: &str) -> Option<PathBuf> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let lowered = raw.to_ascii_lowercase();
    if lowered.starts_with("http://") || lowered.starts_with("https://") {
        return None;
    }
    let cleaned = raw.strip_prefix("file://").unwrap_or(raw);
    let candidate = Path::new(cleaned);
    if candidate.is_absolute() {
        return None;
    }
    if candidate.components().any(|component| {
        matches!(
            component,
            std::path::Component::ParentDir
                | std::path::Component::RootDir
                | std::path::Component::Prefix(_)
        )
    }) {
        return None;
    }
    let base_canonical = std::fs::canonicalize(base_dir).ok()?;
    let joined = base_dir.join(candidate);
    // Canonicalize the candidate too: a symlink inside the export pointing to
    // a file outside the export root must not be read/copied into CAS.
    let resolved = std::fs::canonicalize(&joined).ok()?;
    if !resolved.starts_with(&base_canonical) {
        return None;
    }
    if resolved.is_file() {
        Some(resolved)
    } else {
        None
    }
}

pub(crate) fn collect_files_with_name(root: &Path, name: &str) -> Vec<PathBuf> {
    fn walk(dir: &Path, name: &str, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                if let Some(dir_name) = path.file_name().and_then(|value| value.to_str())
                    && matches!(dir_name, "tool-results" | "file-history")
                {
                    continue;
                }
                walk(&path, name, out);
            } else if file_type.is_file()
                && path.file_name().and_then(|value| value.to_str()) == Some(name)
            {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    if root.is_dir() {
        walk(root, name, &mut out);
    }
    out.sort();
    out
}

pub(crate) fn collect_jsonl_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            if let Some(name) = path.file_name().and_then(|value| value.to_str())
                && matches!(name, "tool-results" | "file-history")
            {
                continue;
            }
            collect_jsonl_files(&path, out);
        } else if file_type.is_file() {
            let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
                continue;
            };
            if name.starts_with(".orphaned-") || name.contains(".superseded-") {
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) == Some("jsonl") {
                out.push(path);
            }
        }
    }
}

fn guess_mime(filename: Option<&str>, hint: Option<&str>) -> String {
    if let Some(hint) = hint.map(str::trim).filter(|value| !value.is_empty()) {
        return hint.to_string();
    }
    let ext = filename
        .and_then(|name| Path::new(name).extension().and_then(|ext| ext.to_str()))
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "mp3" => "audio/mpeg",
        "ogg" | "oga" | "opus" => "audio/ogg",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "txt" | "md" => "text/plain",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
    .to_string()
}

fn cas_relative_path(sha256: &str) -> PathBuf {
    PathBuf::from(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.bin"))
}

fn write_cas_object(files_dir: &Path, sha256: &str, bytes: &[u8]) -> Result<(), ImportError> {
    let relative = cas_relative_path(sha256);
    let absolute = files_dir.join(&relative);
    let Some(parent) = absolute.parent() else {
        return Err(ImportError::Storage("invalid CAS path".to_string()));
    };
    std::fs::create_dir_all(parent)
        .map_err(|error| ImportError::Io(format!("create CAS directory: {error}")))?;
    if absolute.exists() {
        return Ok(());
    }
    let temp_path = parent.join(format!(".import-{}.tmp", crate::new_ulid()));
    std::fs::write(&temp_path, bytes)
        .map_err(|error| ImportError::Io(format!("write CAS temp file: {error}")))?;
    if let Err(error) = std::fs::rename(&temp_path, &absolute) {
        let _ = std::fs::remove_file(&temp_path);
        if !absolute.exists() {
            return Err(ImportError::Io(format!("publish CAS object: {error}")));
        }
    }
    Ok(())
}

async fn store_cas_media(
    pool: &DbPool,
    files_dir: &Path,
    server_name: &str,
    spec: &MediaSpec,
) -> Result<Option<CasMedia>, ImportError> {
    let Some(path) = spec.resolved_path.as_deref() else {
        return Ok(None);
    };
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => metadata,
        _ => return Ok(None),
    };
    // Guard against accidentally reading an indefinitely large local file
    // into memory during an import; such files stay metadata-only.
    if metadata.len() > 256 * 1024 * 1024 {
        return Err(ImportError::Io(format!(
            "media file is larger than 256 MiB: {}",
            spec.source_path
        )));
    }
    let bytes = std::fs::read(path)
        .map_err(|error| ImportError::Io(format!("read media {}: {error}", spec.source_path)))?;
    let sha256 = hex::encode(Sha256::digest(&bytes));
    write_cas_object(files_dir, &sha256, &bytes)?;
    let filename = spec.filename.clone().or_else(|| {
        path.file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string)
    });
    let mime = guess_mime(filename.as_deref(), spec.mime_hint.as_deref());
    let repo = Repository::new(pool);
    let relative = cas_relative_path(&sha256)
        .to_string_lossy()
        .replace('\\', "/");
    let file = FileRecord {
        sha256: sha256.clone(),
        disk_path: relative,
        thumb_path: None,
        mime_type: mime.clone(),
        size_bytes: bytes.len() as i64,
        width: None,
        height: None,
        duration_ms: None,
        created_at: now_iso(),
    };
    repo.insert_file(&file).await?;
    let mxc = format!("mxc://{server_name}/{sha256}");
    repo.upsert_media_map(&mxc, &sha256).await?;
    Ok(Some(CasMedia {
        mxc,
        sha256,
        filename,
        mime,
        size: bytes.len() as i64,
    }))
}

async fn find_chat_by_external(
    pool: &DbPool,
    source_id: &str,
    external_id: &str,
) -> Result<Option<Chat>, RepoError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT chat_id, source_id, external_id, chat_type, title, topic, avatar_sha256, is_archived, last_activity_ts, backfill_cursor, metadata, created_at, updated_at FROM chats WHERE source_id = {} AND external_id = {}",
        dialect.placeholder(1),
        dialect.placeholder(2)
    );
    type ChatRow = (
        String,
        String,
        Option<String>,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        bool,
        Option<i64>,
        Option<String>,
        Option<String>,
        String,
        String,
    );
    let row: Option<ChatRow> = match pool {
        DbPool::Sqlite(db) => {
            sqlx::query_as(&sql)
                .bind(source_id)
                .bind(external_id)
                .fetch_optional(db)
                .await?
        }
        DbPool::Postgres(db) => {
            sqlx::query_as(&sql)
                .bind(source_id)
                .bind(external_id)
                .fetch_optional(db)
                .await?
        }
        DbPool::MySql(db) => {
            sqlx::query_as(&sql)
                .bind(source_id)
                .bind(external_id)
                .fetch_optional(db)
                .await?
        }
    };
    Ok(row.map(
        |(
            chat_id,
            source_id,
            external_id,
            chat_type,
            title,
            topic,
            avatar_sha256,
            is_archived,
            last_activity_ts,
            backfill_cursor,
            metadata,
            created_at,
            updated_at,
        )| Chat {
            chat_id,
            source_id,
            external_id,
            chat_type,
            title,
            topic,
            avatar_sha256,
            is_archived,
            last_activity_ts,
            backfill_cursor,
            metadata,
            created_at,
            updated_at,
        },
    ))
}

async fn ensure_source(
    pool: &DbPool,
    source_id: &str,
    source_type: &str,
    display_name: &str,
) -> Result<(), ImportError> {
    let sources = Repository::new(pool);
    let existing = find_source_exists(pool, source_id).await?;
    if existing {
        return Ok(());
    }
    let now = now_iso();
    sources
        .upsert_source(&Source {
            source_id: source_id.to_string(),
            source_type: source_type.to_string(),
            external_id: None,
            display_name: Some(display_name.to_string()),
            avatar_sha256: None,
            config: None,
            created_at: now.clone(),
            updated_at: now,
        })
        .await?;
    Ok(())
}

async fn find_source_exists(pool: &DbPool, source_id: &str) -> Result<bool, RepoError> {
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT source_id FROM sources WHERE source_id = {}",
        dialect.placeholder(1)
    );
    let row: Option<String> = match pool {
        DbPool::Sqlite(db) => {
            sqlx::query_scalar(&sql)
                .bind(source_id)
                .fetch_optional(db)
                .await?
        }
        DbPool::Postgres(db) => {
            sqlx::query_scalar(&sql)
                .bind(source_id)
                .fetch_optional(db)
                .await?
        }
        DbPool::MySql(db) => {
            sqlx::query_scalar(&sql)
                .bind(source_id)
                .fetch_optional(db)
                .await?
        }
    };
    Ok(row.is_some())
}

async fn upsert_chat_spec(
    pool: &DbPool,
    source_id: &str,
    spec: &ChatSpec,
) -> Result<String, ImportError> {
    let repo = Repository::new(pool);
    let now = now_iso();
    let existing = find_chat_by_external(pool, source_id, &spec.external_id).await?;
    let metadata = spec
        .metadata
        .as_ref()
        .and_then(|value| serde_json::to_string(value).ok());
    let chat = if let Some(existing) = existing {
        Chat {
            chat_id: existing.chat_id.clone(),
            source_id: source_id.to_string(),
            external_id: Some(spec.external_id.clone()),
            chat_type: spec.chat_type.clone(),
            title: spec.title.clone().or(existing.title),
            topic: spec.topic.clone().or(existing.topic),
            avatar_sha256: existing.avatar_sha256,
            is_archived: existing.is_archived,
            last_activity_ts: existing.last_activity_ts,
            backfill_cursor: existing.backfill_cursor,
            metadata: metadata.or(existing.metadata),
            created_at: existing.created_at,
            updated_at: now,
        }
    } else {
        Chat {
            chat_id: import_chat_id(source_id, &spec.external_id),
            source_id: source_id.to_string(),
            external_id: Some(spec.external_id.clone()),
            chat_type: spec.chat_type.clone(),
            title: spec.title.clone(),
            topic: spec.topic.clone(),
            avatar_sha256: None,
            is_archived: false,
            last_activity_ts: None,
            backfill_cursor: None,
            metadata,
            created_at: now.clone(),
            updated_at: now,
        }
    };
    let chat_id = chat.chat_id.clone();
    repo.upsert_chat(&chat).await?;
    Ok(chat_id)
}

async fn upsert_participant_spec(
    pool: &DbPool,
    source_id: &str,
    spec: &ParticipantSpec,
) -> Result<String, ImportError> {
    let external_id = spec.external_id.trim();
    if external_id.is_empty() {
        return Ok(String::new());
    }
    let repo = Repository::new(pool);
    let now = now_iso();
    let metadata = spec
        .metadata
        .as_ref()
        .and_then(|value| serde_json::to_string(value).ok());
    let participant_id = import_participant_id(source_id, external_id);
    repo.upsert_participant(&Participant {
        participant_id: participant_id.clone(),
        source_id: source_id.to_string(),
        external_id: Some(external_id.to_string()),
        display_name: spec.display_name.clone(),
        username: spec.username.clone(),
        avatar_sha256: None,
        is_bot: spec.is_bot,
        metadata,
        created_at: now.clone(),
        updated_at: now,
    })
    .await?;
    if let Some(existing) = repo.get_participant(source_id, external_id).await? {
        Ok(existing.participant_id)
    } else {
        Ok(participant_id)
    }
}

async fn link_chat_participant(
    pool: &DbPool,
    chat_id: &str,
    participant_id: &str,
) -> Result<(), ImportError> {
    let dialect = pool.dialect();
    let conflict = match dialect {
        Dialect::MySql => "ON DUPLICATE KEY UPDATE chat_id = chat_id",
        _ => "ON CONFLICT (chat_id, participant_id) DO NOTHING",
    };
    let sql = format!(
        "INSERT INTO chat_participants (chat_id, participant_id) VALUES ({}, {}) {conflict}",
        dialect.placeholder(1),
        dialect.placeholder(2)
    );
    let result: Result<(), sqlx::Error> = match pool {
        DbPool::Sqlite(db) => sqlx::query(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .execute(db)
            .await
            .map(|_| ()),
        DbPool::Postgres(db) => sqlx::query(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .execute(db)
            .await
            .map(|_| ()),
        DbPool::MySql(db) => sqlx::query(&sql)
            .bind(chat_id)
            .bind(participant_id)
            .execute(db)
            .await
            .map(|_| ()),
    };
    result.map_err(|error| ImportError::Storage(error.to_string()))
}

fn merge_participant(map: &mut HashMap<String, ParticipantSpec>, spec: &ParticipantSpec) {
    let id = spec.external_id.trim();
    if id.is_empty() {
        return;
    }
    map.entry(id.to_string())
        .and_modify(|existing| {
            if existing.display_name.is_none() {
                existing.display_name = spec.display_name.clone();
            }
            if existing.username.is_none() {
                existing.username = spec.username.clone();
            }
            existing.is_bot |= spec.is_bot;
            if existing.metadata.is_none() {
                existing.metadata = spec.metadata.clone();
            }
        })
        .or_insert_with(|| spec.clone());
}

/// Resolve a chat filter that may be either the external chat id or (for
/// Claude sessions) the internal `chats.chat_id` ULID.
pub(crate) async fn resolve_chat_aliases(
    pool: &DbPool,
    kind: ImportKind,
    raw: Option<&str>,
) -> Result<Vec<String>, ImportError> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut aliases = vec![raw.to_string()];
    if kind == ImportKind::ClaudeJsonl {
        let registry = SessionRegistry::new(pool);
        if let Some(session) = registry.find_session_by_chat(raw).await? {
            aliases.push(session.external_session_id);
        } else if let Some(session) = registry
            .find_session_by_external(CLAUDE_HARNESS, raw)
            .await?
        {
            aliases.push(session.chat_id);
        }
    }
    Ok(aliases)
}

async fn ensure_claude_session(
    pool: &DbPool,
    spec: &SessionSpec,
    project_id: Option<&str>,
    cache: &mut HashMap<String, AgentSession>,
) -> Result<AgentSession, ImportError> {
    if let Some(existing) = cache.get(&spec.external_session_id) {
        return Ok(existing.clone());
    }
    let registry = SessionRegistry::new(pool);
    let existing = registry
        .find_session_by_external(&spec.harness, &spec.external_session_id)
        .await?;
    let mut parent_internal = existing
        .as_ref()
        .and_then(|session| session.parent_session_id.clone());
    if let Some(parent_ext) = spec.parent_external_session_id.as_deref()
        && parent_ext != spec.external_session_id
    {
        let parent = match registry
            .find_session_by_external(&spec.harness, parent_ext)
            .await?
        {
            Some(parent) => parent,
            None => {
                let title = parent_ext.rsplit('/').next().map(str::to_string);
                let mut parent_input = RegisterSession::new(&spec.harness, parent_ext.to_string());
                parent_input.project_id = project_id.map(str::to_string);
                parent_input.agent_kind = Some("main".to_string());
                parent_input.title = title;
                registry.register(parent_input).await?
            }
        };
        cache.insert(parent_ext.to_string(), parent.clone());
        parent_internal = Some(parent.session_id);
    }
    let resolved_kind = if spec.agent_kind.as_deref() == Some("subagent")
        || spec.parent_external_session_id.is_some()
    {
        Some("subagent".to_string())
    } else {
        spec.agent_kind.clone().or_else(|| Some("main".to_string()))
    };
    let needs_update = existing.is_none()
        || parent_internal != existing.as_ref().and_then(|s| s.parent_session_id.clone())
        || resolved_kind.as_deref().is_some_and(|kind| {
            existing
                .as_ref()
                .is_some_and(|session| session.agent_kind != kind)
        })
        || spec.cwd.as_deref().is_some_and(|value| {
            existing
                .as_ref()
                .is_some_and(|session| session.cwd.as_deref() != Some(value))
        })
        || spec.model.as_deref().is_some_and(|value| {
            existing
                .as_ref()
                .is_some_and(|session| session.model.as_deref() != Some(value))
        })
        || project_id.is_some_and(|value| {
            existing
                .as_ref()
                .is_some_and(|session| session.project_id.as_deref() != Some(value))
        });
    if !needs_update && let Some(session) = existing {
        cache.insert(spec.external_session_id.clone(), session.clone());
        return Ok(session);
    }
    let started_at = (spec.started_ts > 0)
        .then(|| {
            chrono::DateTime::from_timestamp_millis(spec.started_ts).map(|time| time.to_rfc3339())
        })
        .flatten();
    let mut input = RegisterSession::new(&spec.harness, spec.external_session_id.clone());
    input.project_id = project_id.map(str::to_string);
    input.parent_session_id = parent_internal;
    input.agent_kind = resolved_kind;
    input.cwd = spec.cwd.clone();
    input.model = spec.model.clone();
    input.started_at = if existing.is_none() { started_at } else { None };
    input.title = if existing.is_none() {
        spec.title.clone().or_else(|| {
            Some(
                spec.external_session_id
                    .rsplit('/')
                    .next()
                    .unwrap_or(&spec.external_session_id)
                    .to_string(),
            )
        })
    } else {
        None
    };
    let session = registry.register(input).await?;
    cache.insert(spec.external_session_id.clone(), session.clone());
    Ok(session)
}

pub(crate) async fn register_prepared_entities(
    pool: &DbPool,
    kind: ImportKind,
    options: &ImportOptions,
    parsed: &ParsedExport,
    selected: &[ParsedRecord],
) -> Result<
    (
        String,
        usize,
        HashMap<String, AgentSession>,
        HashMap<String, String>,
    ),
    ImportError,
> {
    let source_db_id = kind.db_source_id(&options.source_id);
    let mut touched_chats: HashSet<String> = HashSet::new();
    for record in selected {
        touched_chats.insert(record.chat_external_id().to_string());
    }
    let mut sessions = HashMap::new();
    let mut chat_id_map: HashMap<String, String> = HashMap::new();
    if kind == ImportKind::ClaudeJsonl {
        let spec_by_id: HashMap<String, SessionSpec> = parsed
            .sessions
            .iter()
            .map(|spec| (spec.external_session_id.clone(), spec.clone()))
            .collect();
        // Sort so parents are attempted before children; missing parents are
        // still created as placeholders by ensure_claude_session.
        let mut ordered: Vec<String> = touched_chats.iter().cloned().collect();
        ordered.sort();
        for chat in &ordered {
            let spec = spec_by_id
                .get(chat)
                .cloned()
                .unwrap_or_else(|| SessionSpec {
                    harness: CLAUDE_HARNESS.to_string(),
                    external_session_id: chat.clone(),
                    parent_external_session_id: None,
                    agent_kind: Some("main".to_string()),
                    cwd: None,
                    model: None,
                    started_ts: 0,
                    title: Some(chat.rsplit('/').next().unwrap_or(chat).to_string()),
                });
            let session =
                ensure_claude_session(pool, &spec, options.project_id.as_deref(), &mut sessions)
                    .await?;
            chat_id_map.insert(chat.clone(), session.chat_id.clone());
        }
        let chats = touched_chats.len();
        return Ok((source_db_id, chats, sessions, chat_id_map));
    }

    ensure_source(pool, &source_db_id, kind.source_type(), &options.source_id).await?;
    let chat_specs: HashMap<String, ChatSpec> = parsed
        .chats
        .iter()
        .map(|chat| (chat.external_id.clone(), chat.clone()))
        .collect();
    let mut ordered_chats: Vec<String> = touched_chats.iter().cloned().collect();
    ordered_chats.sort();
    for chat_external in &ordered_chats {
        let spec = chat_specs
            .get(chat_external)
            .cloned()
            .unwrap_or_else(|| ChatSpec::room(chat_external.clone()));
        let chat_id = upsert_chat_spec(pool, &source_db_id, &spec).await?;
        if let Some(project_id) = options.project_id.as_deref() {
            crate::projects::ProjectRepository::new(pool)
                .assign_chat(project_id, &chat_id, "primary", None)
                .await
                .map_err(|error| ImportError::Storage(error.to_string()))?;
        }
        chat_id_map.insert(chat_external.clone(), chat_id);
    }
    let chats = touched_chats.len();
    Ok((source_db_id, chats, sessions, chat_id_map))
}

pub(crate) async fn register_selected_participants(
    pool: &DbPool,
    kind: ImportKind,
    options: &ImportOptions,
    parsed: &ParsedExport,
    selected: &[ParsedRecord],
    chat_id_map: &HashMap<String, String>,
) -> Result<(), ImportError> {
    let source_db_id = kind.db_source_id(&options.source_id);
    let mut participants: HashMap<String, ParticipantSpec> = HashMap::new();
    for record in selected {
        match record {
            ParsedRecord::Message(message) => {
                if let Some(sender) = &message.sender {
                    merge_participant(&mut participants, sender);
                }
                for mention in &message.mentions {
                    merge_participant(&mut participants, mention);
                }
            }
            ParsedRecord::Reaction(reaction) => {
                merge_participant(&mut participants, &reaction.sender);
            }
        }
    }
    let selected_chats: HashSet<&str> = selected
        .iter()
        .map(|record| record.chat_external_id())
        .collect();
    let mut links: Vec<(String, String)> = Vec::new();
    for (chat_external, spec) in &parsed.chat_participants {
        if !selected_chats.contains(chat_external.as_str()) {
            continue;
        }
        merge_participant(&mut participants, spec);
        let participant_external = spec.external_id.trim().to_string();
        if !participant_external.is_empty()
            && !links.iter().any(|(chat, participant)| {
                chat == chat_external && participant == &participant_external
            })
        {
            links.push((chat_external.clone(), participant_external));
        }
    }
    let mut participant_ids: HashMap<String, String> = HashMap::new();
    for spec in participants.values() {
        let participant_id = upsert_participant_spec(pool, &source_db_id, spec).await?;
        if !participant_id.is_empty() {
            participant_ids.insert(spec.external_id.trim().to_string(), participant_id);
        }
    }
    if kind != ImportKind::ClaudeJsonl {
        for (chat_external, participant_external) in links {
            if let (Some(chat_id), Some(participant_id)) = (
                chat_id_map.get(&chat_external),
                participant_ids.get(&participant_external),
            ) {
                link_chat_participant(pool, chat_id, participant_id).await?;
            }
        }
    }
    Ok(())
}

fn event_content_for_message(
    source_db_id: &str,
    message: &ParsedMessage,
    stored_media: &[Value],
) -> Value {
    if message.event_type != "m.room.message" {
        return Value::Object(message.extra_content.clone());
    }
    let mut content = Map::new();
    content.insert(
        "msgtype".to_string(),
        Value::String(
            message
                .msg_type
                .clone()
                .unwrap_or_else(|| "m.text".to_string()),
        ),
    );
    content.insert(
        "body".to_string(),
        Value::String(message.body.clone().unwrap_or_default()),
    );
    if let Some(reply_to) = message.reply_to_external_id.as_deref() {
        let target_event_id = deterministic_import_event_id(source_db_id, reply_to);
        content.insert(
            "m.relates_to".to_string(),
            json!({"m.in_reply_to": {"event_id": target_event_id}}),
        );
    }
    if !message.mentions.is_empty() {
        let ids: Vec<Value> = message
            .mentions
            .iter()
            .map(|mention| Value::String(mention.external_id.clone()))
            .collect();
        content.insert("mentions".to_string(), Value::Array(ids));
    }
    if !stored_media.is_empty() {
        content.insert(
            "import_attachments".to_string(),
            Value::Array(stored_media.to_vec()),
        );
        if let Some(first_mxc) = stored_media
            .iter()
            .find_map(|item| item.get("mxc").and_then(Value::as_str))
        {
            content.insert("url".to_string(), Value::String(first_mxc.to_string()));
        }
        if let Some(first_name) = stored_media.iter().find_map(|item| {
            item.get("filename")
                .and_then(Value::as_str)
                .or_else(|| item.get("source_path").and_then(Value::as_str))
        }) {
            content.insert(
                "filename".to_string(),
                Value::String(first_name.to_string()),
            );
        }
    }
    for (key, value) in &message.extra_content {
        content.insert(key.clone(), value.clone());
    }
    Value::Object(content)
}

async fn materialize_message(
    pool: &DbPool,
    options: &ImportOptions,
    source_db_id: &str,
    message: &ParsedMessage,
) -> Result<Vec<PreparedEvent>, ImportError> {
    let mut stored_media = Vec::new();
    for media_spec in &message.media {
        let stored =
            store_cas_media(pool, &options.files_dir, &options.server_name, media_spec).await?;
        let mut entry = Map::new();
        entry.insert(
            "source_path".to_string(),
            Value::String(media_spec.source_path.clone()),
        );
        entry.insert("exists".to_string(), Value::Bool(stored.is_some()));
        entry.insert(
            "kind".to_string(),
            Value::String(media_spec.kind.as_str().to_string()),
        );
        if let Some(filename) = media_spec
            .filename
            .clone()
            .or_else(|| stored.as_ref().and_then(|item| item.filename.clone()))
        {
            entry.insert("filename".to_string(), Value::String(filename));
        }
        if let Some(stored) = stored {
            entry.insert("mxc".to_string(), Value::String(stored.mxc));
            entry.insert(
                "role".to_string(),
                Value::String(if media_spec.kind == MediaKind::Image {
                    "image".to_string()
                } else {
                    "file".to_string()
                }),
            );
            entry.insert("sha256".to_string(), Value::String(stored.sha256));
            entry.insert("mime".to_string(), Value::String(stored.mime));
            entry.insert("size".to_string(), Value::Number(stored.size.into()));
        } else if let Some(size_hint) = media_spec.size_hint {
            entry.insert("size".to_string(), Value::Number(size_hint.into()));
        }
        stored_media.push(Value::Object(entry));
    }
    let content = event_content_for_message(source_db_id, message, &stored_media);
    let event_id = message
        .event_id_override
        .clone()
        .unwrap_or_else(|| deterministic_import_event_id(source_db_id, &message.external_id));
    let event = NormalizedEvent {
        event_id: event_id.clone(),
        chat: message.chat_external_id.clone(),
        sender: message
            .sender
            .as_ref()
            .map(|sender| sender.external_id.clone()),
        event_type: message.event_type.clone(),
        ts: message.ts.max(0),
        state_key: None,
        json: message.raw.clone(),
        content,
    };
    let mut events = vec![PreparedEvent {
        event,
        chat_external_id: message.chat_external_id.clone(),
        post_commit: message.post_commit.clone(),
    }];
    if let Some(edit_ts) = message.edited_ts
        && message.event_type == "m.room.message"
    {
        let original_id = event_id;
        let edit_external_id = format!("{}:edit", message.external_id);
        let edit_id = deterministic_import_event_id(source_db_id, &edit_external_id);
        let msg_type = message
            .msg_type
            .clone()
            .unwrap_or_else(|| "m.text".to_string());
        let body = message.body.clone().unwrap_or_default();
        let edit_content = json!({
            "msgtype": msg_type,
            "body": body,
            "m.new_content": {"msgtype": message.msg_type.clone().unwrap_or_else(|| "m.text".to_string()), "body": message.body.clone().unwrap_or_default()},
            "m.relates_to": {"rel_type": "m.replace", "event_id": original_id},
            "import_edit": true
        });
        events.push(PreparedEvent {
            event: NormalizedEvent {
                event_id: edit_id,
                chat: message.chat_external_id.clone(),
                sender: message
                    .sender
                    .as_ref()
                    .map(|sender| sender.external_id.clone()),
                event_type: "m.room.message".to_string(),
                ts: edit_ts.max(0),
                state_key: None,
                json: message.raw.clone(),
                content: edit_content,
            },
            chat_external_id: message.chat_external_id.clone(),
            post_commit: None,
        });
    }
    Ok(events)
}

fn materialize_reaction(source_db_id: &str, reaction: &ParsedReaction) -> PreparedEvent {
    let event_id = deterministic_import_event_id(source_db_id, &reaction.external_id);
    PreparedEvent {
        event: NormalizedEvent {
            event_id,
            chat: reaction.chat_external_id.clone(),
            sender: Some(reaction.sender.external_id.clone()),
            event_type: "m.reaction".to_string(),
            ts: reaction.ts.max(0),
            state_key: None,
            json: reaction.raw.clone(),
            content: json!({
                "m.relates_to": {
                    "rel_type": "m.annotation",
                    "event_id": reaction.target_event_id,
                    "key": reaction.emoji,
                }
            }),
        },
        chat_external_id: reaction.chat_external_id.clone(),
        post_commit: None,
    }
}

/// Parse the export and build all entities/events selected by `filter`.
/// Shared by the direct CLI/programmatic import and the backfill driver.
pub(crate) async fn prepare_import(
    pool: &DbPool,
    kind: ImportKind,
    options: &ImportOptions,
    filter: &ImportFilter,
) -> Result<PreparedImport, ImportError> {
    let parsed = match kind {
        ImportKind::TelegramDesktop => super::telegram::parse_export(options)?,
        ImportKind::DiscordChatExporter => super::discord::parse_export(options)?,
        ImportKind::ClaudeJsonl => super::claude::parse_export(options)?,
    };
    let selected: Vec<ParsedRecord> = parsed
        .records
        .iter()
        .filter(|record| filter.matches(record))
        .cloned()
        .collect();
    let (source_db_id, chats, sessions, chat_id_map) =
        register_prepared_entities(pool, kind, options, &parsed, &selected).await?;
    register_selected_participants(pool, kind, options, &parsed, &selected, &chat_id_map).await?;

    let mut report = ImportReport {
        kind: kind.as_str().to_string(),
        source_id: options.source_id.trim().to_string(),
        sources_imported: parsed.files,
        chats,
        ..ImportReport::default()
    };
    if let Some(first_error) = parsed.errors.first() {
        report.last_error = Some(sanitize_error_message(first_error));
    }
    for error in &parsed.errors {
        report.errors += 1;
        tracing::warn!(
            plugin = "importers",
            kind = kind.as_str(),
            source_id = %options.source_id,
            error = %sanitize_error_message(error),
            "import record skipped"
        );
    }

    let mut events = Vec::new();
    for record in &selected {
        match record {
            ParsedRecord::Message(message) => {
                match materialize_message(pool, options, &source_db_id, message).await {
                    Ok(mut materialized) => events.append(&mut materialized),
                    Err(error) => {
                        report.errors += 1;
                        report.last_error = Some(sanitize_error_message(&error.to_string()));
                        tracing::warn!(
                            plugin = "importers",
                            kind = kind.as_str(),
                            source_id = %options.source_id,
                            event_id = %message.external_id,
                            error = %sanitize_error_message(&error.to_string()),
                            "failed to materialize import message"
                        );
                    }
                }
            }
            ParsedRecord::Reaction(reaction) => {
                events.push(materialize_reaction(&source_db_id, reaction));
            }
        }
    }
    report.events_total = events.len();
    Ok(PreparedImport {
        report,
        source_db_id,
        events,
        sessions,
    })
}

/// Run the post-commit derivation/fallback-compaction step for Claude bulk
/// messages after a committed ingest batch. Mirrors the tailer's non-fatal
/// behavior: failures are logged and counted but never roll back ingest.
pub(crate) async fn post_commit_for_events(
    pool: &DbPool,
    tailer_config: &TailerConfig,
    sessions: &HashMap<String, AgentSession>,
    events: &[PreparedEvent],
) -> usize {
    let mut errors = 0usize;
    for prepared in events {
        match &prepared.post_commit {
            Some(PostCommitInfo::Transcript(message)) => {
                if let Err(error) = derive_message_fields(pool, tailer_config, message).await {
                    errors += 1;
                    tracing::warn!(
                        plugin = "importers",
                        event_id = %message.event_id,
                        error = %sanitize_error_message(&error.to_string()),
                        "post-commit transcript derivation failed; continuing"
                    );
                }
            }
            Some(PostCommitInfo::Compaction(marker)) => {
                let session = sessions.get(&prepared.chat_external_id).or_else(|| {
                    sessions
                        .values()
                        .find(|session| session.external_session_id == prepared.chat_external_id)
                });
                if let Some(session) = session
                    && let Err(error) = record_fallback_compaction_for(pool, session, marker).await
                {
                    errors += 1;
                    tracing::warn!(
                        plugin = "importers",
                        compaction_key = %marker.record_key,
                        error = %sanitize_error_message(&error.to_string()),
                        "fallback compaction record failed; continuing"
                    );
                }
            }
            None => {}
        }
    }
    errors
}

async fn ingest_batch_with_isolation(
    pool: &DbPool,
    source_db_id: &str,
    provenance: &str,
    batch: &[PreparedEvent],
    report: &mut ImportReport,
) -> bool {
    let events: Vec<NormalizedEvent> = batch.iter().map(|item| item.event.clone()).collect();
    match Ingestor::new(pool)
        .ingest(source_db_id, provenance, &events)
        .await
    {
        Ok(ingest_report) => {
            report.inserted_events += ingest_report.inserted_events;
            report.projected_messages += ingest_report.projected_messages;
            report.skipped_events += events.len().saturating_sub(ingest_report.inserted_events);
            true
        }
        Err(error) if events.len() > 1 => {
            tracing::warn!(
                plugin = "importers",
                source_id = source_db_id,
                error = %sanitize_error_message(&error.to_string()),
                "import batch failed; retrying events individually"
            );
            let mut any_ok = false;
            for item in batch {
                match Ingestor::new(pool)
                    .ingest(source_db_id, provenance, std::slice::from_ref(&item.event))
                    .await
                {
                    Ok(single) => {
                        report.inserted_events += single.inserted_events;
                        report.projected_messages += single.projected_messages;
                        report.skipped_events += 1usize.saturating_sub(single.inserted_events);
                        any_ok = true;
                    }
                    Err(single_error) => {
                        report.errors += 1;
                        report.last_error = Some(sanitize_error_message(&single_error.to_string()));
                        tracing::warn!(
                            plugin = "importers",
                            source_id = source_db_id,
                            event_id = %item.event.event_id,
                            error = %sanitize_error_message(&single_error.to_string()),
                            "failed to ingest import event"
                        );
                    }
                }
            }
            any_ok
        }
        Err(error) => {
            report.errors += 1;
            report.last_error = Some(sanitize_error_message(&error.to_string()));
            tracing::warn!(
                plugin = "importers",
                source_id = source_db_id,
                event_id = %batch[0].event.event_id,
                error = %sanitize_error_message(&error.to_string()),
                "failed to ingest import event"
            );
            false
        }
    }
}

/// Direct import entry point: parse → register → materialize → ingest through
/// `Ingestor::ingest(source, "import", ...)` → post-commit derivation.
pub async fn import_path(
    pool: &DbPool,
    kind: ImportKind,
    options: ImportOptions,
) -> Result<ImportReport, ImportError> {
    let source_id = options.source_id.trim().to_string();
    if source_id.is_empty() {
        return Err(ImportError::InvalidOption(
            "source_id must not be empty".to_string(),
        ));
    }
    let chat_aliases = resolve_chat_aliases(pool, kind, options.chat_filter.as_deref()).await?;
    let filter = ImportFilter {
        chat_aliases,
        ..ImportFilter::default()
    };
    let prepared = prepare_import(pool, kind, &options, &filter).await?;
    let batch_size = options.batch_size.max(1);
    let mut report = prepared.report.clone();
    let mut index = 0usize;
    while index < prepared.events.len() {
        let end = (index + batch_size).min(prepared.events.len());
        let batch = prepared.events[index..end].to_vec();
        let ok = ingest_batch_with_isolation(
            pool,
            &prepared.source_db_id,
            IMPORT_PROVENANCE,
            &batch,
            &mut report,
        )
        .await;
        if ok {
            report.errors +=
                post_commit_for_events(pool, &options.tailer_config, &prepared.sessions, &batch)
                    .await;
        }
        tracing::info!(
            plugin = "importers",
            kind = kind.as_str(),
            source_id = %options.source_id,
            batch_end = end,
            events_total = prepared.events.len(),
            inserted = report.inserted_events,
            skipped = report.skipped_events,
            errors = report.errors,
            "import progress"
        );
        index = end;
    }
    report.events_total = prepared.events.len();
    report.log();
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::sanitize_error_message;

    #[test]
    fn error_messages_redact_secrets_and_url_credentials() {
        let raw = "failed GET https://user:pass@example.test/path?token=abc#frag with Authorization: Bearer sk-secret-123 api_key=xyz";
        let clean = sanitize_error_message(raw);
        for secret in ["pass", "abc", "sk-secret-123", "xyz"] {
            assert!(!clean.contains(secret), "secret leaked: {clean}");
        }
        assert!(clean.contains("https://example.test/path"), "{clean}");
        assert!(clean.contains("[REDACTED]"), "{clean}");
    }

    #[test]
    fn error_messages_are_bounded() {
        let clean = sanitize_error_message(&"x".repeat(600));
        assert!(clean.ends_with("...(truncated)"), "{clean}");
        assert!(clean.chars().count() < 450, "{}", clean.len());
    }
}
