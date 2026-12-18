//! Plugin API and declarative AI-JSON → table mapper (task 10).
//!
//! Plugins never write SQL. Writes go through [`PluginApi::insert_mapped`],
//! driven by declarative `schemas/*.yaml` documents validated at plugin load
//! time. Reads go through the single-statement template engine
//! [`TemplateQuery`] with named `:name` placeholders translated to backend
//! placeholders and bound as parameters (audit A6). The same template engine
//! is reused by plugin MCP tools (task 16).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::DateTime;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::mysql::{MySqlArguments, MySqlRow};
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::Query;
use sqlx::sqlite::{SqliteArguments, SqliteRow};
use sqlx::{Column, Executor, MySql, Postgres, Row as SqlxRow, Sqlite};
use tracing::Level;

#[cfg(feature = "ai")]
use crate::ai_queue::ai_queue_error_to_api;
use crate::db::{DbPool, Dialect};
use crate::hooks::HookEngine;
use crate::plugins::{PluginDescriptor, config_get as plugin_config_get};

/// Row returned by template queries: column name → JSON value.
pub type Row = Map<String, Value>;

/// Task identifier returned by `ai_enqueue` once the queue exists (task 13).
pub type TaskId = String;

/// Core relations that plugins may read through `query` (read-only by
/// construction: the template engine only accepts SELECT/WITH). Internal
/// `core_*` tables (tokens, appservice hashes, AI payloads) are deliberately
/// excluded.
pub const CORE_READ_ONLY_RELATIONS: &[&str] = &[
    "projects",
    "files",
    "sources",
    "chats",
    "participants",
    "chat_participants",
    "project_chats",
    "project_sources",
    "project_participants",
    "events",
    "messages",
    "attachments",
    "reactions",
    "mentions",
];

/// Typed errors of the plugin API and mapper. Callers (task 13 queue) can
/// distinguish validation vs mapping vs DB errors to decide retry/failed.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("invalid JSON from model: {0}")]
    InvalidJson(String),
    #[error("JSON Schema validation failed: {0}")]
    SchemaValidation(String),
    #[error("type mismatch for column '{column}': expected {expected}, got {actual}")]
    TypeMismatch {
        column: String,
        expected: String,
        actual: String,
    },
    #[error("required column '{column}' is missing or null")]
    MissingRequired { column: String },
    #[error("missing task context key '{key}' for column '{column}'")]
    ContextMissing { column: String, key: String },
    #[error("transform '{transform}' failed for column '{column}': {message}")]
    Transform {
        column: String,
        transform: String,
        message: String,
    },
    #[error("unknown mapper schema '{0}'")]
    UnknownSchema(String),
    #[error("unknown or mismatched table '{table}' for schema '{schema}'")]
    UnknownTable { schema: String, table: String },
    #[error("invalid plugin schema '{schema}' in plugin '{plugin}': {message}")]
    InvalidSchema {
        plugin: String,
        schema: String,
        message: String,
    },
    #[error("insert conflicted with an existing row in '{table}': {message}")]
    Conflict { table: String, message: String },
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("invalid query template: {0}")]
    InvalidTemplate(String),
    #[error("query template rejected: {0}")]
    ForbiddenStatement(String),
    #[error("relation '{relation}' is not allowed in query scope")]
    TableNotAllowed { relation: String },
    #[error("missing query parameter ':{0}'")]
    MissingParam(String),
    #[error("invalid query parameters: {0}")]
    InvalidParams(String),
    #[error("query scope violation: {0}")]
    ScopeViolation(String),
    #[error("dialect mismatch: query was prepared for {prepared}, pool uses {pool}")]
    DialectMismatch { prepared: String, pool: String },
    #[error("plugin tool response does not match its declared schema: {0}")]
    ResponseSchema(String),
    #[error("plugin '{plugin}' declares duplicate MCP tool name '{tool}'")]
    DuplicateTool { plugin: String, tool: String },
    #[error("plugin config error: {0}")]
    Config(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
}

impl ApiError {
    /// Helper for tests and callers that want the schema file name of a load
    /// error.
    pub fn schema_name(&self) -> Option<&str> {
        match self {
            ApiError::InvalidSchema { schema, .. } => Some(schema),
            _ => None,
        }
    }
}

/// Outcome of a mapped write. `Upserted` means the upsert statement succeeded
/// (row inserted or updated); distinguishing insert vs update portably would
/// need backend-specific RETURNING tricks and is not part of the contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    Inserted,
    Upserted,
    Ignored,
}

/// Conflict handling mode from `schemas/*.yaml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnConflict {
    #[default]
    Error,
    Ignore,
    Upsert,
}

/// Trusted task context (identifiers from the queue/hook, never from model
/// output). A regular JSON object keyed by names such as `chat_id`,
/// `project_id`, `event_id`, `window_start`, `model`, `source_id`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskContext {
    values: Map<String, Value>,
}

impl TaskContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_value(value: Value) -> Self {
        match value {
            Value::Object(values) => Self { values },
            _ => Self::default(),
        }
    }

    pub fn insert(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.values.insert(key.into(), value.into());
        self
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.values.get(key)
    }

    pub fn as_object(&self) -> &Map<String, Value> {
        &self.values
    }

    pub fn project_id(&self) -> Option<&str> {
        self.get("project_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
    }

    pub fn chat_id(&self) -> Option<&str> {
        self.get("chat_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
    }

    pub fn source_id(&self) -> Option<&str> {
        self.get("source_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
    }
}

/// Options for `ai_enqueue`. The queue itself is task 13; this type defines
/// the stable shape for callers now.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct EnqueueOpts {
    pub priority: Option<i64>,
    pub model: Option<String>,
    pub chat_id: Option<String>,
    pub project_id: Option<String>,
    pub extra: Option<Value>,
    /// Originating hook event (stored in `core_ai_tasks.hook` and used for
    /// hook failure auditing).
    pub hook: Option<String>,
    /// Declarative mapper schema file stem (for example `summaries`).
    pub schema: Option<String>,
}

/// Optional key-value module boundary (task 23). Not implemented yet.
#[async_trait]
pub trait KvStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<Value>, ApiError>;
    async fn set(&self, key: &str, value: Value) -> Result<(), ApiError>;
}

/// Optional graph module boundary (task 24). Not implemented yet.
#[async_trait]
pub trait GraphStore: Send + Sync {
    async fn neighbors(&self, node: &str, limit: usize) -> Result<Vec<Value>, ApiError>;
}

// ---------------------------------------------------------------------------
// Declarative schemas
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MappingFrom {
    Context,
    System,
}

impl<'de> Deserialize<'de> for MappingFrom {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            "context" => Ok(MappingFrom::Context),
            "system" => Ok(MappingFrom::System),
            other => Err(serde::de::Error::custom(format!(
                "unknown mapping source '{other}' (expected context|system)"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum JsonSegment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq)]
enum ValueSource {
    Path(Vec<JsonSegment>),
    Context(String),
    System(String),
}

#[derive(Debug, Clone, PartialEq)]
enum ColumnType {
    Text,
    Integer,
    BigInt,
    Json,
    Boolean,
    Real,
}

impl ColumnType {
    fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "text" | "string" => Ok(ColumnType::Text),
            "integer" | "int" => Ok(ColumnType::Integer),
            "bigint" | "int64" => Ok(ColumnType::BigInt),
            "json" => Ok(ColumnType::Json),
            "boolean" | "bool" => Ok(ColumnType::Boolean),
            "real" | "float" | "double" => Ok(ColumnType::Real),
            other => Err(format!("unknown column type '{other}'")),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            ColumnType::Text => "text",
            ColumnType::Integer => "integer",
            ColumnType::BigInt => "bigint",
            ColumnType::Json => "json",
            ColumnType::Boolean => "boolean",
            ColumnType::Real => "real",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Transform {
    JsonEncode,
    ParseIso8601,
    ToLowercase,
    ToUppercase,
    Sha256,
    Trim,
    Default(Value),
    Trunc(usize),
}

impl Transform {
    fn name(&self) -> &'static str {
        match self {
            Transform::JsonEncode => "json_encode",
            Transform::ParseIso8601 => "parse_iso8601",
            Transform::ToLowercase => "to_lowercase",
            Transform::ToUppercase => "to_uppercase",
            Transform::Sha256 => "sha256",
            Transform::Trim => "trim",
            Transform::Default(_) => "default",
            Transform::Trunc(_) => "trunc",
        }
    }
}

#[derive(Debug, Clone)]
struct ColumnMapping {
    source: ValueSource,
    column_type: ColumnType,
    required: bool,
    transform: Option<Transform>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSchema {
    table: String,
    #[serde(default)]
    on_conflict: OnConflict,
    #[serde(default)]
    conflict_key: Vec<String>,
    validation: serde_yaml::Value,
    mapping: BTreeMap<String, RawMapping>,
    /// Optional core result pipeline handling a multi-table document instead
    /// of a single row insert (task 27: `knowledge_graph`). Ordinary schemas
    /// leave this unset and keep the single-row mapper behavior.
    #[serde(default)]
    pipeline: Option<String>,
    /// Columns excluded from the ON CONFLICT/ON DUPLICATE KEY UPDATE set
    /// (for example `created_at` must not be rewritten on repeated upserts).
    #[serde(default)]
    preserve_columns: Vec<String>,
    /// Nullable columns updated as `COALESCE(new, existing)` on upsert so
    /// missing/NULL values never wipe previously stored data.
    #[serde(default)]
    coalesce_columns: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMapping {
    path: Option<String>,
    from: Option<MappingFrom>,
    key: Option<String>,
    #[serde(rename = "type")]
    ty: String,
    #[serde(default)]
    required: bool,
    transform: Option<serde_yaml::Value>,
    #[serde(default)]
    args: Option<serde_yaml::Value>,
    default: Option<serde_yaml::Value>,
    #[serde(
        default,
        alias = "length",
        alias = "max_len",
        alias = "max_length",
        alias = "truncate"
    )]
    trunc: Option<usize>,
    #[serde(default)]
    value: Option<serde_yaml::Value>,
}

/// A schema document compiled and validated at plugin load time. The YAML
/// file is the source of truth; no PRAGMA/information_schema is consulted.
pub struct CompiledSchema {
    name: String,
    table: String,
    on_conflict: OnConflict,
    conflict_key: Vec<String>,
    validator: jsonschema::Validator,
    mapping: BTreeMap<String, ColumnMapping>,
    pipeline: Option<String>,
    preserve_columns: BTreeSet<String>,
    coalesce_columns: BTreeSet<String>,
}

impl fmt::Debug for CompiledSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledSchema")
            .field("name", &self.name)
            .field("table", &self.table)
            .field("on_conflict", &self.on_conflict)
            .field("conflict_key", &self.conflict_key)
            .field("columns", &self.mapping.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl CompiledSchema {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn on_conflict(&self) -> OnConflict {
        self.on_conflict
    }

    pub fn conflict_key(&self) -> &[String] {
        &self.conflict_key
    }

    pub fn columns(&self) -> Vec<&str> {
        self.mapping.keys().map(String::as_str).collect()
    }

    /// Optional declarative document pipeline name (task 27).
    pub fn pipeline(&self) -> Option<&str> {
        self.pipeline.as_deref()
    }

    /// Validate a model JSON document against this schema's JSON Schema and
    /// return the parsed value (string fence stripping included). Used by the
    /// core knowledge pipeline before any mapper writes.
    pub fn validate_document(&self, input: &Value) -> Result<Value, ApiError> {
        let parsed = parse_model_json(input)?;
        self.validator
            .validate(&parsed)
            .map_err(|error| ApiError::SchemaValidation(error.to_string()))?;
        Ok(parsed)
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && !value.as_bytes()[0].is_ascii_digit()
}

/// Validate every `schemas/*.yaml` file of a plugin and compile its JSON
/// Schema. Called by the plugin loader during install/upgrade/enable/load so
/// an invalid schema is rejected before any DDL runs.
pub fn validate_plugin_schemas(descriptor: &PluginDescriptor) -> Result<(), ApiError> {
    load_plugin_schemas(
        &descriptor.manifest.name,
        &descriptor.manifest.tables,
        &descriptor.root,
    )
    .map(|_| ())
}

/// Load and validate all top-level `schemas/*.yaml` files for a plugin.
pub fn load_plugin_schemas(
    plugin: &str,
    manifest_tables: &[String],
    plugin_root: &Path,
) -> Result<BTreeMap<String, CompiledSchema>, ApiError> {
    let dir = plugin_root.join("schemas");
    if !dir.exists() {
        return Ok(BTreeMap::new());
    }
    let mut entries = Vec::new();
    for entry in fs::read_dir(&dir).map_err(|source| ApiError::InvalidSchema {
        plugin: plugin.to_string(),
        schema: "<schemas>".into(),
        message: format!("failed to read schemas dir: {source}"),
    })? {
        let entry = entry.map_err(|source| ApiError::InvalidSchema {
            plugin: plugin.to_string(),
            schema: "<schemas>".into(),
            message: format!("failed to read schemas dir: {source}"),
        })?;
        let path = entry.path();
        if path.is_file() && path.extension().is_some_and(|ext| ext == "yaml") {
            entries.push(path);
        }
    }
    entries.sort();
    let mut schemas = BTreeMap::new();
    for path in entries {
        let name = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
            .to_string();
        if name.is_empty() {
            return Err(ApiError::InvalidSchema {
                plugin: plugin.to_string(),
                schema: "<unnamed>".into(),
                message: "schema file name is empty".into(),
            });
        }
        let text = fs::read_to_string(&path).map_err(|source| ApiError::InvalidSchema {
            plugin: plugin.to_string(),
            schema: name.clone(),
            message: format!("failed to read schema file: {source}"),
        })?;
        let raw: RawSchema =
            serde_yaml::from_str(&text).map_err(|error| ApiError::InvalidSchema {
                plugin: plugin.to_string(),
                schema: name.clone(),
                message: format!("invalid schema YAML: {error}"),
            })?;
        let compiled = compile_schema(plugin, manifest_tables, &name, raw)?;
        schemas.insert(name, compiled);
    }
    Ok(schemas)
}

fn compile_schema(
    plugin: &str,
    manifest_tables: &[String],
    name: &str,
    raw: RawSchema,
) -> Result<CompiledSchema, ApiError> {
    let invalid = |message: String| ApiError::InvalidSchema {
        plugin: plugin.to_string(),
        schema: name.to_string(),
        message,
    };
    let prefix = format!("{plugin}_");
    if !valid_identifier(&raw.table) || !raw.table.starts_with(&prefix) {
        return Err(invalid(format!(
            "table '{}' must be a SQL identifier starting with '{prefix}'",
            raw.table
        )));
    }
    if !manifest_tables.iter().any(|table| table == &raw.table) {
        return Err(invalid(format!(
            "table '{}' is not declared in manifest tables whitelist",
            raw.table
        )));
    }
    if raw.mapping.is_empty() {
        return Err(invalid("mapping must declare at least one column".into()));
    }
    let validation = serde_json::to_value(&raw.validation)
        .map_err(|error| invalid(format!("invalid validation JSON Schema: {error}")))?;
    let validator = jsonschema::validator_for(&validation)
        .map_err(|error| invalid(format!("invalid validation JSON Schema: {error}")))?;
    let mut mapping = BTreeMap::new();
    for (column, raw_mapping) in raw.mapping {
        if !valid_identifier(&column) {
            return Err(invalid(format!(
                "mapping column '{column}' is not a valid SQL identifier"
            )));
        }
        let source = compile_source(&column, &raw_mapping, &invalid)?;
        let column_type = ColumnType::parse(&raw_mapping.ty)
            .map_err(|message| invalid(format!("column '{column}': {message}")))?;
        let transform = compile_transform(&column, &raw_mapping, &invalid)?;
        mapping.insert(
            column.clone(),
            ColumnMapping {
                source,
                column_type,
                required: raw_mapping.required,
                transform,
            },
        );
    }
    for key in &raw.conflict_key {
        if !valid_identifier(key) {
            return Err(invalid(format!(
                "conflict_key column '{key}' is not a valid SQL identifier"
            )));
        }
        if !mapping.contains_key(key) {
            return Err(invalid(format!(
                "conflict_key column '{key}' is not present in mapping"
            )));
        }
    }
    if raw.conflict_key.iter().collect::<HashSet<_>>().len() != raw.conflict_key.len() {
        return Err(invalid("conflict_key contains duplicates".into()));
    }
    if raw.on_conflict == OnConflict::Upsert && raw.conflict_key.is_empty() {
        return Err(invalid(
            "on_conflict: upsert requires a non-empty conflict_key".into(),
        ));
    }
    if let Some(pipeline) = raw.pipeline.as_deref()
        && pipeline != "knowledge_graph"
    {
        return Err(invalid(format!(
            "unknown schema pipeline '{pipeline}' (expected knowledge_graph)"
        )));
    }
    let validate_upsert_columns = |field: &str, columns: &[String]| -> Result<(), ApiError> {
        let mut seen = HashSet::new();
        for column in columns {
            if !valid_identifier(column) {
                return Err(invalid(format!(
                    "{field} column '{column}' is not a valid SQL identifier"
                )));
            }
            if !mapping.contains_key(column) {
                return Err(invalid(format!(
                    "{field} column '{column}' is not present in mapping"
                )));
            }
            if raw.conflict_key.iter().any(|key| key == column) {
                return Err(invalid(format!(
                    "{field} column '{column}' must not be part of conflict_key"
                )));
            }
            if !seen.insert(column.clone()) {
                return Err(invalid(format!(
                    "{field} contains duplicate column '{column}'"
                )));
            }
        }
        if !columns.is_empty() && raw.on_conflict != OnConflict::Upsert {
            return Err(invalid(format!(
                "{field} is only supported with on_conflict: upsert"
            )));
        }
        Ok(())
    };
    validate_upsert_columns("preserve_columns", &raw.preserve_columns)?;
    validate_upsert_columns("coalesce_columns", &raw.coalesce_columns)?;
    for column in &raw.coalesce_columns {
        if raw.preserve_columns.iter().any(|item| item == column) {
            return Err(invalid(format!(
                "column '{column}' cannot be both preserved and coalesced on upsert"
            )));
        }
    }
    Ok(CompiledSchema {
        name: name.to_string(),
        table: raw.table,
        on_conflict: raw.on_conflict,
        conflict_key: raw.conflict_key,
        validator,
        mapping,
        pipeline: raw.pipeline,
        preserve_columns: raw.preserve_columns.into_iter().collect(),
        coalesce_columns: raw.coalesce_columns.into_iter().collect(),
    })
}

fn compile_source(
    column: &str,
    raw: &RawMapping,
    invalid: &impl Fn(String) -> ApiError,
) -> Result<ValueSource, ApiError> {
    match (&raw.path, raw.from, &raw.key) {
        (Some(path), None, None) => {
            let segments = parse_json_path(path)
                .map_err(|message| invalid(format!("column '{column}': {message}")))?;
            Ok(ValueSource::Path(segments))
        }
        (None, Some(from), Some(key)) if !key.is_empty() => match from {
            MappingFrom::Context => Ok(ValueSource::Context(key.clone())),
            MappingFrom::System => {
                if !matches!(
                    key.as_str(),
                    "now_iso" | "now_unix" | "now_unix_ms" | "ulid" | "plugin"
                ) {
                    return Err(invalid(format!(
                        "column '{column}': unknown system key '{key}'"
                    )));
                }
                Ok(ValueSource::System(key.clone()))
            }
        },
        (None, Some(_), _) => Err(invalid(format!(
            "column '{column}': 'from' requires a non-empty 'key'"
        ))),
        (Some(_), Some(_), _) => Err(invalid(format!(
            "column '{column}': specify either 'path' or 'from', not both"
        ))),
        (Some(_), _, Some(_)) => Err(invalid(format!(
            "column '{column}': 'key' is only valid with 'from'"
        ))),
        (None, None, _) => Err(invalid(format!(
            "column '{column}': either 'path' or 'from'+'key' is required"
        ))),
    }
}

fn parse_json_path(path: &str) -> Result<Vec<JsonSegment>, String> {
    let bytes = path.as_bytes();
    if bytes.first() != Some(&b'$') {
        return Err(format!("JSON path '{path}' must start with '$'"));
    }
    let mut segments = Vec::new();
    let mut index = 1;
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index] != b'.' && bytes[index] != b'[' {
                    index += 1;
                }
                let key = &path[start..index];
                if key.is_empty() || key == "*" || key.contains('*') {
                    return Err(format!("invalid JSON path '{path}'"));
                }
                segments.push(JsonSegment::Key(key.to_string()));
            }
            b'[' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index] != b']' {
                    index += 1;
                }
                if index >= bytes.len() {
                    return Err(format!("unterminated bracket in JSON path '{path}'"));
                }
                let inner = path[start..index].trim();
                index += 1;
                if inner.is_empty() {
                    return Err(format!("empty bracket in JSON path '{path}'"));
                }
                if (inner.starts_with('\'') && inner.ends_with('\''))
                    || (inner.starts_with('"') && inner.ends_with('"'))
                {
                    let key = &inner[1..inner.len() - 1];
                    if key.contains('*') {
                        return Err(format!("wildcards are not supported in JSON path '{path}'"));
                    }
                    segments.push(JsonSegment::Key(key.to_string()));
                } else if let Ok(position) = inner.parse::<usize>() {
                    segments.push(JsonSegment::Index(position));
                } else {
                    return Err(format!("invalid bracket segment in JSON path '{path}'"));
                }
            }
            _ => return Err(format!("invalid JSON path '{path}'")),
        }
    }
    Ok(segments)
}

fn resolve_json_path<'a>(value: &'a Value, segments: &[JsonSegment]) -> Option<&'a Value> {
    let mut current = value;
    for segment in segments {
        match segment {
            JsonSegment::Key(key) => current = current.as_object()?.get(key)?,
            JsonSegment::Index(index) => current = current.as_array()?.get(*index)?,
        }
    }
    Some(current)
}

fn compile_transform(
    column: &str,
    raw: &RawMapping,
    invalid: &impl Fn(String) -> ApiError,
) -> Result<Option<Transform>, ApiError> {
    let has_args =
        raw.args.is_some() || raw.default.is_some() || raw.trunc.is_some() || raw.value.is_some();
    let Some(transform_value) = &raw.transform else {
        if has_args {
            return Err(invalid(format!(
                "column '{column}': transform arguments supplied without a transform"
            )));
        }
        return Ok(None);
    };
    let (name, inline_arg): (String, Option<serde_yaml::Value>) = match transform_value {
        serde_yaml::Value::String(text) => {
            if let Some((name, arg)) = text.split_once(':') {
                let arg = arg.trim();
                if arg.is_empty() {
                    (name.trim().to_string(), None)
                } else if let Ok(number) = arg.parse::<usize>() {
                    (
                        name.trim().to_string(),
                        Some(serde_yaml::Value::Number(number.into())),
                    )
                } else {
                    (
                        name.trim().to_string(),
                        Some(serde_yaml::Value::String(arg.to_string())),
                    )
                }
            } else {
                (text.trim().to_string(), None)
            }
        }
        serde_yaml::Value::Mapping(map) => {
            let as_string = |key: &serde_yaml::Value| key.as_str().map(str::to_string);
            let name_key = serde_yaml::Value::String("name".into());
            if map.contains_key(&name_key) {
                let name = map
                    .get(&name_key)
                    .and_then(serde_yaml::Value::as_str)
                    .ok_or_else(|| {
                        invalid(format!(
                            "column '{column}': transform name must be a string"
                        ))
                    })?
                    .trim()
                    .to_string();
                // Strict per-transform option whitelist: unknown keys are
                // configuration errors, not silently ignored extras.
                if let Some(allowed) = transform_map_keys(&name) {
                    let mut arg: Option<serde_yaml::Value> = None;
                    for (key, value) in map {
                        let key = key.as_str().ok_or_else(|| {
                            invalid(format!(
                                "column '{column}': transform option name must be a string"
                            ))
                        })?;
                        if !allowed.contains(&key) {
                            return Err(invalid(format!(
                                "column '{column}': transform '{name}' does not accept option '{key}'"
                            )));
                        }
                        if key == "name" {
                            continue;
                        }
                        if arg.is_some() {
                            return Err(invalid(format!(
                                "column '{column}': transform '{name}' accepts at most one argument option"
                            )));
                        }
                        arg = Some(value.clone());
                    }
                    (name, arg)
                } else {
                    for key in map.keys() {
                        if key.as_str().is_none() {
                            return Err(invalid(format!(
                                "column '{column}': transform option name must be a string"
                            )));
                        }
                    }
                    (name, None)
                }
            } else if map.len() == 1 {
                let (key, value) = map.iter().next().expect("single entry");
                let name = as_string(key).ok_or_else(|| {
                    invalid(format!(
                        "column '{column}': transform name must be a string"
                    ))
                })?;
                (name.trim().to_string(), Some(value.clone()))
            } else {
                return Err(invalid(format!(
                    "column '{column}': transform mapping must have 'name' or a single entry"
                )));
            }
        }
        _ => {
            return Err(invalid(format!(
                "column '{column}': transform must be a string or mapping"
            )));
        }
    };
    let nested_args = match &raw.args {
        Some(serde_yaml::Value::Mapping(map)) => Some(map.clone()),
        _ => None,
    };
    let pick_default = |candidate: Option<serde_yaml::Value>| -> Option<serde_yaml::Value> {
        candidate
            .or_else(|| inline_arg.clone())
            .or_else(|| raw.default.clone())
            .or_else(|| raw.value.clone())
            .or_else(|| {
                nested_args.as_ref().and_then(|map| {
                    map.get(serde_yaml::Value::String("value".into()))
                        .or_else(|| map.get(serde_yaml::Value::String("default".into())))
                        .cloned()
                })
            })
            .or_else(|| raw.args.clone())
    };
    let pick_positive_usize = |candidate: Option<usize>, label: &str| -> Result<usize, ApiError> {
        if let Some(value) = candidate {
            return Ok(value);
        }
        let from_value = raw
            .trunc
            .or_else(|| {
                inline_arg.as_ref().and_then(|value| match value {
                    serde_yaml::Value::Number(number) => number.as_u64().map(|n| n as usize),
                    serde_yaml::Value::String(text) => text.parse::<usize>().ok(),
                    _ => None,
                })
            })
            .or_else(|| {
                raw.args.as_ref().and_then(|value| match value {
                    serde_yaml::Value::Number(number) => number.as_u64().map(|n| n as usize),
                    serde_yaml::Value::Mapping(map) => [
                        "length",
                        "max_len",
                        "max_length",
                        "truncate",
                        "trunc",
                        "value",
                    ]
                    .iter()
                    .find_map(|key| {
                        map.get(serde_yaml::Value::String((*key).into()))
                            .and_then(serde_yaml::Value::as_u64)
                            .map(|n| n as usize)
                    }),
                    _ => None,
                })
            });
        from_value.ok_or_else(|| {
            invalid(format!(
                "column '{column}': transform '{name}' requires a {label}"
            ))
        })
    };
    let transform = match name.as_str() {
        "json_encode" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'json_encode' takes no arguments"
                )));
            }
            Transform::JsonEncode
        }
        "parse_iso8601" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'parse_iso8601' takes no arguments"
                )));
            }
            Transform::ParseIso8601
        }
        "to_lowercase" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'to_lowercase' takes no arguments"
                )));
            }
            Transform::ToLowercase
        }
        "to_uppercase" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'to_uppercase' takes no arguments"
                )));
            }
            Transform::ToUppercase
        }
        "sha256" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'sha256' takes no arguments"
                )));
            }
            Transform::Sha256
        }
        "trim" => {
            if has_unexpected_arg(raw, &inline_arg) {
                return Err(invalid(format!(
                    "column '{column}': transform 'trim' takes no arguments"
                )));
            }
            Transform::Trim
        }
        "default" => {
            if raw.trunc.is_some() {
                return Err(invalid(format!(
                    "column '{column}': transform 'default' does not accept option 'length'"
                )));
            }
            let value = pick_default(None).ok_or_else(|| {
                invalid(format!(
                    "column '{column}': transform 'default' requires a default value"
                ))
            })?;
            let json = serde_json::to_value(value)
                .map_err(|error| invalid(format!("column '{column}': invalid default: {error}")))?;
            Transform::Default(json)
        }
        "trunc" => {
            if raw.default.is_some() || raw.value.is_some() {
                return Err(invalid(format!(
                    "column '{column}': transform 'trunc' accepts only 'length'/'max_len'/'max_length'/'truncate' or 'args'"
                )));
            }
            if let Some(serde_yaml::Value::Mapping(map)) = &raw.args {
                let mut seen = 0usize;
                for key in map.keys() {
                    let key = key.as_str().ok_or_else(|| {
                        invalid(format!(
                            "column '{column}': transform 'trunc' argument key must be a string"
                        ))
                    })?;
                    if ![
                        "length",
                        "max_len",
                        "max_length",
                        "truncate",
                        "trunc",
                        "value",
                    ]
                    .contains(&key)
                    {
                        return Err(invalid(format!(
                            "column '{column}': transform 'trunc' does not accept argument '{key}'"
                        )));
                    }
                    seen += 1;
                }
                if seen != 1 {
                    return Err(invalid(format!(
                        "column '{column}': transform 'trunc' args mapping must contain exactly one length"
                    )));
                }
            }
            let length = pick_positive_usize(raw.trunc, "length")?;
            if length == 0 {
                return Err(invalid(format!(
                    "column '{column}': transform 'trunc' length must be > 0"
                )));
            }
            Transform::Trunc(length)
        }
        other => {
            return Err(invalid(format!(
                "column '{column}': unknown transform '{other}'"
            )));
        }
    };
    Ok(Some(transform))
}

fn transform_map_keys(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "json_encode" | "parse_iso8601" | "to_lowercase" | "to_uppercase" | "sha256" | "trim" => {
            Some(&["name"])
        }
        "trunc" => Some(&[
            "name",
            "length",
            "max_len",
            "max_length",
            "truncate",
            "trunc",
            "value",
            "arg",
        ]),
        "default" => Some(&["name", "value", "default", "arg"]),
        _ => None,
    }
}

fn has_unexpected_arg(raw: &RawMapping, inline_arg: &Option<serde_yaml::Value>) -> bool {
    raw.args.is_some()
        || raw.default.is_some()
        || raw.trunc.is_some()
        || raw.value.is_some()
        || inline_arg.is_some()
}

// ---------------------------------------------------------------------------
// Mapper pipeline
// ---------------------------------------------------------------------------

fn strip_json_fences(input: &str) -> &str {
    let trimmed = input.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let body = if let Some(newline) = rest.find('\n') {
            &rest[newline + 1..]
        } else {
            let after_tag =
                rest.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
            after_tag.trim_start()
        };
        let body = body.trim_end();
        body.strip_suffix("```").unwrap_or(body).trim()
    } else {
        trimmed
    }
}

fn parse_model_json(input: &Value) -> Result<Value, ApiError> {
    match input {
        Value::String(text) => {
            let json_text = strip_json_fences(text);
            serde_json::from_str(json_text)
                .map_err(|error| ApiError::InvalidJson(error.to_string()))
        }
        other => Ok(other.clone()),
    }
}

fn apply_transform(
    column: &str,
    value: Value,
    transform: Option<&Transform>,
) -> Result<(Value, bool), ApiError> {
    let Some(transform) = transform else {
        return Ok((value, false));
    };
    match transform {
        Transform::JsonEncode => {
            let encoded = serde_json::to_string(&value).map_err(|error| ApiError::Transform {
                column: column.to_string(),
                transform: transform.name().to_string(),
                message: error.to_string(),
            })?;
            Ok((Value::String(encoded), true))
        }
        Transform::ParseIso8601 => {
            let text = value.as_str().ok_or_else(|| ApiError::Transform {
                column: column.to_string(),
                transform: "parse_iso8601".into(),
                message: "expected ISO-8601 string".into(),
            })?;
            let parsed =
                DateTime::parse_from_rfc3339(text).map_err(|error| ApiError::Transform {
                    column: column.to_string(),
                    transform: "parse_iso8601".into(),
                    message: error.to_string(),
                })?;
            Ok((Value::Number(parsed.timestamp().into()), false))
        }
        Transform::ToLowercase => match value {
            Value::String(text) => Ok((Value::String(text.to_lowercase()), false)),
            Value::Null => Ok((Value::Null, false)),
            other => Err(ApiError::Transform {
                column: column.to_string(),
                transform: "to_lowercase".into(),
                message: format!("expected string, got {}", json_type_name(&other)),
            }),
        },
        Transform::ToUppercase => match value {
            Value::String(text) => Ok((Value::String(text.to_uppercase()), false)),
            Value::Null => Ok((Value::Null, false)),
            other => Err(ApiError::Transform {
                column: column.to_string(),
                transform: "to_uppercase".into(),
                message: format!("expected string, got {}", json_type_name(&other)),
            }),
        },
        Transform::Trim => match value {
            Value::String(text) => Ok((Value::String(text.trim().to_string()), false)),
            Value::Null => Ok((Value::Null, false)),
            other => Err(ApiError::Transform {
                column: column.to_string(),
                transform: "trim".into(),
                message: format!("expected string, got {}", json_type_name(&other)),
            }),
        },
        Transform::Sha256 => {
            let bytes = match &value {
                Value::String(text) => text.as_bytes().to_vec(),
                other => serde_json::to_vec(other).map_err(|error| ApiError::Transform {
                    column: column.to_string(),
                    transform: "sha256".into(),
                    message: error.to_string(),
                })?,
            };
            Ok((Value::String(hex::encode(Sha256::digest(&bytes))), false))
        }
        Transform::Default(default) => {
            if value.is_null() {
                Ok((default.clone(), false))
            } else {
                Ok((value, false))
            }
        }
        Transform::Trunc(length) => match value {
            Value::String(text) => Ok((Value::String(text.chars().take(*length).collect()), false)),
            Value::Null => Ok((Value::Null, false)),
            other => Err(ApiError::Transform {
                column: column.to_string(),
                transform: "trunc".into(),
                message: format!("expected string, got {}", json_type_name(&other)),
            }),
        },
    }
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "real",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn system_value(key: &str, plugin: &str) -> Value {
    match key {
        "now_iso" => Value::String(chrono::Utc::now().to_rfc3339()),
        "now_unix" => Value::Number(chrono::Utc::now().timestamp().into()),
        "now_unix_ms" => Value::Number(chrono::Utc::now().timestamp_millis().into()),
        "ulid" => Value::String(crate::new_ulid()),
        "plugin" => Value::String(plugin.to_string()),
        _ => Value::Null,
    }
}

fn coerce_value(
    column: &str,
    column_type: &ColumnType,
    required: bool,
    value: Value,
    json_encoded: bool,
) -> Result<Value, ApiError> {
    if value.is_null() {
        if required {
            return Err(ApiError::MissingRequired {
                column: column.to_string(),
            });
        }
        return Ok(Value::Null);
    }
    let mismatch = |actual: &str| ApiError::TypeMismatch {
        column: column.to_string(),
        expected: column_type.name().to_string(),
        actual: actual.to_string(),
    };
    match column_type {
        ColumnType::Text => match value {
            Value::String(text) => Ok(Value::String(text)),
            other => Err(mismatch(json_type_name(&other))),
        },
        ColumnType::Integer | ColumnType::BigInt => match value {
            Value::Number(number) => number
                .as_i64()
                .map(|value| Value::Number(value.into()))
                .ok_or_else(|| mismatch("non-integer number")),
            other => Err(mismatch(json_type_name(&other))),
        },
        ColumnType::Boolean => match value {
            Value::Bool(flag) => Ok(Value::Bool(flag)),
            other => Err(mismatch(json_type_name(&other))),
        },
        ColumnType::Real => match value {
            Value::Number(number) => {
                let float = number.as_f64().ok_or_else(|| mismatch("number"))?;
                serde_json::Number::from_f64(float)
                    .map(Value::Number)
                    .ok_or_else(|| mismatch("non-finite number"))
            }
            other => Err(mismatch(json_type_name(&other))),
        },
        ColumnType::Json => {
            if json_encoded
                && let Value::String(text) = &value
                && serde_json::from_str::<Value>(text).is_ok()
            {
                return Ok(Value::String(text.clone()));
            }
            let encoded = serde_json::to_string(&value).map_err(|error| ApiError::Transform {
                column: column.to_string(),
                transform: "json".into(),
                message: error.to_string(),
            })?;
            Ok(Value::String(encoded))
        }
    }
}

fn map_model(
    schema: &CompiledSchema,
    model_json: &Value,
    context: &TaskContext,
    plugin: &str,
    dialect: Dialect,
) -> Result<InsertPlan, ApiError> {
    let parsed = parse_model_json(model_json)?;
    schema
        .validator
        .validate(&parsed)
        .map_err(|error| ApiError::SchemaValidation(error.to_string()))?;
    let mut binds = Vec::with_capacity(schema.mapping.len());
    for (column, mapping) in &schema.mapping {
        let mut missing_context: Option<String> = None;
        let value = match &mapping.source {
            ValueSource::Path(segments) => match &parsed {
                Value::Object(_) | Value::Array(_) => resolve_json_path(&parsed, segments)
                    .cloned()
                    .unwrap_or(Value::Null),
                _ => Value::Null,
            },
            ValueSource::Context(key) => match context.get(key) {
                Some(value) => value.clone(),
                None => {
                    missing_context = Some(key.clone());
                    Value::Null
                }
            },
            ValueSource::System(key) => system_value(key, plugin),
        };
        let (transformed, json_encoded) =
            apply_transform(column, value, mapping.transform.as_ref())?;
        if transformed.is_null()
            && let Some(key) = missing_context
            && mapping.required
        {
            return Err(ApiError::ContextMissing {
                column: column.clone(),
                key,
            });
        }
        let bound = coerce_value(
            column,
            &mapping.column_type,
            mapping.required,
            transformed,
            json_encoded,
        )?;
        binds.push(bound);
    }
    let sql = build_insert_sql(schema, dialect)?;
    Ok(InsertPlan {
        table: schema.table.clone(),
        sql,
        binds,
        on_conflict: schema.on_conflict,
        dialect,
    })
}

#[derive(Debug)]
struct InsertPlan {
    table: String,
    sql: String,
    binds: Vec<Value>,
    on_conflict: OnConflict,
    dialect: Dialect,
}

fn quote_identifier(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::MySql => format!("`{name}`"),
        Dialect::Sqlite | Dialect::Postgres => format!("\"{name}\""),
    }
}

fn build_insert_sql(schema: &CompiledSchema, dialect: Dialect) -> Result<String, ApiError> {
    // Statement assembly uses sqlx QueryBuilder so placeholders are produced by
    // the backend (`?` for SQLite/MySQL, `$N` for PostgreSQL). Only validated
    // identifiers are pushed as SQL; all values are bound separately.
    macro_rules! build_for {
        ($db:ty) => {{
            let mut qb = sqlx::QueryBuilder::<$db>::new("INSERT INTO ");
            qb.push(quote_identifier(dialect, &schema.table));
            qb.push(" (");
            {
                let mut columns = qb.separated(", ");
                for column in schema.mapping.keys() {
                    columns.push(quote_identifier(dialect, column));
                }
                columns.push_unseparated(") VALUES (");
            }
            {
                let mut values = qb.separated(", ");
                for _ in 0..schema.mapping.len() {
                    values.push_bind(Option::<String>::None);
                }
                values.push_unseparated(")");
            }
            append_conflict_clause(&mut qb, schema, dialect)?;
            qb.into_sql()
        }};
    }
    let sql = match dialect {
        Dialect::Sqlite => build_for!(Sqlite),
        Dialect::Postgres => build_for!(Postgres),
        Dialect::MySql => build_for!(MySql),
    };
    Ok(sql)
}

fn append_conflict_clause<DB: sqlx::Database>(
    qb: &mut sqlx::QueryBuilder<'_, DB>,
    schema: &CompiledSchema,
    dialect: Dialect,
) -> Result<(), ApiError> {
    let conflict_cols = schema
        .conflict_key
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let update_cols = schema
        .mapping
        .keys()
        .map(String::as_str)
        .filter(|column| {
            !schema.conflict_key.iter().any(|key| key == column)
                && !schema.preserve_columns.contains(*column)
        })
        .collect::<Vec<_>>();
    let clause = match schema.on_conflict {
        OnConflict::Error => String::new(),
        OnConflict::Ignore => match dialect {
            Dialect::Sqlite | Dialect::Postgres => {
                if conflict_cols.is_empty() {
                    " ON CONFLICT DO NOTHING".to_string()
                } else {
                    let cols = conflict_cols
                        .iter()
                        .map(|column| quote_identifier(dialect, column))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" ON CONFLICT ({cols}) DO NOTHING")
                }
            }
            // MySQL has no portable DO NOTHING; duplicate key 1062 is mapped
            // to InsertOutcome::Ignored by the executor. Never use INSERT IGNORE.
            Dialect::MySql => String::new(),
        },
        OnConflict::Upsert => match dialect {
            Dialect::Sqlite | Dialect::Postgres => {
                if update_cols.is_empty() {
                    if conflict_cols.is_empty() {
                        " ON CONFLICT DO NOTHING".to_string()
                    } else {
                        let cols = conflict_cols
                            .iter()
                            .map(|column| quote_identifier(dialect, column))
                            .collect::<Vec<_>>()
                            .join(", ");
                        format!(" ON CONFLICT ({cols}) DO NOTHING")
                    }
                } else if !schema.coalesce_columns.is_empty() {
                    let cols = conflict_cols
                        .iter()
                        .map(|column| quote_identifier(dialect, column))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let table_quoted = quote_identifier(dialect, &schema.table);
                    let sets = update_cols
                        .iter()
                        .map(|column| {
                            let quoted = quote_identifier(dialect, column);
                            if schema.coalesce_columns.contains(*column) {
                                format!(
                                    "{quoted} = COALESCE(excluded.{quoted}, {table_quoted}.{quoted})"
                                )
                            } else {
                                format!("{quoted} = excluded.{quoted}")
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" ON CONFLICT ({cols}) DO UPDATE SET {sets}")
                } else {
                    let (_, clause) = dialect
                        .upsert_clause(&conflict_cols, &update_cols, false)
                        .map_err(|error| ApiError::InvalidTemplate(error.to_string()))?;
                    format!(" {clause}")
                }
            }
            Dialect::MySql => {
                if update_cols.is_empty() {
                    // No non-key columns to update: use a no-op assignment on
                    // the first conflict column so a duplicate key returns
                    // success (Upserted) like SQLite/PostgreSQL DO NOTHING.
                    let key = conflict_cols.first().copied().ok_or_else(|| {
                        ApiError::InvalidTemplate("upsert requires a non-empty conflict_key".into())
                    })?;
                    let quoted = quote_identifier(dialect, key);
                    format!(" AS new ON DUPLICATE KEY UPDATE {quoted} = `new`.`{key}`")
                } else if !schema.coalesce_columns.is_empty() {
                    let table_quoted = quote_identifier(dialect, &schema.table);
                    let sets = update_cols
                        .iter()
                        .map(|column| {
                            let quoted = quote_identifier(dialect, column);
                            if schema.coalesce_columns.contains(*column) {
                                format!(
                                    "{quoted} = COALESCE(`new`.{quoted}, {table_quoted}.{quoted})"
                                )
                            } else {
                                format!("{quoted} = `new`.{quoted}")
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" AS new ON DUPLICATE KEY UPDATE {sets}")
                } else {
                    let (_, clause) = dialect
                        .upsert_clause(&conflict_cols, &update_cols, false)
                        .map_err(|error| ApiError::InvalidTemplate(error.to_string()))?;
                    format!(" {clause}")
                }
            }
        },
    };
    qb.push(clause);
    Ok(())
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(database) => {
            let code = database.code();
            match code.as_deref() {
                Some("1062") | Some("23505") | Some("1555") | Some("2067") | Some("19") => true,
                _ => {
                    let message = database.message();
                    message.contains("UNIQUE constraint failed")
                        || message.contains("Duplicate entry")
                        || message.contains("duplicate key value")
                }
            }
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Template query engine (audit A6; reused by task 16)
// ---------------------------------------------------------------------------

/// Access scope for [`TemplateQuery`]: an explicit whitelist of plugin tables
/// (normally `descriptor.manifest.tables`) plus the allowlisted core read-only
/// relations. The plugin name alone does not grant access to every
/// `<plugin>_*` table: another plugin or a stray table with the same prefix is
/// not implicitly readable.
#[derive(Debug, Clone)]
pub struct QueryScope {
    plugin: String,
    tables: BTreeSet<String>,
    project_id: Option<String>,
}

impl QueryScope {
    pub fn for_plugin(plugin: impl Into<String>) -> Self {
        Self {
            plugin: plugin.into(),
            tables: BTreeSet::new(),
            project_id: None,
        }
    }

    /// Allow an explicit plugin table (identifier validated at use time).
    pub fn with_table(mut self, table: impl Into<String>) -> Self {
        self.tables.insert(table.into().to_ascii_lowercase());
        self
    }

    /// Allow an explicit list of plugin tables, e.g. manifest whitelist.
    pub fn with_tables<I, T>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<String>,
    {
        for table in tables {
            self = self.with_table(table);
        }
        self
    }

    /// Trusted project id from the task context. Core relation reads require
    /// a `WHERE project_id = :project_id` filter with this value.
    pub fn with_project_id(mut self, project_id: impl Into<String>) -> Self {
        self.project_id = Some(project_id.into());
        self
    }

    pub fn plugin(&self) -> &str {
        &self.plugin
    }

    pub fn project_id(&self) -> Option<&str> {
        self.project_id.as_deref()
    }

    fn allows(&self, relation: &str) -> bool {
        let lower = relation.to_ascii_lowercase();
        valid_identifier(&lower)
            && (self.tables.contains(&lower) || CORE_READ_ONLY_RELATIONS.contains(&lower.as_str()))
    }
}

/// A validated, parameterized read query. `sql` uses backend placeholders
/// (`?` or `$N`); values are bound, never interpolated.
#[derive(Debug, Clone)]
pub struct TemplateQuery {
    sql: String,
    bindings: Vec<Value>,
    relations: Vec<String>,
    dialect: Dialect,
    placeholders: Vec<String>,
    has_limit: bool,
    limit_placeholder: Option<String>,
}

impl TemplateQuery {
    /// Compile a template with named `:name` placeholders into a
    /// dialect-specific single SELECT/WITH statement.
    pub fn prepare(
        template: &str,
        params: &Value,
        dialect: Dialect,
        scope: &QueryScope,
    ) -> Result<Self, ApiError> {
        let params_map = match params {
            Value::Object(map) => map.clone(),
            Value::Null => Map::new(),
            _ => {
                return Err(ApiError::InvalidParams(
                    "query params must be a JSON object".into(),
                ));
            }
        };
        let (sql, bindings, placeholders) =
            translate_placeholders_with_names(template, &params_map, dialect)?;
        let validated = validate_select_template_with_sql(&sql, template, dialect, scope)?;
        if let Some(expected) = scope.project_id()
            && let Some(actual) = params_map.get("project_id")
            && actual != &Value::String(expected.to_string())
        {
            return Err(ApiError::ScopeViolation(
                "parameter 'project_id' conflicts with query scope".into(),
            ));
        }
        let relations = collect_relations_in_sql(&sql)?;
        Ok(Self {
            sql,
            bindings,
            relations,
            dialect,
            placeholders,
            has_limit: validated.has_limit,
            limit_placeholder: validated.limit_placeholder,
        })
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn bindings(&self) -> &[Value] {
        &self.bindings
    }

    pub fn relations(&self) -> &[String] {
        &self.relations
    }

    /// Named `:placeholder` parameters used by the template, in occurrence
    /// order (task 16 plugin MCP tools inspect this to require `:limit`).
    pub fn placeholders(&self) -> &[String] {
        &self.placeholders
    }

    /// Whether the outer query carries an explicit `LIMIT` clause.
    pub fn has_limit(&self) -> bool {
        self.has_limit
    }

    /// Name of the named parameter bound directly as the outer `LIMIT`
    /// expression (`LIMIT :limit` returns `Some("limit")`). Literal limits,
    /// other placeholders and expressions such as `:limit + :other` return
    /// `None`.
    pub fn limit_placeholder(&self) -> Option<&str> {
        self.limit_placeholder.as_deref()
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// Execute the prepared read query on the matching pool.
    pub async fn execute(&self, pool: &DbPool) -> Result<Vec<Row>, ApiError> {
        if pool.dialect() != self.dialect {
            return Err(ApiError::DialectMismatch {
                prepared: self.dialect.backend_tag().to_string(),
                pool: pool.dialect().backend_tag().to_string(),
            });
        }
        match pool {
            DbPool::Sqlite(pool) => Ok(fetch_sqlite(pool, &self.sql, &self.bindings).await?),
            DbPool::Postgres(pool) => Ok(fetch_postgres(pool, &self.sql, &self.bindings).await?),
            DbPool::MySql(pool) => Ok(fetch_mysql(pool, &self.sql, &self.bindings).await?),
        }
    }
}

#[cfg(test)]
fn translate_placeholders(
    template: &str,
    params: &Map<String, Value>,
    dialect: Dialect,
) -> Result<(String, Vec<Value>), ApiError> {
    let (sql, bindings, _names) = translate_placeholders_with_names(template, params, dialect)?;
    Ok((sql, bindings))
}

fn translate_placeholders_with_names(
    template: &str,
    params: &Map<String, Value>,
    dialect: Dialect,
) -> Result<(String, Vec<Value>, Vec<String>), ApiError> {
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len());
    let mut bindings = Vec::new();
    let mut placeholders = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        match byte {
            b'\'' => {
                let start = index;
                index += 1;
                loop {
                    if index >= bytes.len() {
                        return Err(ApiError::InvalidTemplate(
                            "unterminated string literal".into(),
                        ));
                    }
                    if bytes[index] == b'\'' {
                        if index + 1 < bytes.len() && bytes[index + 1] == b'\'' {
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    index += 1;
                }
                out.push_str(&template[start..index]);
            }
            b'"' | b'`' => {
                let quote = byte;
                let start = index;
                index += 1;
                loop {
                    if index >= bytes.len() {
                        return Err(ApiError::InvalidTemplate(
                            "unterminated quoted identifier".into(),
                        ));
                    }
                    if bytes[index] == quote {
                        if index + 1 < bytes.len() && bytes[index + 1] == quote {
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    index += 1;
                }
                out.push_str(&template[start..index]);
            }
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                let start = index;
                index += 2;
                while index < bytes.len() && bytes[index] != b'\n' {
                    if bytes[index] == b';' {
                        return Err(ApiError::ForbiddenStatement(
                            "semicolon is not allowed outside string literals".into(),
                        ));
                    }
                    index += 1;
                }
                out.push_str(&template[start..index]);
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                let start = index;
                index += 2;
                let mut closed = false;
                while index + 1 < bytes.len() {
                    if bytes[index] == b';' {
                        return Err(ApiError::ForbiddenStatement(
                            "semicolon is not allowed outside string literals".into(),
                        ));
                    }
                    if bytes[index] == b'*' && bytes[index + 1] == b'/' {
                        index += 2;
                        closed = true;
                        break;
                    }
                    index += 1;
                }
                if !closed {
                    return Err(ApiError::InvalidTemplate(
                        "unterminated block comment".into(),
                    ));
                }
                out.push_str(&template[start..index]);
            }
            b';' => {
                return Err(ApiError::ForbiddenStatement(
                    "multiple statements and semicolons are not allowed".into(),
                ));
            }
            b'?' => {
                return Err(ApiError::InvalidTemplate(
                    "positional '?' placeholders are not supported; use :name".into(),
                ));
            }
            b'$' if bytes.get(index + 1).is_some_and(u8::is_ascii_digit) => {
                return Err(ApiError::InvalidTemplate(
                    "positional '$N' placeholders are not supported; use :name".into(),
                ));
            }
            b':' => {
                if bytes.get(index + 1) == Some(&b':') {
                    out.push_str("::");
                    index += 2;
                    continue;
                }
                let start = index + 1;
                if start >= bytes.len()
                    || !(bytes[start].is_ascii_alphabetic() || bytes[start] == b'_')
                {
                    return Err(ApiError::InvalidTemplate(
                        "invalid ':name' placeholder".into(),
                    ));
                }
                let mut end = start + 1;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                let name = &template[start..end];
                let value = params
                    .get(name)
                    .ok_or_else(|| ApiError::MissingParam(name.to_string()))?;
                match value {
                    Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
                        bindings.push(value.clone());
                    }
                    other => {
                        return Err(ApiError::InvalidParams(format!(
                            "parameter ':{name}' must be scalar, got {}",
                            json_type_name(other)
                        )));
                    }
                }
                placeholders.push(name.to_string());
                let placeholder_index = bindings.len();
                out.push_str(&dialect.placeholder(placeholder_index));
                index = end;
            }
            _ => {
                let ch_len = template[index..]
                    .chars()
                    .next()
                    .map(char::len_utf8)
                    .unwrap_or(1);
                out.push_str(&template[index..index + ch_len]);
                index += ch_len;
            }
        }
    }
    Ok((out, bindings, placeholders))
}

struct KeywordScan {
    keyword_count: usize,
    first_keyword: Option<String>,
    tokens: Vec<String>,
}

fn scan_keywords(sql: &str) -> Result<KeywordScan, ApiError> {
    let bytes = sql.as_bytes();
    let mut result = KeywordScan {
        keyword_count: 0,
        first_keyword: None,
        tokens: Vec::new(),
    };
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        if byte == b'\'' {
            index += 1;
            loop {
                if index >= bytes.len() {
                    return Err(ApiError::InvalidTemplate(
                        "unterminated string literal".into(),
                    ));
                }
                if bytes[index] == b'\'' {
                    if index + 1 < bytes.len() && bytes[index + 1] == b'\'' {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    break;
                }
                index += 1;
            }
            continue;
        }
        if byte == b'"' || byte == b'`' {
            let quote = byte;
            index += 1;
            loop {
                if index >= bytes.len() {
                    return Err(ApiError::InvalidTemplate(
                        "unterminated quoted identifier".into(),
                    ));
                }
                if bytes[index] == quote {
                    if index + 1 < bytes.len() && bytes[index + 1] == quote {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    break;
                }
                index += 1;
            }
            continue;
        }
        if byte == b'-' && bytes.get(index + 1) == Some(&b'-') {
            index += 2;
            while index < bytes.len() && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if byte == b'/' && bytes.get(index + 1) == Some(&b'*') {
            index += 2;
            while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/') {
                index += 1;
            }
            index = (index + 2).min(bytes.len());
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = index;
            index += 1;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            let word = sql[start..index].to_ascii_uppercase();
            if word == "SELECT" {
                result.keyword_count += 1;
            }
            if result.first_keyword.is_none() {
                result.first_keyword = Some(word.clone());
            }
            result.tokens.push(word);
            continue;
        }
        index += 1;
    }
    Ok(result)
}

#[cfg(test)]
fn validate_select_template(
    sql: &str,
    dialect: Dialect,
    scope: &QueryScope,
) -> Result<(), ApiError> {
    validate_select_template_with_sql(sql, sql, dialect, scope).map(|_| ())
}

struct ValidatedTemplate {
    has_limit: bool,
    limit_placeholder: Option<String>,
}

fn validate_select_template_with_sql(
    scan_sql: &str,
    ast_sql: &str,
    dialect: Dialect,
    scope: &QueryScope,
) -> Result<ValidatedTemplate, ApiError> {
    let scan = scan_keywords(scan_sql)?;
    match scan.first_keyword.as_deref() {
        Some("SELECT") | Some("WITH") => {}
        Some(other) => {
            return Err(ApiError::ForbiddenStatement(format!(
                "first keyword must be SELECT or WITH, got '{other}'"
            )));
        }
        None => {
            return Err(ApiError::InvalidTemplate("empty query template".into()));
        }
    }
    for forbidden in [
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "CREATE",
        "TRUNCATE",
        "REPLACE",
        "MERGE",
        "GRANT",
        "REVOKE",
        "ATTACH",
        "DETACH",
        "PRAGMA",
        "VACUUM",
        "CALL",
        "EXEC",
        "EXECUTE",
        "COPY",
        "HANDLER",
        "LOAD",
        "LOCK",
        "UNLOCK",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT",
        "RELEASE",
        "INTO",
    ] {
        if scan.tokens.iter().any(|token| token == forbidden) {
            return Err(ApiError::ForbiddenStatement(format!(
                "statement keyword '{forbidden}' is not allowed in a read-only query"
            )));
        }
    }
    use sqlparser::parser::Parser;
    let parsed = match dialect {
        Dialect::Sqlite => Parser::parse_sql(&sqlparser::dialect::SQLiteDialect {}, ast_sql),
        Dialect::Postgres => Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, ast_sql),
        Dialect::MySql => Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, ast_sql),
    }
    .map_err(|error| ApiError::InvalidTemplate(format!("SQL parse failed: {error}")))?;
    if parsed.len() != 1 {
        return Err(ApiError::ForbiddenStatement(
            "exactly one statement is allowed".into(),
        ));
    }
    let statement = &parsed[0];
    let sqlparser::ast::Statement::Query(query) = statement else {
        return Err(ApiError::ForbiddenStatement(
            "only SELECT/WITH queries are allowed".into(),
        ));
    };
    let has_limit = query.limit.is_some();
    let limit_placeholder = match &query.limit {
        Some(sqlparser::ast::Expr::Value(sqlparser::ast::Value::Placeholder(name))) => {
            Some(name.strip_prefix(':').unwrap_or(name).to_string())
        }
        _ => None,
    };
    let mut tables = Vec::new();
    let mut select_count = 0;
    let mut ctes = Vec::new();
    collect_query(query, &mut ctes, &mut tables, &mut select_count, scope)?;
    if select_count != scan.keyword_count {
        return Err(ApiError::ForbiddenStatement(
            "subqueries in expressions are not supported; move them to FROM/WITH".into(),
        ));
    }
    Ok(ValidatedTemplate {
        has_limit,
        limit_placeholder,
    })
}

fn collect_query(
    query: &sqlparser::ast::Query,
    inherited_ctes: &mut Vec<String>,
    tables: &mut Vec<String>,
    select_count: &mut usize,
    scope: &QueryScope,
) -> Result<(), ApiError> {
    if !query.locks.is_empty() {
        return Err(ApiError::ForbiddenStatement(
            "row locking clauses (FOR UPDATE/FOR SHARE) are not allowed in a read-only query"
                .into(),
        ));
    }
    let previous_ctes = inherited_ctes.len();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            if with.recursive {
                // In WITH RECURSIVE a CTE may reference itself while its body
                // is validated. Protected core_* names are not allowed to
                // shadow/self-reference a hidden core table; they are
                // resolved against the scope (and rejected) instead.
                let allow_self = !is_protected_core_relation(&name);
                if allow_self {
                    inherited_ctes.push(name.clone());
                }
                collect_query(&cte.query, inherited_ctes, tables, select_count, scope)?;
                if !allow_self {
                    inherited_ctes.push(name);
                }
            } else {
                // Non-recursive CTE: its body sees only previously validated
                // CTEs. A self-reference or forward reference therefore
                // resolves as a real base table and is checked by scope; only
                // after validation does the name become visible to later CTEs
                // and the main query.
                collect_query(&cte.query, inherited_ctes, tables, select_count, scope)?;
                inherited_ctes.push(name);
            }
        }
    }
    collect_set_expr(&query.body, inherited_ctes, tables, select_count, scope)?;
    inherited_ctes.truncate(previous_ctes);
    Ok(())
}

fn is_protected_core_relation(name: &str) -> bool {
    name.to_ascii_lowercase().starts_with("core_")
}

fn collect_set_expr(
    expr: &sqlparser::ast::SetExpr,
    ctes: &mut Vec<String>,
    tables: &mut Vec<String>,
    select_count: &mut usize,
    scope: &QueryScope,
) -> Result<(), ApiError> {
    match expr {
        sqlparser::ast::SetExpr::Select(select) => {
            *select_count += 1;
            if select.into.is_some() {
                return Err(ApiError::ForbiddenStatement(
                    "SELECT INTO is not allowed".into(),
                ));
            }
            let mut uses_core_relation = false;
            for table in &select.from {
                uses_core_relation |=
                    collect_table_factor(&table.relation, ctes, tables, select_count, scope)?;
                for join in &table.joins {
                    uses_core_relation |=
                        collect_table_factor(&join.relation, ctes, tables, select_count, scope)?;
                }
            }
            if uses_core_relation {
                if scope.project_id().is_none() {
                    return Err(ApiError::ScopeViolation(
                        "queries over core relations require project_id in TaskContext/query scope"
                            .into(),
                    ));
                }
                let has_filter = select
                    .selection
                    .as_ref()
                    .is_some_and(expr_has_project_filter);
                if !has_filter {
                    return Err(ApiError::ScopeViolation(
                        "query over core relations requires WHERE project_id = :project_id".into(),
                    ));
                }
            }
            Ok(())
        }
        sqlparser::ast::SetExpr::Query(inner) => {
            collect_query(inner, ctes, tables, select_count, scope)
        }
        sqlparser::ast::SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr(left, ctes, tables, select_count, scope)?;
            collect_set_expr(right, ctes, tables, select_count, scope)
        }
        sqlparser::ast::SetExpr::Values(_) => Ok(()),
        other => Err(ApiError::ForbiddenStatement(format!(
            "unsupported query body: {other}"
        ))),
    }
}

fn is_project_id_column(expr: &sqlparser::ast::Expr) -> bool {
    use sqlparser::ast::Expr;
    match expr {
        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case("project_id"),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|ident| ident.value.eq_ignore_ascii_case("project_id")),
        _ => false,
    }
}

fn is_project_placeholder(expr: &sqlparser::ast::Expr) -> bool {
    use sqlparser::ast::{Expr, Value};
    match expr {
        Expr::Nested(inner) => is_project_placeholder(inner),
        Expr::Value(Value::Placeholder(name)) => name == ":project_id",
        _ => false,
    }
}

fn expr_has_project_filter(expr: &sqlparser::ast::Expr) -> bool {
    use sqlparser::ast::{BinaryOperator, Expr};
    match expr {
        Expr::Nested(inner) => expr_has_project_filter(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => expr_has_project_filter(left) || expr_has_project_filter(right),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            (is_project_id_column(left) && is_project_placeholder(right))
                || (is_project_placeholder(left) && is_project_id_column(right))
        }
        _ => false,
    }
}

fn collect_table_factor(
    factor: &sqlparser::ast::TableFactor,
    ctes: &mut Vec<String>,
    tables: &mut Vec<String>,
    select_count: &mut usize,
    scope: &QueryScope,
) -> Result<bool, ApiError> {
    match factor {
        sqlparser::ast::TableFactor::Table { name, args, .. } => {
            if args.is_some() {
                return Err(ApiError::ForbiddenStatement(
                    "table-valued functions are not allowed in query scope".into(),
                ));
            }
            if name.0.len() != 1 {
                return Err(ApiError::TableNotAllowed {
                    relation: name.to_string(),
                });
            }
            let relation = name.0[0].value.clone();
            let lower = relation.to_ascii_lowercase();
            if ctes.iter().any(|cte| cte == &lower) {
                return Ok(false);
            }
            tables.push(lower.clone());
            if !scope.allows(&lower) {
                return Err(ApiError::TableNotAllowed { relation: lower });
            }
            Ok(CORE_READ_ONLY_RELATIONS.contains(&lower.as_str()))
        }
        sqlparser::ast::TableFactor::Derived { subquery, .. } => {
            collect_query(subquery, ctes, tables, select_count, scope)?;
            Ok(false)
        }
        sqlparser::ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            let mut uses_core = collect_table_factor(
                &table_with_joins.relation,
                ctes,
                tables,
                select_count,
                scope,
            )?;
            for join in &table_with_joins.joins {
                uses_core |=
                    collect_table_factor(&join.relation, ctes, tables, select_count, scope)?;
            }
            Ok(uses_core)
        }
        other => Err(ApiError::ForbiddenStatement(format!(
            "unsupported table expression: {other}"
        ))),
    }
}

fn collect_relations_in_sql(sql: &str) -> Result<Vec<String>, ApiError> {
    // Best-effort relation list for diagnostics/inspection; authoritative
    // validation uses the sqlparser AST in validate_select_template.
    let scan = scan_keywords(sql)?;
    let mut relations = Vec::new();
    let mut tokens = scan.tokens.iter().peekable();
    while let Some(token) = tokens.next() {
        if (token == "FROM" || token == "JOIN")
            && let Some(next) = tokens.peek()
            && next.as_str() != "SELECT"
            && next.as_str() != "LATERAL"
            && valid_identifier(&next.to_ascii_lowercase())
        {
            relations.push(match tokens.next() {
                Some(name) => name.to_ascii_lowercase(),
                None => break,
            });
        }
    }
    relations.sort();
    relations.dedup();
    Ok(relations)
}

// ---------------------------------------------------------------------------
// PluginApi
// ---------------------------------------------------------------------------

/// Core API given to a plugin instance. `insert_mapped` and `query` enforce
/// table scope; identifiers for mapped writes come only from [`TaskContext`]
/// (`with_context`), never from model JSON.
#[derive(Clone)]
pub struct PluginApi {
    plugin: String,
    pool: DbPool,
    hooks: Option<HookEngine>,
    descriptor: Option<PluginDescriptor>,
    schemas: Arc<BTreeMap<String, CompiledSchema>>,
    context: TaskContext,
    kv: Option<Arc<dyn KvStore>>,
    graph: Option<Arc<dyn GraphStore>>,
    #[cfg(feature = "ai")]
    ai_queue: Option<Arc<crate::ai_queue::AiQueue>>,
}

impl PluginApi {
    /// Construct an API handle without plugin directory schemas/config. The
    /// plugin loader normally uses [`PluginApi::from_descriptor`].
    pub fn new(plugin: impl Into<String>, pool: DbPool, hooks: Option<HookEngine>) -> Self {
        Self {
            plugin: plugin.into(),
            pool,
            hooks,
            descriptor: None,
            schemas: Arc::new(BTreeMap::new()),
            context: TaskContext::default(),
            kv: None,
            graph: None,
            #[cfg(feature = "ai")]
            ai_queue: None,
        }
    }

    /// Attach the persistent AI queue used by [`PluginApi::ai_enqueue`].
    #[cfg(feature = "ai")]
    pub fn with_ai_queue(mut self, queue: Arc<crate::ai_queue::AiQueue>) -> Self {
        self.ai_queue = Some(queue);
        self
    }

    /// Construct a plugin API handle with config and `schemas/*.yaml`
    /// loaded and validated from the plugin directory.
    pub fn from_descriptor(
        descriptor: &PluginDescriptor,
        pool: DbPool,
        hooks: Option<HookEngine>,
    ) -> Result<Self, ApiError> {
        let schemas = load_plugin_schemas(
            &descriptor.manifest.name,
            &descriptor.manifest.tables,
            &descriptor.root,
        )?;
        Ok(Self {
            plugin: descriptor.manifest.name.clone(),
            pool,
            hooks,
            descriptor: Some(descriptor.clone()),
            schemas: Arc::new(schemas),
            context: TaskContext::default(),
            kv: None,
            graph: None,
            #[cfg(feature = "ai")]
            ai_queue: None,
        })
    }

    /// Return a cloned handle carrying the trusted task context for this task.
    pub fn with_context(&self, context: TaskContext) -> Self {
        let mut cloned = self.clone();
        cloned.context = context;
        cloned
    }

    pub fn with_kv(mut self, store: Arc<dyn KvStore>) -> Self {
        self.kv = Some(store);
        self
    }

    pub fn with_graph(mut self, store: Arc<dyn GraphStore>) -> Self {
        self.graph = Some(store);
        self
    }

    pub fn plugin_name(&self) -> &str {
        &self.plugin
    }

    pub fn context(&self) -> &TaskContext {
        &self.context
    }

    pub fn schema_names(&self) -> Vec<&str> {
        self.schemas.keys().map(String::as_str).collect()
    }

    pub fn schema(&self, name: &str) -> Option<&CompiledSchema> {
        self.schemas.get(name)
    }

    /// Validate a model document against a named plugin schema (task 27
    /// pipeline entry point) without writing anything.
    pub fn validate_document(&self, schema: &str, value: &Value) -> Result<Value, ApiError> {
        let compiled = self
            .schemas
            .get(schema)
            .ok_or_else(|| ApiError::UnknownSchema(schema.to_string()))?;
        compiled.validate_document(value)
    }

    /// Mapped write in its own transaction (or nested inside the caller's
    /// transaction via [`PluginApi::insert_mapped_in_tx`]).
    pub async fn insert_mapped(
        &self,
        schema: &str,
        table: &str,
        json: &Value,
    ) -> Result<InsertOutcome, ApiError> {
        let compiled = self.lookup_schema(schema, table)?;
        let plan = map_model(
            compiled,
            json,
            &self.context,
            &self.plugin,
            self.pool.dialect(),
        )?;
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                let result = execute_insert_sqlite(&mut *tx, &plan).await;
                finish_transaction(tx, result).await
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let result = execute_insert_postgres(&mut *tx, &plan).await;
                finish_transaction(tx, result).await
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                let result = execute_insert_mysql(&mut *tx, &plan).await;
                finish_transaction(tx, result).await
            }
        }
    }

    /// Mapped write inside an open hook/task transaction. Validation happens
    /// before any SQL is issued; on error the caller rolls the transaction
    /// back (HookEngine rollback semantics).
    pub async fn insert_mapped_in_tx(
        &self,
        tx: &mut crate::ingest::HookTx<'_>,
        schema: &str,
        table: &str,
        json: &Value,
    ) -> Result<InsertOutcome, ApiError> {
        let compiled = self.lookup_schema(schema, table)?;
        let plan = map_model(compiled, json, &self.context, &self.plugin, tx.dialect())?;
        match tx {
            crate::ingest::HookTx::Sqlite(connection) => {
                execute_insert_sqlite(&mut **connection, &plan).await
            }
            crate::ingest::HookTx::Postgres(connection) => {
                execute_insert_postgres(&mut **connection, &plan).await
            }
            crate::ingest::HookTx::MySql(connection) => {
                execute_insert_mysql(&mut **connection, &plan).await
            }
        }
    }

    fn lookup_schema(&self, schema: &str, table: &str) -> Result<&CompiledSchema, ApiError> {
        let compiled = self
            .schemas
            .get(schema)
            .ok_or_else(|| ApiError::UnknownSchema(schema.to_string()))?;
        if compiled.table != table {
            return Err(ApiError::UnknownTable {
                schema: schema.to_string(),
                table: table.to_string(),
            });
        }
        Ok(compiled)
    }

    /// Read-only template query. Table access is limited to the explicit
    /// manifest whitelist of this plugin plus the allowlisted core relations;
    /// core relation reads additionally require `project_id` from the trusted
    /// task context and a `WHERE project_id = :project_id` predicate. Context
    /// identifiers (`project_id`, `chat_id`, `source_id`, ...) are injected as
    /// trusted params and may not be overridden by caller params when present
    /// in context.
    pub async fn query(&self, template: &str, params: &Value) -> Result<Vec<Row>, ApiError> {
        let merged = self.merge_context_params(params)?;
        let prepared =
            TemplateQuery::prepare(template, &merged, self.pool.dialect(), &self.query_scope())?;
        prepared.execute(&self.pool).await
    }

    fn query_scope(&self) -> QueryScope {
        let mut scope = QueryScope::for_plugin(&self.plugin);
        if let Some(descriptor) = &self.descriptor {
            scope = scope.with_tables(descriptor.manifest.tables.iter().cloned());
        }
        for schema in self.schemas.values() {
            scope = scope.with_table(schema.table());
        }
        if let Some(project_id) = self.context.project_id() {
            scope = scope.with_project_id(project_id);
        }
        scope
    }

    fn merge_context_params(&self, params: &Value) -> Result<Value, ApiError> {
        let mut map = match params {
            Value::Object(map) => map.clone(),
            Value::Null => Map::new(),
            _ => {
                return Err(ApiError::InvalidParams(
                    "query params must be a JSON object".into(),
                ));
            }
        };
        let protected = ["project_id", "chat_id", "source_id", "event_id"];
        for (key, value) in self.context.as_object() {
            if value.is_null() {
                continue;
            }
            if let Some(existing) = map.get(key) {
                if protected.contains(&key.as_str()) && existing != value {
                    return Err(ApiError::ScopeViolation(format!(
                        "parameter '{key}' conflicts with task context"
                    )));
                }
                if protected.contains(&key.as_str()) {
                    continue;
                }
            }
            map.insert(key.clone(), value.clone());
        }
        Ok(Value::Object(map))
    }

    /// Enqueue a persistent AI task (never synchronous HTTP; a cache hit is
    /// mapped/written through `insert_mapped` without calling the model).
    #[cfg(feature = "ai")]
    pub async fn ai_enqueue(
        &self,
        preprocessor: &str,
        input: &Value,
        opts: EnqueueOpts,
    ) -> Result<TaskId, ApiError> {
        if preprocessor.trim().is_empty() {
            return Err(ApiError::InvalidParams(
                "preprocessor name must not be empty".into(),
            ));
        }
        let descriptor = self.descriptor.as_ref().ok_or_else(|| {
            ApiError::Config("PluginApi has no plugin descriptor for AI enqueue".into())
        })?;
        let queue = self
            .ai_queue
            .as_ref()
            .ok_or_else(|| ApiError::Config("AI queue is not attached to this PluginApi".into()))?;
        let chat_id = self.context.chat_id().map(str::to_owned);
        let project_id = self.context.project_id().map(str::to_owned);
        let outcome = queue
            .enqueue_for_plugin(
                descriptor,
                preprocessor,
                input.clone(),
                opts,
                chat_id,
                project_id,
            )
            .await
            .map_err(ai_queue_error_to_api)?;
        Ok(outcome.task_id)
    }

    /// Without the `ai` feature, AI queue enqueue is unavailable.
    #[cfg(not(feature = "ai"))]
    pub async fn ai_enqueue(
        &self,
        preprocessor: &str,
        _input: &Value,
        _opts: EnqueueOpts,
    ) -> Result<TaskId, ApiError> {
        if preprocessor.trim().is_empty() {
            return Err(ApiError::InvalidParams(
                "preprocessor name must not be empty".into(),
            ));
        }
        Err(ApiError::Config(
            "AI module is not compiled into this binary".into(),
        ))
    }

    /// Effective plugin config: config.yaml defaults plus source/chat/chat
    /// wildcard/project overrides from the trusted task context.
    pub async fn config_get(&self) -> Result<Value, ApiError> {
        let source = self.context.source_id();
        let chat = self.context.chat_id();
        let project = self.context.project_id();
        self.config_get_for(source, chat, project)
    }

    /// Effective plugin config for an explicit source/chat/project context.
    pub fn config_get_for(
        &self,
        source: Option<&str>,
        chat: Option<&str>,
        project: Option<&str>,
    ) -> Result<Value, ApiError> {
        let Some(descriptor) = &self.descriptor else {
            return Ok(json!({}));
        };
        plugin_config_get(descriptor, source, chat, project)
            .map_err(|error| ApiError::Config(error.to_string()))
    }

    /// Emit a plugin-namespaced event through the task-08 hook engine. Accepts
    /// either a suffix (`"result"` -> `plugin.<name>.result`) or a full
    /// own-namespace name (`"plugin.<name>.result"`). Foreign namespaces are
    /// ignored with a warning.
    pub async fn emit(&self, hook: &str, payload: &Value) {
        let own_prefix = format!("plugin.{}.", self.plugin);
        let suffix = if let Some(suffix) = hook.strip_prefix(&own_prefix) {
            suffix
        } else if hook.starts_with("plugin.") {
            tracing::warn!(
                plugin = %self.plugin,
                hook = %hook,
                "plugin cannot emit into another plugin namespace"
            );
            return;
        } else {
            hook
        };
        if suffix.is_empty()
            || suffix.contains('*')
            || !suffix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
        {
            tracing::warn!(plugin = %self.plugin, hook = %hook, "invalid plugin hook name");
            return;
        }
        if let Some(hooks) = &self.hooks {
            hooks
                .emit_plugin_event(&self.plugin, suffix, payload.clone())
                .await;
        } else {
            tracing::debug!(
                plugin = %self.plugin,
                hook = %hook,
                "no hook engine attached; plugin event dropped"
            );
        }
    }

    /// Structured log line with automatic `plugin=<name>` attribution.
    pub fn log(&self, level: Level, msg: &str) {
        if level == Level::ERROR {
            tracing::error!(plugin = %self.plugin, "{msg}");
        } else if level == Level::WARN {
            tracing::warn!(plugin = %self.plugin, "{msg}");
        } else if level == Level::INFO {
            tracing::info!(plugin = %self.plugin, "{msg}");
        } else if level == Level::DEBUG {
            tracing::debug!(plugin = %self.plugin, "{msg}");
        } else {
            tracing::trace!(plugin = %self.plugin, "{msg}");
        }
    }

    pub async fn kv(&self) -> Option<Arc<dyn KvStore>> {
        self.kv.clone()
    }

    pub async fn graph(&self) -> Option<Arc<dyn GraphStore>> {
        self.graph.clone()
    }
}

// ---------------------------------------------------------------------------
// SQL execution helpers
// ---------------------------------------------------------------------------

async fn finish_transaction<DB>(
    tx: sqlx::Transaction<'_, DB>,
    result: Result<InsertOutcome, ApiError>,
) -> Result<InsertOutcome, ApiError>
where
    DB: sqlx::Database,
{
    match result {
        Ok(outcome) => {
            tx.commit().await?;
            Ok(outcome)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

fn bind_sqlite<'q>(
    mut query: Query<'q, Sqlite, SqliteArguments<'q>>,
    bind: &'q Value,
) -> Query<'q, Sqlite, SqliteArguments<'q>> {
    query = match bind {
        Value::Null => query.bind(Option::<String>::None),
        Value::Bool(value) => query.bind(*value),
        Value::Number(number) => match number.as_i64() {
            Some(value) => query.bind(value),
            None => match number.as_f64() {
                Some(value) => query.bind(value),
                None => query.bind(number.to_string()),
            },
        },
        Value::String(value) => query.bind(value.clone()),
        other => query.bind(other.to_string()),
    };
    query
}

fn bind_postgres<'q>(
    mut query: Query<'q, Postgres, PgArguments>,
    bind: &'q Value,
) -> Query<'q, Postgres, PgArguments> {
    query = match bind {
        Value::Null => query.bind(Option::<String>::None),
        Value::Bool(value) => query.bind(*value),
        Value::Number(number) => match number.as_i64() {
            Some(value) => query.bind(value),
            None => match number.as_f64() {
                Some(value) => query.bind(value),
                None => query.bind(number.to_string()),
            },
        },
        Value::String(value) => query.bind(value.clone()),
        other => query.bind(other.to_string()),
    };
    query
}

fn bind_mysql<'q>(
    mut query: Query<'q, MySql, MySqlArguments>,
    bind: &'q Value,
) -> Query<'q, MySql, MySqlArguments> {
    query = match bind {
        Value::Null => query.bind(Option::<String>::None),
        Value::Bool(value) => query.bind(*value),
        Value::Number(number) => match number.as_i64() {
            Some(value) => query.bind(value),
            None => match number.as_f64() {
                Some(value) => query.bind(value),
                None => query.bind(number.to_string()),
            },
        },
        Value::String(value) => query.bind(value.clone()),
        other => query.bind(other.to_string()),
    };
    query
}

async fn execute_sqlite<'e, E>(executor: E, sql: &str, binds: &[Value]) -> Result<u64, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_sqlite(query, bind);
    }
    Ok(query.execute(executor).await?.rows_affected())
}

async fn execute_postgres<'e, E>(
    executor: E,
    sql: &str,
    binds: &[Value],
) -> Result<u64, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_postgres(query, bind);
    }
    Ok(query.execute(executor).await?.rows_affected())
}

async fn execute_mysql<'e, E>(executor: E, sql: &str, binds: &[Value]) -> Result<u64, sqlx::Error>
where
    E: Executor<'e, Database = MySql>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_mysql(query, bind);
    }
    Ok(query.execute(executor).await?.rows_affected())
}

async fn execute_insert_sqlite<'e, E>(
    executor: E,
    plan: &InsertPlan,
) -> Result<InsertOutcome, ApiError>
where
    E: Executor<'e, Database = Sqlite>,
{
    match execute_sqlite(executor, &plan.sql, &plan.binds).await {
        Ok(affected) => Ok(insert_outcome(plan.on_conflict, affected)),
        Err(error) if is_unique_violation(&error) => unique_outcome(plan, error),
        Err(error) => Err(ApiError::Db(error)),
    }
}

async fn execute_insert_postgres<'e, E>(
    executor: E,
    plan: &InsertPlan,
) -> Result<InsertOutcome, ApiError>
where
    E: Executor<'e, Database = Postgres>,
{
    match execute_postgres(executor, &plan.sql, &plan.binds).await {
        Ok(affected) => Ok(insert_outcome(plan.on_conflict, affected)),
        Err(error) if is_unique_violation(&error) => unique_outcome(plan, error),
        Err(error) => Err(ApiError::Db(error)),
    }
}

async fn execute_insert_mysql<'e, E>(
    executor: E,
    plan: &InsertPlan,
) -> Result<InsertOutcome, ApiError>
where
    E: Executor<'e, Database = MySql>,
{
    match execute_mysql(executor, &plan.sql, &plan.binds).await {
        Ok(affected) => Ok(insert_outcome(plan.on_conflict, affected)),
        Err(error) if is_unique_violation(&error) => unique_outcome(plan, error),
        Err(error) => Err(ApiError::Db(error)),
    }
}

fn insert_outcome(mode: OnConflict, affected: u64) -> InsertOutcome {
    match mode {
        OnConflict::Error | OnConflict::Ignore => {
            if affected > 0 {
                InsertOutcome::Inserted
            } else {
                InsertOutcome::Ignored
            }
        }
        OnConflict::Upsert => InsertOutcome::Upserted,
    }
}

fn unique_outcome(plan: &InsertPlan, error: sqlx::Error) -> Result<InsertOutcome, ApiError> {
    match plan.on_conflict {
        // SQLite/PostgreSQL use `ON CONFLICT (conflict_key) DO NOTHING`, so a
        // conflict on the declared key succeeds in SQL; any unique error that
        // still surfaces is a different constraint and must not be swallowed.
        // MySQL ignore uses a plain INSERT and maps any duplicate 1062 to
        // Ignored because the backend has no portable targeted DO NOTHING.
        OnConflict::Ignore => match plan.dialect {
            Dialect::MySql => Ok(InsertOutcome::Ignored),
            Dialect::Sqlite | Dialect::Postgres => Err(ApiError::Db(error)),
        },
        OnConflict::Error => Err(ApiError::Conflict {
            table: plan.table.clone(),
            message: error.to_string(),
        }),
        // Upsert statements normally handle duplicates in SQL; a unique
        // constraint outside the conflict key is still an error.
        OnConflict::Upsert => Err(ApiError::Db(error)),
    }
}

async fn fetch_sqlite<'e, E>(
    executor: E,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Row>, sqlx::Error>
where
    E: Executor<'e, Database = Sqlite>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_sqlite(query, bind);
    }
    let rows = query.fetch_all(executor).await?;
    Ok(rows.iter().map(decode_sqlite_row).collect())
}

async fn fetch_postgres<'e, E>(
    executor: E,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Row>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_postgres(query, bind);
    }
    let rows = query.fetch_all(executor).await?;
    Ok(rows.iter().map(decode_postgres_row).collect())
}

async fn fetch_mysql<'e, E>(
    executor: E,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Row>, sqlx::Error>
where
    E: Executor<'e, Database = MySql>,
{
    let mut query = sqlx::query(sql);
    for bind in binds {
        query = bind_mysql(query, bind);
    }
    let rows = query.fetch_all(executor).await?;
    Ok(rows.iter().map(decode_mysql_row).collect())
}

fn decode_sqlite_row(row: &SqliteRow) -> Row {
    let mut map = Map::new();
    for index in 0..row.len() {
        let value = if let Ok(value) = row.try_get::<Option<i64>, _>(index) {
            value.map_or(Value::Null, Value::from)
        } else if let Ok(value) = row.try_get::<Option<f64>, _>(index) {
            value
                .and_then(serde_json::Number::from_f64)
                .map_or(Value::Null, Value::Number)
        } else if let Ok(value) = row.try_get::<Option<String>, _>(index) {
            value.map_or(Value::Null, Value::String)
        } else if let Ok(value) = row.try_get::<Option<Vec<u8>>, _>(index) {
            value.map_or(Value::Null, |bytes| Value::String(hex::encode(bytes)))
        } else {
            Value::Null
        };
        map.insert(row.columns()[index].name().to_string(), value);
    }
    map
}

fn decode_postgres_row(row: &PgRow) -> Row {
    let mut map = Map::new();
    for index in 0..row.len() {
        let value = if let Ok(value) = row.try_get::<Option<i64>, _>(index) {
            value.map_or(Value::Null, Value::from)
        } else if let Ok(value) = row.try_get::<Option<i32>, _>(index) {
            value.map_or(Value::Null, |v| Value::from(v as i64))
        } else if let Ok(value) = row.try_get::<Option<f64>, _>(index) {
            value
                .and_then(serde_json::Number::from_f64)
                .map_or(Value::Null, Value::Number)
        } else if let Ok(value) = row.try_get::<Option<bool>, _>(index) {
            value.map_or(Value::Null, Value::Bool)
        } else if let Ok(value) = row.try_get::<Option<String>, _>(index) {
            value.map_or(Value::Null, Value::String)
        } else if let Ok(value) = row.try_get::<Option<Vec<u8>>, _>(index) {
            value.map_or(Value::Null, |bytes| Value::String(hex::encode(bytes)))
        } else if let Ok(value) = row.try_get::<Option<sqlx::types::Json<Value>>, _>(index) {
            value.map_or(Value::Null, |json| json.0)
        } else {
            Value::Null
        };
        map.insert(row.columns()[index].name().to_string(), value);
    }
    map
}

fn decode_mysql_row(row: &MySqlRow) -> Row {
    let mut map = Map::new();
    for index in 0..row.len() {
        let value = if let Ok(value) = row.try_get::<Option<i64>, _>(index) {
            value.map_or(Value::Null, Value::from)
        } else if let Ok(value) = row.try_get::<Option<i32>, _>(index) {
            value.map_or(Value::Null, |v| Value::from(v as i64))
        } else if let Ok(value) = row.try_get::<Option<f64>, _>(index) {
            value
                .and_then(serde_json::Number::from_f64)
                .map_or(Value::Null, Value::Number)
        } else if let Ok(value) = row.try_get::<Option<bool>, _>(index) {
            value.map_or(Value::Null, Value::Bool)
        } else if let Ok(value) = row.try_get::<Option<String>, _>(index) {
            value.map_or(Value::Null, Value::String)
        } else if let Ok(value) = row.try_get::<Option<Vec<u8>>, _>(index) {
            value.map_or(Value::Null, |bytes| Value::String(hex::encode(bytes)))
        } else if let Ok(value) = row.try_get::<Option<sqlx::types::Json<Value>>, _>(index) {
            value.map_or(Value::Null, |json| json.0)
        } else {
            Value::Null
        };
        map.insert(row.columns()[index].name().to_string(), value);
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(yaml: &str) -> Result<CompiledSchema, ApiError> {
        let raw: RawSchema = serde_yaml::from_str(yaml).expect("raw schema yaml");
        compile_schema("notes", &["notes_items".to_string()], "test", raw)
    }

    fn notes_scope() -> QueryScope {
        QueryScope::for_plugin("notes")
            .with_table("notes_items")
            .with_project_id("p")
    }

    #[test]
    fn fences_and_model_json_parsing() {
        assert_eq!(strip_json_fences(" { \"a\": 1 } "), "{ \"a\": 1 }");
        assert_eq!(strip_json_fences("```json\n{\"a\":1}\n```"), "{\"a\":1}");
        assert_eq!(strip_json_fences("```\n{\"a\":1}\n```\n"), "{\"a\":1}");
        assert_eq!(strip_json_fences("```json {\"a\":1}```"), "{\"a\":1}");
        assert_eq!(strip_json_fences("```json {\"a\":1} ```"), "{\"a\":1}");
        assert_eq!(
            parse_model_json(&Value::String("```json\n[1,2]\n```".into())).unwrap(),
            json!([1, 2])
        );
        assert_eq!(parse_model_json(&json!({"a": 1})).unwrap(), json!({"a": 1}));
        assert!(matches!(
            parse_model_json(&Value::String("{bad".into())),
            Err(ApiError::InvalidJson(_))
        ));
    }

    #[test]
    fn json_path_parsing_and_resolution() {
        assert_eq!(parse_json_path("$").unwrap(), vec![]);
        assert_eq!(
            parse_json_path("$.a.b[2]['c-d']").unwrap(),
            vec![
                JsonSegment::Key("a".into()),
                JsonSegment::Key("b".into()),
                JsonSegment::Index(2),
                JsonSegment::Key("c-d".into()),
            ]
        );
        assert_eq!(
            parse_json_path("$[\"x\"]").unwrap(),
            vec![JsonSegment::Key("x".into())]
        );
        for bad in [
            "a.b", "$.", "$.a*", "$[*]", "$[", "$[]", "$[abc]", "$.a[0]x",
        ] {
            assert!(parse_json_path(bad).is_err(), "expected error for {bad}");
        }
        let value = json!({"a": {"b": [10, {"c-d": 3}]}});
        let segments = parse_json_path("$.a.b[1]['c-d']").unwrap();
        assert_eq!(resolve_json_path(&value, &segments), Some(&json!(3)));
        assert_eq!(
            resolve_json_path(&value, &parse_json_path("$.missing").unwrap()),
            None
        );
        assert_eq!(
            resolve_json_path(&value, &parse_json_path("$.a.b[9]").unwrap()),
            None
        );
        assert_eq!(
            resolve_json_path(&json!(1), &parse_json_path("$.a").unwrap()),
            None
        );
        let nested = json!({"a": 1});
        assert_eq!(
            resolve_json_path(&nested, &parse_json_path("$.a").unwrap()),
            Some(&json!(1))
        );
    }

    #[test]
    fn transform_whitelist_and_errors() {
        assert_eq!(
            apply_transform("c", json!({"a": 1}), None).unwrap(),
            (json!({"a": 1}), false)
        );
        assert_eq!(
            apply_transform("c", json!({"a": 1}), Some(&Transform::JsonEncode)).unwrap(),
            (json!("{\"a\":1}"), true)
        );
        assert_eq!(
            apply_transform("c", json!(null), Some(&Transform::JsonEncode)).unwrap(),
            (json!("null"), true)
        );
        assert_eq!(
            apply_transform(
                "c",
                json!("2026-12-16T10:00:00Z"),
                Some(&Transform::ParseIso8601)
            )
            .unwrap(),
            (json!(1_797_415_200i64), false)
        );
        assert!(matches!(
            apply_transform("c", json!(1), Some(&Transform::ParseIso8601)),
            Err(ApiError::Transform { .. })
        ));
        assert!(matches!(
            apply_transform("c", json!("bad-date"), Some(&Transform::ParseIso8601)),
            Err(ApiError::Transform { .. })
        ));
        assert_eq!(
            apply_transform("c", json!("MiXeD"), Some(&Transform::ToLowercase)).unwrap(),
            (json!("mixed"), false)
        );
        assert_eq!(
            apply_transform("c", json!(null), Some(&Transform::ToLowercase)).unwrap(),
            (json!(null), false)
        );
        assert!(matches!(
            apply_transform("c", json!(1), Some(&Transform::ToLowercase)),
            Err(ApiError::Transform { .. })
        ));
        assert_eq!(
            apply_transform("c", json!("MiXeD"), Some(&Transform::ToUppercase)).unwrap(),
            (json!("MIXED"), false)
        );
        assert_eq!(
            apply_transform("c", json!(null), Some(&Transform::ToUppercase)).unwrap(),
            (json!(null), false)
        );
        assert!(matches!(
            apply_transform("c", json!(1), Some(&Transform::ToUppercase)),
            Err(ApiError::Transform { .. })
        ));
        assert_eq!(
            apply_transform("c", json!("  x  "), Some(&Transform::Trim)).unwrap(),
            (json!("x"), false)
        );
        assert_eq!(
            apply_transform("c", json!(null), Some(&Transform::Trim)).unwrap(),
            (json!(null), false)
        );
        assert!(matches!(
            apply_transform("c", json!(1), Some(&Transform::Trim)),
            Err(ApiError::Transform { .. })
        ));
        assert_eq!(
            apply_transform("c", json!("abc"), Some(&Transform::Sha256))
                .unwrap()
                .0,
            json!(hex::encode(Sha256::digest(b"abc")))
        );
        assert!(
            apply_transform("c", json!({"a": 1}), Some(&Transform::Sha256))
                .unwrap()
                .0
                .as_str()
                .unwrap()
                .len()
                == 64
        );
        assert_eq!(
            apply_transform(
                "c",
                json!(null),
                Some(&Transform::Default(json!("fallback")))
            )
            .unwrap(),
            (json!("fallback"), false)
        );
        assert_eq!(
            apply_transform(
                "c",
                json!("value"),
                Some(&Transform::Default(json!("fallback")))
            )
            .unwrap(),
            (json!("value"), false)
        );
        assert_eq!(
            apply_transform("c", json!("abcdef"), Some(&Transform::Trunc(3))).unwrap(),
            (json!("abc"), false)
        );
        assert_eq!(
            apply_transform("c", json!("abc😊def"), Some(&Transform::Trunc(4))).unwrap(),
            (json!("abc😊"), false)
        );
        assert_eq!(
            apply_transform("c", json!(null), Some(&Transform::Trunc(3))).unwrap(),
            (json!(null), false)
        );
        assert!(matches!(
            apply_transform("c", json!(1), Some(&Transform::Trunc(3))),
            Err(ApiError::Transform { .. })
        ));
        assert_eq!(Transform::JsonEncode.name(), "json_encode");
        assert_eq!(Transform::ParseIso8601.name(), "parse_iso8601");
        assert_eq!(Transform::ToLowercase.name(), "to_lowercase");
        assert_eq!(Transform::ToUppercase.name(), "to_uppercase");
        assert_eq!(Transform::Sha256.name(), "sha256");
        assert_eq!(Transform::Trim.name(), "trim");
        assert_eq!(Transform::Default(Value::Null).name(), "default");
        assert_eq!(Transform::Trunc(1).name(), "trunc");
    }

    #[test]
    fn value_coercion_and_type_names() {
        let coerce = |ty: ColumnType, required: bool, value: Value, encoded: bool| {
            coerce_value("c", &ty, required, value, encoded)
        };
        assert_eq!(
            coerce(ColumnType::Text, false, json!(null), false).unwrap(),
            Value::Null
        );
        assert!(matches!(
            coerce(ColumnType::Text, true, json!(null), false),
            Err(ApiError::MissingRequired { .. })
        ));
        assert_eq!(
            coerce(ColumnType::Text, true, json!("x"), false).unwrap(),
            json!("x")
        );
        assert!(matches!(
            coerce(ColumnType::Text, true, json!(1), false),
            Err(ApiError::TypeMismatch { .. })
        ));
        assert_eq!(
            coerce(ColumnType::Integer, true, json!(7), false).unwrap(),
            json!(7)
        );
        assert!(matches!(
            coerce(ColumnType::Integer, true, json!(1.5), false),
            Err(ApiError::TypeMismatch { .. })
        ));
        assert!(matches!(
            coerce(ColumnType::Integer, true, json!("7"), false),
            Err(ApiError::TypeMismatch { .. })
        ));
        assert_eq!(
            coerce(ColumnType::BigInt, true, json!(7), false).unwrap(),
            json!(7)
        );
        assert_eq!(
            coerce(ColumnType::Boolean, true, json!(true), false).unwrap(),
            json!(true)
        );
        assert!(matches!(
            coerce(ColumnType::Boolean, true, json!(1), false),
            Err(ApiError::TypeMismatch { .. })
        ));
        assert_eq!(
            coerce(ColumnType::Real, true, json!(1), false).unwrap(),
            json!(1.0)
        );
        assert!(matches!(
            coerce(ColumnType::Real, true, json!("x"), false),
            Err(ApiError::TypeMismatch { .. })
        ));
        assert_eq!(
            coerce(ColumnType::Json, true, json!([1]), false).unwrap(),
            json!("[1]")
        );
        assert_eq!(
            coerce(ColumnType::Json, true, json!([1]), true).unwrap(),
            json!("[1]")
        );
        assert_eq!(
            coerce(ColumnType::Json, true, json!("not-json"), true).unwrap(),
            json!("\"not-json\"")
        );
        assert_eq!(
            coerce(ColumnType::Json, true, json!("raw"), false).unwrap(),
            json!("\"raw\"")
        );
        assert_eq!(ColumnType::Text.name(), "text");
        assert_eq!(ColumnType::Integer.name(), "integer");
        assert_eq!(ColumnType::BigInt.name(), "bigint");
        assert_eq!(ColumnType::Json.name(), "json");
        assert_eq!(ColumnType::Boolean.name(), "boolean");
        assert_eq!(ColumnType::Real.name(), "real");
        assert_eq!(ColumnType::parse("STRING").unwrap(), ColumnType::Text);
        assert_eq!(ColumnType::parse("int").unwrap(), ColumnType::Integer);
        assert_eq!(ColumnType::parse("int64").unwrap(), ColumnType::BigInt);
        assert_eq!(ColumnType::parse("bool").unwrap(), ColumnType::Boolean);
        assert_eq!(ColumnType::parse("float").unwrap(), ColumnType::Real);
        assert_eq!(ColumnType::parse("double").unwrap(), ColumnType::Real);
        assert!(ColumnType::parse("blob").is_err());

        assert_eq!(json_type_name(&Value::Null), "null");
        assert_eq!(json_type_name(&json!(true)), "boolean");
        assert_eq!(json_type_name(&json!(1)), "integer");
        assert_eq!(json_type_name(&json!(1.5)), "real");
        assert_eq!(json_type_name(&json!("s")), "string");
        assert_eq!(json_type_name(&json!([])), "array");
        assert_eq!(json_type_name(&json!({})), "object");
    }

    #[test]
    fn system_values_task_context_and_errors() {
        assert!(system_value("now_iso", "p").as_str().unwrap().contains('T'));
        assert!(system_value("now_unix", "p").as_i64().unwrap() > 0);
        assert!(system_value("now_unix_ms", "p").as_i64().unwrap() > 0);
        assert_eq!(system_value("ulid", "p").as_str().unwrap().len(), 26);
        assert_eq!(system_value("plugin", "p"), json!("p"));
        assert_eq!(system_value("unknown", "p"), Value::Null);

        let context = TaskContext::from_value(json!({
            "chat_id": "c", "project_id": "p", "source_id": "s", "other": 1
        }))
        .insert("extra", json!(null));
        assert_eq!(context.chat_id(), Some("c"));
        assert_eq!(context.project_id(), Some("p"));
        assert_eq!(context.source_id(), Some("s"));
        assert_eq!(context.get("other"), Some(&json!(1)));
        assert_eq!(context.as_object().len(), 5);
        assert_eq!(TaskContext::from_value(json!("x")).as_object().len(), 0);
        assert_eq!(TaskContext::new().chat_id(), None);
        assert_eq!(
            TaskContext::from_value(json!({"chat_id": ""})).chat_id(),
            None
        );

        let errors = vec![
            ApiError::InvalidJson("x".into()),
            ApiError::SchemaValidation("x".into()),
            ApiError::TypeMismatch {
                column: "c".into(),
                expected: "text".into(),
                actual: "integer".into(),
            },
            ApiError::MissingRequired { column: "c".into() },
            ApiError::ContextMissing {
                column: "c".into(),
                key: "k".into(),
            },
            ApiError::Transform {
                column: "c".into(),
                transform: "t".into(),
                message: "m".into(),
            },
            ApiError::UnknownSchema("s".into()),
            ApiError::UnknownTable {
                schema: "s".into(),
                table: "t".into(),
            },
            ApiError::InvalidSchema {
                plugin: "p".into(),
                schema: "s".into(),
                message: "m".into(),
            },
            ApiError::Conflict {
                table: "t".into(),
                message: "m".into(),
            },
            ApiError::InvalidTemplate("x".into()),
            ApiError::ForbiddenStatement("x".into()),
            ApiError::TableNotAllowed {
                relation: "r".into(),
            },
            ApiError::MissingParam("p".into()),
            ApiError::InvalidParams("x".into()),
            ApiError::ScopeViolation("x".into()),
            ApiError::DialectMismatch {
                prepared: "sqlite".into(),
                pool: "postgres".into(),
            },
            ApiError::Config("x".into()),
            ApiError::NotImplemented("x".into()),
        ];
        for error in errors {
            assert!(!error.to_string().is_empty());
        }
        assert!(!is_unique_violation(&sqlx::Error::RowNotFound));
    }

    #[test]
    fn schema_compilation_and_transform_variants() {
        let schema = compile(
            r#"table: notes_items
on_conflict: upsert
conflict_key: [a]
validation:
  type: object
  properties:
    a: {type: string}
mapping:
  a: {path: "$.a", type: text}
  b: {path: "$.b", type: text, transform: {name: trunc, max_len: 3}}
  c: {path: "$.c", type: text, transform: {name: default, default: fallback}}
  d: {path: "$.d", type: text, transform: {default: mapped}}
  e: {path: "$.e", type: text, transform: "trunc:6"}
  f: {path: "$.f", type: text, transform: "trunc", max_length: 2}
  g: {path: "$.g", type: text, transform: "trunc", args: {length: 4}}
  h: {path: "$.h", type: text, transform: "trunc", args: 5}
  i: {from: system, key: plugin, type: text}
  j: {path: "$.j", type: text, transform: "default:null"}
"#,
        )
        .unwrap();
        assert_eq!(schema.name(), "test");
        assert!(schema.columns().contains(&"j"));
        assert_eq!(schema.mapping["b"].transform, Some(Transform::Trunc(3)));
        assert_eq!(
            schema.mapping["c"].transform,
            Some(Transform::Default(json!("fallback")))
        );
        assert_eq!(
            schema.mapping["d"].transform,
            Some(Transform::Default(json!("mapped")))
        );
        assert_eq!(schema.mapping["f"].transform, Some(Transform::Trunc(2)));
        assert_eq!(schema.mapping["g"].transform, Some(Transform::Trunc(4)));
        assert_eq!(schema.mapping["h"].transform, Some(Transform::Trunc(5)));
        assert_eq!(
            schema.mapping["j"].transform,
            Some(Transform::Default(json!("null")))
        );

        // Raw mapping parsing catches unknown fields and bad source values.
        assert!(serde_yaml::from_str::<RawMapping>("path: \"$.a\"\ntype: text\nbogus: 1").is_err());
        assert!(
            serde_yaml::from_str::<RawMapping>("path: \"$.a\"\ntype: text\nfrom: wrong").is_err()
        );
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {type: text}\n"
            )
            .is_err()
        );
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {from: context, key: \"\", type: text}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: 1}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: default}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: \"trunc:abc\"}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: \"default:a\", default: 1}\n"
        )
        .is_ok());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: to_lowercase, value: 1}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: trunc, length: 5, bogus: 1}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: to_lowercase, foo: bar}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: default, default: x, bogus: 1}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: json_encode, value: 1, x: 2}}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\non_conflict: error\nconflict_key: [b]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes-items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: [bad]\nmapping:\n  a: {path: \"$.a\", type: text}\n"
        )
        .is_err());
        assert!(compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {a: 1, b: 2}}\n"
        )
        .is_err());
    }

    #[test]
    fn upsert_preserve_and_coalesce_columns_generation() {
        let schema = compile(
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\npreserve_columns: [created_at]\ncoalesce_columns: [parent_id, description]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, required: true}\n  parent_id: {path: \"$.parent_id\", type: text}\n  description: {path: \"$.description\", type: text}\n  created_at: {path: \"$.created_at\", type: text}\n  updated_at: {path: \"$.updated_at\", type: text}\n",
        )
        .unwrap();
        let sqlite = build_insert_sql(&schema, Dialect::Sqlite).unwrap();
        assert!(sqlite.contains(
            "ON CONFLICT (\"a\") DO UPDATE SET \"description\" = COALESCE(excluded.\"description\", \"notes_items\".\"description\"), \"parent_id\" = COALESCE(excluded.\"parent_id\", \"notes_items\".\"parent_id\"), \"updated_at\" = excluded.\"updated_at\""
        ), "{sqlite}");
        assert!(!sqlite.contains("\"created_at\" = excluded"));
        let pg = build_insert_sql(&schema, Dialect::Postgres).unwrap();
        assert!(pg.contains("COALESCE(excluded.\"parent_id\", \"notes_items\".\"parent_id\")"));
        let mysql = build_insert_sql(&schema, Dialect::MySql).unwrap();
        assert!(mysql.contains(
            "AS new ON DUPLICATE KEY UPDATE `description` = COALESCE(`new`.`description`, `notes_items`.`description`), `parent_id` = COALESCE(`new`.`parent_id`, `notes_items`.`parent_id`), `updated_at` = `new`.`updated_at`"
        ), "{mysql}");
        assert!(!mysql.contains("`created_at` ="));
        for bad in [
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\npreserve_columns: [missing]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\ncoalesce_columns: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\npreserve_columns: [b]\ncoalesce_columns: [b]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n  b: {path: \"$.b\", type: text}\n",
            "table: notes_items\non_conflict: ignore\nconflict_key: [a]\npreserve_columns: [b]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n  b: {path: \"$.b\", type: text}\n",
        ] {
            assert!(compile(bad).is_err(), "expected invalid schema: {bad}");
        }
    }

    #[test]
    fn insert_sql_generation_all_dialects_and_modes() {
        let error_schema = compile(
            "table: notes_items\non_conflict: error\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n  b: {path: \"$.b\", type: integer}\n",
        )
        .unwrap();
        assert_eq!(
            build_insert_sql(&error_schema, Dialect::Sqlite).unwrap(),
            "INSERT INTO \"notes_items\" (\"a\", \"b\") VALUES (?, ?)"
        );
        assert_eq!(
            build_insert_sql(&error_schema, Dialect::Postgres).unwrap(),
            "INSERT INTO \"notes_items\" (\"a\", \"b\") VALUES ($1, $2)"
        );
        assert_eq!(
            build_insert_sql(&error_schema, Dialect::MySql).unwrap(),
            "INSERT INTO `notes_items` (`a`, `b`) VALUES (?, ?)"
        );

        let ignore_with_key = compile(
            "table: notes_items\non_conflict: ignore\nconflict_key: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n  b: {path: \"$.b\", type: integer}\n",
        )
        .unwrap();
        assert!(
            build_insert_sql(&ignore_with_key, Dialect::Sqlite)
                .unwrap()
                .contains("ON CONFLICT (\"a\") DO NOTHING")
        );
        assert!(
            build_insert_sql(&ignore_with_key, Dialect::Postgres)
                .unwrap()
                .contains("ON CONFLICT (\"a\") DO NOTHING")
        );
        let mysql_ignore = build_insert_sql(&ignore_with_key, Dialect::MySql).unwrap();
        assert_eq!(
            mysql_ignore,
            "INSERT INTO `notes_items` (`a`, `b`) VALUES (?, ?)"
        );
        assert!(!mysql_ignore.to_ascii_uppercase().contains("INSERT IGNORE"));

        let ignore_no_key = compile(
            "table: notes_items\non_conflict: ignore\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        assert!(
            build_insert_sql(&ignore_no_key, Dialect::Sqlite)
                .unwrap()
                .contains("ON CONFLICT DO NOTHING")
        );
        assert!(
            build_insert_sql(&ignore_no_key, Dialect::Postgres)
                .unwrap()
                .contains("ON CONFLICT DO NOTHING")
        );
        assert_eq!(
            build_insert_sql(&ignore_no_key, Dialect::MySql).unwrap(),
            "INSERT INTO `notes_items` (`a`) VALUES (?)"
        );

        let upsert = compile(
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n  b: {path: \"$.b\", type: integer}\n",
        )
        .unwrap();
        assert_eq!(
            build_insert_sql(&upsert, Dialect::Sqlite).unwrap(),
            "INSERT INTO \"notes_items\" (\"a\", \"b\") VALUES (?, ?) ON CONFLICT (\"a\") DO UPDATE SET \"b\" = excluded.\"b\""
        );
        assert_eq!(
            build_insert_sql(&upsert, Dialect::Postgres).unwrap(),
            "INSERT INTO \"notes_items\" (\"a\", \"b\") VALUES ($1, $2) ON CONFLICT (\"a\") DO UPDATE SET \"b\" = excluded.\"b\""
        );
        assert_eq!(
            build_insert_sql(&upsert, Dialect::MySql).unwrap(),
            "INSERT INTO `notes_items` (`a`, `b`) VALUES (?, ?) AS new ON DUPLICATE KEY UPDATE `b` = `new`.`b`"
        );

        let upsert_only_key = compile(
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        assert!(
            build_insert_sql(&upsert_only_key, Dialect::Sqlite)
                .unwrap()
                .ends_with("ON CONFLICT (\"a\") DO NOTHING")
        );
        assert_eq!(
            build_insert_sql(&upsert_only_key, Dialect::MySql).unwrap(),
            "INSERT INTO `notes_items` (`a`) VALUES (?) AS new ON DUPLICATE KEY UPDATE `a` = `new`.`a`"
        );

        let upsert_no_key_all_cols = compile(
            "table: notes_items\non_conflict: upsert\nconflict_key: [a]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        assert!(build_insert_sql(&upsert_no_key_all_cols, Dialect::Sqlite).is_ok());

        assert_eq!(
            insert_outcome(OnConflict::Error, 1),
            InsertOutcome::Inserted
        );
        assert_eq!(insert_outcome(OnConflict::Error, 0), InsertOutcome::Ignored);
        assert_eq!(
            insert_outcome(OnConflict::Ignore, 0),
            InsertOutcome::Ignored
        );
        assert_eq!(
            insert_outcome(OnConflict::Upsert, 0),
            InsertOutcome::Upserted
        );
        let plan = InsertPlan {
            table: "t".into(),
            sql: String::new(),
            binds: vec![],
            on_conflict: OnConflict::Ignore,
            dialect: Dialect::MySql,
        };
        assert_eq!(
            unique_outcome(&plan, sqlx::Error::RowNotFound).unwrap(),
            InsertOutcome::Ignored
        );
        let plan_sqlite_ignore = InsertPlan {
            table: "t".into(),
            sql: String::new(),
            binds: vec![],
            on_conflict: OnConflict::Ignore,
            dialect: Dialect::Sqlite,
        };
        assert!(matches!(
            unique_outcome(&plan_sqlite_ignore, sqlx::Error::RowNotFound),
            Err(ApiError::Db(_))
        ));
        let plan_error = InsertPlan {
            table: "t".into(),
            sql: String::new(),
            binds: vec![],
            on_conflict: OnConflict::Error,
            dialect: Dialect::Sqlite,
        };
        assert!(matches!(
            unique_outcome(&plan_error, sqlx::Error::RowNotFound),
            Err(ApiError::Conflict { .. })
        ));
        let plan_upsert = InsertPlan {
            table: "t".into(),
            sql: String::new(),
            binds: vec![],
            on_conflict: OnConflict::Upsert,
            dialect: Dialect::Sqlite,
        };
        assert!(matches!(
            unique_outcome(&plan_upsert, sqlx::Error::RowNotFound),
            Err(ApiError::Db(_))
        ));
        assert_eq!(quote_identifier(Dialect::MySql, "x"), "`x`");
        assert_eq!(quote_identifier(Dialect::Sqlite, "x"), "\"x\"");
    }

    #[test]
    fn placeholder_translation_and_keyword_scanning_edge_cases() {
        let params = json!({"a": "x", "b": 2, "c": null, "d": true, "e": 1.5});
        let (sql, binds) = translate_placeholders(
            "SELECT \"a:a\", `b:b`, 'x:y''z;' FROM t WHERE a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND a2 = :a",
            params.as_object().unwrap(),
            Dialect::Postgres,
        )
        .unwrap();
        assert!(sql.contains("$1"));
        assert!(sql.contains("$6"));
        assert_eq!(binds.len(), 6);
        assert_eq!(binds[0], json!("x"));
        assert_eq!(binds[5], json!("x"));
        let (sql, binds) =
            translate_placeholders("SELECT ::cast", &Map::new(), Dialect::Sqlite).unwrap();
        assert_eq!(sql, "SELECT ::cast");
        assert!(binds.is_empty());

        for (template, expected) in [
            ("SELECT 'unterminated", "unterminated"),
            ("SELECT \"unterminated", "unterminated"),
            ("SELECT /* unterminated", "unterminated"),
            ("SELECT ?", "positional"),
            ("SELECT $1", "positional"),
            ("SELECT :1", "placeholder"),
            ("SELECT :", "placeholder"),
        ] {
            let error = translate_placeholders(template, &Map::new(), Dialect::Sqlite).unwrap_err();
            assert!(error.to_string().contains(expected), "{template}: {error}");
        }
        let line_comment =
            translate_placeholders("SELECT 1 -- :a\n", &Map::new(), Dialect::Sqlite).unwrap();
        assert_eq!(line_comment.0, "SELECT 1 -- :a\n");
        let comment =
            translate_placeholders("SELECT 1 /* :a */", &Map::new(), Dialect::Sqlite).unwrap();
        assert_eq!(comment.0, "SELECT 1 /* :a */");
        let block_eof =
            translate_placeholders("SELECT 1 /* unterminated", &Map::new(), Dialect::Sqlite);
        assert!(block_eof.is_err());
        let bad_param = translate_placeholders(
            "SELECT :a",
            &json!({"a": {"x": 1}}).as_object().unwrap().clone(),
            Dialect::Sqlite,
        );
        assert!(bad_param.is_err());

        let scan = scan_keywords(
            "  -- comment SELECT\n /* block SELECT */ SELECT \"select\", 'select' FROM t",
        )
        .unwrap();
        assert_eq!(scan.first_keyword.as_deref(), Some("SELECT"));
        assert_eq!(scan.keyword_count, 1);
        assert_eq!(scan.tokens, vec!["SELECT", "FROM", "T"]);

        let scope = notes_scope();
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items, messages WHERE messages.project_id = :project_id",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items JOIN messages ON 1 = 1 WHERE messages.project_id = :project_id",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items UNION SELECT * FROM messages WHERE project_id = :project_id",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        // Core relations require project_id scope and explicit WHERE filter.
        assert!(matches!(
            validate_select_template("SELECT * FROM messages", Dialect::Sqlite, &scope),
            Err(ApiError::ScopeViolation(_))
        ));
        assert!(matches!(
            validate_select_template(
                "SELECT * FROM messages WHERE project_id = :other",
                Dialect::Sqlite,
                &scope
            ),
            Err(ApiError::ScopeViolation(_))
        ));
        let no_project_scope = QueryScope::for_plugin("notes").with_table("notes_items");
        assert!(matches!(
            validate_select_template(
                "SELECT * FROM messages WHERE project_id = :project_id",
                Dialect::Sqlite,
                &no_project_scope
            ),
            Err(ApiError::ScopeViolation(_))
        ));
        assert!(
            validate_select_template("SELECT * FROM \"notes_items\"", Dialect::Sqlite, &scope)
                .is_ok()
        );
        assert!(
            validate_select_template("SELECT * FROM NOTES_ITEMS", Dialect::Sqlite, &scope).is_ok()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items\nWHERE a = 1 -- tail",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template("SELECT * FROM notes_items AS n", Dialect::Sqlite, &scope)
                .is_ok()
        );
        assert!(validate_select_template("VALUES (1)", Dialect::Sqlite, &scope).is_err());
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items WHERE EXISTS (SELECT 1 FROM messages)",
                Dialect::Sqlite,
                &scope
            )
            .is_err()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items FOR SHARE",
                Dialect::Sqlite,
                &scope
            )
            .is_err()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items FOR UPDATE",
                Dialect::Sqlite,
                &scope
            )
            .is_err()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM (SELECT * FROM notes_items) AS x",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template(
                "WITH x AS (SELECT * FROM notes_items) SELECT * FROM x",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template("SELECT * FROM main.notes_items", Dialect::Sqlite, &scope)
                .is_err()
        );
        // CTE scoping: self/forward references are not implicitly trusted,
        // while valid CTEs, recursive CTEs and derived/JOIN/UNION still work.
        assert!(
            validate_select_template(
                "WITH x AS (SELECT * FROM notes_items) SELECT * FROM x",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(matches!(
            validate_select_template(
                "WITH core_appservices AS (SELECT * FROM core_appservices) SELECT * FROM core_appservices",
                Dialect::Sqlite,
                &scope
            ),
            Err(ApiError::TableNotAllowed { .. })
        ));
        assert!(matches!(
            validate_select_template(
                "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM core_appservices) SELECT * FROM a",
                Dialect::Sqlite,
                &scope
            ),
            Err(ApiError::TableNotAllowed { .. })
        ));
        assert!(matches!(
            validate_select_template(
                "WITH a AS (SELECT * FROM other_items), b AS (SELECT 1) SELECT * FROM a",
                Dialect::Sqlite,
                &scope
            ),
            Err(ApiError::TableNotAllowed { .. })
        ));
        assert!(matches!(
            validate_select_template(
                "WITH RECURSIVE core_appservices AS (SELECT 1 AS x UNION ALL SELECT x FROM core_appservices) SELECT * FROM core_appservices",
                Dialect::Sqlite,
                &scope
            ),
            Err(ApiError::TableNotAllowed { .. })
        ));
        assert!(
            validate_select_template(
                "WITH RECURSIVE nums(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 3) SELECT n FROM nums",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template(
                "WITH x AS (SELECT summary FROM notes_items) SELECT x.summary FROM x JOIN messages m ON 1 = 1 WHERE m.project_id = :project_id",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        // Explicit table whitelist, not merely the plugin prefix.
        assert!(matches!(
            validate_select_template("SELECT * FROM notes_evil_items", Dialect::Sqlite, &scope),
            Err(ApiError::TableNotAllowed { .. })
        ));
        assert!(matches!(
            validate_select_template("SELECT * FROM other_items", Dialect::Sqlite, &scope),
            Err(ApiError::TableNotAllowed { .. })
        ));
        let extended = notes_scope().with_table("extra_table");
        assert!(
            validate_select_template("SELECT * FROM EXTRA_TABLE", Dialect::Sqlite, &extended)
                .is_ok()
        );
        assert!(validate_select_template("SELECT * FROM notes", Dialect::Sqlite, &scope).is_err());
        assert!(
            validate_select_template("SELECT * FROM notes_bad-name", Dialect::Sqlite, &scope)
                .is_err()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM generate_series(1, 2)",
                Dialect::Postgres,
                &scope
            )
            .is_err()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items CROSS JOIN messages WHERE messages.project_id = :project_id",
                Dialect::Postgres,
                &scope
            )
            .is_ok()
        );

        let relations =
            collect_relations_in_sql("SELECT * FROM notes_items JOIN messages").unwrap();
        assert_eq!(relations, vec!["messages", "notes_items"]);
    }

    #[test]
    fn schema_file_loading_errors_and_debug_format() {
        let root = std::env::temp_dir().join(format!(
            "se-memory-plugin-api-unit-{}",
            crate::new_ulid().to_lowercase()
        ));
        std::fs::create_dir_all(&root).unwrap();
        assert!(load_plugin_schemas("p", &[], &root).unwrap().is_empty());
        // schemas path is a file -> read_dir error.
        std::fs::write(root.join("schemas"), "not a directory").unwrap();
        assert!(matches!(
            load_plugin_schemas("p", &[], &root),
            Err(ApiError::InvalidSchema { .. })
        ));
        std::fs::remove_file(root.join("schemas")).unwrap();
        let schemas = root.join("schemas");
        std::fs::create_dir_all(&schemas).unwrap();
        std::fs::write(schemas.join("bad.yaml"), "table: [unclosed").unwrap();
        assert!(matches!(
            load_plugin_schemas("p", &[], &root),
            Err(ApiError::InvalidSchema { .. })
        ));
        std::fs::write(schemas.join("bad.yaml"), "table: [unclosed").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = schemas.join("unreadable.yaml");
            std::fs::write(&path, "table: p_items").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
            // Only assert when permission denied actually applies (non-root).
            if std::fs::read_to_string(&path).is_err() {
                std::fs::remove_file(schemas.join("bad.yaml")).unwrap();
                assert!(matches!(
                    load_plugin_schemas("p", &[], &root),
                    Err(ApiError::InvalidSchema { .. })
                ));
            }
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644));
        }
        std::fs::remove_dir_all(&root).ok();

        let schema = compile(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        let debug = format!("{schema:?}");
        assert!(debug.contains("CompiledSchema"));
        assert!(debug.contains("notes_items"));
    }

    #[test]
    fn schema_compile_additional_error_branches() {
        // Table valid prefix but absent from manifest whitelist.
        let raw: RawSchema = serde_yaml::from_str(
            "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        assert!(compile_schema("notes", &[], "s", raw).is_err());
        // Conflict key must be an identifier.
        assert!(
            compile(
                "table: notes_items\non_conflict: error\nconflict_key: [\"bad-key\"]\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text}\n"
            )
            .is_err()
        );
        // Wildcard in bracket JSON path.
        assert!(parse_json_path("$['*']").is_err());
        // Empty inline transform argument after colon.
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: \"default:\"}\n"
            )
            .is_err()
        );
        // Default transform value from mapping args (value/default), raw args.
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: default}, args: {value: x}}\n"
            )
            .is_ok()
        );
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {name: default}, args: {default: y}}\n"
            )
            .is_ok()
        );
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: default, args: z}\n"
            )
            .is_ok()
        );
        // Inline/map and args with unsupported types for trunc.
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: {trunc: {a: 1}}}\n"
            )
            .is_err()
        );
        assert!(
            compile(
                "table: notes_items\nvalidation: {type: object}\nmapping:\n  a: {path: \"$.a\", type: text, transform: trunc, args: bad}\n"
            )
            .is_err()
        );
        // No-argument transforms reject arguments.
        for name in [
            "json_encode",
            "parse_iso8601",
            "to_lowercase",
            "to_uppercase",
            "sha256",
            "trim",
        ] {
            let yaml = format!(
                "table: notes_items\nvalidation: {{type: object}}\nmapping:\n  a: {{path: \"$.a\", type: text, transform: \"{name}:2\"}}\n"
            );
            assert!(compile(&yaml).is_err(), "expected error for {name}");
        }
        assert!(serde_yaml::from_str::<MappingFrom>("context").is_ok());
        assert!(serde_yaml::from_str::<MappingFrom>("system").is_ok());
    }

    #[test]
    fn map_model_scalar_and_null_params_and_quotes_coverage() {
        let schema = compile(
            "table: notes_items\nvalidation: {}\nmapping:\n  a: {path: \"$.a\", type: text}\n",
        )
        .unwrap();
        let plan = map_model(
            &schema,
            &json!(true),
            &TaskContext::new(),
            "notes",
            Dialect::Sqlite,
        )
        .unwrap();
        assert_eq!(plan.binds, vec![Value::Null]);

        let params = Value::Null;
        let prepared = TemplateQuery::prepare(
            "SELECT 1",
            &params,
            Dialect::Sqlite,
            &QueryScope::for_plugin("notes"),
        )
        .unwrap();
        assert_eq!(prepared.sql(), "SELECT 1");

        let (sql, binds) = translate_placeholders(
            "SELECT \"a\"\"b\", `c``d`, 'it''s' FROM t",
            &Map::new(),
            Dialect::Sqlite,
        )
        .unwrap();
        assert!(sql.contains("\"a\"\"b\""));
        assert!(binds.is_empty());
        let scan = scan_keywords("SELECT \"a\"\"b\", 'it''s' FROM t").unwrap();
        assert_eq!(scan.keyword_count, 1);
        assert!(scan_keywords("SELECT 'unterminated").is_err());
        assert!(scan_keywords("SELECT \"unterminated").is_err());
        let scope = notes_scope();
        assert!(
            validate_select_template(
                "SELECT * FROM notes_items UNION (SELECT * FROM messages WHERE project_id = :project_id)",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
        assert!(
            validate_select_template("WITH x AS (VALUES (1)) SELECT 1", Dialect::Sqlite, &scope)
                .is_ok()
        );
        assert!(
            validate_select_template(
                "SELECT * FROM (notes_items JOIN messages ON 1 = 1) WHERE messages.project_id = :project_id",
                Dialect::Sqlite,
                &scope
            )
            .is_ok()
        );
    }
}
