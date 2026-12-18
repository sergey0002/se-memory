//! Application configuration (spec §17): serde structures with defaults,
//! startup validation, and `*_env` secret resolution.
//!
//! Secrets are never stored in the YAML file: config fields hold only the
//! *name* of an environment variable (`*_env` suffix). Values are obtained
//! through a caller-supplied lookup closure so tests never mutate the
//! process-global environment.

use std::fmt;
use std::net::IpAddr;
use std::path::Path;

/// Errors produced while loading, validating or resolving configuration.
/// Every variant renders a human-readable message; nothing here panics.
#[derive(Debug)]
pub enum ConfigError {
    /// The config file could not be read.
    Io {
        path: String,
        source: std::io::Error,
    },
    /// The YAML document could not be parsed into [`AppConfig`].
    Parse(String),
    /// `db.driver` is not one of `sqlite|postgres|mysql`.
    InvalidDriver(String),
    /// `server.bind` does not parse as an IP address.
    InvalidBind(String),
    /// `server.bind` is valid IP but unsafe (non-loopback without bearer env).
    UnsafeBind(String),
    /// A *_port field is zero.
    ZeroPort(&'static str),
    /// Two *_port fields share the same value.
    DuplicatePort {
        first: &'static str,
        second: &'static str,
        port: u16,
    },
    /// A required secret environment variable is not set.
    MissingEnv(String),
    /// `logging.level` does not parse as a tracing level.
    InvalidLogLevel(String),
    /// An `ai.*` field has an invalid value.
    InvalidAi(String),
    /// A `kv.*` field has an invalid value.
    InvalidKv(String),
    /// A `vectorizer.*` field has an invalid value.
    InvalidVectorizer(String),
    /// A `tailer.*` field has an invalid value.
    InvalidTailer(String),
    /// A `graph.*` field has an invalid value.
    InvalidGraph(String),
    InvalidSessionTools(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Io { path, source } => {
                write!(f, "failed to read config file '{path}': {source}")
            }
            ConfigError::Parse(msg) => write!(f, "failed to parse config YAML: {msg}"),
            ConfigError::InvalidDriver(driver) => write!(
                f,
                "invalid config: db.driver \"{driver}\" is not one of sqlite|postgres|mysql"
            ),
            ConfigError::InvalidBind(bind) => {
                write!(
                    f,
                    "invalid config: server.bind \"{bind}\" is not a valid IP address"
                )
            }
            ConfigError::UnsafeBind(message) => write!(f, "invalid config: {message}"),
            ConfigError::ZeroPort(field) => {
                write!(f, "invalid config: {field} must be non-zero")
            }
            ConfigError::DuplicatePort {
                first,
                second,
                port,
            } => write!(
                f,
                "invalid config: {first} and {second} must differ (both are {port})"
            ),
            ConfigError::MissingEnv(name) => {
                write!(f, "required environment variable '{name}' is not set")
            }
            ConfigError::InvalidLogLevel(level) => write!(
                f,
                "invalid config: logging.level \"{level}\" is not a valid log level"
            ),
            ConfigError::InvalidAi(message) => {
                write!(f, "invalid config: {message}")
            }
            ConfigError::InvalidKv(message) => {
                write!(f, "invalid config: {message}")
            }
            ConfigError::InvalidVectorizer(message) => {
                write!(f, "invalid config: {message}")
            }
            ConfigError::InvalidTailer(message) => {
                write!(f, "invalid config: {message}")
            }
            ConfigError::InvalidGraph(message) => {
                write!(f, "invalid config: {message}")
            }
            ConfigError::InvalidSessionTools(message) => {
                write!(f, "invalid config: {message}")
            }
        }
    }
}

/// Equality by variant and payload; the wrapped `io::Error` compares by
/// path and error kind (`io::Error` itself is not `PartialEq`). This lets
/// callers and tests compare `Result<_, ConfigError>` values directly.
impl PartialEq for ConfigError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                ConfigError::Io {
                    path: a,
                    source: sa,
                },
                ConfigError::Io {
                    path: b,
                    source: sb,
                },
            ) => a == b && sa.kind() == sb.kind(),
            (ConfigError::Parse(a), ConfigError::Parse(b)) => a == b,
            (ConfigError::InvalidDriver(a), ConfigError::InvalidDriver(b)) => a == b,
            (ConfigError::InvalidBind(a), ConfigError::InvalidBind(b)) => a == b,
            (ConfigError::UnsafeBind(a), ConfigError::UnsafeBind(b)) => a == b,
            (ConfigError::ZeroPort(a), ConfigError::ZeroPort(b)) => a == b,
            (
                ConfigError::DuplicatePort {
                    first: fa,
                    second: sa2,
                    port: pa,
                },
                ConfigError::DuplicatePort {
                    first: fb,
                    second: sb2,
                    port: pb,
                },
            ) => fa == fb && sa2 == sb2 && pa == pb,
            (ConfigError::MissingEnv(a), ConfigError::MissingEnv(b)) => a == b,
            (ConfigError::InvalidLogLevel(a), ConfigError::InvalidLogLevel(b)) => a == b,
            (ConfigError::InvalidAi(a), ConfigError::InvalidAi(b)) => a == b,
            (ConfigError::InvalidKv(a), ConfigError::InvalidKv(b)) => a == b,
            (ConfigError::InvalidVectorizer(a), ConfigError::InvalidVectorizer(b)) => a == b,
            (ConfigError::InvalidTailer(a), ConfigError::InvalidTailer(b)) => a == b,
            (ConfigError::InvalidGraph(a), ConfigError::InvalidGraph(b)) => a == b,
            (ConfigError::InvalidSessionTools(a), ConfigError::InvalidSessionTools(b)) => a == b,
            _ => false,
        }
    }
}

impl std::error::Error for ConfigError {}

/// Database driver selected by `db.driver`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbDriver {
    Sqlite,
    Postgres,
    Mysql,
}

impl DbDriver {
    pub fn as_str(self) -> &'static str {
        match self {
            DbDriver::Sqlite => "sqlite",
            DbDriver::Postgres => "postgres",
            DbDriver::Mysql => "mysql",
        }
    }
}

impl fmt::Display for DbDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Root config document (spec §17). Every section/field falls back to the
/// defaults from the spec example when absent from the YAML file.
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub db: DbConfig,
    pub ai: AiConfig,
    pub kv: KvConfig,
    pub vectorizer: VectorizerConfig,
    /// Optional graph module settings (task 24, spec §6.1/§13.1/§14).
    pub graph: GraphConfig,
    pub modules: ModulesConfig,
    pub hooks: HooksConfig,
    pub backfill: BackfillConfig,
    pub tailer: TailerConfig,
    /// Session MCP tools budgets, caps and defaults (task 20).
    pub session_tools: SessionToolsConfig,
    pub logging: LoggingConfig,
    pub plugins_dir: String,
    /// Builtin plugins explicitly enabled by runtime configuration. A name
    /// here is not sufficient by itself: the plugin must also be registered
    /// by compiled Rust code.
    pub builtin_plugins: Vec<String>,
    pub connectors_dir: String,
    pub files_dir: String,
    /// Built-in polling connectors enabled by core config (task 26). This is
    /// separate from `connectors_dir`, which contains external bridge bundles.
    pub connectors: ConnectorsConfig,
    /// Local export importer drivers (task 22). Registered on the backfill
    /// orchestrator in `serve`; API jobs address them by `source_id`.
    pub importers: Vec<ImporterConfig>,
}

impl Default for AppConfig {
    fn default() -> Self {
        AppConfig {
            server: ServerConfig::default(),
            db: DbConfig::default(),
            ai: AiConfig::default(),
            kv: KvConfig::default(),
            vectorizer: VectorizerConfig::default(),
            graph: GraphConfig::default(),
            modules: ModulesConfig::default(),
            hooks: HooksConfig::default(),
            backfill: BackfillConfig::default(),
            tailer: TailerConfig::default(),
            session_tools: SessionToolsConfig::default(),
            logging: LoggingConfig::default(),
            plugins_dir: "plugins".to_string(),
            builtin_plugins: Vec::new(),
            connectors_dir: "matrix_connectors".to_string(),
            files_dir: "data/files".to_string(),
            connectors: ConnectorsConfig::default(),
            importers: Vec::new(),
        }
    }
}

/// Configured local export importer (task 22, `importers:` section).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ImporterConfig {
    pub source_id: String,
    /// `telegram-desktop` | `discord-chat-exporter` | `claude-jsonl`.
    pub kind: String,
    /// Local export file or directory (`~/` is expanded by the importer).
    pub path: String,
    #[serde(default)]
    pub chat: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub batch_size: Option<usize>,
}

/// Core-enabled built-in connectors section (task 26). External bridge
/// bundles continue to live under `connectors_dir`.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ConnectorsConfig {
    pub jira: JiraConnectorConfig,
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct JiraConnectorConfig {
    /// Polling driver is opt-in; disabled by default.
    pub enabled: bool,
    /// Source id registered for Jira events (also the `sources.source_id`).
    pub source_id: String,
    /// Plugin directory name under `plugins_dir` whose config/tables/tool
    /// describe the Jira issue properties and MCP tool.
    pub plugin: String,
}

impl Default for JiraConnectorConfig {
    fn default() -> Self {
        JiraConnectorConfig {
            enabled: false,
            source_id: "jira_main".to_string(),
            plugin: "jira_connector".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind: String,
    pub server_name: String,
    pub appservice_port: u16,
    pub api_port: u16,
    pub mcp_port: u16,
    /// Name of the env var holding the MCP bearer token (spec §17).
    pub mcp_bearer_env: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            bind: "127.0.0.1".to_string(),
            server_name: "localhost".to_string(),
            appservice_port: 8080,
            api_port: 8085,
            mcp_port: 8090,
            mcp_bearer_env: Some("CHATSINK_MCP_TOKEN".to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct DbConfig {
    pub driver: String,
    pub sqlite: SqliteConfig,
    pub postgres: Option<DbUrlConfig>,
    pub mysql: Option<DbUrlConfig>,
}

impl Default for DbConfig {
    fn default() -> Self {
        DbConfig {
            driver: "sqlite".to_string(),
            sqlite: SqliteConfig::default(),
            postgres: Some(DbUrlConfig {
                url_env: default_pg_url(),
                pool: DEFAULT_DB_POOL,
            }),
            mysql: Some(DbUrlConfig {
                url_env: default_my_url(),
                pool: DEFAULT_DB_POOL,
            }),
        }
    }
}

/// Raw shape of an optional `db.postgres` / `db.mysql` section: keeps
/// missing fields distinguishable so each dialect can fill in its own
/// defaults (`PG_URL` for postgres, `MY_URL` for mysql).
#[derive(Debug, Default, serde::Deserialize)]
struct PartialDbUrlConfig {
    url_env: Option<String>,
    pool: Option<u32>,
}

#[derive(serde::Deserialize)]
#[serde(default)]
struct RawDbConfig {
    driver: String,
    sqlite: SqliteConfig,
    postgres: Option<PartialDbUrlConfig>,
    mysql: Option<PartialDbUrlConfig>,
}

impl Default for RawDbConfig {
    fn default() -> Self {
        RawDbConfig {
            driver: "sqlite".to_string(),
            sqlite: SqliteConfig::default(),
            // `Some(empty)` means "section absent": defaults apply. An
            // explicit `postgres: null` stays `None` (see `db_url` fallback).
            postgres: Some(PartialDbUrlConfig::default()),
            mysql: Some(PartialDbUrlConfig::default()),
        }
    }
}

impl<'de> serde::Deserialize<'de> for DbConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = <RawDbConfig as serde::Deserialize>::deserialize(deserializer)?;
        Ok(DbConfig {
            driver: raw.driver,
            sqlite: raw.sqlite,
            postgres: raw.postgres.map(|p| DbUrlConfig {
                url_env: p.url_env.unwrap_or_else(default_pg_url),
                pool: p.pool.unwrap_or(DEFAULT_DB_POOL),
            }),
            mysql: raw.mysql.map(|p| DbUrlConfig {
                url_env: p.url_env.unwrap_or_else(default_my_url),
                pool: p.pool.unwrap_or(DEFAULT_DB_POOL),
            }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct SqliteConfig {
    pub path: String,
    pub wal: bool,
    pub pool: u32,
}

impl Default for SqliteConfig {
    fn default() -> Self {
        SqliteConfig {
            path: "data/chatsink.db".to_string(),
            wal: true,
            pool: 3,
        }
    }
}

const DEFAULT_DB_POOL: u32 = 5;

fn default_pg_url() -> String {
    "PG_URL".to_string()
}

fn default_my_url() -> String {
    "MY_URL".to_string()
}

/// Postgres/MySQL connection settings: the URL itself comes from the
/// environment variable named by `url_env` (fixed names `PG_URL`/`MY_URL`
/// by default, audit C1). Defaults are dialect-specific and applied while
/// deserializing [`DbConfig`] (a partial `db.mysql` section keeps `MY_URL`).
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct DbUrlConfig {
    pub url_env: String,
    pub pool: u32,
}

/// Response format requested from the OpenAI-compatible endpoint, plus the
/// automatic fallback mode: `auto` asks for `json_object` first and retries
/// once without `response_format` if the endpoint answers HTTP 400.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JsonMode {
    #[default]
    Auto,
    JsonObject,
    JsonSchema,
    PromptOnly,
}

impl JsonMode {
    pub fn as_str(self) -> &'static str {
        match self {
            JsonMode::Auto => "auto",
            JsonMode::JsonObject => "json_object",
            JsonMode::JsonSchema => "json_schema",
            JsonMode::PromptOnly => "prompt_only",
        }
    }

    /// Parse a config/override string. Case-sensitive to match YAML values.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "auto" => Some(JsonMode::Auto),
            "json_object" => Some(JsonMode::JsonObject),
            "json_schema" => Some(JsonMode::JsonSchema),
            "prompt_only" => Some(JsonMode::PromptOnly),
            _ => None,
        }
    }
}

impl fmt::Display for JsonMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for JsonMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        JsonMode::parse(value).ok_or_else(|| {
            format!(
                "unknown json_mode '{value}' (expected auto|json_object|json_schema|prompt_only)"
            )
        })
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AiConfig {
    pub enabled: bool,
    pub base_url: String,
    /// Name of the env var holding the AI endpoint API key.
    pub api_key_env: Option<String>,
    pub model: String,
    /// Per-request timeout for the AI endpoint, in seconds.
    pub request_timeout_s: u64,
    /// Response format mode for chat completions.
    pub json_mode: JsonMode,
    pub queue: AiQueueConfig,
    pub cache: AiCacheConfig,
}

impl Default for AiConfig {
    fn default() -> Self {
        AiConfig {
            enabled: true,
            base_url: "http://127.0.0.1:8081/v1".to_string(),
            api_key_env: Some("CHATSINK_AI_KEY".to_string()),
            model: "qwen4-35b-a3b".to_string(),
            request_timeout_s: 120,
            json_mode: JsonMode::Auto,
            queue: AiQueueConfig::default(),
            cache: AiCacheConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AiQueueConfig {
    pub workers: u32,
    /// Worker count used for SQLite. SQLite claims serialize through
    /// `BEGIN IMMEDIATE`; the default is one worker per task contract.
    pub sqlite_workers: u32,
    pub rate_limit_rpm: u32,
    pub max_attempts: u32,
    pub backoff: AiBackoffConfig,
    /// A running task whose claim is older than this is returned to pending.
    pub claim_timeout_s: u64,
    /// Idle worker poll interval (also used by tests for short waits).
    pub poll_interval_ms: u64,
    /// Default batch window (overridable by plugin hook YAML).
    pub batch: AiBatchConfig,
}

impl Default for AiQueueConfig {
    fn default() -> Self {
        AiQueueConfig {
            workers: 2,
            sqlite_workers: 1,
            rate_limit_rpm: 30,
            max_attempts: 3,
            backoff: AiBackoffConfig::default(),
            claim_timeout_s: 300,
            poll_interval_ms: 100,
            batch: AiBatchConfig::default(),
        }
    }
}

impl AiQueueConfig {
    /// Effective worker count for the active SQL driver. SQLite defaults to a
    /// single worker unless explicitly configured via `sqlite_workers`.
    pub fn effective_workers(&self, driver: DbDriver) -> u32 {
        match driver {
            DbDriver::Sqlite => self.sqlite_workers,
            DbDriver::Postgres | DbDriver::Mysql => self.workers,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AiBackoffConfig {
    pub base_s: u64,
    pub max_s: u64,
}

impl Default for AiBackoffConfig {
    fn default() -> Self {
        AiBackoffConfig {
            base_s: 5,
            max_s: 300,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AiBatchConfig {
    pub max_messages: u32,
    pub max_window_seconds: u64,
}

impl Default for AiBatchConfig {
    fn default() -> Self {
        AiBatchConfig {
            max_messages: 50,
            max_window_seconds: 30,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct AiCacheConfig {
    pub enabled: bool,
    pub ttl_days: u32,
}

impl Default for AiCacheConfig {
    fn default() -> Self {
        AiCacheConfig {
            enabled: true,
            ttl_days: 30,
        }
    }
}

/// Optional embedded KV module (task 23, spec §6.2/§14). The module is
/// enabled at runtime by `modules.kv` and must also be compiled with the
/// `kv` cargo feature.
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct KvConfig {
    /// Embedded KV backend. `redb` is the chosen/default backend (benchmark
    /// and decision are recorded in task 23 and `.doc/state/kv-vectorizer.md`).
    pub backend: String,
    /// Path to the single-file KV database.
    pub path: String,
}

impl Default for KvConfig {
    fn default() -> Self {
        KvConfig {
            backend: "redb".to_string(),
            path: "data/kv.redb".to_string(),
        }
    }
}

/// Optional vectorizer module (task 23, spec §6.1/§6.2/§14).
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct VectorizerConfig {
    /// Backend selection: `auto` (by `db.driver`: sqlite → sqlite-vec,
    /// postgres → pgvector), or an explicit `sqlite-vec` / `pgvector` /
    /// `qdrant` (the latter requires the `vectorizer-qdrant` sub-feature).
    pub backend: String,
    /// Embedding model name sent to the AI endpoint and stored with every
    /// indexed vector. Changing it requires an explicit reindex.
    pub embedding_model: String,
    /// Per-request timeout for the embeddings endpoint, in seconds.
    pub request_timeout_s: u64,
    /// Number of messages processed per worker/backfill batch.
    pub batch_size: u32,
    /// Idle worker poll interval, in milliseconds.
    pub poll_interval_ms: u64,
    /// Optional Qdrant URL (required for `vectorizer.backend = qdrant`).
    pub qdrant_url: Option<String>,
    /// Qdrant collection name for the external backend.
    pub qdrant_collection: String,
    /// Maximum characters of a message sent to the embeddings endpoint;
    /// longer texts are truncated on a char boundary before hashing/embedding.
    pub max_text_chars: u32,
    /// Embedding cache TTL in days (`0` disables purging).
    pub cache_ttl_days: u32,
}

impl Default for VectorizerConfig {
    fn default() -> Self {
        VectorizerConfig {
            backend: "auto".to_string(),
            embedding_model: "text-embedding-3-small".to_string(),
            request_timeout_s: 30,
            batch_size: 32,
            poll_interval_ms: 1000,
            qdrant_url: None,
            qdrant_collection: "se_memory_messages".to_string(),
            max_text_chars: 8000,
            cache_ttl_days: 30,
        }
    }
}

/// Optional graph module (task 24, spec §6.1/§13.1/§14). SQL `relations` is
/// the source of truth and the only backend in v1; Ladybug/Kùzu/Neo4j are
/// intentionally not wired (see `.doc/state/semantic-graph.md`). Runtime
/// module gating is `modules.graph` + `graph.enabled`; the compiled feature
/// `graph` has no backend crate.
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct GraphConfig {
    /// Graph backend. Only `sql` is implemented in v1.
    pub backend: String,
    /// Enables the graph layer when `modules.graph` is also true.
    pub enabled: bool,
    /// Default/maximum BFS traversal depth (also clamps per-query requests).
    pub max_depth: usize,
    /// Default/maximum fan-out per traversed node (width).
    pub max_width: usize,
    /// Default/maximum distinct discovered nodes per traversal (start included).
    pub max_nodes: usize,
    /// Default/maximum discovered edges/paths per traversal.
    pub max_edges: usize,
}

impl Default for GraphConfig {
    fn default() -> Self {
        GraphConfig {
            backend: "sql".to_string(),
            enabled: true,
            max_depth: 4,
            max_width: 50,
            max_nodes: 500,
            max_edges: 1000,
        }
    }
}

impl GraphConfig {
    /// Effective runtime enablement: both the runtime module switch and the
    /// graph section switch must be on.
    pub fn is_enabled(&self, modules: &ModulesConfig) -> bool {
        modules.graph && self.enabled
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ModulesConfig {
    pub mcp: bool,
    pub kv: bool,
    pub vectorizer: bool,
    pub semantic: bool,
    pub graph: bool,
    pub graph_backend: Option<String>,
    pub media: bool,
}

impl Default for ModulesConfig {
    fn default() -> Self {
        ModulesConfig {
            mcp: true,
            kv: false,
            vectorizer: false,
            semantic: false,
            graph: false,
            graph_backend: None,
            media: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct HooksConfig {
    pub pre_commit_timeout_ms: u64,
    pub default_on_error: String,
}

impl Default for HooksConfig {
    fn default() -> Self {
        HooksConfig {
            pre_commit_timeout_ms: 100,
            default_on_error: "rollback".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct BackfillConfig {
    pub cron: Option<String>,
    pub batch_pause_ms: u64,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        BackfillConfig {
            cron: Some("0 4 * * *".to_string()),
            batch_pause_ms: 500,
        }
    }
}

/// JSONL transcript tailer settings (task 19). Paths support a leading `~/`
/// expanded against `HOME` at runtime; missing directories are treated as
/// empty and never fail startup.
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct TailerConfig {
    pub enabled: bool,
    /// Polling interval (portable polling watcher; no `notify` dependency).
    pub poll_interval_ms: u64,
    /// Root of Claude Code project transcripts (`<root>/<project>/**/*.jsonl`).
    pub claude_projects_dir: String,
    /// Root of Codex rollout transcripts (`<root>/YYYY/MM/DD/rollout-*.jsonl`).
    pub codex_sessions_dir: String,
    /// Tool-noise normalization budgets (task 19 §5.6 policy).
    pub normalization: NormalizationConfig,
    /// Safety limit for a single JSONL line (larger lines are logged/skipped).
    pub max_line_bytes: usize,
}

impl Default for TailerConfig {
    fn default() -> Self {
        TailerConfig {
            // Disabled by default so minimal/test configs never scan the
            // user's real transcript directories; root config.yaml enables it.
            enabled: false,
            poll_interval_ms: 1000,
            claude_projects_dir: "~/.claude/projects".to_string(),
            codex_sessions_dir: "~/.codex/sessions".to_string(),
            normalization: NormalizationConfig::default(),
            max_line_bytes: 16 * 1024 * 1024,
        }
    }
}

/// Session MCP tools defaults/caps (task 20). `harness_mcp_output_cap` is
/// the verified Claude Code `MAX_MCP_OUTPUT_TOKENS` default (25000, task 17);
/// every recall/timeline/expand budget is clamped to
/// `min(requested, harness_mcp_output_cap)`. Brief is a deterministic
/// summary block bounded by `max_brief_tokens` (source target 1500-2500).
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct SessionToolsConfig {
    pub default_recall_budget_tokens: u32,
    pub default_timeline_budget_tokens: u32,
    pub default_expand_budget_tokens: u32,
    pub default_brief_budget_tokens: u32,
    pub default_project_brief_budget_tokens: u32,
    pub harness_mcp_output_cap: u32,
    pub max_brief_tokens: u32,
    pub max_snippet_chars: u32,
    pub max_expand_snippet_chars: u32,
    pub auto_project_fallback_min_hits: u32,
    pub summary_window_messages: u32,
    pub recall_candidate_limit: u32,
    pub timeline_max_items: u32,
    pub expand_max_before_after: u32,
}

impl Default for SessionToolsConfig {
    fn default() -> Self {
        SessionToolsConfig {
            default_recall_budget_tokens: 6000,
            default_timeline_budget_tokens: 4000,
            default_expand_budget_tokens: 4000,
            default_brief_budget_tokens: 1500,
            default_project_brief_budget_tokens: 2000,
            harness_mcp_output_cap: 25_000,
            max_brief_tokens: 2000,
            max_snippet_chars: 500,
            max_expand_snippet_chars: 1200,
            auto_project_fallback_min_hits: 3,
            summary_window_messages: 40,
            recall_candidate_limit: 200,
            timeline_max_items: 100,
            expand_max_before_after: 20,
        }
    }
}

impl SessionToolsConfig {
    /// Effective token budget: requested (>0 validated by callers) clamped to
    /// the harness MCP output cap.
    pub fn effective_budget(&self, requested: u32) -> u32 {
        requested.min(self.harness_mcp_output_cap.max(1))
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct NormalizationConfig {
    /// Maximum characters kept for a generic file/tool dump in `normalized_body`.
    pub dump_budget_chars: usize,
    /// Maximum characters kept for a test log (errors + tail) in `normalized_body`.
    pub test_log_budget_chars: usize,
    /// Maximum characters kept for `tool_use` arguments summary.
    pub tool_args_budget_chars: usize,
    /// Minimum output length eligible for repeated-output dedup.
    pub repeated_min_chars: usize,
}

impl Default for NormalizationConfig {
    fn default() -> Self {
        NormalizationConfig {
            dump_budget_chars: 4096,
            test_log_budget_chars: 3000,
            tool_args_budget_chars: 500,
            repeated_min_chars: 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub file: String,
    pub level: String,
    pub rotate_mb: u64,
    pub keep_files: usize,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        LoggingConfig {
            file: "logs/app.log".to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        }
    }
}

/// Lookup function used to resolve `*_env` secret names. Production code
/// passes [`env_lookup`]; tests pass a closure over a fixed map.
pub type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Resolve a secret from the process environment (production lookup).
pub fn env_lookup(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Validate a plain endpoint URL: http/https, non-empty host, no whitespace,
/// no userinfo/credentials, no query or fragment (so secrets and signed URLs
/// cannot be hidden in a config URL and later echoed in transport errors).
pub fn validate_plain_http_url(url: &str) -> Result<(), &'static str> {
    let trimmed = url.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return Err("empty or contains whitespace");
    }
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or("must start with http:// or https://")?;
    if rest.contains('?') || rest.contains('#') {
        return Err("query and fragment are not allowed");
    }
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err("missing host");
    }
    if authority.contains('@') {
        return Err("credentials in URL are not allowed; use *_env secrets");
    }
    if authority.starts_with(':') || authority.ends_with(':') {
        return Err("missing host");
    }
    Ok(())
}

/// Resolve the value of the environment variable named `env_name`.
pub fn resolve_secret(env_name: &str, lookup: EnvLookup<'_>) -> Option<String> {
    lookup(env_name)
}

impl AppConfig {
    fn parse_yaml(text: &str) -> Result<AppConfig, ConfigError> {
        serde_yaml::from_str(text).map_err(|e| ConfigError::Parse(e.to_string()))
    }

    /// Parse YAML text and validate it. A missing/invalid document is an
    /// error, never a panic.
    pub fn load_from_str(text: &str) -> Result<AppConfig, ConfigError> {
        let config = AppConfig::parse_yaml(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Read a config file from disk, parse YAML and validate it.
    pub fn load_from_path(path: &Path) -> Result<AppConfig, ConfigError> {
        let config = AppConfig::read_from_path_unvalidated(path)?;
        config.validate()?;
        Ok(config)
    }

    /// Read and parse YAML from disk without validating it yet; the caller
    /// must run validation (used by `serve` so bootstrap owns validation
    /// and reports config errors from one place).
    pub(crate) fn read_from_path_unvalidated(path: &Path) -> Result<AppConfig, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        AppConfig::parse_yaml(&text)
    }

    /// Validate and return the parsed pieces needed at startup. Preserves
    /// the validation order: driver, non-zero ports, duplicate ports, bind.
    pub(crate) fn validate_and_parse(&self) -> Result<(DbDriver, IpAddr), ConfigError> {
        let driver = self.db_driver()?;

        let ports = [
            ("server.appservice_port", self.server.appservice_port),
            ("server.api_port", self.server.api_port),
            ("server.mcp_port", self.server.mcp_port),
        ];
        for (field, port) in ports {
            if port == 0 {
                return Err(ConfigError::ZeroPort(field));
            }
        }
        for i in 0..ports.len() {
            for j in (i + 1)..ports.len() {
                if ports[i].1 == ports[j].1 {
                    return Err(ConfigError::DuplicatePort {
                        first: ports[i].0,
                        second: ports[j].0,
                        port: ports[i].1,
                    });
                }
            }
        }

        let bind = self
            .server
            .bind
            .parse::<IpAddr>()
            .map_err(|_| ConfigError::InvalidBind(self.server.bind.clone()))?;
        if !bind.is_loopback() {
            let has_bearer_env = self
                .server
                .mcp_bearer_env
                .as_deref()
                .is_some_and(|name| !name.trim().is_empty());
            if !has_bearer_env {
                return Err(ConfigError::UnsafeBind(
                    "non-loopback server.bind requires server.mcp_bearer_env (HTTP API/MCP bearer is mandatory)"
                        .to_string(),
                ));
            }
        }
        self.validate_ai()?;
        self.validate_kv()?;
        self.validate_vectorizer()?;
        self.validate_graph()?;
        self.validate_tailer()?;
        self.validate_session_tools()?;
        Ok((driver, bind))
    }

    /// Validate the `kv` section (task 23).
    fn validate_kv(&self) -> Result<(), ConfigError> {
        let backend = self.kv.backend.trim();
        if !matches!(backend, "redb") {
            return Err(ConfigError::InvalidKv(format!(
                "kv.backend \"{}\" is not one of redb",
                self.kv.backend
            )));
        }
        if self.kv.path.trim().is_empty() {
            return Err(ConfigError::InvalidKv(
                "kv.path must not be empty".to_string(),
            ));
        }
        Ok(())
    }

    /// Validate the `vectorizer` section (task 23).
    fn validate_vectorizer(&self) -> Result<(), ConfigError> {
        let backend = self.vectorizer.backend.trim();
        if !matches!(backend, "auto" | "sqlite-vec" | "pgvector" | "qdrant") {
            return Err(ConfigError::InvalidVectorizer(format!(
                "vectorizer.backend \"{}\" is not one of auto|sqlite-vec|pgvector|qdrant",
                self.vectorizer.backend
            )));
        }
        if self.vectorizer.embedding_model.trim().is_empty() {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.embedding_model must not be empty".to_string(),
            ));
        }
        if self.vectorizer.request_timeout_s == 0 {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.request_timeout_s must be greater than zero".to_string(),
            ));
        }
        if self.vectorizer.batch_size == 0 {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.batch_size must be greater than zero".to_string(),
            ));
        }
        if self.vectorizer.poll_interval_ms == 0 {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.poll_interval_ms must be greater than zero".to_string(),
            ));
        }
        if self.vectorizer.qdrant_collection.trim().is_empty() {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.qdrant_collection must not be empty".to_string(),
            ));
        }
        if self.vectorizer.max_text_chars == 0 {
            return Err(ConfigError::InvalidVectorizer(
                "vectorizer.max_text_chars must be greater than zero".to_string(),
            ));
        }
        if backend == "qdrant" {
            let url = self.vectorizer.qdrant_url.as_deref().map(str::trim);
            match url {
                Some(url) => validate_plain_http_url(url).map_err(|reason| {
                    ConfigError::InvalidVectorizer(format!(
                        "vectorizer.qdrant_url must be an http:// or https:// URL when backend=qdrant ({reason})"
                    ))
                })?,
                None => {
                    return Err(ConfigError::InvalidVectorizer(
                        "vectorizer.qdrant_url must be an http:// or https:// URL when backend=qdrant"
                            .to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Validate the `graph` section (task 24). `ladybug`/`neo4j` are not
    /// implemented in v1 (spike decision: SQL relations are sufficient), so
    /// only `sql` is accepted; unsupported values fail fast at startup.
    fn validate_graph(&self) -> Result<(), ConfigError> {
        let backend = self.graph.backend.trim();
        if !matches!(backend, "sql") {
            return Err(ConfigError::InvalidGraph(format!(
                "graph.backend \"{}\" is not one of sql (external graph backends are not wired in v1)",
                self.graph.backend
            )));
        }
        if self.graph.max_depth == 0 {
            return Err(ConfigError::InvalidGraph(
                "graph.max_depth must be greater than zero".to_string(),
            ));
        }
        if self.graph.max_width == 0 {
            return Err(ConfigError::InvalidGraph(
                "graph.max_width must be greater than zero".to_string(),
            ));
        }
        if self.graph.max_nodes == 0 {
            return Err(ConfigError::InvalidGraph(
                "graph.max_nodes must be greater than zero".to_string(),
            ));
        }
        if self.graph.max_edges == 0 {
            return Err(ConfigError::InvalidGraph(
                "graph.max_edges must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }

    /// Validate the `ai` section: endpoint URL, model name, non-zero timeout.
    /// JSON mode validity is enforced by serde (`JsonMode`) and by
    /// [`JsonMode::parse`] when reading plugin/preprocessor overrides.
    fn validate_ai(&self) -> Result<(), ConfigError> {
        let base_url = self.ai.base_url.trim();
        if base_url.is_empty() {
            return Err(ConfigError::InvalidAi(
                "ai.base_url must not be empty".to_string(),
            ));
        }
        validate_plain_http_url(base_url).map_err(|reason| {
            // Do not echo the configured URL verbatim: it may contain embedded
            // credentials/query that triggered this validation error.
            ConfigError::InvalidAi(format!(
                "ai.base_url must be an http:// or https:// URL ({reason})"
            ))
        })?;
        if self.ai.model.trim().is_empty() {
            return Err(ConfigError::InvalidAi(
                "ai.model must not be empty".to_string(),
            ));
        }
        if self.ai.request_timeout_s == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.request_timeout_s must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.workers == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.workers must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.sqlite_workers == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.sqlite_workers must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.max_attempts == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.max_attempts must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.claim_timeout_s == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.claim_timeout_s must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.claim_timeout_s <= self.ai.request_timeout_s {
            return Err(ConfigError::InvalidAi(
                "ai.queue.claim_timeout_s must be greater than ai.request_timeout_s".to_string(),
            ));
        }
        if self.ai.queue.poll_interval_ms == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.poll_interval_ms must be greater than zero".to_string(),
            ));
        }
        if self.ai.queue.batch.max_messages == 0 {
            return Err(ConfigError::InvalidAi(
                "ai.queue.batch.max_messages must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }

    fn validate_tailer(&self) -> Result<(), ConfigError> {
        let tailer = &self.tailer;
        if tailer.poll_interval_ms == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.poll_interval_ms must be greater than zero".to_string(),
            ));
        }
        if tailer.max_line_bytes == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.max_line_bytes must be greater than zero".to_string(),
            ));
        }
        let norm = &tailer.normalization;
        if norm.dump_budget_chars == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.normalization.dump_budget_chars must be greater than zero".to_string(),
            ));
        }
        if norm.test_log_budget_chars == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.normalization.test_log_budget_chars must be greater than zero".to_string(),
            ));
        }
        if norm.tool_args_budget_chars == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.normalization.tool_args_budget_chars must be greater than zero".to_string(),
            ));
        }
        if norm.repeated_min_chars == 0 {
            return Err(ConfigError::InvalidTailer(
                "tailer.normalization.repeated_min_chars must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }

    fn validate_session_tools(&self) -> Result<(), ConfigError> {
        let cfg = &self.session_tools;
        let fields = [
            (
                "session_tools.default_recall_budget_tokens",
                cfg.default_recall_budget_tokens,
            ),
            (
                "session_tools.default_timeline_budget_tokens",
                cfg.default_timeline_budget_tokens,
            ),
            (
                "session_tools.default_expand_budget_tokens",
                cfg.default_expand_budget_tokens,
            ),
            (
                "session_tools.default_brief_budget_tokens",
                cfg.default_brief_budget_tokens,
            ),
            (
                "session_tools.default_project_brief_budget_tokens",
                cfg.default_project_brief_budget_tokens,
            ),
            (
                "session_tools.harness_mcp_output_cap",
                cfg.harness_mcp_output_cap,
            ),
            ("session_tools.max_brief_tokens", cfg.max_brief_tokens),
            ("session_tools.max_snippet_chars", cfg.max_snippet_chars),
            (
                "session_tools.max_expand_snippet_chars",
                cfg.max_expand_snippet_chars,
            ),
            (
                "session_tools.auto_project_fallback_min_hits",
                cfg.auto_project_fallback_min_hits,
            ),
            (
                "session_tools.summary_window_messages",
                cfg.summary_window_messages,
            ),
            (
                "session_tools.recall_candidate_limit",
                cfg.recall_candidate_limit,
            ),
            ("session_tools.timeline_max_items", cfg.timeline_max_items),
            (
                "session_tools.expand_max_before_after",
                cfg.expand_max_before_after,
            ),
        ];
        for (name, value) in fields {
            if value == 0 {
                return Err(ConfigError::InvalidSessionTools(format!(
                    "{name} must be greater than zero"
                )));
            }
        }
        for (name, value) in fields {
            if value > 100_000_000 {
                return Err(ConfigError::InvalidSessionTools(format!(
                    "{name} exceeds 100000000"
                )));
            }
        }
        if !(2..=500).contains(&cfg.summary_window_messages) {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.summary_window_messages must be in 2..=500".to_string(),
            ));
        }
        if cfg.max_snippet_chars > 10_000 {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.max_snippet_chars must be <= 10000".to_string(),
            ));
        }
        if cfg.max_expand_snippet_chars > 50_000 {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.max_expand_snippet_chars must be <= 50000".to_string(),
            ));
        }
        if cfg.expand_max_before_after > 1_000 {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.expand_max_before_after must be <= 1000".to_string(),
            ));
        }
        if cfg.auto_project_fallback_min_hits > 1_000 {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.auto_project_fallback_min_hits must be <= 1000".to_string(),
            ));
        }
        if cfg.default_recall_budget_tokens > cfg.harness_mcp_output_cap {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.default_recall_budget_tokens must not exceed harness_mcp_output_cap"
                    .to_string(),
            ));
        }
        if cfg.default_timeline_budget_tokens > cfg.harness_mcp_output_cap {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.default_timeline_budget_tokens must not exceed harness_mcp_output_cap"
                    .to_string(),
            ));
        }
        if cfg.default_expand_budget_tokens > cfg.harness_mcp_output_cap {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.default_expand_budget_tokens must not exceed harness_mcp_output_cap"
                    .to_string(),
            ));
        }
        if cfg.default_project_brief_budget_tokens > cfg.harness_mcp_output_cap {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.default_project_brief_budget_tokens must not exceed harness_mcp_output_cap"
                    .to_string(),
            ));
        }
        if cfg.max_brief_tokens > cfg.harness_mcp_output_cap {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.max_brief_tokens must not exceed harness_mcp_output_cap".to_string(),
            ));
        }
        if cfg.default_brief_budget_tokens > cfg.max_brief_tokens {
            return Err(ConfigError::InvalidSessionTools(
                "session_tools.default_brief_budget_tokens must not exceed max_brief_tokens"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Startup validation (spec §17):
    /// - `db.driver` ∈ sqlite|postgres|mysql
    /// - all ports non-zero and pairwise distinct
    /// - `server.bind` parses as an IP address
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_and_parse().map(|_| ())
    }

    /// Parsed `db.driver` value.
    pub fn db_driver(&self) -> Result<DbDriver, ConfigError> {
        match self.db.driver.as_str() {
            "sqlite" => Ok(DbDriver::Sqlite),
            "postgres" => Ok(DbDriver::Postgres),
            "mysql" => Ok(DbDriver::Mysql),
            other => Err(ConfigError::InvalidDriver(other.to_string())),
        }
    }

    /// Parsed `server.bind` value (after [`AppConfig::validate`] this is
    /// guaranteed to succeed for configs loaded from disk).
    pub fn bind_ip(&self) -> Result<IpAddr, ConfigError> {
        self.server
            .bind
            .parse::<IpAddr>()
            .map_err(|_| ConfigError::InvalidBind(self.server.bind.clone()))
    }

    /// Database URL for postgres/mysql drivers, resolved from the env var
    /// named by `db.postgres.url_env`/`db.mysql.url_env` (`PG_URL`/`MY_URL`
    /// by default). SQLite needs no URL and always yields `Ok(None)`; a
    /// missing variable for a URL-based driver is a [`ConfigError::MissingEnv`]
    /// error naming the variable.
    pub fn db_url(&self, lookup: EnvLookup<'_>) -> Result<Option<String>, ConfigError> {
        let url_env = match self.db_driver()? {
            DbDriver::Sqlite => return Ok(None),
            DbDriver::Postgres => self
                .db
                .postgres
                .as_ref()
                .map(|c| c.url_env.clone())
                .unwrap_or_else(default_pg_url),
            DbDriver::Mysql => self
                .db
                .mysql
                .as_ref()
                .map(|c| c.url_env.clone())
                .unwrap_or_else(default_my_url),
        };
        match resolve_secret(&url_env, lookup) {
            Some(value) => Ok(Some(value)),
            None => Err(ConfigError::MissingEnv(url_env)),
        }
    }

    /// AI endpoint API key, resolved via `ai.api_key_env`. `None` when the
    /// field is unset or the variable is not present.
    pub fn ai_api_key(&self, lookup: EnvLookup<'_>) -> Option<String> {
        self.ai
            .api_key_env
            .as_deref()
            .and_then(|name| resolve_secret(name, lookup))
    }

    /// MCP/API bearer token, resolved via `server.mcp_bearer_env`. `None` when
    /// the field is unset, the variable is missing, or its value is blank;
    /// surrounding whitespace is trimmed once here so the HTTP header token
    /// and the configured secret compare consistently.
    pub fn mcp_bearer(&self, lookup: EnvLookup<'_>) -> Option<String> {
        self.server
            .mcp_bearer_env
            .as_deref()
            .and_then(|name| resolve_secret(name, lookup))
            .map(|token| token.trim().to_string())
            .filter(|token| !token.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn test_dir(tag: &str) -> std::path::PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "se-memory-config-test-{tag}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn lookup_from(map: HashMap<&'static str, &'static str>) -> impl Fn(&str) -> Option<String> {
        move |name: &str| map.get(name).map(|v| v.to_string())
    }

    #[test]
    fn empty_yaml_yields_spec_defaults() {
        let cfg = AppConfig::load_from_str("{}").expect("empty doc must load");
        assert_eq!(cfg.server.bind, "127.0.0.1");
        assert_eq!(cfg.server.server_name, "localhost");
        assert_eq!(cfg.server.appservice_port, 8080);
        assert_eq!(cfg.server.api_port, 8085);
        assert_eq!(cfg.server.mcp_port, 8090);
        assert_eq!(
            cfg.server.mcp_bearer_env.as_deref(),
            Some("CHATSINK_MCP_TOKEN")
        );
        assert_eq!(cfg.db.driver, "sqlite");
        assert_eq!(cfg.db.sqlite.path, "data/chatsink.db");
        assert!(cfg.db.sqlite.wal);
        assert_eq!(cfg.db.sqlite.pool, 3);
        let pg = cfg.db.postgres.as_ref().expect("postgres defaults present");
        assert_eq!(pg.url_env, "PG_URL");
        assert_eq!(pg.pool, 5);
        let my = cfg.db.mysql.as_ref().expect("mysql defaults present");
        assert_eq!(my.url_env, "MY_URL");
        assert_eq!(my.pool, 5);
        assert!(cfg.ai.enabled);
        assert_eq!(cfg.ai.base_url, "http://127.0.0.1:8081/v1");
        assert_eq!(cfg.ai.api_key_env.as_deref(), Some("CHATSINK_AI_KEY"));
        assert_eq!(cfg.ai.model, "qwen4-35b-a3b");
        assert_eq!(cfg.ai.request_timeout_s, 120);
        assert_eq!(cfg.ai.json_mode, JsonMode::Auto);
        assert_eq!(cfg.ai.queue.workers, 2);
        assert_eq!(cfg.ai.queue.rate_limit_rpm, 30);
        assert_eq!(cfg.ai.queue.max_attempts, 3);
        assert!(cfg.ai.cache.enabled);
        assert_eq!(cfg.ai.cache.ttl_days, 30);
        assert!(!cfg.modules.kv);
        assert!(!cfg.modules.vectorizer);
        assert!(!cfg.modules.semantic);
        assert!(!cfg.modules.graph);
        assert_eq!(cfg.modules.graph_backend, None);
        assert!(cfg.modules.media);
        assert!(cfg.modules.mcp);
        assert!(cfg.builtin_plugins.is_empty());
        assert_eq!(cfg.hooks.pre_commit_timeout_ms, 100);
        assert_eq!(cfg.hooks.default_on_error, "rollback");
        assert_eq!(cfg.backfill.cron.as_deref(), Some("0 4 * * *"));
        assert_eq!(cfg.backfill.batch_pause_ms, 500);
        assert_eq!(cfg.logging.file, "logs/app.log");
        assert_eq!(cfg.logging.level, "info");
        assert_eq!(cfg.logging.rotate_mb, 50);
        assert_eq!(cfg.logging.keep_files, 7);
        assert_eq!(cfg.plugins_dir, "plugins");
        assert_eq!(cfg.connectors_dir, "matrix_connectors");
        assert_eq!(cfg.files_dir, "data/files");
    }

    #[test]
    fn full_spec_yaml_overrides_values() {
        let yaml = r#"
server:
  bind: 127.0.0.1
  server_name: matrix.example.org
  appservice_port: 18080
  api_port: 18085
  mcp_port: 18090
  mcp_bearer_env: CHATSINK_MCP_TOKEN
db:
  driver: postgres
  sqlite: {path: data/chatsink.db, wal: true, pool: 3}
  postgres: {url_env: PG_URL, pool: 5}
  mysql: {url_env: MY_URL, pool: 5}
ai:
  enabled: true
  base_url: "http://127.0.0.1:8081/v1"
  api_key_env: CHATSINK_AI_KEY
  model: qwen4-35b-a3b
  queue: {workers: 2, rate_limit_rpm: 30, max_attempts: 3}
  cache: {enabled: true, ttl_days: 30}
modules:
  kv: false
  vectorizer: false
  semantic: false
  graph: false
  media: true
hooks:
  pre_commit_timeout_ms: 100
  default_on_error: rollback
backfill:
  cron: "0 4 * * *"
  batch_pause_ms: 500
logging:
  file: logs/app.log
  level: info
  rotate_mb: 50
  keep_files: 7
plugins_dir: plugins
connectors_dir: matrix_connectors
files_dir: data/files
"#;
        let cfg = AppConfig::load_from_str(yaml).expect("spec yaml must load");
        assert_eq!(cfg.server.server_name, "matrix.example.org");
        assert_eq!(cfg.server.appservice_port, 18080);
        assert_eq!(cfg.server.api_port, 18085);
        assert_eq!(cfg.server.mcp_port, 18090);
        assert_eq!(cfg.db_driver(), Ok(DbDriver::Postgres));
        assert_eq!(cfg.ai.model, "qwen4-35b-a3b");
        assert_eq!(cfg.files_dir, "data/files");
    }

    #[test]
    fn partial_yaml_keeps_other_defaults() {
        let cfg = AppConfig::load_from_str("server: {api_port: 9999}\n").expect("partial loads");
        assert_eq!(cfg.server.api_port, 9999);
        assert_eq!(cfg.server.appservice_port, 8080);
        assert_eq!(cfg.db.driver, "sqlite");
        assert_eq!(cfg.logging.rotate_mb, 50);
    }

    #[test]
    fn broken_yaml_is_parse_error_not_panic() {
        let err = AppConfig::load_from_str("server:\n  bind: [unclosed\n").unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)), "got {err:?}");
        assert!(err.to_string().contains("failed to parse config YAML"));
    }

    #[test]
    fn unknown_driver_is_rejected_with_clear_error() {
        let err = AppConfig::load_from_str("db: {driver: oracle}\n").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidDriver(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("db.driver"), "{msg}");
        assert!(msg.contains("oracle"), "{msg}");
        assert!(msg.contains("sqlite|postgres|mysql"), "{msg}");
    }

    #[test]
    fn zero_port_is_rejected_for_every_port_field() {
        for yaml in [
            "server: {appservice_port: 0}\n",
            "server: {api_port: 0}\n",
            "server: {mcp_port: 0}\n",
        ] {
            let err = AppConfig::load_from_str(yaml).unwrap_err();
            assert!(matches!(err, ConfigError::ZeroPort(_)), "{yaml} -> {err:?}");
        }
    }

    #[test]
    fn duplicate_ports_are_rejected_for_every_pair() {
        for yaml in [
            "server: {appservice_port: 9000, api_port: 9000}\n",
            "server: {appservice_port: 9001, mcp_port: 9001}\n",
            "server: {api_port: 9002, mcp_port: 9002}\n",
            "server: {appservice_port: 9003, api_port: 9003, mcp_port: 9003}\n",
        ] {
            let err = AppConfig::load_from_str(yaml).unwrap_err();
            assert!(
                matches!(err, ConfigError::DuplicatePort { .. }),
                "{yaml} -> {err:?}"
            );
        }
    }

    #[test]
    fn invalid_bind_is_rejected() {
        for bind in ["not-an-ip", "999.0.0.1", "256.256.256.256", "localhost"] {
            let yaml = format!("server: {{bind: \"{bind}\"}}\n");
            let err = AppConfig::load_from_str(&yaml).unwrap_err();
            assert!(
                matches!(err, ConfigError::InvalidBind(_)),
                "{bind} -> {err:?}"
            );
            assert!(err.to_string().contains("server.bind"), "{err}");
        }
    }

    #[test]
    fn ipv6_bind_is_accepted() {
        let cfg = AppConfig::load_from_str("server: {bind: \"::1\"}\n").expect("ipv6 loads");
        assert_eq!(cfg.bind_ip(), Ok("::1".parse::<IpAddr>().unwrap()));
    }

    #[test]
    fn missing_config_file_is_io_error_naming_the_path() {
        let path = test_dir("missing").join("no-such-config.yaml");
        let err = AppConfig::load_from_path(&path).unwrap_err();
        assert!(matches!(err, ConfigError::Io { .. }), "got {err:?}");
        assert!(err.to_string().contains("no-such-config.yaml"), "{err}");
    }

    #[test]
    fn config_file_load_reports_validation_error_from_path() {
        let dir = test_dir("badfrompath");
        let path = dir.join("config.yaml");
        std::fs::write(&path, "db: {driver: oracle}\n").expect("write config");
        let err = AppConfig::load_from_path(&path).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidDriver(_)), "got {err:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn config_file_round_trips_through_disk() {
        let dir = test_dir("roundtrip");
        let path = dir.join("config.yaml");
        std::fs::write(&path, "db: {driver: mysql}\nserver: {mcp_port: 7777}\n")
            .expect("write config");
        let cfg = AppConfig::load_from_path(&path).expect("loads from disk");
        assert_eq!(cfg.db_driver(), Ok(DbDriver::Mysql));
        assert_eq!(cfg.server.mcp_port, 7777);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn resolve_secret_uses_supplied_lookup() {
        let lookup = lookup_from(HashMap::from([("PG_URL", "postgres://db/x")]));
        assert_eq!(
            resolve_secret("PG_URL", &lookup),
            Some("postgres://db/x".to_string())
        );
        assert_eq!(resolve_secret("MY_URL", &lookup), None);
    }

    #[test]
    fn sqlite_db_url_needs_no_env() {
        let cfg = AppConfig::default();
        let lookup = lookup_from(HashMap::new());
        assert_eq!(cfg.db_url(&lookup), Ok(None));
        assert_eq!(cfg.db.sqlite.path, "data/chatsink.db");
    }

    #[test]
    fn postgres_db_url_resolves_pg_url() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        let lookup = lookup_from(HashMap::from([("PG_URL", "postgres://localhost/db")]));
        assert_eq!(
            cfg.db_url(&lookup),
            Ok(Some("postgres://localhost/db".to_string()))
        );
    }

    #[test]
    fn postgres_db_url_missing_env_is_named_error() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        let lookup = lookup_from(HashMap::from([("MY_URL", "mysql://x")]));
        let err = cfg.db_url(&lookup).unwrap_err();
        assert_eq!(
            err.to_string(),
            "required environment variable 'PG_URL' is not set"
        );
    }

    #[test]
    fn mysql_db_url_resolves_my_url() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        let lookup = lookup_from(HashMap::from([("MY_URL", "mysql://localhost/db")]));
        assert_eq!(
            cfg.db_url(&lookup),
            Ok(Some("mysql://localhost/db".to_string()))
        );
    }

    #[test]
    fn mysql_db_url_missing_env_is_named_error() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        let lookup = lookup_from(HashMap::new());
        let err = cfg.db_url(&lookup).unwrap_err();
        assert_eq!(
            err.to_string(),
            "required environment variable 'MY_URL' is not set"
        );
    }

    #[test]
    fn custom_url_env_name_is_honored() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        cfg.db.postgres = Some(DbUrlConfig {
            url_env: "CUSTOM_PG".to_string(),
            pool: 9,
        });
        let lookup = lookup_from(HashMap::from([("CUSTOM_PG", "postgres://custom")]));
        assert_eq!(
            cfg.db_url(&lookup),
            Ok(Some("postgres://custom".to_string()))
        );
        let empty = lookup_from(HashMap::new());
        let err = cfg.db_url(&empty).unwrap_err();
        assert!(err.to_string().contains("CUSTOM_PG"), "{err}");
    }

    #[test]
    fn ai_key_and_mcp_bearer_resolve_via_env_names() {
        let cfg = AppConfig::default();
        let lookup = lookup_from(HashMap::from([
            ("CHATSINK_AI_KEY", "sk-test"),
            ("CHATSINK_MCP_TOKEN", "tok-test"),
        ]));
        assert_eq!(cfg.ai_api_key(&lookup), Some("sk-test".to_string()));
        assert_eq!(cfg.mcp_bearer(&lookup), Some("tok-test".to_string()));
    }

    #[test]
    fn ai_key_and_mcp_bearer_are_none_when_unset() {
        let cfg = AppConfig::default();
        let empty = lookup_from(HashMap::new());
        assert_eq!(cfg.ai_api_key(&empty), None);
        assert_eq!(cfg.mcp_bearer(&empty), None);

        let mut bare = AppConfig::default();
        bare.ai.api_key_env = None;
        bare.server.mcp_bearer_env = None;
        let full = lookup_from(HashMap::from([
            ("CHATSINK_AI_KEY", "sk-test"),
            ("CHATSINK_MCP_TOKEN", "tok-test"),
        ]));
        assert_eq!(bare.ai_api_key(&full), None);
        assert_eq!(bare.mcp_bearer(&full), None);
    }

    #[test]
    fn mcp_bearer_trims_whitespace_and_blank_values_are_unset() {
        let cfg = AppConfig::default();
        let lookup = lookup_from(HashMap::from([("CHATSINK_MCP_TOKEN", "  tok-test \n")]));
        assert_eq!(cfg.mcp_bearer(&lookup), Some("tok-test".to_string()));
        let blank = lookup_from(HashMap::from([("CHATSINK_MCP_TOKEN", " \n\t ")]));
        assert_eq!(cfg.mcp_bearer(&blank), None);
    }

    #[test]
    fn validate_rejects_mutated_config() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "cassandra".to_string();
        assert!(matches!(cfg.validate(), Err(ConfigError::InvalidDriver(_))));

        let mut cfg = AppConfig::default();
        cfg.server.api_port = cfg.server.appservice_port;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::DuplicatePort { .. })
        ));

        let mut cfg = AppConfig::default();
        cfg.server.bind = "definitely not an ip".to_string();
        assert!(matches!(cfg.validate(), Err(ConfigError::InvalidBind(_))));
    }

    #[test]
    fn error_display_covers_every_variant() {
        let io = ConfigError::Io {
            path: "missing.yaml".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::NotFound),
        };
        let msg = io.to_string();
        assert!(
            msg.starts_with("failed to read config file 'missing.yaml'"),
            "{msg}"
        );

        assert_eq!(
            ConfigError::Parse("bad yaml at line 3".to_string()).to_string(),
            "failed to parse config YAML: bad yaml at line 3"
        );
        assert_eq!(
            ConfigError::InvalidDriver("oracle".to_string()).to_string(),
            "invalid config: db.driver \"oracle\" is not one of sqlite|postgres|mysql"
        );
        assert_eq!(
            ConfigError::InvalidBind("nope".to_string()).to_string(),
            "invalid config: server.bind \"nope\" is not a valid IP address"
        );
        assert_eq!(
            ConfigError::ZeroPort("server.api_port").to_string(),
            "invalid config: server.api_port must be non-zero"
        );
        assert_eq!(
            ConfigError::DuplicatePort {
                first: "server.api_port",
                second: "server.mcp_port",
                port: 8090,
            }
            .to_string(),
            "invalid config: server.api_port and server.mcp_port must differ (both are 8090)"
        );
        assert_eq!(
            ConfigError::MissingEnv("PG_URL".to_string()).to_string(),
            "required environment variable 'PG_URL' is not set"
        );
        assert_eq!(
            ConfigError::InvalidLogLevel("loud".to_string()).to_string(),
            "invalid config: logging.level \"loud\" is not a valid log level"
        );
        assert_eq!(
            ConfigError::InvalidAi("ai.model must not be empty".to_string()).to_string(),
            "invalid config: ai.model must not be empty"
        );
    }

    #[test]
    fn error_equality_matches_same_variant_and_payload_only() {
        let io_a = ConfigError::Io {
            path: "a.yaml".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::NotFound),
        };
        let io_b = ConfigError::Io {
            path: "a.yaml".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::NotFound),
        };
        assert_eq!(io_a, io_b);

        let io_other_path = ConfigError::Io {
            path: "b.yaml".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::NotFound),
        };
        assert_ne!(io_a, io_other_path);

        let io_other_kind = ConfigError::Io {
            path: "a.yaml".to_string(),
            source: std::io::Error::from(std::io::ErrorKind::PermissionDenied),
        };
        assert_ne!(io_a, io_other_kind);

        assert_eq!(
            ConfigError::Parse("x".to_string()),
            ConfigError::Parse("x".to_string())
        );
        assert_ne!(
            ConfigError::Parse("x".to_string()),
            ConfigError::Parse("y".to_string())
        );
        assert_eq!(
            ConfigError::InvalidDriver("oracle".to_string()),
            ConfigError::InvalidDriver("oracle".to_string())
        );
        assert_ne!(
            ConfigError::InvalidDriver("oracle".to_string()),
            ConfigError::InvalidDriver("db2".to_string())
        );
        assert_eq!(
            ConfigError::InvalidBind("nope".to_string()),
            ConfigError::InvalidBind("nope".to_string())
        );
        assert_ne!(
            ConfigError::InvalidBind("nope".to_string()),
            ConfigError::InvalidBind("nah".to_string())
        );
        assert_eq!(
            ConfigError::ZeroPort("server.api_port"),
            ConfigError::ZeroPort("server.api_port")
        );
        assert_ne!(
            ConfigError::ZeroPort("server.api_port"),
            ConfigError::ZeroPort("server.mcp_port")
        );
        assert_eq!(
            ConfigError::DuplicatePort {
                first: "server.api_port",
                second: "server.mcp_port",
                port: 9000,
            },
            ConfigError::DuplicatePort {
                first: "server.api_port",
                second: "server.mcp_port",
                port: 9000,
            }
        );
        assert_ne!(
            ConfigError::DuplicatePort {
                first: "server.api_port",
                second: "server.mcp_port",
                port: 9000,
            },
            ConfigError::DuplicatePort {
                first: "server.api_port",
                second: "server.mcp_port",
                port: 9001,
            }
        );
        assert_eq!(
            ConfigError::MissingEnv("PG_URL".to_string()),
            ConfigError::MissingEnv("PG_URL".to_string())
        );
        assert_ne!(
            ConfigError::MissingEnv("PG_URL".to_string()),
            ConfigError::MissingEnv("MY_URL".to_string())
        );
        assert_eq!(
            ConfigError::InvalidLogLevel("loud".to_string()),
            ConfigError::InvalidLogLevel("loud".to_string())
        );
        assert_ne!(
            ConfigError::InvalidLogLevel("loud".to_string()),
            ConfigError::InvalidLogLevel("quiet".to_string())
        );
        assert_eq!(
            ConfigError::InvalidAi("x".to_string()),
            ConfigError::InvalidAi("x".to_string())
        );
        assert_ne!(
            ConfigError::InvalidAi("x".to_string()),
            ConfigError::InvalidAi("y".to_string())
        );
        // Cross-variant pairs are never equal.
        assert_ne!(
            ConfigError::InvalidDriver("x".to_string()),
            ConfigError::InvalidBind("x".to_string())
        );
        assert_ne!(
            ConfigError::Parse("x".to_string()),
            ConfigError::MissingEnv("x".to_string())
        );
    }

    #[test]
    fn db_driver_names_cover_all_drivers_and_display_matches() {
        assert_eq!(DbDriver::Sqlite.as_str(), "sqlite");
        assert_eq!(DbDriver::Postgres.as_str(), "postgres");
        assert_eq!(DbDriver::Mysql.as_str(), "mysql");
        assert_eq!(DbDriver::Sqlite.to_string(), "sqlite");
        assert_eq!(DbDriver::Postgres.to_string(), "postgres");
        assert_eq!(DbDriver::Mysql.to_string(), "mysql");
        for (name, expected) in [
            ("sqlite", DbDriver::Sqlite),
            ("postgres", DbDriver::Postgres),
            ("mysql", DbDriver::Mysql),
        ] {
            let mut cfg = AppConfig::default();
            cfg.db.driver = name.to_string();
            assert_eq!(cfg.db_driver(), Ok(expected));
        }
    }

    #[test]
    fn driver_names_are_case_sensitive_and_empty_rejected() {
        for bad in [
            "SQLite", "POSTGRES", "MySql", "", " sqlite", "sqlite ", "42",
        ] {
            let mut cfg = AppConfig::default();
            cfg.db.driver = bad.to_string();
            assert!(
                matches!(cfg.db_driver(), Err(ConfigError::InvalidDriver(_))),
                "driver {bad:?} must be rejected"
            );
            assert!(matches!(cfg.validate(), Err(ConfigError::InvalidDriver(_))));
        }
    }

    #[test]
    fn wrong_yaml_types_are_parse_errors_not_panics() {
        for yaml in [
            "server: {api_port: not-a-number}\n",
            "modules: {kv: maybe}\n",
            "db: 42\n",
            "db: {postgres: [1, 2]}\n",
            "- just\n- a\n- list\n",
        ] {
            let err = AppConfig::load_from_str(yaml).unwrap_err();
            assert!(matches!(err, ConfigError::Parse(_)), "{yaml} -> {err:?}");
        }
    }

    #[test]
    fn unknown_yaml_keys_are_ignored() {
        let cfg = AppConfig::load_from_str("future_section: {x: 1}\nserver: {api_port: 9100}\n")
            .expect("unknown keys ignored");
        assert_eq!(cfg.server.api_port, 9100);
    }

    #[test]
    fn db_url_falls_back_to_fixed_env_names_when_section_absent() {
        // postgres section explicitly null -> fixed name PG_URL (audit C1).
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        cfg.db.postgres = None;
        let lookup = lookup_from(HashMap::from([("PG_URL", "postgres://fallback")]));
        assert_eq!(
            cfg.db_url(&lookup),
            Ok(Some("postgres://fallback".to_string()))
        );
        let empty = lookup_from(HashMap::new());
        let err = cfg.db_url(&empty).unwrap_err();
        assert_eq!(
            err.to_string(),
            "required environment variable 'PG_URL' is not set"
        );

        // mysql likewise -> MY_URL.
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        cfg.db.mysql = None;
        let lookup = lookup_from(HashMap::from([("MY_URL", "mysql://fallback")]));
        assert_eq!(
            cfg.db_url(&lookup),
            Ok(Some("mysql://fallback".to_string()))
        );
        let err = cfg.db_url(&empty).unwrap_err();
        assert_eq!(
            err.to_string(),
            "required environment variable 'MY_URL' is not set"
        );
    }

    #[test]
    fn db_url_propagates_invalid_driver() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "oracle".to_string();
        let lookup = lookup_from(HashMap::new());
        let err = cfg.db_url(&lookup).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidDriver(_)), "got {err:?}");
    }

    #[test]
    fn bind_ip_reports_invalid_bind_for_mutated_config() {
        let mut cfg = AppConfig::default();
        cfg.server.bind = "definitely not an ip".to_string();
        let err = cfg.bind_ip().unwrap_err();
        assert!(matches!(err, ConfigError::InvalidBind(_)), "got {err:?}");
        assert_eq!(
            err.to_string(),
            "invalid config: server.bind \"definitely not an ip\" is not a valid IP address"
        );
    }

    #[test]
    fn graph_backend_parses_from_yaml() {
        let cfg = AppConfig::load_from_str("modules: {graph: true, graph_backend: sql}\n")
            .expect("graph yaml loads");
        assert!(cfg.modules.graph);
        assert_eq!(cfg.modules.graph_backend.as_deref(), Some("sql"));
    }

    #[test]
    fn invalid_log_level_is_deferred_to_logging_init() {
        // validate() does not check logging.level; init_logging owns that
        // check (see logging::init_logging). Loading must succeed here.
        let cfg = AppConfig::load_from_str("logging: {level: loud}\n").expect("loads");
        assert_eq!(cfg.logging.level, "loud");
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn partial_mysql_section_keeps_my_url_default() {
        let cfg = AppConfig::load_from_str("db: {driver: mysql, mysql: {pool: 7}}\n")
            .expect("partial mysql section loads");
        let my = cfg.db.mysql.as_ref().expect("mysql section present");
        assert_eq!(my.url_env, "MY_URL");
        assert_eq!(my.pool, 7);
        // The postgres section still has its own defaults.
        let pg = cfg.db.postgres.as_ref().expect("postgres defaults present");
        assert_eq!(pg.url_env, "PG_URL");
        assert_eq!(pg.pool, 5);
        let lookup = lookup_from(HashMap::from([("MY_URL", "mysql://partial")]));
        assert_eq!(cfg.db_url(&lookup), Ok(Some("mysql://partial".to_string())));
    }

    #[test]
    fn partial_postgres_section_keeps_pg_url_default() {
        let cfg =
            AppConfig::load_from_str("db: {driver: postgres, postgres: {url_env: CUSTOM_PG}}\n")
                .expect("partial postgres section loads");
        let pg = cfg.db.postgres.as_ref().expect("postgres section present");
        assert_eq!(pg.url_env, "CUSTOM_PG");
        assert_eq!(pg.pool, 5);
        let my = cfg.db.mysql.as_ref().expect("mysql defaults present");
        assert_eq!(my.url_env, "MY_URL");
        assert_eq!(my.pool, 5);

        let cfg = AppConfig::load_from_str("db: {driver: postgres, postgres: {pool: 9}}\n")
            .expect("partial postgres section loads");
        let pg = cfg.db.postgres.as_ref().expect("postgres section present");
        assert_eq!(pg.url_env, "PG_URL");
        assert_eq!(pg.pool, 9);
    }

    #[test]
    fn partial_sections_keep_distinct_defaults_in_both_directions() {
        let cfg = AppConfig::load_from_str("db: {mysql: {url_env: CUSTOM_MY}}\n")
            .expect("partial mysql section loads");
        let my = cfg.db.mysql.as_ref().expect("mysql section present");
        assert_eq!(my.url_env, "CUSTOM_MY");
        assert_eq!(my.pool, 5);
        let pg = cfg.db.postgres.as_ref().expect("postgres defaults present");
        assert_eq!(pg.url_env, "PG_URL");
        assert_eq!(pg.pool, 5);

        let cfg = AppConfig::load_from_str("db: {postgres: null, mysql: null}\n")
            .expect("explicit null sections load");
        assert_eq!(cfg.db.postgres, None);
        assert_eq!(cfg.db.mysql, None);
    }

    #[test]
    fn env_lookup_reads_process_environment() {
        assert_eq!(env_lookup("SE_MEMORY_TEST_DEFINITELY_UNSET_9F3K7"), None);
        let path = env_lookup("PATH").expect("PATH is set in any test environment");
        assert!(!path.is_empty());
    }
    #[test]
    fn ai_request_timeout_and_json_mode_parse_and_serialize() {
        let cfg = AppConfig::load_from_str(
            "ai: {request_timeout_s: 45, json_mode: json_schema, base_url: 'https://ai.example/v1'}\n",
        )
        .expect("ai yaml loads");
        assert_eq!(cfg.ai.request_timeout_s, 45);
        assert_eq!(cfg.ai.json_mode, JsonMode::JsonSchema);
        assert_eq!(cfg.ai.json_mode.as_str(), "json_schema");
        assert_eq!(
            "json_schema".parse::<JsonMode>().unwrap(),
            JsonMode::JsonSchema
        );
        assert_eq!(JsonMode::JsonObject.to_string(), "json_object");
        assert_eq!(JsonMode::PromptOnly.to_string(), "prompt_only");
        assert_eq!(JsonMode::Auto.to_string(), "auto");
        assert!("bogus".parse::<JsonMode>().is_err());

        let yaml = serde_yaml::to_string(&cfg).expect("config serializes");
        let roundtrip = AppConfig::load_from_str(&yaml).expect("serialized config reloads");
        assert_eq!(roundtrip, cfg);
        let json = serde_json::to_string(&cfg.ai).expect("ai config serializes to json");
        assert!(json.contains("\"json_mode\":\"json_schema\""), "{json}");
        assert!(json.contains("\"request_timeout_s\":45"), "{json}");
    }

    #[test]
    fn ai_config_validation_rejects_bad_endpoint_model_timeout_and_mode() {
        let mut cfg = AppConfig::default();
        cfg.ai.base_url = String::new();
        assert!(matches!(cfg.validate(), Err(ConfigError::InvalidAi(_))));

        let mut cfg = AppConfig::default();
        cfg.ai.base_url = "ftp://example/v1".to_string();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, ConfigError::InvalidAi(_)), "{err:?}");
        assert!(err.to_string().contains("ai.base_url"), "{err}");

        let mut cfg = AppConfig::default();
        cfg.ai.base_url = "http://".to_string();
        assert!(matches!(cfg.validate(), Err(ConfigError::InvalidAi(_))));

        let mut cfg = AppConfig::default();
        cfg.ai.model = "   ".to_string();
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("ai.model"), "{err}");

        let mut cfg = AppConfig::default();
        cfg.ai.request_timeout_s = 0;
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("ai.request_timeout_s"), "{err}");

        let mut cfg = AppConfig::default();
        cfg.ai.queue.claim_timeout_s = cfg.ai.request_timeout_s;
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, ConfigError::InvalidAi(_)), "{err:?}");
        assert!(err.to_string().contains("claim_timeout_s"), "{err}");

        let err = AppConfig::load_from_str("ai: {json_mode: bogus}\n").unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)), "{err:?}");
    }
    #[test]
    fn session_tools_validation_rejects_zero_above_max_and_bad_caps() {
        let mut cfg = AppConfig::default();
        cfg.session_tools.default_recall_budget_tokens = 0;
        let err = cfg.validate().unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidSessionTools(_)),
            "{err:?}"
        );
        assert!(err.to_string().contains("default_recall_budget_tokens"));

        let mut cfg = AppConfig::default();
        cfg.session_tools.summary_window_messages = 1;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidSessionTools(_))
        ));

        let mut cfg = AppConfig::default();
        cfg.session_tools.summary_window_messages = 501;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidSessionTools(_))
        ));

        let mut cfg = AppConfig::default();
        cfg.session_tools.default_timeline_budget_tokens = 100_000_001;
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("exceeds"));

        let mut cfg = AppConfig::default();
        cfg.session_tools.harness_mcp_output_cap = 5_000;
        let err = cfg.validate().unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidSessionTools(_)),
            "{err:?}"
        );
        assert!(err.to_string().contains("harness_mcp_output_cap"));

        let mut cfg = AppConfig::default();
        cfg.session_tools.max_brief_tokens = 1_000;
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("max_brief_tokens"));

        let mut cfg = AppConfig::default();
        cfg.session_tools.max_expand_snippet_chars = 50_001;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidSessionTools(_))
        ));

        let mut cfg = AppConfig::default();
        cfg.session_tools.max_snippet_chars = 10_001;
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::InvalidSessionTools(_))
        ));

        let valid = AppConfig::default();
        assert!(valid.validate().is_ok());
    }
}
