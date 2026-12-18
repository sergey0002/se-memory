//! ChatSink core library (`se-memory-core`).
//!
//! The crate is deliberately named `se_memory_core`, never `core`: a crate
//! named `core` would shadow the standard library's `core`.
//!
//! Modules: [`config`] (§17 YAML config + validation + `*_env` secrets),
//! [`logging`] (single `logs/app.log` with size rotation, `plugin=` field),
//! [`bootstrap`] (startup seam: config -> driver/modules/plugins/HTTP),
//! [`db`] (sqlx enum pool over SQLite/PostgreSQL/MySQL + migration runner),
//! [`cli`] (clap shell around `serve` / stubs).

#[cfg(feature = "ai")]
pub mod ai;
#[cfg(feature = "ai")]
pub mod ai_queue;
pub mod backfill;
pub mod backup;
pub mod bootstrap;
pub mod builtin_plugins;
pub mod cli;
pub mod config;
pub mod db;
#[cfg(feature = "graph")]
pub mod graph;
pub mod hooks;
pub mod importers;
pub mod ingest;
#[cfg(feature = "jira")]
pub mod jira;
pub mod knowledge;
#[cfg(feature = "kv")]
pub mod kv;
pub mod logging;
#[cfg(feature = "mcp")]
pub mod mcp;
#[cfg(feature = "media")]
pub mod media;
pub mod plugin_api;
pub mod plugin_tools;
pub mod plugins;
pub mod projects;
pub mod repo;
pub mod semantic;
pub mod session_mcp;
pub mod session_protocol;
pub mod sessions;
pub mod sink;
pub mod tailer;
pub mod tokens;
pub mod tool_noise;
pub mod transcript;
#[cfg(feature = "vectorizer-base")]
pub mod vectorizer;

#[cfg(feature = "ai")]
pub use ai::{
    AiClient, AiError, AiOverrides, AiRequest, AiResponse, PromptContext, ResolvedAiSettings,
    load_preprocessor_prompt, parse_model_content, prepare_request, render_prompt,
    resolve_ai_settings, strip_json_fences,
};
#[cfg(feature = "ai")]
pub use ai_queue::{AiQueue, AiQueueError, EnqueueOutcome, TaskRow, WorkerHandle};
pub use backfill::{
    BackfillOrchestrator, BackfillRequest, ConnectorDriver, DriverMode, api_router,
};
pub use backup::{
    BackupError, BackupManifest, backup_cas, backup_sqlite, restore_cas, restore_sqlite,
    run_backup, run_restore,
};
pub use bootstrap::{BootstrapInfo, bootstrap};
pub use cli::run_cli;
pub use config::{AppConfig, DbDriver, JsonMode};
pub use db::{DbPool, Dialect};
pub use hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler, OnError};
pub use importers::{
    IMPORT_PROVENANCE, ImportError, ImportKind, ImportOptions, ImportReport,
    ImporterBackfillDriver, import_chat_id, import_participant_id, import_path,
    load_configured_importers,
};
pub use ingest::{HookDispatcher, Ingestor, NoopHookDispatcher, NormalizedEvent};
pub use repo::{
    Hit, MessageFilters, Repository, SearchFilters, SearchMatch, SearchOutcome, SearchProvider,
};

#[cfg(feature = "graph")]
pub use graph::{
    Edge, EdgeRecord, GraphError, GraphNode, GraphPath, GraphQuery, GraphStore, SqlGraphStore,
    TraverseDirection, store_from_config,
};
pub use semantic::{
    FusedHit, SemanticError, SemanticRetriever, SemanticSearchRequest, SemanticVectorFilter,
    SemanticVectorHit, normalize_query, normalize_query_text, normalize_text, rrf_fuse,
    semantic_search,
};
pub use session_mcp::{
    SessionMcpError, project_brief, project_recall, project_recall_with_retriever, rebuild_brief,
    rebuild_summary_nodes, session_brief, session_expand, session_note, session_recall,
    session_recall_with_retriever, session_status, session_timeline,
};
pub use session_protocol::{
    CompactionInput, ProtocolError, create_agent_checkpoint, create_pre_compact_checkpoint,
    list_compactions, post_compact_context_json, rebuild_session_state, record_compaction,
};
pub use tailer::{FileCursor, ScanReport, Tailer, TailerError};
pub use tokens::{HeuristicTokenEstimator, TokenEstimator, salience_for};
pub use tool_noise::{NormalizedBody, normalize_message};
pub use transcript::{
    CompactionRecord, HARNESS_CLAUDE_CODE, HARNESS_CODEX, ParsedItem, TranscriptMessage,
    TranscriptParseError, TranscriptParser, deterministic_event_id,
};

/// Thin process entry point used by the root binary's `main`: collect
/// process arguments (minus argv[0]) and delegate to [`run_cli`].
pub fn run() -> i32 {
    let args: Vec<String> = std::env::args().skip(1).collect();
    run_cli(args)
}

/// Generate a fresh ULID (TEXT primary key convention, NFR-4: no
/// AUTOINCREMENT/SERIAL). Validators filled in by tasks 03+.
pub fn new_ulid() -> String {
    ulid::Ulid::generate().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_ulid_is_26_crockford_chars_and_unique() {
        let a = new_ulid();
        let b = new_ulid();
        assert_eq!(a.len(), 26);
        assert_eq!(b.len(), 26);
        assert_ne!(a, b);
        assert!(a.bytes().all(|b| b.is_ascii_alphanumeric()));
    }
}
