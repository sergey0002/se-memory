//! rmcp server handler and the read-only core tools v1 (task 15).
//!
//! Tool handlers return compact JSON text directly (no duplicate
//! `structuredContent` copy); tool-level validation/database failures are
//! user-visible MCP tool errors rather than panics.

use std::sync::Arc;

use rmcp::handler::server::common::reject_cursor;
use rmcp::handler::server::tool::ToolCallContext;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, InitializeRequestParams,
    InitializeResult, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
    Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer, ServiceExt};
use rmcp::{ServerHandler, tool, tool_router};
use serde_json::Value;

use crate::config::SessionToolsConfig;
use crate::db::DbPool;
use crate::mcp::tools::{
    self, GetChatInfoParams, GetContextParams, GetCoverageParams, GetMessagesParams,
    GetProjectStatsParams, GetThreadParams, ListChatsParams, ListParticipantsParams,
    ListProjectsParams, ListSourcesParams, ProjectBriefParams, ProjectRecallParams,
    SearchMessagesParams, SemanticSearchParams, SessionBriefParams, SessionCheckpointParams,
    SessionExpandParams, SessionNoteParams, SessionRecallParams, SessionResumeParams,
    SessionStatusParams, SessionTimelineParams, ToolError,
};
use crate::plugin_tools::PluginToolRegistry;
use crate::semantic::SemanticRetriever;
use crate::sessions::{SessionError, SessionRegistry, SessionScope, StdioSessionEnv};

const SESSION_WHOAMI_TOOL: &str = "session_whoami";

#[derive(Clone)]
pub struct ChatSinkMcp {
    pool: Arc<DbPool>,
    plugin_tools: PluginToolRegistry,
    stdio_session: Option<StdioSessionEnv>,
    session_tools: SessionToolsConfig,
    ai_summary: Option<crate::session_mcp::SummaryAiContext>,
    semantic_retriever: Option<Arc<dyn SemanticRetriever>>,
}

impl ChatSinkMcp {
    pub fn new(pool: Arc<DbPool>) -> Self {
        Self {
            pool,
            plugin_tools: PluginToolRegistry::new(),
            stdio_session: None,
            session_tools: SessionToolsConfig::default(),
            ai_summary: None,
            semantic_retriever: None,
        }
    }

    /// Attach the shared tool registry populated by the plugin loader.
    pub fn with_registry(pool: Arc<DbPool>, plugin_tools: PluginToolRegistry) -> Self {
        Self {
            pool,
            plugin_tools,
            stdio_session: None,
            session_tools: SessionToolsConfig::default(),
            ai_summary: None,
            semantic_retriever: None,
        }
    }

    /// Attach the shared registry and an optional variant-C stdio session
    /// environment (`CHATSINK_SESSION_ID`/token wrapper).
    pub fn with_registry_and_stdio(
        pool: Arc<DbPool>,
        plugin_tools: PluginToolRegistry,
        stdio_session: Option<StdioSessionEnv>,
    ) -> Self {
        Self {
            pool,
            plugin_tools,
            stdio_session,
            session_tools: SessionToolsConfig::default(),
            ai_summary: None,
            semantic_retriever: None,
        }
    }

    /// Override session tool budgets/defaults/caps from `config.session_tools`.
    pub fn with_session_tools_config(mut self, cfg: SessionToolsConfig) -> Self {
        self.session_tools = cfg;
        self
    }

    /// Attach optional AI summary context (queue + plugins dir) used when
    /// checkpoints/compaction trigger summary_nodes regeneration.
    pub fn with_ai_summary_context(
        mut self,
        ai_summary: Option<crate::session_mcp::SummaryAiContext>,
    ) -> Self {
        self.ai_summary = ai_summary;
        self
    }

    /// Attach the optional purely-query semantic vector retriever (task 24).
    /// When absent `semantic_search`/vector-enabled `session_recall` degrade to
    /// FTS with explicit fallback markers.
    pub fn with_semantic_retriever(
        mut self,
        retriever: Option<Arc<dyn SemanticRetriever>>,
    ) -> Self {
        self.semantic_retriever = retriever;
        self
    }

    fn render(result: Result<Value, ToolError>) -> Result<String, String> {
        match result {
            Ok(value) => serde_json::to_string(&value).map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Serve the MCP server over stdio (used by the `mcp` CLI command and
    /// integration tests). Returns when the client closes the stream.
    pub async fn run_stdio(pool: Arc<DbPool>) -> Result<(), String> {
        Self::run_stdio_with_registry(pool, PluginToolRegistry::new()).await
    }

    /// Serve stdio with declarative plugin tools enabled.
    pub async fn run_stdio_with_registry(
        pool: Arc<DbPool>,
        plugin_tools: PluginToolRegistry,
    ) -> Result<(), String> {
        Self::run_stdio_with_registry_and_stdio(pool, plugin_tools, None).await
    }

    /// Serve stdio with declarative plugin tools and optional variant-C
    /// launcher session environment (`CHATSINK_SESSION_ID` + binding token).
    pub async fn run_stdio_with_registry_and_stdio(
        pool: Arc<DbPool>,
        plugin_tools: PluginToolRegistry,
        stdio_session: Option<StdioSessionEnv>,
    ) -> Result<(), String> {
        let server = Self::with_registry_and_stdio(pool, plugin_tools, stdio_session);
        let service = server
            .serve(rmcp::transport::stdio())
            .await
            .map_err(|error| format!("MCP stdio initialization failed: {error}"))?;
        service
            .waiting()
            .await
            .map_err(|error| format!("MCP stdio server failed: {error}"))?;
        Ok(())
    }

    /// Serve stdio with declarative plugin tools, optional stdio session
    /// environment and explicit session tool budgets.
    pub async fn run_stdio_with_registry_stdio_and_config(
        pool: Arc<DbPool>,
        plugin_tools: PluginToolRegistry,
        stdio_session: Option<StdioSessionEnv>,
        session_tools: SessionToolsConfig,
    ) -> Result<(), String> {
        Self::run_stdio_with_registry_stdio_config_and_semantic(
            pool,
            plugin_tools,
            stdio_session,
            session_tools,
            None,
        )
        .await
    }

    /// Serve stdio with explicit session tool budgets and optional semantic
    /// vector retriever (task 24).
    pub async fn run_stdio_with_registry_stdio_config_and_semantic(
        pool: Arc<DbPool>,
        plugin_tools: PluginToolRegistry,
        stdio_session: Option<StdioSessionEnv>,
        session_tools: SessionToolsConfig,
        semantic_retriever: Option<Arc<dyn SemanticRetriever>>,
    ) -> Result<(), String> {
        let server = Self::with_registry_and_stdio(pool, plugin_tools, stdio_session)
            .with_session_tools_config(session_tools)
            .with_semantic_retriever(semantic_retriever);
        let service = server
            .serve(rmcp::transport::stdio())
            .await
            .map_err(|error| format!("MCP stdio initialization failed: {error}"))?;
        service
            .waiting()
            .await
            .map_err(|error| format!("MCP stdio server failed: {error}"))?;
        Ok(())
    }

    /// Resolve the effective session scope from server-side transport state:
    /// HTTP middleware extension (validated again by binding id) or variant-C
    /// stdio environment (binding token re-authenticated on each call).
    /// Tool arguments are never consulted.
    async fn resolve_scope(
        &self,
        context: &RequestContext<RoleServer>,
    ) -> Result<Option<SessionScope>, SessionError> {
        if let Some(parts) = context.extensions.get::<axum::http::request::Parts>()
            && let Some(scope) = parts.extensions.get::<SessionScope>()
        {
            let refreshed = SessionRegistry::new(&self.pool)
                .verify_binding(&scope.binding_id)
                .await?;
            if refreshed.session_id != scope.session_id {
                return Err(SessionError::SessionMismatch);
            }
            return Ok(Some(refreshed));
        }
        if let Some(stdio) = &self.stdio_session {
            return stdio.resolve(&self.pool).await;
        }
        Ok(None)
    }

    async fn call_session_tool(
        &self,
        name: &str,
        arguments: Option<serde_json::Map<String, Value>>,
        scope: Option<&SessionScope>,
    ) -> Result<Value, String> {
        let cfg = &self.session_tools;
        if name == "project_recall" || name == "project_brief" {
            return match name {
                "project_recall" => {
                    let params = parse_tool_args::<ProjectRecallParams>(arguments)?;
                    let request = crate::session_mcp::RecallRequest {
                        query: params.query,
                        budget_tokens: params.budget_tokens,
                        scope: Some("project".into()),
                        kinds: params.kinds,
                        from_ts: params.from_ts,
                        to_ts: params.to_ts,
                        use_vectors: params.use_vectors,
                    };
                    crate::session_mcp::project_recall_with_retriever(
                        &self.pool,
                        scope,
                        params.project_id.as_deref(),
                        request,
                        cfg,
                        self.semantic_retriever.as_deref(),
                    )
                    .await
                    .map_err(|error| error.to_string())
                }
                _ => {
                    let params = parse_tool_args::<ProjectBriefParams>(arguments)?;
                    crate::session_mcp::project_brief(
                        &self.pool,
                        scope,
                        params.project_id.as_deref(),
                        params.budget_tokens,
                        cfg,
                    )
                    .await
                    .map_err(|error| error.to_string())
                }
            };
        }
        let Some(scope) = scope else {
            return Err(format!(
                "session scope required for {name}: use a session binding token (HTTP /mcp/s/{{token}}, bearer binding token or stdio CHATSINK_SESSION_ID/CHATSINK_SESSION_TOKEN)"
            ));
        };
        let result = match name {
            "session_brief" => {
                let params = parse_tool_args::<SessionBriefParams>(arguments)?;
                crate::session_mcp::session_brief(&self.pool, scope, params.budget_tokens, cfg)
                    .await
            }
            "session_recall" => {
                let params = parse_tool_args::<SessionRecallParams>(arguments)?;
                let request = crate::session_mcp::RecallRequest {
                    query: params.query,
                    budget_tokens: params.budget_tokens,
                    scope: params.scope,
                    kinds: params.kinds,
                    from_ts: params.from_ts,
                    to_ts: params.to_ts,
                    use_vectors: params.use_vectors,
                };
                crate::session_mcp::session_recall_with_retriever(
                    &self.pool,
                    scope,
                    request,
                    cfg,
                    self.semantic_retriever.as_deref(),
                )
                .await
            }
            "session_timeline" => {
                let params = parse_tool_args::<SessionTimelineParams>(arguments)?;
                let request = crate::session_mcp::TimelineRequest {
                    cursor: params.cursor,
                    limit: params.limit,
                    budget_tokens: params.budget_tokens,
                    from_ts: params.from_ts,
                    to_ts: params.to_ts,
                };
                crate::session_mcp::session_timeline(&self.pool, scope, request, cfg).await
            }
            "session_expand" => {
                let params = parse_tool_args::<SessionExpandParams>(arguments)?;
                let request = crate::session_mcp::ExpandRequest {
                    event_id: params.event_id,
                    before: params.before,
                    after: params.after,
                    budget_tokens: params.budget_tokens,
                };
                crate::session_mcp::session_expand(&self.pool, scope, request, cfg).await
            }
            "session_note" => {
                let params = parse_tool_args::<SessionNoteParams>(arguments)?;
                let input = crate::session_mcp::NoteInput {
                    text: params.text,
                    kind: params.kind.unwrap_or_else(|| "decision".to_string()),
                    evidence_event_ids: params.evidence_event_ids,
                    supersedes: params.supersedes,
                    pinned: params.pinned,
                    created_by: params.created_by,
                };
                crate::session_mcp::session_note(&self.pool, scope, input, cfg).await
            }
            "session_checkpoint" => {
                let params = parse_tool_args::<SessionCheckpointParams>(arguments)?;
                let session = SessionRegistry::new(&self.pool)
                    .get_session(&scope.session_id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| format!("session not found: {}", scope.session_id))?;
                let outcome = crate::session_protocol::create_agent_checkpoint_with_context(
                    &self.pool,
                    &session,
                    "manual",
                    params.label.as_deref(),
                    params.state.as_ref(),
                    cfg,
                    self.ai_summary.as_ref(),
                )
                .await
                .map_err(|error| error.to_string())?;
                let brief_version = crate::session_mcp::session_brief(
                    &self.pool,
                    scope,
                    Some(cfg.default_brief_budget_tokens),
                    cfg,
                )
                .await
                .ok()
                .and_then(|value| value.get("version").and_then(Value::as_i64));
                Ok(checkpoint_json(outcome, brief_version))
            }
            "session_resume" => {
                let params = parse_tool_args::<SessionResumeParams>(arguments)?;
                crate::session_mcp::session_resume(
                    &self.pool,
                    scope,
                    params.checkpoint_id.as_deref(),
                    cfg,
                )
                .await
            }
            "session_status" => {
                let _params = parse_tool_args::<SessionStatusParams>(arguments)?;
                crate::session_mcp::session_status(&self.pool, scope, cfg).await
            }
            other => Err(crate::session_mcp::SessionMcpError::invalid(format!(
                "unknown session tool {other}"
            ))),
        };
        result.map_err(|error| error.to_string())
    }
}

fn session_whoami_tool_definition() -> Tool {
    let mut schema = serde_json::Map::new();
    schema.insert("type".into(), Value::String("object".into()));
    schema.insert(
        "properties".into(),
        serde_json::json!({
            "session_id": {
                "type": "string",
                "description": "Ignored hint; the server resolves scope only from the binding token."
            }
        }),
    );
    Tool::new(
        SESSION_WHOAMI_TOOL.to_string(),
        "Return the server-resolved session scope for this MCP binding token; any session_id argument is ignored.".to_string(),
        Arc::new(schema),
    )
    .with_annotations(ToolAnnotations::from_raw(
        Some(SESSION_WHOAMI_TOOL.to_string()),
        Some(true),
        Some(false),
        Some(true),
        Some(false),
    ))
}

fn session_whoami_json(scope: Option<&SessionScope>) -> Value {
    match scope {
        None => serde_json::json!({"bound": false, "scope": null, "binding": null}),
        Some(scope) => serde_json::json!({
            "bound": true,
            "scope": {
                "session_id": &scope.session_id,
                "chat_id": &scope.chat_id,
                "project_id": &scope.project_id,
                "parent_session_id": &scope.parent_session_id,
                "harness": &scope.harness,
                "agent_kind": &scope.agent_kind,
                "status": &scope.status,
            },
            "binding": {
                "binding_id": &scope.binding_id,
                "transport": &scope.transport,
            }
        }),
    }
}

#[tool_router]
impl ChatSinkMcp {
    #[tool(
        name = "list_projects",
        description = "List projects with chat, source and non-deleted message counts; optional status filter.",
        annotations(
            title = "List projects",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_projects(
        &self,
        Parameters(params): Parameters<ListProjectsParams>,
    ) -> Result<String, String> {
        Self::render(tools::list_projects(&self.pool, params).await)
    }

    #[tool(
        name = "list_sources",
        description = "List sources with type, name and compact coverage counters; optional project filter.",
        annotations(
            title = "List sources",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_sources(
        &self,
        Parameters(params): Parameters<ListSourcesParams>,
    ) -> Result<String, String> {
        Self::render(tools::list_sources(&self.pool, params).await)
    }

    #[tool(
        name = "list_chats",
        description = "List chats (id, title, type, last_ts, msg_count) with project/source/type filters, cursor pagination and limit up to 50.",
        annotations(
            title = "List chats",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_chats(
        &self,
        Parameters(params): Parameters<ListChatsParams>,
    ) -> Result<String, String> {
        Self::render(tools::list_chats(&self.pool, params).await)
    }

    #[tool(
        name = "get_messages",
        description = "Read non-deleted messages filtered by chat/project/date/sender with cursor pagination, limit up to 100, optional fields projection and attachment metadata only.",
        annotations(
            title = "Get messages",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_messages(
        &self,
        Parameters(params): Parameters<GetMessagesParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_messages(&self.pool, params).await)
    }

    #[tool(
        name = "search_messages",
        description = "Full-text search across non-deleted messages with +/-120 character snippets, project/chat/date filters and limit up to 50; marks LIKE fallback.",
        annotations(
            title = "Search messages",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn search_messages(
        &self,
        Parameters(params): Parameters<SearchMessagesParams>,
    ) -> Result<String, String> {
        Self::render(tools::search_messages(&self.pool, params).await)
    }

    #[tool(
        name = "get_context",
        description = "Get a chronological window around one message in the same chat: before up to 50, after up to 50 messages.",
        annotations(
            title = "Get message context",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_context(
        &self,
        Parameters(params): Parameters<GetContextParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_context(&self.pool, params).await)
    }

    #[tool(
        name = "get_thread",
        description = "Get the reply/thread chain from root to the anchor plus descendants, with limit up to 100.",
        annotations(
            title = "Get thread",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_thread(
        &self,
        Parameters(params): Parameters<GetThreadParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_thread(&self.pool, params).await)
    }

    #[tool(
        name = "get_coverage",
        description = "Get backfill job statuses, chat checkpoints/cursors and gap placeholders for a source and/or chat.",
        annotations(
            title = "Get coverage",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_coverage(
        &self,
        Parameters(params): Parameters<GetCoverageParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_coverage(&self.pool, params).await)
    }

    #[tool(
        name = "list_participants",
        description = "List participants of a chat with display name, username, bot flag and role; limit up to 100.",
        annotations(
            title = "List chat participants",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_participants(
        &self,
        Parameters(params): Parameters<ListParticipantsParams>,
    ) -> Result<String, String> {
        Self::render(tools::list_participants(&self.pool, params).await)
    }

    #[tool(
        name = "get_chat_info",
        description = "Get compact chat metadata and counters (source, type, topic, msg/participant counts, cursor, projects).",
        annotations(
            title = "Get chat info",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_chat_info(
        &self,
        Parameters(params): Parameters<GetChatInfoParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_chat_info(&self.pool, params).await)
    }

    #[tool(
        name = "get_project_stats",
        description = "Get project contribution stats (participants with additive knowledge facts/decisions/tasks when the knowledge_extractor plugin is installed and enabled, characters, first/last activity, top chats) for an optional inclusive time range; deleted messages are excluded.",
        annotations(
            title = "Get project stats",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_project_stats(
        &self,
        Parameters(params): Parameters<GetProjectStatsParams>,
    ) -> Result<String, String> {
        Self::render(tools::get_project_stats(&self.pool, params).await)
    }

    #[tool(
        name = "semantic_search",
        description = "Hybrid semantic search (FTS BM25 + vector kNN, normalized query, RRF fusion) returning compact ranked hits with score/source/snippet; k clamped to 20; degrades to FTS with mode=fts_fallback when vectors are disabled or unavailable.",
        annotations(
            title = "Semantic search",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn semantic_search(
        &self,
        Parameters(params): Parameters<SemanticSearchParams>,
    ) -> Result<String, String> {
        Self::render(
            tools::semantic_search(&self.pool, params, self.semantic_retriever.as_deref()).await,
        )
    }
}

const SESSION_TOOL_NAMES: &[&str] = &[
    "session_brief",
    "session_recall",
    "session_timeline",
    "session_expand",
    "session_note",
    "session_checkpoint",
    "session_resume",
    "session_status",
    "project_recall",
    "project_brief",
];

fn schema_tool(
    name: &str,
    description: &str,
    properties: Value,
    required: &[&str],
    read_only: bool,
    idempotent: bool,
) -> Tool {
    let mut schema = serde_json::Map::new();
    schema.insert("type".into(), Value::String("object".into()));
    let mut props = properties.as_object().cloned().unwrap_or_default();
    if name.starts_with("session_") && !props.contains_key("session_id") {
        props.insert(
            "session_id".into(),
            serde_json::json!({
                "type": "string",
                "description": "Ignored hint; the server resolves scope only from the binding token."
            }),
        );
    }
    schema.insert("properties".into(), Value::Object(props));
    if !required.is_empty() {
        schema.insert(
            "required".into(),
            Value::Array(
                required
                    .iter()
                    .map(|item| Value::String((*item).into()))
                    .collect(),
            ),
        );
    }
    Tool::new(name.to_string(), description.to_string(), Arc::new(schema)).with_annotations(
        ToolAnnotations::from_raw(
            Some(name.to_string()),
            Some(read_only),
            Some(false),
            Some(idempotent),
            Some(false),
        ),
    )
}

fn session_tool_definitions() -> Vec<Tool> {
    let mut defs = Vec::new();
    defs.push(schema_tool(
        "session_brief",
        "Return the deterministic session brief (task/decisions/constraints/open questions/files/recent events with provenance) and its version; stale flag is true while a post-compaction rebuild is pending.",
        serde_json::json!({
            "budget_tokens": {"type": "integer", "minimum": 1, "description": "Token budget (default 1500, capped 1500-2500 target)."}
        }),
        &[],
        true,
        true,
    ));
    defs.push(schema_tool(
        "session_recall",
        "Budget-aware ranked recall over the bound session archive (default scope=session; scope=session|subtree|project|global|auto). Returns snippets with event_id + expand reference, never full texts/tool dumps.",
        serde_json::json!({
            "query": {"type": "string", "description": "Search query."},
            "budget_tokens": {"type": "integer", "minimum": 1, "description": "Token budget; default 6000, capped at 25000."},
            "scope": {"type": "string", "enum": ["session", "subtree", "project", "global", "auto"]},
            "kinds": {"type": "array", "items": {"type": "string"}},
            "from_ts": {"type": "integer"},
            "to_ts": {"type": "integer"},
            "use_vectors": {"type": "boolean", "description": "Enable hybrid vector participant; falls back to FTS with marker."}
        }),
        &["query"],
        true,
        true,
    ));
    defs.push(schema_tool(
        "session_timeline",
        "Lossless budgeted paging over the bound session feed (chronological, cursor <ts>:<event_id>, snippets + expand).",
        serde_json::json!({
            "cursor": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1},
            "budget_tokens": {"type": "integer", "minimum": 1},
            "from_ts": {"type": "integer"},
            "to_ts": {"type": "integer"}
        }),
        &[],
        true,
        true,
    ));
    defs.push(schema_tool(
        "session_expand",
        "Expand a compact temporal window around one event of the bound session (before/after default 3, clamped 0..20) within a token budget.",
        serde_json::json!({
            "event_id": {"type": "string"},
            "before": {"type": "integer", "minimum": 0, "maximum": 20},
            "after": {"type": "integer", "minimum": 0, "maximum": 20},
            "budget_tokens": {"type": "integer", "minimum": 1}
        }),
        &["event_id"],
        true,
        true,
    ));
    defs.push(schema_tool(
        "session_note",
        "Append-only pinned note in the bound session (decision|constraint|todo|artifact|warning) with provenance; synchronously rebuilds the brief.",
        serde_json::json!({
            "text": {"type": "string"},
            "kind": {"type": "string", "enum": ["decision", "constraint", "todo", "artifact", "warning"]},
            "evidence_event_ids": {"type": "array", "items": {"type": "string"}},
            "supersedes": {"type": "string"},
            "pinned": {"type": "boolean"},
            "created_by": {"type": "string", "enum": ["agent", "hook", "user", "plugin"]}
        }),
        &["text"],
        false,
        false,
    ));
    defs.push(schema_tool(
        "session_checkpoint",
        "Write a session checkpoint (server fills deterministic transcript/table fields and merges agent-supplied state_json: task/plan/active_files/decisions/rejected_hypotheses/pending_actions/artifacts).",
        serde_json::json!({
            "label": {"type": "string"},
            "state": {"type": "object"}
        }),
        &[],
        false,
        false,
    ));
    defs.push(schema_tool(
        "session_resume",
        "Return the latest (or specified) checkpoint of the bound session together with the deterministic session brief; wrappers/hooks should inject after compaction.",
        serde_json::json!({
            "checkpoint_id": {"type": "string"}
        }),
        &[],
        true,
        true,
    ));
    defs.push(schema_tool(
        "session_status",
        "Exact memory coverage status: indexed_messages, last_indexed_event_id, last_compaction, estimated_context_tokens, compact_threshold_tokens, gaps[], brief_version.",
        serde_json::json!({}),
        &[],
        true,
        true,
    ));
    defs.push(schema_tool(
        "project_recall",
        "Explicit project-scope recall (wraps the same recall engine with scope=project) and marks outside_session_scope/scope_extended; session-bound tokens may only query their bound project.",
        serde_json::json!({
            "project_id": {"type": "string"},
            "query": {"type": "string"},
            "budget_tokens": {"type": "integer", "minimum": 1},
            "kinds": {"type": "array", "items": {"type": "string"}},
            "from_ts": {"type": "integer"},
            "to_ts": {"type": "integer"},
            "use_vectors": {"type": "boolean", "description": "Enable hybrid vector participant; falls back to FTS with marker."}
        }),
        &["query"],
        true,
        true,
    ));
    defs.push(schema_tool(
        "project_brief",
        "Deterministic project brief (goal, architectural decisions, active tasks, important facts, recent changes, source references) from core data/summary_nodes within budget_tokens.",
        serde_json::json!({
            "project_id": {"type": "string"},
            "budget_tokens": {"type": "integer", "minimum": 1}
        }),
        &[],
        true,
        true,
    ));
    defs
}

fn tool_definition_by_name(name: &str) -> Option<Tool> {
    if !SESSION_TOOL_NAMES.contains(&name) {
        return None;
    }
    session_tool_definitions()
        .into_iter()
        .find(|tool| tool.name.as_ref() == name)
}

fn parse_tool_args<T: serde::de::DeserializeOwned>(
    arguments: Option<serde_json::Map<String, Value>>,
) -> Result<T, String> {
    let value = arguments
        .map(Value::Object)
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
    serde_json::from_value(value).map_err(|error| format!("invalid arguments: {error}"))
}

fn checkpoint_json(
    outcome: crate::session_protocol::CheckpointOutcome,
    brief_version: Option<i64>,
) -> Value {
    serde_json::json!({
        "checkpoint_id": outcome.checkpoint_id,
        "parent_checkpoint_id": outcome.parent_checkpoint_id,
        "trigger_kind": outcome.trigger_kind,
        "label": outcome.label,
        "covered_to_event_id": outcome.covered_to_event_id,
        "state_json": outcome.state_json,
        "token_estimate": outcome.token_estimate,
        "created_at": outcome.created_at,
        "deduplicated": outcome.deduplicated,
        "brief_version": brief_version,
    })
}

fn plugin_tool_definition(tool: &crate::plugin_tools::CompiledPluginTool) -> Tool {
    let input = match tool.input_schema() {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    Tool::new(
        tool.name().to_string(),
        tool.description().to_string(),
        Arc::new(input),
    )
    .with_annotations(ToolAnnotations::from_raw(
        Some(tool.name().to_string()),
        Some(true),
        Some(false),
        Some(true),
        Some(false),
    ))
}

impl ServerHandler for ChatSinkMcp {
    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, rmcp::ErrorData> {
        match self.resolve_scope(&context).await {
            Ok(Some(scope)) => {
                // clientInfo is telemetry only and never affects scope.
                let _ = SessionRegistry::new(&self.pool)
                    .record_client_name(&scope.binding_id, Some(&request.client_info.name))
                    .await;
            }
            Ok(None) => {}
            Err(error) => {
                return Err(rmcp::ErrorData::internal_error(
                    format!("session binding unauthorized: {error}"),
                    None,
                ));
            }
        }
        context.peer.set_peer_info(request.clone());
        self.negotiate_initialize(&request)
    }

    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(rmcp::model::Implementation::new(
                "se-memory",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "Read-only ChatSink (se-memory) core history and declarative plugin tools. All list responses are bounded and deleted messages are omitted.",
            )
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        reject_cursor(request.as_ref())?;
        if let Err(error) = self.resolve_scope(&context).await {
            return Err(rmcp::ErrorData::internal_error(
                format!("session binding unauthorized: {error}"),
                None,
            ));
        }
        let mut tools = Self::tool_router().list_all();
        tools.extend(
            self.plugin_tools
                .tools()
                .iter()
                .map(|tool| plugin_tool_definition(tool)),
        );
        tools.push(session_whoami_tool_definition());
        tools.extend(session_tool_definitions());
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let name = request.name.to_string();
        // Every MCP tool call re-authenticates the binding token (re-checking
        // revoked_at) and gets its server-resolved scope. Model-supplied
        // arguments are never consulted for authorization.
        let scope = match self.resolve_scope(&context).await {
            Ok(scope) => scope,
            Err(error) => {
                return Ok(
                    CallToolResult::error(vec![ContentBlock::text(error.to_string())]).into(),
                );
            }
        };
        if name == SESSION_WHOAMI_TOOL {
            // Arguments (including any model-supplied session_id) are
            // deliberately ignored: scope comes only from the binding token.
            let text = serde_json::to_string(&session_whoami_json(scope.as_ref()))
                .unwrap_or_else(|_| "{\"bound\":false,\"scope\":null}".to_string());
            return Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into());
        }
        if SESSION_TOOL_NAMES.contains(&name.as_str()) {
            let arguments = request.arguments.clone();
            let result = self
                .call_session_tool(&name, arguments, scope.as_ref())
                .await;
            return match result {
                Ok(value) => {
                    let text = serde_json::to_string(&value).map_err(|error| {
                        rmcp::ErrorData::internal_error(
                            format!("failed to serialize session tool result: {error}"),
                            None,
                        )
                    })?;
                    Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
                }
                Err(error) => Ok(CallToolResult::error(vec![ContentBlock::text(error)]).into()),
            };
        }
        if !Self::tool_router().has_route(&name) && self.plugin_tools.contains(&name) {
            let arguments = request
                .arguments
                .clone()
                .map(Value::Object)
                .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
            return match self
                .plugin_tools
                .execute(&name, &self.pool, &arguments)
                .await
            {
                Ok(value) => {
                    let text = serde_json::to_string(&value).map_err(|error| {
                        rmcp::ErrorData::internal_error(
                            format!("failed to serialize plugin tool result: {error}"),
                            None,
                        )
                    })?;
                    Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
                }
                Err(error) => {
                    Ok(CallToolResult::error(vec![ContentBlock::text(error.to_string())]).into())
                }
            };
        }
        let context = ToolCallContext::new(self, request, context);
        Self::tool_router().call(context).await
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        if let Some(tool) = Self::tool_router().get(name) {
            return Some(tool.clone());
        }
        if name == SESSION_WHOAMI_TOOL {
            return Some(session_whoami_tool_definition());
        }
        if let Some(tool) = tool_definition_by_name(name) {
            return Some(tool);
        }
        self.plugin_tools
            .find(name)
            .map(|tool| plugin_tool_definition(&tool))
    }
}
