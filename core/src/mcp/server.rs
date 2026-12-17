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

use crate::db::DbPool;
use crate::mcp::tools::{
    self, GetChatInfoParams, GetContextParams, GetCoverageParams, GetMessagesParams,
    GetProjectStatsParams, GetThreadParams, ListChatsParams, ListParticipantsParams,
    ListProjectsParams, ListSourcesParams, SearchMessagesParams, ToolError,
};
use crate::plugin_tools::PluginToolRegistry;
use crate::sessions::{SessionError, SessionRegistry, SessionScope, StdioSessionEnv};

const SESSION_WHOAMI_TOOL: &str = "session_whoami";

#[derive(Clone)]
pub struct ChatSinkMcp {
    pool: Arc<DbPool>,
    plugin_tools: PluginToolRegistry,
    stdio_session: Option<StdioSessionEnv>,
}

impl ChatSinkMcp {
    pub fn new(pool: Arc<DbPool>) -> Self {
        Self {
            pool,
            plugin_tools: PluginToolRegistry::new(),
            stdio_session: None,
        }
    }

    /// Attach the shared tool registry populated by the plugin loader.
    pub fn with_registry(pool: Arc<DbPool>, plugin_tools: PluginToolRegistry) -> Self {
        Self {
            pool,
            plugin_tools,
            stdio_session: None,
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
        }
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
        description = "Get project contribution stats (participants, characters, first/last activity, top chats) for an optional inclusive time range; deleted messages are excluded.",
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
        self.plugin_tools
            .find(name)
            .map(|tool| plugin_tool_definition(&tool))
    }
}
