//! rmcp server handler and the read-only core tools v1 (task 15).
//!
//! Tool handlers return compact JSON text directly (no duplicate
//! `structuredContent` copy); tool-level validation/database failures are
//! user-visible MCP tool errors rather than panics.

use std::sync::Arc;

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{ServerCapabilities, ServerConfig};
use rmcp::service::ServiceExt;
use rmcp::{ServerHandler, tool, tool_handler, tool_router};
use serde_json::Value;

use crate::db::DbPool;
use crate::mcp::tools::{
    self, GetChatInfoParams, GetContextParams, GetCoverageParams, GetMessagesParams,
    GetThreadParams, ListChatsParams, ListParticipantsParams, ListProjectsParams,
    ListSourcesParams, SearchMessagesParams, ToolError,
};

#[derive(Clone)]
pub struct ChatSinkMcp {
    pool: Arc<DbPool>,
}

impl ChatSinkMcp {
    pub fn new(pool: Arc<DbPool>) -> Self {
        Self { pool }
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
        let server = Self::new(pool);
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
}

#[tool_handler(router = Self::tool_router())]
impl ServerHandler for ChatSinkMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(rmcp::model::Implementation::new(
                "se-memory",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "Read-only ChatSink (se-memory) core history tools. All list responses are bounded and deleted messages are omitted.",
            )
    }
}
