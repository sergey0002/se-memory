//! MCP server and read-only core tools (task 15, spec §15).
//!
//! Feature-gated by `mcp` (default on). Binds no sockets itself: `serve`
//! mounts [`http::router`] on `server.mcp_port`, and `Se-memory mcp` runs the
//! stdio transport via [`server::ChatSinkMcp::run_stdio`].

pub mod http;
pub mod server;
pub(crate) mod store;
pub mod tools;

pub use http::router as http_router;
pub use server::ChatSinkMcp;
