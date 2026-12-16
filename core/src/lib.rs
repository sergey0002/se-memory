//! ChatSink core library (`se-memory-core`).
//!
//! The crate is deliberately named `se_memory_core`, never `core`: a crate
//! named `core` would shadow the standard library's `core`.
//!
//! Modules: [`config`] (§17 YAML config + validation + `*_env` secrets),
//! [`logging`] (single `logs/app.log` with size rotation, `plugin=` field),
//! [`bootstrap`] (startup seam: config -> driver/modules/plugins/HTTP),
//! [`cli`] (clap shell around `serve` / stubs).

pub mod bootstrap;
pub mod cli;
pub mod config;
pub mod logging;

pub use bootstrap::{BootstrapInfo, bootstrap};
pub use cli::run_cli;
pub use config::{AppConfig, DbDriver};

/// Thin process entry point used by the root binary's `main`: collect
/// process arguments (minus argv[0]) and delegate to [`run_cli`].
pub fn run() -> i32 {
    let args: Vec<String> = std::env::args().skip(1).collect();
    run_cli(args)
}
