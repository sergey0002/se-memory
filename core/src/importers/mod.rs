//! Direct importers for local exports (task 22: FR-1.5, FR-2.2, spec §8.3):
//! Telegram Desktop JSON, DiscordChatExporter JSON and bulk Claude Code JSONL.
//! All three build the same `NormalizedEvent` format as live events and write
//! through the shared `Ingestor::ingest` path.

pub mod claude;
pub mod common;
pub mod discord;
pub mod driver;
pub mod telegram;

pub use common::{
    IMPORT_PROVENANCE, ImportError, ImportKind, ImportOptions, ImportReport, import_chat_id,
    import_participant_id, import_path,
};
pub use driver::{ImportDriverError, ImporterBackfillDriver, load_configured_importers};
