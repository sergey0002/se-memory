//! Backfill orchestration (task 21, spec §12.1/§12.2, FR-2):
//! persistent jobs API, `ConnectorDriver` abstraction, per-job cursor resume,
//! permanent per-chat watermark, pacing, and cron gap-filling.

pub mod api;
pub mod cron;
pub mod driver;
pub mod orchestrator;
pub mod store;

pub use crate::config::BackfillConfig;
pub use api::router as api_router;
pub use cron::{CronError, CronSchedule, run_cron_loop};
pub use driver::{
    AdminApiConfig, BackfillBatchSink, BackfillRange, BatchInsertion, CommandConfig,
    ConnectorDriver, DriverConfig, DriverConfigError, DriverError, DriverMode, DriverStatus,
    FixtureBackfillDriver, FixtureBatch, MautrixDriver, load_configured_drivers,
};
pub use orchestrator::{BackfillError, BackfillOrchestrator, BackfillRequest, GapFillReport};
pub use store::{BackfillJobRecord, BackfillStats, advance_chat_watermark, get_job, list_jobs};
