//! Cross-process check that `init_logging` reports `Ok(false)` when a
//! global tracing subscriber is already installed by someone else, even
//! though our own `INITIALIZED` flag has not been set yet.

use se_memory_core::config::LoggingConfig;
use se_memory_core::logging::init_logging;

fn test_dir(tag: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "se-memory-logging-init-test-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[test]
fn init_logging_returns_false_when_external_subscriber_installed() {
    use tracing_subscriber::util::SubscriberInitExt;

    // This integration-test binary is single-test, so installing a global
    // subscriber here cannot interfere with other tests.
    tracing_subscriber::registry()
        .try_init()
        .expect("install external global subscriber");

    let dir = test_dir("external");
    let cfg = LoggingConfig {
        file: dir.join("app.log").display().to_string(),
        level: "info".to_string(),
        rotate_mb: 50,
        keep_files: 7,
    };
    assert!(!init_logging(&cfg).expect("external conflict is not an error"));

    // Repeats are short-circuited before touching the path.
    let blocker = dir.join("blocker");
    std::fs::write(&blocker, "not a directory").unwrap();
    let second = LoggingConfig {
        file: blocker.join("app.log").display().to_string(),
        level: "info".to_string(),
        rotate_mb: 50,
        keep_files: 7,
    };
    assert!(!init_logging(&second).expect("repeat is short-circuited"));
    std::fs::remove_dir_all(&dir).ok();
}
