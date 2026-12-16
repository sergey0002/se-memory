//! Single-file logging (spec FR-7, §9.3): one appender writing to
//! `logs/app.log` through `tracing`, with size-based rotation handled by a
//! small purpose-built writer.
//!
//! Plugin attribution is a structured field on each event:
//! `tracing::info!(plugin = %name, "...")` renders as `plugin=name` in the
//! file, so `grep "plugin=ai_summarizer" logs/app.log` finds a plugin's
//! lines. Events without an explicit `plugin` field are still valid log
//! lines (core startup/shutdown report `plugin=core` explicitly).

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::{ConfigError, LoggingConfig};

/// Errors from [`init_logging`].
#[derive(Debug)]
pub enum LogInitError {
    /// `logging.level` does not parse as a tracing level.
    InvalidLevel(ConfigError),
    /// The log file (or its parent directory) could not be opened/created.
    Io(io::Error),
}

impl fmt::Display for LogInitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogInitError::InvalidLevel(e) => write!(f, "{e}"),
            LogInitError::Io(e) => write!(f, "failed to open log file: {e}"),
        }
    }
}

impl std::error::Error for LogInitError {}

/// Install the global tracing subscriber writing to the configured file.
/// Returns `Ok(true)` when this call installed the subscriber, `Ok(false)`
/// when one was already installed (the existing configuration is kept).
/// Rotation limit is `rotate_mb` mebibytes; `rotate_mb == 0` disables
/// rotation. `keep_files` is the number of rotated archives kept
/// (`app.log.1` .. `app.log.<keep_files>`); `0` deletes rotated content.
pub fn init_logging(config: &LoggingConfig) -> Result<bool, LogInitError> {
    let level: tracing::Level = config.level.parse().map_err(|_| {
        LogInitError::InvalidLevel(ConfigError::InvalidLogLevel(config.level.clone()))
    })?;

    let writer = RotatingMakeWriter::new(
        Path::new(&config.file),
        config.rotate_mb.saturating_mul(1024 * 1024),
        config.keep_files,
    )
    .map_err(LogInitError::Io)?;

    let filter = EnvFilter::new(level.as_str());
    let layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(writer);

    match tracing_subscriber::registry()
        .with(layer.with_filter(filter))
        .try_init()
    {
        Ok(()) => Ok(true),
        Err(_) => Ok(false),
    }
}

/// Path of the `n`-th rotated archive: `app.log` -> `app.log.<n>`.
fn archive_path(log_path: &Path, n: usize) -> PathBuf {
    let mut name = log_path.as_os_str().to_os_string();
    name.push(format!(".{n}"));
    PathBuf::from(name)
}

/// Shift rotated archives: `app.log` -> `app.log.1`, `app.log.1` ->
/// `app.log.2`, ..., discarding anything beyond `keep_files` archives.
/// With `keep_files == 0` the current log is deleted outright.
pub fn rotate_files(log_path: &Path, keep_files: usize) -> io::Result<()> {
    if keep_files == 0 {
        match std::fs::remove_file(log_path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    // Free the oldest slot first so rename targets never collide.
    let oldest = archive_path(log_path, keep_files);
    match std::fs::remove_file(&oldest) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    for n in (1..keep_files).rev() {
        let src = archive_path(log_path, n);
        if src.exists() {
            std::fs::rename(&src, archive_path(log_path, n + 1))?;
        }
    }
    if log_path.exists() {
        std::fs::rename(log_path, archive_path(log_path, 1))?;
    }
    Ok(())
}

/// Rotate `log_path` iff its current size exceeds `max_bytes`.
/// Returns `true` when rotation happened. `max_bytes == 0` disables
/// rotation entirely. A missing file is not an error (`Ok(false)`).
/// A file whose size equals the limit is left alone.
pub fn rotate_if_needed(log_path: &Path, max_bytes: u64, keep_files: usize) -> io::Result<bool> {
    if max_bytes == 0 {
        return Ok(false);
    }
    let size = match std::fs::metadata(log_path) {
        Ok(meta) => meta.len(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if size <= max_bytes {
        return Ok(false);
    }
    rotate_files(log_path, keep_files)?;
    Ok(true)
}

struct RotatingState {
    path: PathBuf,
    file: Option<File>,
    max_bytes: u64,
    keep_files: usize,
    size: u64,
}

impl RotatingState {
    fn open_new(path: &Path) -> io::Result<File> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        OpenOptions::new().create(true).append(true).open(path)
    }

    fn reopen(&mut self) -> io::Result<()> {
        let file = Self::open_new(&self.path)?;
        self.size = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.file = Some(file);
        Ok(())
    }
}

/// `MakeWriter` producing guards that append to a single size-rotated file.
/// Before a write that would exceed `max_bytes` (and the file is non-empty),
/// the current file is rotated via [`rotate_files`] and a fresh one opened,
/// so a single event larger than the limit is still written whole.
#[derive(Clone)]
pub struct RotatingMakeWriter {
    state: Arc<Mutex<RotatingState>>,
}

impl RotatingMakeWriter {
    pub fn new(path: &Path, max_bytes: u64, keep_files: usize) -> io::Result<RotatingMakeWriter> {
        let mut state = RotatingState {
            path: path.to_path_buf(),
            file: None,
            max_bytes,
            keep_files,
            size: 0,
        };
        state.reopen()?;
        Ok(RotatingMakeWriter {
            state: Arc::new(Mutex::new(state)),
        })
    }
}

/// Guard returned by [`RotatingMakeWriter`]; all guards share one file.
pub struct RotatingWriterGuard {
    state: Arc<Mutex<RotatingState>>,
}

impl<'a> MakeWriter<'a> for RotatingMakeWriter {
    type Writer = RotatingWriterGuard;

    fn make_writer(&'a self) -> RotatingWriterGuard {
        RotatingWriterGuard {
            state: Arc::clone(&self.state),
        }
    }
}

impl Write for RotatingWriterGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.file.is_none() {
            state.reopen()?;
        }
        let incoming = buf.len() as u64;
        if state.max_bytes > 0
            && state.size > 0
            && state.size.saturating_add(incoming) > state.max_bytes
        {
            state.file = None;
            rotate_files(&state.path, state.keep_files)?;
            state.reopen()?;
        }
        let file = state.file.as_mut().expect("file reopened above");
        file.write_all(buf)?;
        state.size = state.size.saturating_add(incoming);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match state.file.as_mut() {
            Some(file) => file.flush(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_dir(tag: &str) -> PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "se-memory-logging-test-{tag}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).expect("read file")
    }

    #[test]
    fn no_rotation_below_limit() {
        let dir = test_dir("below");
        let log = dir.join("app.log");
        std::fs::write(&log, "abc").unwrap();
        assert!(!rotate_if_needed(&log, 10, 3).unwrap());
        assert_eq!(read(&log), "abc");
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn no_rotation_at_exact_limit() {
        let dir = test_dir("atlimit");
        let log = dir.join("app.log");
        std::fs::write(&log, "0123456789").unwrap();
        assert!(!rotate_if_needed(&log, 10, 3).unwrap());
        assert_eq!(read(&log), "0123456789");
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotation_above_limit_moves_current_to_dot1() {
        let dir = test_dir("above");
        let log = dir.join("app.log");
        std::fs::write(&log, "0123456789X").unwrap();
        assert!(rotate_if_needed(&log, 10, 3).unwrap());
        assert!(!log.exists());
        assert_eq!(read(&archive_path(&log, 1)), "0123456789X");
        assert!(!archive_path(&log, 2).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotation_shifts_multiple_files_and_trims_beyond_keep() {
        let dir = test_dir("shift");
        let log = dir.join("app.log");
        std::fs::write(&log, "current-data-over").unwrap();
        std::fs::write(archive_path(&log, 1), "previous").unwrap();
        std::fs::write(archive_path(&log, 2), "oldest").unwrap();
        assert!(rotate_if_needed(&log, 10, 2).unwrap());
        assert_eq!(read(&archive_path(&log, 1)), "current-data-over");
        assert_eq!(read(&archive_path(&log, 2)), "previous");
        assert!(!archive_path(&log, 3).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn keep_one_replaces_single_archive() {
        let dir = test_dir("keep1");
        let log = dir.join("app.log");
        std::fs::write(&log, "fresh-over-limit").unwrap();
        std::fs::write(archive_path(&log, 1), "stale").unwrap();
        assert!(rotate_if_needed(&log, 10, 1).unwrap());
        assert_eq!(read(&archive_path(&log, 1)), "fresh-over-limit");
        assert!(!archive_path(&log, 2).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn keep_zero_deletes_rotated_content() {
        let dir = test_dir("keep0");
        let log = dir.join("app.log");
        std::fs::write(&log, "over-limit-data").unwrap();
        assert!(rotate_if_needed(&log, 10, 0).unwrap());
        assert!(!log.exists());
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn missing_file_is_not_rotated_and_not_an_error() {
        let dir = test_dir("missing");
        let log = dir.join("app.log");
        assert!(!rotate_if_needed(&log, 10, 3).unwrap());
        assert!(!log.exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn zero_max_bytes_disables_rotation() {
        let dir = test_dir("disabled");
        let log = dir.join("app.log");
        std::fs::write(&log, "anything at all, even large").unwrap();
        assert!(!rotate_if_needed(&log, 0, 3).unwrap());
        assert_eq!(read(&log), "anything at all, even large");
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_appends_without_rotation_under_limit() {
        let dir = test_dir("wunder");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 100, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"hello ").unwrap();
        w.write_all(b"world").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "hello world");
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_rotates_before_write_that_would_exceed_limit() {
        let dir = test_dir("wover");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 10, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"12345").unwrap();
        // 5 + 6 = 11 > 10 -> rotate first, then write whole chunk fresh.
        w.write_all(b"123456").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&archive_path(&log, 1)), "12345");
        assert_eq!(read(&log), "123456");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_writes_oversized_single_chunk_whole_after_rotation() {
        let dir = test_dir("wbig");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 4, 1).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"ab").unwrap();
        w.write_all(b"0123456789").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&archive_path(&log, 1)), "ab");
        assert_eq!(read(&log), "0123456789");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_creates_parent_directories() {
        let dir = test_dir("wnested");
        let log = dir.join("nested/deeper/app.log");
        let make = RotatingMakeWriter::new(&log, 100, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"line\n").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "line\n");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotate_files_on_missing_log_is_ok_for_keep_and_zero() {
        let dir = test_dir("rotmissing");
        let log = dir.join("app.log");
        rotate_files(&log, 3).unwrap();
        rotate_files(&log, 0).unwrap();
        assert!(!log.exists());
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn init_logging_rejects_invalid_level() {
        let dir = test_dir("badlevel");
        let cfg = LoggingConfig {
            file: dir.join("app.log").display().to_string(),
            level: "loud".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        let err = init_logging(&cfg).unwrap_err();
        assert!(matches!(err, LogInitError::InvalidLevel(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("loud"), "{msg}");
        assert!(msg.contains("not a valid log level"), "{msg}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn init_logging_reports_io_error_when_parent_is_a_file() {
        let dir = test_dir("logio");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let cfg = LoggingConfig {
            file: blocker.join("app.log").display().to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        let err = init_logging(&cfg).unwrap_err();
        assert!(matches!(err, LogInitError::Io(_)), "got {err:?}");
        assert!(err.to_string().contains("failed to open log file"), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn init_logging_installs_once_and_reports_second_call() {
        // Only this test installs a valid global subscriber in the unit
        // test binary; later calls are expected to be no-ops.
        let dir = test_dir("installonce");
        let cfg = LoggingConfig {
            file: dir.join("app.log").display().to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        assert!(init_logging(&cfg).unwrap());
        assert!(!init_logging(&cfg).unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_with_zero_max_bytes_never_rotates() {
        let dir = test_dir("wzero");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 0, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(&[b'x'; 10_000]).unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(std::fs::metadata(&log).unwrap().len(), 10_000);
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_writes_oversized_first_chunk_to_empty_file_without_rotation() {
        let dir = test_dir("wfirst");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 4, 1).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"0123456789").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "0123456789");
        assert!(!archive_path(&log, 1).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_reopens_missing_handle_and_flush_without_handle_is_ok() {
        let dir = test_dir("wreopen");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 100, 2).unwrap();
        let mut w = make.make_writer();
        {
            let mut state = make.state.lock().unwrap();
            state.file = None;
        }
        w.write_all(b"after-reopen").unwrap();
        {
            let mut state = make.state.lock().unwrap();
            state.file = None;
        }
        w.flush().unwrap();
        w.write_all(b"-again").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "after-reopen-again");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_recovers_from_poisoned_mutex() {
        let dir = test_dir("wpoison");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 100, 2).unwrap();
        let state = Arc::clone(&make.state);
        let handle = std::thread::spawn(move || {
            let _guard = state.lock().unwrap();
            panic!("poison the lock on purpose");
        });
        assert!(handle.join().is_err());
        let mut w = make.make_writer();
        w.write_all(b"recovered").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "recovered");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_rotation_respects_keep_files_across_multiple_rotations() {
        let dir = test_dir("wkeep");
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 5, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"11111").unwrap();
        w.write_all(b"22222").unwrap();
        w.write_all(b"33333").unwrap();
        w.flush().unwrap();
        drop(w);
        assert_eq!(read(&log), "33333");
        assert_eq!(read(&archive_path(&log, 1)), "22222");
        assert_eq!(read(&archive_path(&log, 2)), "11111");
        assert!(!archive_path(&log, 3).exists());
        std::fs::remove_dir_all(&dir).ok();
    }
}
