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
use std::sync::atomic::{AtomicBool, Ordering};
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

/// Set once a global subscriber has been installed by [`init_logging`].
static INITIALIZED: AtomicBool = AtomicBool::new(false);

/// Install the global tracing subscriber writing to the configured file.
/// Returns `Ok(true)` when this call installed the subscriber, `Ok(false)`
/// when one was already installed (the existing configuration is kept).
/// Repeats are short-circuited before creating a writer, so a second call
/// with an unwritable path or another configuration has no side effects.
/// The level is validated first, so an invalid level is always reported.
/// Rotation limit is `rotate_mb` mebibytes; `rotate_mb == 0` disables
/// rotation. `keep_files` is the number of rotated archives kept
/// (`app.log.1` .. `app.log.<keep_files>`); `0` deletes rotated content.
pub fn init_logging(config: &LoggingConfig) -> Result<bool, LogInitError> {
    let level: tracing::Level = config.level.parse().map_err(|_| {
        LogInitError::InvalidLevel(ConfigError::InvalidLogLevel(config.level.clone()))
    })?;
    if INITIALIZED.load(Ordering::Acquire) {
        return Ok(false);
    }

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
        Ok(()) => {
            INITIALIZED.store(true, Ordering::Release);
            Ok(true)
        }
        Err(_) => {
            INITIALIZED.store(true, Ordering::Release);
            Ok(false)
        }
    }
}

/// Path of the `n`-th rotated archive: `app.log` -> `app.log.<n>`.
fn archive_path(log_path: &Path, n: usize) -> PathBuf {
    let mut name = log_path.as_os_str().to_os_string();
    name.push(format!(".{n}"));
    PathBuf::from(name)
}

/// Remove rotated archives whose numeric suffix is greater than
/// `keep_files` (`keep_files == 0` removes every archive). This trims
/// stale `.N` files left over after `keep_files` is reduced, alongside
/// the regular shift performed by [`rotate_files`]. Unrelated sibling
/// files and non-numeric suffixes are ignored.
fn remove_extra_archives(log_path: &Path, keep_files: usize) -> io::Result<()> {
    let (Some(parent), Some(file_name)) = (log_path.parent(), log_path.file_name()) else {
        return Ok(());
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let Some(file_name) = file_name.to_str() else {
        return Ok(());
    };
    let prefix = format!("{file_name}.");
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(suffix) = name.strip_prefix(&prefix) else {
            continue;
        };
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if suffix.parse::<usize>().is_ok_and(|n| n > keep_files) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Shift rotated archives: `app.log` -> `app.log.1`, `app.log.1` ->
/// `app.log.2`, ..., discarding anything beyond `keep_files` archives.
/// Stale archives numbered above `keep_files` (e.g. after `keep_files`
/// was lowered) are removed too. With `keep_files == 0` the current log
/// and all rotated archives are deleted.
pub fn rotate_files(log_path: &Path, keep_files: usize) -> io::Result<()> {
    remove_extra_archives(log_path, keep_files)?;
    if keep_files == 0 {
        return match std::fs::remove_file(log_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        };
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
    fn init_logging_lifecycle_io_error_then_install_once_and_short_circuit() {
        // Only this test installs a valid global subscriber in the unit
        // test binary; it first checks the IO-error path while no
        // subscriber exists yet, then installs once and verifies repeats.
        let dir = test_dir("lifecycle");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let bad_path = LoggingConfig {
            file: blocker.join("sub/app.log").display().to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        let err = init_logging(&bad_path).unwrap_err();
        assert!(matches!(err, LogInitError::Io(_)), "got {err:?}");
        assert!(err.to_string().contains("failed to open log file"), "{err}");

        let cfg = LoggingConfig {
            file: dir.join("app.log").display().to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        assert!(init_logging(&cfg).unwrap());
        assert!(!init_logging(&cfg).unwrap());

        // Second call with an unwritable path returns Ok(false) before
        // creating a writer or touching the filesystem.
        let second = LoggingConfig {
            file: blocker.join("never-created/app.log").display().to_string(),
            level: "info".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        assert!(!init_logging(&second).unwrap());

        // Level is validated before the idempotence short-circuit.
        let bad_level = LoggingConfig {
            file: dir.join("other.log").display().to_string(),
            level: "loud".to_string(),
            rotate_mb: 50,
            keep_files: 7,
        };
        assert!(matches!(
            init_logging(&bad_level).unwrap_err(),
            LogInitError::InvalidLevel(_)
        ));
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
    fn rotation_removes_stale_archives_above_reduced_keep() {
        let dir = test_dir("stale");
        let log = dir.join("app.log");
        std::fs::write(&log, "current-over").unwrap();
        std::fs::write(archive_path(&log, 1), "one").unwrap();
        std::fs::write(archive_path(&log, 2), "two").unwrap();
        std::fs::write(archive_path(&log, 3), "three").unwrap();
        std::fs::write(archive_path(&log, 8), "eight").unwrap();
        // Unrelated sibling names must be left untouched.
        std::fs::write(dir.join("other.log"), "keep").unwrap();
        std::fs::write(dir.join("app.log.bak"), "keep").unwrap();
        std::fs::write(dir.join("app.log."), "keep").unwrap();
        std::fs::write(dir.join("app.log.1x"), "keep").unwrap();
        // All-digit suffix that overflows usize is ignored like non-numeric.
        let overflow = dir.join("app.log.999999999999999999999999999999999999999");
        std::fs::write(&overflow, "keep").unwrap();
        assert!(rotate_if_needed(&log, 5, 2).unwrap());
        assert_eq!(read(&archive_path(&log, 1)), "current-over");
        assert_eq!(read(&archive_path(&log, 2)), "one");
        assert!(!archive_path(&log, 3).exists());
        assert!(!archive_path(&log, 8).exists());
        assert_eq!(read(&dir.join("other.log")), "keep");
        assert_eq!(read(&dir.join("app.log.bak")), "keep");
        assert_eq!(read(&dir.join("app.log.")), "keep");
        assert_eq!(read(&dir.join("app.log.1x")), "keep");
        assert_eq!(read(&overflow), "keep");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn keep_zero_removes_existing_archives_too() {
        let dir = test_dir("keep0stale");
        let log = dir.join("app.log");
        std::fs::write(&log, "current-over").unwrap();
        std::fs::write(archive_path(&log, 1), "one").unwrap();
        std::fs::write(archive_path(&log, 3), "three").unwrap();
        assert!(rotate_if_needed(&log, 5, 0).unwrap());
        assert!(!log.exists());
        assert!(!archive_path(&log, 1).exists());
        assert!(!archive_path(&log, 3).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotate_files_reports_non_directory_parent_error() {
        let dir = test_dir("rotparentfile");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let log = blocker.join("app.log");
        assert!(rotate_files(&log, 2).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn remove_extra_archives_ignores_missing_parent_bare_name_and_unrelated_utf8() {
        let dir = test_dir("rotmissingparent");
        assert!(rotate_files(&dir.join("absent-dir/app.log"), 2).is_ok());
        // Root path has neither parent nor file name -> early Ok.
        assert!(remove_extra_archives(Path::new("/"), 0).is_ok());
        // Bare relative log name exercises the empty-parent branch; use a
        // unique prefix so scanning cwd cannot touch other files.
        let bare = format!("se-memory-logging-bare-{}.log", std::process::id());
        assert!(remove_extra_archives(Path::new(&bare), 2).is_ok());

        // Non-UTF8 sibling file names are skipped.
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let dir = test_dir("rotutf8");
            let log = dir.join("app.log");
            std::fs::write(&log, "x").unwrap();
            let odd = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
            std::fs::write(dir.join(odd), "keep").unwrap();
            // Non-UTF8 log file name itself takes the early return.
            let odd_log = dir.join(std::ffi::OsString::from_vec(vec![0xfa, 0xfb]));
            assert!(remove_extra_archives(&odd_log, 0).is_ok());
            rotate_files(&log, 0).unwrap();
            assert!(!log.exists());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    #[test]
    fn rotate_if_needed_propagates_metadata_error() {
        let dir = test_dir("rotmetaerr");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let log = blocker.join("app.log");
        assert!(rotate_if_needed(&log, 10, 2).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    fn set_writable(dir: &Path, writable: bool) {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(dir).unwrap().permissions();
        perms.set_mode(if writable { 0o755 } else { 0o555 });
        std::fs::set_permissions(dir, perms).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn rotate_files_propagates_remove_and_rename_permission_errors() {
        let dir = test_dir("rotperm");
        let log = dir.join("app.log");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "file").unwrap();

        // keep_files == 0: removing the current log fails (line 157).
        std::fs::write(&log, "over-limit").unwrap();
        let sub = dir.join("ro0");
        std::fs::create_dir_all(&sub).unwrap();
        let ro_log = sub.join("app.log");
        std::fs::write(&ro_log, "over-limit").unwrap();
        set_writable(&sub, false);
        let err = rotate_if_needed(&ro_log, 5, 0).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);

        // remove_extra_archives remove fails (line 138) for stale .3.
        let sub = dir.join("roextra");
        std::fs::create_dir_all(&sub).unwrap();
        let sub_log = sub.join("app.log");
        std::fs::write(archive_path(&sub_log, 3), "stale").unwrap();
        set_writable(&sub, false);
        let err = rotate_files(&sub_log, 2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);

        // remove oldest archive fails (line 165) for .2 with keep 2.
        let sub = dir.join("rooldest");
        std::fs::create_dir_all(&sub).unwrap();
        let sub_log = sub.join("app.log");
        std::fs::write(archive_path(&sub_log, 2), "oldest").unwrap();
        set_writable(&sub, false);
        let err = rotate_files(&sub_log, 2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);

        // rename archive shift fails (line 170).
        let sub = dir.join("roshift");
        std::fs::create_dir_all(&sub).unwrap();
        let sub_log = sub.join("app.log");
        std::fs::write(archive_path(&sub_log, 1), "one").unwrap();
        set_writable(&sub, false);
        let err = rotate_files(&sub_log, 2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);

        // rename current log fails (line 174).
        let sub = dir.join("rocurrent");
        std::fs::create_dir_all(&sub).unwrap();
        let sub_log = sub.join("app.log");
        std::fs::write(&sub_log, "current").unwrap();
        set_writable(&sub, false);
        let err = rotate_files(&sub_log, 2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);

        // Writer rotation propagation (line 277) on a read-only dir.
        let sub = dir.join("rowriter");
        std::fs::create_dir_all(&sub).unwrap();
        let writer_log = sub.join("app.log");
        let make = RotatingMakeWriter::new(&writer_log, 5, 2).unwrap();
        let mut w = make.make_writer();
        w.write_all(b"12345").unwrap();
        set_writable(&sub, false);
        let err = w.write_all(b"123456").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        set_writable(&sub, true);
        drop(w);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn writer_reopen_error_is_propagated() {
        let dir = test_dir("wreopenerr");
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, "not a directory").unwrap();
        let log = dir.join("app.log");
        let make = RotatingMakeWriter::new(&log, 100, 2).unwrap();
        let mut w = make.make_writer();
        {
            let mut state = make.state.lock().unwrap();
            state.file = None;
            state.path = blocker.join("sub/app.log");
        }
        let err = w.write_all(b"x").unwrap_err();
        assert_ne!(err.kind(), io::ErrorKind::Other);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn writer_propagates_write_error_on_full_device() {
        let full = Path::new("/dev/full");
        let make = RotatingMakeWriter::new(full, 100, 2).unwrap();
        let mut w = make.make_writer();
        let err = w.write_all(b"x").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
    }

    #[test]
    fn open_new_rejects_empty_and_directory_paths_without_creating_parent() {
        assert!(RotatingState::open_new(Path::new("")).is_err());
        assert!(RotatingState::open_new(Path::new(".")).is_err());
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
