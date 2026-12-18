//! Offline backup and restore for the SQLite backend and the local CAS
//! (task 28, release hardening).
//!
//! - SQLite: a consistent snapshot via `VACUUM INTO` (a single standalone
//!   database file; WAL/SHM files are not needed), verified with
//!   `PRAGMA integrity_check` and SHA-256.
//! - CAS: every regular file under `files_dir` is copied preserving relative
//!   paths; symlinks are rejected. Logs are deliberately never copied.
//! - PostgreSQL/MySQL: no live drivers are assumed here; the CLI returns a
//!   clear error and the documented `pg_dump`/`mysqldump` commands are used
//!   instead (see README / `.doc/state/release-hardening.md`).
//!
//! Restore refuses to overwrite an existing database file, so it is safe to
//! run against a clean directory/config and cannot silently clobber a live DB.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Connection as _;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

use crate::config::{AppConfig, DbDriver};

pub const BACKUP_FORMAT_VERSION: u32 = 1;
pub const BACKUP_DATABASE_FILE: &str = "db.sqlite";
pub const BACKUP_FILES_DIR: &str = "files";
pub const BACKUP_MANIFEST_FILE: &str = "manifest.json";

#[derive(Debug)]
pub enum BackupError {
    UnsupportedDriver(String),
    Io {
        context: String,
        source: std::io::Error,
    },
    Sqlx(sqlx::Error),
    Invalid(String),
}

impl fmt::Display for BackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackupError::UnsupportedDriver(driver) => write!(
                f,
                "backup/restore CLI supports SQLite only; db.driver is '{driver}'. \
                 For postgres use `pg_dump --format=custom --file=<out>/db.dump \"$PG_URL\"` \
                 and for mysql `mysqldump --single-transaction --routines --triggers \"$MY_URL\" > <out>/db.sql`; \
                 copy files_dir with `rsync -a --delete <files_dir>/ <out>/files/` and never back up logs/"
            ),
            BackupError::Io { context, source } => write!(f, "io error ({context}): {source}"),
            BackupError::Sqlx(error) => write!(f, "sqlite error: {error}"),
            BackupError::Invalid(message) => write!(f, "invalid backup/restore: {message}"),
        }
    }
}

impl std::error::Error for BackupError {}

impl From<sqlx::Error> for BackupError {
    fn from(error: sqlx::Error) -> Self {
        BackupError::Sqlx(error)
    }
}

fn io_err(context: impl Into<String>, source: std::io::Error) -> BackupError {
    BackupError::Io {
        context: context.into(),
        source,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: u32,
    pub created_at: String,
    pub driver: String,
    pub database_file: String,
    pub files_dir: String,
    pub database_sha256: String,
    pub cas_files: usize,
    pub cas_bytes: u64,
}

fn sha256_file(path: &Path) -> Result<String, BackupError> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)
        .map_err(|error| io_err(format!("open {}", path.display()), error))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| io_err(format!("read {}", path.display()), error))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn restrict_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

async fn connect_sqlite(path: &Path, read_only: bool) -> Result<SqliteConnection, BackupError> {
    let mut options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    if read_only {
        options = options.read_only(true);
    }
    SqliteConnection::connect_with(&options)
        .await
        .map_err(BackupError::Sqlx)
}

async fn integrity_check(path: &Path) -> Result<(), BackupError> {
    let mut connection = connect_sqlite(path, true).await?;
    let result: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut connection)
        .await?;
    let _ = connection.close().await;
    if result != "ok" {
        return Err(BackupError::Invalid(format!(
            "SQLite integrity_check failed for {}: {}",
            path.display(),
            result
        )));
    }
    Ok(())
}

/// Create a consistent standalone SQLite snapshot at `dest_path` using
/// `VACUUM INTO`, then verify integrity. `dest_path` may be replaced
/// atomically once the new snapshot is verified.
pub async fn backup_sqlite(db_path: &Path, dest_path: &Path) -> Result<(), BackupError> {
    if !db_path.is_file() {
        return Err(BackupError::Invalid(format!(
            "database file does not exist: {}",
            db_path.display()
        )));
    }
    let parent = dest_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
    let temp_path = parent.join(format!(
        ".{}.{}.tmp",
        dest_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_DATABASE_FILE),
        crate::new_ulid()
    ));
    if temp_path.exists() {
        let _ = std::fs::remove_file(&temp_path);
    }

    let mut connection = connect_sqlite(db_path, false).await?;
    let bind_path = temp_path.to_string_lossy().into_owned();
    let result = sqlx::query("VACUUM INTO ?")
        .bind(bind_path)
        .execute(&mut connection)
        .await;
    let _ = connection.close().await;
    if let Err(error) = result {
        let _ = std::fs::remove_file(&temp_path);
        return Err(BackupError::Sqlx(error));
    }
    if let Err(error) = integrity_check(&temp_path).await {
        let _ = std::fs::remove_file(&temp_path);
        return Err(error);
    }
    if dest_path.exists() {
        std::fs::remove_file(dest_path)
            .map_err(|error| io_err(format!("replace {}", dest_path.display()), error))?;
    }
    std::fs::rename(&temp_path, dest_path).map_err(|error| {
        let _ = std::fs::remove_file(&temp_path);
        io_err(format!("publish {}", dest_path.display()), error)
    })?;
    restrict_permissions(dest_path);
    Ok(())
}

fn copy_tree(source: &Path, dest: &Path, context: &str) -> Result<(usize, u64), BackupError> {
    fn walk(
        current: &Path,
        root: &Path,
        dest: &Path,
        files: &mut usize,
        bytes: &mut u64,
        context: &str,
    ) -> Result<(), BackupError> {
        let entries = std::fs::read_dir(current)
            .map_err(|error| io_err(format!("read dir {}", current.display()), error))?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                io_err(format!("read dir entry in {}", current.display()), error)
            })?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .map_err(|error| io_err(format!("stat {}", path.display()), error))?;
            let relative = path.strip_prefix(root).map_err(|error| {
                BackupError::Invalid(format!("strip prefix {}: {error}", path.display()))
            })?;
            let target = dest.join(relative);
            if file_type.is_symlink() {
                return Err(BackupError::Invalid(format!(
                    "{context}: symlink not supported: {}",
                    path.display()
                )));
            }
            if file_type.is_dir() {
                std::fs::create_dir_all(&target)
                    .map_err(|error| io_err(format!("create {}", target.display()), error))?;
                walk(&path, root, dest, files, bytes, context)?;
            } else if file_type.is_file() {
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent)
                        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
                }
                let metadata = entry
                    .metadata()
                    .map_err(|error| io_err(format!("metadata {}", path.display()), error))?;
                std::fs::copy(&path, &target).map_err(|error| {
                    io_err(
                        format!("copy {} -> {}", path.display(), target.display()),
                        error,
                    )
                })?;
                *files += 1;
                *bytes = bytes.saturating_add(metadata.len());
            } else {
                return Err(BackupError::Invalid(format!(
                    "{context}: unsupported file type: {}",
                    path.display()
                )));
            }
        }
        Ok(())
    }

    std::fs::create_dir_all(dest)
        .map_err(|error| io_err(format!("create {}", dest.display()), error))?;
    if !source.exists() {
        return Ok((0, 0));
    }
    if !source.is_dir() {
        return Err(BackupError::Invalid(format!(
            "{context}: {} is not a directory",
            source.display()
        )));
    }
    let mut files = 0usize;
    let mut bytes = 0u64;
    walk(source, source, dest, &mut files, &mut bytes, context)?;
    Ok((files, bytes))
}

/// Copy the CAS directory tree (`files_dir`) into `dest_dir`. Logs and other
/// runtime directories are not touched because only `files_dir` is walked.
pub fn backup_cas(files_dir: &Path, dest_dir: &Path) -> Result<(usize, u64), BackupError> {
    copy_tree(files_dir, dest_dir, "CAS backup")
}

/// Restore CAS files from `source_dir` into `files_dir` (content-addressed,
/// so overwriting identical files is safe). Refuses symlinks.
pub fn restore_cas(source_dir: &Path, files_dir: &Path) -> Result<(usize, u64), BackupError> {
    if !source_dir.is_dir() {
        return Err(BackupError::Invalid(format!(
            "backup CAS directory does not exist: {}",
            source_dir.display()
        )));
    }
    copy_tree(source_dir, files_dir, "CAS restore")
}

/// Restore a SQLite backup file to `target_path` on a clean location. The
/// backup is integrity-checked first, and an existing target database file is
/// never overwritten.
pub async fn restore_sqlite(backup_path: &Path, target_path: &Path) -> Result<(), BackupError> {
    if !backup_path.is_file() {
        return Err(BackupError::Invalid(format!(
            "backup database file does not exist: {}",
            backup_path.display()
        )));
    }
    if target_path.exists() {
        return Err(BackupError::Invalid(format!(
            "target database already exists (restore requires a clean location): {}",
            target_path.display()
        )));
    }
    integrity_check(backup_path).await?;
    let parent = target_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
    let temp_path = parent.join(format!(
        ".{}.{}.tmp",
        target_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_DATABASE_FILE),
        crate::new_ulid()
    ));
    std::fs::copy(backup_path, &temp_path).map_err(|error| {
        let _ = std::fs::remove_file(&temp_path);
        io_err(format!("copy {}", backup_path.display()), error)
    })?;
    if let Err(error) = integrity_check(&temp_path).await {
        let _ = std::fs::remove_file(&temp_path);
        return Err(error);
    }
    if let Err(error) = std::fs::rename(&temp_path, target_path) {
        let _ = std::fs::remove_file(&temp_path);
        return Err(io_err(format!("publish {}", target_path.display()), error));
    }
    restrict_permissions(target_path);
    Ok(())
}

/// Back up the configured SQLite database and CAS into `out_dir`, writing
/// `manifest.json` last. Logs are not part of the backup.
pub async fn run_backup(config: &AppConfig, out_dir: &Path) -> Result<BackupManifest, BackupError> {
    let driver = config
        .db_driver()
        .map_err(|error| BackupError::Invalid(format!("invalid config: {error}")))?;
    if driver != DbDriver::Sqlite {
        return Err(BackupError::UnsupportedDriver(config.db.driver.clone()));
    }
    std::fs::create_dir_all(out_dir)
        .map_err(|error| io_err(format!("create {}", out_dir.display()), error))?;
    let db_path = PathBuf::from(&config.db.sqlite.path);
    let dest_db = out_dir.join(BACKUP_DATABASE_FILE);
    backup_sqlite(&db_path, &dest_db).await?;

    let files_dir = PathBuf::from(&config.files_dir);
    let dest_files = out_dir.join(BACKUP_FILES_DIR);
    let (cas_files, cas_bytes) = backup_cas(&files_dir, &dest_files)?;
    let manifest = BackupManifest {
        format_version: BACKUP_FORMAT_VERSION,
        created_at: chrono::Utc::now().to_rfc3339(),
        driver: "sqlite".to_string(),
        database_file: BACKUP_DATABASE_FILE.to_string(),
        files_dir: BACKUP_FILES_DIR.to_string(),
        database_sha256: sha256_file(&dest_db)?,
        cas_files,
        cas_bytes,
    };
    let manifest_path = out_dir.join(BACKUP_MANIFEST_FILE);
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest)
            .map_err(|error| BackupError::Invalid(format!("serialize manifest: {error}")))?,
    )
    .map_err(|error| io_err(format!("write {}", manifest_path.display()), error))?;
    restrict_permissions(&manifest_path);
    Ok(manifest)
}

/// Restore a SQLite database + CAS from `from_dir` into the configured target
/// paths (clean target expected). Verifies manifest digest and DB integrity.
pub async fn run_restore(
    config: &AppConfig,
    from_dir: &Path,
) -> Result<BackupManifest, BackupError> {
    let driver = config
        .db_driver()
        .map_err(|error| BackupError::Invalid(format!("invalid config: {error}")))?;
    if driver != DbDriver::Sqlite {
        return Err(BackupError::UnsupportedDriver(config.db.driver.clone()));
    }
    let manifest_path = from_dir.join(BACKUP_MANIFEST_FILE);
    let manifest_text = std::fs::read_to_string(&manifest_path)
        .map_err(|error| io_err(format!("read {}", manifest_path.display()), error))?;
    let manifest: BackupManifest = serde_json::from_str(&manifest_text)
        .map_err(|error| BackupError::Invalid(format!("invalid manifest.json: {error}")))?;
    if manifest.format_version != BACKUP_FORMAT_VERSION {
        return Err(BackupError::Invalid(format!(
            "unsupported backup format version {} (expected {BACKUP_FORMAT_VERSION})",
            manifest.format_version
        )));
    }
    let backup_db = from_dir.join(&manifest.database_file);
    let actual_sha = sha256_file(&backup_db)?;
    if actual_sha != manifest.database_sha256 {
        return Err(BackupError::Invalid(format!(
            "database checksum mismatch for {}",
            backup_db.display()
        )));
    }
    let target_db = PathBuf::from(&config.db.sqlite.path);
    restore_sqlite(&backup_db, &target_db).await?;

    let backup_cas_dir = from_dir.join(&manifest.files_dir);
    let target_files = PathBuf::from(&config.files_dir);
    restore_cas(&backup_cas_dir, &target_files)?;
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_roundtrip_and_error_display() {
        let manifest = BackupManifest {
            format_version: BACKUP_FORMAT_VERSION,
            created_at: "2026-12-18T00:00:00Z".into(),
            driver: "sqlite".into(),
            database_file: BACKUP_DATABASE_FILE.into(),
            files_dir: BACKUP_FILES_DIR.into(),
            database_sha256: "00".repeat(32),
            cas_files: 2,
            cas_bytes: 42,
        };
        let text = serde_json::to_string(&manifest).unwrap();
        let parsed: BackupManifest = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed, manifest);
        let err = BackupError::UnsupportedDriver("postgres".into()).to_string();
        assert!(
            err.contains("pg_dump") && err.contains("mysqldump"),
            "{err}"
        );
        let err = BackupError::Invalid("bad".into()).to_string();
        assert!(err.contains("bad"));
    }
}
