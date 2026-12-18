//! Offline backup and restore for the SQLite backend and the local CAS
//! (task 28, release hardening; hardened after review).
//!
//! - SQLite: a consistent standalone snapshot via `VACUUM INTO`, verified
//!   with `PRAGMA integrity_check` and SHA-256.
//! - CAS: every regular file under `files_dir` is copied preserving relative
//!   paths; symlinks are rejected. Logs are deliberately never copied.
//! - `manifest.json` (format v2) pins the database digest and the complete CAS
//!   file list (`path`, `size_bytes`, `sha256`). Restore validates the manifest
//!   and every backup file, stages DB + CAS beside the target, then publishes
//!   both atomically without overwriting existing data.
//! - Backup output directories use owner-only permissions (directories 0700,
//!   files 0600) and `out_dir` must be absent or empty; a new backup never
//!   merges stale CAS files into an old backup.
//! - PostgreSQL/MySQL: no live drivers are assumed here; the CLI returns a
//!   clear error and the documented `pg_dump`/`mysqldump` commands are used
//!   instead (see README / `.doc/state/release-hardening.md`).

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Connection as _;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};

use crate::config::{AppConfig, DbDriver};

pub const BACKUP_FORMAT_VERSION: u32 = 2;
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

fn invalid(message: impl Into<String>) -> BackupError {
    BackupError::Invalid(message.into())
}

/// One CAS object pinned by `manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCasFile {
    /// Relative path using `/` separators (validated: no absolute, `..`,
    /// backslash, symlink or non-regular entry).
    pub path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: u32,
    pub created_at: String,
    pub driver: String,
    pub database_file: String,
    pub files_dir: String,
    pub database_sha256: String,
    pub cas_files: Vec<BackupCasFile>,
    pub cas_bytes: u64,
}

fn sha256_file(path: &Path) -> Result<String, BackupError> {
    let mut file =
        File::open(path).map_err(|error| io_err(format!("open {}", path.display()), error))?;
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

fn restrict_file_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn restrict_dir_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Validate a manifest-relative path (used only inside backup/restore paths).
fn validate_relative_path(raw: &str) -> Result<PathBuf, BackupError> {
    if raw.is_empty()
        || raw.contains('\0')
        || raw.contains('\\')
        || raw.contains("//")
        || raw.contains(':')
    {
        return Err(invalid(format!("unsafe relative path '{raw}'")));
    }
    let path = Path::new(raw);
    if path.is_absolute() {
        return Err(invalid(format!("absolute path is not allowed: '{raw}'")));
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) if !part.is_empty() => normalized.push(part),
            _ => {
                return Err(invalid(format!(
                    "path escapes the backup directory or has unsafe components: '{raw}'"
                )));
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        return Err(invalid("empty relative path"));
    }
    Ok(normalized)
}

fn relative_path_string(relative: &Path) -> Result<String, BackupError> {
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => {
                let text = part
                    .to_str()
                    .ok_or_else(|| invalid("non-UTF-8 CAS path is not supported"))?;
                if text.is_empty() {
                    return Err(invalid("empty path component"));
                }
                parts.push(text);
            }
            _ => {
                return Err(invalid(format!(
                    "unsafe relative path '{}'",
                    relative.display()
                )));
            }
        }
    }
    if parts.is_empty() {
        return Err(invalid("empty relative path"));
    }
    Ok(parts.join("/"))
}

fn ensure_regular_file_no_symlink(path: &Path, label: &str) -> Result<fs::Metadata, BackupError> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_err(format!("stat {label} {}", path.display()), error))?;
    if metadata.file_type().is_symlink() {
        return Err(invalid(format!(
            "{label} must not be a symlink: {}",
            path.display()
        )));
    }
    if !metadata.is_file() {
        return Err(invalid(format!(
            "{label} must be a regular file: {}",
            path.display()
        )));
    }
    Ok(metadata)
}

fn ensure_dir_no_symlink(path: &Path, label: &str) -> Result<fs::Metadata, BackupError> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| io_err(format!("stat {label} {}", path.display()), error))?;
    if metadata.file_type().is_symlink() {
        return Err(invalid(format!(
            "{label} must not be a symlink: {}",
            path.display()
        )));
    }
    if !metadata.is_dir() {
        return Err(invalid(format!(
            "{label} must be a directory: {}",
            path.display()
        )));
    }
    Ok(metadata)
}

/// Canonicalize `candidate` and require that it stays under `canonical_base`.
fn canonical_contained(
    canonical_base: &Path,
    candidate: &Path,
    label: &str,
) -> Result<PathBuf, BackupError> {
    let canonical = fs::canonicalize(candidate).map_err(|error| {
        io_err(
            format!("canonicalize {label} {}", candidate.display()),
            error,
        )
    })?;
    if !canonical.starts_with(canonical_base) {
        return Err(invalid(format!(
            "{label} escapes the backup directory: {}",
            candidate.display()
        )));
    }
    Ok(canonical)
}

fn create_private_dir(path: &Path) -> Result<(), BackupError> {
    match fs::create_dir(path) {
        Ok(()) => {
            restrict_dir_permissions(path);
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(path)
                .map_err(|error| io_err(format!("stat {}", path.display()), error))?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(invalid(format!(
                    "expected directory (not symlink): {}",
                    path.display()
                )));
            }
            restrict_dir_permissions(path);
            Ok(())
        }
        Err(error) => Err(io_err(format!("create {}", path.display()), error)),
    }
}

/// Create nested directories under `root` for a manifest-relative parent.
fn create_private_parents(root: &Path, relative_file: &Path) -> Result<(), BackupError> {
    let Some(parent) = relative_file.parent() else {
        return Ok(());
    };
    let mut current = root.to_path_buf();
    for component in parent.components() {
        let Component::Normal(part) = component else {
            return Err(invalid(format!(
                "unsafe relative path '{}'",
                relative_file.display()
            )));
        };
        current.push(part);
        create_private_dir(&current)?;
    }
    Ok(())
}

/// Scan a directory tree (regular files only), rejecting any symlink,
/// non-regular entry or escape from `root`.
fn scan_regular_tree(root: &Path, context: &str) -> Result<Vec<BackupCasFile>, BackupError> {
    ensure_dir_no_symlink(root, context)?;
    let canonical_root = fs::canonicalize(root)
        .map_err(|error| io_err(format!("canonicalize {context} {}", root.display()), error))?;

    fn walk(
        dir: &Path,
        root: &Path,
        canonical_root: &Path,
        out: &mut Vec<BackupCasFile>,
        context: &str,
    ) -> Result<(), BackupError> {
        let entries = fs::read_dir(dir)
            .map_err(|error| io_err(format!("read dir {}", dir.display()), error))?;
        for entry in entries {
            let entry = entry
                .map_err(|error| io_err(format!("read dir entry in {}", dir.display()), error))?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)
                .map_err(|error| io_err(format!("stat {}", path.display()), error))?;
            if metadata.file_type().is_symlink() {
                return Err(invalid(format!(
                    "{context}: symlink is not allowed: {}",
                    path.display()
                )));
            }
            if metadata.is_dir() {
                canonical_contained(canonical_root, &path, context)?;
                walk(&path, root, canonical_root, out, context)?;
            } else if metadata.is_file() {
                canonical_contained(canonical_root, &path, context)?;
                let relative = path.strip_prefix(root).map_err(|error| {
                    invalid(format!("strip prefix {}: {error}", path.display()))
                })?;
                let rel_string = relative_path_string(relative)?;
                let sha256 = sha256_file(&path)?;
                out.push(BackupCasFile {
                    path: rel_string,
                    size_bytes: metadata.len(),
                    sha256,
                });
            } else {
                return Err(invalid(format!(
                    "{context}: unsupported file type: {}",
                    path.display()
                )));
            }
        }
        Ok(())
    }

    let mut out = Vec::new();
    walk(root, root, &canonical_root, &mut out, context)?;
    out.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(out)
}

fn copy_file_checked(
    source: &Path,
    dest: &Path,
    expected_size: u64,
    expected_sha256: &str,
    context: &str,
) -> Result<(), BackupError> {
    ensure_regular_file_no_symlink(source, context)?;
    let mut input = File::open(source)
        .map_err(|error| io_err(format!("open {} for {context}", source.display()), error))?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dest)
        .map_err(|error| io_err(format!("create {}", dest.display()), error))?;
    restrict_file_permissions(dest);
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = input
            .read(&mut buffer)
            .map_err(|error| io_err(format!("read {}", source.display()), error))?;
        if read == 0 {
            break;
        }
        output
            .write_all(&buffer[..read])
            .map_err(|error| io_err(format!("write {}", dest.display()), error))?;
        hasher.update(&buffer[..read]);
        total = total.saturating_add(read as u64);
    }
    output
        .sync_all()
        .map_err(|error| io_err(format!("sync {}", dest.display()), error))?;
    let actual_sha = hex::encode(hasher.finalize());
    if total != expected_size || actual_sha != expected_sha256 {
        return Err(invalid(format!(
            "{context}: source {} changed or failed checksum verification (size {total}/{expected_size}, sha256 {actual_sha}/{expected_sha256})",
            source.display()
        )));
    }
    Ok(())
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
        return Err(invalid(format!(
            "SQLite integrity_check failed for {}: {}",
            path.display(),
            result
        )));
    }
    Ok(())
}

/// Create a consistent standalone SQLite snapshot at `dest_path` using
/// `VACUUM INTO`, then verify integrity. Publication is a single atomic
/// `rename` of the verified temp file (no pre-delete of an existing target).
pub async fn backup_sqlite(db_path: &Path, dest_path: &Path) -> Result<(), BackupError> {
    ensure_regular_file_no_symlink(db_path, "source database")?;
    let parent = dest_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
    let temp_path = parent.join(format!(
        ".{}.{}.tmp",
        dest_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_DATABASE_FILE),
        crate::new_ulid()
    ));

    let mut connection = connect_sqlite(db_path, false).await?;
    let bind_path = temp_path.to_string_lossy().into_owned();
    let result = sqlx::query("VACUUM INTO ?")
        .bind(bind_path)
        .execute(&mut connection)
        .await;
    let _ = connection.close().await;
    if let Err(error) = result {
        let _ = fs::remove_file(&temp_path);
        return Err(BackupError::Sqlx(error));
    }
    restrict_file_permissions(&temp_path);
    if let Err(error) = integrity_check(&temp_path).await {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }
    if let Err(error) = fs::rename(&temp_path, dest_path) {
        let _ = fs::remove_file(&temp_path);
        return Err(io_err(format!("publish {}", dest_path.display()), error));
    }
    Ok(())
}

fn ensure_empty_or_absent_dir(path: &Path, label: &str) -> Result<bool, BackupError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(invalid(format!(
                    "{label} must be a directory (not symlink): {}",
                    path.display()
                )));
            }
            let mut entries = fs::read_dir(path)
                .map_err(|error| io_err(format!("read dir {}", path.display()), error))?;
            if entries.next().is_some() {
                return Err(invalid(format!(
                    "{label} must be empty: {}",
                    path.display()
                )));
            }
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_err(format!("stat {label} {}", path.display()), error)),
    }
}

fn scan_optional_cas_source(source: &Path) -> Result<Vec<BackupCasFile>, BackupError> {
    match fs::symlink_metadata(source) {
        Ok(_) => scan_regular_tree(source, "CAS source"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(io_err(
            format!("stat CAS source {}", source.display()),
            error,
        )),
    }
}

fn stage_cas_files(
    source_root: &Path,
    entries: &[BackupCasFile],
    staging_dir: &Path,
) -> Result<(), BackupError> {
    create_private_dir(staging_dir)?;
    for entry in entries {
        let relative = validate_relative_path(&entry.path)?;
        let source = source_root.join(&relative);
        let dest = staging_dir.join(&relative);
        create_private_parents(staging_dir, &relative)?;
        copy_file_checked(
            &source,
            &dest,
            entry.size_bytes,
            &entry.sha256,
            "CAS backup",
        )?;
    }
    // Re-scan the staged tree and require an exact manifest match (no extras).
    let staged = scan_regular_tree(staging_dir, "staged CAS backup")?;
    if staged != entries {
        return Err(invalid(
            "staged CAS backup does not match the manifest file list",
        ));
    }
    Ok(())
}

/// Copy the CAS directory tree (`files_dir`) into a clean `dest_dir`,
/// rejecting symlinks and overwriting. Returns `(files, bytes)`.
pub fn backup_cas(files_dir: &Path, dest_dir: &Path) -> Result<(usize, u64), BackupError> {
    let existed_empty = ensure_empty_or_absent_dir(dest_dir, "CAS backup destination")?;
    let entries = scan_optional_cas_source(files_dir)?;
    let parent = dest_dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
    let staging = parent.join(format!(
        ".{}.{}.tmp",
        dest_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_FILES_DIR),
        crate::new_ulid()
    ));
    let result = (|| {
        stage_cas_files(files_dir, &entries, &staging)?;
        if existed_empty {
            fs::remove_dir(dest_dir)
                .map_err(|error| io_err(format!("remove {}", dest_dir.display()), error))?;
        }
        fs::rename(&staging, dest_dir)
            .map_err(|error| io_err(format!("publish {}", dest_dir.display()), error))
    })();
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }
    let bytes = entries.iter().map(|entry| entry.size_bytes).sum();
    Ok((entries.len(), bytes))
}

/// Validate a backup directory and return its canonical path, manifest and
/// verified DB/CAS paths + actual CAS file list. Nothing is copied or
/// published here; any tampering (path escape, symlink, missing/extra file,
/// changed bytes/size, bad manifest) fails before the target is touched.
async fn validate_backup(
    from_dir: &Path,
) -> Result<(PathBuf, BackupManifest, PathBuf, PathBuf), BackupError> {
    ensure_dir_no_symlink(from_dir, "backup directory")?;
    let canonical_from = fs::canonicalize(from_dir).map_err(|error| {
        io_err(
            format!("canonicalize backup dir {}", from_dir.display()),
            error,
        )
    })?;

    let manifest_path = canonical_from.join(BACKUP_MANIFEST_FILE);
    ensure_regular_file_no_symlink(&manifest_path, "manifest")?;
    canonical_contained(&canonical_from, &manifest_path, "manifest")?;
    let manifest_text = fs::read_to_string(&manifest_path)
        .map_err(|error| io_err(format!("read {}", manifest_path.display()), error))?;
    let manifest: BackupManifest = serde_json::from_str(&manifest_text)
        .map_err(|error| invalid(format!("invalid manifest.json: {error}")))?;
    if manifest.format_version != BACKUP_FORMAT_VERSION {
        return Err(invalid(format!(
            "unsupported backup format version {} (expected {BACKUP_FORMAT_VERSION})",
            manifest.format_version
        )));
    }
    if manifest.driver != "sqlite" {
        return Err(invalid(format!(
            "manifest driver '{}' is not supported by this restore",
            manifest.driver
        )));
    }
    if manifest.database_file != BACKUP_DATABASE_FILE {
        return Err(invalid(format!(
            "unsafe manifest database_file '{}' (expected '{BACKUP_DATABASE_FILE}')",
            manifest.database_file
        )));
    }
    if manifest.files_dir != BACKUP_FILES_DIR {
        return Err(invalid(format!(
            "unsafe manifest files_dir '{}' (expected '{BACKUP_FILES_DIR}')",
            manifest.files_dir
        )));
    }
    if !is_sha256_hex(&manifest.database_sha256) {
        return Err(invalid(
            "manifest database_sha256 is not lowercase SHA-256 hex",
        ));
    }

    let mut seen = BTreeMap::new();
    let mut total = 0u64;
    for entry in &manifest.cas_files {
        validate_relative_path(&entry.path)?;
        if !is_sha256_hex(&entry.sha256) {
            return Err(invalid(format!(
                "manifest CAS entry '{}' has invalid sha256",
                entry.path
            )));
        }
        if seen.insert(entry.path.clone(), entry.clone()).is_some() {
            return Err(invalid(format!(
                "manifest contains duplicate CAS path '{}'",
                entry.path
            )));
        }
        total = total
            .checked_add(entry.size_bytes)
            .ok_or_else(|| invalid("manifest CAS byte total overflows u64"))?;
    }
    if total != manifest.cas_bytes {
        return Err(invalid(format!(
            "manifest CAS byte total {} does not match file sizes {}",
            manifest.cas_bytes, total
        )));
    }

    let backup_db = canonical_from.join(BACKUP_DATABASE_FILE);
    ensure_regular_file_no_symlink(&backup_db, "backup database")?;
    canonical_contained(&canonical_from, &backup_db, "backup database")?;
    let actual_db_sha = sha256_file(&backup_db)?;
    if actual_db_sha != manifest.database_sha256 {
        return Err(invalid(format!(
            "database checksum mismatch for {}",
            backup_db.display()
        )));
    }
    integrity_check(&backup_db).await?;

    let backup_cas_dir = canonical_from.join(BACKUP_FILES_DIR);
    ensure_dir_no_symlink(&backup_cas_dir, "backup CAS directory")?;
    canonical_contained(&canonical_from, &backup_cas_dir, "backup CAS directory")?;
    let actual_files = scan_regular_tree(&backup_cas_dir, "backup CAS")?;
    let actual_map: BTreeMap<String, BackupCasFile> = actual_files
        .iter()
        .cloned()
        .map(|entry| (entry.path.clone(), entry))
        .collect();
    if actual_map.len() != actual_files.len() {
        return Err(invalid("backup CAS contains duplicate relative paths"));
    }
    for (path, expected) in &seen {
        let Some(actual) = actual_map.get(path) else {
            return Err(invalid(format!(
                "backup CAS is missing manifest file '{path}'"
            )));
        };
        if actual.size_bytes != expected.size_bytes || actual.sha256 != expected.sha256 {
            return Err(invalid(format!(
                "backup CAS file '{path}' does not match manifest size/sha256"
            )));
        }
    }
    for path in actual_map.keys() {
        if !seen.contains_key(path) {
            return Err(invalid(format!(
                "backup CAS contains unlisted extra file '{path}'"
            )));
        }
    }
    Ok((canonical_from, manifest, backup_db, backup_cas_dir))
}

struct CreatedDirs(Vec<PathBuf>);

impl CreatedDirs {
    fn ensure_parent(&mut self, path: &Path) -> Result<PathBuf, BackupError> {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut missing = Vec::new();
        let mut current = Some(parent);
        while let Some(dir) = current {
            if dir.as_os_str().is_empty() {
                break;
            }
            match fs::symlink_metadata(dir) {
                Ok(metadata) => {
                    if metadata.file_type().is_symlink() || !metadata.is_dir() {
                        return Err(invalid(format!(
                            "target parent is not a directory (or is symlink): {}",
                            dir.display()
                        )));
                    }
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(dir.to_path_buf());
                    current = dir.parent();
                }
                Err(error) => {
                    return Err(io_err(
                        format!("stat target parent {}", dir.display()),
                        error,
                    ));
                }
            }
        }
        for dir in missing.iter().rev() {
            fs::create_dir(dir)
                .map_err(|error| io_err(format!("create {}", dir.display()), error))?;
            restrict_dir_permissions(dir);
            self.0.push(dir.clone());
        }
        Ok(parent.to_path_buf())
    }

    fn cleanup(self) {
        for dir in self.0.into_iter().rev() {
            let _ = fs::remove_dir(dir);
        }
    }
}

fn check_restore_targets(target_db: &Path, target_files: &Path) -> Result<bool, BackupError> {
    if target_db.as_os_str().is_empty() || target_files.as_os_str().is_empty() {
        return Err(invalid("target database and files_dir must not be empty"));
    }
    if target_db == target_files
        || target_db.starts_with(target_files)
        || target_files.starts_with(target_db)
    {
        return Err(invalid(format!(
            "target database {} and files_dir {} must not overlap",
            target_db.display(),
            target_files.display()
        )));
    }
    match fs::symlink_metadata(target_db) {
        Ok(_) => {
            return Err(invalid(format!(
                "target database already exists (restore requires a clean location): {}",
                target_db.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(io_err(
                format!("stat target database {}", target_db.display()),
                error,
            ));
        }
    }
    ensure_empty_or_absent_dir(target_files, "target files_dir")
}

struct RestoreStage {
    created_dirs: CreatedDirs,
    temp_db: Option<PathBuf>,
    temp_cas: Option<PathBuf>,
    published_files: Option<PathBuf>,
    recreate_empty_files: Option<PathBuf>,
    committed: bool,
}

impl RestoreStage {
    fn new(created_dirs: CreatedDirs) -> Self {
        Self {
            created_dirs,
            temp_db: None,
            temp_cas: None,
            published_files: None,
            recreate_empty_files: None,
            committed: false,
        }
    }
}

impl Drop for RestoreStage {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if let Some(path) = self.temp_db.take() {
            let _ = fs::remove_file(path);
        }
        if let Some(path) = self.temp_cas.take() {
            let _ = fs::remove_dir_all(path);
        }
        if let Some(path) = self.published_files.take() {
            let _ = fs::remove_dir_all(&path);
        }
        if let Some(path) = self.recreate_empty_files.take()
            && !path.exists()
        {
            let _ = fs::create_dir(&path);
        }
        let created = std::mem::take(&mut self.created_dirs.0);
        for dir in created.into_iter().rev() {
            let _ = fs::remove_dir(dir);
        }
    }
}

/// Restore a SQLite backup file to `target_path` on a clean location.
/// Verifies no-symlink + integrity + clean target, stages a copy beside the
/// target and publishes it with a no-clobber hard link (atomic replace would
/// overwrite a concurrently created DB; restore must never clobber).
pub async fn restore_sqlite(backup_path: &Path, target_path: &Path) -> Result<(), BackupError> {
    let metadata = ensure_regular_file_no_symlink(backup_path, "backup database")?;
    integrity_check(backup_path).await?;
    match fs::symlink_metadata(target_path) {
        Ok(_) => {
            return Err(invalid(format!(
                "target database already exists (restore requires a clean location): {}",
                target_path.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(io_err(
                format!("stat target database {}", target_path.display()),
                error,
            ));
        }
    }
    let mut created_dirs = CreatedDirs(Vec::new());
    let parent = created_dirs.ensure_parent(target_path)?;
    let temp_path = parent.join(format!(
        ".{}.{}.restore.tmp",
        target_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_DATABASE_FILE),
        crate::new_ulid()
    ));
    let result = (|| -> Result<(), BackupError> {
        let sha = sha256_file(backup_path)?;
        copy_file_checked(
            backup_path,
            &temp_path,
            metadata.len(),
            &sha,
            "database restore",
        )?;
        Ok(())
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temp_path);
        created_dirs.cleanup();
        return Err(error);
    }
    if let Err(error) = integrity_check(&temp_path).await {
        let _ = fs::remove_file(&temp_path);
        created_dirs.cleanup();
        return Err(error);
    }
    if let Err(error) = fs::hard_link(&temp_path, target_path) {
        let _ = fs::remove_file(&temp_path);
        created_dirs.cleanup();
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            invalid(format!(
                "target database already exists (restore requires a clean location): {}",
                target_path.display()
            ))
        } else {
            io_err(format!("publish {}", target_path.display()), error)
        });
    }
    let _ = fs::remove_file(&temp_path);
    Ok(())
}

/// Restore CAS files from a validated backup directory into a clean
/// `files_dir` (absent or empty), staging and verifying before publication.
pub fn restore_cas(source_dir: &Path, files_dir: &Path) -> Result<(usize, u64), BackupError> {
    let entries = scan_regular_tree(source_dir, "backup CAS")?;
    let existed_empty = ensure_empty_or_absent_dir(files_dir, "target files_dir")?;
    let mut created_dirs = CreatedDirs(Vec::new());
    let parent = created_dirs.ensure_parent(files_dir)?;
    let staging = parent.join(format!(
        ".{}.{}.restore.tmp",
        files_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_FILES_DIR),
        crate::new_ulid()
    ));
    let result = (|| -> Result<(), BackupError> {
        stage_cas_files(source_dir, &entries, &staging)?;
        if existed_empty {
            fs::remove_dir(files_dir)
                .map_err(|error| io_err(format!("remove {}", files_dir.display()), error))?;
        }
        fs::rename(&staging, files_dir)
            .map_err(|error| io_err(format!("publish {}", files_dir.display()), error))
    })();
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&staging);
        if existed_empty && !files_dir.exists() {
            let _ = fs::create_dir(files_dir);
            restrict_dir_permissions(files_dir);
        }
        created_dirs.cleanup();
        return Err(error);
    }
    let bytes = entries.iter().map(|entry| entry.size_bytes).sum();
    Ok((entries.len(), bytes))
}

/// Back up the configured SQLite database and CAS into a new/empty `out_dir`
/// atomically: everything is built, verified and permissioned in a sibling
/// staging directory, then the whole directory is renamed into place. An
/// existing non-empty `out_dir` is rejected before any modification, so a
/// new backup never mixes stale CAS files with a fresh manifest.
pub async fn run_backup(config: &AppConfig, out_dir: &Path) -> Result<BackupManifest, BackupError> {
    let driver = config
        .db_driver()
        .map_err(|error| BackupError::Invalid(format!("invalid config: {error}")))?;
    if driver != DbDriver::Sqlite {
        return Err(BackupError::UnsupportedDriver(config.db.driver.clone()));
    }
    let out_existed_empty = ensure_empty_or_absent_dir(out_dir, "backup output directory")?;
    let parent = out_dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|error| io_err(format!("create {}", parent.display()), error))?;
    let staging = parent.join(format!(
        ".{}.{}.tmp",
        out_dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("backup"),
        crate::new_ulid()
    ));
    create_private_dir(&staging)?;

    let result = async {
        let db_path = PathBuf::from(&config.db.sqlite.path);
        let staging_db = staging.join(BACKUP_DATABASE_FILE);
        backup_sqlite(&db_path, &staging_db).await?;
        let database_sha256 = sha256_file(&staging_db)?;

        let files_dir = PathBuf::from(&config.files_dir);
        let entries = scan_optional_cas_source(&files_dir)?;
        let staging_files = staging.join(BACKUP_FILES_DIR);
        stage_cas_files(&files_dir, &entries, &staging_files)?;
        let cas_bytes = entries
            .iter()
            .try_fold(0u64, |total, entry| total.checked_add(entry.size_bytes))
            .ok_or_else(|| invalid("CAS byte total overflows u64"))?;
        let manifest = BackupManifest {
            format_version: BACKUP_FORMAT_VERSION,
            created_at: chrono::Utc::now().to_rfc3339(),
            driver: "sqlite".to_string(),
            database_file: BACKUP_DATABASE_FILE.to_string(),
            files_dir: BACKUP_FILES_DIR.to_string(),
            database_sha256,
            cas_files: entries,
            cas_bytes,
        };
        let manifest_path = staging.join(BACKUP_MANIFEST_FILE);
        let bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|error| invalid(format!("serialize manifest: {error}")))?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&manifest_path)
            .map_err(|error| io_err(format!("create {}", manifest_path.display()), error))?;
        restrict_file_permissions(&manifest_path);
        file.write_all(&bytes)
            .map_err(|error| io_err(format!("write {}", manifest_path.display()), error))?;
        file.sync_all()
            .map_err(|error| io_err(format!("sync {}", manifest_path.display()), error))?;
        drop(file);
        Ok::<_, BackupError>(manifest)
    }
    .await;

    let manifest = match result {
        Ok(manifest) => manifest,
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(error);
        }
    };
    if out_existed_empty {
        fs::remove_dir(out_dir).map_err(|error| {
            let _ = fs::remove_dir_all(&staging);
            io_err(format!("remove {}", out_dir.display()), error)
        })?;
    }
    if let Err(error) = fs::rename(&staging, out_dir) {
        let _ = fs::remove_dir_all(&staging);
        if out_existed_empty && !out_dir.exists() {
            let _ = fs::create_dir(out_dir);
            restrict_dir_permissions(out_dir);
        }
        return Err(io_err(format!("publish {}", out_dir.display()), error));
    }
    Ok(manifest)
}

/// Restore a SQLite database + CAS from a backup directory into clean target
/// paths. All manifest/CAS/DB checks and staging happen before either target
/// is published; if publication of the second item fails the first is rolled
/// back, so no partial DB-without-CAS state is left behind.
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
    let (canonical_from, manifest, backup_db, backup_cas_dir) = validate_backup(from_dir).await?;
    if !canonical_from.is_dir() {
        return Err(invalid("backup directory disappeared during validation"));
    }

    let target_db = PathBuf::from(&config.db.sqlite.path);
    let target_files = PathBuf::from(&config.files_dir);
    let files_existed_empty = check_restore_targets(&target_db, &target_files)?;

    let mut created_dirs = CreatedDirs(Vec::new());
    let db_parent = created_dirs.ensure_parent(&target_db)?;
    let files_parent = created_dirs.ensure_parent(&target_files)?;
    let stage = RestoreStage::new(created_dirs);

    let staging_db = db_parent.join(format!(
        ".{}.{}.restore.tmp",
        target_db
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_DATABASE_FILE),
        crate::new_ulid()
    ));
    let staging_files = files_parent.join(format!(
        ".{}.{}.restore.tmp",
        target_files
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(BACKUP_FILES_DIR),
        crate::new_ulid()
    ));
    let mut stage = stage;
    stage.temp_db = Some(staging_db.clone());
    stage.temp_cas = Some(staging_files.clone());
    if files_existed_empty {
        stage.recreate_empty_files = Some(target_files.clone());
    }

    // Stage + verify DB.
    let db_meta = ensure_regular_file_no_symlink(&backup_db, "backup database")?;
    copy_file_checked(
        &backup_db,
        &staging_db,
        db_meta.len(),
        &manifest.database_sha256,
        "database restore",
    )?;
    integrity_check(&staging_db).await?;
    if sha256_file(&staging_db)? != manifest.database_sha256 {
        return Err(invalid("staged database checksum mismatch"));
    }
    // Re-check backup CAS against manifest right before copying (the backup
    // directory is still validated by scan below too).
    let staged_entries = scan_regular_tree(&backup_cas_dir, "backup CAS")?;
    if staged_entries != manifest.cas_files {
        return Err(invalid(
            "backup CAS changed after validation (manifest mismatch)",
        ));
    }
    // Stage + verify CAS.
    stage_cas_files(&backup_cas_dir, &manifest.cas_files, &staging_files)?;
    let staged_entries = scan_regular_tree(&staging_files, "staged CAS restore")?;
    if staged_entries != manifest.cas_files {
        return Err(invalid("staged CAS does not match the manifest"));
    }
    let actual_bytes: u64 = manifest
        .cas_files
        .iter()
        .try_fold(0u64, |total, entry| total.checked_add(entry.size_bytes))
        .ok_or_else(|| invalid("staged CAS byte total overflows u64"))?;
    if actual_bytes != manifest.cas_bytes {
        return Err(invalid("staged CAS byte total mismatch"));
    }

    // Publish CAS dir first (clean target: absent or empty).
    if files_existed_empty {
        // Linux rename(dir, empty_dir) replaces it atomically; if a platform
        // refuses, remove the empty placeholder and rename.
        if let Err(error) = fs::rename(&staging_files, &target_files) {
            if error.kind() == std::io::ErrorKind::AlreadyExists
                || error.kind() == std::io::ErrorKind::DirectoryNotEmpty
            {
                fs::remove_dir(&target_files)
                    .map_err(|error| io_err(format!("remove {}", target_files.display()), error))?;
                fs::rename(&staging_files, &target_files).map_err(|error| {
                    io_err(format!("publish {}", target_files.display()), error)
                })?;
            } else {
                return Err(io_err(format!("publish {}", target_files.display()), error));
            }
        }
    } else {
        fs::rename(&staging_files, &target_files)
            .map_err(|error| io_err(format!("publish {}", target_files.display()), error))?;
    }
    stage.temp_cas = None;
    stage.published_files = Some(target_files.clone());

    // Publish DB without clobber (hard_link is atomic and fails on existing).
    if let Err(error) = fs::hard_link(&staging_db, &target_db) {
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            invalid(format!(
                "target database already exists (restore requires a clean location): {}",
                target_db.display()
            ))
        } else {
            io_err(format!("publish {}", target_db.display()), error)
        });
    }
    let _ = fs::remove_file(&staging_db);
    stage.temp_db = None;
    stage.published_files = None;
    stage.recreate_empty_files = None;
    stage.committed = true;
    // `stage` drop now leaves published targets and created parents intact.
    drop(stage);
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_manifest() -> BackupManifest {
        BackupManifest {
            format_version: BACKUP_FORMAT_VERSION,
            created_at: "2026-12-18T00:00:00Z".into(),
            driver: "sqlite".into(),
            database_file: BACKUP_DATABASE_FILE.into(),
            files_dir: BACKUP_FILES_DIR.into(),
            database_sha256: "00".repeat(32),
            cas_files: vec![BackupCasFile {
                path: "aa/bb/file.bin".into(),
                size_bytes: 42,
                sha256: "11".repeat(32),
            }],
            cas_bytes: 42,
        }
    }

    #[test]
    fn manifest_roundtrip_and_error_display() {
        let manifest = sample_manifest();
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

    #[test]
    fn relative_paths_reject_escape_absolute_and_symlink_like_components() {
        assert!(validate_relative_path("aa/bb/file.bin").is_ok());
        for bad in [
            "",
            "../outside.sqlite",
            "aa/../../etc/passwd",
            "/etc/passwd",
            "aa\\bb",
            "aa//bb",
            "./file",
            "C:/file",
        ] {
            assert!(validate_relative_path(bad).is_err(), "must reject {bad:?}");
        }
        assert!(!is_sha256_hex(&"A".repeat(64)));
        assert!(is_sha256_hex(&"a".repeat(64)));
    }
}
