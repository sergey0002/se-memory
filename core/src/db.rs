//! SQL layer (task 02): one codebase, three sqlx backends selected by
//! `db.driver` in config. SQL drivers are always compiled into the binary
//! (audit B3); only the runtime choice is configurable.
//!
//! Design (audit A2): sqlx pool types differ per backend, so [`DbPool`] is
//! an enum dispatcher, not a trait object. [`Dialect`] holds the portable
//! syntax rules (placeholders, upsert, FTS kind) used by later layers.
//! Migrations are applied in two phases per backend: `common/` then the
//! backend directory (`sqlite/`, `postgres/`, `mysql/`), tracked with
//! checksums in `_sememory_migrations`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};
use sqlx::mysql::MySqlPoolOptions;
use sqlx::postgres::PgPoolOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{MySqlPool, PgPool, SqlitePool};

use crate::config::{AppConfig, ConfigError, DbDriver, EnvLookup};

/// Default location of the migration tree (checked into the repo).
pub const DEFAULT_MIGRATIONS_DIR: &str = "core/migrations";
/// SQLite busy timeout applied to every connection.
pub const DEFAULT_SQLITE_BUSY_TIMEOUT_MS: u64 = 5000;
/// Connection pool bounds from NFR-1 (2–5 connections, no ORM caches).
pub const POOL_MIN: u32 = 2;
/// Upper bound of the connection pool (NFR-1).
pub const POOL_MAX: u32 = 5;
/// Table tracking applied migrations (common and per-backend names share
/// it; the filename tag makes names unique across phases).
pub const MIGRATIONS_TABLE: &str = "_sememory_migrations";

/// Errors of the SQL layer. No variant contains credentials or full URLs.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("config error: {0}")]
    Config(#[from] ConfigError),
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("failed to create sqlite directory {path}: {source}")]
    CreateDir {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to read migrations dir {path}: {source}")]
    ReadDir {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to read migration file {path}: {source}")]
    ReadFile {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error(
        "invalid migration filename '{0}' (expected NNNN_common_<name>.sql or NNNNNNNN_<backend>_<name>.sql)"
    )]
    InvalidMigrationName(String),
    #[error("migration '{name}' checksum mismatch: recorded {recorded}, on disk {actual}")]
    ChecksumMismatch {
        name: String,
        recorded: String,
        actual: String,
    },
    #[error("invalid upsert clause: {0}")]
    InvalidUpsert(String),
}

/// Whether a sqlx error is MySQL `ER_DUP_ENTRY` (SQLSTATE 23000, code 1062).
/// Used to turn concurrent duplicate inserts into idempotent `false` results
/// without masking foreign-key or other database errors.
pub(crate) fn is_mysql_duplicate(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database) if database.code().as_deref() == Some("1062")
    )
}

/// Portable syntax rules derived from the active backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
    MySql,
}

/// How the dialect expresses `INSERT ... ON CONFLICT` / duplicate handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertStyle {
    /// `ON CONFLICT (...) DO NOTHING` (SQLite, PostgreSQL).
    OnConflictDoNothing,
    /// `ON CONFLICT (...) DO UPDATE SET ...` (SQLite, PostgreSQL).
    OnConflictDoUpdate,
    /// `ON DUPLICATE KEY UPDATE ...` (MySQL).
    OnDuplicateKeyUpdate,
    /// MySQL has no DO NOTHING; `INSERT IGNORE` is the portable analog.
    InsertIgnore,
}

/// Full-text search engine backing [`Dialect`] (implemented in task 03).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FtsKind {
    SqliteFts5,
    PostgresTsvector,
    MySqlFulltext,
}

impl Dialect {
    pub fn from_driver(driver: DbDriver) -> Self {
        match driver {
            DbDriver::Sqlite => Dialect::Sqlite,
            DbDriver::Postgres => Dialect::Postgres,
            DbDriver::Mysql => Dialect::MySql,
        }
    }

    pub fn driver(self) -> DbDriver {
        match self {
            Dialect::Sqlite => DbDriver::Sqlite,
            Dialect::Postgres => DbDriver::Postgres,
            Dialect::MySql => DbDriver::Mysql,
        }
    }

    /// Directory name and filename tag (`sqlite`, `postgres`, `mysql`).
    pub fn backend_tag(self) -> &'static str {
        self.driver().as_str()
    }

    /// Positional placeholder for a 1-based bind index: `?` for SQLite and
    /// MySQL, `$N` for PostgreSQL.
    pub fn placeholder(self, index: usize) -> String {
        match self {
            Dialect::Postgres => format!("${index}"),
            Dialect::Sqlite | Dialect::MySql => "?".to_string(),
        }
    }

    /// Build the dialect-specific conflict clause. For PostgreSQL/SQLite
    /// `conflict_cols` are required; for MySQL they are ignored.
    pub fn upsert_clause(
        self,
        conflict_cols: &[&str],
        update_cols: &[&str],
        do_nothing: bool,
    ) -> Result<(UpsertStyle, String), DbError> {
        match self {
            Dialect::Postgres | Dialect::Sqlite => {
                if conflict_cols.is_empty() {
                    return Err(DbError::InvalidUpsert(
                        "conflict columns must not be empty".to_string(),
                    ));
                }
                if !do_nothing && update_cols.is_empty() {
                    return Err(DbError::InvalidUpsert(
                        "update columns must not be empty for DO UPDATE".to_string(),
                    ));
                }
                let cols = conflict_cols
                    .iter()
                    .map(|c| format!("\"{c}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                if do_nothing {
                    Ok((
                        UpsertStyle::OnConflictDoNothing,
                        format!("ON CONFLICT ({cols}) DO NOTHING"),
                    ))
                } else {
                    let sets = update_cols
                        .iter()
                        .map(|c| format!("\"{c}\" = excluded.\"{c}\""))
                        .collect::<Vec<_>>()
                        .join(", ");
                    Ok((
                        UpsertStyle::OnConflictDoUpdate,
                        format!("ON CONFLICT ({cols}) DO UPDATE SET {sets}"),
                    ))
                }
            }
            Dialect::MySql => {
                if do_nothing {
                    Ok((UpsertStyle::InsertIgnore, String::new()))
                } else {
                    if update_cols.is_empty() {
                        return Err(DbError::InvalidUpsert(
                            "update columns must not be empty for ON DUPLICATE KEY UPDATE"
                                .to_string(),
                        ));
                    }
                    let sets = update_cols
                        .iter()
                        .map(|c| format!("`{c}` = `new`.`{c}`"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    Ok((
                        UpsertStyle::OnDuplicateKeyUpdate,
                        format!("AS new ON DUPLICATE KEY UPDATE {sets}"),
                    ))
                }
            }
        }
    }

    /// FTS engine this backend uses in per-backend migrations (task 23).
    pub fn fts_kind(self) -> FtsKind {
        match self {
            Dialect::Sqlite => FtsKind::SqliteFts5,
            Dialect::Postgres => FtsKind::PostgresTsvector,
            Dialect::MySql => FtsKind::MySqlFulltext,
        }
    }

    /// Whether `SELECT ... FOR UPDATE SKIP LOCKED` is available (claim
    /// strategy in task 13: SQLite uses `BEGIN IMMEDIATE` instead).
    pub fn supports_skip_locked(self) -> bool {
        matches!(self, Dialect::Postgres | Dialect::MySql)
    }
}

/// Backend-specific sqlx pool wrapped in a single enum (audit A2).
#[derive(Debug, Clone)]
pub enum DbPool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
    MySql(MySqlPool),
}

impl DbPool {
    pub fn driver(&self) -> DbDriver {
        match self {
            DbPool::Sqlite(_) => DbDriver::Sqlite,
            DbPool::Postgres(_) => DbDriver::Postgres,
            DbPool::MySql(_) => DbDriver::Mysql,
        }
    }

    pub fn dialect(&self) -> Dialect {
        Dialect::from_driver(self.driver())
    }

    pub async fn close(&self) {
        match self {
            DbPool::Sqlite(pool) => pool.close().await,
            DbPool::Postgres(pool) => pool.close().await,
            DbPool::MySql(pool) => pool.close().await,
        }
    }

    /// Execute raw SQL (possibly several statements) through the enum
    /// dispatcher. Used by maintenance/bootstrap code; domain queries go
    /// through typed `sqlx::query` in their owning tasks.
    pub async fn execute_raw(&self, sql: &str) -> Result<(), DbError> {
        self.execute(sql).await
    }

    /// Thin enum-dispatch seam for parameterless statements.
    pub async fn execute(&self, sql: &str) -> Result<(), DbError> {
        match self {
            DbPool::Sqlite(pool) => {
                sqlx::raw_sql(sql).execute(pool).await?;
            }
            DbPool::Postgres(pool) => {
                sqlx::raw_sql(sql).execute(pool).await?;
            }
            DbPool::MySql(pool) => {
                sqlx::raw_sql(sql).execute(pool).await?;
            }
        }
        Ok(())
    }

    /// Thin enum-dispatch seam for a single integer scalar (health checks,
    /// counts). Typed domain queries live in their owning tasks.
    pub async fn fetch(&self, sql: &str) -> Result<i64, DbError> {
        match self {
            DbPool::Sqlite(pool) => Ok(sqlx::query_scalar::<_, i64>(sql).fetch_one(pool).await?),
            DbPool::Postgres(pool) => Ok(sqlx::query_scalar::<_, i64>(sql).fetch_one(pool).await?),
            DbPool::MySql(pool) => Ok(sqlx::query_scalar::<_, i64>(sql).fetch_one(pool).await?),
        }
    }
}

/// Driver-level operations seam (audit A2): the pool stays an enum, this
/// trait only exposes backend-independent operations used by higher layers.
#[allow(async_fn_in_trait)]
pub trait SqlDriver {
    fn dialect(&self) -> Dialect;
    async fn migrate(&self, migrations_dir: &Path) -> Result<Vec<String>, DbError>;
}

impl SqlDriver for DbPool {
    fn dialect(&self) -> Dialect {
        DbPool::dialect(self)
    }

    async fn migrate(&self, migrations_dir: &Path) -> Result<Vec<String>, DbError> {
        migrate(self, migrations_dir).await
    }
}

/// Clamp the configured pool size to the NFR-1 budget of 2–5 connections.
pub fn effective_pool_size(requested: u32) -> u32 {
    requested.clamp(POOL_MIN, POOL_MAX)
}

fn default_env_lookup(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// Connect using the real process environment for `*_env` secrets.
pub async fn connect(config: &AppConfig) -> Result<DbPool, DbError> {
    connect_with_env(config, &default_env_lookup).await
}

/// Connect using an injected environment lookup (testable without
/// mutating the global process environment).
pub async fn connect_with_env(
    config: &AppConfig,
    lookup: EnvLookup<'_>,
) -> Result<DbPool, DbError> {
    match config.db_driver()? {
        DbDriver::Sqlite => connect_sqlite(config).await,
        DbDriver::Postgres => {
            let url = require_db_url(config, lookup)?;
            let pool_size = effective_pool_size(
                config
                    .db
                    .postgres
                    .as_ref()
                    .map(|c| c.pool)
                    .unwrap_or(POOL_MAX),
            );
            let pool = PgPoolOptions::new()
                .max_connections(pool_size)
                .after_connect(|conn, _meta| {
                    Box::pin(async move {
                        // Connection init seam (audit A7): verifies the
                        // connection is usable immediately after connect.
                        sqlx::query("SELECT 1")
                            .execute(&mut *conn)
                            .await
                            .map(|_| ())
                    })
                })
                .connect(&url)
                .await?;
            Ok(DbPool::Postgres(pool))
        }
        DbDriver::Mysql => {
            let url = require_db_url(config, lookup)?;
            let pool_size =
                effective_pool_size(config.db.mysql.as_ref().map(|c| c.pool).unwrap_or(POOL_MAX));
            let pool = MySqlPoolOptions::new()
                .max_connections(pool_size)
                .after_connect(|_conn, _meta| Box::pin(async move { Ok(()) }))
                .connect(&url)
                .await?;
            Ok(DbPool::MySql(pool))
        }
    }
}

fn require_db_url(config: &AppConfig, lookup: EnvLookup<'_>) -> Result<String, DbError> {
    match config.db_url(lookup)? {
        Some(url) => Ok(url),
        None => Err(DbError::Config(ConfigError::MissingEnv(
            "database URL".to_string(),
        ))),
    }
}

async fn connect_sqlite(config: &AppConfig) -> Result<DbPool, DbError> {
    // Audit A7 / task 23: sqlite-vec must be registered process-wide before
    // any pooled SQLite connection is opened. `sqlite3_auto_extension` only
    // affects newly opened connections, so this seam runs before connect.
    #[cfg(feature = "vectorizer-sqlite")]
    crate::vectorizer::register_sqlite_vec_once();
    let path = PathBuf::from(&config.db.sqlite.path);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|source| DbError::CreateDir {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let journal = if config.db.sqlite.wal {
        SqliteJournalMode::Wal
    } else {
        SqliteJournalMode::Delete
    };
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(journal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_millis(DEFAULT_SQLITE_BUSY_TIMEOUT_MS));
    let pool = SqlitePoolOptions::new()
        .max_connections(effective_pool_size(config.db.sqlite.pool))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                // Per-connection init (audit A7): foreign_keys is not
                // persistent in SQLite; extensions such as sqlite-vec
                // will register here in task 23.
                sqlx::query("PRAGMA foreign_keys = ON")
                    .execute(&mut *conn)
                    .await
                    .map(|_| ())
            })
        })
        .connect_with(options)
        .await?;
    Ok(DbPool::Sqlite(pool))
}

/// One migration file discovered on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationFile {
    /// File name including prefix and tag, used as the tracking key.
    pub name: String,
    pub tag: String,
    /// SHA-256 hex of the file contents.
    pub checksum: String,
    pub sql: String,
}

/// Validate a migration filename against the expected phase tag.
/// Accepted shapes: `NNNN_common_<name>.sql` and
/// `NNNNNNNN_<backend>_<name>.sql`.
pub fn validate_migration_filename(filename: &str, expected_tag: &str) -> Result<(), DbError> {
    let Some(stem) = filename.strip_suffix(".sql") else {
        return Err(DbError::InvalidMigrationName(filename.to_string()));
    };
    let mut parts = stem.splitn(3, '_');
    let (Some(digits), Some(tag), Some(rest)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(DbError::InvalidMigrationName(filename.to_string()));
    };
    let expected_width = if expected_tag == "common" { 4 } else { 8 };
    if digits.len() != expected_width || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DbError::InvalidMigrationName(filename.to_string()));
    }
    if tag != expected_tag || rest.is_empty() {
        return Err(DbError::InvalidMigrationName(filename.to_string()));
    }
    Ok(())
}

pub fn checksum_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Load all `*.sql` migrations from `dir` in lexicographic (numeric
/// prefix) order. A missing directory is an error; an empty one yields no
/// migrations. Non-`.sql` files (e.g. `.gitkeep`) are ignored; a non-UTF-8
/// filename with a `.sql` suffix is an invalid migration name.
pub fn load_migration_files(dir: &Path, expected_tag: &str) -> Result<Vec<MigrationFile>, DbError> {
    let entries = std::fs::read_dir(dir).map_err(|source| DbError::ReadDir {
        path: dir.to_path_buf(),
        source,
    })?;
    let mut names: Vec<String> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| DbError::ReadDir {
            path: dir.to_path_buf(),
            source,
        })?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            if file_name.as_encoded_bytes().ends_with(b".sql") {
                return Err(DbError::InvalidMigrationName(
                    file_name.to_string_lossy().into_owned(),
                ));
            }
            continue;
        };
        if name.ends_with(".sql") {
            names.push(name.to_string());
        }
    }
    names.sort();
    let mut files = Vec::with_capacity(names.len());
    for name in names {
        validate_migration_filename(&name, expected_tag)?;
        let path = dir.join(&name);
        let bytes = std::fs::read(&path).map_err(|source| DbError::ReadFile {
            path: path.clone(),
            source,
        })?;
        let sql = String::from_utf8(bytes.clone()).map_err(|source| DbError::ReadFile {
            path: path.clone(),
            source: std::io::Error::new(std::io::ErrorKind::InvalidData, source),
        })?;
        files.push(MigrationFile {
            name,
            tag: expected_tag.to_string(),
            checksum: checksum_hex(&bytes),
            sql,
        });
    }
    Ok(files)
}

/// Compute which migrations still need applying and verify checksums of
/// already applied ones. Pure: no I/O.
pub fn compute_pending(
    applied: &BTreeMap<String, String>,
    files: &[MigrationFile],
) -> Result<Vec<MigrationFile>, DbError> {
    let mut pending = Vec::new();
    for file in files {
        match applied.get(&file.name) {
            Some(recorded) if recorded != &file.checksum => {
                return Err(DbError::ChecksumMismatch {
                    name: file.name.clone(),
                    recorded: recorded.clone(),
                    actual: file.checksum.clone(),
                });
            }
            Some(_) => {}
            None => pending.push(file.clone()),
        }
    }
    Ok(pending)
}

const CREATE_MIGRATIONS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS _sememory_migrations (\
    name VARCHAR(255) PRIMARY KEY, \
    backend VARCHAR(64) NOT NULL, \
    checksum VARCHAR(64) NOT NULL, \
    applied_at VARCHAR(64) NOT NULL\
)";

/// Apply all pending migrations of both phases (common, then backend) to
/// `pool`. Each migration runs in its own transaction together with its
/// tracking row. Returns names of newly applied migrations.
pub async fn migrate(pool: &DbPool, migrations_dir: &Path) -> Result<Vec<String>, DbError> {
    let tag = pool.dialect().backend_tag();
    let common = load_migration_files(&migrations_dir.join("common"), "common")?;
    let backend = load_migration_files(&migrations_dir.join(tag), tag)?;
    match pool {
        DbPool::Sqlite(sqlite) => migrate_sqlite(sqlite, &common, &backend).await,
        DbPool::Postgres(pg) => migrate_postgres(pg, &common, &backend).await,
        DbPool::MySql(mysql) => migrate_mysql(mysql, &common, &backend).await,
    }
}

fn parts_to_files(common: &[MigrationFile], backend: &[MigrationFile]) -> Vec<MigrationFile> {
    common.iter().chain(backend.iter()).cloned().collect()
}

async fn migrate_sqlite(
    pool: &SqlitePool,
    common: &[MigrationFile],
    backend: &[MigrationFile],
) -> Result<Vec<String>, DbError> {
    sqlx::query(CREATE_MIGRATIONS_TABLE_SQL)
        .execute(pool)
        .await?;
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT name, checksum FROM _sememory_migrations")
            .fetch_all(pool)
            .await?;
    let applied: BTreeMap<String, String> = rows.into_iter().collect();
    let pending = compute_pending(&applied, &parts_to_files(common, backend))?;
    let mut names = Vec::with_capacity(pending.len());
    for file in pending {
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(&file.sql).execute(&mut *tx).await?;
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            "INSERT INTO _sememory_migrations (name, backend, checksum, applied_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&file.name)
        .bind(&file.tag)
        .bind(&file.checksum)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        names.push(file.name);
    }
    Ok(names)
}

async fn migrate_postgres(
    pool: &PgPool,
    common: &[MigrationFile],
    backend: &[MigrationFile],
) -> Result<Vec<String>, DbError> {
    sqlx::query(CREATE_MIGRATIONS_TABLE_SQL)
        .execute(pool)
        .await?;
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT name, checksum FROM _sememory_migrations")
            .fetch_all(pool)
            .await?;
    let applied: BTreeMap<String, String> = rows.into_iter().collect();
    let pending = compute_pending(&applied, &parts_to_files(common, backend))?;
    let mut names = Vec::with_capacity(pending.len());
    for file in pending {
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(&file.sql).execute(&mut *tx).await?;
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            "INSERT INTO _sememory_migrations (name, backend, checksum, applied_at) VALUES ($1, $2, $3, $4)",
        )
        .bind(&file.name)
        .bind(&file.tag)
        .bind(&file.checksum)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        names.push(file.name);
    }
    Ok(names)
}

async fn migrate_mysql(
    pool: &MySqlPool,
    common: &[MigrationFile],
    backend: &[MigrationFile],
) -> Result<Vec<String>, DbError> {
    sqlx::query(CREATE_MIGRATIONS_TABLE_SQL)
        .execute(pool)
        .await?;
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT name, checksum FROM _sememory_migrations")
            .fetch_all(pool)
            .await?;
    let applied: BTreeMap<String, String> = rows.into_iter().collect();
    let pending = compute_pending(&applied, &parts_to_files(common, backend))?;
    let mut names = Vec::with_capacity(pending.len());
    for file in pending {
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(&file.sql).execute(&mut *tx).await?;
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            "INSERT INTO _sememory_migrations (name, backend, checksum, applied_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&file.name)
        .bind(&file.tag)
        .bind(&file.checksum)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        names.push(file.name);
    }
    Ok(names)
}

/// Connect and migrate in one call (the `serve` bootstrap step).
pub async fn init(config: &AppConfig, migrations_dir: &Path) -> Result<DbPool, DbError> {
    init_with_env(config, migrations_dir, &default_env_lookup).await
}

/// Same as [`init`] with an injected environment lookup for tests.
pub async fn init_with_env(
    config: &AppConfig,
    migrations_dir: &Path,
    lookup: EnvLookup<'_>,
) -> Result<DbPool, DbError> {
    let pool = connect_with_env(config, lookup).await?;
    migrate(&pool, migrations_dir).await?;
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DbUrlConfig;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn test_dir(tag: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "se-memory-db-test-{tag}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn sqlite_config(dir: &str) -> AppConfig {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "sqlite".to_string();
        cfg.db.sqlite.path = dir.to_string();
        cfg
    }

    fn write_migration_tree(root: &Path, common: &[(&str, &str)], backend: &[(&str, &str)]) {
        let common_dir = root.join("common");
        let backend_dir = root.join("sqlite");
        std::fs::create_dir_all(&common_dir).unwrap();
        std::fs::create_dir_all(&backend_dir).unwrap();
        for (name, sql) in common {
            std::fs::write(common_dir.join(name), sql).unwrap();
        }
        for (name, sql) in backend {
            std::fs::write(backend_dir.join(name), sql).unwrap();
        }
    }

    fn migration(name: &str, checksum: &str) -> MigrationFile {
        MigrationFile {
            name: name.to_string(),
            tag: "common".to_string(),
            checksum: checksum.to_string(),
            sql: String::new(),
        }
    }

    #[test]
    fn dialect_maps_driver_both_ways() {
        for driver in [DbDriver::Sqlite, DbDriver::Postgres, DbDriver::Mysql] {
            let dialect = Dialect::from_driver(driver);
            assert_eq!(dialect.driver(), driver);
            assert_eq!(dialect.backend_tag(), driver.as_str());
        }
    }

    #[test]
    fn dialect_placeholders() {
        assert_eq!(Dialect::Sqlite.placeholder(1), "?");
        assert_eq!(Dialect::Sqlite.placeholder(7), "?");
        assert_eq!(Dialect::MySql.placeholder(1), "?");
        assert_eq!(Dialect::Postgres.placeholder(1), "$1");
        assert_eq!(Dialect::Postgres.placeholder(42), "$42");
    }

    #[test]
    fn dialect_upsert_clauses() {
        let (sqlite_style, sqlite_sql) = Dialect::Sqlite
            .upsert_clause(&["chat_id", "window"], &["summary"], false)
            .unwrap();
        assert_eq!(sqlite_style, UpsertStyle::OnConflictDoUpdate);
        assert_eq!(
            sqlite_sql,
            "ON CONFLICT (\"chat_id\", \"window\") DO UPDATE SET \"summary\" = excluded.\"summary\""
        );

        let (pg_style, pg_sql) = Dialect::Postgres
            .upsert_clause(&["chat_id"], &["summary"], true)
            .unwrap();
        assert_eq!(pg_style, UpsertStyle::OnConflictDoNothing);
        assert_eq!(pg_sql, "ON CONFLICT (\"chat_id\") DO NOTHING");

        let (my_style, my_sql) = Dialect::MySql
            .upsert_clause(&["chat_id"], &["summary", "topics"], false)
            .unwrap();
        assert_eq!(my_style, UpsertStyle::OnDuplicateKeyUpdate);
        assert_eq!(
            my_sql,
            "AS new ON DUPLICATE KEY UPDATE `summary` = `new`.`summary`, `topics` = `new`.`topics`"
        );

        let (ignore_style, ignore_sql) = Dialect::MySql
            .upsert_clause(&["chat_id"], &["summary"], true)
            .unwrap();
        assert_eq!(ignore_style, UpsertStyle::InsertIgnore);
        assert_eq!(ignore_sql, "");
    }

    #[test]
    fn upsert_requires_conflict_columns_for_on_conflict_dialects() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            let err = dialect.upsert_clause(&[], &["x"], false).unwrap_err();
            assert!(matches!(err, DbError::InvalidUpsert(_)));
            let err = dialect.upsert_clause(&["id"], &[], false).unwrap_err();
            assert!(matches!(err, DbError::InvalidUpsert(_)));
        }
        // MySQL ignores conflict columns entirely.
        assert!(Dialect::MySql.upsert_clause(&[], &["x"], false).is_ok());
        assert!(matches!(
            Dialect::MySql.upsert_clause(&["id"], &[], false),
            Err(DbError::InvalidUpsert(_))
        ));
    }

    #[test]
    fn dialect_fts_kinds_and_skip_locked_support() {
        assert_eq!(Dialect::Sqlite.fts_kind(), FtsKind::SqliteFts5);
        assert_eq!(Dialect::Postgres.fts_kind(), FtsKind::PostgresTsvector);
        assert_eq!(Dialect::MySql.fts_kind(), FtsKind::MySqlFulltext);
        assert!(!Dialect::Sqlite.supports_skip_locked());
        assert!(Dialect::Postgres.supports_skip_locked());
        assert!(Dialect::MySql.supports_skip_locked());
    }

    #[test]
    fn effective_pool_size_clamps_to_nfr_budget() {
        assert_eq!(effective_pool_size(0), 2);
        assert_eq!(effective_pool_size(1), 2);
        assert_eq!(effective_pool_size(2), 2);
        assert_eq!(effective_pool_size(3), 3);
        assert_eq!(effective_pool_size(5), 5);
        assert_eq!(effective_pool_size(6), 5);
        assert_eq!(effective_pool_size(100), 5);
    }

    #[test]
    fn migration_filename_validation_accepts_both_shapes() {
        assert!(validate_migration_filename("0001_common_init.sql", "common").is_ok());
        assert!(validate_migration_filename("00000001_sqlite_fts.sql", "sqlite").is_ok());
        assert!(
            validate_migration_filename("00000001_postgres_extra_layer.sql", "postgres").is_ok()
        );
    }

    #[test]
    fn migration_filename_validation_rejects_bad_names() {
        for bad in [
            "0001_common_init.txt",
            "common_init.sql",
            "0001_init.sql",
            "abc_common_init.sql",
            "0001_sqlite_init.sql",
            "0001_common_.sql",
            "0001__init.sql",
            "00001_common_short_width.sql",
            "001_common_short_width.sql",
            "0000001_postgres_short_width.sql",
            "0001_postgres_short_width_for_backend.sql",
        ] {
            assert!(
                matches!(
                    validate_migration_filename(bad, "common"),
                    Err(DbError::InvalidMigrationName(_))
                ),
                "expected rejection for {bad}"
            );
        }
        // correct shape but wrong phase directory
        assert!(matches!(
            validate_migration_filename("0001_common_init.sql", "sqlite"),
            Err(DbError::InvalidMigrationName(_))
        ));
    }

    #[test]
    fn checksum_is_stable_sha256_hex() {
        assert_eq!(checksum_hex(b"hello"), checksum_hex(b"hello"));
        assert_ne!(checksum_hex(b"hello"), checksum_hex(b"hellp"));
        assert_eq!(checksum_hex(b"").len(), 64);
    }

    #[test]
    fn load_migration_files_orders_and_skips_non_sql() {
        let dir = test_dir("load");
        std::fs::write(dir.join("0002_common_second.sql"), "SELECT 2;").unwrap();
        std::fs::write(dir.join("0001_common_first.sql"), "SELECT 1;").unwrap();
        std::fs::write(dir.join("0003_common_bad.txt"), "ignored").unwrap();
        std::fs::write(dir.join(".gitkeep"), "").unwrap();
        let files = load_migration_files(&dir, "common").unwrap();
        let names: Vec<_> = files.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["0001_common_first.sql", "0002_common_second.sql"]);
        assert_eq!(files[0].tag, "common");
        assert_eq!(files[0].sql, "SELECT 1;");
        assert_eq!(files[0].checksum, checksum_hex(b"SELECT 1;"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_migration_files_errors_on_missing_dir_and_bad_name() {
        let dir = test_dir("load-errors");
        let missing = dir.join("nope");
        assert!(matches!(
            load_migration_files(&missing, "common"),
            Err(DbError::ReadDir { .. })
        ));

        let common = dir.join("common");
        std::fs::create_dir_all(&common).unwrap();
        std::fs::write(common.join("bad.sql"), "SELECT 1;").unwrap();
        assert!(matches!(
            load_migration_files(&common, "common"),
            Err(DbError::InvalidMigrationName(_))
        ));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_migration_files_errors_on_non_utf8() {
        let dir = test_dir("load-nonutf8");
        std::fs::write(dir.join("0001_common_bad.sql"), [0xff, 0xfe, 0xfd]).unwrap();
        assert!(matches!(
            load_migration_files(&dir, "common"),
            Err(DbError::ReadFile { .. })
        ));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn compute_pending_reports_new_and_unchanged_skips() {
        let files = vec![
            migration("0001_common_a.sql", "aaa"),
            migration("0002_common_b.sql", "bbb"),
        ];
        let mut applied = BTreeMap::new();
        applied.insert("0001_common_a.sql".to_string(), "aaa".to_string());
        let pending = compute_pending(&applied, &files).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].name, "0002_common_b.sql");

        let no_applied = BTreeMap::new();
        assert_eq!(compute_pending(&no_applied, &files).unwrap().len(), 2);
    }

    #[test]
    fn compute_pending_detects_checksum_mismatch() {
        let files = vec![migration("0001_common_a.sql", "new-checksum")];
        let mut applied = BTreeMap::new();
        applied.insert("0001_common_a.sql".to_string(), "old-checksum".to_string());
        let err = compute_pending(&applied, &files).unwrap_err();
        match err {
            DbError::ChecksumMismatch {
                name,
                recorded,
                actual,
            } => {
                assert_eq!(name, "0001_common_a.sql");
                assert_eq!(recorded, "old-checksum");
                assert_eq!(actual, "new-checksum");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn db_error_display_mentions_context() {
        let e = DbError::InvalidMigrationName("x.sql".to_string());
        assert!(e.to_string().contains("x.sql"));
        let e = DbError::ChecksumMismatch {
            name: "m.sql".into(),
            recorded: "a".into(),
            actual: "b".into(),
        };
        assert!(e.to_string().contains("m.sql"));
        let e = DbError::CreateDir {
            path: PathBuf::from("/p"),
            source: std::io::Error::other("boom"),
        };
        assert!(e.to_string().contains("/p"));
    }

    #[tokio::test]
    async fn sqlite_connect_applies_pragmas_and_wal() {
        let dir = test_dir("connect");
        let db_path = dir.join("sub/db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        assert_eq!(pool.driver(), DbDriver::Sqlite);
        assert_eq!(pool.dialect(), Dialect::Sqlite);
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite pool");
        };
        // Hold two connections simultaneously to prove the per-connection
        // after_connect hook runs for every pooled connection (audit A7).
        let mut c1 = sqlite.acquire().await.unwrap();
        let mut c2 = sqlite.acquire().await.unwrap();
        let fk1: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&mut *c1)
            .await
            .unwrap();
        let fk2: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&mut *c2)
            .await
            .unwrap();
        assert_eq!(fk1, 1);
        assert_eq!(fk2, 1);
        drop(c1);
        drop(c2);
        let fk: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(fk, 1);
        let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(journal.to_lowercase(), "wal");
        let busy: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(busy as u64, DEFAULT_SQLITE_BUSY_TIMEOUT_MS);
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn sqlite_without_wal_uses_delete_journal() {
        let dir = test_dir("nowal");
        let db_path = dir.join("db.sqlite");
        let mut cfg = sqlite_config(db_path.to_str().unwrap());
        cfg.db.sqlite.wal = false;
        cfg.db.sqlite.pool = 100; // clamped to 5
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!("expected sqlite pool");
        };
        let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(journal.to_lowercase(), "delete");
        assert_eq!(sqlite.options().get_max_connections(), 5);
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn connect_reports_config_errors_and_missing_env() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "oracle".to_string();
        let err = connect_with_env(&cfg, &|_| None).await.unwrap_err();
        assert!(matches!(
            err,
            DbError::Config(ConfigError::InvalidDriver(_))
        ));

        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        let err = connect_with_env(&cfg, &|_| None).await.unwrap_err();
        match err {
            DbError::Config(ConfigError::MissingEnv(name)) => assert_eq!(name, "PG_URL"),
            other => panic!("unexpected: {other:?}"),
        }

        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        let err = connect_with_env(&cfg, &|_| None).await.unwrap_err();
        match err {
            DbError::Config(ConfigError::MissingEnv(name)) => assert_eq!(name, "MY_URL"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn sqlite_migrate_applies_common_then_backend_and_is_idempotent() {
        let dir = test_dir("migrate");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        let migrations = dir.join("migrations");
        write_migration_tree(
            &migrations,
            &[(
                "0001_common_init.sql",
                "CREATE TABLE t_common (id TEXT PRIMARY KEY);",
            )],
            &[(
                "00000001_sqlite_extra.sql",
                "CREATE TABLE t_extra (id TEXT PRIMARY KEY);",
            )],
        );
        let applied = migrate(&pool, &migrations).await.unwrap();
        assert_eq!(
            applied,
            ["0001_common_init.sql", "00000001_sqlite_extra.sql"]
        );
        // second run is a no-op
        let applied_again = migrate(&pool, &migrations).await.unwrap();
        assert!(applied_again.is_empty());

        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM _sememory_migrations")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(count, 2);
        let backend: String = sqlx::query_scalar(
            "SELECT backend FROM _sememory_migrations WHERE name = '0001_common_init.sql'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(backend, "common");
        // tables exist
        sqlx::query("SELECT count(*) FROM t_common")
            .fetch_one(sqlite)
            .await
            .unwrap();
        sqlx::query("SELECT count(*) FROM t_extra")
            .fetch_one(sqlite)
            .await
            .unwrap();
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn sqlite_migrate_detects_modified_applied_migration() {
        let dir = test_dir("checksum");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        let migrations = dir.join("migrations");
        write_migration_tree(
            &migrations,
            &[("0001_common_init.sql", "CREATE TABLE t_checksum (id TEXT);")],
            &[],
        );
        migrate(&pool, &migrations).await.unwrap();
        std::fs::write(
            migrations.join("common/0001_common_init.sql"),
            "CREATE TABLE t_checksum (id TEXT, extra TEXT);",
        )
        .unwrap();
        let err = migrate(&pool, &migrations).await.unwrap_err();
        assert!(matches!(err, DbError::ChecksumMismatch { .. }));
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn sqlite_migrate_rolls_back_failed_migration() {
        let dir = test_dir("rollback");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        let migrations = dir.join("migrations");
        write_migration_tree(
            &migrations,
            &[(
                "0001_common_bad.sql",
                "CREATE TABLE t_rolled (id TEXT); THIS IS NOT SQL;",
            )],
            &[],
        );
        assert!(migrate(&pool, &migrations).await.is_err());
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM _sememory_migrations")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(count, 0);
        // table create rolled back too
        let exists: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t_rolled'",
        )
        .fetch_one(sqlite)
        .await
        .unwrap();
        assert_eq!(exists, 0);
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn init_with_env_connects_and_migrates_sqlite() {
        let dir = test_dir("init");
        let db_path = dir.join("nested/db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let migrations = dir.join("migrations");
        write_migration_tree(&migrations, &[], &[]);
        let pool = init_with_env(&cfg, &migrations, &|_| None).await.unwrap();
        assert_eq!(pool.driver(), DbDriver::Sqlite);
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn init_with_env_reports_missing_backend_migration_dir() {
        let dir = test_dir("nobackend");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let migrations = dir.join("migrations");
        std::fs::create_dir_all(migrations.join("common")).unwrap();
        let err = init_with_env(&cfg, &migrations, &|_| None)
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::ReadDir { .. }));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn init_with_env_uses_injected_pg_env_when_missing() {
        let dir = test_dir("pgenv");
        let migrations = dir.join("migrations");
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        cfg.db.postgres = Some(DbUrlConfig {
            url_env: "SEMEMORY_TEST_PG_URL".to_string(),
            pool: 2,
        });
        // Env is absent -> ConfigError::MissingEnv before any network I/O.
        let err = init_with_env(&cfg, &migrations, &|name| {
            if name == "PG_URL" {
                Some("postgres://unused".into())
            } else {
                None
            }
        })
        .await
        .unwrap_err();
        match err {
            DbError::Config(ConfigError::MissingEnv(name)) => {
                assert_eq!(name, "SEMEMORY_TEST_PG_URL");
            }
            other => panic!("unexpected: {other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn init_with_env_uses_injected_mysql_env_when_missing() {
        let dir = test_dir("myenv");
        let migrations = dir.join("migrations");
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        cfg.db.mysql = Some(DbUrlConfig {
            url_env: "SEMEMORY_TEST_MYSQL_URL".to_string(),
            pool: 2,
        });
        let err = init_with_env(&cfg, &migrations, &|_| None)
            .await
            .unwrap_err();
        match err {
            DbError::Config(ConfigError::MissingEnv(name)) => {
                assert_eq!(name, "SEMEMORY_TEST_MYSQL_URL");
            }
            other => panic!("unexpected: {other:?}"),
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn connect_postgres_does_not_leak_url_in_missing_env_error() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        cfg.db.postgres = Some(DbUrlConfig {
            url_env: "PG_URL".into(),
            pool: 2,
        });
        let err = connect_with_env(&cfg, &|_| None).await.unwrap_err();
        assert!(!err.to_string().contains("postgres://"));
    }

    #[tokio::test]
    async fn require_db_url_returns_error_when_lookup_none() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        cfg.db.mysql = Some(DbUrlConfig {
            url_env: "MY_URL".into(),
            pool: 2,
        });
        let err = require_db_url(&cfg, &|_| None).unwrap_err();
        assert!(matches!(err, DbError::Config(ConfigError::MissingEnv(_))));
    }

    #[tokio::test]
    async fn db_error_from_sqlx_is_converted() {
        let dir = test_dir("sqlxerr");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let err = sqlx::query("SELECT * FROM no_such_table")
            .execute(sqlite)
            .await
            .unwrap_err();
        let db_err: DbError = err.into();
        assert!(db_err.to_string().contains("database error"));
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn execute_raw_works_through_enum_pool() {
        let dir = test_dir("raw");
        let db_path = dir.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let pool = connect_with_env(&cfg, &|_| None).await.unwrap();
        pool.execute_raw("CREATE TABLE raw_t (id INTEGER); INSERT INTO raw_t VALUES (7);")
            .await
            .unwrap();
        let DbPool::Sqlite(sqlite) = &pool else {
            panic!()
        };
        let v: i64 = sqlx::query_scalar("SELECT id FROM raw_t")
            .fetch_one(sqlite)
            .await
            .unwrap();
        assert_eq!(v, 7);
        let count = pool.fetch("SELECT COUNT(*) FROM raw_t").await.unwrap();
        assert_eq!(count, 1);
        pool.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn connect_reports_create_dir_error_when_parent_is_a_file() {
        let dir = test_dir("create-dir-error");
        let file = dir.join("not_a_dir");
        std::fs::write(&file, b"x").unwrap();
        let db_path = file.join("db.sqlite");
        let cfg = sqlite_config(db_path.to_str().unwrap());
        let err = connect_with_env(&cfg, &|_| None).await.unwrap_err();
        assert!(matches!(err, DbError::CreateDir { .. }));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn load_migration_files_errors_on_non_utf8_sql_filename() {
        use std::os::unix::ffi::OsStringExt;
        let dir = test_dir("nonutf8-name");
        let common = dir.join("common");
        std::fs::create_dir_all(&common).unwrap();
        let bad = std::ffi::OsString::from_vec(vec![0xff, b'.', b's', b'q', b'l']);
        std::fs::write(common.join(bad), "SELECT 1;").unwrap();
        std::fs::write(common.join("0001_common_ok.sql"), "SELECT 1;").unwrap();
        assert!(matches!(
            load_migration_files(&common, "common"),
            Err(DbError::InvalidMigrationName(_))
        ));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn require_db_url_rejects_sqlite_none_branch() {
        let cfg = AppConfig::default();
        let err = require_db_url(&cfg, &|_| None).unwrap_err();
        assert!(matches!(err, DbError::Config(ConfigError::MissingEnv(_))));
    }

    #[tokio::test]
    async fn connect_postgres_with_invalid_url_reports_sqlx_error() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "postgres".to_string();
        let err = connect_with_env(&cfg, &|_| Some("not-a-valid-url".to_string()))
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::Sqlx(_)), "got {err:?}");
        // URL value must never leak into the error message.
        assert!(!err.to_string().contains("not-a-valid-url"));
    }

    #[tokio::test]
    async fn connect_mysql_with_invalid_url_reports_sqlx_error() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "mysql".to_string();
        let err = connect_with_env(&cfg, &|_| Some("not-a-valid-url".to_string()))
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::Sqlx(_)), "got {err:?}");
        assert!(!err.to_string().contains("not-a-valid-url"));
    }
}
