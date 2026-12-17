//! Declarative plugin discovery, validation, and database lifecycle.
//!
//! Directory plugins contain data only. Executable handlers are available
//! solely through explicitly registered builtin Rust modules. Matrix
//! connector processes live outside this loader in `matrix_connectors/`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use semver::{Version, VersionReq};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlparser::ast::{AlterTableOperation, ObjectType, Statement};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::bootstrap;
use crate::config::AppConfig;
use crate::db::DbPool;
use crate::hooks::{
    HookEngine, HookPhase, HookRegistration, InternalHandler, OnError, PreprocessorBinding,
};

const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");
const VALID_MODULES: &[&str] = &[
    "ai",
    "mcp",
    "kv",
    "vectorizer",
    "semantic",
    "graph",
    "media",
];

#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("plugin filesystem error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid plugin manifest at {path}: {message}")]
    Manifest { path: PathBuf, message: String },
    #[error(
        "invalid plugin name '{0}': expected only lowercase ASCII letters, digits, and underscores"
    )]
    InvalidName(String),
    #[error("plugin '{plugin}' requires core {requirement}, but this core is {actual}")]
    IncompatibleCore {
        plugin: String,
        requirement: String,
        actual: String,
    },
    #[error(
        "plugin '{plugin}' requires module '{module}', but it was not compiled in; rebuild with the '{module}' feature"
    )]
    ModuleNotCompiled { plugin: String, module: String },
    #[error(
        "plugin '{plugin}' requires module '{module}', but it is disabled by runtime config; enable config.{config_path}"
    )]
    ModuleDisabled {
        plugin: String,
        module: String,
        config_path: String,
    },
    #[error("plugin '{plugin}' requires missing dependency '{dependency}'")]
    MissingDependency { plugin: String, dependency: String },
    #[error("plugin '{plugin}' requires dependency '{dependency}' to be enabled")]
    DependencyDisabled { plugin: String, dependency: String },
    #[error("plugin '{plugin}' is required by installed enabled plugin(s): {dependents:?}")]
    RequiredByEnabled {
        plugin: String,
        dependents: Vec<String>,
    },
    #[error("plugin dependency cycle includes '{0}'")]
    DependencyCycle(String),
    #[error("plugin '{0}' is already installed")]
    AlreadyInstalled(String),
    #[error("plugin '{0}' is not installed")]
    NotInstalled(String),
    #[error(
        "plugin '{0}' is a builtin, but no matching handler module is registered in this binary"
    )]
    BuiltinNotRegistered(String),
    #[error("builtin plugin '{0}' is not explicitly enabled in config.yaml (builtin_plugins)")]
    BuiltinNotEnabled(String),
    #[error(
        "plugin '{plugin}' uses internal hook '{event}' without a compiled handler registration"
    )]
    InternalHandlerMissing { plugin: String, event: String },
    #[error("plugin '{plugin}' contains executable or unsupported file '{path}'")]
    UnsafeFile { plugin: String, path: PathBuf },
    #[error("plugin '{plugin}' migration {migration} is unsafe: {reason}")]
    UnsafeMigration {
        plugin: String,
        migration: String,
        reason: String,
    },
    #[error("plugin '{plugin}' config validation failed: {message}")]
    InvalidConfig { plugin: String, message: String },
    #[error("plugin '{plugin}' schema '{schema}' is invalid: {message}")]
    InvalidSchema {
        plugin: String,
        schema: String,
        message: String,
    },
    #[error("plugin '{plugin}' MCP tool '{tool}' conflicts with an existing plugin or core tool")]
    DuplicateMcpTool { plugin: String, tool: String },
    #[error(
        "plugin '{plugin}' has invalid upgrade migration filename '{filename}' (expected NNN.sql)"
    )]
    InvalidUpgradeName { plugin: String, filename: String },
    #[error("plugin '{plugin}' schema version is {current}, but upgrade {next} is missing")]
    MissingUpgrade {
        plugin: String,
        current: i64,
        next: i64,
    },
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("database operation failed: {0}")]
    Db(#[from] crate::db::DbError),
    #[error(
        "plugin migration checksum mismatch for '{plugin}' version {version}: recorded {recorded}, on disk {actual}"
    )]
    ChecksumMismatch {
        plugin: String,
        version: i64,
        recorded: String,
        actual: String,
    },
    #[error("invalid plugin operation: {0}")]
    Operation(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PluginKind {
    #[default]
    Declarative,
    Builtin,
    /// External connectors are represented for explicit classification but
    /// are never accepted as core plugins.
    ExternalConnector,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginManifest {
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub kind: PluginKind,
    pub core_version: String,
    #[serde(default)]
    pub requires_modules: Vec<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub hooks: Vec<ManifestHook>,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub mcp_tools: Vec<ManifestMcpTool>,
    #[serde(default)]
    pub config_schema: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestHook {
    pub event: String,
    pub phase: HookPhaseName,
    #[serde(default)]
    pub on_error: Option<OnErrorName>,
    pub handler: String,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HookPhaseName {
    PreCommit,
    PostCommit,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnErrorName {
    Rollback,
    Continue,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestMcpTool {
    pub name: String,
    pub handler: String,
}

#[derive(Debug, Clone)]
pub struct PluginDescriptor {
    pub root: PathBuf,
    pub manifest: PluginManifest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginInfo {
    pub name: String,
    pub version: String,
    pub schema_version: i64,
    pub enabled: bool,
}

/// Read and validate a plugin manifest without touching the database.
pub fn load_manifest(root: &Path) -> Result<PluginDescriptor, PluginError> {
    let root_metadata = fs::symlink_metadata(root).map_err(|source| PluginError::Io {
        path: root.to_path_buf(),
        source,
    })?;
    if !root_metadata.is_dir() || root_metadata.file_type().is_symlink() {
        return Err(PluginError::UnsafeFile {
            plugin: root
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .into(),
            path: root.to_path_buf(),
        });
    }
    let path = root.join("manifest.yaml");
    let text = fs::read_to_string(&path).map_err(|source| PluginError::Io {
        path: path.clone(),
        source,
    })?;
    let manifest: PluginManifest =
        serde_yaml::from_str(&text).map_err(|error| PluginError::Manifest {
            path: path.clone(),
            message: error.to_string(),
        })?;
    validate_manifest(&manifest)?;
    if manifest.kind == PluginKind::ExternalConnector {
        return Err(PluginError::Manifest {
            path,
            message: "external connectors belong in matrix_connectors/, not plugins/".into(),
        });
    }
    let folder_name = root
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    if folder_name != manifest.name {
        return Err(PluginError::Manifest {
            path,
            message: format!(
                "directory name '{folder_name}' does not match manifest name '{}'",
                manifest.name
            ),
        });
    }
    // Both declarative and builtin manifests are data-only. Builtin Rust
    // handlers must be linked from `core`, never supplied by this directory.
    validate_declarative_tree(root, &manifest.name)?;
    let descriptor = PluginDescriptor {
        root: root.to_path_buf(),
        manifest,
    };
    validate_plugin_files(&descriptor)?;
    Ok(descriptor)
}

fn validate_manifest(manifest: &PluginManifest) -> Result<(), PluginError> {
    validate_name(&manifest.name)?;
    Version::parse(&manifest.version).map_err(|error| PluginError::Manifest {
        path: PathBuf::from("manifest.yaml"),
        message: format!("invalid plugin version semver: {error}"),
    })?;
    VersionReq::parse(&manifest.core_version).map_err(|error| PluginError::Manifest {
        path: PathBuf::from("manifest.yaml"),
        message: format!("invalid core_version semver range: {error}"),
    })?;
    let prefix = format!("{}_", manifest.name);
    let mut tables = HashSet::new();
    for table in &manifest.tables {
        if !valid_sql_identifier(table) || !table.starts_with(&prefix) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!(
                    "table '{table}' must be a SQL identifier starting with '{prefix}'"
                ),
            });
        }
        if !tables.insert(table) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("duplicate table '{table}'"),
            });
        }
    }
    let mut modules = HashSet::new();
    for module in &manifest.requires_modules {
        if !VALID_MODULES.contains(&module.as_str()) || !modules.insert(module) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("unknown or duplicate module '{module}'"),
            });
        }
    }
    let mut dependencies = HashSet::new();
    for dependency in &manifest.depends_on {
        validate_name(dependency)?;
        if !dependencies.insert(dependency) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("duplicate dependency '{dependency}'"),
            });
        }
        if dependency == &manifest.name {
            return Err(PluginError::DependencyCycle(manifest.name.clone()));
        }
    }
    for hook in &manifest.hooks {
        if hook.event.is_empty()
            || hook.event.contains(';')
            || !matches!(hook.handler.as_str(), "internal") && !safe_relative_path(&hook.handler)
        {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("invalid hook declaration for '{}'", hook.event),
            });
        }
    }
    let mut mcp_tool_names = HashSet::new();
    for tool in &manifest.mcp_tools {
        if !valid_sql_identifier(&tool.name) || !safe_relative_path(&tool.handler) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("invalid MCP tool '{}'", tool.name),
            });
        }
        if !mcp_tool_names.insert(&tool.name) {
            return Err(PluginError::Manifest {
                path: PathBuf::from("manifest.yaml"),
                message: format!("duplicate MCP tool '{}'", tool.name),
            });
        }
    }
    if let Some(schema) = &manifest.config_schema
        && (schema != "config.schema.json" || !safe_relative_path(schema))
    {
        return Err(PluginError::Manifest {
            path: PathBuf::from("manifest.yaml"),
            message: "config_schema must be a relative file path".into(),
        });
    }
    Ok(())
}

fn validate_name(name: &str) -> Result<(), PluginError> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(PluginError::InvalidName(name.to_string()));
    }
    Ok(())
}

fn valid_sql_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && !value.as_bytes()[0].is_ascii_digit()
}

fn safe_relative_path(value: &str) -> bool {
    let path = Path::new(value);
    !path.is_absolute()
        && path
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
        && !value.is_empty()
}

fn validate_declarative_tree(root: &Path, plugin: &str) -> Result<(), PluginError> {
    let entries = fs::read_dir(root).map_err(|source| PluginError::Io {
        path: root.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| PluginError::Io {
            path: root.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let relative = path.strip_prefix(root).unwrap_or(&path);
        let metadata = fs::symlink_metadata(&path).map_err(|source| PluginError::Io {
            path: path.clone(),
            source,
        })?;
        if metadata.file_type().is_symlink() {
            return Err(PluginError::UnsafeFile {
                plugin: plugin.to_string(),
                path: relative.to_path_buf(),
            });
        }
        if metadata.is_dir() {
            let first = relative
                .components()
                .next()
                .and_then(|part| part.as_os_str().to_str());
            if !matches!(
                first,
                Some("migrations" | "preprocessors" | "schemas" | "mcp")
            ) {
                return Err(PluginError::UnsafeFile {
                    plugin: plugin.to_string(),
                    path: relative.to_path_buf(),
                });
            }
            validate_declarative_subtree(root, &path, plugin)?;
            continue;
        }
        check_declarative_file(root, &path, plugin)?;
    }
    Ok(())
}

fn validate_declarative_subtree(root: &Path, dir: &Path, plugin: &str) -> Result<(), PluginError> {
    for entry in fs::read_dir(dir).map_err(|source| PluginError::Io {
        path: dir.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| PluginError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path).map_err(|source| PluginError::Io {
            path: path.clone(),
            source,
        })?;
        if metadata.file_type().is_symlink() {
            return Err(PluginError::UnsafeFile {
                plugin: plugin.to_string(),
                path: path.strip_prefix(root).unwrap_or(&path).to_path_buf(),
            });
        }
        if metadata.is_dir() {
            validate_declarative_subtree(root, &path, plugin)?;
        } else {
            check_declarative_file(root, &path, plugin)?;
        }
    }
    Ok(())
}

fn check_declarative_file(root: &Path, path: &Path, plugin: &str) -> Result<(), PluginError> {
    let relative = path.strip_prefix(root).unwrap_or(path);
    let name = relative.to_string_lossy().replace('\\', "/");
    let migration_file = if name == "migrations/install.sql" || name == "migrations/uninstall.sql" {
        true
    } else if let Some(filename) = name.strip_prefix("migrations/upgrades/") {
        !filename.contains('/') && filename.ends_with(".sql")
    } else {
        false
    };
    let allowed = matches!(
        name.as_str(),
        "manifest.yaml" | "config.yaml" | "config.schema.json" | "README.md"
    ) || migration_file
        || name.starts_with("preprocessors/")
            && matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("yaml" | "md")
            )
        || name.starts_with("schemas/") && path.extension().is_some_and(|e| e == "yaml")
        || name.starts_with("mcp/") && path.extension().is_some_and(|e| e == "yaml");
    #[cfg(unix)]
    let executable = {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path)
            .map(|metadata| metadata.permissions().mode() & 0o111 != 0)
            .unwrap_or(true)
    };
    #[cfg(not(unix))]
    let executable = false;
    let bytes = fs::read(path).map_err(|source| PluginError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !allowed || executable || bytes.contains(&0) || std::str::from_utf8(&bytes).is_err() {
        return Err(PluginError::UnsafeFile {
            plugin: plugin.to_string(),
            path: relative.to_path_buf(),
        });
    }
    Ok(())
}

/// Validate the two independent module gates (compiled feature and runtime
/// config). SQL drivers are intentionally not module names.
pub fn validate_required_modules(
    manifest: &PluginManifest,
    config: &AppConfig,
    compiled: &[&str],
) -> Result<(), PluginError> {
    for module in &manifest.requires_modules {
        if !compiled.contains(&module.as_str()) {
            return Err(PluginError::ModuleNotCompiled {
                plugin: manifest.name.clone(),
                module: module.clone(),
            });
        }
        let enabled = match module.as_str() {
            "ai" => config.ai.enabled,
            "mcp" => config.modules.mcp,
            "kv" => config.modules.kv,
            "vectorizer" => config.modules.vectorizer,
            "semantic" => config.modules.semantic,
            "graph" => config.modules.graph,
            "media" => config.modules.media,
            // `validate_manifest` rejects everything else.
            _ => false,
        };
        if !enabled {
            return Err(PluginError::ModuleDisabled {
                plugin: manifest.name.clone(),
                module: module.clone(),
                config_path: if module == "ai" {
                    "ai.enabled".into()
                } else {
                    format!("modules.{module}")
                },
            });
        }
    }
    Ok(())
}

/// Scan plugin directories and return dependency order. Duplicate names,
/// absent dependencies, cycles, incompatible core ranges, and module gates
/// fail before a caller starts any migration.
pub fn discover_plugins(
    dir: &Path,
    config: &AppConfig,
) -> Result<Vec<PluginDescriptor>, PluginError> {
    let mut plugins = HashMap::new();
    for entry in fs::read_dir(dir).map_err(|source| PluginError::Io {
        path: dir.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| PluginError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        if !entry
            .file_type()
            .map_err(|source| PluginError::Io {
                path: entry.path(),
                source,
            })?
            .is_dir()
        {
            continue;
        }
        let descriptor = load_manifest(&entry.path())?;
        validate_compatibility(&descriptor.manifest, config)?;
        let name = descriptor.manifest.name.clone();
        if plugins.insert(name.clone(), descriptor).is_some() {
            return Err(PluginError::Operation(format!(
                "duplicate plugin name '{name}'"
            )));
        }
    }
    let mut ordered = Vec::new();
    let mut temporary = HashSet::new();
    let mut permanent = HashSet::new();
    let mut names = plugins.keys().cloned().collect::<Vec<_>>();
    names.sort();
    for name in names {
        visit_dependency(
            &name,
            &plugins,
            &mut temporary,
            &mut permanent,
            &mut ordered,
        )?;
    }
    Ok(ordered)
}

fn visit_dependency(
    name: &str,
    plugins: &HashMap<String, PluginDescriptor>,
    temporary: &mut HashSet<String>,
    permanent: &mut HashSet<String>,
    ordered: &mut Vec<PluginDescriptor>,
) -> Result<(), PluginError> {
    if permanent.contains(name) {
        return Ok(());
    }
    if !temporary.insert(name.to_string()) {
        return Err(PluginError::DependencyCycle(name.to_string()));
    }
    let descriptor = plugins.get(name).expect("visited plugin exists");
    for dependency in &descriptor.manifest.depends_on {
        if !plugins.contains_key(dependency) {
            return Err(PluginError::MissingDependency {
                plugin: name.to_string(),
                dependency: dependency.clone(),
            });
        }
        visit_dependency(dependency, plugins, temporary, permanent, ordered)?;
    }
    temporary.remove(name);
    permanent.insert(name.to_string());
    ordered.push(descriptor.clone());
    Ok(())
}

fn validate_compatibility(
    manifest: &PluginManifest,
    config: &AppConfig,
) -> Result<(), PluginError> {
    let actual = Version::parse(CORE_VERSION).expect("CARGO_PKG_VERSION must be semver");
    let requirement =
        VersionReq::parse(&manifest.core_version).map_err(|error| PluginError::Manifest {
            path: PathBuf::from("manifest.yaml"),
            message: format!("invalid core_version semver range: {error}"),
        })?;
    if !requirement.matches(&actual) {
        return Err(PluginError::IncompatibleCore {
            plugin: manifest.name.clone(),
            requirement: manifest.core_version.clone(),
            actual: CORE_VERSION.to_string(),
        });
    }
    validate_required_modules(manifest, config, &bootstrap::compiled_modules())
}

/// Parse plugin SQL with sqlparser's AST and enforce prefix + manifest
/// whitelist on every supported table DDL statement.
pub fn validate_migration_sql(
    plugin: &str,
    tables: &[String],
    migration: &str,
    sql: &str,
) -> Result<(), PluginError> {
    let dialect = GenericDialect {};
    let statements = Parser::parse_sql(&dialect, sql).map_err(|error| {
        unsafe_migration(plugin, migration, format!("SQL parse failed: {error}"))
    })?;
    let prefix = format!("{plugin}_");
    for statement in statements {
        match statement {
            Statement::CreateTable(create) => {
                if create.query.is_some() || create.like.is_some() || create.clone.is_some() {
                    return Err(unsafe_migration(
                        plugin,
                        migration,
                        "CREATE TABLE AS/LIKE/CLONE is not allowed; plugin tables must be declared with columns"
                            .into(),
                    ));
                }
                require_owned_table(plugin, migration, tables, &prefix, &create.name)?;
            }
            Statement::Drop {
                object_type, names, ..
            } => {
                if object_type != ObjectType::Table {
                    return Err(unsafe_migration(
                        plugin,
                        migration,
                        format!("DROP {object_type} is not allowed"),
                    ));
                }
                for name in names {
                    require_owned_table(plugin, migration, tables, &prefix, &name)?;
                }
            }
            Statement::AlterTable {
                name, operations, ..
            } => {
                require_owned_table(plugin, migration, tables, &prefix, &name)?;
                if operations.iter().any(|operation| {
                    matches!(
                        operation,
                        AlterTableOperation::RenameTable { .. }
                            | AlterTableOperation::SwapWith { .. }
                    )
                }) {
                    return Err(unsafe_migration(
                        plugin,
                        migration,
                        "ALTER TABLE rename/swap operations are not allowed".into(),
                    ));
                }
            }
            Statement::CreateIndex(index) => {
                require_owned_table(plugin, migration, tables, &prefix, &index.table_name)?;
                if let Some(index_name) = &index.name
                    && (index_name.0.len() != 1
                        || !object_last_part(index_name)
                            .is_some_and(|name| name.starts_with(&prefix)))
                {
                    return Err(unsafe_migration(
                        plugin,
                        migration,
                        format!("index name '{index_name}' must start with '{prefix}'"),
                    ));
                }
            }
            // Plugin migrations are schema declarations, not a way to issue
            // arbitrary SQL against core tables or execute procedural code.
            other => {
                return Err(unsafe_migration(
                    plugin,
                    migration,
                    format!("only CREATE/DROP/ALTER TABLE and CREATE INDEX are permitted: {other}"),
                ));
            }
        }
    }
    Ok(())
}

fn object_last_part(object: &sqlparser::ast::ObjectName) -> Option<&str> {
    object.0.last().map(|ident| ident.value.as_str())
}

fn require_owned_table(
    plugin: &str,
    migration: &str,
    tables: &[String],
    prefix: &str,
    object: &sqlparser::ast::ObjectName,
) -> Result<(), PluginError> {
    if object.0.len() != 1 {
        return Err(unsafe_migration(
            plugin,
            migration,
            format!("qualified table name '{object}' is not allowed"),
        ));
    }
    let name = object_last_part(object).unwrap_or_default();
    if !name.starts_with(prefix) {
        return Err(unsafe_migration(
            plugin,
            migration,
            format!("table '{name}' is outside plugin prefix '{prefix}'"),
        ));
    }
    if !tables.iter().any(|table| table == name) {
        return Err(unsafe_migration(
            plugin,
            migration,
            format!("table '{name}' is not declared in manifest whitelist"),
        ));
    }
    Ok(())
}

fn unsafe_migration(plugin: &str, migration: &str, reason: String) -> PluginError {
    PluginError::UnsafeMigration {
        plugin: plugin.to_string(),
        migration: migration.to_string(),
        reason,
    }
}

/// Load YAML config, validate the full config document against
/// config_schema.json, then apply source/chat/project overrides in increasing
/// specificity.
pub fn config_get(
    descriptor: &PluginDescriptor,
    source: Option<&str>,
    chat: Option<&str>,
    project: Option<&str>,
) -> Result<Value, PluginError> {
    let plugin = &descriptor.manifest.name;
    let config_path = descriptor.root.join("config.yaml");
    let raw_config = if config_path.exists() {
        let text = fs::read_to_string(&config_path).map_err(|source| PluginError::Io {
            path: config_path.clone(),
            source,
        })?;
        let yaml: serde_yaml::Value =
            serde_yaml::from_str(&text).map_err(|error| PluginError::InvalidConfig {
                plugin: plugin.clone(),
                message: error.to_string(),
            })?;
        serde_json::to_value(yaml).map_err(|error| PluginError::InvalidConfig {
            plugin: plugin.clone(),
            message: error.to_string(),
        })?
    } else {
        serde_json::json!({})
    };
    validate_config_schema(descriptor, &raw_config)?;
    let mut config = raw_config
        .get("defaults")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    if let Some(source) = source {
        if let Some(source_config) = raw_config
            .get("sources")
            .and_then(|sources| sources.get(source))
        {
            let mut base = source_config.clone();
            if let Some(object) = base.as_object_mut() {
                object.remove("chats");
            }
            deep_merge(&mut config, &base);
        }
        if let Some(chat) = chat
            && let Some(overrides) = raw_config
                .get("sources")
                .and_then(|sources| sources.get(source))
                .and_then(|source| source.get("chats"))
        {
            if let Some(wildcard) = overrides.get("*") {
                deep_merge(&mut config, wildcard);
            }
            if let Some(chat_override) = overrides.get(chat) {
                deep_merge(&mut config, chat_override);
            }
        }
    }
    if let Some(project) = project
        && let Some(project_override) = raw_config
            .get("projects")
            .and_then(|projects| projects.get(project))
    {
        deep_merge(&mut config, project_override);
    }
    Ok(config)
}

fn validate_config_schema(
    descriptor: &PluginDescriptor,
    config: &Value,
) -> Result<(), PluginError> {
    let Some(schema_path) = &descriptor.manifest.config_schema else {
        return Ok(());
    };
    let path = descriptor.root.join(schema_path);
    let schema_text = fs::read_to_string(&path).map_err(|source| PluginError::Io {
        path: path.clone(),
        source,
    })?;
    let schema: Value =
        serde_json::from_str(&schema_text).map_err(|error| PluginError::InvalidConfig {
            plugin: descriptor.manifest.name.clone(),
            message: format!("invalid JSON Schema: {error}"),
        })?;
    let compiled =
        jsonschema::validator_for(&schema).map_err(|error| PluginError::InvalidConfig {
            plugin: descriptor.manifest.name.clone(),
            message: format!("invalid JSON Schema: {error}"),
        })?;
    compiled
        .validate(config)
        .map_err(|error| PluginError::InvalidConfig {
            plugin: descriptor.manifest.name.clone(),
            message: error.to_string(),
        })
}

/// Validate the original config.yaml document against config.schema.json.
/// Effective merged source/chat/project contexts are produced by config_get(),
/// but are not independently validated against the schema.
pub fn validate_plugin_config(descriptor: &PluginDescriptor) -> Result<(), PluginError> {
    let raw = match read_optional(&descriptor.root.join("config.yaml"))? {
        Some(text) => {
            let yaml: serde_yaml::Value =
                serde_yaml::from_str(&text).map_err(|error| PluginError::InvalidConfig {
                    plugin: descriptor.manifest.name.clone(),
                    message: error.to_string(),
                })?;
            serde_json::to_value(yaml).map_err(|error| PluginError::InvalidConfig {
                plugin: descriptor.manifest.name.clone(),
                message: error.to_string(),
            })?
        }
        None => serde_json::json!({}),
    };
    validate_config_schema(descriptor, &raw)
}

fn deep_merge(target: &mut Value, overlay: &Value) {
    match (target, overlay) {
        (Value::Object(target), Value::Object(overlay)) => {
            for (key, value) in overlay {
                deep_merge(target.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
        (target, overlay) => *target = overlay.clone(),
    }
}

/// Compiled-in builtin handler source. A factory is resolved when a plugin
/// descriptor is registered so the handler can read that directory's config.
pub type BuiltinHandlerFactory =
    Arc<dyn Fn(&PluginDescriptor) -> Result<Arc<dyn InternalHandler>, PluginError> + Send + Sync>;

#[derive(Clone)]
enum BuiltinHandler {
    Shared(Arc<dyn InternalHandler>),
    Factory(BuiltinHandlerFactory),
}

#[derive(Clone)]
struct BuiltinHook {
    event: String,
    phase: HookPhase,
    handler: BuiltinHandler,
}

enum PreparedHooks {
    Builtin(Vec<(HookRegistration, Arc<dyn InternalHandler>)>),
    Declarative(Vec<PreprocessorBinding>),
    None,
}

struct PreparedRegistration {
    plugin_name: String,
    manifest_tools: Vec<ManifestMcpTool>,
    compiled_tools: BTreeMap<String, Arc<crate::plugin_tools::CompiledPluginTool>>,
    hooks: PreparedHooks,
}

/// Registration list is the executable-code boundary for builtin plugins.
#[derive(Clone)]
pub struct PluginLoader {
    pool: DbPool,
    hooks: Option<HookEngine>,
    builtins: HashMap<String, Vec<BuiltinHook>>,
    tool_registry: crate::plugin_tools::PluginToolRegistry,
    #[cfg(feature = "ai")]
    ai_queue: Option<Arc<crate::ai_queue::AiQueue>>,
}

impl PluginLoader {
    pub fn new(pool: DbPool, hooks: Option<HookEngine>) -> Self {
        Self {
            pool,
            hooks,
            builtins: HashMap::new(),
            tool_registry: crate::plugin_tools::PluginToolRegistry::new(),
            #[cfg(feature = "ai")]
            ai_queue: None,
        }
    }

    /// Attach the persistent AI queue so plugin API handles built by this
    /// loader can call `ai_enqueue` in production.
    #[cfg(feature = "ai")]
    pub fn with_ai_queue(mut self, queue: Arc<crate::ai_queue::AiQueue>) -> Self {
        self.ai_queue = Some(queue);
        self
    }

    /// Share an existing tool registry with the MCP server so install,
    /// enable, disable and uninstall updates are visible without restart.
    pub fn with_tool_registry(mut self, registry: crate::plugin_tools::PluginToolRegistry) -> Self {
        self.tool_registry = registry;
        self
    }

    pub fn tool_registry(&self) -> crate::plugin_tools::PluginToolRegistry {
        self.tool_registry.clone()
    }

    /// Register a compiled Rust internal handler for a builtin plugin. This
    /// method must be called by code in the binary; YAML cannot supply code.
    pub fn register_builtin_handler(
        &mut self,
        plugin: impl Into<String>,
        event: impl Into<String>,
        phase: HookPhase,
        handler: impl InternalHandler + 'static,
    ) {
        self.builtins
            .entry(plugin.into())
            .or_default()
            .push(BuiltinHook {
                event: event.into(),
                phase,
                handler: BuiltinHandler::Shared(Arc::new(handler)),
            });
    }

    /// Register a compiled Rust handler factory for a builtin plugin. Unlike
    /// `register_builtin_handler`, the factory is invoked with the verified
    /// plugin descriptor during registration, so builtin handlers can derive
    /// their settings from the plugin's validated `config.yaml`.
    pub fn register_builtin_factory(
        &mut self,
        plugin: impl Into<String>,
        event: impl Into<String>,
        phase: HookPhase,
        factory: impl Fn(&PluginDescriptor) -> Result<Arc<dyn InternalHandler>, PluginError>
        + Send
        + Sync
        + 'static,
    ) {
        self.builtins
            .entry(plugin.into())
            .or_default()
            .push(BuiltinHook {
                event: event.into(),
                phase,
                handler: BuiltinHandler::Factory(Arc::new(factory)),
            });
    }

    pub fn mcp_tools(&self) -> BTreeMap<String, Vec<ManifestMcpTool>> {
        self.tool_registry.manifest_tools()
    }

    /// Build a task-10 PluginApi handle for an installed/loaded plugin,
    /// loading its declarative schemas and wiring the shared pool/hook engine.
    pub fn plugin_api(
        &self,
        descriptor: &PluginDescriptor,
    ) -> Result<crate::plugin_api::PluginApi, crate::plugin_api::ApiError> {
        let api = crate::plugin_api::PluginApi::from_descriptor(
            descriptor,
            self.pool.clone(),
            self.hooks.clone(),
        )?;
        #[cfg(feature = "ai")]
        let api = match &self.ai_queue {
            Some(queue) => api.with_ai_queue(queue.clone()),
            None => api,
        };
        Ok(api)
    }

    pub async fn install(
        &self,
        descriptor: &PluginDescriptor,
        config: &AppConfig,
    ) -> Result<PluginInfo, PluginError> {
        let verified_descriptor = load_manifest(&descriptor.root)?;
        let descriptor = &verified_descriptor;
        let manifest = &descriptor.manifest;
        validate_compatibility(manifest, config)?;
        if manifest.kind == PluginKind::Builtin {
            if !self.builtins.contains_key(&manifest.name) {
                return Err(PluginError::BuiltinNotRegistered(manifest.name.clone()));
            }
            if !config.builtin_plugins.contains(&manifest.name) {
                return Err(PluginError::BuiltinNotEnabled(manifest.name.clone()));
            }
        }
        self.ensure_dependencies_installed(manifest).await?;
        validate_plugin_files(descriptor)?;
        validate_plugin_config(descriptor)?;
        self.validate_hook_handlers(descriptor)?;

        if self.plugin_info(&manifest.name).await?.is_some() {
            return Err(PluginError::AlreadyInstalled(manifest.name.clone()));
        }
        // Preflight tool names/hook handlers before DDL: a duplicate tool or
        // bad handler must not leave the plugin installed or a table created.
        let prepared = self.prepare_registration(descriptor)?;
        let install = read_optional(&descriptor.root.join("migrations/install.sql"))?;
        if let Some(sql) = &install {
            validate_migration_sql(&manifest.name, &manifest.tables, "install.sql", sql)?;
        }
        let config_hash = read_optional(&descriptor.root.join("config.yaml"))?
            .as_deref()
            .map(checksum_hex);
        let now = chrono::Utc::now().to_rfc3339();
        let checksum = install.as_deref().map(checksum_hex);
        let schema_version = i64::from(install.is_some());
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                if let (Some(sql), Some(checksum)) = (&install, &checksum) {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                    sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES (?, 1, ?, ?)")
                        .bind(&manifest.name).bind(checksum).bind(&now).execute(&mut *tx).await?;
                }
                for dependency in &manifest.depends_on {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES (?, ?)",
                    )
                    .bind(&manifest.name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                sqlx::query("INSERT INTO core_plugins(name, version, schema_version, enabled, config_hash, installed_at, updated_at) VALUES (?, ?, ?, TRUE, ?, ?, ?)")
                    .bind(&manifest.name).bind(manifest.version.to_string()).bind(schema_version)
                    .bind(config_hash.as_deref()).bind(&now).bind(&now).execute(&mut *tx).await?;
                tx.commit().await?;
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if let (Some(sql), Some(checksum)) = (&install, &checksum) {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                    sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES ($1, 1, $2, $3)")
                        .bind(&manifest.name).bind(checksum).bind(&now).execute(&mut *tx).await?;
                }
                for dependency in &manifest.depends_on {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES ($1, $2)",
                    )
                    .bind(&manifest.name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                sqlx::query("INSERT INTO core_plugins(name, version, schema_version, enabled, config_hash, installed_at, updated_at) VALUES ($1, $2, $3, TRUE, $4, $5, $6)")
                    .bind(&manifest.name).bind(manifest.version.to_string()).bind(schema_version)
                    .bind(config_hash.as_deref()).bind(&now).bind(&now).execute(&mut *tx).await?;
                tx.commit().await?;
            }
            DbPool::MySql(pool) => {
                // MySQL DDL implicitly commits; the metadata is written only
                // after the full SQL script succeeds and cannot promise DDL rollback.
                let mut tx = pool.begin().await?;
                if let (Some(sql), Some(checksum)) = (&install, &checksum) {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                    sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES (?, 1, ?, ?)")
                        .bind(&manifest.name).bind(checksum).bind(&now).execute(&mut *tx).await?;
                }
                for dependency in &manifest.depends_on {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES (?, ?)",
                    )
                    .bind(&manifest.name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                sqlx::query("INSERT INTO core_plugins(name, version, schema_version, enabled, config_hash, installed_at, updated_at) VALUES (?, ?, ?, TRUE, ?, ?, ?)")
                    .bind(&manifest.name).bind(manifest.version.to_string()).bind(schema_version)
                    .bind(config_hash.as_deref()).bind(&now).bind(&now).execute(&mut *tx).await?;
                tx.commit().await?;
            }
        }
        let info = PluginInfo {
            name: manifest.name.clone(),
            version: manifest.version.to_string(),
            schema_version,
            enabled: true,
        };
        if let Err(error) = self.apply_registration(prepared) {
            // Compensate metadata if registration fails after commit (e.g. a
            // concurrent tool-name race); hooks/registry were not mutated by
            // apply_registration on a registry conflict.
            let _ = self
                .uninstall_transactional(&manifest.name, None, false, &[])
                .await;
            return Err(error);
        }
        tracing::info!(plugin = %manifest.name, version = %manifest.version, "plugin installed");
        Ok(info)
    }

    pub async fn upgrade(
        &self,
        descriptor: &PluginDescriptor,
        config: &AppConfig,
    ) -> Result<PluginInfo, PluginError> {
        let verified_descriptor = load_manifest(&descriptor.root)?;
        let descriptor = &verified_descriptor;
        let manifest = &descriptor.manifest;
        validate_compatibility(manifest, config)?;
        if manifest.kind == PluginKind::Builtin && !config.builtin_plugins.contains(&manifest.name)
        {
            return Err(PluginError::BuiltinNotEnabled(manifest.name.clone()));
        }
        self.ensure_dependencies_installed(manifest).await?;
        validate_plugin_files(descriptor)?;
        validate_plugin_config(descriptor)?;
        self.validate_hook_handlers(descriptor)?;
        let mut info = self
            .plugin_info(&manifest.name)
            .await?
            .ok_or_else(|| PluginError::NotInstalled(manifest.name.clone()))?;
        // Preflight conflicts (including a new tool name colliding with
        // another plugin) before applying upgrades or updating metadata.
        let prepared = self.prepare_registration(descriptor)?;
        let files = load_upgrade_files(descriptor)?;
        let applied = self.plugin_migration_checksums(&manifest.name).await?;
        for (version, checksum) in &applied {
            let actual = if *version == 1 {
                read_optional(&descriptor.root.join("migrations/install.sql"))?
                    .as_deref()
                    .map(checksum_hex)
            } else {
                files
                    .iter()
                    .find(|(file_version, _, _)| file_version == version)
                    .map(|(_, _, checksum)| checksum.clone())
            };
            if actual.as_deref() != Some(checksum.as_str()) {
                return Err(PluginError::ChecksumMismatch {
                    plugin: manifest.name.clone(),
                    version: *version,
                    recorded: checksum.clone(),
                    actual: actual.unwrap_or_else(|| "<missing>".into()),
                });
            }
        }
        let mut pending = files
            .into_iter()
            .filter(|(version, _, _)| *version > info.schema_version)
            .collect::<Vec<_>>();
        pending.sort_by_key(|(version, _, _)| *version);
        for (index, (version, _, _)) in pending.iter().enumerate() {
            let expected = info.schema_version + 1 + index as i64;
            if *version != expected {
                return Err(PluginError::MissingUpgrade {
                    plugin: manifest.name.clone(),
                    current: expected - 1,
                    next: expected,
                });
            }
        }
        for (version, sql, checksum) in pending {
            validate_migration_sql(
                &manifest.name,
                &manifest.tables,
                &format!("upgrades/{version:03}.sql"),
                &sql,
            )?;
            self.apply_upgrade(&manifest.name, version, &sql, &checksum)
                .await?;
            info.schema_version = version;
        }
        let config_hash = read_optional(&descriptor.root.join("config.yaml"))?
            .as_deref()
            .map(checksum_hex);
        self.update_plugin_version(
            &manifest.name,
            &manifest.version.to_string(),
            info.schema_version,
            config_hash.as_deref(),
        )
        .await?;
        self.replace_plugin_dependencies(&manifest.name, &manifest.depends_on)
            .await?;
        info.version = manifest.version.to_string();
        if info.enabled {
            self.apply_registration(prepared)?;
        } else {
            if let Some(hooks) = &self.hooks {
                hooks.unregister_plugin(&manifest.name);
            }
            self.tool_registry.remove_plugin(&manifest.name);
        }
        Ok(info)
    }

    pub async fn disable(&self, name: &str) -> Result<(), PluginError> {
        self.plugin_info(name)
            .await?
            .ok_or_else(|| PluginError::NotInstalled(name.to_string()))?;
        self.ensure_no_enabled_dependents(name).await?;
        self.set_enabled(name, false).await?;
        if let Some(hooks) = &self.hooks {
            hooks.unregister_plugin(name);
        }
        self.tool_registry.remove_plugin(name);
        Ok(())
    }

    pub async fn enable(
        &self,
        descriptor: &PluginDescriptor,
        config: &AppConfig,
    ) -> Result<(), PluginError> {
        let verified_descriptor = load_manifest(&descriptor.root)?;
        let descriptor = &verified_descriptor;
        validate_compatibility(&descriptor.manifest, config)?;
        validate_plugin_files(descriptor)?;
        validate_plugin_config(descriptor)?;
        self.validate_hook_handlers(descriptor)?;
        if descriptor.manifest.kind == PluginKind::Builtin {
            if !self.builtins.contains_key(&descriptor.manifest.name) {
                return Err(PluginError::BuiltinNotRegistered(
                    descriptor.manifest.name.clone(),
                ));
            }
            if !config.builtin_plugins.contains(&descriptor.manifest.name) {
                return Err(PluginError::BuiltinNotEnabled(
                    descriptor.manifest.name.clone(),
                ));
            }
        }
        if self.plugin_info(&descriptor.manifest.name).await?.is_none() {
            return Err(PluginError::NotInstalled(descriptor.manifest.name.clone()));
        }
        self.ensure_dependencies_installed(&descriptor.manifest)
            .await?;
        self.ensure_dependencies_enabled(&descriptor.manifest)
            .await?;
        let prepared = self.prepare_registration(descriptor)?;
        self.apply_registration(prepared)?;
        if let Err(error) = self.set_enabled(&descriptor.manifest.name, true).await {
            if let Some(hooks) = &self.hooks {
                hooks.unregister_plugin(&descriptor.manifest.name);
            }
            self.tool_registry.remove_plugin(&descriptor.manifest.name);
            return Err(error);
        }
        Ok(())
    }

    pub async fn uninstall(
        &self,
        descriptor: &PluginDescriptor,
        purge_data: bool,
    ) -> Result<(), PluginError> {
        let verified_descriptor = load_manifest(&descriptor.root)?;
        let descriptor = &verified_descriptor;
        let name = &descriptor.manifest.name;
        self.plugin_info(name)
            .await?
            .ok_or_else(|| PluginError::NotInstalled(name.to_string()))?;
        self.ensure_no_enabled_dependents(name).await?;
        let teardown = read_optional(&descriptor.root.join("migrations/uninstall.sql"))?;
        if let Some(sql) = &teardown {
            validate_migration_sql(name, &descriptor.manifest.tables, "uninstall.sql", sql)?;
        } else if !descriptor.manifest.tables.is_empty() {
            // Default uninstall preserves plugin data when there is no explicit
            // teardown migration. This avoids destructive inference.
            if !purge_data {
                tracing::warn!(plugin = %name, "uninstall has no uninstall.sql; plugin tables retained");
            }
        }
        self.uninstall_transactional(
            name,
            teardown.as_deref(),
            purge_data && teardown.is_none(),
            &descriptor.manifest.tables,
        )
        .await?;
        if let Some(hooks) = &self.hooks {
            hooks.unregister_plugin(name);
        }
        self.tool_registry.remove_plugin(name);
        Ok(())
    }

    async fn uninstall_transactional(
        &self,
        name: &str,
        teardown: Option<&str>,
        purge_tables: bool,
        tables: &[String],
    ) -> Result<(), PluginError> {
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                if let Some(sql) = teardown {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                } else if purge_tables {
                    for table in tables.iter().rev() {
                        sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {table}"))
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                sqlx::query("DELETE FROM core_plugin_migrations WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugins WHERE name = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                if let Some(sql) = teardown {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                } else if purge_tables {
                    for table in tables.iter().rev() {
                        sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {table}"))
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                sqlx::query("DELETE FROM core_plugin_migrations WHERE plugin = $1")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = $1")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugins WHERE name = $1")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
            DbPool::MySql(pool) => {
                // MySQL DDL causes implicit commits; the metadata cleanup is
                // still performed after a successful teardown script.
                let mut tx = pool.begin().await?;
                if let Some(sql) = teardown {
                    sqlx::raw_sql(sql).execute(&mut *tx).await?;
                } else if purge_tables {
                    for table in tables.iter().rev() {
                        sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {table}"))
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                sqlx::query("DELETE FROM core_plugin_migrations WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM core_plugins WHERE name = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }

    pub async fn list(&self) -> Result<Vec<PluginInfo>, PluginError> {
        let sql = "SELECT name, version, schema_version, enabled FROM core_plugins ORDER BY name";
        match &self.pool {
            DbPool::Sqlite(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(sql)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(plugin_info_from_row)
                .collect()),
            DbPool::Postgres(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(sql)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(plugin_info_from_row)
                .collect()),
            DbPool::MySql(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(sql)
                .fetch_all(pool)
                .await?
                .into_iter()
                .map(plugin_info_from_row)
                .collect()),
        }
    }

    /// Register the persisted enabled set into a fresh in-process engine.
    /// Dependencies are checked by `enable`; the database order is stable.
    pub async fn load_enabled(
        &self,
        plugins_dir: &Path,
        config: &AppConfig,
    ) -> Result<(), PluginError> {
        let installed = self.list().await?;
        for plugin in installed.into_iter().filter(|plugin| plugin.enabled) {
            let descriptor = load_manifest(&plugins_dir.join(&plugin.name))?;
            validate_compatibility(&descriptor.manifest, config)?;
            validate_plugin_files(&descriptor)?;
            validate_plugin_config(&descriptor)?;
            if descriptor.manifest.kind == PluginKind::Builtin
                && !config.builtin_plugins.contains(&descriptor.manifest.name)
            {
                return Err(PluginError::BuiltinNotEnabled(
                    descriptor.manifest.name.clone(),
                ));
            }
            self.validate_hook_handlers(&descriptor)?;
            self.ensure_dependencies_installed(&descriptor.manifest)
                .await?;
            self.ensure_dependencies_enabled(&descriptor.manifest)
                .await?;
            self.replace_plugin_dependencies(
                &descriptor.manifest.name,
                &descriptor.manifest.depends_on,
            )
            .await?;
            self.register_descriptor(&descriptor)?;
        }
        Ok(())
    }

    async fn plugin_info(&self, name: &str) -> Result<Option<PluginInfo>, PluginError> {
        let sql = "SELECT name, version, schema_version, enabled FROM core_plugins WHERE name = ";
        match &self.pool {
            DbPool::Sqlite(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(&format!(
                "{sql}?"
            ))
            .bind(name)
            .fetch_optional(pool)
            .await?
            .map(plugin_info_from_row)),
            DbPool::Postgres(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(
                &format!("{sql}$1"),
            )
            .bind(name)
            .fetch_optional(pool)
            .await?
            .map(plugin_info_from_row)),
            DbPool::MySql(pool) => Ok(sqlx::query_as::<_, (String, String, i64, bool)>(&format!(
                "{sql}?"
            ))
            .bind(name)
            .fetch_optional(pool)
            .await?
            .map(plugin_info_from_row)),
        }
    }

    async fn ensure_dependencies_installed(
        &self,
        manifest: &PluginManifest,
    ) -> Result<(), PluginError> {
        let installed = self.list().await?;
        for dependency in &manifest.depends_on {
            if !installed.iter().any(|entry| entry.name == *dependency) {
                return Err(PluginError::MissingDependency {
                    plugin: manifest.name.clone(),
                    dependency: dependency.clone(),
                });
            }
        }
        Ok(())
    }

    async fn ensure_dependencies_enabled(
        &self,
        manifest: &PluginManifest,
    ) -> Result<(), PluginError> {
        let installed = self.list().await?;
        for dependency in &manifest.depends_on {
            if !installed
                .iter()
                .any(|entry| entry.name == *dependency && entry.enabled)
            {
                return Err(PluginError::DependencyDisabled {
                    plugin: manifest.name.clone(),
                    dependency: dependency.clone(),
                });
            }
        }
        Ok(())
    }

    async fn ensure_no_enabled_dependents(&self, name: &str) -> Result<(), PluginError> {
        let sql = "SELECT p.name FROM core_plugin_dependencies d \
                   JOIN core_plugins p ON p.name = d.plugin \
                   WHERE d.dependency = ? AND p.enabled = TRUE ORDER BY p.name";
        let dependents = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_scalar::<_, String>(sql)
                    .bind(name)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_scalar::<_, String>(
                    "SELECT p.name FROM core_plugin_dependencies d \
                     JOIN core_plugins p ON p.name = d.plugin \
                     WHERE d.dependency = $1 AND p.enabled = TRUE ORDER BY p.name",
                )
                .bind(name)
                .fetch_all(pool)
                .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_scalar::<_, String>(sql)
                    .bind(name)
                    .fetch_all(pool)
                    .await?
            }
        };
        if !dependents.is_empty() {
            return Err(PluginError::RequiredByEnabled {
                plugin: name.to_string(),
                dependents,
            });
        }
        Ok(())
    }

    async fn replace_plugin_dependencies(
        &self,
        name: &str,
        dependencies: &[String],
    ) -> Result<(), PluginError> {
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                for dependency in dependencies {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES (?, ?)",
                    )
                    .bind(name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = $1")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                for dependency in dependencies {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES ($1, $2)",
                    )
                    .bind(name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::query("DELETE FROM core_plugin_dependencies WHERE plugin = ?")
                    .bind(name)
                    .execute(&mut *tx)
                    .await?;
                for dependency in dependencies {
                    sqlx::query(
                        "INSERT INTO core_plugin_dependencies(plugin, dependency) VALUES (?, ?)",
                    )
                    .bind(name)
                    .bind(dependency)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
            }
        }
        Ok(())
    }

    async fn set_enabled(&self, name: &str, enabled: bool) -> Result<(), PluginError> {
        let now = chrono::Utc::now().to_rfc3339();
        let sql = "UPDATE core_plugins SET enabled = ?, updated_at = ? WHERE name = ?";
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let result = sqlx::query(sql)
                    .bind(enabled)
                    .bind(now)
                    .bind(name)
                    .execute(pool)
                    .await?;
                if result.rows_affected() == 0 {
                    return Err(PluginError::NotInstalled(name.into()));
                }
            }
            DbPool::Postgres(pool) => {
                let result = sqlx::query(
                    "UPDATE core_plugins SET enabled = $1, updated_at = $2 WHERE name = $3",
                )
                .bind(enabled)
                .bind(now)
                .bind(name)
                .execute(pool)
                .await?;
                if result.rows_affected() == 0 {
                    return Err(PluginError::NotInstalled(name.into()));
                }
            }
            DbPool::MySql(pool) => {
                let result = sqlx::query(sql)
                    .bind(enabled)
                    .bind(now)
                    .bind(name)
                    .execute(pool)
                    .await?;
                if result.rows_affected() == 0 {
                    return Err(PluginError::NotInstalled(name.into()));
                }
            }
        }
        Ok(())
    }

    async fn plugin_migration_checksums(
        &self,
        name: &str,
    ) -> Result<BTreeMap<i64, String>, PluginError> {
        let sql = "SELECT version, checksum FROM core_plugin_migrations WHERE plugin = ";
        let rows = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as::<_, (i64, String)>(&format!("{sql}?"))
                    .bind(name)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as::<_, (i64, String)>(&format!("{sql}$1"))
                    .bind(name)
                    .fetch_all(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as::<_, (i64, String)>(&format!("{sql}?"))
                    .bind(name)
                    .fetch_all(pool)
                    .await?
            }
        };
        Ok(rows.into_iter().collect())
    }

    async fn apply_upgrade(
        &self,
        name: &str,
        version: i64,
        sql: &str,
        checksum: &str,
    ) -> Result<(), PluginError> {
        let now = chrono::Utc::now().to_rfc3339();
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::raw_sql(sql).execute(&mut *tx).await?;
                sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES (?, ?, ?, ?)")
                    .bind(name).bind(version).bind(checksum).bind(&now).execute(&mut *tx).await?;
                sqlx::query(
                    "UPDATE core_plugins SET schema_version = ?, updated_at = ? WHERE name = ?",
                )
                .bind(version)
                .bind(now)
                .bind(name)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::raw_sql(sql).execute(&mut *tx).await?;
                sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES ($1, $2, $3, $4)")
                    .bind(name).bind(version).bind(checksum).bind(&now).execute(&mut *tx).await?;
                sqlx::query(
                    "UPDATE core_plugins SET schema_version = $1, updated_at = $2 WHERE name = $3",
                )
                .bind(version)
                .bind(now)
                .bind(name)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
            DbPool::MySql(pool) => {
                let mut tx = pool.begin().await?;
                sqlx::raw_sql(sql).execute(&mut *tx).await?;
                sqlx::query("INSERT INTO core_plugin_migrations(plugin, version, checksum, applied_at) VALUES (?, ?, ?, ?)")
                    .bind(name).bind(version).bind(checksum).bind(&now).execute(&mut *tx).await?;
                sqlx::query(
                    "UPDATE core_plugins SET schema_version = ?, updated_at = ? WHERE name = ?",
                )
                .bind(version)
                .bind(now)
                .bind(name)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }

    async fn update_plugin_version(
        &self,
        name: &str,
        version: &str,
        schema_version: i64,
        config_hash: Option<&str>,
    ) -> Result<(), PluginError> {
        let now = chrono::Utc::now().to_rfc3339();
        match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query("UPDATE core_plugins SET version = ?, schema_version = ?, config_hash = ?, updated_at = ? WHERE name = ?").bind(version).bind(schema_version).bind(config_hash).bind(now).bind(name).execute(pool).await?;
            }
            DbPool::Postgres(pool) => {
                sqlx::query("UPDATE core_plugins SET version = $1, schema_version = $2, config_hash = $3, updated_at = $4 WHERE name = $5").bind(version).bind(schema_version).bind(config_hash).bind(now).bind(name).execute(pool).await?;
            }
            DbPool::MySql(pool) => {
                sqlx::query("UPDATE core_plugins SET version = ?, schema_version = ?, config_hash = ?, updated_at = ? WHERE name = ?").bind(version).bind(schema_version).bind(config_hash).bind(now).bind(name).execute(pool).await?;
            }
        }
        Ok(())
    }

    /// Prepare all fallible registration work (tool loading/preflight and
    /// hook handler construction) without mutating hooks or the registry.
    fn prepare_registration(
        &self,
        descriptor: &PluginDescriptor,
    ) -> Result<PreparedRegistration, PluginError> {
        let manifest = &descriptor.manifest;
        let compiled_tools = crate::plugin_tools::load_plugin_tools(
            &manifest.name,
            &manifest.tables,
            &manifest.mcp_tools,
            &descriptor.root,
        )
        .map_err(|error| {
            crate::plugin_tools::plugin_error_from_api(&manifest.name, "<mcp>", error)
        })?;
        self.tool_registry
            .preflight_plugin(&manifest.name, &compiled_tools)
            .map_err(|error| {
                crate::plugin_tools::plugin_error_from_api(&manifest.name, "<mcp>", error)
            })?;
        let hooks = if self.hooks.is_some() {
            if manifest.kind == PluginKind::Builtin {
                let mut handlers = Vec::new();
                for hook in &manifest.hooks {
                    if hook.handler != "internal" {
                        return Err(PluginError::Manifest {
                            path: descriptor.root.join("manifest.yaml"),
                            message: "builtin hooks must use handler: internal".into(),
                        });
                    }
                    let phase = convert_phase(hook.phase);
                    let builtin = self
                        .builtins
                        .get(&manifest.name)
                        .and_then(|handlers| {
                            handlers.iter().find(|binding| {
                                binding.event == hook.event && binding.phase == phase
                            })
                        })
                        .ok_or_else(|| PluginError::InternalHandlerMissing {
                            plugin: manifest.name.clone(),
                            event: hook.event.clone(),
                        })?;
                    let registration = hook_registration(manifest, hook);
                    let handler = match &builtin.handler {
                        BuiltinHandler::Shared(handler) => handler.clone(),
                        BuiltinHandler::Factory(factory) => factory(descriptor)?,
                    };
                    handlers.push((registration, handler));
                }
                PreparedHooks::Builtin(handlers)
            } else {
                let mut bindings = Vec::new();
                for hook in &manifest.hooks {
                    if hook.handler == "internal" {
                        return Err(PluginError::Manifest {
                            path: descriptor.root.join("manifest.yaml"),
                            message:
                                "declarative plugins cannot declare executable internal handlers"
                                    .into(),
                        });
                    }
                    let registration = hook_registration(manifest, hook);
                    bindings.push(PreprocessorBinding {
                        registration,
                        config_ref: hook.handler.clone(),
                    });
                }
                PreparedHooks::Declarative(bindings)
            }
        } else {
            PreparedHooks::None
        };
        Ok(PreparedRegistration {
            plugin_name: manifest.name.clone(),
            manifest_tools: manifest.mcp_tools.clone(),
            compiled_tools,
            hooks,
        })
    }

    /// Apply a prepared registration atomically with respect to failures:
    /// the registry is updated first (fallible, leaves the old entry intact on
    /// conflict), then hooks are replaced without fallible work. On conflict
    /// neither hooks nor registry change.
    fn apply_registration(&self, prepared: PreparedRegistration) -> Result<(), PluginError> {
        let plugin_name = prepared.plugin_name;
        self.tool_registry
            .register_plugin(
                &plugin_name,
                prepared.manifest_tools,
                prepared.compiled_tools,
            )
            .map_err(|error| {
                crate::plugin_tools::plugin_error_from_api(&plugin_name, "<mcp>", error)
            })?;
        if let Some(engine) = &self.hooks {
            engine.unregister_plugin(&plugin_name);
            match prepared.hooks {
                PreparedHooks::Builtin(handlers) => {
                    for (registration, handler) in handlers {
                        engine.register_shared(registration, handler);
                    }
                }
                PreparedHooks::Declarative(bindings) => {
                    for binding in bindings {
                        engine.register_preprocessor(binding);
                    }
                }
                PreparedHooks::None => {}
            }
        }
        Ok(())
    }

    fn register_descriptor(&self, descriptor: &PluginDescriptor) -> Result<(), PluginError> {
        let prepared = self.prepare_registration(descriptor)?;
        self.apply_registration(prepared)
    }

    fn validate_hook_handlers(&self, descriptor: &PluginDescriptor) -> Result<(), PluginError> {
        let manifest = &descriptor.manifest;
        if manifest.kind == PluginKind::Declarative {
            if let Some(hook) = manifest
                .hooks
                .iter()
                .find(|hook| hook.handler == "internal")
            {
                return Err(PluginError::Manifest {
                    path: descriptor.root.join("manifest.yaml"),
                    message: format!(
                        "declarative hook '{}' cannot use handler: internal",
                        hook.event
                    ),
                });
            }
            return Ok(());
        }
        if !self.builtins.contains_key(&manifest.name) {
            return Err(PluginError::BuiltinNotRegistered(manifest.name.clone()));
        }
        for hook in &manifest.hooks {
            let phase = convert_phase(hook.phase);
            let found = self.builtins.get(&manifest.name).is_some_and(|handlers| {
                handlers
                    .iter()
                    .any(|binding| binding.event == hook.event && binding.phase == phase)
            });
            if hook.handler != "internal" || !found {
                return Err(PluginError::InternalHandlerMissing {
                    plugin: manifest.name.clone(),
                    event: hook.event.clone(),
                });
            }
        }
        Ok(())
    }
}

fn convert_phase(phase: HookPhaseName) -> HookPhase {
    match phase {
        HookPhaseName::PreCommit => HookPhase::PreCommit,
        HookPhaseName::PostCommit => HookPhase::PostCommit,
    }
}

fn hook_registration(manifest: &PluginManifest, hook: &ManifestHook) -> HookRegistration {
    let mut registration =
        HookRegistration::new(&manifest.name, &hook.event, convert_phase(hook.phase));
    if let Some(policy) = hook.on_error {
        registration = registration.on_error(match policy {
            OnErrorName::Rollback => OnError::Rollback,
            OnErrorName::Continue => OnError::Continue,
        });
    }
    registration
}

fn plugin_info_from_row(row: (String, String, i64, bool)) -> PluginInfo {
    PluginInfo {
        name: row.0,
        version: row.1,
        schema_version: row.2,
        enabled: row.3,
    }
}

fn validate_plugin_files(descriptor: &PluginDescriptor) -> Result<(), PluginError> {
    let manifest = &descriptor.manifest;
    if manifest.kind == PluginKind::Declarative {
        validate_declarative_tree(&descriptor.root, &manifest.name)?;
    }
    let install = descriptor.root.join("migrations/install.sql");
    if let Some(sql) = read_optional(&install)? {
        validate_migration_sql(&manifest.name, &manifest.tables, "install.sql", &sql)?;
    }
    let uninstall = descriptor.root.join("migrations/uninstall.sql");
    if let Some(sql) = read_optional(&uninstall)? {
        validate_migration_sql(&manifest.name, &manifest.tables, "uninstall.sql", &sql)?;
    }
    let _ = load_upgrade_files(descriptor)?;
    for hook in &manifest.hooks {
        if hook.handler != "internal" {
            let file = descriptor.root.join(&hook.handler);
            if !file.is_file() {
                return Err(PluginError::Manifest {
                    path: descriptor.root.join("manifest.yaml"),
                    message: format!("hook handler '{}' does not exist", hook.handler),
                });
            }
        }
    }
    for tool in &manifest.mcp_tools {
        if !descriptor.root.join(&tool.handler).is_file() {
            return Err(PluginError::Manifest {
                path: descriptor.root.join("manifest.yaml"),
                message: format!("MCP handler '{}' does not exist", tool.handler),
            });
        }
    }
    crate::plugin_tools::validate_plugin_tools(
        &manifest.name,
        &manifest.tables,
        &manifest.mcp_tools,
        &descriptor.root,
    )?;
    for (directory, extension) in [
        ("preprocessors", "yaml"),
        ("schemas", "yaml"),
        ("mcp", "yaml"),
    ] {
        validate_yaml_files(&descriptor.root.join(directory), extension)?;
    }
    crate::plugin_api::validate_plugin_schemas(descriptor).map_err(|error| match error {
        crate::plugin_api::ApiError::InvalidSchema {
            plugin,
            schema,
            message,
        } => PluginError::InvalidSchema {
            plugin,
            schema,
            message,
        },
        other => PluginError::InvalidSchema {
            plugin: manifest.name.clone(),
            schema: "<schemas>".into(),
            message: other.to_string(),
        },
    })?;
    Ok(())
}

fn validate_yaml_files(dir: &Path, extension: &str) -> Result<(), PluginError> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(|source| PluginError::Io {
        path: dir.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| PluginError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if path.is_dir() {
            validate_yaml_files(&path, extension)?;
        } else if path.extension().is_some_and(|ext| ext == extension) {
            let contents = fs::read_to_string(&path).map_err(|source| PluginError::Io {
                path: path.clone(),
                source,
            })?;
            serde_yaml::from_str::<serde_yaml::Value>(&contents).map_err(|error| {
                PluginError::Manifest {
                    path: path.clone(),
                    message: format!("invalid {extension} document: {error}"),
                }
            })?;
        }
    }
    Ok(())
}

fn load_upgrade_files(
    descriptor: &PluginDescriptor,
) -> Result<Vec<(i64, String, String)>, PluginError> {
    let dir = descriptor.root.join("migrations/upgrades");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut upgrades = Vec::new();
    for entry in fs::read_dir(&dir).map_err(|source| PluginError::Io {
        path: dir.clone(),
        source,
    })? {
        let entry = entry.map_err(|source| PluginError::Io {
            path: dir.clone(),
            source,
        })?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "sql") {
            continue;
        }
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let digits = file_name.strip_suffix(".sql").unwrap_or_default();
        if digits.len() != 3 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(PluginError::InvalidUpgradeName {
                plugin: descriptor.manifest.name.clone(),
                filename: file_name.into(),
            });
        }
        let version = digits
            .parse::<i64>()
            .map_err(|_| PluginError::InvalidUpgradeName {
                plugin: descriptor.manifest.name.clone(),
                filename: file_name.into(),
            })?;
        let sql = fs::read_to_string(&path).map_err(|source| PluginError::Io {
            path: path.clone(),
            source,
        })?;
        validate_migration_sql(
            &descriptor.manifest.name,
            &descriptor.manifest.tables,
            &format!("upgrades/{file_name}"),
            &sql,
        )?;
        upgrades.push((version, sql.clone(), checksum_hex(&sql)));
    }
    upgrades.sort_by_key(|(version, _, _)| *version);
    Ok(upgrades)
}

fn read_optional(path: &Path) -> Result<Option<String>, PluginError> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(PluginError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn checksum_hex(contents: &str) -> String {
    hex::encode(Sha256::digest(contents.as_bytes()))
}
