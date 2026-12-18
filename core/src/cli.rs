//! CLI shell (clap derive). [`run_cli`] is the single testable entry point:
//! it parses arguments (without the binary name), dispatches, and returns
//! the process exit code instead of calling `process::exit`, so tests can
//! exercise help/stub/error paths in-process.
//!
//! Exit codes: `0` success (including `--help`), `1` config/logging/startup
//! failure, `2` CLI parse error or a not-yet-implemented stub subcommand.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use clap::error::ErrorKind;
use clap::{Parser, Subcommand};

use crate::bootstrap::bootstrap;
use crate::config::AppConfig;
use crate::logging;

const ABOUT: &str =
    "ChatSink (se-memory) — local message-history aggregator with MCP (skeleton, M0)";

#[derive(Debug, Parser)]
#[command(name = "se-memory", version, about = ABOUT, arg_required_else_help = true)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start the ChatSink server (reads config, logs startup, waits for Ctrl-C)
    Serve {
        /// Path to the YAML config file
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// Install a plugin from a directory
    InstallPlugin {
        /// Path to the plugin directory
        path: PathBuf,
        /// Application config used for DB connectivity
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// List installed plugins
    ListPlugins {
        /// Application config used for DB connectivity
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// Enable an installed plugin and register its hooks
    EnablePlugin {
        name: String,
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// Disable an installed plugin without removing its tables
    DisablePlugin {
        name: String,
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// Uninstall a plugin; --purge-data drops its declared tables if no teardown migration exists
    UninstallPlugin {
        name: String,
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        #[arg(long)]
        purge_data: bool,
    },
    /// Serve read-only MCP core tools over stdio (for CLI agents)
    #[cfg(feature = "mcp")]
    Mcp {
        /// Path to the YAML config file
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
    },
    /// Run backfill orchestration (not implemented yet, task 21)
    Backfill,
    /// Back up SQLite database + CAS files into an output directory
    Backup {
        /// Path to the YAML config file
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        /// Output directory for db.sqlite, files/ and manifest.json
        #[arg(long)]
        out: PathBuf,
    },
    /// Restore SQLite database + CAS files from a backup directory into a clean location
    Restore {
        /// Path to the YAML config file (target database/files_dir must not exist yet)
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        /// Backup directory produced by `backup`
        #[arg(long)]
        from: PathBuf,
    },
    /// Import a local export into the store (telegram-desktop, discord-chat-exporter, claude-jsonl)
    Import {
        /// Export kind: telegram-desktop | discord-chat-exporter | claude-jsonl
        kind: String,
        /// Path to the export file or directory
        path: PathBuf,
        /// Source identifier (defaults per kind; Claude sessions use sessions:claude_code)
        #[arg(long)]
        source_id: Option<String>,
        /// Application config used for DB connectivity, files_dir and logging
        #[arg(long, default_value = "config.yaml")]
        config: PathBuf,
        /// Optional project id assigned to imported chats/sessions
        #[arg(long)]
        project: Option<String>,
        /// Optional chat/session filter (external id or internal chat id)
        #[arg(long)]
        chat: Option<String>,
    },
}

/// Parse `args` (without argv[0]) and run the requested subcommand.
/// Returns the intended process exit code.
pub fn run_cli(args: Vec<String>) -> i32 {
    let mut argv: Vec<String> = Vec::with_capacity(args.len() + 1);
    argv.push("se-memory".to_string());
    argv.extend(args);

    let cli = match Cli::try_parse_from(&argv) {
        Ok(cli) => cli,
        Err(err) => {
            let _ = err.print();
            return match err.kind() {
                ErrorKind::DisplayHelp
                | ErrorKind::DisplayVersion
                | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => 0,
                _ => 2,
            };
        }
    };

    match cli.command {
        Command::Serve { config } => serve(&config),
        Command::InstallPlugin { path, config } => {
            run_plugin_command(&config, |loader, app_config| async move {
                let descriptor = crate::plugins::load_manifest(&path)?;
                let info = loader.install(&descriptor, &app_config).await?;
                println!(
                    "installed plugin {} {} (schema_version={})",
                    info.name, info.version, info.schema_version
                );
                Ok(())
            })
        }
        Command::ListPlugins { config } => {
            run_plugin_command(&config, |loader, _app_config| async move {
                for plugin in loader.list().await? {
                    println!(
                        "{}\t{}\tschema={}\t{}",
                        plugin.name,
                        plugin.version,
                        plugin.schema_version,
                        if plugin.enabled {
                            "enabled"
                        } else {
                            "disabled"
                        }
                    );
                }
                Ok(())
            })
        }
        Command::EnablePlugin { name, config } => {
            run_plugin_command(&config, move |loader, app_config| async move {
                let descriptor = crate::plugins::load_manifest(
                    &PathBuf::from(&app_config.plugins_dir).join(&name),
                )?;
                loader.enable(&descriptor, &app_config).await?;
                println!("enabled plugin {name}");
                Ok(())
            })
        }
        Command::DisablePlugin { name, config } => {
            run_plugin_command(&config, move |loader, _app_config| async move {
                loader.disable(&name).await?;
                println!("disabled plugin {name}");
                Ok(())
            })
        }
        Command::UninstallPlugin {
            name,
            config,
            purge_data,
        } => run_plugin_command(&config, move |loader, app_config| async move {
            let descriptor =
                crate::plugins::load_manifest(&PathBuf::from(&app_config.plugins_dir).join(&name))?;
            loader.uninstall(&descriptor, purge_data).await?;
            println!("uninstalled plugin {name}");
            Ok(())
        }),
        #[cfg(feature = "mcp")]
        Command::Mcp { config } => mcp_stdio(&config),
        Command::Backfill => {
            println!("backfill: not implemented");
            2
        }
        Command::Backup { config, out } => run_backup_command(&config, &out),
        Command::Restore { config, from } => run_restore_command(&config, &from),
        Command::Import {
            kind,
            path,
            source_id,
            config,
            project,
            chat,
        } => run_import(&kind, &path, source_id, &config, project, chat),
    }
}

fn append_cli_import_log(
    logging: &crate::config::LoggingConfig,
    report: &crate::importers::ImportReport,
) {
    let path = std::path::Path::new(&logging.file);
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = logging::rotate_if_needed(
        path,
        logging.rotate_mb.saturating_mul(1024 * 1024),
        logging.keep_files,
    );
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        use std::io::Write as _;
        let line = format!(
            "{} INFO  plugin=importers {}\n",
            chrono::Utc::now().to_rfc3339(),
            report.summary_line()
        );
        let _ = file.write_all(line.as_bytes());
        let _ = file.flush();
    }
}

/// `import <kind> <path> [--source-id ...]` implementation (task 22). Loads
/// the selected config/DB, runs the shared importer pipeline and prints a
/// compact report; the same counters are appended to the configured log file.
fn run_import(
    kind_text: &str,
    path: &std::path::Path,
    source_id: Option<String>,
    config_path: &std::path::Path,
    project: Option<String>,
    chat: Option<String>,
) -> i32 {
    let kind = match crate::importers::ImportKind::parse(kind_text) {
        Some(kind) => kind,
        None => {
            eprintln!(
                "error: unknown import kind '{kind_text}' (expected telegram-desktop|discord-chat-exporter|claude-jsonl)"
            );
            return 2;
        }
    };
    let raw_path = path.to_string_lossy();
    if !raw_path.trim_start().starts_with('~') && !path.exists() {
        eprintln!("error: import path does not exist: {}", path.display());
        return 1;
    }
    let config = match AppConfig::load_from_path(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            return 1;
        }
    };
    if let Err(error) = logging::init_logging(&config.logging) {
        eprintln!("error: {error}");
        return 1;
    }
    let source_id = source_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| kind.default_source_id().to_string());
    let project = project
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let chat = chat
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: failed to start async runtime: {error}");
            return 1;
        }
    };
    let migrations_dir = {
        let default = std::path::PathBuf::from(crate::db::DEFAULT_MIGRATIONS_DIR);
        if default.is_dir() {
            default
        } else {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations")
        }
    };
    let result = runtime.block_on(async {
        let pool = crate::db::init(&config, &migrations_dir)
            .await
            .map_err(|error| crate::importers::ImportError::Storage(error.to_string()))?;
        let options = crate::importers::ImportOptions::new(source_id, path)
            .with_files_dir(&config.files_dir)
            .with_server_name(&config.server.server_name)
            .with_project(project)
            .with_chat_filter(chat)
            .with_tailer_config(config.tailer.clone());
        let report = crate::importers::import_path(&pool, kind, options).await?;
        pool.close().await;
        Ok::<_, crate::importers::ImportError>(report)
    });
    match result {
        Ok(report) => {
            println!("{}", report.summary_line());
            append_cli_import_log(&config.logging, &report);
            0
        }
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

fn run_backup_command(config_path: &std::path::Path, out_dir: &std::path::Path) -> i32 {
    let config = match AppConfig::load_from_path(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            return 1;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: failed to start async runtime: {error}");
            return 1;
        }
    };
    match runtime.block_on(crate::backup::run_backup(&config, out_dir)) {
        Ok(manifest) => {
            println!(
                "backup complete: db={} cas_files={} cas_bytes={} out={}",
                manifest.database_file,
                manifest.cas_files.len(),
                manifest.cas_bytes,
                out_dir.display()
            );
            0
        }
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

fn run_restore_command(config_path: &std::path::Path, from_dir: &std::path::Path) -> i32 {
    let config = match AppConfig::load_from_path(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            return 1;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: failed to start async runtime: {error}");
            return 1;
        }
    };
    match runtime.block_on(crate::backup::run_restore(&config, from_dir)) {
        Ok(manifest) => {
            println!(
                "restore complete: db={} cas_files={} cas_bytes={} from={}",
                manifest.database_file,
                manifest.cas_files.len(),
                manifest.cas_bytes,
                from_dir.display()
            );
            0
        }
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

fn run_plugin_command<F, Fut>(config_path: &std::path::Path, command: F) -> i32
where
    F: FnOnce(crate::plugins::PluginLoader, AppConfig) -> Fut,
    Fut: std::future::Future<Output = Result<(), crate::plugins::PluginError>>,
{
    let app_config = match AppConfig::load_from_path(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            return 1;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: failed to start async runtime: {error}");
            return 1;
        }
    };
    let result = runtime.block_on(async {
        let pool = crate::db::init(
            &app_config,
            std::path::Path::new(crate::db::DEFAULT_MIGRATIONS_DIR),
        )
        .await
        .map_err(|error| crate::plugins::PluginError::Operation(error.to_string()))?;
        let mut loader = crate::plugins::PluginLoader::new(pool, None);
        crate::builtin_plugins::register_builtin_plugins(&mut loader);
        command(loader, app_config).await
    });
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

/// `mcp` implementation: connect/migrate the configured database and serve
/// the read-only MCP core tools over stdio. No bearer token is required for
/// the local stdio transport.
#[cfg(feature = "mcp")]
fn mcp_stdio(config_path: &std::path::Path) -> i32 {
    mcp_stdio_with_session_env(
        config_path,
        crate::sessions::StdioSessionEnv::from_process_env(),
        std::path::Path::new(crate::db::DEFAULT_MIGRATIONS_DIR),
    )
}

/// Testable variant-C stdio entry point with explicit env and migrations dir.
/// Validates configured env before touching stdio so invalid/revoked bindings
/// fail closed (code 1) instead of hanging on an open stdin pipe.
#[cfg(feature = "mcp")]
fn mcp_stdio_with_session_env(
    config_path: &std::path::Path,
    stdio_session: crate::sessions::StdioSessionEnv,
    migrations_dir: &std::path::Path,
) -> i32 {
    let config = match AppConfig::load_from_path(config_path) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("error: {error}");
            return 1;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: failed to start async runtime: {error}");
            return 1;
        }
    };
    let result = runtime.block_on(async {
        let pool = crate::db::init(&config, migrations_dir)
            .await
            .map_err(|error| error.to_string())?;
        let mut plugin_loader = crate::plugins::PluginLoader::new(pool.clone(), None);
        crate::builtin_plugins::register_builtin_plugins(&mut plugin_loader);
        plugin_loader
            .load_enabled(std::path::Path::new(&config.plugins_dir), &config)
            .await
            .map_err(|error| format!("failed to load enabled plugins: {error}"))?;
        let registry = plugin_loader.tool_registry();
        let stdio_session = if stdio_session.is_empty() {
            None
        } else {
            stdio_session
                .resolve(&pool)
                .await
                .map_err(|error| format!("invalid stdio session binding: {error}"))?;
            Some(stdio_session)
        };
        #[cfg(feature = "semantic")]
        let semantic_retriever = build_semantic_retriever(&pool, &config);
        #[cfg(not(feature = "semantic"))]
        let semantic_retriever: Option<Arc<dyn crate::semantic::SemanticRetriever>> = None;
        crate::mcp::ChatSinkMcp::run_stdio_with_registry_stdio_config_and_semantic(
            Arc::new(pool),
            registry,
            stdio_session,
            config.session_tools.clone(),
            semantic_retriever,
        )
        .await
    });
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

/// Query-only semantic vector retriever for MCP stdio (task 24): needs both
/// `modules.semantic` and `modules.vectorizer`; any init error degrades to
/// FTS fallback instead of failing the MCP server start.
#[cfg(all(feature = "semantic", feature = "mcp"))]
fn build_semantic_retriever(
    pool: &crate::db::DbPool,
    config: &AppConfig,
) -> Option<Arc<dyn crate::semantic::SemanticRetriever>> {
    if !config.modules.semantic || !config.modules.vectorizer {
        return None;
    }
    match crate::vectorizer::Vectorizer::from_config(
        pool.clone(),
        config,
        &crate::config::env_lookup,
    ) {
        Ok(vectorizer) => {
            let retriever: Arc<dyn crate::semantic::SemanticRetriever> = Arc::new(vectorizer);
            Some(retriever)
        }
        Err(error) => {
            tracing::warn!(
                plugin = "core",
                module = "semantic",
                error = %error,
                "semantic vector retriever unavailable; semantic_search uses FTS fallback"
            );
            None
        }
    }
}

/// `serve` implementation: load + validate config, install file logging,
/// run the bootstrap seam, initialize connectors, serve the Matrix CS API,
/// then stop gracefully on Ctrl-C.
fn serve(config_path: &std::path::Path) -> i32 {
    // Read YAML first, then let bootstrap validate the whole config so
    // validation errors have a single owner before any file side effects
    // (logging is installed only after a valid config is in hand).
    let config = match AppConfig::read_from_path_unvalidated(config_path) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("error: {err}");
            return 1;
        }
    };

    let info = match bootstrap(&config) {
        Ok(info) => info,
        Err(err) => {
            eprintln!("error: {err}");
            return 1;
        }
    };

    // NFR-6: HTTP transports require a bearer token. The backfill API is
    // always mounted on api_port and uses the same bearer env as MCP, so the
    // token is mandatory at startup even when `modules.mcp: false` or the
    // build has no `mcp` feature. Fail closed on a missing/empty secret.
    let bearer_token = match config
        .mcp_bearer(&crate::config::env_lookup)
        .filter(|token| !token.is_empty())
    {
        Some(token) => token,
        None => {
            let message = match config.server.mcp_bearer_env.as_deref() {
                Some(name) => format!(
                    "required environment variable '{name}' is not set (HTTP API/MCP bearer)"
                ),
                None => "server.mcp_bearer_env is not configured (HTTP API/MCP bearer is required)"
                    .to_string(),
            };
            eprintln!("error: {message}");
            return 1;
        }
    };
    #[cfg(feature = "mcp")]
    let mcp_bearer = config.modules.mcp.then(|| bearer_token.clone());

    let cron_schedule = match config
        .backfill
        .cron
        .as_deref()
        .map(str::trim)
        .filter(|expr| !expr.is_empty())
    {
        Some(expression) => match crate::backfill::CronSchedule::parse(expression) {
            Ok(schedule) => Some(schedule),
            Err(error) => {
                eprintln!("error: invalid backfill.cron: {error}");
                return 1;
            }
        },
        None => None,
    };

    if let Err(err) = logging::init_logging(&config.logging) {
        eprintln!("error: {err}");
        return 1;
    }
    if !info.bind.is_loopback() {
        tracing::warn!(
            plugin = "core",
            bind = %info.bind,
            "server.bind is not a loopback address; HTTP API/MCP require a bearer token and the sink requires appservice as_token — expose only deliberately behind a firewall"
        );
    }

    // Task 12: resolve the AI key from env at startup. A missing key disables
    // AI with an explicit warning instead of failing startup; ai.enabled alone
    // never pretends the client is usable.
    #[cfg(feature = "ai")]
    let ai_client = match crate::ai::AiClient::from_config(&config.ai, &crate::config::env_lookup) {
        Ok(client) => Some(client),
        Err(error) => {
            tracing::warn!(
                plugin = "core",
                module = "ai",
                error = %error,
                "AI client unavailable; continuing without AI"
            );
            None
        }
    };
    #[cfg(feature = "ai")]
    let ai_ready = ai_client.as_ref().is_some_and(|client| client.is_enabled());

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("error: failed to start async runtime: {err}");
            return 1;
        }
    };

    // Register the Ctrl-C listener before any startup log line is written so
    // a client that reacts to "starting" cannot race the signal handler.
    let signal_failed = Arc::new(AtomicBool::new(false));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let (signal_ready_tx, signal_ready_rx) = tokio::sync::oneshot::channel();
    let signal_shutdown_tx = shutdown_tx.clone();
    let signal_task = runtime.spawn({
        let signal_failed = signal_failed.clone();
        async move {
            let _ = signal_ready_tx.send(());
            if let Err(err) = tokio::signal::ctrl_c().await {
                eprintln!("error: failed to listen for Ctrl-C: {err}");
                signal_failed.store(true, Ordering::SeqCst);
            }
            let _ = signal_shutdown_tx.send(true);
        }
    });
    let _ = runtime.block_on(signal_ready_rx);

    // Task 02: connect the SQL backend selected by `db.driver` and apply
    // the common + per-backend migrations before serving.
    let pool = match runtime.block_on(crate::db::init(
        &config,
        std::path::Path::new(crate::db::DEFAULT_MIGRATIONS_DIR),
    )) {
        Ok(pool) => pool,
        Err(err) => {
            eprintln!("error: {err}");
            return 1;
        }
    };

    let appservices = match runtime.block_on(
        crate::sink::matrix_cs::register_configured_connectors(&pool, &config),
    ) {
        Ok(count) => count,
        Err(err) => {
            eprintln!("error: failed to load Matrix appservice registrations: {err}");
            return 1;
        }
    };

    let listener = match runtime.block_on(tokio::net::TcpListener::bind(SocketAddr::new(
        info.bind,
        info.appservice_port,
    ))) {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("error: failed to bind Matrix CS API: {err}");
            return 1;
        }
    };
    let hooks = crate::hooks::HookEngine::new(pool.clone(), config.hooks.clone());
    // Task 23: optional vectorizer worker + post-commit wake hook. Compiled
    // only with a vectorizer sub-feature; runtime-enabled by modules.vectorizer.
    #[cfg(feature = "vectorizer-base")]
    let (vectorizer_worker, _vectorizer_handle) = if config.modules.vectorizer {
        match crate::vectorizer::Vectorizer::from_config(
            pool.clone(),
            &config,
            &crate::config::env_lookup,
        ) {
            Ok(vectorizer) => {
                let vectorizer = Arc::new(vectorizer);
                crate::vectorizer::register_vectorizer_hook(&hooks, vectorizer.clone());
                let _enter = runtime.enter();
                (Some(vectorizer.start_worker()), Some(vectorizer))
            }
            Err(error) => {
                eprintln!("error: failed to initialize vectorizer: {error}");
                return 1;
            }
        }
    } else {
        (None, None)
    };
    #[cfg(all(feature = "mcp", feature = "semantic"))]
    let semantic_retriever: Option<Arc<dyn crate::semantic::SemanticRetriever>> =
        if config.modules.semantic && config.modules.vectorizer {
            _vectorizer_handle.clone().map(|vectorizer| {
                let retriever: Arc<dyn crate::semantic::SemanticRetriever> = vectorizer;
                retriever
            })
        } else {
            None
        };
    #[cfg(all(feature = "mcp", not(feature = "semantic")))]
    let semantic_retriever: Option<Arc<dyn crate::semantic::SemanticRetriever>> = None;
    #[cfg(feature = "ai")]
    let ai_queue = Arc::new(crate::ai_queue::AiQueue::from_config(
        pool.clone(),
        &config,
        ai_client,
        Some(hooks.clone()),
    ));
    #[cfg(feature = "ai")]
    let ai_summary_context = Some(crate::session_mcp::SummaryAiContext::new(
        ai_queue.clone(),
        config.plugins_dir.clone(),
    ));
    #[cfg(not(feature = "ai"))]
    let ai_summary_context: Option<crate::session_mcp::SummaryAiContext> = None;
    let mut plugin_loader = crate::plugins::PluginLoader::new(pool.clone(), Some(hooks.clone()));
    #[cfg(feature = "ai")]
    {
        plugin_loader = plugin_loader.with_ai_queue(ai_queue.clone());
    }
    crate::builtin_plugins::register_builtin_plugins(&mut plugin_loader);
    if let Err(error) = runtime
        .block_on(plugin_loader.load_enabled(std::path::Path::new(&config.plugins_dir), &config))
    {
        eprintln!("error: failed to load enabled plugins: {error}");
        return 1;
    }
    #[cfg(feature = "mcp")]
    let plugin_tool_registry = plugin_loader.tool_registry();
    // Task 26: built-in Jira polling connector. Opt-in via `connectors.jira`;
    // missing credential env vars disable polling with an explicit warning
    // instead of failing startup. Secrets are never logged.
    #[cfg(feature = "jira")]
    let jira_driver = if config.connectors.jira.enabled {
        let plugin_name = config.connectors.jira.plugin.trim().to_string();
        let installed_enabled = match runtime.block_on(plugin_loader.list()) {
            Ok(plugins) => plugins
                .iter()
                .any(|plugin| plugin.name == plugin_name && plugin.enabled),
            Err(error) => {
                tracing::warn!(
                    plugin = "jira_connector",
                    error = %error,
                    "failed to list plugins; Jira polling not started"
                );
                false
            }
        };
        if !installed_enabled {
            tracing::warn!(
                plugin = "jira_connector",
                plugin_name = %plugin_name,
                "Jira connector enabled in core config but plugin is not installed/enabled; polling not started"
            );
            None
        } else {
            let plugin_dir = PathBuf::from(&config.plugins_dir).join(&plugin_name);
            let built: Result<
                Option<Arc<crate::jira::JiraConnectorDriver>>,
                crate::jira::JiraError,
            > = (|| {
                let descriptor = crate::plugins::load_manifest(&plugin_dir).map_err(|error| {
                    crate::jira::JiraError::PluginUnavailable(error.to_string())
                })?;
                let settings = crate::jira::JiraSettings::from_descriptor(&descriptor)?;
                let auth = match crate::jira::JiraAuth::resolve(
                    &settings,
                    &crate::config::env_lookup,
                ) {
                    Ok(auth) => auth,
                    Err(error @ crate::jira::JiraError::MissingCredentials(_)) => {
                        tracing::warn!(
                            plugin = "jira_connector",
                            source_id = %config.connectors.jira.source_id,
                            error = %error,
                            "Jira polling disabled: credentials environment variables are not set"
                        );
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                let ctx = crate::jira::JiraDriverContext {
                    source_id: config.connectors.jira.source_id.clone(),
                    descriptor,
                    settings,
                    auth,
                    pool: pool.clone(),
                    files_dir: PathBuf::from(&config.files_dir),
                    server_name: config.server.server_name.clone(),
                    hooks: Some(hooks.clone()),
                };
                let driver = crate::jira::JiraConnectorDriver::new(ctx)?;
                tracing::info!(
                    plugin = "jira_connector",
                    source_id = %config.connectors.jira.source_id,
                    plugin_name = %plugin_name,
                    "Jira polling connector enabled"
                );
                Ok(Some(Arc::new(driver)))
            })();
            match built {
                Ok(driver) => driver,
                Err(error) => {
                    tracing::warn!(
                        plugin = "jira_connector",
                        error = %error,
                        "Jira polling connector disabled due to configuration/driver error"
                    );
                    None
                }
            }
        }
    } else {
        None
    };
    #[cfg(feature = "jira")]
    if let Some(driver) = &jira_driver {
        match runtime.block_on(crate::backfill::ConnectorDriver::start(driver.as_ref())) {
            Ok(status) => tracing::info!(
                plugin = "jira_connector",
                source_id = %status.source_id,
                running = status.running,
                "Jira polling connector started"
            ),
            Err(error) => tracing::warn!(
                plugin = "jira_connector",
                source_id = %driver.source_id(),
                error = %error,
                "Jira polling connector start failed"
            ),
        }
    }
    // Task 25: optional media module subscribes to post-commit
    // `attachment.stored` and derives thumbnails/metadata asynchronously.
    // Compiled out entirely without `--features media`; runtime config can
    // still disable it via `modules.media=false`.
    #[cfg(feature = "media")]
    if config.modules.media {
        crate::media::register_media_hook(&hooks, pool.clone(), PathBuf::from(&config.files_dir));
    }
    #[cfg(feature = "ai")]
    let ai_workers = {
        if config.ai.enabled && ai_ready {
            crate::ai_queue::register_declarative_hooks(
                &hooks,
                ai_queue.clone(),
                std::path::Path::new(&config.plugins_dir),
            );
            let _enter = runtime.enter();
            Some(ai_queue.start_workers())
        } else {
            tracing::info!(
                plugin = "core",
                module = "ai",
                enabled = config.ai.enabled,
                client_ready = ai_ready,
                "AI queue workers and declarative hooks not started (AI disabled or client not configured)"
            );
            None
        }
    };
    #[cfg(feature = "mcp")]
    let mcp_listener = match mcp_bearer {
        Some(_) => match runtime.block_on(tokio::net::TcpListener::bind(SocketAddr::new(
            info.bind,
            info.mcp_port,
        ))) {
            Ok(listener) => Some(listener),
            Err(err) => {
                eprintln!("error: failed to bind MCP HTTP server: {err}");
                return 1;
            }
        },
        None => None,
    };

    // Backfill API router on api_port (audit B8): same axum process, loopback
    // bind by default, always protected by the shared HTTP bearer token.
    let api_listener = match runtime.block_on(tokio::net::TcpListener::bind(SocketAddr::new(
        info.bind,
        info.api_port,
    ))) {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("error: failed to bind backfill API server: {err}");
            return 1;
        }
    };
    let backfill_drivers = match crate::backfill::load_configured_drivers(&info.connectors_dir) {
        Ok(drivers) => drivers,
        Err(err) => {
            eprintln!("error: failed to load connector drivers: {err}");
            return 1;
        }
    };
    let orchestrator = Arc::new(crate::backfill::BackfillOrchestrator::new(
        pool.clone(),
        config.backfill.clone(),
    ));
    let configured_importers =
        match crate::importers::load_configured_importers(pool.clone(), &config) {
            Ok(drivers) => drivers,
            Err(err) => {
                eprintln!("error: failed to load configured importers: {err}");
                return 1;
            }
        };
    for driver in backfill_drivers.into_iter().chain(configured_importers) {
        orchestrator.register_driver(driver);
    }
    match runtime.block_on(orchestrator.recover_on_start()) {
        Ok(count) if count > 0 => tracing::info!(
            plugin = "backfill",
            recovered = count,
            "requeued interrupted backfill jobs"
        ),
        Ok(_) => {}
        Err(err) => {
            eprintln!("error: failed to recover backfill jobs: {err}");
            return 1;
        }
    }
    if let Err(err) = runtime.block_on(orchestrator.start_drivers()) {
        eprintln!("error: failed to start connector drivers: {err}");
        return 1;
    }

    let shared_pool = Arc::new(pool);
    let app = crate::sink::matrix_cs::router_with_hooks_and_files_dir(
        shared_pool.clone(),
        config.server.server_name.clone(),
        config.files_dir.clone(),
        hooks,
    );
    #[cfg(feature = "mcp")]
    let mcp_app = mcp_bearer.map(|token| {
        crate::mcp::http::router_with_registry_session_tools_ai_and_semantic(
            shared_pool.clone(),
            token,
            plugin_tool_registry.clone(),
            config.session_tools.clone(),
            ai_summary_context.clone(),
            semantic_retriever.clone(),
        )
    });
    let tailer_config = config.tailer.clone();
    let tailer_enabled = tailer_config.enabled;
    let api_app = crate::backfill::api::router(orchestrator.clone(), bearer_token.clone()).merge(
        crate::session_protocol::router_with_context(
            shared_pool.clone(),
            bearer_token,
            tailer_config.clone(),
            config.session_tools.clone(),
            ai_summary_context.clone(),
        ),
    );

    tracing::info!(
        plugin = %"core",
        appservices,
        "database ready"
    );

    tracing::info!(
        plugin = %"core",
        driver = %info.driver.as_str(),
        bind = %info.bind,
        server_name = %config.server.server_name,
        appservice_port = info.appservice_port,
        api_port = info.api_port,
        mcp_port = info.mcp_port,
        "se-memory (ChatSink) starting"
    );

    #[cfg(feature = "ai")]
    let mut ai_workers = ai_workers;
    #[cfg(feature = "vectorizer-base")]
    let mut vectorizer_worker = vectorizer_worker;
    let result = runtime.block_on(async {
        #[cfg(feature = "mcp")]
        let mcp_task = match (mcp_listener, mcp_app) {
            (Some(listener), Some(app)) => {
                let mut rx = shutdown_rx.clone();
                Some(tokio::spawn(async move {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let _ = rx.wait_for(|value| *value).await;
                        })
                        .await
                }))
            }
            _ => None,
        };
        let mut api_shutdown = shutdown_rx.clone();
        let api_task = tokio::spawn(async move {
            axum::serve(api_listener, api_app)
                .with_graceful_shutdown(async move {
                    let _ = api_shutdown.wait_for(|value| *value).await;
                })
                .await
        });
        let tailer_task = if tailer_enabled {
            let tailer = crate::tailer::Tailer::new((*shared_pool).clone(), tailer_config.clone())
                .with_session_context(config.session_tools.clone(), ai_summary_context.clone());
            Some(tailer.spawn(shutdown_rx.clone()))
        } else {
            None
        };
        let worker_orchestrator = orchestrator.clone();
        let worker_shutdown = shutdown_rx.clone();
        let worker_task = tokio::spawn(async move {
            worker_orchestrator.run_worker(worker_shutdown).await;
        });
        let cron_task = cron_schedule.map(|schedule| {
            let cron_orchestrator = orchestrator.clone();
            let cron_shutdown = shutdown_rx.clone();
            tokio::spawn(crate::backfill::run_cron_loop(
                cron_orchestrator,
                schedule,
                cron_shutdown,
            ))
        });
        #[cfg(feature = "jira")]
        let jira_task = jira_driver.clone().map(|driver| {
            let jira_shutdown = shutdown_rx.clone();
            tokio::spawn(async move {
                driver.run_polling(jira_shutdown).await;
            })
        });
        let mut main_shutdown = shutdown_rx.clone();
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = main_shutdown.wait_for(|value| *value).await;
            })
            .await;
        let _ = shutdown_tx.send(true);
        if let Some(task) = tailer_task {
            let _ = task.await;
        }
        #[cfg(feature = "mcp")]
        if let Some(task) = mcp_task
            && let Ok(Err(err)) = task.await
        {
            eprintln!("error: MCP HTTP server failed: {err}");
        }
        if let Ok(Err(err)) = api_task.await {
            eprintln!("error: backfill API server failed: {err}");
        }
        let _ = worker_task.await;
        if let Some(task) = cron_task {
            let _ = task.await;
        }
        #[cfg(feature = "jira")]
        if let Some(task) = jira_task {
            let _ = task.await;
        }
        #[cfg(feature = "ai")]
        if let Some(handle) = ai_workers.take() {
            handle.shutdown().await;
        }
        #[cfg(feature = "vectorizer-base")]
        if let Some(handle) = vectorizer_worker.take() {
            handle.shutdown().await;
        }
        result
    });
    runtime.block_on(orchestrator.stop_drivers());
    #[cfg(feature = "jira")]
    if let Some(driver) = &jira_driver {
        let _ = runtime.block_on(crate::backfill::ConnectorDriver::stop(driver.as_ref()));
    }
    signal_task.abort();
    shutdown_exit_code(result, signal_failed.load(Ordering::SeqCst))
}

fn shutdown_exit_code(result: Result<(), std::io::Error>, signal_failed: bool) -> i32 {
    match result {
        Ok(()) if !signal_failed => {
            tracing::info!(plugin = %"core", "shutdown requested, stopping");
            0
        }
        Ok(()) => 1,
        Err(err) => {
            eprintln!("error: Matrix CS API server failed: {err}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| s.to_string()).collect()
    }

    fn test_dir(tag: &str) -> PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "se-memory-cli-test-{tag}-{}-{n}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn no_args_shows_help_with_code_zero() {
        assert_eq!(run_cli(args(&[])), 0);
    }

    #[test]
    fn top_level_help_code_zero() {
        assert_eq!(run_cli(args(&["--help"])), 0);
        assert_eq!(run_cli(args(&["-h"])), 0);
    }

    #[test]
    fn version_code_zero() {
        assert_eq!(run_cli(args(&["--version"])), 0);
    }

    #[test]
    fn subcommand_help_code_zero() {
        for sub in [
            "serve",
            "install-plugin",
            "list-plugins",
            "enable-plugin",
            "disable-plugin",
            "uninstall-plugin",
            "backfill",
            "import",
            "backup",
            "restore",
        ] {
            assert_eq!(run_cli(args(&[sub, "--help"])), 0, "{sub} --help");
            assert_eq!(run_cli(args(&["help", sub])), 0, "help {sub}");
        }
        #[cfg(feature = "mcp")]
        {
            assert_eq!(run_cli(args(&["mcp", "--help"])), 0);
            assert_eq!(run_cli(args(&["help", "mcp"])), 0);
        }
    }

    #[cfg(feature = "mcp")]
    #[test]
    fn mcp_subcommand_missing_config_fails_with_code_one() {
        let path = test_dir("mcpmissing").join("absent.yaml");
        let code = run_cli(vec![
            "mcp".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
    }

    #[test]
    fn serve_without_token_refuses_even_with_mcp_module_disabled() {
        let dir = test_dir("notokenmcpdisabled");
        let path = dir.join("config.yaml");
        std::fs::write(
            &path,
            "modules: {mcp: false}\nserver:\n  mcp_bearer_env: SE_MEMORY_TEST_DEFINITELY_UNSET_TOKEN_21Q\n",
        )
        .expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(feature = "mcp")]
    #[test]
    fn serve_without_mcp_bearer_token_refuses_startup() {
        let dir = test_dir("nomcptoken");
        let path = dir.join("config.yaml");
        std::fs::write(
            &path,
            "server:\n  mcp_bearer_env: SE_MEMORY_TEST_DEFINITELY_UNSET_MCP_TOKEN_7K2\n",
        )
        .expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn plugin_subcommand_reports_path_errors_and_legacy_stubs_remain() {
        assert_eq!(
            run_cli(args(&["install-plugin", "missing-plugin-directory"])),
            1
        );
        assert_eq!(run_cli(args(&["backfill"])), 2);
        assert_eq!(run_cli(args(&["import"])), 2);
    }

    #[test]
    fn unknown_subcommand_is_parse_error_code_two() {
        assert_eq!(run_cli(args(&["no-such-command"])), 2);
    }

    #[test]
    fn unknown_flag_is_parse_error_code_two() {
        assert_eq!(run_cli(args(&["--bogus"])), 2);
        assert_eq!(run_cli(args(&["serve", "--bogus"])), 2);
    }

    #[test]
    fn install_plugin_without_path_is_parse_error() {
        assert_eq!(run_cli(args(&["install-plugin"])), 2);
    }

    #[test]
    fn serve_with_missing_config_file_fails_with_code_one() {
        let path = test_dir("missing").join("absent.yaml");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
    }

    #[test]
    fn serve_with_invalid_driver_config_fails_with_code_one() {
        let dir = test_dir("baddriver");
        let path = dir.join("config.yaml");
        std::fs::write(&path, "db: {driver: oracle}\n").expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn serve_with_invalid_log_level_fails_with_code_one() {
        let dir = test_dir("badloglevel");
        let path = dir.join("config.yaml");
        let yaml = format!(
            "logging:\n  file: {}\n  level: loud\n",
            dir.join("app.log").display()
        );
        std::fs::write(&path, yaml).expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn serve_with_duplicate_ports_fails_with_code_one() {
        let dir = test_dir("dupports");
        let path = dir.join("config.yaml");
        std::fs::write(&path, "server: {api_port: 8080}\n").expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn shutdown_exit_code_preserves_sigint_and_reports_signal_failure() {
        assert_eq!(shutdown_exit_code(Ok(()), false), 0);
        assert_eq!(shutdown_exit_code(Ok(()), true), 1);
        assert_eq!(
            shutdown_exit_code(Err(std::io::Error::other("server failed")), false),
            1
        );
    }

    #[test]
    fn serve_with_broken_yaml_fails_with_code_one() {
        let dir = test_dir("brokenyaml");
        let path = dir.join("config.yaml");
        std::fs::write(&path, "server:\n  bind: [unclosed\n").expect("write config");
        let code = run_cli(vec![
            "serve".to_string(),
            "--config".to_string(),
            path.display().to_string(),
        ]);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }
    #[cfg(feature = "mcp")]
    #[test]
    fn mcp_stdio_invalid_or_revoked_session_env_fails_closed_without_serving() {
        let dir = test_dir("mcpsessionenv");
        let plugins = dir.join("plugins");
        std::fs::create_dir_all(&plugins).unwrap();
        let cfg = dir.join("config.yaml");
        let db_path = dir.join("db.sqlite");
        std::fs::write(
            &cfg,
            format!(
                "plugins_dir: {}\ndb:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: true\n    pool: 3\n",
                plugins.display(),
                db_path.display()
            ),
        )
        .unwrap();
        let migrations = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");

        // Invalid token: fail closed at startup (code 1) before stdio serving.
        let token = "csb_0000000000000000000000000000000000000000000000000000000000000000";
        let invalid = crate::sessions::StdioSessionEnv::new(
            Some("missing-session".into()),
            Some(token.into()),
        );
        let code = mcp_stdio_with_session_env(&cfg, invalid, &migrations);
        assert_eq!(code, 1);

        // Seed a real stdio session/binding, revoke it, then the same env
        // must also fail closed at startup.
        let app_config = AppConfig::load_from_path(&cfg).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (session_id, revoked_token) = runtime.block_on(async {
            let pool = crate::db::init(&app_config, &migrations).await.unwrap();
            let registry = crate::sessions::SessionRegistry::new(&pool);
            let session = registry
                .register(crate::sessions::RegisterSession::new(
                    "claude_code",
                    "cli-env-revoked",
                ))
                .await
                .unwrap();
            let binding = registry
                .create_binding(crate::sessions::CreateBinding::new(
                    &session.session_id,
                    "stdio",
                ))
                .await
                .unwrap();
            assert!(
                registry
                    .revoke_binding(&binding.binding.binding_id)
                    .await
                    .unwrap()
            );
            let token = binding.token;
            pool.close().await;
            (session.session_id, token)
        });
        let revoked = crate::sessions::StdioSessionEnv::new(Some(session_id), Some(revoked_token));
        let code = mcp_stdio_with_session_env(&cfg, revoked, &migrations);
        assert_eq!(code, 1);
        std::fs::remove_dir_all(&dir).ok();
    }
}
