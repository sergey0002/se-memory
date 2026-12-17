use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use se_memory_core::config::AppConfig;
use se_memory_core::config::HooksConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::HookEngine;
use se_memory_core::plugins::{
    PluginError, PluginLoader, config_get, discover_plugins, load_manifest, validate_migration_sql,
    validate_required_modules,
};

fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let serial = NEXT.fetch_add(1, Ordering::SeqCst);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "se-memory-plugin-{label}-{}-{serial}-{now}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

async fn database(root: &Path) -> DbPool {
    let mut config = AppConfig::default();
    config.db.sqlite.path = root.join("db.sqlite").display().to_string();
    db::init(
        &config,
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
    )
    .await
    .unwrap()
}

fn create_plugin(root: &Path, name: &str, install_sql: &str, uninstall_sql: &str) -> PathBuf {
    let plugin_dir = root.join(name);
    std::fs::create_dir_all(plugin_dir.join("migrations/upgrades")).unwrap();
    let manifest = format!(
        r#"name: {name}
version: 1.0.0
description: test plugin
core_version: ">=0.1.0, <2.0.0"
requires_modules: []
depends_on: []
tables: [{name}_items]
hooks:
  - event: message.created
    phase: post_commit
    on_error: continue
    handler: preprocessors/hook/message.yaml
config_schema: config.schema.json
"#
    );
    std::fs::write(plugin_dir.join("manifest.yaml"), manifest).unwrap();
    std::fs::write(plugin_dir.join("migrations/install.sql"), install_sql).unwrap();
    std::fs::write(plugin_dir.join("migrations/uninstall.sql"), uninstall_sql).unwrap();
    std::fs::write(plugin_dir.join("README.md"), "plugin fixture").unwrap();
    std::fs::create_dir_all(plugin_dir.join("preprocessors/hook")).unwrap();
    std::fs::write(
        plugin_dir.join("preprocessors/hook/message.yaml"),
        "preprocessor: summarize\n",
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("config.yaml"),
        "defaults: {enabled: true, mode: batch}\nsources:\n  source_a:\n    enabled: false\n    chats:\n      '*': {mode: disabled}\n      '!room': {mode: per_message}\nprojects:\n  project_a: {priority: 10}\n",
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("config.schema.json"),
        r#"{"type":"object","properties":{"defaults":{"type":"object","properties":{"enabled":{"type":"boolean"},"mode":{"type":"string"}}},"sources":{"type":"object","additionalProperties":{"type":"object","properties":{"enabled":{"type":"boolean"},"chats":{"type":"object","additionalProperties":{"type":"object","properties":{"mode":{"type":"string"}}}}}}},"projects":{"type":"object","additionalProperties":{"type":"object","properties":{"priority":{"type":"integer"}}}}},"additionalProperties":false}"#,
    )
    .unwrap();
    plugin_dir
}

async fn scalar(pool: &DbPool, sql: &str) -> i64 {
    match pool {
        DbPool::Sqlite(pool) => sqlx::query_scalar::<_, i64>(sql)
            .fetch_one(pool)
            .await
            .unwrap(),
        _ => unreachable!("these tests use SQLite"),
    }
}

#[test]
fn prefix_guard_parses_ast_and_checks_create_drop_alter_and_whitelist() {
    let tables = vec!["demo_items".to_string()];
    assert!(
        validate_migration_sql(
            "demo",
            &tables,
            "install.sql",
            "CREATE TABLE demo_items(id TEXT); CREATE INDEX demo_idx ON demo_items(id);",
        )
        .is_ok()
    );
    assert!(
        validate_migration_sql(
            "demo",
            &tables,
            "own-ddl.sql",
            "ALTER TABLE demo_items ADD COLUMN extra TEXT; DROP TABLE demo_items;",
        )
        .is_ok()
    );
    for sql in [
        "CREATE TABLE demo_x AS SELECT * FROM core_plugins",
        "CREATE TABLE demo_y LIKE messages",
        "CREATE TABLE demo_z CLONE core_plugins",
        "ALTER TABLE demo_items RENAME TO foreign_table",
        "ALTER TABLE demo_items SWAP WITH foreign_table",
        "CREATE TABLE other_items(id TEXT)",
        "CREATE TABLE demo_unknown(id TEXT)",
        "CREATE TABLE main.demo_items(id TEXT)",
        "DROP TABLE core_plugins",
        "ALTER TABLE messages ADD COLUMN x TEXT",
        "DROP VIEW demo_items",
        "CREATE INDEX foreign_index ON demo_items(id)",
        "CREATE VIEW demo_view AS SELECT 1",
        "CREATE TABLE demo_items(id TEXT); THIS IS NOT SQL",
    ] {
        assert!(
            matches!(
                validate_migration_sql("demo", &tables, "unsafe.sql", sql),
                Err(PluginError::UnsafeMigration { .. })
            ),
            "expected AST guard to reject {sql}"
        );
    }
}

#[test]
fn declarative_internal_and_missing_hook_or_mcp_handlers_are_rejected() {
    let root = temp_dir("missing-handlers");
    let internal = create_plugin(&root, "internal_hook", "", "");
    let manifest = std::fs::read_to_string(internal.join("manifest.yaml")).unwrap();
    std::fs::write(
        internal.join("manifest.yaml"),
        manifest.replace(
            "handler: preprocessors/hook/message.yaml",
            "handler: internal",
        ),
    )
    .unwrap();
    let descriptor = load_manifest(&internal).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let pool = database(&root).await;
        let loader = PluginLoader::new(pool.clone(), None);
        assert!(matches!(
            loader.install(&descriptor, &AppConfig::default()).await,
            Err(PluginError::Manifest { .. })
        ));
        pool.close().await;
    });

    let missing_hook = create_plugin(&root, "missing_hook", "", "");
    std::fs::remove_file(missing_hook.join("preprocessors/hook/message.yaml")).unwrap();
    assert!(matches!(
        load_manifest(&missing_hook),
        Err(PluginError::Manifest { .. })
    ));

    let missing_mcp = create_plugin(&root, "missing_mcp", "", "");
    let manifest = std::fs::read_to_string(missing_mcp.join("manifest.yaml")).unwrap();
    std::fs::write(
        missing_mcp.join("manifest.yaml"),
        manifest.replace(
            "config_schema: config.schema.json",
            "mcp_tools:\n  - name: list_items\n    handler: mcp/list.yaml\nconfig_schema: config.schema.json",
        ),
    )
    .unwrap();
    std::fs::create_dir_all(missing_mcp.join("mcp")).unwrap();
    assert!(matches!(
        load_manifest(&missing_mcp),
        Err(PluginError::Manifest { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn manifest_semver_name_dependencies_and_topological_order_are_validated() {
    let root = temp_dir("manifest");
    std::fs::write(root.join("README.md"), "not a plugin directory").unwrap();
    let first = create_plugin(&root, "first", "", "");
    let second = create_plugin(&root, "second", "", "");
    let first_text = std::fs::read_to_string(first.join("manifest.yaml")).unwrap();
    std::fs::write(
        first.join("manifest.yaml"),
        first_text.replace("depends_on: []", "depends_on: [second]"),
    )
    .unwrap();
    let ordered = discover_plugins(&root, &AppConfig::default()).unwrap();
    assert_eq!(
        ordered
            .iter()
            .map(|plugin| plugin.manifest.name.as_str())
            .collect::<Vec<_>>(),
        ["second", "first"]
    );

    let mut text = std::fs::read_to_string(second.join("manifest.yaml")).unwrap();
    text = text.replace(">=0.1.0, <2.0.0", ">=9.0.0");
    std::fs::write(second.join("manifest.yaml"), text).unwrap();
    assert!(matches!(
        discover_plugins(&root, &AppConfig::default()),
        Err(PluginError::IncompatibleCore { .. })
    ));

    let bad_root = temp_dir("bad-name").join("bad-name");
    std::fs::create_dir_all(&bad_root).unwrap();
    std::fs::write(
        bad_root.join("manifest.yaml"),
        "name: bad-name\nversion: 1.0.0\ncore_version: '>=0.1.0'\n",
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&bad_root),
        Err(PluginError::InvalidName(_))
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn malformed_manifest_fields_and_external_connector_kind_are_rejected() {
    let root = temp_dir("manifest-errors");
    let plugin = create_plugin(&root, "badmanifest", "", "");
    let manifest_path = plugin.join("manifest.yaml");
    let valid = std::fs::read_to_string(&manifest_path).unwrap();
    for (before, after) in [
        ("version: 1.0.0", "version: invalid"),
        ("core_version: \">=0.1.0, <2.0.0\"", "core_version: nope"),
        ("tables: [badmanifest_items]", "tables: [foreign_items]"),
        (
            "tables: [badmanifest_items]",
            "tables: [badmanifest_items, badmanifest_items]",
        ),
        ("requires_modules: []", "requires_modules: [mysql]"),
        ("depends_on: []", "depends_on: [badmanifest]"),
        (
            "handler: preprocessors/hook/message.yaml",
            "handler: ../../escape",
        ),
        ("requires_modules: []", "requires_modules: [ai, ai]"),
        (
            "config_schema: config.schema.json",
            "config_schema: ../../escape.json",
        ),
        (
            "hooks:\n  - event: message.created",
            "hooks:\n  - event: message.created; DROP TABLE core_plugins",
        ),
        ("depends_on: []", "depend_on: []"),
        ("depends_on: []", "depends_on: [other, other]"),
        ("requires_modules: []", "requires_module: []"),
    ] {
        std::fs::write(&manifest_path, valid.replace(before, after)).unwrap();
        assert!(
            load_manifest(&plugin).is_err(),
            "expected rejection for {after}"
        );
    }

    std::fs::write(
        &manifest_path,
        valid.replace("version: 1.0.0", "version: 1.0.0\nkind: external_connector"),
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&plugin),
        Err(PluginError::Manifest { .. })
    ));
    std::fs::write(
        &manifest_path,
        valid.replace(
            "config_schema: config.schema.json",
            "mcp_tools:\n  - name: bad-name\n    handler: mcp/tool.yaml\nconfig_schema: config.schema.json",
        ),
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&plugin),
        Err(PluginError::Manifest { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn manifest_io_yaml_and_data_only_tree_errors_are_reported() {
    let root = temp_dir("manifest-io");
    assert!(matches!(
        load_manifest(&root.join("missing")),
        Err(PluginError::Io { .. })
    ));
    let plugin_dir = root.join("broken");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(plugin_dir.join("manifest.yaml"), "name: [unclosed").unwrap();
    assert!(matches!(
        load_manifest(&plugin_dir),
        Err(PluginError::Manifest { .. })
    ));

    let valid_plugin = create_plugin(&root, "tree_check", "", "");
    std::fs::write(valid_plugin.join("README.md"), [b'a', 0, b'b']).unwrap();
    assert!(matches!(
        load_manifest(&valid_plugin),
        Err(PluginError::UnsafeFile { .. })
    ));
    std::fs::write(valid_plugin.join("README.md"), "plain text").unwrap();
    std::fs::create_dir_all(valid_plugin.join("schemas")).unwrap();
    std::fs::write(
        valid_plugin.join("schemas/broken.yaml"),
        "schema: [unclosed",
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&valid_plugin),
        Err(PluginError::Manifest { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[cfg(unix)]
#[test]
fn declarative_tree_rejects_symlinks_and_executable_files() {
    use std::os::unix::fs::PermissionsExt;

    let root = temp_dir("tree-unsafe");
    let plugin = create_plugin(&root, "unsafe_tree", "", "");
    let target = plugin.join("README.md");
    let link = plugin.join("preprocessors/hook/linked.md");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert!(matches!(
        load_manifest(&plugin),
        Err(PluginError::UnsafeFile { .. })
    ));
    std::fs::remove_file(link).unwrap();
    let mut permissions = std::fs::metadata(&target).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&target, permissions).unwrap();
    assert!(matches!(
        load_manifest(&plugin),
        Err(PluginError::UnsafeFile { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn dependency_cycles_and_missing_dependencies_are_rejected() {
    let root = temp_dir("dependency");
    let a = create_plugin(&root, "plugin_a", "", "");
    let b = create_plugin(&root, "plugin_b", "", "");
    for (dir, dependency) in [(&a, "plugin_b"), (&b, "plugin_a")] {
        let contents = std::fs::read_to_string(dir.join("manifest.yaml")).unwrap();
        std::fs::write(
            dir.join("manifest.yaml"),
            contents.replace("depends_on: []", &format!("depends_on: [{dependency}]")),
        )
        .unwrap();
    }
    assert!(matches!(
        discover_plugins(&root, &AppConfig::default()),
        Err(PluginError::DependencyCycle(_))
    ));

    let one = temp_dir("missing-dependency");
    let plugin = create_plugin(&one, "lonely", "", "");
    let contents = std::fs::read_to_string(plugin.join("manifest.yaml")).unwrap();
    std::fs::write(
        plugin.join("manifest.yaml"),
        contents.replace("depends_on: []", "depends_on: [absent]"),
    )
    .unwrap();
    assert!(matches!(
        discover_plugins(&one, &AppConfig::default()),
        Err(PluginError::MissingDependency { .. })
    ));
    std::fs::remove_dir_all(root).ok();
    assert!(matches!(
        discover_plugins(&one.join("absent"), &AppConfig::default()),
        Err(PluginError::Io { .. })
    ));
    std::fs::remove_dir_all(one).ok();
}

#[test]
fn requires_modules_distinguishes_compile_and_runtime_gates() {
    let root = temp_dir("modules");
    let plugin = create_plugin(&root, "module_plugin", "", "");
    let manifest = std::fs::read_to_string(plugin.join("manifest.yaml"))
        .unwrap()
        .replace("requires_modules: []", "requires_modules: [ai]");
    std::fs::write(plugin.join("manifest.yaml"), manifest).unwrap();
    let descriptor = load_manifest(&plugin).unwrap();
    let mut config = AppConfig::default();
    config.ai.enabled = false;
    assert!(matches!(
        validate_required_modules(&descriptor.manifest, &config, &["ai"]),
        Err(PluginError::ModuleDisabled { .. })
    ));
    assert!(matches!(
        validate_required_modules(&descriptor.manifest, &config, &[]),
        Err(PluginError::ModuleNotCompiled { .. })
    ));
    config.ai.enabled = true;
    assert!(validate_required_modules(&descriptor.manifest, &config, &["ai"]).is_ok());

    let unknown = std::fs::read_to_string(plugin.join("manifest.yaml"))
        .unwrap()
        .replace("requires_modules: [ai]", "requires_modules: [mysql]");
    std::fs::write(plugin.join("manifest.yaml"), unknown).unwrap();
    assert!(
        load_manifest(&plugin).is_err(),
        "SQL drivers aren't modules"
    );
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn all_runtime_module_gates_are_checked_independently() {
    let root = temp_dir("all-modules");
    let plugin_dir = create_plugin(&root, "all_modules", "", "");
    let modules = vec![
        "ai",
        "mcp",
        "kv",
        "vectorizer",
        "semantic",
        "graph",
        "media",
    ];
    let mut config = AppConfig::default();
    config.ai.enabled = true;
    config.modules.mcp = true;
    config.modules.kv = true;
    config.modules.vectorizer = true;
    config.modules.semantic = true;
    config.modules.graph = true;
    config.modules.media = true;
    let mut manifest_text = std::fs::read_to_string(plugin_dir.join("manifest.yaml")).unwrap();
    manifest_text = manifest_text.replace(
        "requires_modules: []",
        "requires_modules: [ai, mcp, kv, vectorizer, semantic, graph, media]",
    );
    std::fs::write(plugin_dir.join("manifest.yaml"), manifest_text).unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    assert!(validate_required_modules(&descriptor.manifest, &config, &modules).is_ok());
    for module in &modules {
        let compiled = modules.to_vec();
        let mut disabled = config.clone();
        match *module {
            "ai" => disabled.ai.enabled = false,
            "mcp" => disabled.modules.mcp = false,
            "kv" => disabled.modules.kv = false,
            "vectorizer" => disabled.modules.vectorizer = false,
            "semantic" => disabled.modules.semantic = false,
            "graph" => disabled.modules.graph = false,
            "media" => disabled.modules.media = false,
            _ => unreachable!(),
        }
        assert!(matches!(
            validate_required_modules(&descriptor.manifest, &disabled, &compiled),
            Err(PluginError::ModuleDisabled { .. })
        ));
    }
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn config_schema_and_source_chat_project_overrides_are_applied() {
    let root = temp_dir("config");
    let plugin = create_plugin(&root, "config_plugin", "", "");
    let descriptor = load_manifest(&plugin).unwrap();
    let effective = config_get(
        &descriptor,
        Some("source_a"),
        Some("!room"),
        Some("project_a"),
    )
    .unwrap();
    assert_eq!(effective["enabled"], false);
    assert_eq!(effective["mode"], "per_message");
    assert_eq!(effective["priority"], 10);

    std::fs::write(plugin.join("config.schema.json"), "{not json").unwrap();
    assert!(matches!(
        config_get(&descriptor, None, None, None),
        Err(PluginError::InvalidConfig { .. })
    ));
    std::fs::write(
        plugin.join("config.schema.json"),
        r#"{"type":"object","properties":{"defaults":{"type":"object","properties":{"enabled":{"type":"boolean"}}},"sources":{"type":"object","additionalProperties":{"type":"object","properties":{"enabled":{"type":"boolean"}}}}}}"#,
    )
    .unwrap();
    std::fs::write(
        plugin.join("config.yaml"),
        "defaults: {enabled: true}\nsources:\n  source_a: {enabled: invalid}\n",
    )
    .unwrap();
    assert!(matches!(
        se_memory_core::plugins::validate_plugin_config(&descriptor),
        Err(PluginError::InvalidConfig { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn declarative_plugins_reject_code_and_builtins_require_code_and_config_opt_in() {
    let root = temp_dir("kinds");
    let declarative = create_plugin(&root, "plain", "", "");
    std::fs::write(declarative.join("preprocessors/payload.sh"), "#!/bin/sh\n").unwrap();
    assert!(matches!(
        load_manifest(&declarative),
        Err(PluginError::UnsafeFile { .. })
    ));

    let builtin = root.join("builtin_echo");
    std::fs::create_dir_all(builtin.join("migrations/upgrades")).unwrap();
    std::fs::write(
        builtin.join("manifest.yaml"),
        "name: builtin_echo\nversion: 1.0.0\nkind: builtin\ncore_version: '>=0.1.0, <2.0.0'\ntables: [builtin_echo_items]\nhooks:\n  - event: message.created\n    phase: pre_commit\n    handler: internal\n",
    )
    .unwrap();
    std::fs::write(
        builtin.join("migrations/install.sql"),
        "CREATE TABLE builtin_echo_items(id TEXT);",
    )
    .unwrap();
    std::fs::write(
        builtin.join("migrations/upgrades/002.sql"),
        "ALTER TABLE builtin_echo_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let descriptor = load_manifest(&builtin).unwrap();
    assert_eq!(
        descriptor.manifest.kind,
        se_memory_core::plugins::PluginKind::Builtin
    );

    struct CompiledHandler;
    impl se_memory_core::hooks::InternalHandler for CompiledHandler {}

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let pool = database(&root).await;
        let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
        let mut loader = PluginLoader::new(pool.clone(), Some(hooks.clone()));
        assert!(matches!(
            loader.install(&descriptor, &AppConfig::default()).await,
            Err(PluginError::BuiltinNotRegistered(_))
        ));
        loader.register_builtin_handler(
            "builtin_echo",
            "message.created",
            se_memory_core::hooks::HookPhase::PreCommit,
            CompiledHandler,
        );
        assert!(matches!(
            loader.install(&descriptor, &AppConfig::default()).await,
            Err(PluginError::BuiltinNotEnabled(_))
        ));
        let mut config = AppConfig::default();
        config.builtin_plugins.push("builtin_echo".into());
        loader.install(&descriptor, &config).await.unwrap();
        assert_eq!(hooks.subscribed_events(), ["message.created"]);
        loader.disable("builtin_echo").await.unwrap();
        assert!(hooks.subscribed_events().is_empty());
        assert!(matches!(
            loader.enable(&descriptor, &AppConfig::default()).await,
            Err(PluginError::BuiltinNotEnabled(_))
        ));
        assert!(matches!(
            loader.upgrade(&descriptor, &AppConfig::default()).await,
            Err(PluginError::BuiltinNotEnabled(_))
        ));
        assert!(hooks.subscribed_events().is_empty());
        let upgraded = loader.upgrade(&descriptor, &config).await.unwrap();
        assert_eq!(upgraded.schema_version, 2);
        assert!(!upgraded.enabled);
        assert!(hooks.subscribed_events().is_empty());
        loader.enable(&descriptor, &config).await.unwrap();
        assert_eq!(hooks.subscribed_events(), ["message.created"]);
        pool.close().await;
    });
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn install_disable_uninstall_are_transactional_and_keep_foreign_tables() {
    let root = temp_dir("lifecycle");
    let plugin_dir = create_plugin(
        &root,
        "echo",
        "CREATE TABLE echo_items(id TEXT PRIMARY KEY);",
        "DROP TABLE echo_items;",
    );
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    pool.execute("CREATE TABLE unrelated_data(id TEXT);")
        .await
        .unwrap();
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let loader = PluginLoader::new(pool.clone(), Some(hooks.clone()));
    let config = AppConfig::default();

    let info = loader.install(&descriptor, &config).await.unwrap();
    assert_eq!(info.schema_version, 1);
    assert!(info.enabled);
    assert_eq!(loader.list().await.unwrap().len(), 1);
    assert_eq!(hooks.preprocessor_bindings().len(), 1);
    assert_eq!(scalar(&pool, "SELECT COUNT(*) FROM echo_items").await, 0);
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_plugin_migrations WHERE plugin = 'echo'"
        )
        .await,
        1
    );
    assert!(matches!(
        loader.install(&descriptor, &config).await,
        Err(PluginError::AlreadyInstalled(name)) if name == "echo"
    ));

    loader.disable("echo").await.unwrap();
    assert!(hooks.preprocessor_bindings().is_empty());
    assert!(!loader.list().await.unwrap()[0].enabled);
    loader.enable(&descriptor, &config).await.unwrap();
    assert_eq!(hooks.preprocessor_bindings().len(), 1);
    loader.disable("echo").await.unwrap();

    loader.uninstall(&descriptor, false).await.unwrap();
    assert!(loader.list().await.unwrap().is_empty());
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='echo_items'"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='unrelated_data'"
        )
        .await,
        1
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn dependencies_must_be_enabled_and_protect_enabled_dependents() {
    let root = temp_dir("dependency-lifecycle");
    let provider_dir = create_plugin(
        &root,
        "provider",
        "CREATE TABLE provider_items(id TEXT);",
        "",
    );
    let consumer_dir = create_plugin(
        &root,
        "consumer",
        "CREATE TABLE consumer_items(id TEXT);",
        "",
    );
    let manifest = std::fs::read_to_string(consumer_dir.join("manifest.yaml")).unwrap();
    std::fs::write(
        consumer_dir.join("manifest.yaml"),
        manifest.replace("depends_on: []", "depends_on: [provider]"),
    )
    .unwrap();
    let provider = load_manifest(&provider_dir).unwrap();
    let consumer = load_manifest(&consumer_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&provider, &AppConfig::default())
        .await
        .unwrap();
    loader
        .install(&consumer, &AppConfig::default())
        .await
        .unwrap();

    assert!(matches!(
        loader.disable("provider").await,
        Err(PluginError::RequiredByEnabled { .. })
    ));
    assert!(matches!(
        loader.uninstall(&provider, false).await,
        Err(PluginError::RequiredByEnabled { .. })
    ));
    assert_eq!(
        scalar(
            &pool,
            "SELECT enabled FROM core_plugins WHERE name = 'provider'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_plugins WHERE name = 'provider'"
        )
        .await,
        1
    );

    loader.disable("consumer").await.unwrap();
    loader.disable("provider").await.unwrap();
    assert!(matches!(
        loader.enable(&consumer, &AppConfig::default()).await,
        Err(PluginError::DependencyDisabled { .. })
    ));
    assert!(
        !loader
            .list()
            .await
            .unwrap()
            .iter()
            .find(|plugin| plugin.name == "consumer")
            .unwrap()
            .enabled
    );

    loader
        .enable(&provider, &AppConfig::default())
        .await
        .unwrap();
    loader
        .enable(&consumer, &AppConfig::default())
        .await
        .unwrap();
    loader.disable("consumer").await.unwrap();
    loader.disable("provider").await.unwrap();
    loader.uninstall(&provider, false).await.unwrap();
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn load_enabled_restores_subscriptions_and_uninstall_purge_is_explicit() {
    let root = temp_dir("load-enabled");
    let plugins_dir = root.join("plugins");
    let plugin_dir = create_plugin(
        &plugins_dir,
        "persisted",
        "CREATE TABLE persisted_items(id TEXT);",
        "",
    );
    std::fs::remove_file(plugin_dir.join("migrations/uninstall.sql")).unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let config = AppConfig {
        plugins_dir: plugins_dir.display().to_string(),
        ..AppConfig::default()
    };
    let installer = PluginLoader::new(pool.clone(), None);
    installer.install(&descriptor, &config).await.unwrap();
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let loader = PluginLoader::new(pool.clone(), Some(hooks.clone()));
    loader.load_enabled(&plugins_dir, &config).await.unwrap();
    assert_eq!(hooks.preprocessor_bindings().len(), 1);

    loader.uninstall(&descriptor, true).await.unwrap();
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='persisted_items'"
        )
        .await,
        0
    );
    assert!(hooks.preprocessor_bindings().is_empty());
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn enable_disable_and_mcp_placeholder_cover_empty_registry_operations() {
    let root = temp_dir("operations");
    let plugin_dir = create_plugin(
        &root,
        "mcp_demo",
        "CREATE TABLE mcp_demo_items(id TEXT);",
        "",
    );
    std::fs::create_dir_all(plugin_dir.join("mcp")).unwrap();
    std::fs::write(
        plugin_dir.join("mcp/list.yaml"),
        "name: list_items\ndescription: List mcp_demo items\nsql: SELECT id FROM mcp_demo_items ORDER BY id LIMIT :limit\nparams:\n  limit: {type: integer, max: 10}\nresponse:\n  type: array\n",
    )
    .unwrap();
    let manifest = std::fs::read_to_string(plugin_dir.join("manifest.yaml")).unwrap();
    std::fs::write(
        plugin_dir.join("manifest.yaml"),
        manifest.replace(
            "config_schema: config.schema.json",
            "mcp_tools:\n  - name: list_items\n    handler: mcp/list.yaml\nconfig_schema: config.schema.json",
        ),
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(
        pool.clone(),
        Some(HookEngine::new(pool.clone(), HooksConfig::default())),
    );
    assert!(loader.list().await.unwrap().is_empty());
    assert!(matches!(
        loader.disable("not_installed").await,
        Err(PluginError::NotInstalled(_))
    ));
    assert!(matches!(
        loader.enable(&descriptor, &AppConfig::default()).await,
        Err(PluginError::NotInstalled(_))
    ));
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    assert_eq!(loader.mcp_tools()["mcp_demo"][0].name, "list_items");
    loader.disable("mcp_demo").await.unwrap();
    assert!(loader.mcp_tools().is_empty());
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn upgrade_tracks_schema_version_and_detects_modified_applied_checksum() {
    let root = temp_dir("upgrade");
    let plugin_dir = create_plugin(
        &root,
        "upgradeable",
        "CREATE TABLE upgradeable_items(id TEXT PRIMARY KEY);",
        "DROP TABLE upgradeable_items;",
    );
    let upgrade_dir = plugin_dir.join("migrations/upgrades");
    let upgrade_file = upgrade_dir.join("002.sql");
    std::fs::write(
        &upgrade_file,
        "ALTER TABLE upgradeable_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    let config = AppConfig::default();
    loader.install(&descriptor, &config).await.unwrap();
    let install_file = plugin_dir.join("migrations/install.sql");
    let install_sql = std::fs::read_to_string(&install_file).unwrap();
    std::fs::write(&install_file, format!("{install_sql}\n-- changed")).unwrap();
    assert!(matches!(
        loader.upgrade(&descriptor, &config).await,
        Err(PluginError::ChecksumMismatch { version: 1, .. })
    ));
    std::fs::write(&install_file, install_sql).unwrap();
    let info = loader.upgrade(&descriptor, &config).await.unwrap();
    assert_eq!(info.schema_version, 2);
    std::fs::write(
        &upgrade_file,
        "ALTER TABLE upgradeable_items ADD COLUMN changed TEXT;",
    )
    .unwrap();
    assert!(matches!(
        loader.upgrade(&descriptor, &config).await,
        Err(PluginError::ChecksumMismatch { version: 2, .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn upgrade_missing_dependency_preserves_schema_and_migration_records() {
    let root = temp_dir("upgrade-dependency");
    let plugin_dir = create_plugin(
        &root,
        "upgrade_dep",
        "CREATE TABLE upgrade_dep_items(id TEXT);",
        "",
    );
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();

    let manifest = std::fs::read_to_string(plugin_dir.join("manifest.yaml")).unwrap();
    std::fs::write(
        plugin_dir.join("manifest.yaml"),
        manifest.replace("depends_on: []", "depends_on: [absent]"),
    )
    .unwrap();
    std::fs::write(
        plugin_dir.join("migrations/upgrades/002.sql"),
        "ALTER TABLE upgrade_dep_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    assert!(matches!(
        loader.upgrade(&descriptor, &AppConfig::default()).await,
        Err(PluginError::MissingDependency { .. })
    ));
    assert_eq!(
        scalar(
            &pool,
            "SELECT schema_version FROM core_plugins WHERE name = 'upgrade_dep'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM core_plugin_migrations WHERE plugin = 'upgrade_dep'"
        )
        .await,
        1
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn upgrade_disabled_plugin_keeps_it_disabled_and_does_not_restore_hooks() {
    let root = temp_dir("upgrade-disabled");
    let plugin_dir = create_plugin(
        &root,
        "disabled_upgrade",
        "CREATE TABLE disabled_upgrade_items(id TEXT);",
        "",
    );
    std::fs::write(
        plugin_dir.join("migrations/upgrades/002.sql"),
        "ALTER TABLE disabled_upgrade_items ADD COLUMN extra TEXT;",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let hooks = HookEngine::new(pool.clone(), HooksConfig::default());
    let loader = PluginLoader::new(pool.clone(), Some(hooks.clone()));
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    loader.disable("disabled_upgrade").await.unwrap();
    assert!(hooks.preprocessor_bindings().is_empty());

    let info = loader
        .upgrade(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    assert_eq!(info.schema_version, 2);
    assert!(!info.enabled);
    assert!(hooks.preprocessor_bindings().is_empty());
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn uninstall_without_script_preserves_tables_when_purge_is_false() {
    let root = temp_dir("uninstall-preserve");
    let plugin_dir = create_plugin(
        &root,
        "preserved",
        "CREATE TABLE preserved_items(id TEXT);",
        "",
    );
    std::fs::remove_file(plugin_dir.join("migrations/uninstall.sql")).unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    loader.uninstall(&descriptor, false).await.unwrap();
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='preserved_items'"
        )
        .await,
        1
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn missing_dependency_fails_before_install_migration() {
    let root = temp_dir("install-dependency");
    let plugin_dir = create_plugin(
        &root,
        "dependent",
        "CREATE TABLE dependent_items(id TEXT);",
        "",
    );
    let manifest = std::fs::read_to_string(plugin_dir.join("manifest.yaml"))
        .unwrap()
        .replace("depends_on: []", "depends_on: [missing]");
    std::fs::write(plugin_dir.join("manifest.yaml"), manifest).unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    assert!(matches!(
        loader.install(&descriptor, &AppConfig::default()).await,
        Err(PluginError::MissingDependency { .. })
    ));
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='dependent_items'"
        )
        .await,
        0
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn incompatible_core_and_upgrade_gaps_fail_before_applying_plugin_sql() {
    let root = temp_dir("preflight");
    let plugin_dir = create_plugin(&root, "too_new", "CREATE TABLE too_new_items(id TEXT);", "");
    let manifest = std::fs::read_to_string(plugin_dir.join("manifest.yaml"))
        .unwrap()
        .replace(">=0.1.0, <2.0.0", ">=9.0.0");
    std::fs::write(plugin_dir.join("manifest.yaml"), manifest).unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    assert!(matches!(
        loader.install(&descriptor, &AppConfig::default()).await,
        Err(PluginError::IncompatibleCore { .. })
    ));
    assert_eq!(
        scalar(
            &pool,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='too_new_items'"
        )
        .await,
        0
    );
    pool.close().await;
    std::fs::remove_dir_all(root).ok();

    let root = temp_dir("upgrade-gap");
    let plugin_dir = create_plugin(&root, "gapped", "CREATE TABLE gapped_items(id TEXT);", "");
    std::fs::write(
        plugin_dir.join("migrations/upgrades/003.sql"),
        "ALTER TABLE gapped_items ADD COLUMN x TEXT;",
    )
    .unwrap();
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();
    assert!(matches!(
        loader.upgrade(&descriptor, &AppConfig::default()).await,
        Err(PluginError::MissingUpgrade { next: 2, .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn malformed_upgrade_filenames_are_rejected() {
    let root = temp_dir("upgrade-name");
    let plugin = create_plugin(&root, "bad_upgrade", "", "");
    std::fs::write(
        plugin.join("migrations/upgrades/2.sql"),
        "CREATE TABLE bad_upgrade_items(id TEXT);",
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&plugin),
        Err(PluginError::InvalidUpgradeName { .. })
    ));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn diamond_dependency_order_contains_each_plugin_once() {
    let root = temp_dir("diamond-dependency");
    let a = create_plugin(&root, "diamond_a", "", "");
    let b = create_plugin(&root, "diamond_b", "", "");
    let c = create_plugin(&root, "diamond_c", "", "");
    let d = create_plugin(&root, "diamond_d", "", "");
    for (directory, dependencies) in [
        (&b, "depends_on: [diamond_a]"),
        (&c, "depends_on: [diamond_a]"),
        (&d, "depends_on: [diamond_b, diamond_c]"),
    ] {
        let manifest = std::fs::read_to_string(directory.join("manifest.yaml")).unwrap();
        std::fs::write(
            directory.join("manifest.yaml"),
            manifest.replace("depends_on: []", dependencies),
        )
        .unwrap();
    }

    let ordered = discover_plugins(&root, &AppConfig::default()).unwrap();
    let names = ordered
        .iter()
        .map(|plugin| plugin.manifest.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names.len(), 4);
    assert_eq!(names.iter().filter(|name| **name == "diamond_a").count(), 1);
    assert_eq!(names.iter().filter(|name| **name == "diamond_b").count(), 1);
    assert_eq!(names.iter().filter(|name| **name == "diamond_c").count(), 1);
    assert_eq!(names.iter().filter(|name| **name == "diamond_d").count(), 1);
    assert!(
        names.iter().position(|name| *name == "diamond_a").unwrap()
            < names.iter().position(|name| *name == "diamond_b").unwrap()
    );
    assert!(
        names.iter().position(|name| *name == "diamond_a").unwrap()
            < names.iter().position(|name| *name == "diamond_c").unwrap()
    );
    assert!(
        names.iter().position(|name| *name == "diamond_b").unwrap()
            < names.iter().position(|name| *name == "diamond_d").unwrap()
    );
    assert!(
        names.iter().position(|name| *name == "diamond_c").unwrap()
            < names.iter().position(|name| *name == "diamond_d").unwrap()
    );
    let _ = a;
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn absent_upgrade_directory_is_allowed_and_non_sql_files_are_rejected() {
    let root = temp_dir("no-upgrades");
    let plugin_dir = create_plugin(
        &root,
        "no_upgrades",
        "CREATE TABLE no_upgrades_items(id TEXT);",
        "",
    );
    let descriptor = load_manifest(&plugin_dir).unwrap();
    let pool = database(&root).await;
    let loader = PluginLoader::new(pool.clone(), None);
    loader
        .install(&descriptor, &AppConfig::default())
        .await
        .unwrap();

    std::fs::remove_dir_all(plugin_dir.join("migrations/upgrades")).unwrap();
    assert_eq!(
        loader
            .upgrade(&descriptor, &AppConfig::default())
            .await
            .unwrap()
            .schema_version,
        1
    );
    std::fs::create_dir_all(plugin_dir.join("migrations/upgrades")).unwrap();
    std::fs::write(
        plugin_dir.join("migrations/upgrades/notes.txt"),
        "not a migration",
    )
    .unwrap();
    assert!(matches!(
        load_manifest(&plugin_dir),
        Err(PluginError::UnsafeFile { .. })
    ));
    pool.close().await;
    std::fs::remove_dir_all(root).ok();
}
