//! End-to-end CLI tests against the real `se-memory` binary:
//! help output, plugin lifecycle CLI, invalid-config refusal, and a
//! `serve` smoke test that checks the startup line lands in the log file.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn free_ports(count: usize) -> Vec<u16> {
    let listeners: Vec<_> = (0..count)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("reserve a free port"))
        .collect();
    listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap().port())
        .collect()
}

fn binary() -> PathBuf {
    option_env!("CARGO_BIN_EXE_se-memory")
        .or_else(|| option_env!("CARGO_BIN_EXE_se_memory"))
        .map(PathBuf::from)
        .expect("cargo must set CARGO_BIN_EXE_<name> for integration tests")
}

fn run(args: &[&str]) -> Output {
    Command::new(binary())
        .args(args)
        .output()
        .expect("spawn se-memory binary")
}

fn test_dir(tag: &str) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "se-memory-itest-{tag}-{}-{n}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

#[test]
fn help_lists_subcommands() {
    let out = run(&["--help"]);
    assert_eq!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stdout);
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
        assert!(text.contains(sub), "help must list '{sub}':\n{text}");
    }
    if cfg!(feature = "mcp") {
        assert!(text.contains("mcp"), "help must list 'mcp':\n{text}");
    }
}

#[test]
fn no_args_shows_help_and_exits_zero() {
    let out = run(&[]);
    assert_eq!(out.status.code(), Some(0));
    // Clap prints missing-argument help to stderr; accept either stream.
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&out.stderr));
    assert!(text.contains("serve"), "no-args help:\n{text}");
}

#[test]
fn version_exits_zero_and_names_package() {
    let out = run(&["--version"]);
    assert_eq!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("se-memory"), "version output:\n{text}");
}

#[test]
fn duplicate_ports_config_exits_one_without_panic() {
    let dir = test_dir("dupports");
    let cfg = dir.join("config.yaml");
    std::fs::write(&cfg, "server: {appservice_port: 9000, mcp_port: 9000}\n")
        .expect("write config");
    let out = run(&["serve", "--config", cfg.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("must differ"), "stderr: {stderr}");
    assert!(!stderr.contains("panic"), "stderr: {stderr}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn broken_yaml_exits_one_without_panic() {
    let dir = test_dir("brokenyaml");
    let cfg = dir.join("config.yaml");
    std::fs::write(&cfg, "server:\n  bind: [unclosed\n").expect("write config");
    let out = run(&["serve", "--config", cfg.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("failed to parse config YAML"),
        "stderr: {stderr}"
    );
    assert!(!stderr.contains("panic"), "stderr: {stderr}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn serve_help_mentions_config_option() {
    let out = run(&["serve", "--help"]);
    assert_eq!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("--config"), "serve help:\n{text}");
    assert!(text.contains("config.yaml"), "serve help:\n{text}");
}

#[test]
fn legacy_backfill_stub_and_import_usage_errors_exit_two() {
    let out = run(&["backfill"]);
    assert_eq!(out.status.code(), Some(2));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("not implemented"), "backfill stub: {text}");

    // `import` is implemented (task 22); missing kind/path is a clap parse
    // error and exits with code 2, consistent with other CLI parse errors.
    let missing = run(&["import"]);
    assert_eq!(missing.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert!(
        stderr.contains("Usage") || stderr.contains("required"),
        "import usage error: {stderr}"
    );
}

#[test]
fn install_plugin_and_list_plugins_use_temporary_config_and_sqlite_database() {
    let dir = test_dir("plugin-cli");
    let plugins = dir.join("plugins");
    let plugin = plugins.join("cli_demo");
    std::fs::create_dir_all(plugin.join("migrations")).unwrap();
    std::fs::write(
        plugin.join("manifest.yaml"),
        "name: cli_demo\nversion: 1.0.0\ncore_version: '>=0.1.0, <2.0.0'\ntables: [cli_demo_items]\n",
    )
    .unwrap();
    std::fs::write(
        plugin.join("migrations/install.sql"),
        "CREATE TABLE cli_demo_items(id TEXT PRIMARY KEY);",
    )
    .unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "plugins_dir: {}\ndb:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: false\n",
            plugins.display(),
            dir.join("database.sqlite").display()
        ),
    )
    .unwrap();

    let install = Command::new(binary())
        .args([
            "install-plugin",
            plugin.to_str().unwrap(),
            "--config",
            config.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        install.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&install.stdout),
        String::from_utf8_lossy(&install.stderr)
    );
    assert!(String::from_utf8_lossy(&install.stdout).contains("installed plugin cli_demo"));

    let list = Command::new(binary())
        .args(["list-plugins", "--config", config.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(list.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&list.stdout).contains("cli_demo\t1.0.0\tschema=1\tenabled"));
    cleanup(&dir);
}

#[test]
fn invalid_driver_config_exits_one_without_panic() {
    let dir = test_dir("baddriver");
    let cfg = dir.join("config.yaml");
    std::fs::write(&cfg, "db: {driver: oracle}\n").expect("write config");
    let out = run(&["serve", "--config", cfg.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("db.driver"), "stderr: {stderr}");
    assert!(stderr.contains("oracle"), "stderr: {stderr}");
    assert!(!stderr.contains("panic"), "stderr: {stderr}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn missing_config_file_exits_one() {
    let dir = test_dir("missing");
    let cfg = dir.join("absent.yaml");
    let out = run(&["serve", "--config", cfg.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("absent.yaml"), "stderr: {stderr}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn serve_writes_startup_line_to_log_and_waits() {
    let dir = test_dir("serve");
    let log = dir.join("logs/app.log");
    let cfg = dir.join("config.yaml");
    let db_path = dir.join("db.sqlite");
    let ports = free_ports(3);
    let yaml = format!(
        "server:\n  appservice_port: {}\n  api_port: {}\n  mcp_port: {}\nlogging:\n  file: {}\n  level: info\n  rotate_mb: 50\n  keep_files: 7\ndb:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: true\n    pool: 2\n",
        ports[0],
        ports[1],
        ports[2],
        log.display(),
        db_path.display()
    );
    std::fs::write(&cfg, yaml).expect("write config");

    let mut child = Command::new(binary())
        .args(["serve", "--config", cfg.to_str().unwrap()])
        .env("CHATSINK_MCP_TOKEN", "serve-test-token")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn serve");

    // Poll until the startup line appears (or the child dies / times out).
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut contents = String::new();
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            break;
        }
        if let Ok(text) = std::fs::read_to_string(&log) {
            contents = text;
            // Wait for the complete startup line (partial reads can observe
            // the message before its trailing structured fields).
            if contents.contains("starting") && contents.contains("plugin=core") {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let still_running = matches!(child.try_wait(), Ok(None));
    assert!(
        contents.contains("plugin=core"),
        "log must carry plugin=core field:\n{contents}"
    );
    assert!(
        contents.contains("database ready"),
        "log must contain database ready line:\n{contents}"
    );
    assert!(
        contents.contains("starting"),
        "log must contain startup line:\n{contents}"
    );
    assert!(still_running, "serve must keep running until Ctrl-C");

    assert!(
        contents.contains("bind=127.0.0.1"),
        "default bind must be loopback:\n{contents}"
    );
    assert!(
        !contents.contains("serve-test-token"),
        "bearer token must not be logged:\n{contents}"
    );

    // Matrix CS sink (appservice_port), backfill API (api_port) and MCP HTTP
    // (mcp_port) are all bound on server.bind (loopback by default).
    let versions = wait_http(
        ports[0],
        "GET /_matrix/client/versions HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    );
    assert!(
        versions.starts_with("HTTP/1.1 200"),
        "matrix sink versions must be 200: {versions}"
    );

    // Backfill API router is mounted on api_port in the same serve process
    // and protected by the shared bearer token (audit B8).
    let unauth = wait_http(
        ports[1],
        "GET /api/v1/backfill HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    );
    assert!(
        unauth.starts_with("HTTP/1.1 401"),
        "api without bearer must be 401: {unauth}"
    );
    let auth = wait_http(
        ports[1],
        "GET /api/v1/backfill HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer serve-test-token\r\nConnection: close\r\n\r\n",
    );
    assert!(
        auth.starts_with("HTTP/1.1 200"),
        "api with bearer must be 200: {auth}"
    );

    if cfg!(feature = "mcp") {
        let mcp_unauth = wait_http(
            ports[2],
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        assert!(
            mcp_unauth.starts_with("HTTP/1.1 401"),
            "mcp without bearer must be 401: {mcp_unauth}"
        );
        let mcp_bad = wait_http(
            ports[2],
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer wrong-token\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        assert!(
            mcp_bad.starts_with("HTTP/1.1 401"),
            "mcp with wrong bearer must be 401: {mcp_bad}"
        );
        assert!(!mcp_unauth.contains("serve-test-token"));
    }

    // Graceful SIGINT exercises the shutdown path and lets the process
    // exit 0 (also flushing coverage profiles in coverage runs).
    let kill_status = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("invoke kill -INT");
    assert!(kill_status.success(), "kill -INT failed");

    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    assert_eq!(
        status.and_then(|s| s.code()),
        Some(0),
        "serve exits 0 on Ctrl-C"
    );
    let final_log = std::fs::read_to_string(&log).unwrap_or(contents);
    assert!(
        final_log.contains("shutdown requested, stopping"),
        "log must contain shutdown line:\n{final_log}"
    );
    assert!(
        !final_log.contains("serve-test-token"),
        "bearer token must never appear in logs:\n{final_log}"
    );
    cleanup(&dir);
}

#[cfg(feature = "mcp")]
#[test]
fn stdio_mcp_command_answers_initialize_tools_list_and_call() {
    use std::io::{BufRead, BufReader, Write};
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = test_dir("mcp-stdio");
    let cfg = dir.join("config.yaml");
    let db_path = dir.join("db.sqlite");
    std::fs::write(
        &cfg,
        format!(
            "db:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: true\n    pool: 2\n",
            db_path.display()
        ),
    )
    .expect("write config");

    let mut child = Command::new(binary())
        .args(["mcp", "--config", cfg.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mcp stdio server");
    let mut stdin = child.stdin.take().expect("stdin pipe");
    let stdout = child.stdout.take().expect("stdout pipe");
    let (tx, rx) = mpsc::channel::<String>();
    let reader = std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        let _ = tx.send(trimmed.to_string());
                    }
                }
            }
        }
    });

    let mut send = |value: &serde_json::Value| {
        writeln!(stdin, "{value}").expect("write JSON-RPC line");
        stdin.flush().expect("flush stdin");
    };
    let read_response = |id: i64| -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for response id={id}"
            );
            let line = rx
                .recv_timeout(remaining)
                .unwrap_or_else(|_| panic!("no MCP response for id={id}"));
            let value: serde_json::Value =
                serde_json::from_str(&line).unwrap_or_else(|_| panic!("bad JSON line: {line}"));
            if value.get("id").and_then(serde_json::Value::as_i64) == Some(id) {
                return value;
            }
        }
    };

    send(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "cli-stdio-test", "version": "0.1.0"}
        }
    }));
    let init = read_response(1);
    assert_eq!(init["result"]["serverInfo"]["name"], "se-memory");

    send(&serde_json::json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    }));
    send(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    }));
    let list = read_response(2);
    let tools = list["result"]["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 23);
    let names: Vec<_> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"list_projects"));
    assert!(names.contains(&"get_messages"));
    assert!(names.contains(&"get_project_stats"));
    assert!(names.contains(&"search_messages"));
    assert!(names.contains(&"semantic_search"));
    assert!(names.contains(&"session_brief"));
    assert!(names.contains(&"session_recall"));

    send(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "list_projects", "arguments": {}}
    }));
    let call = read_response(3);
    assert_eq!(call["result"]["isError"], false);
    let text = call["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(text).unwrap();
    assert!(parsed.as_array().unwrap().is_empty());

    drop(stdin);
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("mcp stdio server did not exit after stdin EOF");
            }
        }
    };
    assert_eq!(status.code(), Some(0));
    let _ = reader.join();
    cleanup(&dir);
}

fn wait_http(port: u16, request: &str) -> String {
    use std::io::{Read, Write};
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match std::net::TcpStream::connect(("127.0.0.1", port)) {
            Ok(mut stream) => {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.write_all(request.as_bytes());
                let mut response = String::new();
                let _ = stream.read_to_string(&mut response);
                if !response.is_empty() {
                    return response;
                }
            }
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(error) => panic!("api port {port} not reachable: {error}"),
        }
    }
}

fn cleanup(dir: &Path) {
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn backup_and_restore_cli_roundtrip_sqlite_and_cas() {
    let dir = test_dir("backup-restore-cli");
    let live = dir.join("live");
    let live_db = live.join("db.sqlite");
    let live_files = live.join("files");
    let live_log = live.join("logs/app.log");
    let config_a = dir.join("config-a.yaml");
    std::fs::write(
        &config_a,
        format!(
            "db:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: true\n    pool: 2\nlogging:\n  file: {}\nfiles_dir: {}\nplugins_dir: {}\nconnectors_dir: {}\n",
            live_db.display(),
            live_log.display(),
            live_files.display(),
            dir.join("plugins").display(),
            dir.join("connectors").display(),
        ),
    )
    .unwrap();

    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/tg-export");
    let import = Command::new(binary())
        .args([
            "import",
            "telegram-desktop",
            fixture.to_str().unwrap(),
            "--source-id",
            "backup_cli",
            "--config",
            config_a.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        import.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&import.stdout),
        String::from_utf8_lossy(&import.stderr)
    );
    let import_output = String::from_utf8_lossy(&import.stdout);
    assert!(
        import_output.contains("inserted=8"),
        "fixture import summary: {import_output}"
    );
    assert!(live_log.is_file(), "import must write configured log");

    let backup_dir = dir.join("backup");
    let backup = Command::new(binary())
        .args([
            "backup",
            "--config",
            config_a.to_str().unwrap(),
            "--out",
            backup_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        backup.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&backup.stdout),
        String::from_utf8_lossy(&backup.stderr)
    );
    assert!(backup_dir.join("db.sqlite").is_file());
    assert!(backup_dir.join("manifest.json").is_file());
    assert!(backup_dir.join("files").is_dir());
    assert!(
        !backup_dir.join("logs").exists(),
        "logs must not be backed up"
    );

    let restored = dir.join("restored");
    let restored_db = restored.join("db.sqlite");
    let restored_files = restored.join("files");
    let config_b = dir.join("config-b.yaml");
    std::fs::write(
        &config_b,
        format!(
            "db:\n  driver: sqlite\n  sqlite:\n    path: {}\n    wal: true\n    pool: 2\nlogging:\n  file: {}\nfiles_dir: {}\nplugins_dir: {}\nconnectors_dir: {}\n",
            restored_db.display(),
            restored.join("logs/app.log").display(),
            restored_files.display(),
            dir.join("plugins").display(),
            dir.join("connectors").display(),
        ),
    )
    .unwrap();
    let restore = Command::new(binary())
        .args([
            "restore",
            "--config",
            config_b.to_str().unwrap(),
            "--from",
            backup_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        restore.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&restore.stdout),
        String::from_utf8_lossy(&restore.stderr)
    );
    assert!(restored_db.is_file());
    assert!(!restored.join("logs/app.log").exists());

    // Re-importing the same fixture into the restored DB is a no-op (data stayed).
    let reimport = Command::new(binary())
        .args([
            "import",
            "telegram-desktop",
            fixture.to_str().unwrap(),
            "--source-id",
            "backup_cli",
            "--config",
            config_b.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        reimport.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&reimport.stdout),
        String::from_utf8_lossy(&reimport.stderr)
    );
    let reimport_output = String::from_utf8_lossy(&reimport.stdout);
    assert!(
        reimport_output.contains("inserted=0") && reimport_output.contains("skipped=8"),
        "restored DB must contain all events: {reimport_output}"
    );

    // CAS files were restored byte-for-byte.
    fn files_under(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, Vec<u8>)>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else if path.is_file() {
                    let rel = path.strip_prefix(root).unwrap().to_path_buf();
                    out.push((rel, std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = Vec::new();
        walk(root, root, &mut out);
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
    let live_cas = files_under(&live_files);
    let restored_cas = files_under(&restored_files);
    assert!(!live_cas.is_empty(), "fixture should copy its photo to CAS");
    assert_eq!(live_cas, restored_cas);

    let overwrite = Command::new(binary())
        .args([
            "restore",
            "--config",
            config_b.to_str().unwrap(),
            "--from",
            backup_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(overwrite.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&overwrite.stderr).contains("already exists"),
        "stderr={}",
        String::from_utf8_lossy(&overwrite.stderr)
    );
    cleanup(&dir);
}
