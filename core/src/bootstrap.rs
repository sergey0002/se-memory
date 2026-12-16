//! Bootstrap seam (audit B8): `bootstrap` assembles the engine in the fixed
//! order config -> DB driver -> modules (by feature flags) -> plugins /
//! connectors -> HTTP. This skeleton step only validates the config and
//! extracts the startup parameters every later task plugs into; tasks
//! 02+ attach their pools/routers here instead of building their own
//! servers.

use std::net::IpAddr;
use std::path::PathBuf;

use crate::config::{AppConfig, ConfigError, DbDriver, LoggingConfig};

/// Non-SQL modules compiled into this binary (audit B3/M8 compile layer),
/// in fixed order. SQL drivers (`sqlite`/`postgres`/`mysql`) are
/// deliberately absent: they are always compiled in and selected at
/// runtime by `db.driver`, never by cargo features. Runtime toggles live
/// in [`crate::config::ModulesConfig`]; the two layers are checked
/// separately (plugin `requires_modules`, task 09).
pub fn compiled_modules() -> Vec<&'static str> {
    const MODULES: [(&str, bool); 7] = [
        ("ai", cfg!(feature = "ai")),
        ("mcp", cfg!(feature = "mcp")),
        ("kv", cfg!(feature = "kv")),
        ("vectorizer", cfg!(feature = "vectorizer")),
        ("semantic", cfg!(feature = "semantic")),
        ("graph", cfg!(feature = "graph")),
        ("media", cfg!(feature = "media")),
    ];
    MODULES
        .iter()
        .filter(|(_, enabled)| *enabled)
        .map(|(name, _)| *name)
        .collect()
}

/// Startup parameters derived from a validated [`AppConfig`].
#[derive(Debug, Clone, PartialEq)]
pub struct BootstrapInfo {
    pub driver: DbDriver,
    /// Compile-layer modules actually built into the binary
    /// (see [`compiled_modules`]); step 3 of the bootstrap order.
    pub compiled_modules: Vec<&'static str>,
    pub bind: IpAddr,
    pub server_name: String,
    pub appservice_port: u16,
    pub api_port: u16,
    pub mcp_port: u16,
    pub plugins_dir: PathBuf,
    pub connectors_dir: PathBuf,
    pub logging: LoggingConfig,
}

/// Validate `config` and extract startup parameters. Pure: performs no I/O
/// and opens no sockets or pools.
pub fn bootstrap(config: &AppConfig) -> Result<BootstrapInfo, ConfigError> {
    let (driver, bind) = config.validate_and_parse()?;
    Ok(BootstrapInfo {
        driver,
        compiled_modules: compiled_modules(),
        bind,
        server_name: config.server.server_name.clone(),
        appservice_port: config.server.appservice_port,
        api_port: config.server.api_port,
        mcp_port: config.server.mcp_port,
        plugins_dir: PathBuf::from(&config.plugins_dir),
        connectors_dir: PathBuf::from(&config.connectors_dir),
        logging: config.logging.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_propagates_default_config_values() {
        let cfg = AppConfig::load_from_str("{}").expect("defaults load");
        let info = bootstrap(&cfg).expect("bootstrap ok");
        assert_eq!(info.driver, DbDriver::Sqlite);
        assert_eq!(info.bind, "127.0.0.1".parse::<IpAddr>().unwrap());
        assert_eq!(info.server_name, "localhost");
        assert_eq!(info.appservice_port, 8080);
        assert_eq!(info.api_port, 8085);
        assert_eq!(info.mcp_port, 8090);
        assert_eq!(info.plugins_dir, PathBuf::from("plugins"));
        assert_eq!(info.connectors_dir, PathBuf::from("matrix_connectors"));
        assert_eq!(info.logging, cfg.logging);
    }

    #[test]
    fn bootstrap_propagates_custom_config_values() {
        let yaml = r#"
server: {bind: "::1", server_name: "matrix.example.org", appservice_port: 18080, api_port: 18085, mcp_port: 18090}
db: {driver: postgres}
logging: {file: var/app.log, level: debug, rotate_mb: 5, keep_files: 2}
plugins_dir: my_plugins
connectors_dir: my_connectors
"#;
        let cfg = AppConfig::load_from_str(yaml).expect("custom loads");
        let info = bootstrap(&cfg).expect("bootstrap ok");
        assert_eq!(info.driver, DbDriver::Postgres);
        assert_eq!(info.bind, "::1".parse::<IpAddr>().unwrap());
        assert_eq!(info.server_name, "matrix.example.org");
        assert_eq!(info.appservice_port, 18080);
        assert_eq!(info.api_port, 18085);
        assert_eq!(info.mcp_port, 18090);
        assert_eq!(info.plugins_dir, PathBuf::from("my_plugins"));
        assert_eq!(info.connectors_dir, PathBuf::from("my_connectors"));
        assert_eq!(info.logging.file, "var/app.log");
        assert_eq!(info.logging.level, "debug");
        assert_eq!(info.logging.rotate_mb, 5);
        assert_eq!(info.logging.keep_files, 2);
    }

    #[test]
    fn bootstrap_rejects_unknown_driver() {
        let mut cfg = AppConfig::default();
        cfg.db.driver = "oracle".to_string();
        let err = bootstrap(&cfg).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidDriver(_)), "got {err:?}");
    }

    #[test]
    fn bootstrap_rejects_duplicate_ports() {
        let mut cfg = AppConfig::default();
        cfg.server.mcp_port = cfg.server.api_port;
        let err = bootstrap(&cfg).unwrap_err();
        assert!(
            matches!(err, ConfigError::DuplicatePort { .. }),
            "got {err:?}"
        );
    }

    #[test]
    fn bootstrap_rejects_invalid_bind() {
        let mut cfg = AppConfig::default();
        cfg.server.bind = "10.0.0.999".to_string();
        let err = bootstrap(&cfg).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidBind(_)), "got {err:?}");
    }

    #[test]
    fn bootstrap_rejects_zero_port() {
        let mut cfg = AppConfig::default();
        cfg.server.appservice_port = 0;
        let err = bootstrap(&cfg).unwrap_err();
        assert!(matches!(err, ConfigError::ZeroPort(_)), "got {err:?}");
    }

    #[test]
    fn bootstrap_info_carries_compiled_modules() {
        let cfg = AppConfig::default();
        let info = bootstrap(&cfg).expect("bootstrap ok");
        assert_eq!(info.compiled_modules, compiled_modules());
    }

    #[test]
    fn compiled_modules_never_list_sql_drivers() {
        // Audit B3: SQL backends are always compiled in, selected by
        // db.driver — they must never surface as compile features.
        for module in compiled_modules() {
            assert!(
                !matches!(module, "sqlite" | "postgres" | "mysql"),
                "SQL driver '{module}' leaked into compiled_modules"
            );
        }
    }

    #[cfg(feature = "ai")]
    #[test]
    fn compiled_modules_include_ai_when_feature_on() {
        assert!(compiled_modules().contains(&"ai"));
    }

    #[cfg(feature = "mcp")]
    #[test]
    fn compiled_modules_include_mcp_when_feature_on() {
        assert!(compiled_modules().contains(&"mcp"));
    }

    #[cfg(not(feature = "ai"))]
    #[test]
    fn compiled_modules_exclude_ai_when_feature_off() {
        assert!(!compiled_modules().contains(&"ai"));
    }

    #[cfg(not(feature = "mcp"))]
    #[test]
    fn compiled_modules_exclude_mcp_when_feature_off() {
        assert!(!compiled_modules().contains(&"mcp"));
    }

    #[cfg(not(feature = "kv"))]
    #[test]
    fn compiled_modules_exclude_kv_when_feature_off() {
        assert!(!compiled_modules().contains(&"kv"));
    }

    #[cfg(feature = "kv")]
    #[test]
    fn compiled_modules_include_kv_when_feature_on() {
        assert!(compiled_modules().contains(&"kv"));
    }

    #[cfg(all(feature = "ai", feature = "mcp"))]
    #[test]
    fn default_feature_set_compiles_ai_and_mcp_first() {
        let modules = compiled_modules();
        assert_eq!(modules.first(), Some(&"ai"));
        assert_eq!(modules.get(1), Some(&"mcp"));
    }
}
