//! Env-gated integration smoke for PostgreSQL/MySQL (audit B9, CI matrix M9).
//!
//! SQLite is covered unconditionally in `core/src/db.rs` tests. These tests
//! run only when `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL` point at
//! a disposable test database; without the variable they skip (do not fail).
//! The URLs must point at a database dedicated to tests: the smoke creates
//! a uniquely named table, records its migration row, then drops both.

use std::path::{Path, PathBuf};

use se_memory_core::config::{AppConfig, DbUrlConfig};
use se_memory_core::db::{self, SqlDriver};
use se_memory_core::{DbDriver, Dialect, new_ulid};

fn test_dir(tag: &str) -> PathBuf {
    let id = new_ulid().to_lowercase();
    let dir = std::env::temp_dir().join(format!("se-memory-db-it-{tag}-{id}"));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

async fn smoke(backend_tag: &str, driver: &str, env_var: &str) {
    let Ok(url) = std::env::var(env_var) else {
        eprintln!("skip {backend_tag} integration smoke: {env_var} is not set");
        return;
    };
    let id = new_ulid().to_lowercase();
    let dir = test_dir(backend_tag);
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(migrations.join("common")).unwrap();
    std::fs::create_dir_all(migrations.join(backend_tag)).unwrap();
    let migration_name = format!("0001_common_{id}.sql");
    std::fs::write(
        migrations.join("common").join(&migration_name),
        format!("CREATE TABLE t_{id} (id TEXT PRIMARY KEY);"),
    )
    .unwrap();

    let mut cfg = AppConfig::default();
    cfg.db.driver = driver.to_string();
    let section = DbUrlConfig {
        url_env: env_var.to_string(),
        pool: 2,
    };
    match driver {
        "postgres" => cfg.db.postgres = Some(section),
        "mysql" => cfg.db.mysql = Some(section),
        other => panic!("unexpected driver {other}"),
    }

    let url_for_lookup = url.clone();
    let pool = db::init_with_env(&cfg, &migrations, &|name| {
        if name == env_var {
            Some(url_for_lookup.clone())
        } else {
            None
        }
    })
    .await
    .unwrap_or_else(|e| panic!("{backend_tag} connect+migrate failed: {e}"));

    let expected_driver = if driver == "postgres" {
        DbDriver::Postgres
    } else {
        DbDriver::Mysql
    };
    assert_eq!(pool.driver(), expected_driver);
    assert_eq!(pool.dialect(), Dialect::from_driver(expected_driver));
    // Trait seam works and second run is a no-op.
    let again = SqlDriver::migrate(&pool, &migrations).await.unwrap();
    assert!(
        again.is_empty(),
        "migration must be idempotent on {backend_tag}"
    );

    pool.execute_raw(&format!(
        "INSERT INTO t_{id} (id) VALUES ('ok'); UPDATE t_{id} SET id = 'ok2' WHERE id = 'ok';"
    ))
    .await
    .unwrap_or_else(|e| panic!("{backend_tag} raw execute failed: {e}"));

    cleanup(&pool, &migrations, &migration_name, &id).await;
    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn cleanup(pool: &db::DbPool, migrations: &Path, migration_name: &str, id: &str) {
    let _ = migrations;
    // Best-effort cleanup of the shared test database.
    let _ = pool
        .execute_raw(&format!(
            "DELETE FROM _sememory_migrations WHERE name = '{migration_name}'; DROP TABLE t_{id};"
        ))
        .await;
}

#[tokio::test]
async fn postgres_env_gated_migrate_smoke() {
    smoke("postgres", "postgres", "SEMEMORY_TEST_PG_URL").await;
}

#[tokio::test]
async fn mysql_env_gated_migrate_smoke() {
    smoke("mysql", "mysql", "SEMEMORY_TEST_MYSQL_URL").await;
}
