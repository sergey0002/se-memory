# Хранилище и SQL-слой (задача 02, M1)

**Обновлено:** 2026-12-16, задачи 02–04, аудит задачи 04 и plugin lifecycle task 09, ветка `feat/09-plugin-loader`.
Фактическое состояние кода; план SQL-слоя — `.doc/plan/se-memory/tasks/02-sqlx-drivers-migrations.md`,
схемы и репозиториев — `.doc/plan/se-memory/tasks/03-core-schema-repositories.md`.

## Что реализовано

Модуль [`core/src/db.rs`](../../core/src/db.rs), экспортируется из `se_memory_core::{DbPool, Dialect}`.

### Драйверы и пулы

- `enum DbPool { Sqlite(SqlitePool), Postgres(PgPool), MySql(MySqlPool) }` —
  единый диспетчер (аудит A2); методы `driver()`, `dialect()`, `close()`,
  `execute_raw(sql)`; трейт `SqlDriver` (`dialect`, `migrate`) для слоёв выше.
  Метод-шов `begin_tx` сознательно не вводится: у sqlx разные типы
  `Transaction<'_, Sqlite/Pg/MySql>`, поэтому слои выше матчат `DbPool`
  напрямую (и начинают транзакцию на конкретном пуле).
- Все три бэкенда sqlx (`sqlite`, `postgres`, `mysql`) скомпилированы в бинарь
  **всегда** (аудит B3); `db.driver` в `config.yaml` выбирает рантайм.
  Runtime API sqlx (`query`/`query_as`/`raw_sql`), без compile-time `query!`.
- `Dialect` (`Sqlite`/`Postgres`/`MySql`): `placeholder(index)` (`?` vs `$N`),
  `upsert_clause(conflict_cols, update_cols, do_nothing)` с `UpsertStyle`
  (`OnConflictDoNothing`/`OnConflictDoUpdate`/`OnDuplicateKeyUpdate`/`InsertIgnore`;
  MySQL-ветка использует row alias ``AS new ON DUPLICATE KEY UPDATE `c` = `new`.`c` ``
  вместо устаревшего ``VALUES(`c`)``),
  `fts_kind()` (`SqliteFts5`/`PostgresTsvector`/`MySqlFulltext`),
  `supports_skip_locked()` (SQLite = false, см. claim в задаче 13).
- Размер пула: `effective_pool_size(requested)` клампится в `[2, 5]` (NFR-1).
- SQLite: путь `db.sqlite.path` (при необходимости создаётся родительский
  каталог), `create_if_missing`, `journal_mode=WAL|DELETE` по `db.sqlite.wal`,
  `synchronous=NORMAL`, `busy_timeout=5000 мс`, после каждого connect —
  `PRAGMA foreign_keys = ON` через `after_connect`. При feature
  `vectorizer-sqlite` (задача 23) до `connect_with` вызывается
  `register_sqlite_vec_once()` (`sqlite3_auto_extension` для `sqlite-vec
  0.1.9`), поэтому каждое соединение пула получает `vec0`/`vec_version()`;
  подробности — [kv-vectorizer.md](kv-vectorizer.md).
- PostgreSQL: URL из env-переменной, названной `db.postgres.url_env` (дефолт
  `PG_URL`); pool из `db.postgres.pool` (кламп 2–5); `after_connect` проверяет
  соединение запросом `SELECT 1` (шов аудита A7). MySQL: URL из
  `db.mysql.url_env` (дефолт `MY_URL`); pool из `db.mysql.pool`; `after_connect`
  зарезервирован (no-op).
- Ошибки — `DbError` (`thiserror`): `Config(ConfigError)`, `Sqlx`,
  `CreateDir/ReadDir/ReadFile`, `InvalidMigrationName`, `ChecksumMismatch`;
  URL/секреты в текст ошибок не попадают (проверено тестом).
- ULID-генератор `se_memory_core::new_ulid()` (`ulid` crate, 26 символов) и
  ISO-8601 UTC через `chrono::Utc::now().to_rfc3339()` — приложение, не
  дефолты БД (NFR-4).

### Решение по SQLite (аудит C3)

В системе есть только `libsqlite3.so.0` без dev-симлинка/заголовков, поэтому
выбран **bundled SQLite** (статическая сборка libsqlite3 в бинарь). Bundled
включается транзитивно через sqlx feature `sqlite` → `sqlx-sqlite/bundled` →
`libsqlite3-sys/bundled`; прямой зависимости `libsqlite3-sys` в `Cargo.toml`
нет. Записано 2026-12-16 при первой сборке задачи 02.

### Миграции

- Каталоги `core/migrations/{common,sqlite,postgres,mysql}` содержат core schema
  и per-backend FTS миграции задачи 03; детали — [schema.md](schema.md).
  `DEFAULT_MIGRATIONS_DIR =
  "core/migrations"`.
- Именование: `NNNN_common_<name>.sql` (фаза common) и
  `NNNNNNNN_<backend>_<name>.sql` (фаза backend, `backend` = `sqlite`/
  `postgres`/`mysql`). Валидатор `validate_migration_filename(filename,
  expected_tag)`; не-`.sql` (`.gitkeep`) игнорируются; файлы сортируются
  лексикографически по имени.
- `load_migration_files(dir, expected_tag)` читает файлы, считает SHA-256 hex
  (`checksum_hex`); ошибки: отсутствующий каталог (`ReadDir`), неверное имя
  (`InvalidMigrationName`), не-UTF-8/ошибка чтения (`ReadFile`).
- `compute_pending(applied, files)` — чистая функция: применённые с тем же
  checksum пропускаются, изменённый checksum → `ChecksumMismatch { name,
  recorded, actual }`, новые возвращаются в порядке следования.
- `migrate(&DbPool, dir)` / `SqlDriver::migrate`: сначала фаза `common/`,
  затем каталог активного backend (backend-фаза проверяется в env-gated smoke
  для PG/MySQL и в SQLite-тесте); таблица учёта
  `_sememory_migrations(name VARCHAR(255) PRIMARY KEY, backend VARCHAR(64)
  NOT NULL, checksum VARCHAR(64) NOT NULL, applied_at VARCHAR(64) NOT NULL)`
  (VARCHAR выбран ради MySQL: TEXT PRIMARY KEY без длины там запрещён; в
  SQLite/PG это также валидно). Каждая миграция
  выполняется в своей транзакции вместе с записью в таблицу учёта. В SQLite/PG
  ошибка откатывает и DDL, и запись; в MySQL DDL вызывает implicit commit
  (транзакция не защищает DDL-часть — ограничение задокументировано, запись в
  учётную таблицу делается только после успешного выполнения SQL). Поэтому
  DDL-миграции для MySQL должны быть идемпотентными (`CREATE TABLE IF NOT
  EXISTS`, `CREATE INDEX IF NOT EXISTS` и т.п.): implicit commit не откатывает
  уже выполненный DDL при ошибке следующей части миграции, и повторный запуск
  после частичного применения должен быть безопасным. Повторный запуск — no-op
  (пустой список).
   Core schema и FTS созданы задачей 03. Задача 09 использует существующие
   `core_plugins(name, version, schema_version, enabled, config_hash,
   installed_at, updated_at)` и `core_plugin_migrations(plugin, version,
   checksum, applied_at)`; schema migration для этих таблиц не менялась.
- `connect(config)`/`init(config, migrations_dir)` — через реальное окружение;
  `connect_with_env(config, lookup)` — подключение с внедряемым `lookup` для
  тестов без мутации env; `init_with_env(config, migrations_dir, lookup)` — то же
  плюс миграции.

RAM idle debug-бинаря `serve` на SQLite: ≈13.4 МБ RSS (замер ревьюера задачи 02). Продакшн-замер задачи 28 (release, минимальный SQLite-конфиг, `scripts/rss_smoke.sh`): **16.82 МБ RSS idle** (median 25 × `ps -o rss=` после warm-up; ручной прогон 17.61 МБ), пик на батче 2000 CS-сообщений **23.05 МБ** (`VmHWM`/`ru_maxrss`; ручной 23.31 МБ); порог NFR-1 10–30 МБ выполняется, методика — [release-hardening.md](release-hardening.md).

### Интеграция в `serve` (`core/src/cli.rs`)

`serve` после загрузки и валидации конфига и инициализации лога создаёт
tokio runtime, вызывает `db::init(&config, Path::new("core/migrations"))`
(подключение + миграции), при ошибке печатает `error: ...` и выходит с кодом 1
без паники. Затем логирует `database ready` и стартовую строку `se-memory
(ChatSink) starting` (обработчик Ctrl-C регистрируется до записи стартовой
строки — тесты шлют SIGINT сразу после неё), ждёт SIGINT и штатно
завершается с кодом 0.

### CI-матрица ×3 СУБД (аудит M9)

`.github/workflows/ci.yml`: job `check` — fmt, clippy `--all-features -D
warnings`, тесты workspace на SQLite; job `test-db` — матрица
`sqlite`/`postgres`/`mysql` с сервис-контейнерами `postgres:17-alpine` и
`mysql:8.4`, для PG/MySQL выставляются `SEMEMORY_TEST_PG_URL`/
`SEMEMORY_TEST_MYSQL_URL` и прогоняются те же тесты (env-gated smoke).

## Тесты

`cargo test --workspace`: **236** тестов — 151 unit в `core` и 74
интеграционных: 11 CLI (`tests/cli.rs`), 2 env-gated DB migration smoke
(`core/tests/db_integration.rs`), 8 CS-ingest (`core/tests/cs_ingest.rs`),
17 hooks (`core/tests/hooks.rs`), 4 HS-shim (`core/tests/hs_shim.rs`),
4 ingest (`core/tests/ingest.rs`), 1 cross-process
(`core/tests/logging_init.rs`), 11 plugin mapper (`core/tests/plugin_mapper.rs`),
24 plugin lifecycle (`core/tests/plugins_lifecycle.rs`), 3 schema/repository
(`core/tests/schema.rs`). Doc-тестов нет.
`cargo test --workspace --no-default-features`: **235** (150 unit + 74; без `ai`/`mcp`
на один cfg-тест меньше в `bootstrap::compiled_modules`).

- `db.rs` unit: диалекты (placeholder/upsert/FTS/skip-locked), кламп пула,
  валидатор имён миграций (валидные/невалидные оба формата), sha256-чексумма,
  загрузка файлов (сортировка, `.gitkeep`/не-.sql игнор, отсутствующий
  каталог, битое имя, не-UTF-8 имя `.sql` → `InvalidMigrationName`),
  `compute_pending` (новые/пропуск/checksum
  mismatch), Display ошибок, SQLite connect (WAL, `foreign_keys=ON`,
  `busy_timeout`, отсутствие WAL → DELETE, кламп пула), ошибки конфига и
  `MissingEnv` (`PG_URL`/`MY_URL`/кастомные env-имена), `migrate` common→backend
  и идемпотентность, откат упавшей миграции, checksum mismatch, `init_with_env`,
  `execute_raw`, отсутствие утечки URL в ошибках.
- `core/tests/db_integration.rs`: env-gated smoke для PostgreSQL и MySQL
  (`SEMEMORY_TEST_PG_URL`, `SEMEMORY_TEST_MYSQL_URL`); без переменной —
  skip (не fail): connect+migrate+идемпотентность+`execute_raw`, затем
  best-effort cleanup (уникальная таблица и строка `_sememory_migrations`).
  Локально PG/MySQL-тесты не запускались (переменные не заданы, окно skip
  покрыто); CI запускает их в job `test-db`.
- `core/tests/schema.rs`: SQLite fresh migration + schema/repository/FTS/fallback
  проверки всегда; PostgreSQL/MySQL schema/repository/FTS checks используют
  `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`, без URL пропускаются.
### Покрытие (замер задачи 04)

Инструмент: `llvm-tools-preview` + `llvm-cov`/`llvm-profdata`,
`RUSTFLAGS="-C instrument-coverage"`, `cargo test --workspace --all-targets`
(команды — в `.doc/state/foundation.md`). Внимание: фильтр `include-filename-regex`
включает файлы `core/src/*.rs` целиком, в том числе inline `#[cfg(test)]`-модули,
поэтому сырые **91.93% строк (3831/4140), 92.78% регионов (4653/4989), 94.60%
функций (426/449)** — ориентир, а не покрытие только production-кода; отдельный
замер без inline-тестов не делался.

Непокрытые строки в основном:
- **env-gated PostgreSQL/MySQL пути** `core/src/db.rs`, `core/src/repo.rs` и
  `core/src/ingest.rs` (диспетчеризация, биндинг и FTS-запросы) — требуют живых
  тестовых БД; CI job
  `test-db` запускает новые schema-тесты с `SEMEMORY_TEST_PG_URL` и
  `SEMEMORY_TEST_MYSQL_URL` (локально переменные не заданы);
- **OS/glue-ошибки**: отказ `tokio::runtime::Builder::build`, ошибка
  `tokio::signal::ctrl_c`, ошибка подключения БД в `serve` (ветка `Err` в
  `cli::serve`), `ReadDir`/`ReadFile` ошибки обхода каталога (гонка удаления
  файла между readdir и read), строки макроросширений `tracing::info!`
  (llvm-cov показывает их как 0 при реальном выполнении — smoke serve пишет
  лог), `reopen` после ротации (ENOSPC/EMFILE/EIO);
- `main`/`lib::run` покрыты интеграционным smoke, `process::exit` — glue.

Отдельно: ревью задачи 02 выявило blocker по MySQL (`TEXT PRIMARY KEY`
недопустим в MySQL) — исправлено на `VARCHAR(255)`/`VARCHAR(64)`, в
env-gated smoke добавлена проверка обеих фаз миграций (common + backend),
валидатор имён проверяет ширину префикса (4/8 цифр).

## Схема и репозитории (задача 03)

Полное описание — [schema.md](schema.md): 25 таблиц в common-миграции,
FTS5/tsvector/FULLTEXT per backend, `Repository` и `SearchProvider` в
`core/src/repo.rs`. PK/FK — `VARCHAR` длины, FK табличные (26 ограничений,
работают в MySQL), `messages.chat_id` с FK. Env-gated PG/MySQL smoke
идемпотентен и проверяет FK.

## Что НЕ реализовано (не выдавать за сделанное)

- Полная нормализация Matrix через ruma — не выбрана; реализован subset на
  `serde_json`, детали и ограничения — [ingest.md](ingest.md).
- MCP API/tools поверх read/search primitives — задача 15.
- Backfill API — задача 21, Plugin API/mapper — задача 10 ([plugin-api.md](plugin-api.md)), MCP API/tools —
  задачи 15–16; plugin lifecycle loader реализован в задаче 09.
- `sqlite-vec` per-connection регистрация реализована в задаче 23 через
  `sqlite3_auto_extension` перед открытием пула (`vectorizer-sqlite`); см.
  [kv-vectorizer.md](kv-vectorizer.md).
- PostgreSQL/MySQL connect на реальных стендах локально не проверялся (нет
  заданных тестовых URL); проверка — CI matrix.
