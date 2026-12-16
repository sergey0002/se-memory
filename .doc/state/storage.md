# Хранилище и SQL-слой (задача 02, M1)

**Обновлено:** 2026-12-16, задача 02, ветка `feat/02-sqlx-drivers`.
Фактическое состояние кода; план — `.doc/plan/se-memory/tasks/02-sqlx-drivers-migrations.md`.

## Что реализовано

Модуль [`core/src/db.rs`](../../core/src/db.rs), экспортируется из `se_memory_core::{DbPool, Dialect}`.

### Драйверы и пулы

- `enum DbPool { Sqlite(SqlitePool), Postgres(PgPool), MySql(MySqlPool) }` —
  единый диспетчер (аудит A2); методы `driver()`, `dialect()`, `close()`,
  `execute_raw(sql)`; трейт `SqlDriver` (`dialect`, `migrate`) для слоёв выше.
- Все три бэкенда sqlx (`sqlite`, `postgres`, `mysql`) скомпилированы в бинарь
  **всегда** (аудит B3); `db.driver` в `config.yaml` выбирает рантайм.
  Runtime API sqlx (`query`/`query_as`/`raw_sql`), без compile-time `query!`.
- `Dialect` (`Sqlite`/`Postgres`/`MySql`): `placeholder(index)` (`?` vs `$N`),
  `upsert_clause(conflict_cols, update_cols, do_nothing)` с `UpsertStyle`
  (`OnConflictDoNothing`/`OnConflictDoUpdate`/`OnDuplicateKeyUpdate`/`InsertIgnore`),
  `fts_kind()` (`SqliteFts5`/`PostgresTsvector`/`MySqlFulltext`),
  `supports_skip_locked()` (SQLite = false, см. claim в задаче 13).
- Размер пула: `effective_pool_size(requested)` клампится в `[2, 5]` (NFR-1).
- SQLite: путь `db.sqlite.path` (при необходимости создаётся родительский
  каталог), `create_if_missing`, `journal_mode=WAL|DELETE` по `db.sqlite.wal`,
  `synchronous=NORMAL`, `busy_timeout=5000 мс`, после каждого connect —
  `PRAGMA foreign_keys = ON` через `after_connect`.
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
выбран **bundled SQLite** (sqlx feature `sqlite`, статическая сборка
libsqlite3 в бинарь, доп. зависимость `libsqlite3-sys/bundled`). Записано
2026-12-16 при первой сборке задачи 02.

### Миграции

- Каталоги `core/migrations/{common,sqlite,postgres,mysql}` (в git пока только
  `.gitkeep`; реальные миграции схемы — задача 03). `DEFAULT_MIGRATIONS_DIR =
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
  затем каталог активного backend; таблица учёта
  `_sememory_migrations(name TEXT PRIMARY KEY, backend TEXT NOT NULL,
  checksum TEXT NOT NULL, applied_at TEXT NOT NULL)`. Каждая миграция
  выполняется в своей транзакции вместе с записью в таблицу учёта; ошибка
  откатывает и DDL, и запись. Повторный запуск — no-op (пустой список).
  Ручных миграций пока нет — таблицы схемы появятся в задаче 03.
- `connect(config)`/`init(config, dir)` — через реальное окружение;
  `connect_with_env(config, dir, lookup)`/`init_with_env(...)` — с внедряемым
  `lookup` для тестов без мутации env.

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

`cargo test` (дефолтные фичи): **134** теста — 121 unit в `core/src/db.rs`
(плюс существующие модули), 10 интеграционных CLI (`tests/cli.rs`), 2
env-gated интеграционных БД (`core/tests/db_integration.rs`), 1 cross-process
`core/tests/logging_init.rs`.

- `db.rs` unit: диалекты (placeholder/upsert/FTS/skip-locked), кламп пула,
  валидатор имён миграций (валидные/невалидные оба формата), sha256-чексумма,
  загрузка файлов (сортировка, `.gitkeep`/не-.sql игнор, отсутствующий
  каталог, битое имя, не-UTF-8), `compute_pending` (новые/пропуск/checksum
  mismatch), Display ошибок, SQLite connect (WAL, `foreign_keys=ON`,
  `busy_timeout`, отсутствие WAL → DELETE, кламп пула), ошибки конфига и
  `MissingEnv` (`PG_URL`/`MY_URL`/кастомные env-имена), `migrate` common→backend
  и идемпотентность, откат упавшей миграции, checksum mismatch, `init_with_env`,
  `execute_raw`, отсутствие утечки URL в ошибках.
- `core/tests/db_integration.rs`: env-gated smoke для PostgreSQL и MySQL
  (`SEMEMORY_TEST_PG_URL`, `SEMEMORY_TEST_MYSQL_URL`); без переменной —
  skip (не fail): conect+migrate+идемпотентность+`execute_raw`, затем
  best-effort cleanup (уникальная таблица и строка `_sememory_migrations`).
  Локально PG/MySQL-тесты не запускались (переменные не заданы, окно skip
  покрыто); CI запускает их в job `test-db`.
- Покрытие кода тестами всей логики: измеряется отдельным проходом (см.
  ниже «Покрытие» обновится после запуска при тестировании задачи).

## Что НЕ реализовано (не выдавать за сделанное)

- Доменные таблицы и репозитории (`projects`, `sources`, `chats`, `events`,
  `messages`, `core_*`) — задача 03; каталоги миграций пусты.
- FTS-миграции и `SearchProvider` — задача 03/15 (в `Dialect` только
  перечисление `FtsKind`).
- Backfill API, плагины, HTTP-роутеры, MCP — задачи 05+, 08+, 15+.
- `sqlite-vec` per-connection регистрация — место в `after_connect` готово
  (шов), сама регистрация — задача 23.
- PostgreSQL/MySQL connect на реальных стендах локально не проверялся (нет
  заданных тестовых URL); проверка — CI matrix.
