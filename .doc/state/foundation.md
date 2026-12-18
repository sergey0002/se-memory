# Foundation: workspace, конфиг, лог, CLI, bootstrap (задача 01, M0)

**Обновлено:** 2026-12-18, ветка `feat/28-hardening`: задача 01 (M0, скелет репозитория); сведения о SQL-слое актуализированы после задачи 02, см. [storage.md](storage.md); задачи 09–11, 13–16 (плагины, AI-очередь/ai_summarizer, MCP core/plugin tools), 18 (сессионный слой/bindings), 19 (JSONL-tailer/протокол сжатия), 21, 23 (модули kv/vectorizer), 24 (semantic/graph + SQL relations, спайк Ladybug), 26 (Jira-плагин + polling driver), 27 (knowledge_extractor pipeline/tools/stats/brief, mapper preserve/coalesce, cache-hit TX) и 28 (релизный харденинг, чек-лист M1–M7) отражены ниже; подробности 28 — [release-hardening.md](release-hardening.md), [release-checklist.md](release-checklist.md).
Фактическое состояние кода; планы — в `.doc/plan/`, здесь только реализованное
и явно помеченное нереализованное.

## Имена и решение по переименованию

- Пакет/репозиторий/бинарь: **`se-memory`** (решение задачи 01; переименование —
  только отдельным решением, бинарь при этом не ломаем).
- Отображаемое имя продукта: **ChatSink**.
- Библиотека: пакет `se-memory-core`, crate-имя **`se_memory_core`** — никогда
  `core`, иначе stdlib `core` затеняется. В `src/main.rs` — `use se_memory_core as core;`.

## Структура workspace

Два члена (`[workspace] members = [".", "core"]`, `default-members` те же):

| Путь | Что |
|---|---|
| `Cargo.toml` (корень) | Пакет-бинарь `se-memory`. Зависит от `se-memory-core` (`default-features = false`) и пробрасывает feature-флаги корня в core (см. ниже). |
| `src/main.rs` | Тонкий бинарь: `main` только вызывает `se_memory_core::run()` и выходит с её кодом. Никакой логики. |
| `core/Cargo.toml` | Пакет `se-memory-core`, библиотека `se_memory_core`. |
| `core/src/lib.rs` | Точка входа библиотеки: модули + `run()` (argv без argv[0] → `cli::run_cli`). |
| `core/src/config.rs` | Конфиг §17: структуры, дефолты, валидация, `*_env`-секреты. |
| `core/src/logging.rs` | Единый лог `logs/app.log`, ротация по размеру, поле `plugin=`. |
| `core/src/cli.rs` | `serve` и plugin lifecycle CLI, `import <kind> <path>` (задача 22; `backfill` пока заглушка). `serve` стартует AI-воркеры и регистрирует declarative AI-hooks только при `ai.enabled && client.is_enabled()`, иначе очередь отклоняет enqueue без накопления pending. |
| `core/src/bootstrap.rs` | Bootstrap-шов (аудит B8): валидация конфига → `BootstrapInfo`. |
| `core/src/db.rs` | SQL-слой задачи 02: `DbPool` (SQLite/PostgreSQL/MySQL), `Dialect`, пулы и `after_connect`, раннер миграций; см. [storage.md](storage.md). |
| `core/src/repo.rs` | Репозитории схемы и `SearchProvider` задачи 03; см. [schema.md](schema.md). |
| `core/src/ingest.rs` | Matrix-нормализация, единый пакетный ingest и hook seam задачи 04; см. [ingest.md](ingest.md). |
| `core/src/plugins.rs` | Manifest loader, semver/module checks, SQL AST prefix guard, config и lifecycle задачи 09; см. [plugins.md](plugins.md). |
| `core/src/plugin_api.rs` | Plugin API, declarative mapper `schemas/*.yaml`, template query engine `TemplateQuery` задачи 10; см. [plugin-api.md](plugin-api.md). |
| `core/src/ai_queue.rs` | Персистентная AI-очередь и воркеры задачи 13 (`ai_enqueue`, дедуп/кэш, dialect claim, token bucket, retry/backoff, persistent batch/cron, declarative hooks); задача 14 добавила per-source config/`enabled` для declarative hooks и лог enqueue; см. [ai.md](ai.md). |
| `core/src/plugin_tools.rs` | Declarative plugin MCP-tools (`mcp/*.yaml`, exact `LIMIT :limit`, обязательный bounded limit), preflight дублей/core-tool имён и общий `PluginToolRegistry` задачи 16; см. [mcp.md](mcp.md). |
| `core/src/knowledge.rs` | Core pipeline knowledge_extractor задачи 27: валидация документа/индексы батча→`event_id`, нормализация/иерархия доменов, детерминированные id фактов/связей, `GraphEdgeSpec`, `knowledge_plugin_active`/`table_exists` для stats/brief; см. [knowledge-extractor.md](knowledge-extractor.md). |
| `core/src/projects.rs` | Привязки проектов (`ProjectRepository`) и пересчёт `messages.project_id`/hook `project.assigned` задачи 16; см. [mcp.md](mcp.md). |
| `core/src/sessions.rs` | Реестр сессий/`agent_sessions`, bindings (CSPRNG-токен → sha256, transport http/stdio/matrix, revoke/audit), `SessionScope` и резолв B/C/A задачи 18; см. [sessions.md](sessions.md). |
| `core/src/mcp/` | rmcp-сервер (stdio + Streamable HTTP с bearer и per-session bindings `/mcp/s/{token}`), read-only core tools v1 (12 шт., включая `session_whoami`), `get_project_stats`, динамические plugin-tools, read-side SQL/SearchProvider-интеграция задач 15–16/18; см. [mcp.md](mcp.md) и [sessions.md](sessions.md). |
| `core/src/jira.rs` | Builtin polling driver задачи 26 (feature `jira`): `JiraClient`/`JiraSettings`/`JiraAuth`, `JiraConnectorDriver` (`ConnectorDriver`), JQL-пагинация, ingest issue/комментариев/статуса/вложений в CAS, запись свойств через `PluginApi`, курсор per-issue, polling-loop с backoff/shutdown; см. [jira.md](jira.md). |
| `core/src/backfill/` | Backfill API (`api_port`, bearer), `ConnectorDriver`/режимы `driver.yaml`, fixture и mautrix драйверы, персистентная очередь с `job_cursor`/`chats.backfill_cursor`, `batch_pause_ms`, cron gap-fill и `core/tests/backfill_jobs.rs` задачи 21; importer-драйвер и `importers:` (22); см. [backfill.md](backfill.md). |
| `core/src/importers/` | Импортёры локальных экспортов задачи 22: общий конвейер `ingest(provenance=import)`, Telegram Desktop JSON, DiscordChatExporter JSON, bulk Claude JSONL (SessionRegistry/parser 19/B5), `ImporterBackfillDriver`; см. [importers.md](importers.md). |
| `core/src/{transcript,tailer,tool_noise,tokens,session_protocol}.rs` | JSONL-парсер Claude/Codex, polling-tailer с курсорами `core_file_cursors`, tool-noise → `normalized_body`, `TokenEstimator`/salience и HTTP-протокол сжатия (checkpoint/compaction/hook additionalContext); см. [tailer.md](tailer.md). |
| `tests/cli.rs` | Интеграционные тесты реального бинаря. |
| `config.yaml` | Конфиг по §17, без секретов (только имена env-переменных). |
| `core/migrations/{common,sqlite,postgres,mysql}/` | Common core schema (`0001`/`0002` задачи 03, `0003`/`0004` AI-очереди задачи 13, `0005` сессионного слоя задачи 18, `0006` векторов 23, `0007` графовых `relations` 24) и per-backend FTS migrations из задач 03/19; раннер миграций реализован в задаче 02. |
| `data/`, `logs/`, `plugins/`, `matrix_connectors/` | Runtime-каталоги; в git хранятся только `.gitkeep`, отслеживаемые плагины (`plugins/demo_echo/`, `plugins/ai_summarizer/`, `plugins/jira_connector/`, `plugins/knowledge_extractor/`) и `matrix_connectors/telegram/` через negations в `.gitignore`; остальное содержимое не коммитится. Каталоги при необходимости создаёт код (лог — `create_dir_all` родителя). |

Builtin-плагины по аудиту A1 будут жить модулями внутри `core`, а не
отдельными крейтами — структура выше это уже предполагает.

## Feature flags (аудит B3, M8)

Два неперемешиваемых слоя: **compile-feature** = что скомпилировано в бинарь,
**runtime-config** = что включено конфигом.

- **SQL-драйверы — НЕ feature flags.** Бэкенды sqlx `sqlite`+`postgres`+`mysql`
  скомпилированы **всегда все три** (безусловно подключены в `core/Cargo.toml`
  задачей 02, см. [storage.md](storage.md)). Выбор СУБД —
  **только** `db.driver` в `config.yaml` (+2–4 МБ бинаря, 0 RAM). В `core`
  фич `sqlite/postgres/mysql` нет; `bootstrap::compiled_modules()` их никогда
  не перечисляет (это проверено тестом).
- **Настоящие feature flags — только не-SQL модули:**
  `ai`, `mcp`, `jira`, `kv`, `vectorizer`, `semantic` (зависит от `vectorizer`), `graph`, `media`. Плагин
  `knowledge_extractor` требует только `ai`; его опциональная graph-проекция
  включается feature `graph` + `modules.graph`/`graph.enabled` (см.
  [knowledge-extractor.md](knowledge-extractor.md)).
  Default в обоих пакетах: **`ai` + `mcp` + `jira`**; `jira` (задача 26) делит optional `reqwest` с `ai` (`json`+`query`) и добавляет `reqwest/rustls-no-provider` + `rustls` (провайдер `ring`) только для Jira; `--no-default-features` не компилирует модуль и не тянет reqwest/rustls.
- Корневой пакет пробрасывает флаги в core (`ai = ["se-memory-core/ai"]` и т.д.),
  зависимость объявлена с `default-features = false`, поэтому набор бинаря
  управляется именно корневыми флагами:
  `cargo build` (ai+mcp), `cargo build --no-default-features`,
  `cargo build --all-features` — все три комбинации проверяются.
- Runtime-переключатели модулей (`modules.mcp/kv/vectorizer/semantic/graph/media`,
  `ai.enabled`) — отдельный слой в конфиге; сверка плагинных
  `requires_modules` с **обоими** слоями реализована задачей 09.
- Модуль `media` реализован в задаче 25: опциональные зависимости
  `image` (+webp) и `kamadak-exif` включены только при `--features media`,
  код модуля — `#[cfg(feature = "media")] pub mod media;`, регистрация хука в
  `serve` также под `cfg`; при выключенном флаге зависимостей модуля в
  бинаре нет (подробности — [media.md](media.md)).
- `ai` (задачи 12–14) гейтит `core/src/ai.rs`, `core/src/ai_queue.rs` и
  optional-зависимость `reqwest` (`default-features = false`,
  `features = ["json", "query"]`; TLS-фича подключается только feature `jira`,
  в AI-only сборке без TLS/ML): конфиг `ai.*`, клиент
  OpenAI-compatible, prompt pipeline, персистентная очередь/воркеры и
  declarative плагины `plugins/ai_summarizer/` и `plugins/knowledge_extractor/`
  (`requires_modules: [ai]`; тесты `core/tests/ai_summarizer.rs` под
  `#![cfg(feature = "ai")]`, knowledge e2e — `#![cfg(all(feature = "ai",
  feature = "mcp"))]`); при
  выключенной фиче модули и зависимость не компилируются (см. [ai.md](ai.md)).
- `mcp` гейтит `rmcp` и `core/src/mcp/` (задача 15): CLI `mcp`, HTTP MCP в
  `serve`.
- `kv` (задача 23) включает `dep:redb` и `core/src/kv.rs`; `vectorizer`
  включает `vectorizer-base` (`reqwest`) + `vectorizer-sqlite`
  (`sqlite-vec` + `libsqlite3-sys`) + `vectorizer-pg` (SQL pgvector);
  `vectorizer-qdrant` — отдельная sub-feature с `qdrant-client`. При
  выключенных фичах `redb`/`sqlite-vec`/`qdrant-client` в `cargo tree` нет;
  регистрация sqlite-vec в `db::connect_sqlite` и воркер/hook в `serve`
  также под `cfg`. `sled` добавлен только как dev-dependency для
  воспроизводимого `core/examples/kv_bench.rs` (`required-features=["kv"]`).
  При включённом `jira` (`reqwest/rustls-no-provider`) ring-провайдер rustls
  устанавливается перед созданием reqwest-клиента в ai, jira и vectorizer.
  Подробности — [kv-vectorizer.md](kv-vectorizer.md).
- `semantic` (задача 24) = `["vectorizer"]`: `core/src/semantic.rs`
  компилируется всегда (нормализация/RRF/FTS-fallback без зависимостей),
  векторный путь (`SemanticRetriever` для `Vectorizer`) — под `cfg`;
  MCP tool `semantic_search` доступен в core tools всегда и деградирует в
  FTS (`fts_fallback`); `serve`/`mcp` CLI передают ретривер при
  `modules.semantic && modules.vectorizer`. `graph = []`: `core/src/graph.rs`
  под `cfg(feature="graph")`, без бэкенд-крейтов; миграция `relations`
  common всегда. `cargo tree -e no-dev` без `kuzu`/`ladybug`/`lbug`, default
  и graph-only без redb/sqlite-vec/qdrant; `semantic,graph` тянет
  vectorizer/sqlite-vec. Подробности — [semantic-graph.md](semantic-graph.md).

## Конфиг (`config.yaml`, §17)

Секции: `server` (bind, `server_name` — default `localhost`, три порта, `mcp_bearer_env`), `db` (`driver`,
`sqlite{path,wal,pool}`, `postgres{url_env,pool}`, `mysql{url_env,pool}`),
`ai` (enabled, base_url, `api_key_env`, model, `request_timeout_s`, `json_mode`, queue, cache; см. [ai.md](ai.md)), `kv` (`backend: redb`, `path: data/kv.redb`), `vectorizer` (`backend: auto|sqlite-vec|pgvector|qdrant`, `embedding_model`, `request_timeout_s`, `batch_size`, `poll_interval_ms`, `qdrant_url?`, `qdrant_collection`; см. [kv-vectorizer.md](kv-vectorizer.md)), `graph` (`backend: sql`, `enabled`, `max_depth=4`, `max_width=50`, `max_nodes=500`, `max_edges=1000`; см. [semantic-graph.md](semantic-graph.md)), `modules`
(mcp/kv/vectorizer/semantic/graph/media; legacy `graph_backend` поле парсится для совместимости), `builtin_plugins`
(явный opt-in список compiled builtin plugins), `hooks`
(pre_commit_timeout_ms, default_on_error), `backfill` (cron, batch_pause_ms),
`logging` (file, level, rotate_mb, keep_files), `tailer` (enabled, poll_interval_ms,
claude_projects_dir, codex_sessions_dir, normalization budgets, max_line_bytes;
дефолт `enabled=false`, в корневом `config.yaml` явно `true` — см. [tailer.md](tailer.md)),
`plugins_dir`, `connectors_dir`, `connectors.jira` (`enabled: false`, `source_id: jira_main`,
`plugin: jira_connector`; задача 26), `files_dir` (local media CAS root, default `data/files`; see
[hs-shim.md](hs-shim.md)), `importers` (список локальных импортёров для
backfill-драйвера, default `[]`; `source_id`, `kind`, `path`, `chat?`,
`project?`, `batch_size?`; задача 22).

- **Секреты в файле не живут**: поля `*_env` хранят только *имена* переменных
  окружения; значения резолвятся lookup-closure (`config::env_lookup` в проде,
  фиктивная mapa в тестах — тесты процессное окружение не мутируют, кроме
  чтения заведомо отсутствующей переменной и `PATH`).
- **Отклонение от формулировки задачи 01 «config + env overlay»**: отдельный
  крейт `config` / общий env-overlay не подключён. Загрузка — `serde_yaml` в
  типизированные структуры, окружение участвует только как значения секретов
  через поля `*_env` и lookup (`resolve_secret`/`env_lookup`), без подмены
  произвольных ключей конфига переменными окружения. Причина: §17 задаёт
  секреты только как `*_env`, оверлей ключей на M0 не нужен; если понадобится
  в следующих задачах — отдельное решение с явным списком ключей.
- Имена URL-переменных зафиксированы (§17, аудит C1): **`PG_URL`**, **`MY_URL`**
  (дефолты `db.postgres.url_env` / `db.mysql.url_env`; дефолты раздельные —
  частично заданная секция `db.mysql` без `url_env` получает `MY_URL`, а не
  `PG_URL`, и наоборот). Прочие: `CHATSINK_MCP_TOKEN`
  (`server.mcp_bearer_env`), `CHATSINK_AI_KEY` (`ai.api_key_env`).
- Дефолты из примера §17: bind `127.0.0.1`, homeserver `server_name=localhost`,
  порты 8080/8085/8090,
  sqlite `data/chatsink.db` wal pool 3, pg/my pool 5, AI
  `http://127.0.0.1:8081/v1` модель `qwen4-35b-a3b`, `request_timeout_s=120`,
  `json_mode=auto` (workers 2, sqlite_workers 1, 30 rpm, 3 попытки,
  backoff 5/300 с, claim_timeout_s 300 (> request_timeout_s), poll_interval_ms 100,
  batch 50 сообщений/30 с; кеш 30 дней), модули:
  media=true, остальные false,
  hooks 100 мс / rollback, backfill cron `0 4 * * *` пауза 500 мс,
  лог `logs/app.log` info 50 МБ keep 7, `plugins`, `matrix_connectors`.
  Отсутствующие секции/поля подставляются дефолтами (частичный YAML валиден),
  неизвестные ключи игнорируются.
- **Валидация на старте** (`validate()`, без паник, ошибки `ConfigError`
  с человекочитаемыми сообщениями): `db.driver ∈ sqlite|postgres|mysql`
  (регистр важен; пустая строка и `"42"` отклоняются — serde_yaml коэрсит
  число в строку, дальше ловит эта проверка) → `InvalidDriver`;
  порты не нулевые (`ZeroPort`) и попарно различны (`DuplicatePort`);
  `server.bind` парсится как IP (IPv4 и IPv6; имя хоста — нет) → `InvalidBind`;
  `ai.base_url` — непустой `http://`/`https://` URL без пробелов, `ai.model`
  непустой, `ai.request_timeout_s > 0` → `InvalidAi` (невалидный `json_mode`
  отклоняет serde → `Parse`). Битый YAML/типы полей → `Parse`, отсутствующий
  файл → `Io` с путём.
  `logging.level` конфигом **не** валидируется — это проверяет `init_logging`
  (иначе уровень нельзя было бы проверить до установки подписчика).
- Резолв секретов: `db_url()` — SQLite всегда `Ok(None)`; postgres/mysql
  резолвят URL из переменной `url_env` (при отсутствии секции — фикс. имена
  `PG_URL`/`MY_URL`), отсутствие переменной → `MissingEnv` с именем;
  `ai_api_key()`/`mcp_bearer()` — `None`, если поле не задано или переменной нет.
  `AiClient::from_config` (задача 12) резолвит ключ через `ai.api_key_env`;
  отсутствие ключа даёт выключенный клиент с явным warn-логом, а не ошибку
  старта (см. [ai.md](ai.md)).

## Единый лог

- Один файл из конфига (по умолчанию `logs/app.log`), только файл: stderr-слоя
  нет, ANSI выключен. Уровень — `logging.level` (parse в `tracing::Level`;
  невалидный → `LogInitError::InvalidLevel`, т.е. отказ старта с кодом 1).
- **Ротация по размеру**: лимит `rotate_mb` МиБ (дефолт 50), проверка перед
  записью, выбрасывающей файл за лимит (файл не режется посреди строки,
  одно событие больше лимита пишется целиком в свежий файл); архивы
  `app.log.1 … app.log.<keep_files>` (дефолт 7), старые за keep удаляются,
  включая устаревшие номера выше текущего `keep_files` (например, после
  уменьшения настройки), `keep_files=0` — ротированное содержимое и все
  архивы удаляются, `rotate_mb=0` — ротации нет.
  Реализовано собственным `RotatingMakeWriter` (`core/src/logging.rs`):
  `tracing-appender` умеет только ротацию по времени, размера 50 МБ не даёт,
  поэтому крейт `tracing-appender` не подключён — отклонение от буквальной
  формулировки задачи 01 («tracing-subscriber/appender») в пользу требуемой
  семантики §9.3/FR-7; зависимости — `tracing` + `tracing-subscriber`
  (fmt/registry/env-filter).
- Атрибуция плагинов — поле события: `tracing::info!(plugin = %name, …)`
  рендерится как `plugin=<name>` (`grep "plugin=ai_summarizer" logs/app.log`).
  Ядро пишет `plugin=core` явно (старт/остановка в `cli::serve`).
- `init_logging` идемпотентна: повторный вызов проверяет флаг `INITIALIZED`
  до создания writer и возвращает `Ok(false)` без побочных эффектов (даже на
  недоступном пути второй конфигурации), сохраняя первую конфигурацию;
  уровень `logging.level` валидируется до этой проверки, поэтому невалидный
  уровень всегда даёт `LogInitError::InvalidLevel`. Если глобальный
  подписчик уже установлен извне, `try_init` возвращает `Ok(false)`.
  Родительские каталоги лога создаются автоматически; недоступный путь
  (напр. родитель — файл) → `LogInitError::Io`.

## CLI-каркас

`run_cli(args без argv[0]) -> i32` — тестируемая точка входа (код возврата,
не `process::exit`). Коды: **0** успех/справка/версия, **1** конфиг/лог/старт,
**2** ошибка парсинга или заглушка.

| Подкоманда | Поведение сейчас |
|---|---|
| `serve [--config <path>]` (дефолт `config.yaml`) | Читает YAML, bootstrap валидирует конфиг, ставит лог, подключает/мигрирует БД, сканирует `connectors_dir`, загружает enabled-плагины (подписки хуков + declarative MCP-tools в общем registry; declarative AI-hooks `ai_summarizer` регистрируются очередью при готовом AI), поднимает объединённый Matrix CS/HS-shim router на `bind:appservice_port`, backfill API router на `bind:api_port` (задача 21, bearer обязателен всегда — даже при `modules.mcp=false`/без feature `mcp`; тот же `server.mcp_bearer_env`, без env — ошибка старта, код 1) и (при `modules.mcp` + feature `mcp`) MCP HTTP router `router_with_registry` на `bind:mcp_port` с тем же bearer и plugin-tools из registry; загружает `driver.yaml` коннекторов, восстанавливает прерванные backfill-джобы, запускает worker и cron-gap-fill (если `backfill.cron` задан/валиден, иначе ошибка старта), CAS root берёт из `files_dir`; при сборке с `--features media` и `modules.media=true` регистрирует post-commit обработчик `attachment.stored`; при feature `jira` и `connectors.jira.enabled=true` (плагин enabled + креды env) запускает polling-loop Jira с graceful stop, без env пишет warn и не падает (задача 26); при `tailer.enabled=true` запускает polling-watcher JSONL (задача 19), а на `api_port` вместе с backfill API смонтированы `/sessions/{id}/checkpoint|compaction|post-compact-context` и `/hooks/session-start` (та же bearer-auth, см. [tailer.md](tailer.md)); обслуживает запросы до Ctrl-C и выполняет graceful shutdown всех серверов/задач. Startup-ошибки — stderr и код 1. |
| `mcp [--config <path>]` | Только при feature `mcp`: подключает/мигрирует БД, загружает enabled-плагины и их declarative MCP-tools, обслуживает read-only core tools + plugin-tools по stdio (rmcp); bearer не нужен; variant-C env `CHATSINK_SESSION_ID` + `CHATSINK_SESSION_TOKEN` (алиас `CHATSINK_SESSION_BINDING_TOKEN`) при задании валидируется на старте и на каждом вызове (невалидный/отозванный — код 1/ошибка tool), без env скоупа нет; выход по EOF с кодом 0. |
| `install-plugin <path> [--config <path>]` | Устанавливает каталог через SQL lifecycle loader задачи 09; ошибки операции — код 1. |
| `list-plugins [--config <path>]` | Выводит установленные плагины, версии, schema_version и enabled. |
| `enable-plugin <name> [--config <path>]` | Включает ранее установленный plugin и восстанавливает его subscriptions. |
| `disable-plugin <name> [--config <path>]` | Снимает subscriptions; таблицы данных остаются. |
| `uninstall-plugin <name> [--purge-data] [--config <path>]` | Проверяет uninstall.sql; без неё data сохраняются, если не передан purge flag. |
| `backfill` | Заглушка: `not implemented`, код 2; API/оркестратор задачи 21 доступны через `serve` на `api_port`, CLI-подкоманда не реализовывалась. |
| `import <kind> <path> [--source-id …] [--project …] [--chat …] [--config <path>]` | Импорт локального экспорта (`telegram-desktop`, `discord-chat-exporter`, `claude-jsonl`): инициализирует logging из `--config`, `tracing`-прогресс (`import progress`) и отчёт (`import completed`, `plugin=importers`) пишутся в `logging.file`, плюс печатается/добавляется сводка `kind/source_id/sources/chats/events/inserted/skipped/errors`; повторный запуск — no-op по детерминированным event_id; коды 0/1/2. Подробности — [importers.md](importers.md). |

`install-plugin <path> [--config <path>]` устанавливает каталог в выбранную БД;
`list-plugins`, `enable-plugin`, `disable-plugin`, `uninstall-plugin` также
работают через этот config. Ошибки plugin operation возвращают код 1.

Без аргументов clap печатает справку (в stderr) и процесс выходит с 0;
`--help`/`-h`, `--version`/`-V`, `help <подкоманда>` — код 0; неизвестная
подкоманда/флаг, `install-plugin` без пути — код 2.

## Bootstrap-шов

`bootstrap::bootstrap(&AppConfig) -> Result<BootstrapInfo, ConfigError>` —
чистая функция (без I/O, сокетов и пулов), фиксированный порядок аудита B8:
config → драйвер БД → модули по флагам → плагины/коннекторы → HTTP.
Сейчас реализованы в bootstrap шаги 1–2 и сериализация шага 3: `BootstrapInfo` несёт
`driver` (парсеный `DbDriver`), `compiled_modules` (см. feature flags),
`bind` (`IpAddr`), `server_name`, три порта, `plugins_dir`/`connectors_dir` (`PathBuf`),
клон `LoggingConfig`. Существующие тесты обеспечивают проброс значений
и отказ bootstrap при невалидном конфиге (driver/порты/bind).

Matrix CS sink (appservice) реализован отдельным axum `Router` и запускается
на `appservice_port`; API и MCP роутеры будут подключены отдельными задачами
в том же процессе и на соответствующих портах.

## Как запустить

```bash
cargo run -- --help                 # справка (serve, install/list/enable/disable/uninstall plugin, backfill, import)
cargo run -- serve                  # ./config.yaml, лог в logs/app.log, Ctrl-C — выход 0
cargo run -- serve --config <path>  # другой конфиг
cargo run -- backfill               # заглушка: not implemented, код 2
cargo test                          # unit (core) + интеграционные (tests/cli.rs)
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Проверено вручную: `--help` код 0; `serve` пишет стартовую строку
(`… starting plugin=core driver=sqlite bind=127.0.0.1 appservice_port=8080
api_port=8085 mcp_port=8090`), SIGINT → строка shutdown, код 0.

## Тесты

Актуальный полный прогон после задачи 28 и стенда задачи 07 (2026-12-19, `main`
+ подготовка 07, `--offline --locked`, `CARGO_TARGET_DIR=target`):

- `cargo test --offline --locked --quiet` (default `ai+mcp+jira`) — **470 passed, 5 ignored,
  0 failed**; `cargo test --offline --locked --quiet --features media` — **490 passed,
  5 ignored, 0 failed**; `cargo test --offline --locked --release --quiet` — **469 passed,
  5 ignored, 0 failed** (release-прогон выполнен после задачи 28; +1 тест задачи 07 в
  release не перезапускался).
- Задача 07 (стартовая часть): +1 тест
  `hs_shim.rs::bridge_startup_contract_whoami_media_config_and_avatar` (`whoami`,
  `media/config`, `avatar_url` PUT/GET, namespace/sender-правила) и реализация этих
  маршрутов в `matrix_cs.rs` под фактические вызовы mautrix-telegram v0.2612.0.
- Учтены новые тесты задачи 28 (с учётом ревью-исправлений): `core/tests/release_hardening.rs` —
  15 passed + 3 ignored perf-бенча (loopback bind/non-loopback bearer, URL secrets,
  registration 0600/0400/оба placeholder/mixed/missing hs_token/symlink, DDL-guard регрессии,
  backup/restore SQLite+CAS manifest v2 + tampered paths/symlink/CAS mismatch/atomic staged
  restore/clean target/repeated backup/0700-0600, tailer/importers/AI/Jira redaction, shipped
  config/driver validation); +1 тест `ai_queue::thousand_messages_survive_restart_without_task_loss`
  (1000 сообщений после рестарта); +1 unit `backup::tests` (manifest/path validation);
  +2 unit `importers::common::tests` (sanitize); +1 CLI
  `backup_and_restore_cli_roundtrip_sqlite_and_cas`; +20 media-тестов/юнитов при `--features media`
  (483 → 489 после +6 новых default-тестов; затем +1 тест 07 → 490). Ignored: 3 бенча `release_hardening` (synthetic
  batch ingest, SQLite scale 10k/100k, multi-project JOIN vs materialized) + 2 bench-теста
  `session_mcp`.
- `cargo fmt --all -- --check` и `cargo clippy --offline --locked --all-targets -- -D warnings`
  зелёные; `cargo check --offline --locked --no-default-features` зелёный. Полные
  PG/MySQL/Qdrant/Jira/LLM живые стенды не запускались (env-gated/mock), живой mautrix/TG —
  Known issue задачи 07.
- Исторические счётчики до задачи 28 (для контекста): после задачи 22 — 409 default / 429 media;
  после задачи 24 — 433 default / 453 media; после задачи 27 по контракту — 448 default /
  468 media (до + новых тестов 28).

## Покрытие тестами

Инструмент: офлайн-компонент rustup **`llvm-tools-preview`** (стабильный
rustc 1.100.1, LLVM 23.1.5); `cargo-llvm-cov` не устанавливался. Команды
(из корня репозитория, с `cargo`/`rustc` из devstack):

```bash
export PATH="$HOME/.local/share/devstack/cargo/bin:$HOME/.local/share/devstack/bin:$PATH"
SYSROOT=$(rustc --print sysroot)
LLVM_BIN="$SYSROOT/lib/rustlib/x86_64-unknown-linux-gnu/bin"

mkdir -p target/cov/prof
CARGO_TARGET_DIR="$PWD/target/cov" RUSTFLAGS="-C instrument-coverage" \
LLVM_PROFILE_FILE="$PWD/target/cov/prof/prof-%p-%m.profraw" \
  cargo test --workspace --all-targets --no-run --message-format=json > target/cov/build.json
CARGO_TARGET_DIR="$PWD/target/cov" RUSTFLAGS="-C instrument-coverage" \
LLVM_PROFILE_FILE="$PWD/target/cov/prof/prof-%p-%m.profraw" \
  cargo test --workspace --all-targets

"$LLVM_BIN/llvm-profdata" merge -sparse target/cov/prof/*.profraw -o target/cov/merged.profdata
# объекты: все executable из build.json (кроме unit-test обёртки корневого бинаря)
"$LLVM_BIN/llvm-cov" report "${ARGS[@]}" \
  --instr-profile=target/cov/merged.profdata \
  --include-filename-regex='(core/src/|src/main\.rs$)'
```

Фактический результат после задачи 04 (сырой `llvm-cov` по `core/src/*` +
`src/main.rs`; фильтр включает inline `#[cfg(test)]`-модули, поэтому это
ориентир, не только production-код): **91.93% строк (3831/4140), 92.78%
регионов (4653/4989), 94.60% функций (426/449)**. В `ingest.rs`: 91.67%
строк, 89.65% регионов, 94.12% функций. LLVM `Branches` =
0/n/a: стабильный rustc не эмитит LLVM branch coverage (ветвление видно в
регионах). Непокрытая доля в основном связана с env-gated PostgreSQL/MySQL
реализациями и OS/glue-ошибками; локально `SEMEMORY_TEST_PG_URL` и
`SEMEMORY_TEST_MYSQL_URL` не были заданы. SQLite-пути репозиториев и
FTS/fallback покрыты `core/tests/schema.rs`.

Известные ограничения покрытия:
- env-gated PostgreSQL/MySQL ветки `db.rs` и `repo.rs` требуют живых тестовых
  баз; CI job `test-db` запускает их на сервисах.
- `core/src/cli.rs:129-130` — отказ `tokio::runtime::Builder::build()`
  (нехватка ОС-ресурсов);
- `core/src/cli.rs:138-139,146` — ошибка регистрации/ожидания Ctrl-C
  (`tokio::signal::ctrl_c` Err) и неявная ветка `shutdown != 0`;
- `core/src/logging.rs:273` — ошибка `reopen` после успешной ротации
  (ENOSPC/EMFILE/EIO на ФС; успешная ротация и reopen покрыты).

`main`, `lib::run` (сбор argv), успешный путь `serve` (старт/логи/ожидание
Ctrl-C/shutdown) покрыты интеграционным smoke с реальным SIGINT; `process::exit`
в `main` — единственный непокрытый вызов внутри glue-обёртки, но строка
`main` покрыта (вызов исполняется в каждом запуске бинаря).

## Задача 28: релизный харденинг v1

Подробности, цифры и команды — [release-hardening.md](release-hardening.md), полный чек-лист
ТЗ §20 — [release-checklist.md](release-checklist.md). Кратко: loopback bind по умолчанию для
sink/API/MCP и валидация non-loopback (требуется `mcp_bearer_env`, warn в лог); секреты только
`*_env`, редактирование в Debug/ошибках/URL/логах (AI/Jira/vectorizer/backfill/MCP/importers/
tailer), config URL отклоняет userinfo/query/fragment без эха значения; registration.yaml
реальных коннекторов требует 0600 (`RegistryError::InsecurePermissions`, заглушка `REPLACE_ME_*`
освобождена); DDL-guard регрессии (чужой префикс/DROP/multi-statement/инъекции); SQL-аудит
исправил интерполяцию имени плагина (`knowledge.rs`) и LIMIT/OFFSET (`session_mcp.rs`), остальное
— bound-параметры/валидированные идентификаторы; release-замеры: idle RSS **16.82 МБ** (median
25 × ps, warm-up 2 с), пик на батче 2000 CS **23.05 МБ** (`VmHWM`/`ru_maxrss`, `/usr/bin/time`
нет), synthetic batch ingest 10k 7.9 с ≈1266 msg/s, scale 10k/100k ≈1.16k/1.05k msg/s, 100k БД
≈104 МБ; §21.4 JOIN vs materialized: страница 17.7 vs 18.9 мс (JOIN), COUNT 85.6 vs 15.7 мс,
материализация 135 мс → **оставляем JOIN**; §21.5 партиционирование PG **для v1 не требуется**
(решение отложено до live PG 10M+); бэкап/восстановление: CLI `backup`/`restore` SQLite
`VACUUM INTO` + integrity_check + manifest v2 (sha256 БД + per-file CAS path/size/sha256) +
CAS (`files_dir`, логи не входят), staging/атомарная публикация, чистый target (DB absent,
files_dir absent/empty), 0700/0600 permissions, path/symlink/containment checks, `out_dir`
absent/empty; скрипты `scripts/backup.sh`/`restore.sh` (+ `scripts/rss_smoke.sh`), PG/MySQL
команды документированы; восстановление проверено на чистом каталоге (библиотечный/CLI-тесты
с tampered manifest/CAS/atomic rollback/retry + ручной `serve`/MCP stdio smoke); `LICENSE`
Apache-2.0 и `THIRD-PARTY-LICENSES.md` (393 пакета, GPL/AGPL-only нет, mautrix AGPL — отдельные
процессы); README переписан (быстрый старт SQLite, конфиг/env, плагины, импорт, Telegram
ограничения, бэкап, ограничения v1), `matrix_connectors/telegram/driver.yaml` актуализирован
(честно `not pinned`, `mode: config_only`). Known issues: живой 07, живые PG/MySQL/Qdrant/Jira/
LLM, multi-project knowledge только первый проект, leases P2/cross-encoder/внешний граф/media
video/UI/federation/E2EE, реальные экспорты; детали — в чек-листе.

## Известные ограничения M0

- Резолв `db_url` в `serve` теперь выполняется при `db::init` (задача 02);
  `mcp_bearer` резолвится в `serve` для HTTP MCP (задача 15); AI-клиент
  (задача 12, [ai.md](ai.md)) резолвит ключ из `ai.api_key_env` в
  `serve`/`AiClient::from_config`, отсутствие ключа выключает AI с warning-логом
  и не роняет старт.
- Runtime/compile module validation and plugin lifecycle are implemented in
  task 09; Plugin API/mapper is implemented in task 10 ([plugin-api.md](plugin-api.md));
  персистентная AI-очередь/воркеры и `ai_enqueue` реализованы в задаче 13
  ([ai.md](ai.md)).

## Что НЕ реализовано (не выдавать за сделанное)

- **Схема, FTS, базовые репозитории и ingest** реализованы в задачах 03–04 —
  см. [schema.md](schema.md) и [ingest.md](ingest.md).
- **HTTP**: Matrix CS sink и HS-shim реализованы в задачах 05–06; MCP HTTP/stdio
  core tools v1 (11, включая `get_project_stats`) и declarative plugin-tools —
  задачи 15–16 ([mcp.md](mcp.md)); backfill API на `api_port` с bearer,
  оркестратор/драйверы/cron gap-fill — задача 21 ([backfill.md](backfill.md)),
  живой mautrix/Telegram стенд не проверялся (FR-2.5 ограничение в
  `matrix_connectors/telegram/driver.yaml`/README).
- **Плагины/коннекторы**: Hook Engine и plugin loader/lifecycle реализованы
  задачами 08–09 ([hooks.md](hooks.md), [plugins.md](plugins.md)); Plugin
  API/mapper — задача 10 ([plugin-api.md](plugin-api.md)); builtin-демо
  `demo_echo` — задача 11 (data-only каталог `plugins/demo_echo/` и
  Rust-хендлеры в `core/src/builtin_plugins.rs`; в задаче 16 добавлен
  declarative tool `demo_echo_get_seen`). AI preprocessor execution
  (declarative post-commit bindings -> AI-очередь) реализован задачами 13–14,
  включая плагин `ai_summarizer` ([ai.md](ai.md), [plugins.md](plugins.md)).
  `matrix_connectors/` не содержит bundled process code.
- **Модули ai/mcp/kv/vectorizer/semantic/graph**: `ai` — клиент и prompt
  pipeline задачи 12 и персистентная очередь/воркеры задачи 13
  ([ai.md](ai.md));
  `mcp` реализован в задаче 15 (feature `mcp`, rmcp), core tools 11 +
  declarative plugin-tools и проектные фильтры/статистика — в задаче 16,
  session/project MCP-tools (brief/recall/status/notes/checkpoints/summary) —
  задача 20 ([session-mcp.md](session-mcp.md)), `semantic_search`/`use_vectors`
  и SQL `graph` (`relations`/`GraphStore`) — задача 24 ([semantic-graph.md](semantic-graph.md));
  `media` реализован в задаче 25 при `--features media` и `modules.media=true`
  (см. [media.md](media.md)); `kv`/`vectorizer` — задача 23
  ([kv-vectorizer.md](kv-vectorizer.md)). Внешний граф (Ladybug/Neo4j) не
  подключён по решению спайка 24.
- **Backfill/import orchestration** — backfill API/оркестратор/драйверы/cron
  реализованы задачей 21 ([backfill.md](backfill.md)); Jira polling-коннектор
  (плагин `jira_connector` + builtin driver, feature `jira`) — задача 26
  ([jira.md](jira.md)); импортёры экспортов, CLI `import` и importer-драйвер
  backfill API — задача 22 ([importers.md](importers.md)); CLI `backfill`
  остаётся заглушкой, живые экспорты/стенд не проверялись.
- **tracing-appender** — не подключён сознательно (см. «Единый лог»).

## Задача 21: backfill и API

Подробности — в [backfill.md](backfill.md). Кратко: `core/src/backfill/`
(`api,store,driver,orchestrator,cron`) подключается в `serve` (API на
`bind:api_port`, bearer из `mcp_bearer_env` с trim-нормализацией и обязателен
всегда, worker + cron gap-fill, graceful shutdown активной джобы с возвратом в
`queued`/resume по курсору); `matrix_connectors/telegram/` добавлен в git
(negation в `.gitignore`, рантайм-`*.db*`/`*.sqlite*`/`*.log`/`*.session`/`bin/`
игнорируются) с placeholder-секретами и честным `mode: config_only`; watermark
X-S7 при NULL двигается только с `from_ts=0`, opaque курсор не затирается;
новых миграций/зависимостей нет (колонки 03 уже содержали чекпоинты/stats,
cron реализован минимальным парсером с горизонтом ~8 лет вместо
отсутствующего в offline-кэше `tokio-cron-scheduler`, DOM/DOW как в Vixie
cron). Проверено: `cargo test --offline --locked --test backfill_jobs`
(16/16), `--lib backfill::cron` (5/5), `--lib mcp_bearer_trims_whitespace`,
`--test mcp_core --test mcp_projects --test cli` (7/6/12), `cargo fmt --all --
--check`, `cargo clippy --offline --locked --all-targets -- -D warnings`,
`cargo check --offline --locked --no-default-features`. Полный workspace-прогон
и живые PG/MySQL/mautrix стенды не запускались.

## Задача 26: Jira-коннектор

Подробности — в [jira.md](jira.md). Кратко: `plugins/jira_connector/` — data-only declarative-плагин (`jira_connector_issues`/`jira_connector_comments`, mapper-схемы, tool `get_issue(issue_key, source_id?, limit?)`), `core/src/jira.rs` (feature `jira`, default) — builtin polling `ConnectorDriver`: Cloud v3 `/search/jql` (`nextPageToken`/`isLast`, fallback legacy `/search` на 404/410) Basic (`JIRA_EMAIL`+`JIRA_API_TOKEN`) / Server-DC v2 `/search` Bearer (`JIRA_PAT`), HTTPS через `reqwest/rustls-no-provider`+`rustls/ring`, env-креды не логируются, `sprint_field` custom field, JQL-пагинация, per-issue курсор `chats.backfill_cursor`, детерминированные `event_id` с hash для правок, `m.replace`/очистка описания, вложения issue в CAS (ошибка вложения не валит poll), auth только на точный origin/без редиректов/bounded stream, `project_bindings` через `project_chats` с перепривязкой, `get_messages(project_id)` смешивает TG+Jira, `run_polling`/`stop` согласованы. Проверено: `--test jira_connector` (15/15), `--lib jira::tests` (4/4), `--test mcp_projects --test mcp_plugin_tools --test backfill_jobs --test cli` (6/7/16/12), `--lib config::tests` (40/40), `--test plugins_lifecycle --test demo_plugin` (24/6), fmt/clippy/check `--no-default-features`/check `--features media`/check `--no-default-features --features jira`. Живой Jira/HTTPS-стенд не проверялся; webhook и вложения комментариев не входят; полный workspace/coverage не запускались.

## Задача 20: session MCP tools и recall

Подробности — в [session-mcp.md](session-mcp.md). Кратко:
`core/src/session_mcp.rs` (детерминированный brief, notes, checkpoints,
`session_status`/gaps, recall/ranking v1/RRF/diversity, strict budget packing,
timeline/expand, project_recall/project_brief, `summary_nodes` с AI-lifecycle),
MCP-регистрация 10 новых tools в `mcp/server.rs` (итого 22 core tool после
задачи 20; с `semantic_search` задачи 24 — 23, write tools с
`readOnlyHint=false`), `AppConfig.session_tools` + валидация и
корневой `config.yaml`; `session_protocol::{create_agent_checkpoint_with_context,
rebuild_session_state_with_context, router_with_context}` и tailer fallback
compaction пересобирают brief/summary_nodes с реальным конфигом и
`SummaryAiContext`; при `ai.enabled`+ключе задача `ai_summarizer/summarize`
(mode batch/prepared_batch) сохраняет `summary_nodes` (`model`/`prompt_hash`/
`from/to`), при disabled/ошибке — детерминированный `model=NULL`; конфиг
`session_tools` проброшен в stdio/HTTP. Проверено после merge main `e92ca57`
(задача 23): `--test session_mcp` (21 passed + 2 ignored-бенча, включая 3
AI-lifecycle теста), ignored latency bench p95 ≈ 32.9 ms на 3000 сообщениях
(debug/SQLite, без vector rerank), 10k сообщений RSS delta ≈ 3.5 MB;
`--test sessions_registry --test jsonl_tailer --test mcp_core --test
mcp_projects --test mcp_plugin_tools --test ai_queue --test cli --test schema`
(9/10/7/6/7/28/12/3), `--lib` (181), `--test modules_kv_vector --features
kv,vectorizer` (13) — зелёные; fmt/clippy/`--no-default-features`/
`--no-default-features --features media`/`--features kv,vectorizer`
проверены. Живые PG/MySQL не запускались; leases P2 не реализованы (честно
в [session-mcp.md](session-mcp.md)).

## Сборка Cargo и обслуживание диска

- `Cargo.toml`: `[profile.dev]`/`[profile.test]` — `debug = 0`, `incremental = false`; `.cargo/config.toml`: `jobs = 2`. Цель — меньше писать в `target/` и `ext4.vhdx` на WSL.
- Зависимости уже в локальном кэше Cargo; при неизменном `Cargo.lock` допустимы `cargo test --offline --locked` и точечные `--test <target>`.
- Регламент очистки `target/` и `tmp/` для агентов — в [AGENTS.md](../../AGENTS.md): проверять `du -sh target tmp`, удалять старые `*-target`/worktree после задачи, полные прогоны — только финально.

## Задачи 15–16: точечные проверки MCP

После доработок ревью задачи 16 (ветка `feat/16-projects-mcp`) на SQLite
пройдены `cargo test --offline --locked --test mcp_projects --test
mcp_plugin_tools` (13 тестов), `--test mcp_core --test plugins_lifecycle --test
demo_plugin` (37 тестов), `--test cli` (12, включая stdio `tools/list` = 11
core tools на момент задачи 16; сейчас 12 с `session_whoami`), `cargo fmt --all -- --check`, `cargo clippy --offline --locked
--all-targets -- -D warnings`, `cargo check --offline --locked
--no-default-features`. Полный workspace-прогон/coverage в рамках задачи 16
не пересчитывался; живые PG/MySQL ветки новых запросов требуют env-gated
стендов; media-прогон пары тестов после доработок ревью не повторялся.

## Задача 18: сессионный слой и MCP bindings

Подробности — в [sessions.md](sessions.md). Кратко: common-миграция `0005_common_session_memory.sql` (9 таблиц сессионного слоя + `messages.token_count/salience/normalized_body`); `core/src/sessions.rs` — идемпотентный транзакционный `SessionRegistry::register` (чат `session`, synthetic source `sessions:<harness>`, project/parent/agent_kind, project-binding через pre-commit `project.assigned`/сохранение чужих ролей), bindings с CSPRNG-токеном и только `sha256` в БД (`getrandom = "0.4"` добавлен прямой зависимостью, Cargo.lock +1 строка; `CreatedBinding` Debug redacted), `revoked_at`/`last_seen_at`/`client_name`/`mcp_session_id`, transport-ограниченная аутентификация и уникальность активной matrix-пары, резолв B (`/mcp/s/{token}` + bearer binding token на `/mcp`, middleware проверяет каждый запрос), C (`CHATSINK_SESSION_ID`+`CHATSINK_SESSION_TOKEN`, fail-closed), A (`resolve_matrix(room_id, thread_root)`); `session_whoami` как 12-й read-only core tool. Проверено после merge main (задачи 13/14): `cargo test --offline --locked --test sessions_registry --test schema --test mcp_core --test cli`, релевантные `--test ai_queue --test ai_summarizer --test plugin_mapper --test plugins_lifecycle --test demo_plugin --test mcp_plugin_tools --test mcp_projects --test backfill_jobs`, полные `cargo test --offline --locked --quiet` (359) и `--features media` (379), `cargo fmt --all -- --check`, `cargo clippy --offline --locked --all-targets -- -D warnings`, `cargo check --offline --locked --no-default-features`; живые PG/MySQL локально не запускались (env-gated skip).


## Задача 22 (ревью-исправления): импортёры и CLI `import`

Подробности — в [importers.md](importers.md). Кратко: `core/src/importers/`
(common/telegram/discord/claude/driver); source-scoped PK чатов/участников
(`import_chat_id`/`import_participant_id`) исключают коллизии между
источниками; path safety медиа (absolute/`..`/`file://`/symlink-out
отклоняются canonical-проверкой); Telegram participants чата и mentions из
inline `text`+`edited_unixtime`/локальный ISO; Claude явный битый `.jsonl` и
пустой каталог фатальны (ошибки строк в bulk-каталоге non-fatal);
`run_import` инициализирует logging из `--config`, progress/report идут в
`logging.file`; драйвер прокидывает `tailer.max_line_bytes`. Проверено:
`cargo fmt --all -- --check`, `--test importers` (15/15), `backfill_jobs` (16),
`jsonl_tailer` (10), `ingest` (4), `schema` (3), `sessions_registry` (9),
`--lib cli::tests` (18), root `--test cli` (12), `cargo clippy --offline
--locked --all-targets -- -D warnings`, `cargo check --offline --locked
--no-default-features`, `--features media`, полные default (409) и
`--features media` (429). Живые экспорты и PG/MySQL-ветки импортёров не
проверялись.
