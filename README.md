# se-memory (ChatSink)

Пакет/репозиторий: `se-memory`; отображаемое имя продукта — **ChatSink** (решение задачи 01, переименование — только отдельным решением).

Локальный агрегатор истории сообщений (Matrix-sink, плагины, MCP) на Rust. Один бинарник, SQLite-режим не требует внешних процессов; PostgreSQL/MySQL выбираются конфигом без пересборки. Лицензия ядра — Apache-2.0 ([`LICENSE`](LICENSE)), граница с AGPL-коннекторами mautrix — процессная ([`THIRD-PARTY-LICENSES.md`](THIRD-PARTY-LICENSES.md)).

## Быстрый старт (SQLite, один процесс)

```bash
# из корня репозитория; build-профиль dev/test — без DWARF (см. Cargo.toml)
CHATSINK_MCP_TOKEN=dev-token cargo run --release -- serve
# либо быстрее собрать: cargo run -- serve
```

`serve` читает `./config.yaml`, создаёт/мигрирует `data/chatsink.db`, пишет лог в `logs/app.log` и поднимает на `server.bind` (по умолчанию `127.0.0.1`) три HTTP-сервера:

| Порт по умолчанию | Что | Защита |
|---|---|---|
| `8080` (`appservice_port`) | Matrix Client-Server API sink + минимальный HS-shim | appservice `as_token` из `registration.yaml` коннектора |
| `8085` (`api_port`) | Backfill API (`/api/v1/backfill`) + session-протокол (`/sessions/...`, `/hooks/session-start`) | `Authorization: Bearer $CHATSINK_MCP_TOKEN` (обязателен всегда) |
| `8090` (`mcp_port`) | MCP Streamable HTTP (`/mcp`, `/mcp/s/{token}`) | тот же bearer или per-session binding token |

Остановка — `Ctrl-C` (graceful: активная backfill-джоба возвращается в `queued` с курсором, AI-воркеры и tailer останавливаются). Без `CHATSINK_MCP_TOKEN` (или имени env в `server.mcp_bearer_env`) `serve` отказывается стартовать с кодом 1, даже если MCP выключен. Наружу (`0.0.0.0`/`::`) — только явным `server.bind` и за firewall: bearer всё равно обязателен, а sink использует `as_token`.

MCP по stdio для локального агента (bearer не нужен, скоуп сессии — через `CHATSINK_SESSION_ID`/`CHATSINK_SESSION_TOKEN`, если задан):

```bash
cargo run --quiet -- mcp --config config.yaml
```

## Минимальный конфиг и секреты

Корневой [`config.yaml`](config.yaml) — рабочий пример со всеми секциями (SQLite, AI, kv/vectorizer, graph, modules, hooks, backfill, logging, tailer, importers, connectors.jira, session_tools). Минимум для SQLite-запуска:

```yaml
server:
  bind: 127.0.0.1                 # loopback по умолчанию; 0.0.0.0/:: — только явно
  server_name: localhost
  appservice_port: 8080
  api_port: 8085
  mcp_port: 8090
  mcp_bearer_env: CHATSINK_MCP_TOKEN   # только ИМЯ env-переменной, не значение
db:
  driver: sqlite                  # sqlite | postgres | mysql (все три драйвера в бинаре)
  sqlite: {path: data/chatsink.db, wal: true, pool: 3}
ai:
  enabled: false                  # AI опционален; при true нужен CHATSINK_AI_KEY (иначе warn и AI выключен)
logging:
  file: logs/app.log
  level: info
  rotate_mb: 50
  keep_files: 7
plugins_dir: plugins
connectors_dir: matrix_connectors
files_dir: data/files             # локальный CAS (SHA-256)
modules: {mcp: true, media: true} # media-хук компилируется только с --features media
```

Секреты в `config.yaml` не хранятся: поля `*_env` содержат только имена переменных окружения, значения резолвятся из env. Используются:

- `CHATSINK_MCP_TOKEN` (`server.mcp_bearer_env`) — bearer для API/MCP; обязателен для `serve`.
- `CHATSINK_AI_KEY` (`ai.api_key_env`) — необязателен; без него AI-клиент выключен (warn в лог, старт не падает).
- `PG_URL` / `MY_URL` (`db.postgres.url_env` / `db.mysql.url_env`) — только при `db.driver: postgres|mysql`.
- `JIRA_EMAIL` + `JIRA_API_TOKEN` (Cloud) или `JIRA_PAT` (Server/DC) — только при `connectors.jira.enabled: true`; имена задаются в `plugins/jira_connector/config.yaml`, значения — в env.
- `CHATSINK_SESSION_ID` + `CHATSINK_SESSION_TOKEN` (алиас `CHATSINK_SESSION_BINDING_TOKEN`) — опциональный скоуп для stdio `mcp`.

Маскирование: ключи/токены не попадают в `Debug`, URL-ошибки, HTTP-excerpts и логи (`[REDACTED]`/`<redacted>`); см. тесты `.doc/state/release-hardening.md`.

## Плагины, импорт и сессии

```bash
# Plugins (data-only declarative/builtin; DDL проверяется AST prefix-guard)
cargo run --quiet -- install-plugin plugins/demo_echo      # builtin opt-in: builtin_plugins: [demo_echo]
cargo run --quiet -- install-plugin plugins/ai_summarizer  # нужен feature ai + AI endpoint/key
cargo run --quiet -- install-plugin plugins/jira_connector # + connectors.jira.enabled: true и env-креды
cargo run --quiet -- install-plugin plugins/knowledge_extractor # feature ai (+ опционально graph)
cargo run --quiet -- list-plugins
cargo run --quiet -- enable-plugin <name> | disable-plugin <name> | uninstall-plugin <name> [--purge-data]

# Импорт локальных экспортов (идемпотентно, provenance=import)
cargo run --quiet -- import telegram-desktop fixtures/tg-export/ --source-id telegram_main
cargo run --quiet -- import discord-chat-exporter fixtures/discord-export.json --source-id discord_main
cargo run --quiet -- import claude-jsonl fixtures/claude-projects/ --source-id claude_main

# JSONL-tailer сессий включается в config.yaml (tailer.enabled: true, каталоги ~/.claude/projects, ~/.codex/sessions)
```

MCP core tools — 23 read-only инструмента (проекты/чаты/сообщения/контекст/статистика/coverage, session brief/recall/timeline/expand/note/checkpoint/resume/status, project recall/brief, `semantic_search`) и declarative plugin-tools (`get_issue`, `get_facts`, `graph_neighbors`, `demo_echo_get_seen`). Подробности — [`.doc/state/mcp.md`](.doc/state/mcp.md), [`.doc/state/session-mcp.md`](.doc/state/session-mcp.md).

## Telegram/mautrix коннектор

`matrix_connectors/telegram/` — заглушка коннектора (`manifest.yaml`, `config.yaml`, `registration.yaml`, `driver.yaml`, README). Живой стенд mautrix-telegram/Telegram в этом окружении **не поднимался** (задача 07 — блокер стенда):

- `driver.yaml`: `mode: config_only`, честное ограничение FR-2.5 (mautrix-backfill включается в конфиге моста **до первого логина**, иначе историю не добрать; произвольный период — через importer task 22), версия моста не запинена намеренно — запомнить Go bridgev2 или legacy Python на стенде 07 после лога CS-вызовов.
- `registration.yaml`: отслеживаемая заглушка с `REPLACE_ME_*` токенами **обоих** (`as_token` и `hs_token`) — только тогда она освобождена от проверки прав. На реальном стенде заменить токены и сделать `chmod 600 matrix_connectors/telegram/registration.yaml` (принимается `0600` или строже, без group/other bits); `serve` отклоняет реальные registration-файлы с правами шире (`RegistryError::InsecurePermissions`), symlink-файлы (`RegistryError::UnsafeRegistration`), а metadata проверяется по тому же открытому fd (lstat/fstat).
- E2EE в HS-shim нет: мост должен работать с `encryption.allow: false` (plaintext).

## Бэкап и восстановление

Встроенная CLI-команда (SQLite):

```bash
# бэкап БД (VACUUM INTO + integrity_check + sha256) и CAS (files_dir) в каталог
cargo run --release -- backup --config config.yaml --out backups/2026-12-18
# или скрипт (ищет target/release или target/debug, либо SE_MEMORY_BIN):
scripts/backup.sh config.yaml backups/2026-12-18

# восстановление в ЧИСТЫЙ каталог/конфиг (существующую БД не перезаписывает):
# задайте в новом config путь db.sqlite.path/files_dir и запустите
cargo run --release -- restore --config config.restore.yaml --from backups/2026-12-18
scripts/restore.sh config.restore.yaml backups/2026-12-18
```

- Бэкап содержит `db.sqlite`, `files/` (CAS) и `manifest.json` формата **v2**: sha256 БД и полный список CAS-файлов (`path`, `size_bytes`, `sha256`) + `cas_bytes`. Бэкап собирается в staging-каталоге рядом и публикуется атомарно; `out_dir` должен отсутствовать или быть пустым (непустой отклоняется, старые CAS-файлы не смешиваются с новым манифестом). Каталоги бэкапа — `0700`, файлы — `0600`. **Логи не бэкапятся как данные**; секреты в скрипты/манифест не пишутся.
- Восстановление требует чистый target: `target_db` не должен существовать, `files_dir` — отсутствовать или быть пустым. До публикации проверяются `manifest.json` (фиксированные имена `db.sqlite`/`files`, безопасные относительные пути без `..`/absolute/symlink, sha256/size каждого CAS-файла, отсутствие лишних/недостающих файлов, sha256 и `PRAGMA integrity_check` БД); БД и CAS предварительно stage-ятся и проверяются, затем публикуются атомарно (CAS → БД no-clobber, при ошибке второго шага первый откатывается). После восстановления работают `serve`/`mcp` на тех же данных (проверено roundtrip/CLI-тестами и smoke-serve на восстановленной БД).
- PostgreSQL/MySQL живьём не проверялись; команды для них документированы в `scripts/backup.sh`/`scripts/restore.sh` и [`.doc/state/release-hardening.md`](.doc/state/release-hardening.md): `pg_dump --format=custom` / `pg_restore`, `mysqldump --single-transaction` / `mysql`, CAS — `rsync -a --delete <files_dir>/ <out>/files/` или `rclone` (без `logs/`).

## Опциональные модули и перф

- Feature flags: `ai`, `mcp`, `jira` (default) + `kv`, `vectorizer`/`vectorizer-*`, `semantic`, `graph`, `media` (опциональные; выключенный модуль не тянет зависимости в бинарь — см. `cargo tree`). SQL-драйверы всегда скомпилированы все три, выбор — `db.driver`.
- Perf/RAM v1 (методика и цифры — [`.doc/state/release-hardening.md`](.doc/state/release-hardening.md), [`.doc/state/release-checklist.md`](.doc/state/release-checklist.md)): idle SQLite `serve` укладывается в NFR-1 10–30 МБ RSS (фактический замер релизного профиля и пик под батчем указаны в state); синтетический бенч ingest/масштаба 10k/100k, сравнение multi-project JOIN vs материализованный `message_projects`, вывод по PG-партиционированию (§21.5) — там же.
- Воспроизвести бенчи: `cargo test --release --offline --locked --test release_hardening -- --ignored --nocapture`; RSS idle/пик на реальном CS HTTP: `scripts/rss_smoke.sh` (release-бинарь).

## Ограничения v1 (честно)

- **Нет federation / E2EE / UI**: это локальный sink/shim и MCP-сервер; Matrix federation и шифрование не реализованы, UI отсутствует.
- **Живой mautrix-telegram/Telegram не проверялся** (задача 07 — нужен стенд с Telegram-аккаунтом); backfill через mautrix — только до первого логина (FR-2.5), для старых комнат — importer `telegram-desktop`.
- **Multi-project knowledge**: задача `knowledge_extractor` несёт один `project_id`; для чата, привязанного к нескольким проектам, обрабатывается только первый (fan-out по проектам не реализован). Фильтрация ленты/статистики по проектам при этом работает через `project_chats` (JOIN, см. §21.4).
- **PostgreSQL/MySQL**: драйверы и миграции скомпилированы и покрыты env-gated CI-тестами, но локально живых стендов PG/MySQL не было; партиционирование PG не включено (см. вывод в state).
- **Векторный поиск**: `sqlite-vec` проверен локально; pgvector/Qdrant не проверялись живьём (Qdrant — отдельная тяжёлая sub-feature `vectorizer-qdrant`, компилируется, live-стенда нет). Cross-encoder rerank не реализован.
- **Jira/LLM**: Jira-коннектор проверен на локальном HTTP-моке (Cloud/Server-DC, rustls+ring собирается), живые Jira/HTTPS и LLM-endpoint'ы не проверялись; webhook и вложения комментариев не входят.
- **Граф**: SQL `relations` — источник истины; Ladybug/Kùzu/Neo4j не подключены (решение спайка задачи 24). `graph` feature опционален.
- **Media**: WebP-превью, EXIF, WAV duration и сигнатуры аудио/видео без ffmpeg; длительность видео/не-WAV аудио и транскрипция не реализованы.
- **Session memory**: leases (P2) не реализованы; AI-путь `summary_nodes` реализован, но без live-модели проверялся на mock.
- **CLI `backfill`** — заглушка (`not implemented`, код 2); API/оркестратор доступны через `serve` на `api_port`.
- **Бэкап CLI** — только SQLite+CAS; PG/MySQL — документированные `pg_dump`/`mysqldump` + `rsync`/`rclone`.
- **HTTP/TLS**: API/MCP/sink по умолчанию loopback и plain HTTP; TLS-терминация — снаружи (reverse proxy) при явном bind; Jira использует rustls+ring, AI endpoint — локальный HTTP.
- **Живые экспорты** Telegram Desktop/DiscordChatExporter/Claude JSONL проверены на фикстурах, не на реальных архивах.

## Документация

- Состояние кода: [`.doc/state/README.md`](.doc/state/README.md) (домены foundation/storage/schema/plugins/media/backfill/jira/importers/semantic-graph/knowledge-extractor/session-mcp/tailer/ai/mcp/hooks/sessions/storage и др.).
- Харденинг и замеры: [`.doc/state/release-hardening.md`](.doc/state/release-hardening.md); чек-лист приёмки M1–M7: [`.doc/state/release-checklist.md`](.doc/state/release-checklist.md).
- План и отчёты по задачам: [`.doc/plan/se-memory/plan.md`](.doc/plan/se-memory/plan.md), задачи в `.doc/plan/se-memory/tasks/`.
- Лицензии и граница AGPL: [`LICENSE`](LICENSE), [`THIRD-PARTY-LICENSES.md`](THIRD-PARTY-LICENSES.md).
