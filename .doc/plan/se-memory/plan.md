# План реализации проекта se-memory (ChatSink)

**Дата:** 2026-12-16
**Статус:** план по итогам изучения `.doc` проекта; задачи декомпозированы в `tasks/`, порядок и зависимости зафиксированы ниже.

## Источники и как они разрешены

| Источник | Что взято |
|---|---|
| `.doc/цели-проекта-агрегатор-мессенджеров.md` | Цель проекта, research ландшафта, стратегическое решение **вариант C** (свой тонкий sink, без форка Palpo), требования мульти-SQL и RAM-бюджета, ранний черновик схемы БД, идеи плагинов/хуков/Matrix-коннекторов |
| `.doc/Эскиз тз.txt` (ТЗ v1.0, ChatSink) | **Основной авторитет:** FR-1…FR-7, NFR-1…NFR-8, схема БД §7, ingest §8, hook engine §9, plugin engine §10, AI §11, коннекторы/backfill §12, модули §14, MCP §15, структура проекта §16, конфиг §17, библиотеки §18, roadmap M1–M7 и критерии приёмки §20, открытые вопросы §21 |
| `.doc/Бесконечные сессии.txt` | Дельта поверх ТЗ: этап **M4.5 «Session Memory»** между MCP (M4) и backfill (M5) — сессионный слой БД, привязка сессии вне MCP (токен/room, не аргумент модели), JSONL-tailer вместо replay, протокол вокруг сжатия (PreCompact/SessionStart), session-MCP-tools, проверка источников перед кодом |
| `.doc/Бесконечная память сесии.txt` | Расширенная детализация M4.5 (§§3–9): MemGPT-brief и pinned notes с provenance/supersede, LangGraph checkpoints состояния (`session_checkpoints`, `state_json`), точная схема recall-ответа и бюджетная упаковка, tool-noise политика, summary_nodes, project_brief, leases (P2), измеримые критерии приёмки §9. Включена в задачи 17–20 ревизией 2026-12-16 |

### Разрешённые противоречия и принятые решения при планировании

1. **Имя проекта.** В ТЗ рабочее имя — `chatsink` («заменяемо»), каталог и Cargo-пакет уже созданы как `se-memory`. Решение плана: репозиторий/пакет остаётся `se-memory`, отображаемое имя продукта — ChatSink; финальное переименование (если понадобится) — отдельным решением в задаче 01, не блокирует разработку.
2. **Схема БД.** В файле целей лежит ранняя схема (`avatar_path`, `transactions`, `source` в events), в ТЗ §7 — более поздняя и полная (`projects` + many-to-many привязки, `avatar_sha256`, `provenance`, денормализованный `messages.project_id`, служебные `core_*`). Решение: авторитетна схема ТЗ §7, ранняя — только исторический референс.
3. **Язык и стек.** Открытые вопросы файла целей («Rust или Go», «с какого мессенджера начать») в ТЗ уже решены: **Rust + sqlx + axum + rmcp**, первый мост — mautrix-telegram. В план повторно не выносятся.
4. **Session Memory не входит в M1–M7 ТЗ.** По «Бесконечным сессиям» вставляется как **M4.5** между M4 и M5; её JSONL-парсер переиспользуется bulk-импортёром в M5 (не пишется дважды).
5. **Эмбеддинги/LLM** — только через единый OpenAI-compatible endpoint из конфига (как в ТЗ §18), без ML-фреймворков в бинарнике; конкретные имена моделей в примерах конфига ТЗ — плейсхолдеры, фактические значения берутся из env/конфига узла.
6. **Ladybug** — не «берём», а валидируем на M6 (задача 24): до валидации GraphStore реализован поверх SQL, схема графа от этого не зависит.
7. **Направление Matrix-интеграции (внешняя ревизия, пункт B1; сверено со спецификацией Matrix Appservice API):** вариант α — sink = mini-homeserver. Основной приём — **CS API от мостов** (`as_token` + `?user_id=` identity assertion: `/rooms/{id}/send`, `/state`, register, media upload, §8.2 ТЗ); endpoint `PUT /_matrix/app/v1/transactions/{txnId}` на приём **не реализуется** — по спецификации его шлёт homeserver appservice-у, не наоборот (ТЗ §8.1/FR-1.1 в этой части фактически неверны, задачи 05/06 переписаны). Токены: входящие от моста — `as_token`, исходящие sink→мост (если понадобятся) — `hs_token`. Все мосты — только с `encryption: false` (B4).
8. **M0-отклонения (зафиксировано при аудите задачи 01):** env-overlay для конфига не вводится — секреты резолвятся только через `*_env`-lookup; вместо `tracing-appender` используется собственный писатель с ротацией по размеру (`RotatingMakeWriter`), т.к. appender умеет только временную ротацию.


## Целевая архитектура (кратко)

```
mautrix-мосты / agent-bridges ──CS API (as_token+user_id): send/state/register/media──► SINK (axum)
importers (JSONL/экспорты)    ──ingest(provenance)────────────────────────►   │
                                                                              ▼
                                          ingest() → events (raw JSON) + messages (проекция)
                                                     + files CAS (SHA-256, дедуп)
                                                                              │
                                          hooks pre_commit (DB, rollback/continue)
                                          hooks post_commit → AI-очередь → плагины
                                                                              ▼
                                          MCP read-only (rmcp, stdio+HTTP) → ИИ-агенты
```

Ключевые принципы ТЗ: мульти-SQL через конфиг (SQLite default / PostgreSQL / MySQL, sqlx), 10–30 МБ RSS ядра, полные тексты в `messages.text_body`, одна функция `ingest()` для live/backfill/import, плагины не пишут SQL (только `schemas/*.yaml` через ядро), всё опциональное — за feature flags.

## Этапы и задачи

Задачи лежат в `tasks/NN-<slug>.md`, номер = порядок в общем потоке. Зависимости — жёсткие для начала работ; пометка «параллельно» означает, что задачу можно вести одновременно с соседними после выполнения её зависимостей.

### M0. Фундамент

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 01 | Решения по старту и скелет репозитория: имя пакета, Cargo workspace + feature flags, `config.yaml` (§17 ТЗ), единый лог, CLI-каркас, `.gitignore` | [tasks/01-decisions-and-repo-skeleton.md](tasks/01-decisions-and-repo-skeleton.md) | — |

### M1. Sink + ядро БД

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 02 | Драйверы sqlx (SQLite/PostgreSQL/MySQL), `SqlDriver`/`Dialect`, пулы, раннер миграций (common + per-backend) | [tasks/02-sqlx-drivers-migrations.md](tasks/02-sqlx-drivers-migrations.md) | 01 |
| 03 | Схема ядра по ТЗ §7: доменные и `core_*` таблицы, индексы, ULID, репозитории, FTS-миграции | [tasks/03-core-schema-repositories.md](tasks/03-core-schema-repositories.md) | 02 |
| 04 | Ingest-пайплайн: `NormalizedEvent`, `ingest()` для live/backfill/import, проекция в messages, правки/удаления, дедуп транзакций, CAS-заглушка медиа | [tasks/04-ingest-pipeline.md](tasks/04-ingest-pipeline.md) | 03 |
| 05 | CS-приём от мостов: identity assertion (`as_token`+`user_id`), маппинг токен→source (`core_appservices`), `/rooms/{id}/send` и `/state` → `ingest()`, идемпотентность send-txnId. Входящий `/transactions` НЕ реализуется (направление HS→AS) | [tasks/05-matrix-cs-ingest.md](tasks/05-matrix-cs-ingest.md) | 04 |
| 06 | HS-shim: фаза A — спайк по логам реального моста (контракт CS-вызовов, гейт: мост стартует и доставляет ≥1 событие), фаза B — полный shim + media upload→CAS с картой mxc↔sha (очередь скачивания медиа не нужна) | [tasks/06-hs-shim-and-media-cas.md](tasks/06-hs-shim-and-media-cas.md) | 05 |
| 07 | Smoke с mautrix-telegram: live-сообщение end-to-end, лог CS-вызовов → догрузка shim, замер RAM, повтор транзакции без дублей | [tasks/07-mautrix-telegram-live-smoke.md](tasks/07-mautrix-telegram-live-smoke.md) | 05, 06 |

**Критерий M1:** TG-сообщение → `events`+`messages` < 50 мс; повтор send-txnId/транзакции без дублей и без «ядовитого» ретрая (в т.ч. новый txnId при том же event_id, S1); RAM ≤ 30 МБ (SQLite idle); переключение sqlite↔pg↔mysql только конфигом (все три драйвера в бинаре всегда, B3); CI-матрица ×3 СУБД: миграции + ingest-тесты (M9); гейт спайка фазы A задачи 06 пройден до фазы B (B5).

### M2. Plugin engine

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 08 | Hook engine: pre/post_commit, `on_error` rollback/continue, таймаут 100 мс, `core_hook_failures`, лог с полем плагина | [tasks/08-hook-engine.md](tasks/08-hook-engine.md) | 04 |
| 09 | Plugin loader и жизненный цикл: `manifest.yaml`, semver `core_version`, install/upgrade/disable/uninstall, prefix-guard миграций, валидация конфигов | [tasks/09-plugin-loader-lifecycle.md](tasks/09-plugin-loader-lifecycle.md) | 02, 08 |
| 10 | Plugin API и declarative mapper: `insert_mapped`, `schemas/*.yaml` (JSON Schema + jsonpath + трансформы), идентификаторы только из контекста задачи | [tasks/10-plugin-api-mapper.md](tasks/10-plugin-api-mapper.md) | 09 |
| 11 | Демо-плагин: установка/удаление миграциями, pre-commit обработчик, откат батча при ошибке виден в логе | [tasks/11-demo-plugin.md](tasks/11-demo-plugin.md) | 08, 09, 10 |

**Критерий M2:** демо-плагин ставится/удаляется своими миграциями; ошибка pre-commit откатывает батч и находится `grep plugin=` в `logs/app.log`.

### M3. AI-подсистема

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 12 | AI-клиент: конфиг OpenAI-compatible endpoint, override модели per-plugin, `json_mode`, срез ```json-фенсов, таймауты | [tasks/12-ai-config-client.md](tasks/12-ai-config-client.md) | 01, 10 |
| 13 | Персистентная AI-очередь: `core_ai_tasks`/`core_ai_cache`, дедуп по `prompt_hash`, воркеры, governor rate-limit, retry/backoff, батчинг per_message/batch/cron, восстановление после рестарта | [tasks/13-ai-queue-worker.md](tasks/13-ai-queue-worker.md) | 10, 12 |
| 14 | `ai_summarizer` end-to-end: `prompt.md` + hook-привязка + схема, суммаризация батча в свою таблицу через mapper, невалидный JSON → retry → failed | [tasks/14-ai-summarizer-e2e.md](tasks/14-ai-summarizer-e2e.md) | 11, 13 |

**Критерий M3:** задачи не теряются после рестарта; битый JSON модели не попадает в БД; chat_id/project_id берутся из контекста задачи, не из ответа модели.

### M4. MCP + проекты

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 15 | MCP-сервер (rmcp): stdio + Streamable HTTP на loopback с bearer, read-only core tools, лимиты/курсоры/проекции полей, `search_messages` через per-backend FTS | [tasks/15-mcp-core-tools.md](tasks/15-mcp-core-tools.md) | 03, 04 |
| 16 | Проекты и статистика: фильтр `project_id` (fast-path + JOIN при multi-project), `get_project_stats`, реестр декларативных plugin MCP-tools | [tasks/16-projects-stats-plugin-tools.md](tasks/16-projects-stats-plugin-tools.md) | 09, 15 |

**Критерий M4:** агент получает контекст проекта в бюджете токенов; `get_context` окно корректно; курсоры `(ts,event_id)` стабильны.

### M4.5. Session Memory («бесконечные сессии»)

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 17 | Верификация источников перед кодом: Hermes/OpenClaw «сессия = Matrix-комната»?; имена hook-событий Claude Code и кап MCP-output; формат JSONL (sidechains, compaction-маркеры) | [tasks/17-session-source-verification.md](tasks/17-session-source-verification.md) | 15 (можно параллельно с 16) |
| 18 | Сессионный слой БД и привязка: `agent_sessions`, `session_bindings` (хеш токена, серверный скоуп), `session_state`, `compaction_events`, `token_count`/`salience` | [tasks/18-session-registry-bindings.md](tasks/18-session-registry-bindings.md) | 03, 15, 17 |
| 19 | JSONL-tailer и протокол сжатия: watcher транскриптов с инкрементальным чекпоинтом, идемпотентные event_id, нормализация tool-outputs, PreCompact-flush и SessionStart-подсказка после compact | [tasks/19-jsonl-tailer-compact-protocol.md](tasks/19-jsonl-tailer-compact-protocol.md) | 04, 18 |
| 20 | Сессионные MCP-tools и recall: `session_whoami/brief/recall/timeline/expand/note/checkpoint/status`, `project_recall`, `project_brief`, точная схема recall-ответа и бюджетная упаковка, scope session→project→global, ранжирование RRF×recency×salience×pinned (без векторов), temporal windows, summary_nodes | [tasks/20-session-mcp-tools-recall.md](tasks/20-session-mcp-tools-recall.md) | 13, 15, 18, 19 |

**Критерий M4.5:** после auto-compact агент по одной подсказке хука получает `session_brief` + `session_recall` и продолжает работу; изоляция сессии — серверным токеном, не аргументом модели; латентность p95 < 150 мс на сессионном скоупе. Измеримые пороги из «Бесконечной памяти» §9: восстановление текущей задачи ≥ 90% на тестовых сессиях, cross-session leakage = 0, recall укладывается в бюджет в 100% ответов, повторный ingest без дублей, tool-дамп 1 МБ не попадает целиком в MCP-ответ, compaction без PreCompact виден как gaps в `session_status`.

### M5. Backfill и импортёры

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 21 | Backfill-оркестрация: `POST /api/v1/backfill`, `ConnectorDriver` (start/backfill/status/stop), `core_backfill_jobs` с курсором, cron gap-filling, driver.yaml для mautrix (backfill до логина — честное ограничение) | [tasks/21-backfill-jobs-connector-driver.md](tasks/21-backfill-jobs-connector-driver.md) | 03, 04, 05 |
| 22 | Импортёры экспортов: Telegram Desktop JSON, DiscordChatExporter, bulk-скан Claude JSONL (парсер из 19) — всё через `ingest(provenance=import)`, детерминированные event_id | [tasks/22-importers-exports.md](tasks/22-importers-exports.md) | 04, 18, 19, 21 |

**Критерий M5:** повторная выгрузка за период идемпотентна; прерванный backfill resumes с курсора; provenance `live|backfill|import` различим в выдаче.

### M6. Отключаемые модули

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 23 | Модули kv и vectorizer: feature flags, выбор KV (redb vs sled по бенчмарку), эмбеддинги через HTTP endpoint, бэкенды sqlite-vec/pgvector/qdrant по конфигу | [tasks/23-kv-vectorizer-modules.md](tasks/23-kv-vectorizer-modules.md) | 01, 15 |
| 24 | Модули semantic и graph: normalize-гибрид FTS+vector+RRF (`semantic_search`), GraphStore поверх SQL, валидационный спайк Ladybug/Kùzu с зафиксированным решением | [tasks/24-semantic-graph-modules.md](tasks/24-semantic-graph-modules.md) | 16, 20, 23 |
| 25 | Модуль media: превью (webp thumbs) и метаданные (exif, длительности) асинхронно поверх CAS из задачи 06 | [tasks/25-media-module.md](tasks/25-media-module.md) | 06 |

**Критерий M6:** выключенный модуль не тянет зависимостей в бинарь (`cargo tree`); semantic выдаёт релевантный топ на тестовом корпусе; решение по Ladybug записано в доке модуля.

### M7. Jira, граф знаний, релиз v1

| # | Задача | Файл | Зависит от |
|---|---|---|---|
| 26 | Jira-коннектор как плагин: задача = chat(`issue`), комментарии = messages, свойства в `jira_connector_*`, вложения в CAS, единая лента проекта TG+Jira, plugin-tool `get_issue` | [tasks/26-jira-connector-plugin.md](tasks/26-jira-connector-plugin.md) | 11, 15, 16 |
| 27 | Плагин `knowledge_extractor`: facts/domains/relations, AI-препроцессор через очередь (14), evidence-связи, MCP `get_facts`/`graph_neighbors`, обогащение статистики вклада | [tasks/27-knowledge-extractor-plugin.md](tasks/27-knowledge-extractor-plugin.md) | 14, 16, 24 |
| 28 | Харденинг релиза v1: аудит безопасности (loopback, секреты только env, DDL-guard плагинов), перф-прогоны (RAM, SQLite WAL, PG на синтетике), бэкап/восстановление БД+файлов, документация, лицензионная граница (ядро Apache-2.0, mautrix — отдельные процессы), чек-лист приёмки M1–M7 | [tasks/28-release-hardening-v1.md](tasks/28-release-hardening-v1.md) | все предыдущие |

**Критерий M7:** лента проекта = TG + Jira вместе; граф-соседи факта отдаются MCP; вклад участника считается; прогон чек-листа приёмки зелёный.

## Порядок выполнения и критический путь

Строгий порядок номеров 01→28 допустим, но не обязателен: обязательны только зависимости. Критический путь:

```
01 → 02 → 03 → 04 → 05 → 06 → 07 (M1)
                └→ 08 → 09 → 10 → 13 → 14 (M2–M3)
                             15 → 16 (M4) → 18 → 19 → 20 (M4.5)
                                        → 21 → 22 (M5) → 23 → 24 → 27 → 28
```

Параллельные ветки после своих зависимостей: 12 рядом с 11; 17 (research) рядом с 16; 23 (kv/vectorizer) рядом с 20–22; 25 (media) в любой момент после 06; 26 (Jira) после 16, не дожидаясь M5–M6.

## Сквозные правила для всех задач

- Стек: Rust, sqlx (runtime API, без compile-time `query!` под три СУБД сразу), axum, rmcp; версии сверять через docs-rs MCP (см. `.doc/ruststek.md` в корне projects), в core не тащить sqlite-vec/pgvector/qdrant/redb/image, если модуль выключен.
- Тесты БД: SQLite-тесты обязательны всегда; PostgreSQL/MySQL — интеграционные тесты только при заданных `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL` (локально — стенды devstack), без env тест пропускается, а не падает (аудит B9).
- Виды плагинов (аудит A1): declarative AI-плагины (директория: промпты/схемы/конфиги), builtin-плагины (Rust-код в `core`, манифест только включает/настраивает), внешние коннекторы-процесы (`matrix_connectors/`). Произвольный код плагина в бинарь не подгружается.
- После каждой задачи: `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`, диагностика rust-analyzer; параметры SQL — только плейсхолдеры, секреты — только `*_env`, bind по умолчанию 127.0.0.1.
- Вложения не дублируются (CAS по SHA-256), полные тексты сообщений всегда в БД; `ingest()` — единственная точка записи из всех входов.
- Каждая задача завершается обновлением своего файла (чекбоксы приёмки) и, при изменении решений, этого `plan.md`.

## Открытые вопросы (ворота по этапам)

Из ТЗ §21, разнесены по задачам: HS-shim полнота по факту логов mautrix (06/07); возможности backfill по старым комнатам per-connector (21); материализованный `message_projects` при multi-project на больших объёмах (16); партиционирование PG при 10M+ (28); зрелость Ladybug (24). Из «Бесконечных сессий»: реальность «сессия = комната» у Hermes/OpenClaw, точные hook-имена Claude Code и кап MCP-output (17).

## Связанные документы

- `.doc/цели-проекта-агрегатор-мессенджеров.md` — цели и research
- `.doc/Эскиз тз.txt` — ТЗ v1.0 (ChatSink)
- `.doc/Бесконечные сессии.txt` — Session Memory (M4.5)
- `AUDIT.md` (в этом каталоге) — аудит плана от 2026-12-16: находки A1–A7/B1–B10/C1–C9 и внесённые правки задач
- `/home/newuser/projects/.doc/ruststek.md` — установленный Rust-стек и MCP; `/home/newuser/projects/.doc/wsl.md` §8 — сводка по окружению
