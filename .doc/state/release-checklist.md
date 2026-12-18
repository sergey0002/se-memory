# Чек-лист приёмки v1 (ТЗ §20, M1–M7) — задача 28

**Дата:** 2026-12-19 · **Ветка:** `main` (`954a81f`, задачи 01–28); задача 07 — стенд и старт моста проверены, live-логин ожидает креды.
Методика замеров и проверок — [release-hardening.md](release-hardening.md); контракт —
`.doc/plan/se-memory/tasks/28-release-hardening-v1.md`. Обозначения: ✅ выполнено и проверено;
⚠️ выполнено на локальных/мок-стендах, live-часть — в Known issues; ❌ не входит/не реализовано.

## M1 — Sink + ядро БД

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| sqlx 3 драйвера, миграции | ✅ | `core/src/db.rs`, `core/tests/db_integration.rs` (env-gated PG/MySQL), `core/tests/schema.rs`; драйверы всегда в бинаре; миграции common + per-backend в `core/migrations/`. Живые PG/MySQL локально не запускались — CI job `test-db`. |
| appservice-приём + HS-shim | ⚠️ (B и старт моста проверены, live TG-гейт открыт) | `core/src/sink/matrix_cs.rs` (CS send/state/register/whoami/media-config/profile/avatar/sync, `as_token` + namespace, `?user_id`, real-token `registration.yaml` 0600/без symlink), `core/tests/cs_ingest.rs` (8), `core/tests/hs_shim.rs` (5); реальный `serve` smoke: `/_matrix/client/versions` 200 на loopback; **стенд 07:** пин mautrix-telegram `v0.2612.0` (bridgev2 Go), штатный `-g` registration, старт моста против sink — все стартовые CS-вызовы 200 (список в `driver.yaml`). **Живой TG-логин/сообщение не выполнены** — нет кредов (`tmp/telegram-stand.env`), Known issue. |
| TG-сообщение → `events` + `messages` за <50 мс | ⚠️ | Локальный CS HTTP путь: 2000 сообщений через реальный sink за 6.58 с (≈3.3 мс/сообщение в среднем при 8-way concurrency), `events=2000/messages=2000` (release-замер в state). **Живой mautrix-telegram/Telegram (задача 07) не проверялся — Known issue: мост стартует против sink, но логин в TG ждёт реальный тестовый аккаунт.** |
| Повтор txn → без дублей | ✅ | `core/tests/cs_ingest.rs` (idempotent send txn, повторный txnId/event_id, state/reaction/mentions), ручной прогон: 10 повторных txnId не изменили `events=2000/messages=2000`. |
| RAM ≤30 МБ (SQLite idle) | ✅ | Release `serve`: idle RSS median **16.82 МБ** (контрольный запуск `scripts/rss_smoke.sh`: 25 × `ps -o rss=`, warm-up 2 с, 17 224 КБ; ручной прогон 17.61 МБ); пик на батче 2000 CS: **23.05 МБ** (`VmHWM`/`ru_maxrss`, ручной 23.31 МБ). Скрипт и методика — [release-hardening.md](release-hardening.md). |
| Переключение sqlite↔pg↔mysql конфигом без правки кода | ✅ (конфиг/CI) | `db.driver` в `config.yaml`; все три sqlx-бэкенда компилируются всегда (`foundation.md`), `db_integration.rs`/`schema.rs` env-gated smoke; CI `.github/workflows/ci.yml` job `test-db` ×3. Локально живой PG/MySQL не поднимался. |
| CI-матрица ×3 СУБД (audit M9) | ✅ (конфиг) | `.github/workflows/ci.yml` `test-db` с postgres:17/mysql:8.4; локальный прогон — SQLite. |

## M2 — Plugin engine

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| manifest/lifecycle/prefix-guard, hooks (rollback/continue, pre/post), единый лог, mapper | ✅ | `core/src/plugins.rs`, `core/src/hooks.rs`, `core/src/plugin_api.rs`, `core/src/logging.rs`; `core/tests/plugins_lifecycle.rs` (24), `core/tests/hooks.rs` (17), `core/tests/plugin_mapper.rs` (15). DDL-guard регрессии: `release_hardening::plugin_ddl_guard_rejects_foreign_prefix_drop_multistatement_and_injection`. |
| Демо-плагин ставится/удаляется миграциями | ✅ | `plugins/demo_echo/` + `core/tests/demo_plugin.rs` (6), CLI install/list в `tests/cli.rs`; `install-plugin`/`uninstall-plugin` только таблиц `demo_echo_*`. |
| Ошибка pre-commit хука откатывает батч и видна в `grep plugin=` | ✅ | `core/tests/demo_plugin.rs`: `BOOM` → rollback всего батча (`events=0`), `core_hook_failures rolled_back=true`, строка лога `plugin=demo_echo hook=message.created ...`; `core/tests/hooks.rs` rollback/continue/timeout. |

## M3 — AI-подсистема

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| очередь + rate + cache + retry, prompt-render, JSON-валидация | ✅ (mock) | `core/src/ai.rs`, `core/src/ai_queue.rs`; `core/tests/ai_client.rs` (15), `core/tests/ai_queue.rs` (28), `core/tests/ai_summarizer.rs` (5); mock OpenAI-compatible endpoint. |
| 1000 сообщений → без потерь задач после рестарта | ✅ (mock) | `core/tests/ai_queue.rs::thousand_messages_survive_restart_without_task_loss`: 1000 distinct сообщений → 1000 pending `core_ai_tasks` → новый экземпляр `AiQueue` на той же БД → все 1000 обработаны `done`, 1000 строк `ai_test_items`, mock=1000; плюс `restart_with_pending_tasks...`, `ai_summarizer` restart batch, `session_mcp` AI-summary lifecycle. |
| Невалидный JSON модели → retry→failed+лог | ✅ (mock) | `core/tests/ai_summarizer.rs` (invalid/schema-invalid JSON → retry → failed, без строки в таблице, лог `plugin=ai_summarizer`), `core/tests/knowledge_extractor.rs` (invalid/out-of-range indices → failed без строк). |
| Identifiers не из ответа модели | ✅ | `core/src/plugin_api.rs`, `core/src/knowledge.rs`, `core/src/ai_queue.rs`; тесты `ai_summarizer` (подмена chat_id/project_id игнорируется), `knowledge_extractor` (source_indices→event_id из контекста, подмена id). |
| Живой LLM endpoint | ⚠️ Known issue | Локальный/мок endpoint; живые ключи/модель не проверялись. |

## M4 — MCP + проекты (и M4.5 Session Memory)

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| rmcp server, все core tools, project-фильтры, stats вклада | ✅ | `core/src/mcp/` + `server.rs` (23 read-only core tools), `core/src/plugin_tools.rs`; `core/tests/mcp_core.rs` (7), `mcp_projects.rs` (6), `mcp_plugin_tools.rs` (7), `tests/cli.rs` stdio `tools/list=23`. |
| Агент получает контекст проекта ≤N токенов | ✅ | `core/src/session_mcp.rs` strict budget packing + `get_context`/`project_brief`/`session_brief`; `core/tests/session_mcp.rs` (21 passed + 2 ignored bench: budget 100%, brief/expand/timeline limits); `mcp_projects.rs`. |
| `get_context` окно корректно; курсоры стабильны | ✅ | `core/tests/mcp_core.rs`, `session_mcp.rs` (timeline/expand cursors, `(ts,event_id)` ordering), `mcp_projects.rs` (cursor pagination); `list_chats/list_messages` курсоры в `mcp/store.rs`. |
| M4.5: восстановление задачи ≥90%, leakage=0, budget 100%, p95<150 мс, tool-dump 1МБ не целиком, gaps при отсутствии PreCompact | ✅ (SQLite, smoke/bench ignored) | `core/tests/session_mcp.rs`: `compaction_recovery_rate_is_at_least_ninety_percent`, `scope_isolation...` (leakage 0), `latency_p95_smoke_and_budget_100_percent`, budget tests, `status_..._gaps`; ignored бенч `latency_p95_under_150ms_bench` (state 20: p95≈32.9 мс debug 3000 msgs), `ten_k_messages_does_not_inflate_ram` (delta ≈3.5 МБ). |
| Leases P2 | ❌ Known issue | Не реализованы (честно в [session-mcp.md](session-mcp.md)). |

## M4/M5 — Backfill и импортёры

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| jobs API, ConnectorDriver, cron gap-fill | ✅ | `core/src/backfill/` (`api,store,driver,orchestrator,cron`); `core/tests/backfill_jobs.rs` (16): API bearer 401/200, очередь/курсор/watermark, `batch_pause_ms`, cron, graceful cancel/resume, command/admin_api/config_only драйверы; `DriverConfig` `matrix_connectors/telegram/driver.yaml` валиден (`release_hardening::shipped_config_and_connector_driver_validate`). |
| TG Desktop / DiscordChatExporter / Claude JSONL importers | ✅ (фикстуры) | `core/src/importers/`; `core/tests/importers.rs` (15) на `fixtures/`; CLI `import` в `tests/cli.rs` (backup/restore test тоже импортирует фикстуру). |
| Выгрузка за период идемпотентна при повторе | ✅ | `importers.rs` (повторный импорт inserted=0/skipped=N для всех трёх), `backfill_jobs.rs` (повторный диапазон/checkpoint), `tests/cli.rs` повторный `import` на восстановленной БД `inserted=0 skipped=8`. |
| Чекпоинт возобновляет | ✅ | `backfill_jobs.rs` (interrupt/resume, курсор `batch:n`, `chats.backfill_cursor`), `importers/driver.rs` `batch:<n>`. |
| Provenance `live|backfill|import` различим | ✅ | `core/src/ingest.rs` `provenance`, тесты `ingest.rs`, `importers.rs`, `backfill_jobs.rs`; `get_provenance`/coverage/stats учитывают. |
| Живой mautrix/Telegram и реальные экспорты | ⚠️ Known issue | Стенд 07 подготовлен (`matrix_connectors/telegram/stand/`, пин mautrix-telegram `v0.2612.0`), мост стартует против sink — все стартовые CS-вызовы 200 и записаны в `driver.yaml` (`cs_calls.startup_verified`); **live TG-логин/сообщение и вызовы этапа логина не проверены — нет реального тестового аккаунта** (`tmp/telegram-stand.env` с заглушками). `driver.yaml` `mode: config_only` + FR-2.5 ограничение (backfill до первого логина); реальные экспорты не проверялись. |

## M6 — Отключаемые модули

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| Выключенный модуль = нет зависимостей в бинарнике | ✅ | Feature flags `ai/mcp/jira/kv/vectorizer*/semantic/graph/media`; `core/Cargo.toml`, `foundation.md`; `cargo tree` проверки в state (`kv`→redb, `vectorizer`→sqlite-vec, `media`→image/exif, `--no-default-features` без reqwest/rmcp/redb/sqlite-vec/qdrant); `cargo check --no-default-features` зелёный. |
| semantic hybrid выдаёт релевантный топ на тестовом корпусе | ✅ (FTS+vector mock / SQLite) | `core/tests/modules_semantic.rs` (9 с `--features semantic,graph,mcp`: hybrid corpus manual annotation, RRF metrics, vector fallback), `core/src/semantic.rs`; vectorizer SQLite `sqlite-vec` покрыт `modules_kv_vector`; live pgvector/Qdrant нет — Known issue. |
| media-thumbs | ✅ (`--features media`) | `core/src/media.rs`, `core/tests/media_module.rs` (11), unit inc. WebP/EXIF/WAV; ffmpeg/видео duration/транскрипция не входят. |
| Решение Ladybug/Kùzu | ✅ (решение) | Спайк 24: SQL `relations` — источник истины, внешние графы не подключены (state semantic-graph); `graph.backend: sql` только. Cross-encoder не реализован. |
| PG/Qdrant/pgvector live | ⚠️ Known issue | Компилируются/моки; живых стендов нет. |

## M7 — Jira + граф знаний

| Критерий ТЗ §20 | Статус | Доказательство / ссылка |
|---|---|---|
| jira_connector (issue=chat), knowledge_extractor (facts/domains/relations), plugin MCP-tools | ✅ (mock/SQLite) | `plugins/jira_connector/`, `core/src/jira.rs` (feature `jira`), `core/tests/jira_connector.rs` (15) на локальном axum-моке Cloud/Server-DC; `plugins/knowledge_extractor/`, `core/src/knowledge.rs`, `core/tests/knowledge_extractor.rs` (14 default / +1 graph), graph-проекция `--features graph`; README/state. |
| Лента проекта = TG + Jira вместе | ✅ | `core/tests/jira_connector.rs` (MCP `get_messages(project_id)` смешивает TG+Jira в хронологии, `project_chats`), `mcp_projects.rs`; live Jira не проверялся. |
| Граф-соседи факта отдаются MCP | ✅ | `plugins/knowledge_extractor/mcp/graph_neighbors.yaml`, `get_facts.yaml`; `knowledge_extractor.rs` depth1/depth2, без graph SQL-вариант и с `--features graph` (11/11 рёбер). |
| Вклад участника считается | ✅ | `get_project_stats` additive facts/decisions/tasks (`mcp_projects.rs`, `knowledge_extractor.rs`: alice 2/1/1, bob 1/0/0; без плагина нули). |
| Живая Jira/HTTPS и качество живой модели | ⚠️ Known issue | Jira Live/HTTPS-стенд и LLM не проверялись (локальный HTTP-мок + mock model); webhook/вложения комментариев вне MVP; multi-project knowledge только первый проект. |

## Сводка Known issues (не выдавать за выполненное)

1. **M1 live:** живой mautrix-telegram/Telegram smoke — стенд 07 подготовлен и пин `v0.2612.0` проверен (мост стартует против sink, стартовые `cs_calls` в `driver.yaml`), но **live TG-логин/сообщение и вызовы этапа логина не выполнены** — нет реальных `TG_API_ID`/`TG_API_HASH`/`TG_PHONE` в `tmp/telegram-stand.env`; реальное время TG→события <50 мс не измерено (локальный CS-путь укладывается).
2. **Живые внешние системы:** PostgreSQL/MySQL (только env-gated CI), Qdrant/pgvector, Jira/HTTPS, LLM/эмбеддинги — не проверялись локально; PG-партиционирование >10M отложено до живого PG-бенчмарка.
3. **Функциональные границы v1:** нет federation/E2EE/UI; backfill mautrix до первого логина; multi-project knowledge — только первый проект; leases P2; cross-encoder; внешний граф Ladybug/Neo4j; media video duration/транскрипция/ffmpeg; CLI `backfill` — заглушка; PG/MySQL backup — документированные команды, не CLI; webhook Jira.
4. **Инфраструктура/среда:** `/usr/bin/time` и `sqlite3` CLI отсутствуют — использованы эквивалентные `VmHWM`/`ru_maxrss` и Rust/sqlx `VACUUM INTO`; `cargo metadata --offline` неполон из-за Windows/Redox-only `bitflags 1.3.2` — лицензии собраны из crate-манифестов с явной пометкой пробела.
5. **Реальные данные:** импортёры/экспортёры проверены на фикстурах `fixtures/`, не на живых архивах; живая модель/качество извлечения фактов не оценивались.
