# Состояние проекта se-memory (ChatSink)

**Правило:** файлы в этом каталоге всегда отражают *фактическое* состояние кода в репозитории, а не планы из `.doc/plan/`. Если код изменился — обнови соответствующий state-файл в том же коммите. Не пиши сюда то, чего в коде нет: нереализованное помечай явно как «не реализовано» со ссылкой на задачу плана.

**Обновлено:** задачи 05–14 (CS ingest, HS-shim, Hook Engine, plugin loader, Plugin API/mapper, demo_echo, AI-клиент, AI-очередь/воркеры, declarative AI-плагин `ai_summarizer`), 15–16 (MCP core tools, проекты/статистика, declarative plugin-tools), 18 (сессионный слой/bindings/MCP scope), 19 (JSONL-tailer, tool-noise, токены/salience, протокол сжатия), 21 (backfill jobs API, ConnectorDriver, cron gap-fill), 25 (модуль media) и 26 (Jira-коннектор: declarative-плагин + builtin polling driver), ветка `main`.

## Домены

| Файл | Что описывает | Статус |
|---|---|---|
| [foundation.md](foundation.md) | Workspace, конфиг, логирование, CLI, bootstrap, запуск, тесты | Реализовано в задаче 01; обновлено в 02–03 |
| [storage.md](storage.md) | SQL-слой: `DbPool` (SQLite/PostgreSQL/MySQL), `Dialect`, пулы, `after_connect`, раннер миграций с checksum, CI-матрица | Реализовано в задачах 02–03 |
| [schema.md](schema.md) | Таблицы ядра, backend FTS, репозитории и SearchProvider; привязки проектов/пересчёт `messages.project_id`; миграция сессионного слоя | Реализовано в задаче 03; проектные привязки/stats — задача 16; сессионные таблицы — 18 ([sessions.md](sessions.md)); Plugin API — [plugin-api.md](plugin-api.md) |
| [sessions.md](sessions.md) | Сессионный слой: миграция 0005 (agent_sessions/session_bindings/notes/checkpoints/summary/leases/cursors), реестр сессий и bindings, MCP scope B/C/A, `session_whoami` | Реализовано в задаче 18; tailer/сжатие (19) — [tailer.md](tailer.md); session-tools/leases API (20) отложены |
| [tailer.md](tailer.md) | JSONL-парсер Claude/Codex, polling-tailer и `core_file_cursors`, tool-noise → `normalized_body`, FTS-миграции 00000002, `TokenEstimator`/salience, HTTP-протокол сжатия (`/sessions/{id}/checkpoint|compaction`, hook additionalContext), fallback gap | Реализовано в задаче 19 |
| [ingest.md](ingest.md) | Matrix-нормализация, транзакционная запись, проекции и hook seam | Реализовано в задаче 04 |
| [hooks.md](hooks.md) | Hook Engine: реестр internal/preprocessor bindings, фазы, ошибки и аудит; declarative AI bindings исполняются очередью (13) | Реализовано в задаче 08; AI queue execution — 13 |
| [plugins.md](plugins.md) | Plugin kinds, manifest, compile/runtime gates, AST prefix guard, config и lifecycle CLI; builtin demo_echo + declarative MCP-tools (task 16) + declarative AI-плагин `ai_summarizer` (task 14: manifest/config/migrations/prompt/hook/schema) | Реализовано в задачах 09–11, 14, 16 (schemas — 10, demo_echo — 11); AI execution (13) — [ai.md](ai.md) |
| [plugin-api.md](plugin-api.md) | PluginApi, declarative mapper `schemas/*.yaml`, transforms, template query engine (аудит A6) и интеграция с loader/HookEngine | Реализовано в задаче 10 (демо-плагин 11 — [plugins.md](plugins.md), plugin MCP-tools 16 — [mcp.md](mcp.md)); AI-очередь 13 — [ai.md](ai.md), kv/graph 23/24 отложены |
| [matrix-cs-ingest.md](matrix-cs-ingest.md) | CS API sink, appservice auth/registry и идемпотентность send | Реализовано в задаче 05 |
| [hs-shim.md](hs-shim.md) | Matrix homeserver shim, media upload/download и локальный CAS; живой mautrix-гейт | Shim реализован в задаче 06; фаза A ожидает стенд задачи 07 |
| [media.md](media.md) | Опциональный модуль `media`: feature flag, WebP-превью, метаданные и post-commit триггер `attachment.stored` | Реализовано в задаче 25; ffmpeg/видео duration и транскрипция не входят |
| [ai.md](ai.md) | AI-клиент и очередь: feature `ai`/reqwest, конфиг `ai.*`, ключ из env, override модели/json_mode, prompt-плейсхолдеры, HTTP `chat/completions`, `prompt_hash`, `core_ai_tasks`/дедуп/кэш, воркеры/claim, rate-limit, retry/backoff, persistent batch/cron, declarative hooks, плагин `ai_summarizer` (source/enabled overrides, лог enqueue) | Реализовано в задачах 12–14 |
| [mcp.md](mcp.md) | MCP-сервер rmcp (stdio + Streamable HTTP с bearer и per-session bindings `/mcp/s/{token}`), read-only core tools v1 (12, включая `get_project_stats` и `session_whoami`), проектные фильтры, declarative plugin-tools и registry, лимиты/курсоры/проекции, SearchProvider-поиск | Реализовано в задачах 15–16, 18 (bindings/scope); session-tools (20), semantic (24), замер JOIN §21.4 (28) отложены |
| [jira.md](jira.md) | Jira-коннектор: declarative-плагин `plugins/jira_connector/` (таблицы `jira_connector_issues/comments`, mapper-схемы, tool `get_issue` с `source_id?`), builtin polling driver `core/src/jira.rs` (Cloud v3 `/search/jql` + fallback legacy Basic / Server-DC v2 `/search` Bearer, HTTPS через rustls+ring, env-креды, JQL, sprint custom field, курсор per-issue, ingest, вложения issue в CAS, project_chats), feature `jira` | Реализовано в задаче 26; живой Jira/HTTPS-стенд и webhook не проверялись, вложения комментариев вне объёма |
| [backfill.md](backfill.md) | Backfill API на `api_port` с bearer, `ConnectorDriver`/`driver.yaml` (`admin_api|command|config_only`), fixture/mautrix драйверы, очередь джоб с курсором и watermark X-S7, дозирование `batch_pause_ms`, cron gap-fill, бандл `matrix_connectors/telegram/` | Реализовано в задаче 21; живого mautrix/Telegram стенда нет (FR-2.5 ограничение), CLI `backfill` и импортёры — задача 22 |

Каждый новый домен добавляется строкой в эту таблицу и создаётся в коммите своей задачи.
