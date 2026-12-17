# Состояние проекта se-memory (ChatSink)

**Правило:** файлы в этом каталоге всегда отражают *фактическое* состояние кода в репозитории, а не планы из `.doc/plan/`. Если код изменился — обнови соответствующий state-файл в том же коммите. Не пиши сюда то, чего в коде нет: нереализованное помечай явно как «не реализовано» со ссылкой на задачу плана.

**Обновлено:** задачи 05–11 (CS ingest, HS-shim, Hook Engine, plugin loader, Plugin API/mapper, demo_echo), 12 (AI-клиент), 15 (MCP core tools) и 25 (модуль media), ветка `feat/12-ai-client`.

## Домены

| Файл | Что описывает | Статус |
|---|---|---|
| [foundation.md](foundation.md) | Workspace, конфиг, логирование, CLI, bootstrap, запуск, тесты | Реализовано в задаче 01; обновлено в 02–03 |
| [storage.md](storage.md) | SQL-слой: `DbPool` (SQLite/PostgreSQL/MySQL), `Dialect`, пулы, `after_connect`, раннер миграций с checksum, CI-матрица | Реализовано в задачах 02–03 |
| [schema.md](schema.md) | Таблицы ядра, backend FTS, репозитории и SearchProvider | Реализовано в задаче 03; Plugin API — [plugin-api.md](plugin-api.md), MCP read API отложен |
| [ingest.md](ingest.md) | Matrix-нормализация, транзакционная запись, проекции и hook seam | Реализовано в задаче 04 |
| [hooks.md](hooks.md) | Hook Engine: реестр internal/preprocessor bindings, фазы, ошибки и аудит | Реализовано в задаче 08; AI queue execution отложен |
| [plugins.md](plugins.md) | Plugin kinds, manifest, compile/runtime gates, AST prefix guard, config и lifecycle CLI; builtin demo_echo | Реализовано в задачах 09–11 (schemas — 10, demo_echo — 11); AI execution и MCP-tools отложены |
| [plugin-api.md](plugin-api.md) | PluginApi, declarative mapper `schemas/*.yaml`, transforms, template query engine (аудит A6) и интеграция с loader/HookEngine | Реализовано в задаче 10 (демо-плагин 11 — [plugins.md](plugins.md)); AI-очередь 13, kv/graph 23/24 и MCP-tools 16 отложены |
| [matrix-cs-ingest.md](matrix-cs-ingest.md) | CS API sink, appservice auth/registry и идемпотентность send | Реализовано в задаче 05 |
| [hs-shim.md](hs-shim.md) | Matrix homeserver shim, media upload/download и локальный CAS; живой mautrix-гейт | Shim реализован в задаче 06; фаза A ожидает стенд задачи 07 |
| [media.md](media.md) | Опциональный модуль `media`: feature flag, WebP-превью, метаданные и post-commit триггер `attachment.stored` | Реализовано в задаче 25; ffmpeg/видео duration и транскрипция не входят |
| [ai.md](ai.md) | AI-клиент: feature `ai`/reqwest, конфиг `ai.*`, ключ из env, override модели/json_mode, prompt-плейсхолдеры, HTTP `chat/completions`, ошибки и `prompt_hash` | Реализовано в задаче 12; очередь/воркеры 13 и `ai_summarizer` 14 не входят |
| [mcp.md](mcp.md) | MCP-сервер rmcp (stdio + Streamable HTTP с bearer), read-only core tools v1, лимиты/курсоры/проекции, SearchProvider-поиск | Реализовано в задаче 15; stats/plugin-tools (16), session-tools (20), semantic (24) отложены |

Каждый новый домен добавляется строкой в эту таблицу и создаётся в коммите своей задачи.
