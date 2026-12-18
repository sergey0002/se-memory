# Core schema, repositories, and search (задача 03, M1)

**Обновлено:** 2026-12-19, задачи 03–05 + 13 (поля/локи AI-очереди, миграции 0003–0004) + 16 (проектные привязки/статистика) + 18 (сессионный слой, миграция 0005) + 19 (FTS-миграции 00000002) + 21 (backfill store) + 23 (векторные/кэш-таблицы, миграция 0006) + 24 (графовые рёбра `relations`, миграция 0007) + 27 (плагинные таблицы knowledge_extractor — вне core-миграций, stats/brief требуют все 4 таблицы), ветка `feat/27-knowledge`.
Фактическое состояние реализации; roadmap — `.doc/plan/se-memory/`.

## Миграции и таблицы

Миграции применяются через `db::migrate()` после общей фазы и активной
backend-фазы, с checksum-контролем в `_sememory_migrations`:

- `core/migrations/common/0005_common_session_memory.sql` — сессионный слой (задача 18, подробно [sessions.md](sessions.md)): 9 таблиц `agent_sessions`, `session_bindings`, `compaction_events`, `session_state`, `session_notes`, `session_checkpoints`, `summary_nodes`, `session_leases`, `core_file_cursors` (`UNIQUE (harness, external_session_id)`/`UNIQUE (chat_id)`/уникальный индекс `idx_session_bindings_token(token_hash)`, FK на `chats`/`projects`/`agent_sessions`), плюс `messages.token_count` (default 0), `messages.salience`, `messages.normalized_body`. Таблица курсоров tailer’а живёт в ядре (аудит A5), без зависимости от `kv`. Как и `cursor`→`job_cursor` в задаче 03, `trigger` из DDL сессий назван `trigger_kind` в `compaction_events`/`session_checkpoints` (`TRIGGER` зарезервирован в MySQL), а `core_file_cursors.offset` — `byte_offset` (`OFFSET` reserved в PostgreSQL).
- `core/migrations/common/0006_common_embeddings.sql` — векторный модуль (задача 23, [kv-vectorizer.md](kv-vectorizer.md)): `core_embedding_cache(content_hash, embedding_model, dim, vector, created_at)` PK `(content_hash, embedding_model)` для кэша/дедупа hash(text+model); `core_embeddings(id PK, entity_type, entity_id, embedding_model, dim, content_hash, metadata, status, error, created_at, updated_at)` — метаданные/модель/статус индекса (`indexed|failed|skipped`, failed/skipped строки исключаются из pending до reindex); `core_vector_index_meta(index_name PK, embedding_model, dim, updated_at)` — активная модель индекса (запрет микса, явный reindex). Портативно SQLite/PG/MySQL, безвредно без фичи; backend-таблица `core_vec_embeddings` (vec0/pgvector) создаётся лениво кодом vectorizer.
- `core/migrations/common/0007_common_relations.sql` — SQL-граф (задача 24, [semantic-graph.md](semantic-graph.md)): таблица `relations` с полиморфными концами (§13.1) `relation_id VARCHAR(255) PK`, `project_id VARCHAR(191) NOT NULL`, `source_type VARCHAR(32)`, `source_id VARCHAR(191)`, `target_type VARCHAR(32)`, `target_id VARCHAR(191)`, `relation_type VARCHAR(64)`, `weight DOUBLE PRECISION NOT NULL DEFAULT 1.0` (PG FLOAT8 под sqlx `f64`, MySQL DOUBLE, SQLite REAL affinity; `REAL` в PG был FLOAT4 и ломал decode), `evidence_event_id VARCHAR(255)`, `metadata TEXT`, `created_at/updated_at VARCHAR(64)`; `UNIQUE (project_id, source_type, source_id, target_type, target_id, relation_type)` (701 символ / 2804 байта utf8mb4) и индексы `idx_relations_src`/`idx_relations_tgt`/`idx_relations_evidence`. Полиморфные концы без FK; `GraphStore`/`SqlGraphStore` (`core/src/graph.rs`, feature `graph`) работает поверх этой таблицы, upsert идемпотентен по natural key, traverse — BFS с лимитами `graph.max_depth/max_width/max_nodes/max_edges`. Внешние графовые бэкенды в v1 не подключены (спайк Ladybug/Kùzu — «не берём»).
- `core/migrations/common/0001_common_core_schema.sql` — 25 таблиц: доменные
  `projects`, `sources`, `chats`, `participants`, `chat_participants`,
  `project_chats`, `project_sources`, `project_participants`, `events`,
  `messages`, `files`, `attachments`, `reactions`, `mentions`; служебные
  `core_transactions`, `core_plugins`, `core_plugin_migrations`,
  `core_ai_tasks`, `core_ai_active_dedup`, `core_ai_cache`,
  `core_backfill_jobs`, `core_hook_failures`, `core_appservices`,
  `core_send_txns`, `core_media_map`.
- `sqlite/00000001_sqlite_messages_fts.sql` — FTS5 external-content по
  `messages.rowid`, триггеры вставки/обновления/удаления. `messages` — обычная
  rowid-таблица.
- `postgres/00000001_postgres_messages_fts.sql` — generated `tsvector`
  (`russian` + `english`) и GIN.
- `mysql/00000001_mysql_messages_fts.sql` — FULLTEXT индекс по `text_body`.
- `postgres/00000003_postgres_messages_salience_double.sql` и
  `mysql/00000003_mysql_messages_salience_double.sql` (ревью задачи 24) —
  `messages.salience` из common 0005 (`REAL` = FLOAT4 в PG) конвертируется в
  `DOUBLE PRECISION`/`DOUBLE` (float8) для декодирования `Option<f64>` через
  sqlx на уже применённых и новых БД; SQLite `REAL` — float8 по affinity, без
  backend-миграции. На SQLite по-прежнему 9 применений, на PG/MySQL — 10
  (7 common + 3 backend).
- `sqlite/postgres/mysql/00000002_*_messages_fts_normalized.sql` (задача 19) —
  FTS/tsvector/FULLTEXT переведены на `COALESCE(NULLIF(normalized_body,''), text_body)`
  (SQLite FTS5 пересоздан с колонкой `normalized_body` и триггерами; Postgres
  generated `text_search` пересоздан; MySQL добавлен FULLTEXT по
  `normalized_body`). Итого на чистой SQLite применяется 7 миграций (5 common +
  2 sqlite); `core/tests/schema.rs` обновлён. Подробности — [tailer.md](tailer.md).
- `common/0002_common_plugin_dependencies.sql` — зависимости плагинов (задача 09).
- `common/0003_common_ai_queue_queue_fields.sql` (задача 13) — `ALTER TABLE
  core_ai_tasks ADD COLUMN` для `updated_at`, `claimed_at`, `claim_token`,
  `batch_key`, `model`, `result_schema`, `mode`, `window_start` (портативно
  SQLite/PG/MySQL) и индекс `idx_ai_tasks_batch(batch_key, status)`.
- `common/0004_common_ai_queue_locks.sql` (ревью задачи 13) —
  `active_batch_key`/`cron_key` и UNIQUE-индексы
  `idx_ai_tasks_active_batch(active_batch_key)`/
  `idx_ai_tasks_cron_key(cron_key)` для портативных локов открытого
  batch-окна и cron-окна (NULL допускается многократно).
  Таблица `core_ai_tasks` остаётся персистентной очередью; `core_ai_active_dedup`
  хранит только активные `prompt_hash`, `core_ai_cache` — JSON-ответы модели
  (TTL по `created_at`). Очередь/воркеры/claim-стратегия/типы колонок по
  диалектам описаны в [ai.md](ai.md).

Первый интеграционный тест применяет миграции на новой SQLite-БД из временного
каталога (9 применений: `0001`–`0007` common + backend-FTS
`00000001_sqlite_*` + `00000002_sqlite_messages_fts_normalized.sql`) и
проверяет повторный no-op, 39 таблиц, `relations.weight DOUBLE PRECISION`, FK и
`Option<f64>` decode для `salience` (UPDATE/UPDATE/SELECT на всех диалектах).
Env-gated тесты используют `SEMEMORY_TEST_PG_URL` и `SEMEMORY_TEST_MYSQL_URL`
для миграций (10 применений: common 0001–0007 + backend 00000001–00000003),
репозиториев и поиска; без URL пропускаются.

### Портабельность ключей

PK/FK используют совместимые `VARCHAR` длины вместо неиндексируемого в MySQL
`TEXT`; обычные идентификаторы — до 255 символов, SHA-256 — 64. Композитный
PK `core_send_txns` имеет компоненты `64 + 191 + 191 + 64 + 191 = 701`
символов, то есть 2804 байта при utf8mb4 (меньше лимита InnoDB 3072 байта).
`core_backfill_jobs.job_cursor` — имя колонки вместо `cursor` из §7.2, так как
`CURSOR` зарезервирован в MySQL; назначение/тип совпадают (opaque TEXT).
Задача 21 использует существующие колонки `core_backfill_jobs.job_cursor/status/
stats` и `chats.backfill_cursor` без новой миграции: `core/src/backfill/store.rs`
(чекпоинт джобы, stats JSON `{downloaded,skipped,errors,last_error?}`, включая
`chats.backfill_cursor`-watermark X-S7) — см. [backfill.md](backfill.md).
Служебное время хранится как ISO-8601 TEXT/VARCHAR, event-time — BIGINT ms.

FK объявлены табличными `FOREIGN KEY (...)` (26 ограничений) — это работает и в MySQL, где inline `REFERENCES` молча игнорируются; `messages.chat_id` имеет FK на `chats`; в
`core_ai_tasks` нет `UNIQUE(prompt_hash,status)`, активные хэши хранятся в
`core_ai_active_dedup(prompt_hash PK, task_id)` (строка удаляется при переходе
задачи в done/failed/cancelled; задача 13). `core_appservices` хранит
только `token_hash` и содержит привязку к source; `core_media_map.sha256`
ссылается на `files`. Поля `avatar_sha256` в `sources`, `chats` и
`participants` также имеют FK на `files`. Env-gated smoke проверяет, что вставка события с несуществующим `chat_id` отклоняется FK на всех трёх СУБД.

## Репозитории и поиск

`core/src/repo.rs`, экспортирован `se_memory_core::repo`:

- `Repository`: upsert source/chat/participant/appservice; lookup appservice по
  hash as_token; атомарная вставка event + message projection; вставка
  file/attachment и `core_send_txns`; `get_chat`, `get_message`, `list_messages`,
  source-scoped `list_chats_by_source`, participant lookup и MXC→CAS mapping
  (`upsert_media_map`, `get_media_file`, задача 06); для модуля media —
  `get_file(sha256)` и `update_file_media` (обновляет только производные
  `thumb_path`/`mime_type`/`width`/`height`/`duration_ms`, не меняя
  `sha256`/`size_bytes`/`disk_path`/`created_at`, задача 25).
- Единый пакетный Matrix ingest и его event→message projection реализованы в
  [`ingest.md`](ingest.md); schema/repository остаются базовым SQL/read-side
  слоем.
- Upsert source/chat/participant сначала проверяет существование строки по PK:
  для существующей PK-строки конфликт идёт по PK и в обновляемые колонки входит
  `external_id`, поэтому переход NULL→Some и смена `external_id` работают на
  всех трёх диалектах; для новой строки с `external_id` — конфликт по
  естественному UNIQUE-ключу, без `external_id` — по PK (NULL в UNIQUE не
  конфликтует).
- `SearchProvider` реализован для `DbPool`: SQLite FTS5/BM25, PostgreSQL
  `plainto_tsquery`/`ts_rank`, MySQL FULLTEXT. При ошибке FTS или пустом
  результате FTS-запроса используется медленный параметризованный LIKE
  fallback. С задачи 19 и FTS, и LIKE-fallback ищут по
  `COALESCE(NULLIF(normalized_body,''), text_body)` (нормализованная проекция
  сессионных сообщений; `search_messages` строит сниппет по ней же).
- `Hit` включает `event_id`, `score` и `snippet`. Сниппет строится в приложении из
  `COALESCE(NULLIF(normalized_body,''), text_body)` (с задачи 19; `search_messages`
  использует тот же выбор через `mcp::store::get_message_search_body`), с контекстом
  до 120 символов вокруг первого найденного токена запроса
  (токены очищаются от кавычек/FTS-пунктуации; FTS5-запрос оборачивает каждый токен
  в кавычки).
- Значения SQL параметризованы; идентификаторы SQL не строятся из входных
  данных. `core_send_txns` применяется задачей 05 совместно с ingest в одной TX.
- `core_hook_failures` — таблица аудита Hook Engine: ошибки rollback
  сохраняются после rollback исходной транзакции, `continue` и post-commit
  ошибки сохраняются с `rolled_back=false`. Исполнение и покрытие описаны в
  [hooks.md](hooks.md).

## Тесты и границы

`core/tests/schema.rs` проверяет миграцию с нуля, наличие таблиц и FK,
rowid-схему, upsert/read/list (вкл. NULL external_id и NULL→Some для
source/chat/participant), event+projection и повтор event_id, отклонение
FK-нарушения, CAS file/attachment, appservice/send-txn, русский FTS с
ненулевым score, LIKE fallback (ошибка и пустой результат FTS) и snippet.
PG/MySQL smoke
запускается только при наличии соответствующего env URL и идемпотентен на
постоянной БД (уникальные идентификаторы/checksum в cleanup).

`SearchProvider` расширен задачей 15 методом `search_scored` (`SearchFilters`
с project/chat/date, исключение `is_deleted`, флаг LIKE-fallback); read-only
MCP core tools поверх этих примитивов реализованы в задаче 15, проектные
фильтры/stats и plugin-tools — в задаче 16 — см. [mcp.md](mcp.md).
Задача 22 (импортёры) новых миграций/таблиц не добавляла: реакции/упоминания/
вложения импортов проецируются существующим `ingest` в `reactions`,
`mentions`, `attachments`/`files`/`core_media_map`; импортные чаты/участники
получают source-scoped детерминированные PK (`import:chat:...`/
`import:participant:...` или hash) при сохранении `external_id` и
UNIQUE(source_id, external_id), без изменения DDL (см.
[importers.md](importers.md)).
`repo::list_messages` project-фильтр в задаче 16 переведён на
`EXISTS (SELECT 1 FROM project_chats ...)`, чтобы multi-project чаты не терялись
(старый `project_id = ?` был неверен при NULL fast-path). Plugin API/mapper
реализован в задаче 10 ([plugin-api.md](plugin-api.md)); исполнение
декларативных AI-preprocessors (задача 13) отложено, lifecycle loader
реализован в задаче 09, см. [plugins.md](plugins.md).

## Проектные привязки и `messages.project_id` (задача 16)

- Many-to-many таблицы `project_chats`/`project_sources`/`project_participants`
  из задачи 03 используются через `core/src/projects.rs::ProjectRepository`
  (`assign_*`/`unassign_*`): upsert/delete в одной TX (SQLite/PG/MySQL),
  опциональная эмиссия pre-commit `project.assigned` через `HookEngine`.
- Денормализованный `messages.project_id` (аудит B4) заполняется только когда
  чат привязан ровно к одному проекту. `recalculate_chat_messages[_in_tx]`
  пересчитывает его одной `UPDATE`-транзакцией; вызывается из
  `assign_chat`/`unassign_chat` и автоматически в `HookEngine::dispatch_pre_commit`
  для каждого `project.assigned` с `chat_id` (до подписчиков), поэтому смена
  привязок не оставляет устаревший fast-path.
- Выборки MCP и старый `Repository::list_messages`/`SearchProvider` фильтруют
  проект авторитетно через `project_chats` (`EXISTS`/`JOIN`), а не по
  `messages.project_id`; multi-project чат виден в каждом связанном проекте.
- `core/src/mcp/store.rs::get_project_stats` считает §13.2-агрегаты (только
  `is_deleted=false`, даты включительно): `chars` в символах (`length(text)`
  SQLite/PG, `CHAR_LENGTH` MySQL), участники/топ-чаты по `project_chats`.
- Тесты: `core/tests/mcp_projects.rs` (пересчёт single/multi/none, hook,
  фильтры, stats vs ручной SQL, бюджет). Решение §21.4 подтверждено замером
  задачи 28: **оставляем JOIN через `project_chats`, `message_projects` не
  материализуем в v1** (20k сообщений/2 проекта: страница 17.7 vs 18.9 мс,
  COUNT 85.6 vs 15.7 мс, материализация 135 мс; `.doc/state/release-hardening.md`).

## Плагинные таблицы knowledge_extractor (задача 27)

- В core-миграции не входят: 4 таблицы создаются `install.sql` плагина
  `knowledge_extractor` (`knowledge_extractor_domains/facts/fact_domains/
  relations`) и удаляются только `uninstall.sql` (prefix-guard AST проверяет
  таблицы/индексы с префиксом плагина). Поэтому счётчик core-таблиц
  `schema.rs` (39) не меняется. Детали DDL (self-FK иерархии доменов,
  `UNIQUE(project_id, domain_key)`, `facts.event_id/event_ts/prompt_hash`,
  polymorphic relations с `evidence_event_id NOT NULL` и natural UNIQUE,
  индексы с префиксом `knowledge_extractor_`) — в
  [knowledge-extractor.md](knowledge-extractor.md).
