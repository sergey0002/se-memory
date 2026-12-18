# Сессионный слой: реестр, bindings и MCP scope (задача 18, M4.5)

**Обновлено:** 2026-12-17, ветка `feat/18-sessions` (интегрирован main с задачами 13/14).
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/18-session-registry-bindings.md`,
источник — `.doc/Бесконечные сессии.txt` §1/§3.1 и отчёт задачи 17.

## Миграция `0005_common_session_memory.sql`

Портативная common-миграция (SQLite/PostgreSQL/MySQL) идёт после
`0001`/`0002` (задача 03) и `0003`/`0004` (AI-очередь, задача 13), до
backend-FTS. Итоговый порядок на чистой SQLite: `0001_common_core_schema.sql`,
`0002_common_plugin_dependencies.sql`, `0003_common_ai_queue_queue_fields.sql`,
`0004_common_ai_queue_locks.sql`, `0005_common_session_memory.sql`,
`00000001_sqlite_messages_fts.sql`.

- `agent_sessions` — `session_id` PK, `chat_id` FK → `chats` (`UNIQUE`),
  `project_id` FK → `projects`, `parent_session_id` self-FK,
  `external_session_id`, `harness`, `agent_kind` (`main|subagent|reviewer|worker`),
  `cwd/repo/branch/model`, `context_limit_tokens`, `compact_threshold_tokens`,
  `status`, `started_at/ended_at/created_at/updated_at`;
  `UNIQUE (harness, external_session_id)` — ключ идемпотентной регистрации.
- `session_bindings` — `binding_id` PK, `session_id` FK, `token_hash`,
  `transport` (`http|stdio|matrix`), `mcp_session_id`, `client_name`,
  `room_id`, `thread_root_event_id`, `created_at/last_seen_at/revoked_at`;
  уникальный индекс `idx_session_bindings_token` по `token_hash`,
  индекс по комнате/треду для варианта A.
- `compaction_events` (расширенный: `model`, `prompt_hash`, `trigger_kind`),
  `session_state` (`open_questions` JSON, `version`), `session_notes`
  (append-only поля `kind/body/pinned/evidence/supersedes/created_by`),
  `session_checkpoints` (`parent_checkpoint_id`, `trigger_kind`,
  `covered_to_event_id`, `state_json`, `token_estimate`),
  `summary_nodes` (`scope_type|scope_id`, `level`, диапазон событий,
  `body/token_count/model/prompt_hash`), `session_leases` (только таблица;
  API — задача 20), `core_file_cursors` (`source_id,path,device,inode,
  byte_offset,last_uuid,updated_at` — персистентные курсоры tailer’а, аудит
  A5; ядро, без зависимости от optional `kv`).
- `messages`: `token_count INTEGER NOT NULL DEFAULT 0`, `salience` (в common
  0005 объявлен `REAL`; для PostgreSQL FLOAT4 несовместим с sqlx `f64`,
  поэтому backend-миграции `00000003_postgres_messages_salience_double.sql` и
  `00000003_mysql_messages_salience_double.sql` задачи 24 конвертируют колонку
  в `DOUBLE PRECISION`/`DOUBLE`; SQLite `REAL` — float8 affinity),
  `normalized_body TEXT` (заполнение — задачи 19/20; существующие
  вставки/чтения используют дефолты).
- Отклонения от буквального DDL (портабельность резервных слов): `trigger`
  назван `trigger_kind` (`TRIGGER` reserved в MySQL), `core_file_cursors.offset`
  — `byte_offset` (`OFFSET` reserved в PostgreSQL) — аналогично
  `cursor`→`job_cursor` задачи 03/21.

Тест `core/tests/schema.rs` обновлён на 6 применений миграций (полный список
выше, повторный `migrate` — no-op) и 35 таблиц; `core/tests/sessions_registry.rs`
проверяет таблицы/колонки/FK/уникальный индекс и повторный no-op.

## `core/src/sessions.rs` — API реестра и bindings

Модуль `se_memory_core::sessions` (всегда доступен, без feature-гейта):

- `SessionRegistry::register(RegisterSession)` — создать/найти сессию по
  `(harness, external_session_id)` в одной транзакции: synthetic source
  `sessions:<harness>`, `chats(chat_type='session')` с
  `external_id = external_session_id`, `agent_sessions`, при `project_id` —
  привязка `project_chats(role='session')` и пересчёт `messages.project_id`
  по правилу B4. SQLite транзакция стартует `BEGIN IMMEDIATE`, PG/MySQL —
  `begin()`; повторная/конкурентная регистрация сходится на одной
  `session_id`/`chat_id` (`ON CONFLICT DO NOTHING` / `ON DUPLICATE KEY UPDATE`
  + перечитывание), без дублей source/chat/session. Для project-binding
  переиспользован контракт `ProjectRepository`/`project.assigned`:
  `SessionRegistry::with_hooks(pool, &hooks)` эмитит pre-commit
  `project.assigned` внутри TX (ошибка хука откатывает все шаги), чужие роли
  `project_chats` (role != `session`) не удаляются и не перезаписываются, при
  смене проекта удаляется только старая session-role связь, `messages.project_id`
  пересчитывается. `get_session`, `find_session_by_external`,
  `find_session_by_chat`.
- Валидации `register` (ошибки — `SessionError::InvalidField`): `harness`
  ASCII `[A-Za-z0-9_.-]` ≤64; `external_session_id`/`project_id`/
  `parent_session_id` ≤255; `branch`/`model` ≤255; `status` ≤32;
  `started_at`/`ended_at` ≤64; `context_limit_tokens`/`compact_threshold_tokens`
  ≥0, ≤100 000 000 и `compact_threshold_tokens ≤ context_limit_tokens` при
  обоих; значения trim-нормализуются и сохраняются trim (`cwd`/`repo` тоже);
  `title` обновляет `chats.title` при повторной регистрации, если передан
  непустой (без title — сохраняется прежний).
- `create_binding(CreateBinding)` — проверяет сессию/transport, генерирует
  CSPRNG-токен `csb_<64 hex>` (`getrandom` 0.4, 32 random bytes), сохраняет
  только `sha256(token)` (hex) в `token_hash`; `binding_id` и стартовый
  `mcp_session_id` — ULID. Возвращает plaintext-токен один раз
  (`CreatedBinding { binding, token }`; ручной `Debug` печатает
  `token: "<redacted>"`). Для `transport=matrix` обязателен `room_id` и
  опциональный `thread_root_event_id`; `room_id` запрещён для `http|stdio`.
  Активная matrix-binding пара `(room_id, thread_root_event_id)` уникальна:
  повторное создание для той же комнаты/треда (в т.ч. комнатный с
  `thread_root=NULL`) отклоняется `SessionError::BindingConflict`; после явного
  `revoke_binding` комнату/тред можно привязать к новой сессии однозначно.
- `get_binding`, `find_binding_by_token_hash`, `list_bindings_for_session`,
  `revoke_binding` (идемпотентно ставит `revoked_at`), `revoke_token`.
- Транспортно-ограниченная аутентификация: `authenticate_token_for_transport`
  принимает только указанный transport; `authenticate_http_token` — только
  `http` (+ записывает `mcp_session_id` из `Mcp-Session-Id`, аудит);
  `StdioSessionEnv::resolve` — только `stdio`; `authenticate_token` (API) —
  только не-Matrix (`http`/`stdio`). Matrix-binding токен никогда не
  принимается как HTTP bearer/stdio env (`SessionError::TransportMismatch`),
  в `http`-слое используется только `resolve_matrix`. Отзыв проверяется до
  выдачи скоупа (`BindingRevoked`), `last_seen_at` обновляется.
  `verify_binding` перепроверяет binding по id на каждом HTTP tool-вызове.
- `record_client_name` — сохраняет `initialize.clientInfo.name` в
  `client_name` только как телеметрию (скоуп не зависит).
- `resolve_matrix(room_id, thread_root_event_id)` — вариант A: поиск
  активного matrix-binding по точному `room_id` + `thread_root_event_id`
  (`IS NULL` для комнатной сессии; при наличии нескольких — детерминированный
  порядок `created_at DESC, binding_id DESC`), обновление `last_seen_at`,
  возврат `SessionScope`.
- `SessionScope` — серверный скоуп `{session_id, chat_id, project_id,
  parent_session_id, harness, agent_kind, status, binding_id, transport}`.
  Никогда не строится из аргументов tool-вызовов.
- `StdioSessionEnv` — вариант C: читает `CHATSINK_SESSION_ID` и
  `CHATSINK_SESSION_TOKEN` (алиас `CHATSINK_SESSION_BINDING_TOKEN`); при
  заданном env требует токен `stdio`-binding, сверяет `session_id`
  (`SessionMismatch`/`MissingSessionToken`/`TransportMismatch`/отзыв). Пустой
  env — скоупа нет. `Debug` редактирует токен.

## MCP транспорт и изоляция (задачи 15 + 18)

- Глобальный `/mcp`: прежний `Authorization: Bearer <server-token>` (в т.ч.
  пустой/timing-safe) работает без session scope. Дополнительно на `/mcp`
  принимается `http`-binding токен в bearer — он даёт серверный `SessionScope`;
  matrix/stdio токены там отклоняются `401`.
- Per-session HTTP (вариант B): `/mcp/s/{binding_token}` (и `/mcp/s` с
  binding-токеном в bearer). Middleware `require_session_binding` на каждом
  HTTP-запросе вычисляет `sha256`, ищет активный `http`-binding, отклоняет
  unknown/revoked/чужой transport с `401` (`WWW-Authenticate: Bearer`),
  обновляет `last_seen_at`/`mcp_session_id` и кладёт `SessionScope` в
  extensions запроса (доступен tools через `http::request::Parts`).
- stdio (вариант C): `se-memory mcp` читает `CHATSINK_SESSION_ID` +
  `CHATSINK_SESSION_TOKEN`; невалидный/неполный/отозванный/чужой-transport
  env — ошибка старта (код 1, fail-closed) до запуска stdio-цикла; без env
  поведение задачи 15 не меняется. На каждом `initialize`/`tools/list`/
  `tools/call` сервер заново аутентифицирует binding-токен (отзыв закрывает
  доступ сразу).
- `ChatSinkMcp::resolve_scope` для HTTP перепроверяет binding по id
  (revoked → ошибка) и для stdio — `StdioSessionEnv::resolve` на каждом
  вызове. Токены и путь `/mcp/s/{token}` не логируются и не попадают в
  ответы об ошибках.
- Ограничение отзыва для long-lived SSE GET (честно): каждый HTTP-запрос
  (initialize/list/tools/call) проверяется middleware на `revoked_at`, поэтому
  после отзыва новые вызовы и запросы сразу получают `401`; уже открытый
  фоновый SSE GET-поток не принудительно закрывается middleware (отдельного
  push-notifications tool-потока в задаче 18 нет; закрытие потока наступает
  при реконнекте/следующем запросе). Для tool-вызовов/stdio доступа отзыв
  действует немедленно (проверка на каждом вызове).
- Добавлен минимальный read-only tool `session_whoami` (12-й core tool):
  возвращает `{bound, scope:{...}, binding:{binding_id, transport}}` по
  серверному binding-токену; аргумент `session_id` в схеме помечен как
  игнорируемый hint и никогда не используется. Глобальный bearer/stdio без
  env возвращают `{bound:false, scope:null}`. Полные session-tools
  (`session_brief`, `session_recall`, ..., запись notes/checkpoints) — задача 20.

## Проверки задачи 18

`core/tests/sessions_registry.rs` (9 тестов, SQLite; 2 env-gated PG/MySQL
smoke пропускаются без `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`):
миграции/колонки/FK/уникальный индекс; регистрация/идемпотентность/чат
`session`/project/parent/agent_kind/валидация; конкурентная регистрация
(`tokio::join!` → одна запись/один чат); project-binding через hook-контракт
(чужые роли сохраняются, события `project.assigned`, ошибка хука откатывает
source/chat/session/project_chats); валидации/trim/обновление title; bindings
(токен `csb_[0-9a-f]{64}`, только sha256 в БД, Debug redacted, уникальность,
transport/аудит `client_name`/`last_seen_at`/`mcp_session_id`, revoke, Matrix
room+thread, конфликт активной пары и rebind после revoke, transport mismatch,
stdio env mismatch/missing/alias); HTTP per-session/Bearer/global: два токена
разных сессий одного проекта дают разные scope, чужой `session_id` в аргументе
игнорируется, revoke закрывает доступ сразу даже для уже инициализированной
transport-сессии и bearer, ошибки не эхом возвращают токен. В `core/src/cli.rs`
unit-тест `mcp_stdio_invalid_or_revoked_session_env_fails_closed_without_serving`
проверяет fail-closed старт stdio при невалидном и отозванном env без
зависания и без глобальной мутации env.

Проверено (после merge main с задачами 13/14): `cargo test --offline --locked
--test sessions_registry --test schema --test mcp_core --test cli`,
релевантные `--test ai_queue --test ai_summarizer --test plugin_mapper --test
plugins_lifecycle --test demo_plugin --test mcp_plugin_tools --test mcp_projects
--test backfill_jobs`, полные `cargo test --offline --locked --quiet` и
`--features media`, `cargo fmt --all -- --check`, `cargo clippy --offline
--locked --all-targets -- -D warnings`, `cargo check --offline --locked
--no-default-features`. Живые PostgreSQL/MySQL стенды локально не запускались
(env не задан; SQLite-прогон зелёный). Добавлена прямая зависимость
`getrandom = "0.4"` (Cargo.lock уже содержал 0.4.4; +1 строка в секции
`se-memory-core`).

## Не реализовано в задаче 18

Tailer/JSONL-ingest и протокол сжатия (19) реализованы отдельно — см.
[tailer.md](tailer.md) (включая `SessionRegistry::find_session_by_external_any`
для резолва внешнего id в протоколе). Session-tools/recall/notes/checkpoints/
brief/status/summary/project_brief реализованы задачей 20 — см.
[session-mcp.md](session-mcp.md) (`session_note` пишет `session_notes`,
`session_checkpoint`/`session_resume` — `session_checkpoints`,
`session_state.brief_md` пересобирается детерминированно; leases API P2 не
реализованы). Matrix thread-fallback при отсутствии точного thread-binding
по-прежнему не входит (резолв точный: `room_id` + `thread_root_event_id`
или `IS NULL`).
