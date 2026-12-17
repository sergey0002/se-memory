# Сессионный слой: реестр, bindings и MCP scope (задача 18, M4.5)

**Обновлено:** 2026-12-17, ветка `feat/18-sessions`.
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/18-session-registry-bindings.md`,
источник — `.doc/Бесконечные сессии.txt` §1/§3.1 и отчёт задачи 17.

## Миграция `0003_common_session_memory.sql`

Портативная common-миграция (SQLite/PostgreSQL/MySQL) идёт после
`0001`/`0002`, до backend-FTS:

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
  `session_checkpoints` (`parent_checkpoint_id`, `trigger_kind` (в исходном DDL `trigger`; переименовано, т.к. `TRIGGER` зарезервирован в MySQL — аналогично `job_cursor`),
  `covered_to_event_id`, `state_json`, `token_estimate`),
  `summary_nodes` (`scope_type|scope_id`, `level`, диапазон событий,
  `body/token_count/model/prompt_hash`), `session_leases` (только таблица;
  API — задача 20), `core_file_cursors` (`source_id,path,device,inode,
  byte_offset` (в исходном DDL `offset`; `OFFSET` — reserved в PostgreSQL),
  `last_uuid,updated_at` — персистентные курсоры tailer’а, аудит A5;
  ядро, без зависимости от optional `kv`).
- `messages`: `token_count INTEGER NOT NULL DEFAULT 0`, `salience REAL`,
  `normalized_body TEXT` (заполнение — задачи 19/20; существующие
  вставки/чтения используют дефолты).

Тест `core/tests/schema.rs` обновлён на 4 применения миграций и 35 таблиц;
`core/tests/sessions_registry.rs` проверяет таблицы/колонки/FK/уникальный
индекс и повторный no-op.

## `core/src/sessions.rs` — API реестра и bindings

Модуль `se_memory_core::sessions` (всегда доступен, без feature-гейта):

- `SessionRegistry::register(RegisterSession)` — создать/найти сессию по
  `(harness, external_session_id)`. Первая регистрация создаёт синтетический
  source `sessions:<harness>` и `chats(chat_type='session')` с
  `external_id = external_session_id`, пишет `agent_sessions` и при
  `project_id` — привязку `project_chats(role='session')` с пересчётом
  `messages.project_id` по правилу B4. Повторная регистрация возвращает те же
  `session_id`/`chat_id`, обновляя переданные поля (COALESCE для
  optional-полей); гонка сходится через `ON CONFLICT DO NOTHING` /
  `ON DUPLICATE KEY UPDATE` и повторное чтение. Валидируются harness (ASCII
  `[A-Za-z0-9_.-]`, до 64), `external_session_id`, `agent_kind`, наличие
  проекта и родителя. `get_session`, `find_session_by_external`,
  `find_session_by_chat`.
- `create_binding(CreateBinding)` — проверяет сессию/transport, генерирует
  CSPRNG-токен `csb_<64 hex>` (`getrandom` 0.4, 32 random bytes), сохраняет
  только `sha256(token)` (hex) в `token_hash`; `binding_id` и стартовый
  `mcp_session_id` — ULID. Возвращает plaintext-токен один раз
  (`CreatedBinding { binding, token }`). Для `transport=matrix` обязателен
  `room_id` и опциональный `thread_root_event_id`; `room_id` запрещён для
  `http|stdio`.
- `get_binding`, `find_binding_by_token_hash`, `list_bindings_for_session`,
  `revoke_binding` (идемпотентно ставит `revoked_at`), `revoke_token`.
- `authenticate_token` / `authenticate_http_token` — поиск по `token_hash`,
  отказ при `revoked_at IS NOT NULL` (`SessionError::BindingRevoked`),
  обновление `last_seen_at`; HTTP-вариант дополнительно пишет
  `mcp_session_id` из заголовка `Mcp-Session-Id` (аудит). `verify_binding`
  перепроверяет binding по id на каждом tool-вызове.
- `record_client_name` — сохраняет `initialize.clientInfo.name` в
  `client_name` только как телеметрию (скоуп не зависит).
- `resolve_matrix(room_id, thread_root_event_id)` — вариант A: поиск
  активного matrix-binding по точному `room_id` + `thread_root_event_id`
  (`IS NULL` для комнатной сессии), обновление `last_seen_at`, возврат
  `SessionScope`.
- `SessionScope` — серверный скоуп `{session_id, chat_id, project_id,
  parent_session_id, harness, agent_kind, status, binding_id, transport}`.
  Никогда не строится из аргументов tool-вызовов.
- `StdioSessionEnv` — вариант C: читает `CHATSINK_SESSION_ID` и
  `CHATSINK_SESSION_TOKEN` (алиас `CHATSINK_SESSION_BINDING_TOKEN`); при
  заданном env требует токен, аутентифицирует его по `session_bindings` и
  сверяет `session_id` (`SessionMismatch`/`MissingSessionToken`/отзыв).
  Пустой env — скоупа нет. `Debug` редактирует токен.

## MCP транспорт и изоляция (задачи 15 + 18)

- Глобальный `/mcp`: прежний `Authorization: Bearer <server-token>` (в т.ч.
  пустой/timing-safe) работает без session scope. Дополнительно на `/mcp`
  принимается binding-токен в bearer — он даёт серверный `SessionScope`.
- Per-session HTTP (вариант B): `/mcp/s/{binding_token}` (и `/mcp/s` с
  binding-токеном в bearer). Middleware `require_session_binding` на каждом
  HTTP-запросе вычисляет `sha256`, ищет активный binding, отклоняет
  unknown/revoked с `401` (`WWW-Authenticate: Bearer`), обновляет
  `last_seen_at`/`mcp_session_id` и кладёт `SessionScope` в extensions
  запроса (доступен tools через `http::request::Parts`).
- stdio (вариант C): `se-memory mcp` читает `CHATSINK_SESSION_ID` +
  `CHATSINK_SESSION_TOKEN`; невалидный/неполный/отозванный env — ошибка
  старта (код 1, fail-closed); без env поведение задачи 15 не меняется.
  На каждом `initialize`/`tools/list`/`tools/call` сервер заново
  аутентифицирует binding-токен (отзыв закрывает доступ сразу).
- `ChatSinkMcp::resolve_scope` для HTTP перепроверяет binding по id
  (revoked → ошибка) и для stdio — `StdioSessionEnv::resolve` на каждом
  вызове. Токены и путь `/mcp/s/{token}` не логируются и не попадают в
  ответы об ошибках.
- Добавлен минимальный read-only tool `session_whoami` (12-й core tool):
  возвращает `{bound, scope:{...}, binding:{binding_id, transport}}` по
  серверному binding-токену; аргумент `session_id` в схеме помечен как
  игнорируемый hint и никогда не используется. Глобальный bearer/stdio без
  env возвращают `{bound:false, scope:null}`. Полные session-tools
  (`session_brief`, `session_recall`, ..., запись notes/checkpoints) — задача 20.

## Проверки задачи 18

`core/tests/sessions_registry.rs` (6 тестов, SQLite; 2 env-gated PG/MySQL
smoke пропускаются без `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`):
миграции/колонки/FK/уникальный индекс; регистрация/идемпотентность/чат
`session`/project/parent/agent_kind/валидация; bindings (токен→только hash,
уникальность, transport/judit `client_name`/`last_seen_at`/`mcp_session_id`,
revoke, Matrix room+thread, stdio env mismatch/missing/alias); HTTP
per-session/Bearer/global: два токена разных сессий одного проекта дают
разные scope, чужой `session_id` в аргументе игнорируется, revoke закрывает
доступ сразу даже для уже инициализированной transport-сессии и bearer,
ошибки не эхом возвращают токен. Проверено: `cargo test --offline --locked
--test sessions_registry --test schema --test mcp_core --test cli`,
`cargo fmt --all -- --check`, `cargo clippy --offline --locked --all-targets
-- -D warnings`, `cargo check --offline --locked --no-default-features`.
Живые PostgreSQL/MySQL стенды локально не запускались (env не задан;
SQLite-прогон зелёный). Добавлена прямая зависимость `getrandom = "0.4"`
(Cargo.lock уже содержал 0.4.4; +1 строка в секции `se-memory-core`).

## Не реализовано в задаче 18

Tailer/JSONL-ingest и протокол сжатия (19), session-tools/recall/notes/
checkpoints/leases API и сборка `session_state.brief_md` (20), Matrix
thread-fallback при отсутствии точного thread-binding (резолв точный:
`room_id` + `thread_root_event_id` или `IS NULL`).
