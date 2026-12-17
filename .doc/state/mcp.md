# MCP-сервер и core tools (задача 15, M4)

**Обновлено:** 2026-12-17, ветка `feat/15-mcp-core`.
Фактическое состояние; контракт — `.doc/plan/se-memory/tasks/15-mcp-core-tools.md`,
ТЗ §15.

## Транспорт и безопасность

- Официальный Rust SDK **`rmcp` 3.13.0** (crate `rmcp`; features
  `macros`, `server`, `transport-io`, `transport-streamable-http-server`;
  `default-features = false`). Код лежит в `core/src/mcp/` и включается
  Cargo-фичей **`mcp`** (входит в default; при `--no-default-features`
  команда `mcp`, HTTP-транспорт и сами tools не компилируются).
- **stdio**: CLI-подкоманда `se-memory mcp [--config config.yaml]`.
  Подключает/мигрирует выбранную БД, поднимает `ChatSinkMcp::run_stdio` на
  `rmcp::transport::stdio()`. Bearer для stdio не требуется; выход по EOF
  stdin с кодом 0, ошибки конфига/БД/инициализации — stderr и код 1.
- **Streamable HTTP**: `core/src/mcp/http.rs::router(pool, token)` монтирует
  `StreamableHttpService` (rmcp, `LocalSessionManager`, `json_response = true`)
  на `/mcp`; в `serve` отдельный axum listener связывается на
  `server.bind:server.mcp_port` (bind по умолчанию `127.0.0.1`, NFR-6) в том
  же tokio runtime и вместе с Matrix CS/HS-shim роутером на
  `server.appservice_port`.
- **Bearer**: HTTP-роутер требует `Authorization: Bearer <token>` на каждом
  запросе; отсутствующий/неверный/не-Bearer заголовок получает `401` с
  `WWW-Authenticate: Bearer` до попадания в MCP-сервис. Токен берётся только
  из env-переменной, имя которой задаёт `server.mcp_bearer_env` (дефолт
  `CHATSINK_MCP_TOKEN`), и сравнивается без записи в лог/БД; пустой токен
  считается отсутствующим.
- **Поведение `serve` без токена**: если рантайм-модуль `modules.mcp` включён
  (дефолт `true`), отсутствие/пустота env-переменной с bearer — явная ошибка
  конфигурации старта (stderr, код 1), безопасный fail-closed по NFR-6.
  `modules.mcp: false` намеренно отключает HTTP MCP listener (токен тогда не
  требуется); stdio-команда `mcp` работает без токена. `serve` также
  регистрирует Ctrl-C обработчик до стартовой строки лога, чтобы тесты и
  клиенты не гонялись с сигналом остановки.
- Инструменты зарегистрированы через `#[tool_router]`/`#[tool]` с
  `read_only_hint = true`, `destructive_hint = false`,
  `idempotent_hint = true`, `open_world_hint = false`, описаниями и JSON
  schema аргументов (schemars). Ответ инструмента — компактный JSON в одном
  text-content блоке (`serde_json::to_string`), без `structuredContent` и
  обёрток; ошибки аргументов/БД возвращаются как MCP tool error (`isError`),
  не как паника.

## Core tools v1 (read-only, 10 шт.)

Лимиты всегда применяются и обрезаются (значения выше потолка клампятся;
`< 1` → 1), не падают. Время — `origin_server_ts` в мс, фильтры дат
включительные. Удалённые сообщения (`is_deleted`) исключены из всех выдач;
секреты/`metadata`/`config` и содержимое файлов не отдаются.

| Tool | Параметры | Компактный ответ и лимиты |
|---|---|---|
| `list_projects` | `status?` | JSON-массив `{id, name, status, counts:{chats, sources, messages}}`; counts по `project_chats`/`project_sources`, messages без удалённых. |
| `list_sources` | `project_id?` | JSON-массив `{id, type, name, coverage:{chats, cursors, jobs}}`; фильтр проекта через `project_sources`. |
| `list_chats` | `project_id?`, `source_id?`, `type?` (`chat_type`), `cursor?`, `limit?` ≤ 50 (дефолт 50) | `{chats:[{id, source, title, type, last_ts, msg_count}], next_cursor?}`; порядок `last_activity_ts DESC, chat_id DESC`, курсор `ts:chat_id`. |
| `get_messages` | `chat_id?`, `project_id?`, `from_ts?`/`from`, `to_ts?`/`to`, `sender_id?`, `cursor?`, `limit?` ≤ 100 (дефолт 100), `fields?` | `{messages:[...], next_cursor?}`; порядок `origin_server_ts ASC, event_id ASC`, курсор `ts:event_id`; `fields` — массив или строка через запятую, дефолт `id,chat,ts,sender,text,reply_to,attachments`, дополнительно `thread,type,edited,provenance,project`; вложения — только `{id, sha256, filename, role, mime, size}`. |
| `search_messages` | `query`, `project_id?`, `chat_id?`, `from?`/`from_ts`, `to?`/`to_ts`, `limit?` ≤ 50 (дефолт 50) | `{hits:[{id, chat, ts, snippet, score}], fallback}`; `snippet` ±120 символов вокруг совпадения строится приложением (`repo::snippet`) из `text_body`; `fallback=true` при использовании LIKE-fallback (FTS ошибка/пустой результат); порядок — backend score. |
| `get_context` | `event_id`, `before?` ≤ 50 (дефолт 10), `after?` ≤ 50 (дефолт 10) | `{messages:[...]}` — окно того же `chat_id` по `(origin_server_ts, event_id)` включая сам anchor, хронологически; удалённый/отсутствующий anchor → tool error. |
| `get_thread` | `event_id`, `limit?` ≤ 100 (дефолт 100) | `{root, messages:[...]}`; цепочка `reply_to_event_id` до корня + сообщения `thread_root_id`/reply-потомки BFS, сортировка по `(ts, id)`, удалённые исключены, `limit` ограничивает выдачу. |
| `get_coverage` | `source_id?`, `chat_id?` | `{status:{queued, running, done, failed, paused}, chats:[{id, source, cursor, last_ts}], jobs:[{id, source, chat, status, from_ts, to_ts, cursor, stats, created_at, updated_at}], gaps:[]}`; `status` — счётчики `core_backfill_jobs`, `chats` — `chats.backfill_cursor`; пустые фильтры/отсутствие записей дают нули и пустые массивы; `gaps` пока всегда `[]` (задача 21). `stats` парсится как JSON, при ошибке — строка. |
| `list_participants` | `chat_id`, `limit?` ≤ 100 (дефолт 100) | JSON-массив `{id, name, username, bot, role}` из `chat_participants JOIN participants`, порядок `participant_id`. |
| `get_chat_info` | `chat_id` | `{id, source, title, type, topic, archived, last_ts, msg_count, participant_count, cursor, projects}`; `projects` — id из `project_chats`; неизвестный чат → tool error. |

Курсор канонически `"<origin_server_ts>:<id>"` (id может содержать `:`),
также принимается JSON-объект `{ts|origin_server_ts, id|event_id|chat_id}`.

## Интеграция с хранилищем и поиском

- `core/src/mcp/store.rs` — параметризованные read-only SQL-примитивы для
  SQLite/PostgreSQL/MySQL (диалектные плейсхолдеры, без интерполяции
  значений, NFR-5). Проектный фильтр везде идёт через
  `EXISTS (project_chats ...)` (корректно и для multi-project, не зависит от
  денормализованного `messages.project_id`).
- `repo.rs`: `SearchProvider` расширен `search_scored(query, &SearchFilters) ->
  SearchOutcome { matches: Vec<SearchMatch{event_id, score}>, fallback }`;
  старый `SearchProvider::search` сохранён (дефолтная реализация
  `search_scored` для внешних провайдеров). Фактические FTS/LIKE запросы
  исключают `is_deleted`, поддерживают `chat_id`, `project_id` через
  `project_chats` и `from_ts`/`to_ts`; `Hit`/сниппет для старого API
  сохранены. `normalized_body` пока отсутствует в схеме (задача 19 ещё не
  реализована), поэтому сниппет берётся из `text_body`.
- `get_context`/`get_thread`/`get_messages` используют общий `message_json`
  с проекцией `fields` и метаданными вложений из `attachments JOIN files`.

## Тесты

- `core/tests/mcp_core.rs` (SQLite, всегда): фикстура из 2 источников, 2
  проектов, 3 чатов, участников, сообщений (включая deleted, одинаковые
  timestamps, тред, длинный русский текст, Jira-подобный чат), вложения,
  `core_backfill_jobs`. Покрыты все 10 tools, фильтры project/source/type/date/
  sender, курсоры без пропусков/дублей, `fields`, вложения/секреты,
  русский FTS + ±120 сниппет, LIKE-fallback с пометкой, окно `get_context`,
  reply/thread-цепочка, coverage с пустыми статусами, клампы лимитов на
  55 чатах/105 сообщениях, HTTP 401 без/неверного/Basic bearer и 200
  initialize/notifications/tools/list/tools/call/ошибки аргументов.
- `tests/cli.rs` (default feature `mcp`): реальный бинарь `se-memory mcp`
  через stdio pipes отвечает на `initialize`/`tools/list` (10 tools)/`tools/call`
  и выходит 0 по EOF; `serve` smoke задаёт `CHATSINK_MCP_TOKEN`; отдельные
  unit-тесты CLI проверяют `mcp --help`, отсутствие конфига и отказ `serve`
  без bearer-env.
- Unit-тесты `core/src/mcp/http.rs` и `mcp/tools.rs`: парсинг bearer,
  constant-time сравнение, курсоры (включая JSON/ошибки), клампы лимитов,
  `fields` (валидация и десериализация массива/строки).
- Полный прогон после задачи 15: `cargo test --workspace` — **230** тестов
  (148 unit core + 82 интеграционных); `--no-default-features` — **213**
  (без `mcp`-unit, `mcp_core` и CLI-теста stdio);
  `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check` зелёные.

## Что НЕ реализовано

- `get_project_stats` и проектные plugin MCP-tools, реестр plugin-tools —
  задача 16.
- Session-tools (`session_*`, `project_recall`, `project_brief`) — задача 20.
- `semantic_search`, graph tools — задача 24.
- `normalized_body`-выборка для сниппетов сессионных сообщений — задача 19
  (до неё используется `text_body`).
- Наполнение `gaps` в `get_coverage` — задача 21 (сейчас пустой массив).
- Отдельные MCP-фильтры/статистика вклада и проектные агрегаты — задача 16;
  проектная фильтрация core tools из §15 уже реализована в задаче 15.
