# MCP-сервер, core tools, проекты, plugin-tools и session scope (задачи 15–16, 18, M4)

**Обновлено:** 2026-12-18, задачи 15–16 + 18 (сессионные bindings/scope) + 20 (session/project MCP tools) + 24 (`semantic_search` и `use_vectors` в recall; 23 core tools), ветка `feat/24-semantic-graph`.
Фактическое состояние; контракты — `.doc/plan/se-memory/tasks/15-mcp-core-tools.md`
и `16-projects-stats-plugin-tools.md`, ТЗ §13.2/§15.

## Транспорт и безопасность

- Официальный Rust SDK **`rmcp` 3.13.0** (features `macros`, `server`,
  `transport-io`, `transport-streamable-http-server`; `default-features =
  false`). Код — `core/src/mcp/`, включается Cargo-фичей **`mcp`** (default;
  при `--no-default-features` команда `mcp`, HTTP-транспорт и tools не
  компилируются).
- **stdio**: `se-memory mcp [--config config.yaml]` подключает/мигрирует БД,
  загружает enabled-плагины (`PluginLoader::load_enabled`, их declarative
  MCP-tools попадают в общий `PluginToolRegistry`) и поднимает
  `ChatSinkMcp::run_stdio_with_registry_and_stdio` на
  `rmcp::transport::stdio()`. Без env скоуп сессии отсутствует; если
  лаунчер задал variant C (`CHATSINK_SESSION_ID` + `CHATSINK_SESSION_TOKEN`,
  алиас `CHATSINK_SESSION_BINDING_TOKEN`), токен привязки проверяется при
  старте и заново на каждом `initialize`/`tools/list`/`tools/call` (отзыв
  закрывает доступ сразу; невалидный/неполный env — ошибка старта, код 1).
  Bearer для stdio не нужен; EOF stdin → код 0, ошибки конфига/БД/плагинов/
  инициализации → stderr и код 1.
- **Streamable HTTP**: `core/src/mcp/http.rs`:
  `router(pool, token)` (пустой registry, для core-only тестов) и
  `router_with_registry(pool, token, registry)`; `serve` использует второй и
  передаёт registry от `PluginLoader`. `StreamableHttpService` (rmcp,
  `LocalSessionManager`, `json_response = true`) смонтирован на `/mcp`;
  listener — `server.bind:server.mcp_port` (по умолчанию `127.0.0.1`, NFR-6).
- **Session bindings (задача 18)**: `GET/POST/DELETE /mcp` с прежним
  серверным bearer работает без session scope; binding-токен в bearer на
  `/mcp` дополнительно даёт серверный `SessionScope`. Per-session endpoint
  (вариант B) — `/mcp/s/{binding_token}` и `/mcp/s` (токен в bearer): на
  каждом запросе middleware ищет `sha256(token)` в `session_bindings`,
  отклоняет unknown/revoked с `401`, обновляет `last_seen_at` и
  `mcp_session_id` (заголовок `Mcp-Session-Id`, аудит), кладёт
  `SessionScope` в extensions; `initialize` записывает `clientInfo.name` в
  `client_name` (телеметрия, не скоуп). `session_id` из аргументов
  tool-вызовов никогда не участвует в авторизации; токены не логируются.
  Аутентификация ограничена транспортом: HTTP/Bearer принимает только
  `http`-binding, stdio env — только `stdio`, matrix-токен не принимается
  bearer/stdio (`401`/`TransportMismatch`). Matrix (вариант A) —
  `SessionRegistry::resolve_matrix(room_id, thread_root_event_id)` для
  будущего ingest; активная пара `(room_id, thread_root_event_id)`
  уникальна (`BindingConflict` до явного revoke). Отзыв действует на каждом
  HTTP-запросе (следующий запрос/вызов — `401`) и каждом stdio-вызове; уже
  открытый фоновый SSE GET-поток не принудительно закрывается middleware
  (честное ограничение, push-notifications в задаче 18 нет). Подробности —
  [sessions.md](sessions.md).
- **Bearer**: HTTP требует `Authorization: Bearer <token>` на каждом запросе;
  отсутствующий/неверный/не-Bearer → `401` с `WWW-Authenticate: Bearer` до
  MCP-сервиса. Токен берётся из env `server.mcp_bearer_env` (дефолт
  `CHATSINK_MCP_TOKEN`) и сравнивается constant-time.
- **`serve` без токена**: при `modules.mcp=true` (дефолт) отсутствие/пустая
  env — ошибка конфигурации старта (stderr, код 1, fail-closed); при
  `modules.mcp=false` HTTP MCP listener не монтируется. stdio работает без
  токена. Ctrl-C обрабатывается до стартовой строки лога.
- Core tools зарегистрированы через `#[tool_router]`/`#[tool]` с
  `read_only_hint=true`, `destructive_hint=false`, `idempotent_hint=true`,
  `open_world_hint=false`, описаниями и JSON schema аргументов (schemars).
  `ChatSinkMcp` реализует `ServerHandler::{list_tools,call_tool,get_tool}` вручную:
  core-роутер + динамический `PluginToolRegistry` (plugin tools получают
  те же read-only аннотации, `inputSchema` из параметров YAML, описание и
  обязательный `limit`). Ответ — компактный JSON в одном text-content блоке
  (`serde_json::to_string`), без `structuredContent`/обёрток; ошибки
  аргументов/БД/плагина возвращаются как MCP tool error (`isError`), не паника.

## Core tools (23 шт.: 21 read-only + 2 write session tools; см. также задачи 20 и 24)

Лимиты всегда применяются и обрезаются (выше потолка — кламп; `< 1` → 1).
Время — `origin_server_ts` в мс, фильтры дат включительные. Удалённые
сообщения (`is_deleted`) исключены из всех выдач; секреты/`metadata`/`config`
и содержимое файлов не отдаются.

| Tool | Параметры | Компактный ответ и лимиты |
|---|---|---|
| `list_projects` | `status?` | JSON-массив `{id, name, status, counts:{chats, sources, messages}}`; counts по `project_chats`/`project_sources`, messages без удалённых. |
| `list_sources` | `project_id?` | JSON-массив `{id, type, name, coverage:{chats, cursors, jobs}}`; фильтр проекта через `project_sources`. |
| `list_chats` | `project_id?`, `source_id?`, `type?` (`chat_type`), `cursor?`, `limit?` ≤ 50 (дефолт 50) | `{chats:[{id, source, title, type, last_ts, msg_count}], next_cursor?}`; порядок `last_activity_ts DESC, chat_id DESC`, курсор `ts:chat_id`. |
| `get_messages` | `chat_id?`, `project_id?`, `from_ts?`/`from`, `to_ts?`/`to`, `sender_id?`, `cursor?`, `limit?` ≤ 100 (дефолт 100), `fields?` | `{messages:[...], next_cursor?}`; порядок `origin_server_ts ASC, event_id ASC`, курсор `ts:event_id`; `fields` — массив или строка через запятую, дефолт `id,chat,ts,sender,text,reply_to,attachments`, дополнительно `thread,type,edited,provenance,project`; вложения — только `{id, sha256, filename, role, mime, size}`. |
| `search_messages` | `query`, `project_id?`, `chat_id?`, `from?`/`from_ts`, `to?`/`to_ts`, `limit?` ≤ 50 (дефолт 50) | `{hits:[{id, chat, ts, snippet, score}], fallback}`; `snippet` ±120 символов вокруг совпадения строится приложением (`repo::snippet`) из `text_body`; `fallback=true` при LIKE-fallback (FTS ошибка/пустой результат); порядок — backend score. |
| `get_context` | `event_id`, `project_id?`, `before?` ≤ 50 (дефолт 10), `after?` ≤ 50 (дефолт 10) | `{messages:[...]}` — окно того же `chat_id` по `(origin_server_ts, event_id)` включая anchor, хронологически; удалённый/отсутствующий anchor или anchor не в проекте → tool error. |
| `get_thread` | `event_id`, `project_id?`, `limit?` ≤ 100 (дефолт 100) | `{root, messages:[...]}`; цепочка `reply_to_event_id` до корня + сообщения `thread_root_id`/reply-потомки BFS, сортировка по `(ts,id)`, удалённые исключены, `limit` ограничивает выдачу; anchor не в проекте → tool error; при `project_id` сообщения-предки/корень из чата вне проекта отбрасываются (кросс-чатовые ссылки не протекают, root откатывается к вершине цепочки). |
| `get_project_stats` | `project_id`, `from?`/`from_ts`, `to?`/`to_ts` | `{project_id, totals:{messages, chars, first_ts, last_ts}, participants:[{id, name, username, messages, chars, first_ts, last_ts, facts, decisions, tasks}], top_chats:[{id, source, title, messages, chars, first_ts, last_ts}]}`; базовый SQL §13.2, только не удалённые, даты включительно, `chars` в символах (`length(text)` SQLite/PG, `CHAR_LENGTH` MySQL), `participants` по `messages DESC, participant_id`, `top_chats` — топ-10 по `messages DESC, chat_id`; multi-project чат учитывается в каждом связанном проекте; пустой проект → нули/пустые массивы. `facts`/`decisions`/`tasks` — аддитивный вклад knowledge_extractor (задача 27, через `authored` relations + `event_ts`-фильтр) только при установленном и enabled плагине; без плагина/таблиц или при disabled — нули, базовый SQL не меняется. |
| `get_coverage` | `source_id?`, `chat_id?`, `project_id?` | `{status:{queued, running, done, failed, paused}, chats:[{id, source, cursor, last_ts}], jobs:[{id, source, chat, status, from_ts, to_ts, cursor, stats, created_at, updated_at}], gaps:[]}`; `status` — счётчики `core_backfill_jobs`; с `project_id` чаты фильтруются через `project_chats`, джобы — по чату проекта или source в `project_sources` (для job без chat); `gaps` остаётся `[]` (наполнение поля не входило в задачу 21, см. [backfill.md](backfill.md)). |
| `list_participants` | `chat_id`, `project_id?`, `limit?` ≤ 100 (дефолт 100) | JSON-массив `{id, name, username, bot, role}` из `chat_participants JOIN participants`, порядок `participant_id`; при `project_id` чат должен быть в проекте (иначе `[]`). |
| `get_chat_info` | `chat_id`, `project_id?` | `{id, source, title, type, topic, archived, last_ts, msg_count, participant_count, cursor, projects}`; `projects` — id из `project_chats`; неизвестный чат/не в проекте → tool error. |
| `session_whoami` | `session_id?` (игнорируемый hint) | `{bound, scope:{session_id, chat_id, project_id, parent_session_id, harness, agent_kind, status}, binding:{binding_id, transport}}`; скоуп берётся только из binding-токена HTTP/stdio env, без привязки — `{bound:false, scope:null}`. Минимальный introspection задачи 18, полные session-tools — задача 20. |
| `semantic_search` (задача 24, модуль) | `query`, `project_id?`, `chat_id?`, `k?` ≤ 20 (дефолт 10), `use_vectors?` | `{query, normalized_query, mode:"hybrid"|"fts_fallback", vector_fallback, fallback_reason?, k, rrf_k, fts_fallback, hits:[{event_id, chat_id, project_id, ts, score, source:"fts"|"vector"|"both", fts_rank?, vector_rank?, vector_score?, snippet}]}`; нормализация lowercase/ё→е/стоп-слова (+ FTS-варианты `е↔ё` при промахе), гибрид FTS BM25 + vector kNN (VectorStore 23) и RRF `1/(60+rank)` с дедупом по `event_id`; фильтры project/chat/deleted в SQL (chat_ids allow-list и для vector scope); при выключенном/недоступном векторе, пустом индексе (`empty_index`), нулевых vector-кандидатах (`no_vector_hits`) или ошибке embeddings — FTS-выдача без ошибки с `mode="fts_fallback"`; сниппет ≤ 240 символов, полный текст не отдаётся; read-only hints. Подробности — [semantic-graph.md](semantic-graph.md). |

Курсор канонически `"<origin_server_ts>:<id>"` (id может содержать `:`),
также принимается JSON-объект `{ts|origin_server_ts, id|event_id|chat_id}`.
`project_id` у всех списочных/оконных tools опционален; без него поведение
прежнее. Проектные фильтры используют авторитетный
`EXISTS (SELECT 1 FROM project_chats ...)` / `JOIN project_chats`, поэтому
корректны для single- и multi-project чатов и не зависят от ручного SQL.

## Проектные привязки и fast-path `messages.project_id` (задача 16)

- `core/src/projects.rs` (`se_memory_core::projects`):
  `ProjectRepository::{assign_chat, unassign_chat, assign_source,
  unassign_source, assign_participant, unassign_participant}` — транзакционные
  upsert/delete в `project_chats`/`project_sources`/`project_participants`
  (SQLite/PG/MySQL, параметризовано) с опциональным `HookEngine`: в той же TX
  эмитится pre-commit `project.assigned` (`{project_id, chat_id?|source_id?|
  participant_id?}`). Ошибка хука откатывает привязку.
- Пересчёт (аудит B4): `recalculate_chat_messages(pool, chat_id)` и
  `recalculate_chat_messages_in_tx(&mut HookTx, chat_id)` читают
  `project_chats` чата и одной `UPDATE messages SET project_id = ? WHERE
  chat_id = ?` ставят единственный project_id либо NULL при 0/2+ привязках.
  Вызывается в TX `assign_chat`/`unassign_chat`, а `HookEngine::dispatch_pre_commit`
  дополнительно пересчитывает чат по любого `project.assigned` (до
  подписчиков), поэтому fast-path не устаревает и при прямой вставке
  `project_chats` + событии хука. Ingest (04) по-прежнему ставит
  `messages.project_id` только при единственной привязке чата.
- `repo::list_messages` project-фильтр переведён с `project_id = ?` на
  `EXISTS (SELECT 1 FROM project_chats ...)`; остальные read-side фильтры
  (MCP store, FTS/LIKE `SearchFilters`) уже использовали `project_chats`.
- Открытый вопрос §21.4 закрыт решением «оставляем JOIN через
  `project_chats`; `message_projects` не материализуем» (подробнее в
  `.doc/plan/se-memory/tasks/16-projects-stats-plugin-tools.md`); замер на
  синтетике 10M+ — задача 28.

## Plugin MCP-tools (задача 16)

- `core/src/plugin_tools.rs` (`se_memory_core::plugin_tools`):
  manifest `mcp_tools: [{name, handler}]` (задача 09) → `mcp/<tool>.yaml`:
  ```yaml
  name: demo_echo_get_seen
  description: ...
  sql: |
    SELECT ... FROM demo_echo_seen_messages
    WHERE (:chat_id IS NULL OR chat_id = :chat_id)
    ORDER BY created_at DESC, event_id ASC
    LIMIT :limit
  params:
    chat_id: {type: string, required: false, description: ...}
    limit: {type: integer, default: 20, max: 100}
  response: {type: array, items: {...}}   # JSON Schema ответа
  ```
  `params` — типы `string|integer|boolean`, `required`, `description`,
  `default`, `min`/`max`; `limit` обязателен (integer с `max` 1..=1000,
  `min` по умолчанию 1, `min ≤ max`), отсутствующий лимит получает
  `default` или `clamp(20, min, max)`, а для `required: true` без `default`
  отсутствие — ошибка; явный `limit < min` — ошибка валидации, явный
  `limit > max` — кламп к `max` (безопасный потолок), `<1` при min=1 —
  ошибка; `inputSchema` отражает `minimum`/`maximum`/`default`/`required`.
  Другие integer проверяются по `min`/`max`; неизвестные аргументы — ошибка.
  `response` компилируется `jsonschema` и валидируется на каждом ответе.
- Валидация при загрузке схемы (`load_plugin_tools`/`validate_plugin_tools`
  вызываются из `plugins.rs::validate_plugin_files` на load/install/upgrade/
  enable/load_enabled, до DDL): YAML с `deny_unknown_fields`, имя совпадает с
  manifest, непустые description/sql, запрещены `{`/`}`/`${`-интерполяция
  значений, SQL проверяется `TemplateQuery::prepare` для всех трёх диалектов
  (named `:placeholders`, один SELECT/WITH, whitelist `manifest.tables`,
  без positional `?`/`$N`, без модифицирующих стейтментов/`;`), требуется
  внешний `LIMIT`, и AST `query.limit` должен быть именно named-placeholder
  `:limit`: `limit_placeholder() == Some("limit")`; `LIMIT :other`,
  `LIMIT :limit + :other`, литерал и иные выражения отклоняются. Имена,
  совпадающие с core tools (`CORE_TOOL_NAMES`), отклоняются при
  load/validate через `PluginError::DuplicateMcpTool`; ошибки схемы →
  `PluginError::InvalidSchema`.
- Исполнение — только шаблонный движок задачи 10: `QueryScope::for_plugin`
  с `manifest.tables` (без project scope core-отношения недоступны),
  `TemplateQuery::prepare/execute`; значения только bind-параметрами, один
  SELECT; свой SQL-синтаксис не вводился. Движок расширен минимально:
  `TemplateQuery::{placeholders, has_limit, limit_placeholder}`,
  `ApiError::{ResponseSchema, DuplicateTool}`; `ValidatedTemplate` извлекает
  имя placeholder'а прямо из AST `query.limit` (исходный шаблон парсится
  sqlparser), поэтому `:other` в LIMIT не обходится наличием `:limit` в
  SELECT/WHERE.
- `PluginToolRegistry` (`Arc<RwLock<...>>`) общий у `PluginLoader`
  (`with_tool_registry`/`tool_registry()`, `PluginLoader::mcp_tools()` теперь
  возвращает manifest-declarations из него) и MCP-сервера: `install`/
  `enable`/`load_enabled`/`upgrade` регистрируют tool, `disable`/`uninstall`
  удаляют; изменения видны в `tools/list`/`tools/call` без перезапуска.
  `PluginLoader` делает preflight (`prepare_registration`) до любых побочных
  эффектов install/enable/upgrade: загрузка/проверка tool, `preflight_plugin`
  в registry (дубликат между плагинами или имя core tool),
  построение/проверка hook-хендлеров; конфликт → `PluginError::DuplicateMcpTool`
  до DDL/`enabled=true`/миграций upgrade, старые БД/хуки/registry не
  меняются. `apply_registration` обновляет registry первым (ошибка не меняет
  старую запись) и затем непадающими операциями заменяет хуки; свой старый
  tool того же плагина при upgrade не конфликт и заменяется, успешный upgrade
  сохраняет новый tool/хуки. Tool только read-only (`read_only_hint=true`),
  имена в `tools/list` + `tools/call`; ответ — JSON-массив строк шаблона.
- Демо-тул: `plugins/demo_echo/manifest.yaml` дополнен `mcp_tools:
  demo_echo_get_seen` (`mcp/demo_echo_get_seen.yaml`), читает только
  `demo_echo_seen_messages` (`chat_id?`, `limit ≤ 100`). Каталог остаётся
  data-only.

## Jira plugin-tool `get_issue` и единая лента (задача 26)

- `plugins/jira_connector/mcp/get_issue.yaml` (`name: get_issue`) регистрируется
  в `PluginToolRegistry` при install/enable плагина и исчезает при
  disable/uninstall (как `demo_echo_get_seen`); параметры `issue_key`
  (required), `limit` (default 50, max 200). Один декларативный
  `TemplateQuery` SELECT по своим таблицам `jira_connector_issues` LEFT JOIN
  `jira_connector_comments` возвращает компактный JSON-массив строк: свойства
  issue + по строке на комментарий (без нового движка/JSON-агрегации; при
  отсутствии комментариев одна строка с `null`-полями комментария).
- Единая лента проекта: `get_messages(project_id=...)` через `project_chats`
  возвращает TG-сообщения и Jira-сообщения (`chat_type='issue'`,
  `msg_type=comment|system|file`) в хронологии без спец-кода ядра; изменения
  MCP/store не требовались. Детали — [jira.md](jira.md).

## Интеграция с хранилищем и поиском

- `core/src/mcp/store.rs` — параметризованные read-only SQL-примитивы для
  SQLite/PostgreSQL/MySQL (диалектные плейсхолдеры, без интерполяции
  значений, NFR-5). Включает `get_project_stats`, `chat_in_project`,
  `list_participants`/`list_coverage_chats`/`list_backfill_jobs` с project-
  фильтром и `chars`-выражение диалекта.
- `repo.rs`: `SearchProvider::search_scored(query, &SearchFilters) ->
  SearchOutcome { matches, fallback }`; старый `search` сохранён. FTS/LIKE
  исключают `is_deleted`, поддерживают `chat_id`, `project_id` через
  `project_chats`, `from_ts`/`to_ts`; `normalized_body` пока нет (задача 19),
  сниппет из `text_body`.
- `get_context`/`get_thread`/`get_messages` используют общий `message_json`
  с проекцией `fields` и метаданными вложений из `attachments JOIN files`.

## Тесты и проверки (задача 16)

- `core/tests/mcp_core.rs` (SQLite, 7 тестов): фикстура 2 источников/2
  проектов/3 чатов, все 12 core tools (список/HTTP проверяют состав),
  фильтры/курсоры/`fields`/вложения/секреты/русский FTS/±120 сниппет/LIKE
  fallback/окно/тред/coverage/клампы лимитов/HTTP 401/200/ошибки аргументов.
- `core/tests/mcp_projects.rs` (SQLite, 6 тестов): единая лента TG+импорт по
  `project_id` и пустой фильтр другого проекта; все core-фильтры project
  (`list_sources/list_chats/get_messages/search_messages` + legacy
  `SearchProvider`, `get_context/get_thread/list_participants/get_chat_info/
  get_coverage`, включая jobs и `project_sources`-fallback для chatless job);
  пересчёт single→multi→single→none через `ProjectRepository`, событие
  `project.assigned` (в т.ч. прямой SQL + hook TX), source/participant
  bindings; `get_project_stats` против ручного SQL: `chars` в символах на
  кириллице, deleted/date-фильтры, точные границы `from`/`to` и `from > to`,
  топ-чаты (вкл. cap 10 при 12 чатах), multi-project-семантика, пустой
  проект; `get_thread` с project-фильтром отбрасывает кросс-чатовые
  reply/root-ссылки вне проекта; бюджет ответа `get_context`/`get_messages`
  ≤ 16 КиБ на фикстуре с limit 5/окном 11.
- `core/tests/mcp_plugin_tools.rs` (7 тестов): `demo_echo_get_seen` в
  `tools/list` (read-only hints, description, inputSchema limit max), вызов
  через `tools/call` (2 строки, limit 1, кламп 999), ошибка неверных
  аргументов, исчезновение после `disable`, возврат после `enable`,
  исчезновение после `uninstall`; отказ при загрузке схемы для
  `${id}`-интерполяции, `LIMIT :other`/`LIMIT :limit + :other`/литерала,
  отсутствующего/слишком большого `limit.max`, не-integer limit, чужой
  таблицы и positional `?`; семантика `limit` (`min`/`max`/`default`/
  `required`, ошибка ниже min, кламп выше max); отказ имени core tool
  (`get_messages`) при load/validate; дубликат tool между плагинами на
  install/enable без DDL/`enabled`/хуков/registry-изменений; конфликт
  upgrade сохраняет старую версию/миграции/хуки/старый tool, успешный
  upgrade заменяет tool и применяет миграцию.
- `tests/cli.rs` (12 тестов): реальный бинарь `se-memory mcp` по stdio
  отвечает `initialize`/`tools/list` (23 core tool после задач 20/24)/`tools/call`,
  выходит 0 по EOF; `serve` smoke с bearer.
- `core/tests/plugins_lifecycle.rs` (24) и `core/tests/demo_plugin.rs` (6)
  проходят; fixture mcp-tool обновлён под обязательный YAML-формат.
- Проверено после доработок ревью: `cargo test --offline --locked --test
  mcp_projects --test mcp_plugin_tools` — 13/13; `--test mcp_core --test
  plugins_lifecycle --test demo_plugin` — 37/37; `--test cli` — 12/12;
  `cargo fmt --all -- --check`; `cargo clippy --offline --locked --all-targets
  -- -D warnings`; `cargo check --offline --locked --no-default-features`.
  Ранее также прогонялись `--features media` для пары mcp_projects/
  mcp_plugin_tools (после доработок ревью media-прогон не повторялся).
  Живые PostgreSQL/MySQL ветки новых SQL-функций (`get_project_stats`,
  пересчёт, project-фильтры) автоматическими тестами не покрывались — только
  SQLite; полноценный workspace-прогон/coverage в рамках задачи не запускался.

## Session MCP tools (задача 20)

Полные session/project tools и движок — в `core/src/session_mcp.rs` и
[session-mcp.md](session-mcp.md). `tools/list` = 23 core tool (12 из
15/16/18 + 10 session/project из 20 + `semantic_search` из 24); `list_tools/call_tool/get_tool`
обрабатывают session/project tools поверх `resolve_scope` (bindings 18),
`semantic_search` зарегистрирован через `#[tool]` и читает опциональный
`semantic_retriever` (`ChatSinkMcp::with_semantic_retriever`, HTTP
`router_with_registry_session_tools_ai_and_semantic`); write tools
(`session_note`/`session_checkpoint`) имеют `readOnlyHint=false`, остальные
read-only. `SessionToolsConfig` (`config.session_tools`, defaults/caps:
recall 6000, cap 25000, brief max 2000, snippet 500/expand 1200, окно
summary 40 и т.д.) пробрасывается в `ChatSinkMcp` через stdio/HTTP
(`router_with_registry_session_tools_and_ai`, `run_stdio_with_registry_stdio_and_config`),
а `SummaryAiContext` (очередь 13 + plugins_dir) — в HTTP/stdio/session-protocol/tailer
для AI-пути `summary_nodes` (при disabled AI — детерминированный `model=NULL`).
`plugin_tools::CORE_TOOL_NAMES` расширен всеми новыми именами, включая
`semantic_search` (задача 24). `session_*`
без session scope возвращают MCP tool error; `project_*` доступны
session-bound в пределах своего project и global bearer с явным
`project_id`. Тесты `core/tests/session_mcp.rs` (21 + 2 ignored-бенча, включая
3 AI-lifecycle теста с mock-endpoint/воркером) покрывают изоляцию (включая
notes/checkpoint/status/resume и сиблингов), строгий бюджет/нижнюю границу,
ranking/diversity/salience, expand, summary_nodes (AI и deterministic,
invalid JSON retry→failed, дедуп/upsert, overview), status/gaps
(per-compaction precompact и session-specific cursor), notes/checkpoints,
latency/RAM; детали замеров — [session-mcp.md](session-mcp.md).

## Что НЕ реализовано

- Session-tools реализованы задачей 20 ([session-mcp.md](session-mcp.md)); leases P2 (`session_lease_*`) не реализованы; AI-путь summary_nodes через очередь 13 подключён (результат сохраняется в `summary_nodes`), при disabled AI — детерминированный fallback.
- `semantic_search` и `use_vectors` в `session_recall`/`project_recall`
  реализованы задачей 24 ([semantic-graph.md](semantic-graph.md)); plugin
  tools `get_facts`/`graph_neighbors` knowledge_extractor реализованы задачей
  27 ([knowledge-extractor.md](knowledge-extractor.md)); отдельного core MCP
  tool поверх core `SqlGraphStore` в v1 нет (публичный Rust API).
- `normalized_body`-выборка для сниппетов сессионных сообщений — задача 19
  (до неё используется `text_body`).
- Наполнение `gaps` в `get_coverage` остаётся `[]` (задача 21 реализовала jobs/курсоры и cron gap-fill, но поле ответа не расширяла; см. [backfill.md](backfill.md)).
- Замер §21.4 выполнен задачей 28 (`.doc/state/release-hardening.md`): 20k
  сообщений/20 чатов × 2 проекта — страница JOIN 17.7 мс vs materialized
  18.9 мс, COUNT 85.6 vs 15.7 мс, материализация 135 мс; **оставляем JOIN
  через `project_chats`**, `message_projects` не материализуем в v1.
- Запись привязок к проектам через UI/CLI не входит в v1; доступны
  `ProjectRepository` и прямой SQL (+ хук `project.assigned`).


## Поиск и нормализация (задача 19)

`search_messages` через `SearchProvider` и `mcp/store.rs::get_message_search_body`
использует `COALESCE(NULLIF(normalized_body,''), text_body)` для поиска и
сниппета: нормализованные tailer-сообщения индексируются по
`messages.normalized_body` (FTS-миграции `00000002_*`), полный текст остаётся в
`events.json`/`text_body`; выкинутый tool-noise не находится ни FTS, ни LIKE
fallback. Сессионные MCP-tools (`session_brief`/`session_recall`/`session_status`) реализованы задачей 20 —
см. [session-mcp.md](session-mcp.md); HTTP-протокол сжатия и hook-подсказка
монтируются на `api_port` — см. [tailer.md](tailer.md).

## Knowledge plugin tools и stats (задача 27)

- `plugins/knowledge_extractor/mcp/get_facts.yaml` и `graph_neighbors.yaml`
  подключаются к общему `PluginToolRegistry` при install/enable и исчезают
  из `tools/list`/`tools/call` после disable/uninstall. `get_facts`:
  `project_id` required, `domain_id?`, обязательный `limit` max 100 (без него
  ошибка, выше — кламп), компактные строки фактов с доменом/evidence/автором,
  текст обрезан `SUBSTR(...,1,500)`. `graph_neighbors`: `entity` required,
  `project_id?`, `depth` 1..2 (иначе ошибка валидации), `limit` default 20
  max 100; рекурсивный CTE (`WITH RECURSIVE reach`) по SQL
  `knowledge_extractor_relations` с `MIN(reach.depth)+1`, без graph-модуля;
  при включённом graph core `relations` — проекция, но tool читает SQL
  plugin-таблицу (источник истины) и даёт те же рёбра. Оба read-only
  (`readOnlyHint=true`), SQL — только named bind-параметры. Детали/тесты —
  [knowledge-extractor.md](knowledge-extractor.md).
- `get_project_stats` обогащает участников полями `facts/decisions/tasks`
  (см. таблицу инструментов и [knowledge-extractor.md](knowledge-extractor.md));
  `mcp_projects` проверяет нули без плагина, `knowledge_extractor` — реальный
  вклад и disabled-политику. `knowledge_plugin_active` требует наличия всех
  четырёх таблиц плагина и `enabled=TRUE`: partial install с отсутствующей
  таблицей даёт нули stats без SQL-ошибки, а plugin-tool `get_facts`/
  `graph_neighbors` возвращает MCP tool error (не паникует).
