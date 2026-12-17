# 18 — Сессионный слой БД и привязка сессии

**Этап:** M4.5 · **Порядок:** 18 · **Зависит от:** 03, 15, 17 · **Блокирует:** 19, 20

## Цель

Таблицы §3.1 «Бесконечных сессий» и серверная привязка MCP-сессии вне tool-вызовов: MCP-протокол identity не несёт (факт из §0 источника), поэтому изоляция — токеном/комнатой на стороне сервера, никогда аргументом модели.

## Вход

- `.doc/Бесконечные сессии.txt` §1 (варианты A–E), §3.1 (DDL); выводы задачи 17; таблицы ядра (03); скоуп-фильтр MCP (15)

## Работы

- [x] Миграции: `agent_sessions`, `session_bindings`, `compaction_events` (поля по расширенному варианту источника: + `model`, `prompt_hash` — summary это указатель на покрытый диапазон, не замена архива), `session_state` (+ `open_questions` TEXT JSON — секция brief’а), **`session_notes`** (append-only: `kind` decision|constraint|todo|artifact|warning, `pinned`, `evidence` JSON-массив event_id, `supersedes`, `created_by` agent|hook|user|plugin), **`session_checkpoints`** (`parent_checkpoint_id`, `trigger` pre_compact|tool_boundary|manual|crash_recovery|hook, `covered_to_event_id`, `state_json`, `token_estimate`), **`summary_nodes`** (`scope_type` session|project|chat, `scope_id`, `level`, `from/to_event_id`, `body`, `token_count`, `model`, `prompt_hash`), **`session_leases`** (P2: `project_id, resource` file|task|branch|issue, `expires_at` — только таблица здесь, API в 20 как stretch), **`core_file_cursors`** (`source_id, path, device, inode, offset, last_uuid, updated_at` — персистентное место курсоров tailer’а, аудит A5; живёт в ядре, от опционального модуля kv не зависит); `messages.token_count`, `messages.salience`, `messages.normalized_body` (значение по умолчанию 0/NULL, заполнение — 19/20)
- [x] Сессия = `chats(chat_type='session')`, `agent_sessions.chat_id` FK; поля harness/cwd/repo/branch/model/лимиты окна/status/timestamps, `parent_session_id` для субагентов/sidechains, `agent_kind` main|subagent|reviewer|worker (скоупы own/subtree/project — задача 20)
- [x] Регистрация сессии core API (внутренний): создать/найти по внешнему id источника, привязка к проекту (`project_id`), идемпотентность по `(harness, external session id)`
- [x] Bindings: генерация токена привязки, хранение только `token_hash`, transport (`matrix|http|stdio`), аудит `mcp_session_id` + `client_name` (из `initialize.clientInfo` — только телеметрия, не скоуп), отзыв (`revoked_at`), `last_seen_at` обновляется на вызовах; уникальный индекс по `token_hash`. Каждый MCP-вызов авторизуется токеном привязки и получает скоуп автоматически — клиент/агент session_id не передаёт
- [x] Разрешение скоупа на входе MCP HTTP: токен из per-session endpoint (вариант B) или `CHATSINK_SESSION_ID`, выданная лаунчером/env (вариант C) → `session_id` сервером; для Matrix-источника — `room_id` (вариант A). Выбор по источнику — из отчёта задачи 17
- [x] Явный запрет: `session_id` из аргументов tool-вызовов не используется для авторизации/изоляции (только как hint там, где это безопасно); тест на подмену

## Не входит

Tailer и протокол сжатия (19), session-MCP-tools (20), сборка `session_state.brief_md` (20).

## Приёмка

- [x] Два токена разных сессий одного проекта видят разные скоупы в MCP; отзыв токена закрывает доступ сразу
- [x] Попытка передать чужой `session_id` аргументом не расширяет доступ
- [x] Миграции применяются на трёх драйверах (03); повторная регистрация той же сессии не плодит дублей

## Проверка

```bash
cargo test --quiet --test sessions_registry
```

**Итог (2026-12-17, `feat/18-sessions`, ревью-доработки + merge main 7fa5ad0):** реализовано в `core/src/sessions.rs`, `core/migrations/common/0005_common_session_memory.sql`, `core/src/mcp/{http,server}.rs`, `core/src/cli.rs`; тесты — `core/tests/sessions_registry.rs` (SQLite + env-gated PG/MySQL smoke), `core/tests/schema.rs` обновлён на 6 миграций (после merge main: 0001–0005 common + sqlite FTS)/35 таблиц. Выбор привязки по задаче 17: Claude Code — B (`/mcp/s/{token}` и bearer binding token) + C (`CHATSINK_SESSION_ID` + `CHATSINK_SESSION_TOKEN`), Matrix — A (`resolve_matrix(room_id, thread_root)`), токен хранится только как sha256; скоуп резолвится сервером на каждом запросе/вызове, `session_id` из аргументов игнорируется (`session_whoami`). Проверено: `cargo test --offline --locked --test sessions_registry --test schema --test mcp_core --test cli`, `cargo fmt --all -- --check`, `cargo clippy --offline --locked --all-targets -- -D warnings`, `cargo check --offline --locked --no-default-features`. Подробности — `.doc/state/sessions.md`. Ревью-доработки: миграция перенумерована в `0005` после `0003`/`0004` задач 13; `CreatedBinding` Debug редактирует токен; `register` выполняется в одной TX (SQLite `BEGIN IMMEDIATE`) с переиспользованием контракта `ProjectRepository`/pre-commit `project.assigned`, сохранением чужих ролей `project_chats` и откатом при ошибке хука; валидации/trim VARCHAR-полей/лимитов и обновление `title`; матричные bindings отклоняют конфликт активной пары `(room_id, thread_root_event_id)` (`BindingConflict`), аутентификация ограничена транспортом (`http`/`stdio`, matrix-токен не принимается bearer/stdio env); добавлены тесты конкурентной регистрации, hook/rollback, валидаций, Debug/формата токена, transport mismatch и CLI fail-closed stdio-env; long-lived SSE GET ограничение задокументировано в `.doc/state/sessions.md`. Отклонения от буквального DDL: колонка `trigger` в `compaction_events`/`session_checkpoints` названа `trigger_kind` (`TRIGGER` зарезервирован в MySQL), `core_file_cursors.offset` — `byte_offset` (`OFFSET` reserved в PostgreSQL); как `cursor`→`job_cursor` в задаче 03/21.
