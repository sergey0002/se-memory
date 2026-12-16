# 18 — Сессионный слой БД и привязка сессии

**Этап:** M4.5 · **Порядок:** 18 · **Зависит от:** 03, 15, 17 · **Блокирует:** 19, 20

## Цель

Таблицы §3.1 «Бесконечных сессий» и серверная привязка MCP-сессии вне tool-вызовов: MCP-протокол identity не несёт (факт из §0 источника), поэтому изоляция — токеном/комнатой на стороне сервера, никогда аргументом модели.

## Вход

- `.doc/Бесконечные сессии.txt` §1 (варианты A–E), §3.1 (DDL); выводы задачи 17; таблицы ядра (03); скоуп-фильтр MCP (15)

## Работы

- [ ] Миграции: `agent_sessions`, `session_bindings`, `compaction_events` (поля по расширенному варианту источника: + `model`, `prompt_hash` — summary это указатель на покрытый диапазон, не замена архива), `session_state` (+ `open_questions` TEXT JSON — секция brief’а), **`session_notes`** (append-only: `kind` decision|constraint|todo|artifact|warning, `pinned`, `evidence` JSON-массив event_id, `supersedes`, `created_by` agent|hook|user|plugin), **`session_checkpoints`** (`parent_checkpoint_id`, `trigger` pre_compact|tool_boundary|manual|crash_recovery|hook, `covered_to_event_id`, `state_json`, `token_estimate`), **`summary_nodes`** (`scope_type` session|project|chat, `scope_id`, `level`, `from/to_event_id`, `body`, `token_count`, `model`, `prompt_hash`), **`session_leases`** (P2: `project_id, resource` file|task|branch|issue, `expires_at` — только таблица здесь, API в 20 как stretch), **`core_file_cursors`** (`source_id, path, device, inode, offset, last_uuid, updated_at` — персистентное место курсоров tailer’а, аудит A5; живёт в ядре, от опционального модуля kv не зависит); `messages.token_count`, `messages.salience`, `messages.normalized_body` (значение по умолчанию 0/NULL, заполнение — 19/20)
- [ ] Сессия = `chats(chat_type='session')`, `agent_sessions.chat_id` FK; поля harness/cwd/repo/branch/model/лимиты окна/status/timestamps, `parent_session_id` для субагентов/sidechains, `agent_kind` main|subagent|reviewer|worker (скоупы own/subtree/project — задача 20)
- [ ] Регистрация сессии core API (внутренний): создать/найти по внешнему id источника, привязка к проекту (`project_id`), идемпотентность по `(harness, external session id)`
- [ ] Bindings: генерация токена привязки, хранение только `token_hash`, transport (`matrix|http|stdio`), аудит `mcp_session_id` + `client_name` (из `initialize.clientInfo` — только телеметрия, не скоуп), отзыв (`revoked_at`), `last_seen_at` обновляется на вызовах; уникальный индекс по `token_hash`. Каждый MCP-вызов авторизуется токеном привязки и получает скоуп автоматически — клиент/агент session_id не передаёт
- [ ] Разрешение скоупа на входе MCP HTTP: токен из per-session endpoint (вариант B) или `CHATSINK_SESSION_ID`, выданная лаунчером/env (вариант C) → `session_id` сервером; для Matrix-источника — `room_id` (вариант A). Выбор по источнику — из отчёта задачи 17
- [ ] Явный запрет: `session_id` из аргументов tool-вызовов не используется для авторизации/изоляции (только как hint там, где это безопасно); тест на подмену

## Не входит

Tailer и протокол сжатия (19), session-MCP-tools (20), сборка `session_state.brief_md` (20).

## Приёмка

- [ ] Два токена разных сессий одного проекта видят разные скоупы в MCP; отзыв токена закрывает доступ сразу
- [ ] Попытка передать чужой `session_id` аргументом не расширяет доступ
- [ ] Миграции применяются на трёх драйверах (03); повторная регистрация той же сессии не плодит дублей

## Проверка

```bash
cargo test --quiet --test sessions_registry
```
