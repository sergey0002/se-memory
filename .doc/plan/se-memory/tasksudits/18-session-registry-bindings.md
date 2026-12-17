# Аудит кода: задача 18 — реестр сессий и привязки

**Дата:** 2026-12-17 · **Ветка:** `arena/5988e9aa-se-memory` (base `5c0fe72`) · **Статус задачи:** 9/9 чекбоксов.
**Метод:** статическое чтение `core/src/sessions.rs` (1736 строк), `core/migrations/common/0005_*`, `core/src/mcp/http.rs` (middleware), `core/tests/sessions_registry.rs` (9 тестов); прогонов нет.

**Проверено:** `sessions.rs` целиком (`SessionInfo`, `SessionScope`, `TokenSource`, `SessionRegistry::{register,create_binding,authenticate_*,verify_binding,revoke_*,resolve_matrix,record_client_name}`), `0005_common_session_memory.sql`, `mcp/http.rs:60-180`, `core/tests/sessions_registry.rs`.

## Вердикт

Реестр реализован по варианту B из задачи 17: сессия агента (`agent_sessions`) отделена от привязок (`session_bindings`), токен — `csb_` + 32 байта CSPRNG, в БД только SHA-256, каждый HTTP-запрос проверяет `revoked_at` и `transport`, `last_seen_at` обновляется. `register` идёт в транзакции (на SQLite — `BEGIN IMMEDIATE`), идентичность сессии — `(harness, external_session_id)`, что соответствует выводу «Claude Code: session_id из хука».

Найдено 8 замечаний. Два существенных: схема `agent_sessions` запрещает больше одной сессии на чат (`UNIQUE(chat_id)`), что противоречит решению «Matrix: room + thread root»; уникальность Matrix-привязки обеспечивается check-then-insert без уникального индекса, т.е. гонка даёт две активные привязки на один тред.

## Что фактически реализовано

| Требование | Код | Оценка |
|---|---|---|
| `agent_sessions` (harness, external_session_id, chat_id, project_id, parent, status) | `0005:11-34` | соответствует, см. Н-01 |
| `register` идемпотентно по `(harness, external_session_id)` | `sessions.rs:1141-1185` | соответствует |
| `session_bindings` (transport matrix/http/stdio, room/thread, token_hash, revoked_at) | `0005:36-53` | соответствует |
| Генерация токена `csb_` + 32 байта, хранение SHA-256 | `sessions.rs:703-713` | соответствует |
| Валидация полей (`room_id` обязателен для matrix; запрещён для остальных) | `sessions.rs:1235-1260` | соответствует |
| Конфликт активной Matrix-привязки → `BindingConflict` | `sessions.rs:1261-1330` | см. Н-02 |
| `authenticate_token_for_transport` (revoked + transport) | `sessions.rs:1485-1520` | соответствует |
| HTTP-middleware: `/mcp/s/{token}`, `Authorization: Bearer`, 401 | `mcp/http.rs:60-125` | соответствует |
| `verify_binding`/`scope_for_active_binding` обновляют `last_seen_at` | `sessions.rs:1547-1580` | см. Н-03 |
| Отзыв привязки/токена | `sessions.rs:1453-1477` | см. Н-04 |
| `SessionScope::from_lookup`/`from_process_env` (stdio) | `sessions.rs:414-470` | соответствует |

## Находки

| # | Серьёзность | Где | Суть | Рекомендация |
|---|---|---|---|---|
| Н-01 | **Высокая (дизайн)** | `0005:25` (`UNIQUE (chat_id)`) | Одна сессия на чат. Но решение задачи 17: для тредовых сессий идентичность = `room_id` + `thread_root_event_id`, а Matrix-треды — норма (Hermes/OpenClaw создают тред на ответ). Второй тред в том же чате не сможет зарегистрировать сессию (unique violation) — вариант A фактически ограничен «одна сессия на комнату». | Добавить `thread_root_event_id` в `agent_sessions` и уникальность `(chat_id, thread_root_event_id)` вместо `UNIQUE(chat_id)`; в `session_bindings` — уникальный индекс по `(room_id, thread_root_event_id)` для неотозванных. |
| Н-02 | Средняя | `sessions.rs:1261-1330` | Проверка «нет активной Matrix-привязки для room/thread» — `SELECT`, затем `INSERT`, без уникального индекса в БД. Два параллельных `create_binding` (bridge-рестарт, два процесса) оба проходят проверку → две активные привязки на один тред. `resolve_matrix` вернёт «какую-то» (LIMIT 1 без `ORDER BY`), т.е. матрица-событие может уйти не в ту сессию. | Уникальный частичный индекс (`WHERE revoked_at IS NULL`) на `(transport, room_id, thread_root_event_id)` — SQLite/PG поддерживают частичные индексы; для MySQL — генерируемая колонка `active_key` + UNIQUE (как сделано в `core_ai_tasks.active_batch_key`). |
| Н-03 | Средняя (перф) | `sessions.rs:1568`, `1519-1545` | Каждый аутентифицированный запрос делает **UPDATE** `last_seen_at` (и, для HTTP, `mcp_session_id`): два write'а на запрос. На SQLite (один писатель) MCP-трафик сериализуется с ingest; на PG/MySQL — лишний WAL/binlog на каждый tool call. | Обновлять `last_seen_at` не чаще, чем раз в N секунд (например, если `last_seen_at < now - 30s`), либо писать асинхронно батчами. |
| Н-04 | Средняя (гигиена) | `0005:36-53`; `sessions.rs:1453-1477` | У токена нет срока жизни: поля `expires_at` нет, ротации нет (только ручной `revoke`). Токен, однажды выданный Claude Code, живёт до явного отзыва; утечка `~/.claude.json` = постоянный доступ. | Добавить `expires_at` (например, 30 дней) + `POST /sessions/{id}/rotate`; в `authenticate_*` проверять и срок. |
| Н-05 | Низкая | `sessions.rs` (`register`) | `status` сессии (`active`) нигде не переводится в `ended`; `ended_at` не заполняется — нет операции «закрыть сессию». Таблица растёт, `find_session_by_chat` может вернуть завершённую. | Добавить `end_session` (по хуку `SessionEnd` у Claude Code) и учитывать `status` в выдачах/скоупах. |
| Н-06 | Низкая | `mcp/http.rs:60-95` | Middleware не сверяет присланный `mcp-session-id` с сохранённым в привязке — значение просто перезаписывается (`sessions.rs:1530`). Практического захвата сессии нет (ID — ULID с 80 битами энтропии), но контракт «сессия ↔ привязка» не проверяется, а неверный ID даёт 404 от rmcp вместо понятной 401/409. | При несовпадении — отвечать `409` с телом «session id does not match binding»; или не хранить `mcp_session_id` вовсе, если он не используется для авторизации. |
| Н-07 | Низкая | `sessions.rs:1442-1470` (`revoke_*`) | Отзыв не проверяет, что привязка принадлежит текущей сессии/тенанту (метод принимает только `binding_id`); если CLI/будущий HTTP-эндпоинт отдаст его наружу, возможен отзыв «чужой» привязки при знании ID. Сейчас вызывается только из CLI-кода, поэтому риск низкий. | Принять `session_id` вторым аргументом и проверять принадлежность. |
| Н-08 | Замечание | `core/tests/sessions_registry.rs` (9 тестов) | Покрыты register/binding/auth/revoke/scope; нет теста на «второй тред в том же чате» (Н-01) и на конкурентный `create_binding` (Н-02). Unit-тестов в `sessions.rs` — 0 при 1736 строках. | Добавить эти два кейса; вынести чистые функции (`hash_binding_token`, `normalize_optional`, `truncate_chars`) в unit-тесты. |

## Сильные стороны

- Токен нигде не хранится в открытом виде: только SHA-256, сравнение — через БД по индексу; в логи не попадает (это явно оговорено в `mcp/http.rs`).
- `authenticate_token_for_transport` учитывает **и** `revoked_at`, **и** `transport`, поэтому токен привязки `stdio` нельзя использовать по HTTP.
- `SessionScope` собирается только из БД/transport-состояния; `SessionScope::from_lookup`/`from_process_env` — единственные «внешние» источники, и они явно помечены.
- Валидация входных полей строгая: `room_id`/`thread_root_event_id` разрешены только для `matrix`, длины ограничены `MAX_ID_CHARS`.
- `register` идемпотентен по `(harness, external_session_id)`: переподключение агента не создаёт дублей сессий.
- `ServerState`/`TokenSource` разделяют «что мы знаем о сессии» и «откуда взялся токен» — удобно для диагностики.

## Чем покрыто

`core/tests/sessions_registry.rs` — 9 интеграционных тестов (register/idempotency, bindings matrix/http/stdio, ошибки, revoke, scope, last_seen).

## Пробелы проверки

- Реальный Claude Code с `--mcp-config` не подключался; проверка варианта B ограничена тестами.
- Конкурентный `create_binding` не воспроизводился.

## Приоритетные действия

1. Н-01 — тредовые сессии невозможны при текущей схеме (это блокирует основной сценарий Matrix A).
2. Н-02 — частичный уникальный индекс на активные привязки.
3. Н-04 — срок жизни и ротация токена.
4. Н-03 — не писать `last_seen_at` на каждый запрос.
