# Аудит кода: задача 04 — ingest-пайплайн

**Дата:** 2026-12-17 · **Ветка:** `arena/5988e9aa-se-memory` (base `5c0fe72`) · **Статус задачи:** 12/12 чекбоксов.
**Метод:** статическое чтение `core/src/ingest.rs` (1537 строк) и `core/src/hooks.rs` в части вызова pre-commit; прогонов нет.

**Проверено:** `core/src/ingest.rs` целиком (включая `define_ingest_resolvers!`, `reserve_send_*`, ветки `EventKind`), `core/tests/ingest.rs` (4), `core/tests/cs_ingest.rs` (8), `core/tests/hs_shim.rs` (4), `core/tests/hooks.rs` (17, часть — rollback на ingest-пути).

## Вердикт

Пайплайн закрывает M2: нормализация события → резолв source/chat/participant → идемпотентная вставка `events` → проекция `messages` → реакции/вложения → членство → pre-commit хуки в одной транзакции. Всё тройно продублировано макросом под три СУБД (осознанное решение при enum-дизайне), значения нигде не склеиваются в SQL. Идемпотентность CS-транзакций реализована верно по существу: строка `core_send_txns` вставляется **в той же транзакции**, что и событие, поэтому при откате не остаётся «фантомного» event_id.

Найдено 10 замечаний. Главные: redaction не удаляет текст (поиск и плагины продолжают видеть «удалённое»), `chats.chat_id = room_id` вместо ULID нарушает NFR-4, конкурентный ingest первого события чата/участника даёт ошибку вместо идемпотентности.

## Что фактически реализовано

| Требование | Код | Оценка |
|---|---|---|
| `NormalizedEvent`: валидация `event_id/room_id/type/origin_server_ts(int)/sender` | `ingest.rs:60-110` | соответствует |
| Резолв source (`matrix`), chat (`room`), participant по `(source, external_id)` | `ingest.rs:730-845` | см. Н-01/Н-03 |
| `events` — идемпотентная вставка (`FOR UPDATE` MySQL / `ON CONFLICT DO NOTHING`) | `ingest.rs:900-1000` | соответствует, см. Н-04 |
| `messages` — проекция с `msg_type`, `text_body`, reply/thread, edit | `ingest.rs:1040-1200` | соответствует |
| Реакции (`m.reaction`) и членство (`m.room.member` → `chat_participants.role/joined_at/left_at`) | `ingest.rs:1021`, `1231` | соответствует |
| Redaction (`m.room.redaction`) | `ingest.rs:1202-1240` | см. Н-02 |
| Вложения из `core_media_map` (mxc → sha256) | `ingest.rs:700-718`, `1140-1180` | соответствует, с оговоркой |
| Pre-commit хуки в той же tx + rollback | `ingest.rs:568-586`, `hooks.rs:300-390` | соответствует |
| `SendTxn`-идемпотентность для CS API | `ingest.rs:462-565` | соответствует, см. Н-07 |

## Находки

| # | Серьёзность | Где | Суть | Рекомендация |
|---|---|---|---|---|
| Н-01 | Средняя (NFR-4) | `ingest.rs:742-786` | Для чатов `chat_id` = `room_id` (внешний идентификатор), тогда как для source/participant ключ — ULID. Это прямо противоречит NFR-4 («все PK — ULID») и означает: при смене/миграции источника комната тянет за собой идентичность, а `chats.external_id` дублирует PK. | Либо зафиксировать исключение в NFR-4/`.doc/state/schema.md`, либо генерировать ULID и резолвить по `(source_id, external_id)` в отдельном индексе. |
| Н-02 | **Высокая (приватность)** | `ingest.rs:1202-1240` | Redaction ставит `is_deleted = TRUE` и `edit_ts`, но **не очищает** `text_body`, `json` события и FTS-индекс. `search_like`/`search_fts` фильтруют `NOT is_deleted`, однако: (а) плагины читают `core_messages` без такого фильтра (`plugin_api.rs`, `CORE_READ_ONLY_RELATIONS`), (б) FTS-таблица `messages_fts` продолжает хранить текст, (в) `messages.metadata` содержит полный `content`. Пользователь, удаливший сообщение, ожидает удаления, а не флага. | На redaction обнулять `text_body`/`normalized_body`/`metadata` (оставив tombstone), пересчитывать/удалять FTS-строку, а в read-only-view для плагинов добавить `WHERE is_deleted = FALSE` по умолчанию. |
| Н-03 | Средняя | `ingest.rs:780-845` | `resolve_chat`/`resolve_participant` — классический check-then-insert: `SELECT` по natural key, затем `INSERT`. Два параллельных события из новой комнаты (bridge присылает пачку) дадут конфликт PK: для PG/MySQL это `Database`-ошибка наружу, для SQLite — `UNIQUE constraint`. Ретрая/upsert нет. | Использовать `INSERT ... ON CONFLICT DO NOTHING` + повторный `SELECT`, либо `INSERT ... RETURNING` с fallback на выборку при конфликте (как сделано в `reserve_send_*`). |
| Н-04 | Средняя (MySQL) | `ingest.rs:900-1000` | Идемпотентность `events` на MySQL — `SELECT ... FOR UPDATE` + `INSERT` под дефолтным `REPEATABLE READ`: `FOR UPDATE` по отсутствующей строке берёт gap-lock, два параллельных ingest'а разных событий в одну комнату могут войти в дедлок (ошибка 1213) и вернуть 500 вместо ретрая. | Перейти на `INSERT ... ON DUPLICATE KEY UPDATE event_id = event_id` + проверку `affected_rows` (0/1), либо явно ретраить 1213. |
| Н-05 | Средняя | `ingest.rs:1040-1120` | При edit/replacement обновляется `text_body`/`is_edited`, но `metadata` (с `mxc`) и строка `attachments` не пересобираются: если в новой версии появилось/исчезло вложение, `attachments` расходится с `messages.metadata`. | На edit пересчитывать `metadata` и делать upsert/delete `attachments` в той же транзакции. |
| Н-06 | Низкая (перф) | `ingest.rs:1067-1075` | `project_id` вычисляется **отдельным** запросом на каждое сообщение внутри транзакции (N+1): `SELECT project_id FROM project_chats WHERE chat_id = ?`. Для бэкфилла пачки из 1000 событий это +1000 round-trip'ов. | Резолвить `project_id` один раз на `chat_id` в пределах батча (кэш в структуре ingest'а), обновлять при `project.assigned`. |
| Н-07 | Низкая | `ingest.rs:467-566` | `reserve_send_mysql` декодирует nullable `core_send_txns.event_id` в `String` (без `Option`): строка с `event_id = NULL` (такое допускает `repo::insert_send_txn`, `repo.rs:1053`) на повторном запросе даст ошибку декодирования NULL, а не идемпотентный ответ. | Читать `Option<String>` и при NULL возвращать явную ошибку «transaction reserved without event» либо обновлять строку после создания события. |
| Н-08 | Низкая | `ingest.rs:568-586` | Хук-ошибка (`HookError`) конвертируется в откат всей транзакции события, включая `core_send_txns`. Это корректно для CS-идемпотентности, но означает: упавший pre-commit хук делает сообщение невидимым для моста, и мост будет ретраить отправку — при «яд»-хуке (см. `fail_on_text` в `demo_echo`) это бесконечный ретрай клиента. | Возвращать мосту различимый код/`errcode` при rollback хука, чтобы клиент не ретраил, и/или счётчик `core_hook_failures` отдавать в `/health`. |
| Н-09 | Низкая | `ingest.rs:700-718` | `metadata` включает полный `content` (дубль `events.json`), плюс `mxc`; см. Н-10 аудита задачи 03. | Хранить только производные поля. |
| Н-10 | Замечание | `ingest.rs:180-460` | Три копии резолверов и запросов через макрос — при правке одной ветки легко забыть две. Юнит-тестов на сам ingest почти нет: покрытие интеграционное (`tests/ingest_*.rs`). | Добавить «диалектный» тест-матрицу (один сценарий × 3 СУБД) либо property-тест на идемпотентность. |

## Сильные стороны

- Строгая валидация входа: `origin_server_ts` обязан быть целым (никаких «строковых» дат), пустые `type/sender` отбрасываются, `content` по умолчанию `{}`.
- Идемпотентность построена на «вставка ключа в той же транзакции», а не на предварительной проверке — это правильный паттерн, гонки закрываются уникальным индексом.
- Rollback хука реально откатывает и событие, и `messages`, и `attachments` — нет «полусостояний».
- Медиа-вложения берутся из `core_media_map`, т.е. ingest не доверяет клиентскому `mxc` без подтверждённой загрузки.
- Членство обновляется по `m.room.member` с `CASE WHEN` для `joined_at/left_at` — один UPDATE вместо чтения-решения в коде.

## Чем покрыто

`core/src/ingest.rs` — 3 unit-теста (валидация `NormalizedEvent`); `core/tests/ingest.rs` (4), `core/tests/cs_ingest.rs` (8) — события/редактирование/реакции/членство/идемпотентность; `core/tests/hs_shim.rs` (4) — путь через CS API; `core/tests/hooks.rs` (17) — rollback pre-commit.

## Пробелы проверки

- Гонки Н-03/Н-04 статически очевидны, но не воспроизводились (нет БД).
- Объём БД после redaction/edit на реальных данных не измерялся.

## Приоритетные действия

1. Н-02 — redaction должен удалять текст (это ещё и требование приватности, а не только «чистоты»).
2. Н-03 — идемпотентные резолверы чата/участника.
3. Н-04 — MySQL-путь без gap-lock/дедлоков.
4. Н-05/Н-06 — консистентность attachments и N+1 по `project_id`.
