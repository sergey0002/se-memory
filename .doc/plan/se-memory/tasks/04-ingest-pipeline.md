# 04 — Ingest-пайплайн: единая точка записи

**Этап:** M1 · **Порядок:** 4 · **Зависит от:** 03 · **Блокирует:** 05, 08, 15, 19, 21, 22

## Цель

`ingest(events, provenance)` — единственный путь записи в ядро для live/backfill/import (FR-1.4): нормализация события → upsert участников/чатов → `events` (сырой JSON) + проекция `messages` → правки/удаления → дедуп. Реализует §8.1 ТЗ без HTTP-части.

## Вход

- ТЗ §8.1 (алгоритм), §8.3 (контракт импортёров), FR-1.3…FR-1.6, FR-3.3

## Работы

- [x] `NormalizedEvent {chat, sender, type, ts, json}` на ruma-типах: парсинг Matrix-событий (`m.room.message`, `m.room.member`, `m.replace`, `m.room.redaction`, реакции)
- [x] Upsert `chats`/`participants`/`chat_participants` по state-событиям; участники-призраки создаются при первом сообщении
- [x] `events` INSERT с `ON CONFLICT(event_id) DO NOTHING` (dialect из задачи 02); сырой JSON — источник истины. **Inserted-факт обязателен дальше:** результат вставки (RETURNING/rowcount по диалекту) определяет, делается ли проекция ниже, — иначе повтор события с новым txnId даст PK-violation в `messages`, ROLLBACK и бесконечный ретрай моста («ядовитый» цикл из внешней ревизии X-S1)
- [x] Проекция `m.room.message` → `messages` — **идемпотентно** (X-S1): вставляется только если `events`-строка реально вставлена этим вызовом, либо сама с `ON CONFLICT(event_id) DO NOTHING`; `text_body` из `content.body`, для эдитов — из `m.new_content`; `m.replace` → UPDATE (`is_edited`, `edit_ts`) построчно существующей проекции (нет оригинала — no-op, не ошибка); redaction → soft-delete `is_deleted`; история правок остаётся в `events`. Out-of-order edit (X-M6): эдит раньше оригинала в проекции теряется (no-op), но сохраняется в `events` — поведение «последний пришедший выигрывает» задокументировано здесь как ограничение v1, пересборка проекции из events — вне MVP
- [x] `reply_to_event_id`, `thread_root_id`, `msg_type` (text/image/file/…), `provenance`, `metadata` JSON; `project_id` fast-path при одной привязке чата (при второй привязке fast-path обязан обнуляться по правилу задачи 16 — ingest не должен оставлять ложное единственное значение)
- [x] Медиа (X-S2, X-S6): upload-first, очереди скачивания входящих медиа нет. `mxc://` фиксируется в metadata/`events.json`; если mxc уже есть в `core_media_map` (файл к этому моменту в CAS — мост загружает его нашим upload’ом из задачи 06 до события), ingest резолвит mxc→sha256 и вставляет строку `attachments` в той же TX (FK `sha256 → files` строгий, плейсхолдерной строки со статусом не заводим). Если mxc в карте нет (внешняя федерация — вне v1) — только metadata, без attachment
- [x] Интерфейс хуков на границах TX (аудит B1) — трейт `HookDispatcher` с конкретными сигнатурами, от которых зависит sink (05): `pre_commit(&self, tx: &mut HookTx<'_>, events: &[NormalizedEvent]) -> Result<HookOutcome, HookError>` (вызывается внутри TX батча; `HookError` от хендлера с `on_error=rollback` означает «откатить TX и вернуть ошибку вызывающему») и `post_commit(&self, events: &[NormalizedEvent])` (снаружи TX, ошибки не пробрасываются). Полная реализация (реестр, таймауты, аудит) — задача 08 подменяет реализацию, сигнатуры не трогает
- [x] Детерминированный `event_id` для импорта: `import:{source}:{external_id}` (спецификация для задач 19/22)

## Не входит

HTTP-эндпоинты sink (05), shim и media upload (06), FTS-триггеры уже есть (03).

## Приёмка

- [x] Тест: батч из 3 событий (member, message, reply) → events=3, messages=2, цепочка reply цела
- [x] Повтор того же батча → новых строк нет; эдит меняет текст и ставит `is_edited`; redaction скрывает из проекции, но событие остаётся в `events`
- [x] Тот же `event_id` новым батчем (новый txnId) → ни дублей, ни ошибок, ни ретрай-цикла (X-S1); `m.replace` без оригинала → no-op без ошибки, событие в `events` есть (X-M6)
- [x] Один батч = одна TX: сбой на середине не оставляет частичной записи

> Отклонения: вместо `ruma` применён `serde_json::Value` с валидацией Matrix envelope и сохранением полного raw JSON; вместо сигнатуры с абстрактным `&mut Tx` хуки используют публичный async trait `HookDispatcher`/`HookTx<'_>` — enum над активным sqlx-соединением транзакции (`Sqlite`/`Postgres`/`MySql`) с `dialect()`, `execute(sql) -> Result<(), sqlx::Error>` и типизированными запросами через match по вариантам. Это не «чистый доменный» API: `HookTx` публично содержит sqlx-соединения и возвращает `sqlx::Error`; `pre_commit` вызывается внутри транзакции батча, `post_commit` — после commit. Обоснование и детали — `.doc/state/ingest.md`.

## Проверка

```bash
cargo test --quiet --test ingest
# диагностика по свежему коду: rust-analyzer set_workspace + diagnostics src/** (см. ruststek.md)
```
