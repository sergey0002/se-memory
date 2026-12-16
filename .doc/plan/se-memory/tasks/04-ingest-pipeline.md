# 04 — Ingest-пайплайн: единая точка записи

**Этап:** M1 · **Порядок:** 4 · **Зависит от:** 03 · **Блокирует:** 05, 08, 15, 19, 21, 22

## Цель

`ingest(events, provenance)` — единственный путь записи в ядро для live/backfill/import (FR-1.4): нормализация события → upsert участников/чатов → `events` (сырой JSON) + проекция `messages` → правки/удаления → дедуп. Реализует §8.1 ТЗ без HTTP-части.

## Вход

- ТЗ §8.1 (алгоритм), §8.3 (контракт импортёров), FR-1.3…FR-1.6, FR-3.3

## Работы

- [ ] `NormalizedEvent {chat, sender, type, ts, json}` на ruma-типах: парсинг Matrix-событий (`m.room.message`, `m.room.member`, `m.replace`, `m.room.redaction`, реакции)
- [ ] Upsert `chats`/`participants`/`chat_participants` по state-событиям; участники-призраки создаются при первом сообщении
- [ ] `events` INSERT с `ON CONFLICT(event_id) DO NOTHING` (dialect из задачи 02); сырой JSON — источник истины
- [ ] Проекция `m.room.message` → `messages`: `text_body` из `content.body`, для эдитов — из `m.new_content`; `m.replace` → UPDATE (`is_edited`, `edit_ts`), redaction → soft-delete `is_deleted`; история правок остаётся в `events`
- [ ] `reply_to_event_id`, `thread_root_id`, `msg_type` (text/image/file/…), `provenance`, `metadata` JSON; `project_id` fast-path при одной привязке чата (при второй привязке fast-path обязан обнуляться по правилу задачи 16 — ingest не должен оставлять ложное единственное значение)
- [ ] Медиа: `mxc://` пока только ссылка-плейсхолдер в metadata; скачивание — задача 06 (очередь `media_download`, не в TX)
- [ ] Интерфейс хуков на границах TX (аудит B1) — трейт `HookDispatcher` с конкретными сигнатурами, от которых зависит sink (05): `pre_commit(&self, tx: &mut Tx, events: &[NormalizedEvent]) -> Result<HookOutcome, HookError>` (вызывается внутри TX батча; `HookError` от хендлера с `on_error=rollback` означает «откатить TX и вернуть ошибку вызывающему») и `post_commit(&self, events: &[NormalizedEvent])` (снаружи TX, ошибки не пробрасываются). Полная реализация (реестр, таймауты, аудит) — задача 08 подменяет реализацию, сигнатуры не трогает
- [ ] Детерминированный `event_id` для импорта: `import:{source}:{external_id}` (спецификация для задач 19/22)

## Не входит

HTTP-эндпоинт sink (05), shim (06), FTS-триггеры уже есть (03), скачивание медиа (06).

## Приёмка

- [ ] Тест: батч из 3 событий (member, message, reply) → events=3, messages=2, цепочка reply цела
- [ ] Повтор того же батча → новых строк нет; эдит меняет текст и ставит `is_edited`; redaction скрывает из проекции, но событие остаётся в `events`
- [ ] Один батч = одна TX: сбой на середине не оставляет частичной записи

## Проверка

```bash
cargo test --quiet --test ingest
# диагностика по свежему коду: rust-analyzer set_workspace + diagnostics src/** (см. ruststek.md)
```
