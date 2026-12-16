# 22 — Импортёры готовых экспортов

**Этап:** M5 · **Порядок:** 22 · **Зависит от:** 04, 18, 19, 21 · **Закрывает:** критерий M5

## Цель

Прямые импортёры источников без живого моста (FR-1.5, FR-2.2 importer-драйвер): Telegram Desktop JSON, DiscordChatExporter-дампы, bulk-скан Claude JSONL сверх лимита replay. Все — через общий `ingest(provenance=import)`, без второй нормализации.

## Вход

- ТЗ §8.3, §12.2; парсер JSONL и tailer — задача 19; драйверы — задача 21; ingest — задача 04

## Работы

- [ ] Общий контракт импортёра: читает источник → собирает `NormalizedEvent` тем же форматом, что live → `ingest()`; детерминированные `event_id = import:{source}:{external_id}`
- [ ] Telegram Desktop JSON (`result.json`): поля `id`, `type` (service-сообщения пропускать в проекцию как system или только в events), `date`, `from`/`from_id`, `text` (строка **или** список entity `{type,text}` — склеивать в plain text), `reply_to_message_id`, медиа (`photo`/`video_file`/`file` — относительные пути файлов экспорта; файл есть рядом → в CAS, нет → metadata-only с путём источника). Неизвестные поля не теряются: полный объект всегда в `events.json`, проекция берёт только известное (аудит C8)
- [ ] DiscordChatExporter (JSON): серверы/каналы как chats, сообщения, реакции → `reactions`, упоминания → `mentions`, embeds — в metadata/`events`
- [ ] Claude Code bulk: полный проход `~/.claude/projects/**/*.jsonl` **целиком** (сверх `REPLAY_MAX_PAIRS=20` у матрикс-плагинов), сессия = chat(`session`) через реестр задачи 18 (bulk не создаёт сессии мимо `agent_sessions`/`session_bindings`), оригинальные таймстампы, sidechains (парсер — из 19, режим bulk-scan вместо watcher). Пересечение с живым tailer’ом безопасно: тот же `event_id = hash(session_id, uuid)`, порядок bulk↔live неважен (аудит B5)
- [ ] CLI: `import <kind> <path> [--source-id …]` с прогрессом и чекпоинтом (повторный импорт того же файла — no-op по дедупу); importer-драйвер подключается к backfill API задачи 21 для произвольного периода по экспортам
- [ ] Отчёт импорта: источников импортировано/событий/дублей пропущено/ошибок — в лог и в `stats` джобы

## Не входит

Live-мосты (07, 21), tailer-режим (19 — здесь только bulk на том же парсере), Cursor DB (закрыт как недоступный в задаче 17, если подтвердится).

## Приёмка

- [ ] Каждый из трёх импортёров на фикстурах: данные в `events`+`messages` с `provenance=import`, цепочки ответов целы
- [ ] Повторный импорт того же файла → 0 новых событий (идемпотентность критерия M5)
- [ ] Bulk Claude: импортированы сессии старше лимита replay и без attach, с parent-связями sidechains

## Проверка

```bash
cargo run --quiet -- import telegram-desktop fixtures/tg-export/ --source-id telegram_main
cargo test --quiet --test importers
```
