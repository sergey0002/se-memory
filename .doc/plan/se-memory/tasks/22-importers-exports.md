# 22 — Импортёры готовых экспортов

**Этап:** M5 · **Порядок:** 22 · **Зависит от:** 04, 18, 19, 21 · **Закрывает:** критерий M5

## Цель

Прямые импортёры источников без живого моста (FR-1.5, FR-2.2 importer-драйвер): Telegram Desktop JSON, DiscordChatExporter-дампы, bulk-скан Claude JSONL сверх лимита replay. Все — через общий `ingest(provenance=import)`, без второй нормализации.

## Вход

- ТЗ §8.3, §12.2; парсер JSONL и tailer — задача 19; драйверы — задача 21; ingest — задача 04

## Работы

- [x] Общий контракт импортёра: читает источник → собирает `NormalizedEvent` тем же форматом, что live → `ingest()`; детерминированные `event_id = import:{source}:{external_id}` — сделано: `core/src/importers/common.rs` (`ImportKind/ImportOptions/ImportReport/ImportFilter/import_path`), `Ingestor::ingest` единственная точка записи, provenance=`import`; Claude использует общий с задачей 19 hash `sha256(session_id:uuid)` (B5), остальные — `deterministic_import_event_id`; ошибки/битые файлы/батчи изолированы, отчёт с `sources/chats/events/inserted/skipped/errors/last_error`; PK чатов/участников scoped по source (`import_chat_id`/`import_participant_id`, readable/hash) — одинаковые external id из разных source не смешиваются
- [x] Telegram Desktop JSON (`result.json`): поля `id`, `type` (service-сообщения пропускать в проекцию как system или только в events), `date`, `from`/`from_id`, `text` (строка **или** список entity `{type,text}` — склеивать в plain text), `reply_to_message_id`, медиа (`photo`/`video_file`/`file` — относительные пути файлов экспорта; файл есть рядом → в CAS, нет → metadata-only с путём источника). Неизвестные поля не теряются: полный объект всегда в `events.json`, проекция берёт только известное (аудит C8) — сделано: `core/src/importers/telegram.rs`; `chats.list`/single-chat, chat_type private/group/channel/saved, participants, service→msg_type=system, entity-массив → plain text + `text_entities` + mentions из inline `mention`/`text_mention`, participants чата pre-upsert+`chat_participants`, reply→`m.in_reply_to`, медиа в CAS/files/core_media_map при безопасном относительном пути (absolute/`..`/symlink-out отклоняются canonical-проверкой), отсутствующее/небезопасное — metadata-only `import_attachments`, forward/edited (m.replace; `edited_unixtime` приоритет, локальный ISO без TZ парсится), raw-объект в events.json
- [x] DiscordChatExporter (JSON): серверы/каналы как chats, сообщения, реакции → `reactions`, упоминания → `mentions`, embeds — в metadata/`events` — сделано: `core/src/importers/discord.rs`; single-channel и multi-channel `channels[]`/каталог `.json`, guild/channel/category в chats.metadata, author/participants, reactions→m.reaction→`reactions`, mentions (объекты и `<@id>`)→`mentions`, embeds/stickers/reference/edited/interaction/components в metadata + raw в events, локальные вложения в CAS, CDN URL metadata-only
- [x] Claude Code bulk: полный проход `~/.claude/projects/**/*.jsonl` **целиком** (сверх `REPLAY_MAX_PAIRS=20` у матрикс-плагинов), сессия = chat(`session`) через реестр задачи 18 (bulk не создаёт сессии мимо `agent_sessions`/`session_bindings`), оригинальные таймстампы, sidechains (парсер — из 19, режим bulk-scan вместо watcher). Пересечение с живым tailer’ом безопасно: тот же `event_id = hash(session_id, uuid)`, порядок bulk↔live неважен (аудит B5) — сделано: `core/src/importers/claude.rs`; `TranscriptParser` из 19, `SessionRegistry` (source `sessions:claude_code`, placeholder родителя при child-only), bounded-чтение строк (`tailer.max_line_bytes`), sidechain parent/agent_kind, derivation/fallback compaction общими с tailer функциями, оба порядка bulk↔tailer без дублей; явный битый `.jsonl` и пустой каталог без файлов — фатальная ошибка, ошибки строк/файлов в bulk-каталоге non-fatal с отчётом
- [x] CLI: `import <kind> <path> [--source-id …]` с прогрессом и чекпоинтом (повторный импорт того же файла — no-op по дедупу); importer-драйвер подключается к backfill API задачи 21 для произвольного периода по экспортам — сделано: `core/src/cli.rs` (`--config/--source-id/--project/--chat`, коды 0/1/2, logging инициализируется из конфига: progress/report `plugin=importers` реально пишутся в `logging.file` + сводка; Claude `--chat` external/internal и `--project` проверены), `core/src/importers/driver.rs` (`ImporterBackfillDriver` в `ConnectorDriver` с `batch:<n>`-курсором и resume, фильтром периода/чата, `local_exports_dir`, `provenance=import`, `tailer.max_line_bytes`, `sources/chats` в stats, конфиг `importers:` в `serve`)
- [x] Отчёт импорта: источников импортировано/событий/дублей пропущено/ошибок — в лог и в `stats` джобы — сделано: `ImportReport` + `summary_line()/log()`, `plugin=importers` в tracing/CLI-логе, `stats {downloaded,skipped,errors,sources,chats,last_error}` в `core_backfill_jobs`

## Не входит

Live-мосты (07, 21), tailer-режим (19 — здесь только bulk на том же парсере), Cursor DB (закрыт как недоступный в задаче 17, если подтвердится).

## Приёмка

- [x] Каждый из трёх импортёров на фикстурах: данные в `events`+`messages` с `provenance=import`, цепочки ответов целы — проверено `core/tests/importers.rs` на фикстурах `fixtures/` (Telegram reply, Discord reference; Claude — хеш/сессии/таймстампы)
- [x] Повторный импорт того же файла → 0 новых событий (идемпотентность критерия M5) — проверено для всех трёх импортёров и CLI/backfill-драйвера (skipped=все события, counts не меняются)
- [x] Bulk Claude: импортированы сессии старше лимита replay и без attach, с parent-связями sidechains — проверено: 31 сообщение основной сессии + sidechain subagent (parent_session_id/agent_kind=subagent) + старая сессия, 36 events/35 messages без лимита 20 пар; пересечение bulk↔tailer в обоих порядках без дублей

## Проверка

```bash
cargo run --quiet -- import telegram-desktop fixtures/tg-export/ --source-id telegram_main
cargo test --quiet --test importers
```


> Итог задачи 22 (ветка `feat/22-importers`, после ревью и merge main 23):
> реализовано в `core/src/importers/` (common/telegram/discord/claude/driver),
> source-scoped PK чатов/участников и path safety, CLI `import` с logging,
> конфиг `importers:`, расширения ingest для `mentions`/`import_attachments`;
> фикстуры `fixtures/`, тесты `core/tests/importers.rs` (15). Живые экспорты
> не проверялись — только фикстуры. Полные прогоны: default 409, media 429.
> Подробности — `.doc/state/importers.md`.
