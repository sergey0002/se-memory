# Импортёры локальных экспортов (задача 22, M5)

**Обновлено:** 2026-12-18, ветка `feat/22-importers`.
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/22-importers-exports.md`,
ТЗ §§8.3/12.2, FR-1.5/FR-2.2, аудит B5 (пересечение bulk/live), C8
(неизвестные поля остаются в `events.json`). Живые экспорты Telegram
Desktop, DiscordChatExporter и реальные каталоги `~/.claude/projects` не
проверялись: формат проверен только на компактных фикстурах в `fixtures/`
(см. ниже).

## Общий контракт (`core/src/importers/`)

- Публичный модуль `se_memory_core::importers` (собирается без feature-флагов,
  включая `--no-default-features`):
  - `mod.rs` — `ImportKind` (`telegram-desktop`/`telegram`,
    `discord-chat-exporter`/`discord`, `claude-jsonl`/`claude-code`),
    реэкспорт `ImportOptions`, `ImportReport`, `ImportError`, `import_path`,
    `ImporterBackfillDriver`, `load_configured_importers`.
  - `common.rs` — общий конвейер: парсинг формата в промежуточные
    `ParsedExport`/`ParsedRecord`/`ParsedMessage`/`ParsedReaction` → фильтр
    (`ImportFilter` по `from_ts..=to_ts` и chat/session aliases) → регистрация
    source/chats/participants через `Repository` (Chats создаются с
    `chat_id = external_id`; существующие чаты сохраняют PK, watermark и
    last_activity; Claude-сессии — только `SessionRegistry::register`) →
    материализация `NormalizedEvent` → единый `Ingestor::ingest(...)`.
    Direct import пишет `provenance = "import"`; backfill-драйвер пишет через
    `JobBatchSink` с `provenance = "import"` (см. ниже).
  - `telegram.rs`, `discord.rs`, `claude.rs` — парсеры форматов.
  - `driver.rs` — `ImporterBackfillDriver`, `ImportDriverError`,
    `load_configured_importers`.
- `ImportOptions`: `source_id`, `path` (файл/каталог; `~/` раскрывается),
  `files_dir` (CAS root), `server_name` (mxc authority), `project_id`,
  `chat_filter`, `batch_size` (default 200), `tailer_config`,
  `max_line_bytes` (default 16 MiB). Builder-методы `with_*`.
- `ImportReport` (`Serialize/Deserialize`, `PartialEq`): `kind`, `source_id`,
  `sources_imported` (число разобранных файлов/экспортов), `chats`,
  `events_total`, `inserted_events`, `projected_messages`, `skipped_events`
  (дубли по `event_id`), `errors`, `last_error` (sanitized, ≤400 символов).
  `summary_line()` — однострочный отчёт; `log()` пишет
  `tracing::info!(plugin="importers", ...)`; CLI дополнительно добавляет ту же
  строку в `logging.file` (без текста сообщений и секретов).
- Детерминированные id:
  - Telegram: `event_id = import:{source_id}:{chat_external_id}:{message_id}`
    (`deterministic_import_event_id(source_id, "{chat}:{id}")`), правка —
    `...:{message_id}:edit`.
  - Discord: `import:{source_id}:{channel_id}:{message_id}`, правка
    `...:{message_id}:edit`, реакция
    `import:{source_id}:reaction:{channel_id}:{message_id}:{user_id}:{emoji}`.
  - Claude: `sha256(session_id + ":" + uuid|ordinal)` (та же функция
    `transcript::deterministic_event_id`, что у live tailer задачи 19; audit
    B5); для compaction — `sha256(session_id + ":" + record_key)`.
- Полный raw-объект сообщения/записи всегда сохраняется в `events.json`
  (`NormalizedEvent.json`), включая неизвестные поля (C8). В
  `messages.metadata.content` попадают только нормализованные/известные поля
  (для Claude ingest поднимает `content.transcript` в `messages.metadata`).
- Ошибки:
  - битые строки/файлы в каталоге экспорта логируются
    (`plugin=importers`), увеличивают `errors`/`last_error`, остальные
    файлы/записи продолжают импортироваться;
  - одиночный битый/отсутствующий файл — фатальная `ImportError` (CLI код 1);
  - ошибка `ingest` батча из >1 событий повторяется по одному событию, чтобы
    один проблемный record не откатывал остальные; ошибки считаются в report;
  - медиа больше 256 МиБ не читается в память (ошибка/ошибка материалайза
    считается, импорт продолжается); отсутствующий локальный файл — не ошибка,
    metadata-only.
- Расширения `ingest` (совместимые с live Matrix):
  - `content.mentions: [external_id]` → строки `mentions(event_id,
    participant_id)` в той же TX (участники резолвятся/создаются как призраки);
  - `content.import_attachments: [{mxc, filename?, role?, ...}]` → несколько
    строк `attachments` (attachment_id `{event_id}:att:{index}`) через
    `core_media_map`→`files`; для обычных событий без этого поля прежний
    single-mxc путь и id `{event_id}:{role}` не изменились.
  - `m.reaction` уже поддерживался ingest (реакции идут отдельными событиями с
    целью `event_id` исходного сообщения); `m.replace` с `m.new_content`
    обновляет `messages` (`is_edited`, `edit_ts`) без второй строки messages.

## Telegram Desktop JSON (`core/src/importers/telegram.rs`)

- Вход: файл `result.json` или каталог (берётся `<dir>/result.json`; если его
  нет — рекурсивно ищутся `result.json`, symlink/служебные каталоги
  пропускаются; для каталога без `result.json` — ошибка).
- Поддерживаются оба варианта: одиночный чат с `messages` в корне и
  полноэкспортный `chats.list` (array/object list; также `chats` как массив),
  где у каждого чата свои `messages`; несколько чатов/экспортов в одном
  импорте. `chat_type` маппится из `type`: `saved*`→`saved`,
  `channel*`→`channel`, `*group*`→`group`, `personal/private/bot/user/пусто`
  → `private`, иначе lowercase ≤32; `title = name`; `topic = about`; полный
  объект чата (без `messages`) — в `chats.metadata`; `participants` из чата
  (id/user_id/name/username) pre-upsert'ятся.
- Сообщения: `id` (обязателен; без него запись пропускается с error),
  `date`/`date_unixtime` (Unix секунды → ms через общий `parse_timestamp_ms`),
  `from`/`from_id` (display_name=from, external_id=from_id или from; для
  service — `actor_id`/`actor`), `type=service` → событие/проекция
  `msg_type=system` с телом из `action` (`type: text/title/...`), нормальные
  сообщения — `m.room.message`.
- `text`: строка либо массив entity `{type, text, ...}` — plain text
  склеивается конкатенацией всех частей; исходный массив сохраняется в
  `content.text_entities` и полностью в `events.json`; `text_mention`/`mention`
  entities дают mentions.
- `reply_to_message_id` (либо `reply_to_message.id`) → `m.relates_to.
  m.in_reply_to.event_id = import:{source}:{chat}:{reply_id}` (reply-цепочка
  сохраняется в `messages.reply_to_event_id`).
- Медиа: `photo`, `video_file`, `audio_file`, `voice_message`,
  `video_message`, `sticker`, `file` (плюс `media_path`/`attachment`):
  относительный путь проверяется от каталога `result.json` (запрет absolute/`..`
  и выхода за root). Если файл существует — копируется в CAS
  `{files_dir}/{xx}/{yy}/{sha256}.bin`, пишется `files` + `core_media_map
  mxc://{server_name}/{sha256}`, content получает `url`/`filename`/
  `import_attachments`; ingest создаёт `attachments`. Если файла нет (или путь
  `(File not included...)`) — `import_attachments[].exists=false` с
  `source_path` (metadata-only, без attachments/URL). `msg_type` по типу медиа
  (`m.image/m.video/m.audio/m.file`), body = caption/имя файла.
- `forwarded_from`/`forward_from`/`forward_origin`/`forward_date` →
  `content.import_forward`; `edited`/`edit_date` → `content.import_edited` +
  `m.replace`-событие с `edited_ts` (обновляет `is_edited`/`edit_ts`).
- Неизвестные поля не теряются: полный объект сообщения в `events.json`.

## DiscordChatExporter JSON (`core/src/importers/discord.rs`)

- Вход: `.json` файл или каталог (рекурсивно все `.json`, symlink
  пропускаются; пустой каталог — ошибка).
- Варианты экспорта:
  - single channel: `{guild, channel, messages: [...]}` (также root с
    `messageId`/`channelId` fallback);
  - multi-channel: `{guild, channels: [{channel, messages}|<channel c
    messages>...]}` (array или object list/values); top-level array объектов
    тоже обрабатывается.
- Channel → chat (`chat_id`/`external_id = channel.id`), title `channel.name`,
  topic `channel.topic`, `chat_type`: group DM→`group`, DM/Direct/Private→
  `private`, остальные (GuildText/News/Thread/Voice/...)→`channel`.
  `chats.metadata`: `discord_channel_type`, `guild_id`, `guild_name`,
  `category_id`, `category`, `parent_id`, полный `channel` без messages.
- Сообщения: `id`, `timestamp` (RFC3339 → ms), `author` (id/name/nickname/
  displayName/isBot → participant), `content`, `attachments`, `reactions`,
  `mentions` (объекты + `<@123>`/`<@!123>` в тексте), `embeds`, `stickers`,
  `reference`, `type`, `isPinned`, `timestampEdited`, `interaction`,
  `components`; `msg_type` image/video/audio/file для media-only сообщений,
  body fallback из вложения/embed/sticker при пустом content.
- `reference.messageId` (и `message_id`/`id`) + `reference.channelId` (default
  текущий канал) → reply_to event_id `import:{source}:{ref_channel}:{ref_id}`;
  сам reference — в `content.discord_reference` и `events.json`.
- Вложения: `attachments[].localPath`/`path`/`filePath`/относительный `url`
  (или `file://`) — если файл есть рядом с экспортом (без absolute/`..`), в
  CAS/files/core_media_map; `https://` CDN URL и отсутствующие файлы —
  metadata-only с `source_path`, `exists=false` (сеть не используется).
  Несколько вложений → `content.import_attachments` (все в `attachments`);
  первый mxc также в `url`/`filename`.
- Реакции: `reactions[].users[]` → отдельные события `m.reaction` (sender =
  user, `m.relates_to.event_id = import:{source}:{channel}:{message_id}`,
  `key = emoji.name|id`) после сообщения; ingest пишет `reactions(event_id,
  participant_id, emoji)`. `count`/исходный emoji/user сохраняются в
  `events.json`. Реакции без `users` не создают строк (некому атрибутировать).
- Упоминания → `content.mentions` + `mentions`-строки ingest; embeds/stickers/
  reference/edited/interaction/components — в `messages.metadata.content`;
  `timestampEdited` дополнительно создаёт `m.replace`-событие.
- Неизвестные поля остаются в `events.json` (C8).

## Claude Code bulk JSONL (`core/src/importers/claude.rs`)

- Вход: файл `.jsonl` (обязательно расширение `.jsonl`, иначе `InvalidInput`) или
  каталог (например `~/.claude/projects`): рекурсивно только `.jsonl`, symlink
  и `tool-results`/`file-history`/`.orphaned-*`/`*.superseded-*`
  пропускаются; чужие/не-JSONL файлы не читаются. Файлы основных сессий
  сортируются раньше `subagents/`.
- Каждая строка читается bounded-ридером (лимит `max_line_bytes`, по умолчанию
  16 МиБ; слишком длинная строка пропускается + error, файл читается дальше;
  не-UTF8/битый JSON → error, остальные строки продолжаются; последняя строка
  без `\n` обрабатывается). Парсер — `transcript::TranscriptParser` с harness
  `claude_code` (задача 19; без дублирования); `subagents/agent-<id>.jsonl`
  даёт external session id `<parent>:agent-<id>`, `parent_session_id =
  parent`, `agent_kind=subagent`, `is_sidechain=true`. Если родительского
  файла нет/ребёнок встретился раньше, `ensure_claude_session` создаёт
  placeholder родителя и связывает `parent_session_id` (внутренний FK).
- Сессия = chat(`session`) через `SessionRegistry::register` (source
  `sessions:claude_code`, `chats.chat_type='session'`, source row создаётся
  реестром; bulk не создаёт чаты/сессии мимо `agent_sessions`). `agent_kind`
  (`main`/`subagent`), `parent_session_id`, `cwd`, `model`, `started_at` из
  первой записи (original timestamps), `title` = последний сегмент external
  id. `--project` передаётся в регистрацию сессии (project-binding через
  контракт реестра). `session_bindings` bulk не создаёт.
- События: `TranscriptMessage::to_normalized_event` (event_id = hash
  `session_id:uuid`, chat = external session id, `content.transcript` с
  role/kind/harness/session/parent/agent_kind/is_sidechain/record_key/tool/
  files/cwd/model); `CompactionRecord::to_normalized_event` (`event_type =
  session.compaction`, без проекции в messages). После успешного ingest батча
  выполняется non-fatal post-commit шаг (общие с tailer функции
  `tailer::derive_message_fields`/`record_fallback_compaction_for`):
  `normalized_body`/`token_count`/`salience`/derived metadata, fallback
  `compaction_events` (`compaction_id = tc_<sha256(session_id:record_key)>`,
  идемпотентно). Ошибки деривации логируются и считаются, не откатывают
  ingest.
- Полный проход без лимита `REPLAY_MAX_PAIRS=20` и без attach: все
  user/assistant/tool/attachment/system записи и compaction-маркеры файла.
  Пересечение с live tailer: те же `event_id` hash и chat/external id;
  порядок bulk→tailer и tailer→bulk проверен тестами — повторные события
  пропускаются `ingest` (provenance остаётся у первого писателя), дублей
  events/messages/sessions нет.

## CLI `import`

- Подкоманда: `import <kind> <path> [--source-id <id>] [--config <path>]
  [--project <id>] [--chat <id>]`. `kind`: `telegram-desktop` (алиасы
  `telegram`, `telegram_desktop`), `discord-chat-exporter` (`discord`),
  `claude-jsonl` (`claude`, `claude-code`). `source-id` по умолчанию:
  `telegram_desktop`, `discord`, `sessions:claude_code`. Claude всегда пишет
  события в source `sessions:claude_code` (для реестра сессий), `--source-id`
  остаётся идентификатором отчёта/драйвера.
- Коды выхода: `0` — импорт завершён (даже с частичными record-ошибками,
  которые отражены в `errors`), `2` — ошибка аргументов/неизвестный kind
  (clap usage error выводит подсказку), `1` — ошибка конфига/БД/отсутствующего
  пути/фатальная ошибка файла. Неизвестный kind и отсутствующий путь
  проверяются до открытия БД и печатают понятное сообщение в stderr.
- Отчёт печатается в stdout строкой
  `import kind=... source_id=... sources=... chats=... events=... inserted=...
  skipped=... errors=...` и дублируется строкой `plugin=importers` в
  `logging.file` из конфига (без содержимого сообщений/секретов; `tracing`
  также эмитит progress/report события). Повторный запуск того же файла —
  `inserted=0`, `skipped=N` (no-op по детерминированным event_id; падение
  посреди импорта безопасно повторять — батчи транзакционны, дубли
  пропускаются). `--chat` фильтрует по external chat/session id (для Claude
  также принимает внутренний chat_id); `--project` привязывает чаты/сессии.
- Пример из контракта проверен:
  `cargo run --quiet -- import telegram-desktop fixtures/tg-export/ --source-id telegram_main`
  → `sources=1 chats=2 events=8 inserted=8 skipped=0 errors=0`.

## Importer-драйвер backfill API (задача 21 + 22)

- `ImporterBackfillDriver` (`core/src/importers/driver.rs`) реализует
  `ConnectorDriver`: `source_id`, `mode=Command`, `local_exports_dir=Some(path)`,
  `start/status/stop`, `backfill_provenance()="import"`,
  `ingest_source_id()=Some(kind.db_source_id(source_id))` (для Claude —
  `sessions:claude_code`, чтобы батч-sink писал через реестр; для остальных —
  source драйвера). `ConnectorDriver` получил дефолтные методы
  `backfill_provenance() -> "backfill"` и `ingest_source_id() -> None`, поэтому
  fixture/mautrix драйверы и тесты 21 не изменили поведение.
- `backfill(range, sink)`: фильтрует события по `from_ts..=to_ts` (включительно,
  ms) и `chat_id` (external chat/session id или внутренний id для Claude),
  парсит/регистрирует/материализует через тот же `prepare_import` (CAS/chat/
  participants/sessions), затем пишет батчи по `batch_size` через
  `BackfillBatchSink::write_batch`; курсор `batch:<n>` (1-based, offset =
  n*batch_size) сохраняется оркестратором в `job_cursor` и позволяет resume
  после shutdown/рестарта без дублей. Невалидный курсор →
  `DriverError::InvalidCursor`; ошибка пути/парсинга → `DriverError::Io/
  InvalidFixture`. `progress()` логирует номер батча/события; по завершении
  `plugin=importers` пишет итоговый отчёт.
- `stats` джобы: `downloaded`/`skipped`/`errors`/`last_error` из task 21 плюс
  опциональные (опускаются при 0) `sources` (файлы/экспорты) и `chats`;
  нефатальные ошибки записей увеличивают `errors` через
  `BackfillBatchSink::record_error` (default no-op для старых sink'ов).
  `record_import_summary` пишет `sources`/`chats` в `core_backfill_jobs.stats`
  через тот же `store::update_job_progress`.
- Конфиг `importers:` (новый `AppConfig.importers: Vec<ImporterConfig>`:
  `source_id`, `kind`, `path`, `chat?`, `project?`, `batch_size?`; пустой по
  умолчанию, `config.yaml` содержит `importers: []`). `serve` загружает
  configured importers через `load_configured_importers` и регистрирует их в
  `BackfillOrchestrator` рядом с драйверами из `connectors_dir`; дубли
  `source_id` и невалидный kind/пустой path — ошибка старта (код 1).
  `POST /api/v1/backfill {source_id, chat_id?, from_ts, to_ts}` работает для
  них без изменений API; `get_coverage` видит статусы/курсор/stats джоб.
  Cron gap-fill 21 ставит вчерашнюю джобу для источников с
  `local_exports_dir() = Some(path)` (импортёры) и дозадачи по чатам.
- Проверено тестами: Telegram (период/чат-фильтр, батчи `batch_size=2`,
  stats/cursor, повтор skipped, API 202/GET, coverage), Discord и Claude
  (фильтр периода, provenance=import, Claude source реестра), плюс все 16
  тестов task 21 (`backfill_jobs`).

## Фикстуры

В репозитории (`fixtures/`):
- `fixtures/tg-export/result.json` + `photos/pic.jpg` — два чата
  (`personal_chat` и `supergroup`), обычные/сервисные сообщения, text-строка и
  entity-массив, reply, существующее и отсутствующее медиа, `forwarded_from`,
  `edited`, неизвестное поле;
- `fixtures/discord-export.json` + `attachments/{note.txt,pic.bin}` — guild,
  channel, 3 сообщения, локальное и remote-вложение, реакции двух
  пользователей, mention, embed, reference, edited, неизвестное поле;
- `fixtures/discord-multi.json` — два канала в `channels[]`;
- `fixtures/claude-projects/proj-a/session-main.jsonl` (31 сообщение + 1
  compaction marker + service-запись без uuid, >20 пар) и
  `proj-a/session-main/subagents/agent-sub1.jsonl` (sidechain 2 записи),
  `proj-b/session-old.jsonl` (2 записи).

Фикстуры синтетические (не выгрузки реальных аккаунтов); реальные форматы
экспортёров могут иметь дополнительные поля/варианты — неизвестные поля
сохраняются в `events.json` без потерь, но не проверялись live.

## Тесты и ограничения

`core/tests/importers.rs` (target `importers`, 8 тестов, SQLite + temp
`files_dir`): Telegram (события/проекции/чаты/участники/ответы/сервис/медиа
CAS+metadata-only/неизвестные поля/edited/повтор), Discord (каналы/реакции/
mentions/embeds/вложения/reference/unknown/повтор/мультиканальный файл),
Claude bulk (36 events/35 messages, >20 пар, sidechain parent+subagent,
оригинальные timestamps, SessionRegistry/chat session, hash event_id,
compaction, повтор no-op, пересечение bulk↔tailer в обоих порядках), CLI
(`run_cli` код 0/отчёт/лог без текста сообщений/повтор `skipped=8`/ошибки
kind/path), backfill-драйвер (API/период/чат/stats/курсор/coverage/повтор,
Discord+Claude), частичный битый каталог и одиночный битый файл, Claude
битая строка + placeholder родителя.

Ограничения: живые экспорты не проверялись; сетевые CDN-вложения Discord
остаются metadata-only (скачивание не выполняется); реакции Discord без
`users` не создают строк; Telegram-экспорт с чатами без `messages` внутри
`chats.list` (если такие бывают) не содержит сообщений для импорта; Claude
`--project` требует заранее созданного project_id; внешние
PostgreSQL/MySQL ветки SQL импортёров не запускались (SQLite-прогон зелёный).
Проверки задачи: `cargo fmt --all -- --check`, `cargo test --offline --locked
--test importers` (8/8), `cargo clippy --offline --locked --all-targets -- -D
warnings`, релевантные `backfill_jobs` (16), `jsonl_tailer` (10), `ingest` (4),
`schema` (3), `sessions_registry` (9), root `cli` (12), `cargo check
--offline --locked --no-default-features`, `--features media`.
