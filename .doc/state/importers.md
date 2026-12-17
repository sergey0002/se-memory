# Импортёры локальных экспортов (задача 22, M5)

**Обновлено:** 2026-12-18, ветка `feat/22-importers` (включает merge main
`e92ca57` с задачей 23 kv/vectorizer).
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/22-importers-exports.md`,
ТЗ §§8.3/12.2, FR-1.5/FR-2.2, аудит B5 (пересечение bulk/live), C8
(неизвестные поля остаются в `events.json`). Живые экспорты Telegram
Desktop, DiscordChatExporter и реальные каталоги `~/.claude/projects` не
проверялись: форматы проверены на синтетических фикстурах `fixtures/`.

## Общий контракт (`core/src/importers/`)

- Публичный модуль `se_memory_core::importers` (собирается без feature-флагов,
  включая `--no-default-features` и `--features media`; сосуществует с
  модулями `kv`/`vectorizer` задачи 23):
  - `mod.rs` — `ImportKind` (`telegram-desktop`/`telegram`,
    `discord-chat-exporter`/`discord`, `claude-jsonl`/`claude-code`),
    реэкспорт `ImportOptions`, `ImportReport`, `ImportError`, `import_path`,
    `ImporterBackfillDriver`, `load_configured_importers`,
    `import_chat_id`, `import_participant_id`.
  - `common.rs` — общий конвейер: парсинг формата в промежуточные
    `ParsedExport`/`ParsedRecord`/`ParsedMessage`/`ParsedReaction` → фильтр
    (`ImportFilter` по `from_ts..=to_ts` и chat/session aliases) → регистрация
    source/chats/participants/chat_participants через `Repository` (Claude-
    сессии — только `SessionRegistry::register`) → материализация
    `NormalizedEvent` → единый `Ingestor::ingest(...)`.
    Direct import пишет `provenance = "import"`; backfill-драйвер пишет через
    `JobBatchSink` с `provenance = "import"` (см. ниже).
  - `telegram.rs`, `discord.rs`, `claude.rs` — парсеры форматов.
  - `driver.rs` — `ImporterBackfillDriver`, `ImportDriverError`,
    `load_configured_importers`.
- **PK чатов/участников scoped по `source_id` (ревью major 1):**
  - `import_chat_id(source_id, external_id)` и
    `import_participant_id(source_id, external_id)` — детерминированные
    глобальные PK: при отсутствии `:` в source/external и длине ≤255 —
    читаемые `import:chat:{source}:{external}` /
    `import:participant:{source}:{external}`; при `:` (например
    `sessions:claude_code`) или длине >255 — SHA-256 от
    `source_id + NUL + external_id` (`import:chat:{64hex}` /
    `import:participant:{64hex}`). `chats.external_id` и
    `participants.external_id` по-прежнему хранят исходный внешний id, UNIQUE
    `(source_id, external_id)` сохраняется. Два источника с одинаковыми
    external id чатов/пользователей получают разные PK и не перезаписывают
    title/metadata/PK первого; `Ingestor` резолвит чат/участника по
    `(source_id, external_id)` и пишет события/сообщения/reactions/mentions/
    attachments в локальные строки своего источника. Reply-цепочки и цели
    реакций используют source-scoped `event_id` (`deterministic_import_event_id`).
    Существующие чаты при повторном импорте сохраняют свой PK, watermark
    `chats.backfill_cursor`, `last_activity_ts` и создаются/обновляются без
    потери истории. Claude-чаты по-прежнему создаёт `SessionRegistry`
    (внутренний ULID PK + `chat_type='session'`, external id сессии).
- `ImportOptions`: `source_id`, `path` (файл/каталог; `~/` раскрывается),
  `files_dir` (CAS root), `server_name` (mxc authority), `project_id`,
  `chat_filter`, `batch_size` (default 200), `tailer_config`,
  `max_line_bytes`. `with_tailer_config` синхронизирует
  `max_line_bytes = tailer_config.max_line_bytes` (единый путь CLI и
  backfill-драйвера; default `TailerConfig::default()` = 16 МиБ).
- `ImportReport` (`Serialize/Deserialize`, `PartialEq`): `kind`, `source_id`,
  `sources_imported` (число разобранных файлов/экспортов), `chats`,
  `events_total`, `inserted_events`, `projected_messages`, `skipped_events`
  (дубли по `event_id`), `errors`, `last_error` (sanitized, ≤400 символов).
  `summary_line()` — однострочный отчёт; `log()` пишет
  `tracing::info!(plugin="importers", ...)`; CLI инициализирует logging по
  `--config` (как `serve`) и дополнительно добавляет summary-строку в
  `logging.file` (без текста сообщений и секретов).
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
  - битые строки/файлы в **каталоге** экспорта логируются
    (`plugin=importers`), увеличивают `errors`/`last_error`, остальные
    файлы/записи продолжают импортироваться;
  - явно указанный одиночный битый/отсутствующий файл — фатальная
    `ImportError` (CLI код 1): Telegram/Discord — ошибка parse/read;
    Claude — любая ошибка строки/файла в явно переданном `.jsonl`;
  - ошибка `ingest` батча из >1 событий повторяется по одному событию, чтобы
    один проблемный record не откатывал остальные; ошибки считаются в report;
  - медиа больше 256 МиБ не читается в память (ошибка материалайза считается,
    импорт продолжается); отсутствующий локальный файл — не ошибка,
    metadata-only (размер из `size_hint`/`fileSizeBytes`/`file_size`
    сохраняется в `import_attachments[].size`).
- Path safety медиа (ревью minor 5): `resolve_safe_relative` отклоняет
  `http(s)://` (не скачиваются), `file://` с абсолютным путём, любой
  абсолютный путь, `..`/root/prefix компоненты **до** нормализации; затем
  canonicalize base_dir и кандидата и требует, чтобы canonical-путь начинался
  с canonical base_dir — symlink внутри экспорта на файл снаружи отклоняется
  (остаётся metadata-only с исходным `source_path`).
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
  объект чата (без `messages`) — в `chats.metadata`.
- **Участники чата (ревью minor 3):** `participants` чата (в `chats.list` и в
  одиночном корне) парсятся в `ParsedExport.chat_participants` (id/user_id/
  name/username/is_bot), регистрируются в `participants` (pre-upsert scoped
  PK) и связываются с выбранным чатом через `chat_participants`; в фикстуре
  `user9`/Lurker присутствует и проверяется тестом.
- Сообщения: `id` (обязателен; без него запись пропускается с error),
  `date`/`date_unixtime` (Unix секунды → ms через общий `parse_timestamp_ms`),
  `from`/`from_id` (display_name=from, external_id=from_id или from; для
  service — `actor_id`/`actor`), `type=service` → событие/проекция
  `msg_type=system` с телом из `action` (`type: text/title/...`), нормальные
  сообщения — `m.room.message`.
- `text`: строка либо массив entity `{type, text, ...}` — plain text
  склеивается конкатенацией всех частей; исходный массив сохраняется в
  `content.text_entities` и полностью в `events.json`; `text_mention`/`mention`
  entities извлекаются из `text_entities`, `entities` и **из inline-массива
  `text`** (ревью minor 4): `text_mention` → `user.id`/`user_id` + имя,
  `mention` → `user_id` или `@name`; все попадают в `content.mentions` и
  строки `mentions` ingest; участники pre-upsert'ятся.
- `reply_to_message_id` (либо `reply_to_message.id`) → `m.relates_to.
  m.in_reply_to.event_id = import:{source}:{chat}:{reply_id}` (reply-цепочка
  сохраняется в `messages.reply_to_event_id`).
- Медиа: `photo`, `video_file`, `audio_file`, `voice_message`,
  `video_message`, `sticker`, `file` (плюс `media_path`/`attachment`):
  относительный путь проверяется от каталога `result.json` с canonical/symlink
  защитой (см. выше). Если файл существует — копируется в CAS
  `{files_dir}/{xx}/{yy}/{sha256}.bin`, пишется `files` + `core_media_map
  mxc://{server_name}/{sha256}`, content получает `url`/`filename`/
  `import_attachments`; ingest создаёт `attachments`. Если файла нет,
  путь небезопасен (absolute/`..`/symlink-out) или `(File not included...)` —
  `import_attachments[].exists=false` с `source_path` (metadata-only, без
  attachments/URL). `msg_type` по типу медиа (`m.image/m.video/m.audio/
  m.file`), body = caption/имя файла.
- `forwarded_from`/`forward_from`/`forward_origin`/`forward_date` →
  `content.import_forward`; `edited`/`edit_date` → `content.import_edited` +
  `m.replace`-событие с `edited_ts` (обновляет `is_edited`/`edit_ts`).
  **Реальный формат (ревью major 2):** приоритет у `edited_unixtime` (Unix
  секунды), затем `edited` парсится как RFC3339 (Z/offset) или локальный ISO
  без TZ (`%Y-%m-%dT%H:%M:%S[%.f]`, `%Y-%m-%d %H:%M:%S[%.f]`, трактуется как
  UTC при отсутствии TZ, чтобы не терять правку), затем `edit_date`. Тест
  покрывает synthetic Z, локальный ISO + `edited_unixtime` (unixtime
  приоритет) и локальный ISO без unixtime.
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
- Channel → chat (`chats.external_id = channel.id`, PK = `import_chat_id`),
  title `channel.name`, topic `channel.topic`, `chat_type`: group DM→`group`,
  DM/Direct/Private→`private`, остальные (GuildText/News/Thread/Voice/...)→
  `channel`. `chats.metadata`: `discord_channel_type`, `guild_id`,
  `guild_name`, `category_id`, `category`, `parent_id`, полный `channel` без
  messages.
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
  (или `file://`) — если файл есть рядом с экспортом (path safety/canonical,
  без absolute/`..`/symlink-out), в CAS/files/core_media_map; `https://` CDN
  URL и отсутствующие/небезопасные пути — metadata-only с `source_path`,
  `exists=false`, `size` из `fileSizeBytes` (сеть не используется). Несколько
  вложений → `content.import_attachments` (все в `attachments`); первый mxc
  также в `url`/`filename`.
- Реакции: `reactions[].users[]` → отдельные события `m.reaction` (sender =
  user, `m.relates_to.event_id = import:{source}:{channel}:{message_id}`,
  `key = emoji.name|id`) после сообщения; ingest пишет `reactions(event_id,
  participant_id, emoji)`. `count`/исходный emoji/user сохраняются в
  `events.json`. Реакции без `users` строк не создают (некому атрибутировать;
  тест проверяет, что событие-сообщение и mentions при этом не теряются).
- Упоминания (`mentions[]` и `<@id>`/`<@!id>` в content) → `content.mentions`
  + `mentions`-строки ingest (участники pre-upsert'ятся); embeds/stickers/
  reference/edited/interaction/components — в `messages.metadata.content`;
  `timestampEdited` дополнительно создаёт `m.replace`-событие.
- Неизвестные поля остаются в `events.json` (C8).

## Claude Code bulk JSONL (`core/src/importers/claude.rs`)

- Вход:
  - явный файл `.jsonl` (обязательно расширение `.jsonl`, иначе
    `InvalidInput`); **любая** ошибка строки/файла в явно указанном файле —
    фатальная `ImportError` (ревью minor 6);
  - каталог (например `~/.claude/projects`): рекурсивно только `.jsonl`,
    symlink и `tool-results`/`file-history`/`.orphaned-*`/`*.superseded-*`
    пропускаются; чужие/не-JSONL файлы не читаются; **пустой каталог без
    `.jsonl` — явная `ImportError::InvalidInput`** («no .jsonl transcript
    files found under …», CLI код 1); ошибки отдельных строк/файлов в
    каталоге non-fatal и попадают в `report.errors`/`last_error` (как в
    bulk-скане). Файлы основных сессий сортируются раньше `subagents/`.
- Каждая строка читается bounded-ридером (лимит `max_line_bytes` из
  `TailerConfig`, у CLI и backfill-драйвера прокидывается из
  `tailer.max_line_bytes`; default 16 МиБ): слишком длинная строка
  пропускается + error, файл читается дальше; не-UTF8/битый JSON → error,
  остальные строки продолжаются; последняя строка без `\n` обрабатывается.
  Парсер — `transcript::TranscriptParser` с harness `claude_code` (задача 19;
  без дублирования); `subagents/agent-<id>.jsonl` даёт external session id
  `<parent>:agent-<id>`, `parent_session_id = parent`, `agent_kind=subagent`,
  `is_sidechain=true`. Если родительского файла нет/ребёнок встретился
  раньше, `ensure_claude_session` создаёт placeholder родителя и связывает
  `parent_session_id` (внутренний FK).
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
  events/messages/sessions нет. Участники Claude (`user`/`assistant`/`tool`/
  `system`) получают scoped PK `import_participant_id("sessions:claude_code", role)`.

## CLI `import`

- Подкоманда: `import <kind> <path> [--source-id <id>] [--config <path>]
  [--project <id>] [--chat <id>]`. `kind`: `telegram-desktop` (алиасы
  `telegram`, `telegram_desktop`), `discord-chat-exporter` (`discord`),
  `claude-jsonl` (`claude`, `claude-code`). `source-id` по умолчанию:
  `telegram_desktop`, `discord`, `sessions:claude_code`. Claude всегда пишет
  события в source `sessions:claude_code` (для реестра сессий), `--source-id`
  остаётся идентификатором отчёта/драйвера. `--chat` фильтрует по external
  chat/session id, а для Claude также по внутреннему `chats.chat_id`
  (alias-резолв); `--project` привязывает чаты (`ProjectRepository::assign_chat`)
  или сессии (`RegisterSession.project_id`); проверено тестом CLI для Claude.
- Коды выхода: `0` — импорт завершён (даже с частичными record-ошибками в
  bulk-каталоге, которые отражены в `errors`), `2` — ошибка аргументов/
  неизвестный kind, `1` — ошибка конфига/логирования/БД/отсутствующего пути/
  фатальная ошибка файла (включая пустой каталог Claude). Неизвестный kind и
  отсутствующий путь проверяются до открытия БД и печатают понятное сообщение
  в stderr.
- **Logging (ревью minor 7):** `run_import` инициализирует файловый логгер
  `logging::init_logging(&config.logging)` (как `serve`); ошибка
  уровня/файла → код 1. Поэтому `tracing`-события `import progress` (на каждый
  батч) и `import completed` (`plugin=importers`) реально попадают в
  `logging.file` указанного `--config` (в процессе с уже установленным
  подписчиком `init_logging` возвращает `Ok(false)`). Дополнительно stdout и
  `logging.file` получают сводную строку
  `import kind=... source_id=... sources=... chats=... events=... inserted=...
  skipped=... errors=...` (`append_cli_import_log`); сообщения/тексты и
  секреты не логируются (тест проверяет отсутствие текста сообщения).
  Повторный запуск того же файла — `inserted=0`, `skipped=N` (no-op по
  детерминированным event_id; падение посреди импорта безопасно повторять —
  батчи транзакционны, дубли пропускаются).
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
  `plugin=importers` пишет итоговый отчёт. `from_config_entry` передаёт
  `config.tailer` в `ImportOptions::with_tailer_config`, поэтому
  `tailer.max_line_bytes` применяется и в драйвере (ревью minor 8, тест с
  длинной строкой и лимитом 250 байт). Тест resume проверяет реальное
  продолжение батчей с `cursor=batch:1` после `DriverError::Shutdown` (без
  повторной выдачи первых событий).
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
  (фильтр периода, provenance=import, Claude source реестра), resume курсора
  и max_line_bytes драйвера, плюс все 16 тестов task 21 (`backfill_jobs`).

## Фикстуры

В репозитории (`fixtures/`):
- `fixtures/tg-export/result.json` + `photos/pic.jpg` — два чата
  (`personal_chat` и `supergroup`), `participants` чата (`user9`/Lurker),
  обычные/сервисные сообщения, text-строка и entity-массив с `mention`/
  `text_mention`, reply, существующее и отсутствующее медиа, `forwarded_from`,
  `edited` (Z), неизвестное поле;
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

`core/tests/importers.rs` (target `importers`, **15 тестов**, SQLite + temp
`files_dir`): Telegram (события/проекции/чаты/участники чата+связь/mentions из
entity-массива/ответы/сервис/медиа CAS+metadata-only/неизвестные поля/
edited/повтор), edited synthetic Z + локальный ISO + `edited_unixtime`,
path safety absolute/`..`/`file://`/symlink-out, сосуществование двух
source_id для Telegram и Discord (разные PK чатов/участников, сохранение
title/metadata первого, reply/reactions/mentions/attachments в своих
источниках), Discord (каналы/реакции/mentions/embeds/вложения/reference/
unknown/повтор/мультиканальный файл, `<@id>` и реакции без users), Claude bulk
(36 events/35 messages, >20 пар, sidechain parent+subagent, оригинальные
timestamps, SessionRegistry/chat session, hash event_id, compaction, повтор
no-op, пересечение bulk↔tailer в обоих порядках), Claude partial/broken:
явный битый файл fatal, пустой каталог fatal, каталог с non-UTF8/oversize/
последней строкой без `\n` non-fatal, CLI (`run_cli` код 0/прогресс+completed
в `logging.file`/summary/без текста сообщений/повтор `skipped=8`/ошибки
kind/path; Claude `--chat` external+internal и `--project`), backfill-драйвер
(API/период/чат/stats/курсор/coverage/повтор, Discord+Claude, resume
`batch:<n>` после shutdown, `tailer.max_line_bytes`), частичный битый каталог
Telegram.

Ограничения: живые экспорты не проверялись; сетевые CDN-вложения Discord
остаются metadata-only (скачивание не выполняется); реакции Discord без
`users` не создают строк; Telegram-экспорт с чатами без `messages` внутри
`chats.list` (если такие бывают) не содержит сообщений для импорта; Claude
`--project` требует заранее созданного project_id; внешние
PostgreSQL/MySQL ветки SQL импортёров не запускались (SQLite-прогон зелёный).
Проверки после merge main (23): `cargo fmt --all -- --check`,
`cargo test --offline --locked --test importers` (15/15), `backfill_jobs` (16),
`jsonl_tailer` (10), `ingest` (4), `schema` (3), `sessions_registry` (9),
root `cli` (12), `--lib cli::tests` (18), `cargo clippy --offline --locked
--all-targets -- -D warnings`, `cargo check --offline --locked
--no-default-features`, `--features media`, полные прогоны: default **409**
тестов (180 unit + 12 root CLI + 217 интеграционных, включая 15 `importers`),
`--features media` — **429** (189 unit + 12 root CLI + 228 интеграционных,
включая 11 `media_module`); `modules_kv_vector` в default без фич kv/vectorizer
0 тестов (cfg-gated).
