# JSONL-tailer, tool-noise, токены и протокол сжатия (задача 19, M4.5)

**Обновлено:** 2026-12-17, ветка `feat/19-tailer` (от main `5c0fe72`, включает 01–14, 15–18, 21, 25).
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/19-jsonl-tailer-compact-protocol.md`,
источник — `.doc/Бесконечные сессии.txt` §3.2, §3.3, §5.6, §4.2, отчёт задачи 17.

## Парсер транскриптов (`core/src/transcript.rs`)

Публичный модуль `se_memory_core::transcript` (без feature-гейта; переиспользуется
bulk-импортёром задачи 22). Экспорт: `TranscriptParser`, `ParsedItem::{Message, Compaction}`,
`TranscriptMessage`, `CompactionRecord`, `deterministic_event_id(session_id, record_key)`,
`HARNESS_CLAUDE_CODE="claude_code"`, `HARNESS_CODEX="codex"`, `extract_files_from_value`.

- `TranscriptParser::new(harness, Some(path))` + `parse_line(&str) -> Result<Vec<ParsedItem>, TranscriptParseError>`;
  неизвестные типы/служебные записи возвращают пустой список (не паника/не ошибка),
  битый JSON — типизированная ошибка (tailer логирует и пропускает строку).
  `prime_from_prefix(bytes)` читает `session_meta` Codex при рестарте с ненулевого offset.
- **Claude Code:** `user`/`assistant`/`attachment`/`system`/`tool_use`/`tool_result`;
  `message.content` строка или блоки (`text`, `thinking` пропускается в body, raw
  в `events.json`; `tool_use` — имя/args + пути `file_path`/`path`/`notebook_path`;
  `tool_result` — извлекается текст/ошибка). `uuid` обязателен для контентных записей;
  записи без `uuid` (queue-operation/cost-state/и т.п.) пропускаются. `sessionId` /
  `isSidechain` / `cwd` / `message.model` учитываются; subagent-файлы
  `.../<session>/subagents/agent-<id>.jsonl` получают внешний id
  `<parent>:agent-<id>`, `parent_session_id` = родительский внешний id,
  `agent_kind=subagent`, `is_sidechain=true`; каталог `<parent>/subagents/`
  авторитетен для parent-связи даже при отличии `sessionId` внутри записи
  (точные live-поля subagent JSONL не верифицированы). Смешанный assistant-блок
  `[text, tool_use]` сохраняет в body и текст, и краткую `tool_use`-сводку
  (полный raw — в `events.json`). Compaction-маркеры:
  `type=system, subtype=compact_boundary` (также `type=compact_boundary`/`compaction`),
  `compact_metadata.trigger/pre_tokens`, `summary`/`compact_summary` при наличии.
- **Codex:** `{timestamp, ordinal, type, payload}`. `session_meta` обновляет контекст
  (`payload.id`, `parent_thread_id`/`forked_from_id`/`source.subagent.thread_spawn.parent_thread_id`,
  `thread_source=subagent`/наличие parent → `agent_kind=subagent`, `cwd`).
  `response_item` (`message` с role user/assistant/system→tool,
  `agent_message`/`assistant_message`/`user_message` — текст из `message`/`text`/`content`,
  роль assistant/user, event_id по ordinal; `function_call`/
  `custom_tool_call`/`local_shell_call` → `tool_use`, `*_output` → `tool_result`),
  `event_msg` (`user_message`, `agent_message`), `compacted` (`payload.message` summary,
  `trigger`/`tokens_before`). `record_key` = `ordinal` (фолбэк `payload.id`/`call_id`),
  `session_meta`/`turn_context`/`world_state`/`token_usage_record` и неизвестные типы —
  метаданные/пропуск.
- **Нормализация в `NormalizedEvent`:** `event_type=m.room.message`,
  `chat = external session id` (резолвится ingest’ом по source `sessions:<harness>` и
  `chats.external_id`; сессия создаётся `SessionRegistry` как `chat_type='session'`),
  `sender = role`, `ts` из `timestamp` (RFC3339→ms, отсутствие → 0),
  `content = {msgtype, body=full text, transcript:{role, kind, harness, session_id,
  parent_session_id, agent_kind, is_sidechain, record_key, tool_name, files, cwd, model}}`;
  `json` = исходная запись целиком (lossless). `role` ∈ `user|assistant|tool`,
  `kind` ∈ `message|decision|tool_use|tool_result|attachment|system` (эвристика
  `decision`: `decision:`/`решение:`/`decided`/`we decided`/`принято решение`/`итог:`).
  Колонка `role` в `messages` не добавлялась: `ingest` поднимает ключи
  `content.transcript` на верхний уровень `messages.metadata` (рядом с `content`/`mxc`),
  поэтому `metadata.role`/`metadata.kind`/`metadata.files` заполняются в ingest-TX.
  `event_id = sha256(session_id + ":" + uuid|ordinal)` (64 hex), идемпотентен для
  рестартов/повторного чтения. Compaction-маркер дополнительно пишется в `events`
  как non-message событие `session.compaction` (без проекции в `messages`).

## Watcher/tailer (`core/src/tailer.rs`)

- **Отклонение (чекбокс `notify` в плане оставлен `[ ]`, требует принятия
  владельцем):** используется переносимый **polling-watcher** вместо `notify`
  (крейт `notify` отсутствует в offline-кэше Cargo; новые тяжёлые зависимости не
  добавлялись). Интервал `tailer.poll_interval_ms`, в тестах 20 мс. `Tailer::scan_once()`
  — детерминированный один проход; `Tailer::run(shutdown)`/`spawn(shutdown)`
  (tokio `watch`) — цикл с graceful остановкой; `serve` спавнит watcher только при
  `tailer.enabled=true` и дожидается его при shutdown. Отсутствующие каталоги
  пропускаются безопасно. Один экземпляр в процессе; межпроцессного lock нет
  (параллельные экземпляры защищены только dedup по `event_id`, offset-гонка не
  рекомендуется).
- **Каталоги из конфига:** `tailer.claude_projects_dir` (дефолт `~/.claude/projects`),
  `tailer.codex_sessions_dir` (дефолт `~/.codex/sessions`), `~/` раскрывается через
  `HOME`; сканируются только `.jsonl` под этими корнями, пропускаются symlink,
  `tool-results/`, `file-history/`, `.orphaned-*`, `*.superseded-*`. Claude-корень →
  harness `claude_code`, Codex-корень → `codex`.
- **Курсоры:** только `core_file_cursors` (PK `(source_id, path)`,
  `source_id = "sessions:<harness>"`), поля `device`, `inode` (unix MetadataExt),
  `byte_offset`, `last_uuid`, `updated_at`; upsert диалектный
  (`ON CONFLICT ... DO UPDATE`/`ON DUPLICATE KEY UPDATE`). `get_file_cursor()` —
  read helper. Рестарт с существующим offset не перечитывает обработанное.
  Неполная последняя строка без `\n` в пределах лимита не парсится и не сдвигает
  offset (ждёт завершения); при дописывании `\n` строка забирается. Чтение
  файла ограниченное (чанки 64 KiB, не `read_to_end`), буфер строки не растёт
  больше `max_line_bytes`; строка с `\n` длиннее лимита пропускается + `errors++`.
  Незавершённая строка, уже превысившая `max_line_bytes`, безопасно
  пропускается без роста памяти: ошибка логируется/считается, её прочитанные
  байты сдвигают курсор (после появления `\n` остаток продолжает обработку).
  Битый JSON/не-UTF8 строки логируются/пропускаются и считаются в `errors`;
  ошибка чтения/parsing одного файла не валит остальные. Файловые stat/read/parse
  операции в `scan_once` выполняются в `spawn_blocking` (листинг корней — тоже),
  async-исполнитель не блокируется; `scan_once` сериализован process-level tokio
  `Mutex` (poll-цикл и checkpoint не гоняют курсор). После ingest деривация
  сообщений и запись fallback-compaction — non-fatal: ошибка логируется
  (`warn`) + `report.errors++`, курсор сохраняется/сдвигается, остальные строки и
  файлы продолжаются (ingest уже закоммичен).
- **Ротация/truncation:** если `size < byte_offset` или сменились `device`/`inode`,
  offset сбрасывается в 0 (курсор обновляется device/inode); повторная запись
  дедуплицируется `event_id` (events/messages идемпотентны). Пустой файл с reset
  сохраняет offset 0.
- **Запись:** парсинг → `SessionRegistry::register/find` (idempotent, source
  `sessions:<harness>`, chat `session`, parent для subagent, `agent_kind=subagent`,
  cwd/model обновляются при появлении) → один батч `Ingestor::ingest(source_id,
  "tailer", events)` (единая точка записи) → **отдельный post-commit шаг
  деривации** `derive_message` (normalized_body/token_count/salience/metadata,
  не в ingest-TX) → fallback compaction rows. Курсор сохраняется после успешного
  ingest/обработки; ошибка ingest оставляет offset прежним (retry безопасен).

## Tool-noise политика (`core/src/tool_noise.rs`)

`normalize_message(role, kind, text, NormalizationConfig, duplicate_of)` →
`NormalizedBody {text, class, truncated, content_hash, duplicate_of}`:
- `user` — полностью; `assistant/decision` — полностью (приоритетно);
  `assistant/message` — полностью.
- `assistant/tool_use` — кратко: обрезка до `tool_args_budget_chars` с маркером
  `…[truncated tool args: N chars total; full text in events.json]`, class `tool_use_args`.
- `tool` test log (эвристика по маркерам `test result:`/`failures:`/`running `+
  `cargo test|pytest|error[` и т.п.) — только строки ошибок/предупреждений/паник
  + хвост 20 строк в бюджете `test_log_budget_chars`, class `test_log`;
  маркер обрезки добавляется только при реально выкинутых строках и не выводит
  тело за бюджет, короткий лог получает `truncated=false`; распознавание
  покрывает cargo test/pytest/`running N tests`/`... ok`/`FAILED test_` без
  ложных срабатываний на обычный код/дамп (unit-тесты).
- `tool` большой вывод (длиннее `dump_budget_chars`) — голова-сниппет до бюджета
  + маркер `…[truncated dump: N chars omitted, M chars total; full text in events.json]`,
  class `file_dump`; иначе `tool_result` / `attachment` / `system`.
- repeated output: для `tool`-вывода длиной ≥ `repeated_min_chars` считается
  `content_hash = sha256(role:kind:full_text)`; в `derive_message` ищется более
  раннее сообщение того же чата с тем же `content_hash` в metadata; при находке
  `normalized_body = "[repeated output; first seen in event <first_event_id>]"`,
  metadata `duplicate_of = <first_event_id>`, `noise_class=duplicate`, salience 0.02.
  Дедуп работает по чату (включая субагентов отдельно).
- Полный текст всегда остаётся в `events.json` (raw JSON записи) и в
  `messages.text_body` (проекция ingest не режется). В `normalized_body` —
  нормализованный вариант; `derived_metadata` сохраняет существующую metadata
  (`content`, transcript-поля) и добавляет `role`, `kind`, `noise_class`,
  `normalized_truncated`, `normalized_chars`, `token_count`, `salience`,
  `content_hash`/`duplicate_of` при наличии, `token_estimator`,
  `token_estimated=true`, `token_estimate_safety_margin=true`.

## FTS и поиск по `normalized_body` (миграции `00000002_*`)

Новые backend-миграции после `00000001_*` (common-миграций нет; SQLite: 7
применений, обновлён `core/tests/schema.rs`):
- `sqlite/00000002_sqlite_messages_fts_normalized.sql`: пересоздаёт
  `messages_fts` (`fts5(normalized_body, content='messages')`), заполняет
  `COALESCE(NULLIF(normalized_body,''), text_body)` и пересоздаёт триггеры
  insert/update(of text_body, normalized_body)/delete с тем же COALESCE.
- `postgres/00000002_postgres_messages_fts_normalized.sql`: пересоздаёт
  generated `text_search` tsvector (russian+english) по
  `COALESCE(NULLIF(normalized_body,''), text_body, '')` и GIN-индекс.
- `mysql/00000002_mysql_messages_fts_normalized.sql`: добавляет FULLTEXT индекс
  `idx_messages_normalized_body(normalized_body)`.
- `core/src/repo.rs`: `search_fts`/`search_like` всех диалектов выбирают
  `COALESCE(NULLIF(normalized_body,''), text_body)` для body/snippet и LIKE;
  MySQL-ветка выбирает `MATCH(text_body)` при пустом normalized_body и
  `MATCH(normalized_body)` иначе (GREATEST score). `mcp/tools.rs::search_messages`
  берёт body для сниппета через новый `mcp/store.rs::get_message_search_body`
  (normalized_body, если заполнен, иначе text_body). `SearchProvider`/`search_messages`
  наследуют выборку; удалённый шум из обрезанного дампа не находится ни через FTS,
  ни через LIKE-fallback.

## Токены и salience (`core/src/tokens.rs`)

- `pub trait TokenEstimator { fn name(&self) -> &str; fn estimate(&self, text: &str) -> usize; }`;
  v1 `HeuristicTokenEstimator` (`name="heuristic_v1"`): непустой текст → ceil(не-кириллица/4
  + кириллица/2.5 + слова*0.15 + пунктуация*0.05), минимум 1; пустой → 0.
  Калибровка — unit-тесты на EN/RU/code фикстурах; это **оценка с запасом**, не
  точный токенизатор Claude/OpenAI (`tiktoken-rs` не добавлялся). `metadata()`
  даёт `token_estimator="heuristic_v1"`, `token_estimated=true`,
  `token_estimate_safety_margin=true`.
- `salience_for(role, kind, duplicate)`: decision 0.95/0.9 > user 0.8 >
  assistant 0.6–0.65 > assistant tool_use 0.35 > attachment 0.25 > tool 0.2 >
  system 0.15 > duplicate 0.02.
- `derive_message` (post-commit tailer step) пишет `normalized_body`,
  `token_count` (оценка по normalized body, i64), `salience` (f64/REAL) и
  metadata; ingest-TX эти поля не заполняет (тест
  `ingest_single_write_path_does_not_fill_derived_fields_in_tx`).

## Протокол сжатия (`core/src/session_protocol.rs`)

Роутер `session_protocol::router(Arc<DbPool>, bearer_token, TailerConfig)`
смонтирован в `serve` на `server.bind:api_port` merged с backfill API router;
общая bearer-auth модель: глобальный токен из `server.mcp_bearer_env` разрешает
любую известную сессию; активный `http`-binding токен (из `session_bindings`,
sha256 lookup) — только свою сессию (чужая сессия в path/body → `403`). Нет
токена/неверный/отозванный/не-http → `401` (`WWW-Authenticate: Bearer`), токены
не логируются; `session_id` в path/body сам по себе не авторизует. `{id}` —
внутренний `session_id` или уникальный `external_session_id` (через новый
`SessionRegistry::find_session_by_external_any`).

- `POST /sessions/{id}/checkpoint` (PreCompact): для глобального bearer сначала
  выполняется синхронный `Tailer::scan_once()` в `spawn_blocking`-чтении с
  таймаутом 30 с (ошибки/таймаут логируются; хвост дотягивается по
  `core_file_cursors`, новая сессия из файла успевает зарегистрироваться), затем
  `resolve_session` (`{id}` — internal или уникальный external; неизвестная →
  `404`); для binding-токена сессия/scope проверяются до скана. Создание
  checkpoint сериализовано process-level `Mutex` (конкурентные/повторные вызовы
  дедуплицируются в одну строку `deduplicated=true`). `create_pre_compact_checkpoint`
  вычисляет `covered_to_event_id` = последний event_id проекции `messages` чата
  (DESC ts,id), собирает детерминированный `state_json` из `session_state`
  (`current_task`, `decisions`, `constraints`, `open_questions`, `files_touched`)
  и `session_notes` (kind decision/constraint/todo/open_question + список
  notes), плюс `active_files`/`artifacts` = union путей из
  `session_state.files_touched` и `messages.metadata.files` (transcript tool
  paths), сортировка BTree; поля `task/plan/active_files/files/artifacts/
  decisions/constraints/rejected_hypotheses/pending_actions/open_questions/notes/
  covered_to_event_id/session_state_version/sources/provenance`. `sources`:
  `agent`/`server`/`unset`; пустые agent-поля (`task=null`, arrays `[]`) с
  source `unset` (эвристика не выдаётся за факт). `token_estimate` — эвристика
  по `state_json`. Повторный вызов без новых событий/изменений возвращает
  последний `pre_compact` checkpoint с `deduplicated=true` (дубль не создаётся);
  новый — с `parent_checkpoint_id` от последнего checkpoint и новым ULID.
  Ответ `200 {checkpoint_id, parent_checkpoint_id, trigger_kind, covered_to_event_id,
  state_json(object), token_estimate, created_at, deduplicated}`.
- `POST /sessions/{id}/compaction` (SessionStart source=compact): JSON body
  `{summary|summary_text?, covered_range:{from_event_id|from, to_event_id|to}?
  или from_event_id/to_event_id, pre_tokens?, post_tokens?, summary_tokens?,
  model?, prompt_hash?, trigger?}`. `from_event_id` по умолчанию — `to_event_id`
  прошлого compaction-события; `to_event_id` — последний message event чата;
  `summary_text` по умолчанию `""`, `summary_tokens` — оценка summary (0 для
  пустого), `trigger_kind` lowercase (default `auto`). Пишет `compaction_events`
  (`compaction_id` ULID, `trigger_kind`, from/to, summary_text, summary_tokens,
  pre_tokens, post_tokens, model, prompt_hash, created_at) и **спавнит фоновую
  детерминированную пересборку `session_state`** (`tokio::spawn
  rebuild_session_state`; HTTP не блокируется; LLM/AI-key не требуется,
  ответ честно помечает `state_rebuild:{scheduled:true, mode:
  "background_deterministic", ai_required:false}` — AI-очередь не задействована).
  `rebuild_session_state_with_context` делегирует каноническому
  детерминированному билдеру brief задачи 20 (`rebuild_brief_with_summary`:
  секции источника, pinned notes/superseded, provenance, строгий бюджет
  `max_brief_tokens`, инкремент `session_state.version`) и вызывает
  `session_mcp::trigger_summary_rebuild` с реальным `config.session_tools` и
  `SummaryAiContext`: при feature `ai` + `ai.enabled` + готовом ключе/
  очереди tasks `ai_summarizer/summarize` (mode batch) сохраняют
  `summary_nodes` через воркер очереди 13, иначе строится детерминированный
  `model=NULL`; подробности — [session-mcp.md](session-mcp.md). Ответ `200` с
  полями
  записи + `external_session_id` + `state_rebuild`.
- **Fallback без хука:** tailer, увидев compaction-маркер в JSONL, после ingest
  пишет `compaction_events` с детерминированным `compaction_id =
  "tc_" + sha256(session_id + ":" + record_key)` (идемпотентно `ON CONFLICT DO
  NOTHING`/`ON DUPLICATE KEY UPDATE`), `trigger_kind` из маркера (Codex
  `compacted` без trigger → `auto`, Claude `compact_metadata.trigger` или
  `auto`), `summary_text` = summary маркера (Claude compact_boundary обычно `""`,
  Codex `payload.message`), `from_event_id` = предыдущий `to_event_id`
  compaction/`covered_to_event_id` checkpoint или NULL, `to_event_id` =
  последний message event чата с `origin_server_ts <= marker.ts` (фолбэк —
  последний event чата), `pre_tokens` из маркера. Разрыв покрытия: helper
  `session_protocol::list_compactions(pool, session_id)` возвращает строки с
  `gap: true` для fallback-id префикса `tc_` или пустого summary; это то, что
  `session_status` (20) должен показывать как gap. Ручная rehydrate — те же
  `session_brief`/`session_recall` (20).
- **Подсказка после compact:** `POST /sessions/{id}/post-compact-context`
  (auth как выше) и `POST /hooks/session-start` (Claude `SessionStart` hook
  input JSON `{source, session_id}`; auth глобальный bearer или binding,
  подсказка только при `source == "compact"` (missing/startup/resume/fork/clear →
  явный `200 {}` без инъекции), неизвестная session (в т.ч. с глобальным
  bearer) → `404`). Ответ (`post_compact_context_json`):
  `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":
  "Сессия <external> (session_id <internal>). После сжатия вызови
  session_brief() + session_recall(<текущая задача>), чтобы восстановить
  контекст и решения."}}` — валидный формат Claude command-hook (stdout JSON
  добавляется в контекст; для hook-конфига достаточно curl с
  `Authorization: Bearer $CHATSINK_MCP_TOKEN` и `--data-binary @-` на
  `/hooks/session-start`).

## Конфиг

`TailerConfig` в `AppConfig.tailer` (serde defaults, PartialEq/Serialize):
`enabled` (дефолт **false** — чтобы минимальные/тестовые конфиги случайно не
сканировали реальные каталоги; в корневом `config.yaml` явно `true`),
`poll_interval_ms=1000`, `claude_projects_dir="~/.claude/projects"`,
`codex_sessions_dir="~/.codex/sessions"`, `normalization:{dump_budget_chars=4096,
test_log_budget_chars=3000, tool_args_budget_chars=500, repeated_min_chars=1024}`,
`max_line_bytes=16777216`. Валидация `validate_tailer()` →
`ConfigError::InvalidTailer` (все числовые поля > 0). Корневой `config.yaml`
дополнен секцией `tailer` с полным набором дефолтов и `enabled: true`.
Существующие конфиги без `tailer` валидны; `--no-default-features` и
`--features media` компилируются (модули не feature-гейтятся).

## Проверки задачи 19

`core/tests/jsonl_tailer.rs` (target `jsonl_tailer`, 10 тестов, SQLite +
временные файлы в `std::env::temp_dir()`): incremental append/курсор
`core_file_cursors`/роли+kind+metadata/decision>tool salience/model; sidechain
Claude `subagents/agent-*.jsonl` и Codex `session_meta.parent_thread_id` +
`thread_source=subagent`; restart с новым pool/tailer без дублей; недописанная
строка без newline ждёт и затем ingest’ится; битый JSON логируется/пропускается;
truncation и замена файла (inode) сбрасывают offset и дедуплицируют `uuid`;
Codex fallback `compacted` → `compaction_events` summary="" + `gap:true` +
идемпотентность; PreCompact endpoint синхронно ingest’ит последнее сообщение,
`session_checkpoints`/`state_json` (task/active_files/decisions/constraints/
covered_to), повторный вызов `deduplicated:true` без дубля; compaction endpoint
пишет `compaction_events` (from/to/pre/post/model/prompt_hash) и фоново
пересобирает `session_state` (version/brief_md); auth endpoints
401/403/404, own binding token принимается; hook
`additionalContext`/`session_brief()`/`session_recall`/`source=startup → {}`;
tool-дамп >100 КБ: полный текст в `events.json`/`text_body`, `normalized_body`
обрезан (`truncated dump`), повторный дамп `metadata.duplicate_of`, FTS и
`search_messages` находят видимый маркер и не находят выкинутый шум; ingest
без деривации оставляет `normalized_body=NULL`, `token_count=0`, `salience=NULL`
и `metadata.role/kind`; polling watcher подхватывает дописанную строку и
останавливается по shutdown. Ревью-дополнения: огромная строка без `\n`/с `\n`
(1 МБ/4 КБ при `max_line_bytes=256`) читается bounded-чанками, ошибки учтены,
валидные строки обработаны, курсор корректен; ошибка post-commit деривации
(SQLite trigger на UPDATE) не фатальна — ingest обеих строк прошёл, `errors++`,
курсор сдвинут, повторный poll не перечитывает; Codex `response_item`
`agent_message`/`user_message` ингестятся с ordinal/role и raw в `events.json`;
повторный fallback-compaction после replay через смену inode/truncation не
плодит дубль; новая сессия только в файле при `tailer.enabled=false` +
два конкурентных `POST /sessions/{external}/checkpoint` с глобальным bearer
создают сессию/checkpoint без дублей, равные timestamp дают детерминированный
`covered_to_event_id`; parser-тест смешанного `[text, tool_use]` и
subagent-parent по каталогу; hook missing/startup source → `{}`, неизвестная
session → `404`.

Прогнано (общий `CARGO_TARGET_DIR=se-memory/tmp/shared-target`,
`--offline --locked`): `cargo test --offline --locked -p se-memory-core --lib` (176 passed),
`cargo test --offline --locked --test jsonl_tailer`
(10 passed) и `--test sessions_registry --test schema --test mcp_core --test
mcp_projects --test ai_queue --test backfill_jobs --test cli` (все passed),
`cargo test --offline --locked --test ingest` (4 passed), `cargo fmt --all --
--check`, `cargo clippy --offline --locked --all-targets -- -D warnings`,
`cargo check --offline --locked --no-default-features`,
`cargo check --offline --locked --no-default-features --features media`.
Env-gated live PostgreSQL/MySQL smoke (`SEMEMORY_TEST_PG_URL`/
`SEMEMORY_TEST_MYSQL_URL`) не запускались (URL не заданы); новые
Postgres/MySQL миграции и ветки поиска проверены только компиляцией и
SQLite-прогоном.

## Отклонения / честные ограничения

- **Polling вместо `notify`:** `notify` отсутствует в offline-кэше, крейт не
  добавлялся (документированное отклонение задачи 19); watcher опрашивает файлы
  с `poll_interval_ms`.
- **Токены — эвристика `heuristic_v1`** с флагом `token_estimated=true` и
  запасом; `tiktoken-rs`/токенизатор Claude не подключены.
- **Пересборка `session_state` после compaction** — фоновая задача: brief
  всегда детерминированный; `summary_nodes` идут через AI-очередь 13 при
  enabled/готовом AI-клиенте, иначе детерминированный `model=NULL`
  (ответ endpoint’а по-прежнему помечает `mode=background_deterministic`,
  что относится к brief; AI-ключ для brief не нужен). Полные session MCP-tools
  (brief/recall/status/gaps/notes/checkpoints/summary) — задача 20
  ([session-mcp.md](session-mcp.md)); leases P2 не реализованы.
- **Claude/Codex живые хуки и реальные транскрипты** не запускались: проверка
  на фикстурах; точные поля Claude subagent/compact_boundary и Codex rollout
  могли меняться между версиями (парсер defensive, неизвестное
  пропускается). Cursor вне MVP. Живые PG/MySQL стенды не проверялись.
- **Межпроцессного lock для tailer нет** (один экземпляр в `serve`);
  повторный ingest защищён детерминированным `event_id`.
