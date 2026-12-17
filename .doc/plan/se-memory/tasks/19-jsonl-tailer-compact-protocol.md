# 19 — JSONL-tailer и протокол вокруг сжатия

**Этап:** M4.5 · **Порядок:** 19 · **Зависит от:** 04, 18 · **Блокирует:** 20, 22

## Цель

Lossless-ingest транскриптов напрямую, минуя лимит Matrix-replay (20 пар): watcher JSONL → общий `ingest()`; и протокол §3.3 источника: flush хвоста перед сжатием харнесса и подсказка агенту после.

## Вход

- `.doc/Бесконечные сессии.txt` §3.2, §3.3; формат файлов — отчёт задачи 17; ingest — задача 04

## Работы

- [x] Парсер транскриптов (общий модуль, переиспользуется bulk-импортёром задачи 22): user/assistant/tool_use/tool_result, sidechains субагентов (`parent_session_id`), compaction-записи; сессия = chat(`session`). Каждому сообщению присваивается `role` (user|assistant|tool) — в `messages.metadata.role` (колонки role в ядре нет, новую не заводим) и грубый `kind` для recall (decision — по эвристике источника в задаче 20); `agent_kind` сессии при создании sidechain — subagent — *сделано: `core/src/transcript.rs` (Claude/Codex, `TranscriptParser`, `ParsedItem`, `deterministic_event_id`), `metadata.role/kind` через flatten `content.transcript` в ingest, subagent parent/kind; фикстуры в `jsonl_tailer`*
- [x] Watcher на `notify`: каталоги по харнессам из задачи 17; инкрементальный offset-чекпоинт per-file только в `core_file_cursors` (задача 18, аудит A5), идемпотентный `event_id = hash(session_id, uuid записи)`; рестарт не перечитывает обработанное; ротация/truncation файла (размер уменьшился или сменились device/inode) — offset сбрасывается, дедуп по хэшу защищает от повторной записи — *сделано: polling-watcher вместо `notify` (крейт отсутствует в offline-кэше, задокументированное отклонение), `core/src/tailer.rs`, курсоры только в `core_file_cursors`, недописанная строка ждёт newline, truncation/inode reset; `serve` спавнит при `tailer.enabled`*
- [x] Tool-noise политика (таблица источника «Бесконечная память» §5.6) в `messages.normalized_body` вместо обрезки «как получится»: user — полностью; assistant decision — приоритетно целиком; tool_use args — кратко; file dump — дедуп/нормализация + snippet; test log — только ошибки и хвост; repeated output — дедуп с ссылкой на первое событие в metadata. Полный текст всегда в `events.json`; FTS для сессионных сообщений индексирует `normalized_body`, если заполнен, иначе `text_body`; `search_messages` ядра (15) наследует выборку через `SearchProvider`. Исходная нормализация (обрезка дампов до бюджета + дедуп повторяющихся) — базовый минимум этой политики: обрезка дампов до бюджета + дедуп повторяющихся (полный текст — в `events.json`, в проекцию/индекс — нормализованный вариант) — *сделано: `core/src/tool_noise.rs` (user/decision полностью, tool_use args кратко, file dump обрезка+snippet, test log ошибки+хвост, repeated `duplicate_of`), `messages.normalized_body` post-commit деривацией; FTS-миграции `00000002_*` (SQLite/PG/MySQL) и COALESCE в поиске/сниппете (`repo.rs`, `mcp/store.rs`, `mcp/tools.rs`)*
- [x] Подсчёт токенов per message и `salience` (decision > tool_noise — эвристика по типам блоков); асинхронно, не в ingest-TX. Реализация оценщика (аудит B6): трейт `TokenEstimator`; v1 — эвристика (символы/подсчёт по словам с калибровкой на фикстурах) с флагом «оценка» в метаданных, опционально `tiktoken-rs` для OpenAI-совместимых моделей; точный токенизатор Claude недоступен — не обещать точность, для бюджетной упаковки брать запас — *сделано: `core/src/tokens.rs` (`TokenEstimator`, `HeuristicTokenEstimator` с калибровкой на EN/RU/code фикстурах, metadata `token_estimator=heuristic_v1`/`token_estimated=true`), `salience_for` decision>user>assistant>tool_noise>duplicate; деривация после ingest-TX (тест подтверждает, что ingest не пишет поля)*
- [x] Протокол сжатия: `POST /sessions/{id}/checkpoint` (PreCompact) — синхронно дотянуть хвост транскрипта, затем создать `session_checkpoints(trigger='pre_compact', covered_to_event_id=<последний заингещенный>)` с детерминированно собираемой частью `state_json` (task/files/decisions из `session_state` и заметок; агентское дополнение — через tool в задаче 20); `POST /sessions/{id}/compaction` (SessionStart source=compact) — summary, covered_range, pre/post tokens, model/prompt_hash → запись `compaction_events`, постановка пересборки `session_state` в AI-очередь/фоновую задачу. Fallback без хука: tailer обнаруживает compaction-маркер в транскрипте (формат — задача 17) → `compaction_events` с пустым summary и разрывом покрытия, который `session_status` покажет как gap; ручная rehydrate в этом случае — те же `session_brief`/`session_recall` (20) — *сделано: `core/src/session_protocol.rs` + `cli.rs` merge на `api_port` (bearer/HTTP binding auth, `{id}` внутренний или уникальный external), `/sessions/{id}/checkpoint` синхронный tail+`state_json`/идемпотентность, `/sessions/{id}/compaction` + фоновая детерминированная пересборка `session_state` (без LLM, честно `mode=background_deterministic`), fallback compaction-маркер → `compaction_events` с `gap` (`list_compactions`), ошибки 401/403/404*
- [x] Подсказка после compact (шаг 5 источника): hook-инжекция additionalContext «вызови `session_brief()` + `session_recall(<текущая задача>)`» — endpoint/скрипт-обёртка для hook-конфига харнесса, формат по выводу задачи 17 — *сделано: `POST /sessions/{id}/post-compact-context` и `POST /hooks/session-start` (Claude hook input `{source,session_id}`, `source!=compact → {}`), ответ `hookSpecificOutput.additionalContext` с `session_brief()`+`session_recall(...)`; тест на JSON/формат*

## Не входит

Session MCP-tools (20), bulk-скан всех старых файлов одной пачкой (22; tailer работает инкрементально с момента запуска), замена сжатия харнесса (запрещено источником §4).

## Приёмка

- [x] На тестовых JSONL-фикстурах: tailer забирает новые строки при дописывании файла; рестарт без дублей; sidechain-сессия связана с родительской — *сделано: тесты `core/tests/jsonl_tailer.rs` (Claude/Codex фикстуры, append/restart/cursors, sidechain parent+agent_kind=subagent, роли/kind, partial line, bad JSON, truncation/inode)*
- [x] Симуляция PreCompact: checkpoint ingest’ит хвост до «сжатия», после которого в БД есть всё, включая последнее сообщение — *сделано: тест `checkpoint_compaction_hook_endpoints_auth_and_precompact_tail_sync` (непросканированный хвост попадает в БД после checkpoint, `session_checkpoints`/`state_json`/covered_to, dedup, compaction_events, фоновая пересборка, auth)*
- [x] Tool-дамп на 100 КБ хранится в `events`, но в `messages`/индексе — обрезанная нормализованная версия — *сделано: тест `tool_dump_100kb_is_truncated_in_normalized_body_deduped_and_searchable` (events full, normalized_body обрезан, repeated `duplicate_of`, FTS/search_messages находят маркер и не находят выкинутый шум)*

## Проверка

```bash
cargo test --quiet --test jsonl_tailer
```

*Итог 19 (2026-12-17, ветка `feat/19-tailer`):* 6 тестов target `jsonl_tailer`
зелёные; также прогнаны `schema`, `sessions_registry`, `mcp_core`,
`mcp_projects`, `ai_queue`, `backfill_jobs`, `cli`, `ingest`, `cargo fmt --all -- --check`, `cargo clippy --offline --locked --all-targets -- -D warnings`,
`cargo check --offline --locked --no-default-features` и `--features media`.
Отклонения: polling вместо `notify` (нет в offline-кэше), эвристика токенов
`heuristic_v1` с флагом оценки, пересборка `session_state` фоновая
детерминированная (не LLM), живые хуки/Claude/Codex и env-gated PG/MySQL не
запускались (фикстуры/SQLite). Подробности — `.doc/state/tailer.md`.
