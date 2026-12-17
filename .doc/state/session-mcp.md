# Session MCP tools, brief и recall (задача 20, M4.5)

**Обновлено:** 2026-12-18, ветка `feat/20-session-mcp` (от main `653915e`).
Фактическое состояние кода; контракт —
`.doc/plan/se-memory/tasks/20-session-mcp-tools-recall.md`, источник —
`.doc/Бесконечные сессии.txt` §3.3–§3.6/§5 и
`.doc/Бесконечная память сесии.txt` §§3–9, кап MCP-output — отчёт задачи 17
(`MAX_MCP_OUTPUT_TOKENS` default 25000).

## Модуль `core/src/session_mcp.rs`

Модуль всегда компилируется (не feature-gated), экспортируется в
`lib.rs`; MCP-обёртки — в `mcp/server.rs` (feature `mcp`). Все функции
работают через `DbPool` с диалектными плейсхолдерами (SQLite/PostgreSQL/
MySQL); фактически тесты и бенчи прогонялись на SQLite.

- **Детерминированный brief** (`rebuild_brief_with_summary`,
  `rebuild_brief`, `session_brief`): без LLM, строго секции `Текущая задача /
  Принятые решения / Ограничения / Открытые вопросы / Файлы/модули в работе /
  Последние важные события`, бюджет `max_brief_tokens=2000` (источник
  1500–2500); каждый пункт с provenance (`[note:<id> ...]`, `[event:<id>]`,
  `[compaction:<id>]`, `[checkpoint:<id>]`, `[session_state]`).
  Решения/ограничения — в первую очередь из `session_notes` (pinned выше,
  superseded исключаются; append-only строка в БД остаётся), плюс явные
  `session_state.decisions/constraints/open_questions` (значения,
  совпадающие с телами заметок, не дублируются/не воскрешают superseded).
  `Текущая задача`: `session_state.current_task` → task последнего
  checkpoint → последний `user` message с явной пометкой
  `fallback=last_user_message` (эвристика не выдаётся за agent-поле).
  Файлы: `files_touched` + artifact-заметки + пути из
  `messages.metadata.files`/`content.transcript.files` с event provenance.
  События: последние compaction summaries (пустой fallback — с пометкой
  `coverage gap`) + важные сообщения (`decision`/`user`/salience ≥ 0.55).
  `version` инкрементируется при каждой пересборке (serialize через
  process-level `BRIEF_LOCK`); `session_brief` возвращает
  `{session_id, version, stale, budget_tokens, used_tokens, brief_md,
  truncated}` и `stale=true`, если последний compaction/note/checkpoint
  новее `session_state.updated_at`. Если `session_state` ещё нет,
  `session_brief` лениво строит его (v1).
  Триггеры: `session_note` — синхронно; compaction endpoint/flush
  (`session_protocol::rebuild_session_state`) — фоновая задача +
  `summary_nodes`; tailer fallback compaction (`tc_...`) —
  `spawn_background_rebuild` (brief + summary_nodes). `session_checkpoint`
  (manual) — синхронная пересборка brief.

- **Notes** (`session_note`, `NoteInput`): только в bound-сессию, append-only
  (`note_id` ULID), `kind=decision|constraint|todo|artifact|warning`
  (внутренне также `open_question`/`question`), `pinned` по умолчанию true
  для decision/constraint, иначе false; `evidence_event_ids` валидируются как
  сообщения этой же сессии (чужой event → ошибка), `supersedes` — существующая
  заметка этой же сессии; `created_by` ∈ `agent|hook|user|plugin` (default
  `agent`). После insert — синхронный rebuild brief, ответ содержит
  `note_id/.../brief_version`.

- **Checkpoints** (`session_protocol::create_agent_checkpoint`,
  `session_checkpoint`, `session_resume`): `state?` валидируется по ключам
  (`task/plan/active_files|files/artifacts/decisions/constraints/
  rejected_hypotheses/pending_actions/open_questions/notes`, неизвестный ключ
  или неверный тип → ошибка). Сервер собирает детерминированную часть
  (`collect_state_parts`: task/notes/файлы из `metadata.files`,
  `covered_to_event_id` — последний message, provenance/sources) и
  объединяет с agent-полями (union массивов, `sources.* = agent` где агент
  дал непустое значение), пишет `session_checkpoints` с `parent_checkpoint_id`
  и `trigger_kind=manual`, синхронно пересобирает brief. `session_resume`
  возвращает последний (или указанный в этой же сессии) checkpoint +
  `session_brief` + подсказку про wrapper/hook; чужой checkpoint id →
  ошибка. `post_compact_context_json` расширен упоминанием
  `session_resume()` (по-прежнему содержит `session_brief()` и
  `session_recall`).

- **Status** (`session_status`): точная схема
  `{session_id, indexed_messages, last_indexed_event_id, last_compaction,
  estimated_context_tokens, compact_threshold_tokens, gaps[], brief_version}`.
  `last_compaction` — id последнего compaction-события или null;
  `estimated_context_tokens` = `post_tokens` последнего compaction + сумма
  `token_count` сообщений после его `to_event_id` (без compaction — сумма
  всех; если `token_count=0` у сообщений — heuristic-оценка по телам);
  `gaps`: compaction-строки с `gap=true` (`tc_`/пустой summary) как
  `kind=compaction, reason=compaction_without_precompact_summary`, отсутствие
  `pre_compact` checkpoint при наличии сообщений (`no_precompact_checkpoint`),
  а также `tailer_cursor` gap, если у чата есть events с provenance `tailer`,
  но нет ни одного `core_file_cursors` для harness. Пустые значения
  корректны (`null`/`[]`/0).

- **Recall** (`session_recall`, `project_recall`, `RecallRequest`):
  `scope=session|subtree|project|global|auto`; default — `session` для main и
  `subtree` для `agent_kind=subagent` (своя сессия + разрешённый
  родительский контекст: предки + потомки по `parent_session_id`);
  `auto` при `< auto_project_fallback_min_hits` (3) хитах в сессии и
  наличии project-binding применяет project fallback и помечает
  `scope="project"`, `scope_extended=true`, `requested_scope="auto"`,
  `suggestion`; `global` — только явным `scope=global` (scope priority 0.4).
  `project_recall` — обёртка тем же движком с project scope (project_chats,
  не отдельный поиск), всегда `scope="project"`, `scope_extended=true`,
  `outside_session_scope=true`, `explicit_project_scope=true`,
  `project_id`; session-bound токен может запрашивать только свой project
  (чужой project_id → Forbidden), global bearer обязан передать project_id.
  Scope-таргеты: `session` = chat текущей сессии; `subtree` = чаты сессий
  предков/потомков; `project` = чаты `project_chats`; `global` = все чаты.
  Чужие события не попадают в выдачу (проверка `row.chat_id ∈ target.chats`).
  `session_id` в аргументах игнорируется (schema hint), авторизация только по
  серверному `SessionScope`.

- **Ранжирование v1** (без векторов): кандидаты = BM25/`SearchProvider::
  search_scored` (SQLite FTS5 bm25, PG ts_rank, MySQL FULLTEXT; при
  ошибке/пустом результате — LIKE fallback с `fallback=true`) + последние
  150 сообщений scope + до 60 `decision`-сообщений + evidence pinned-заметок.
  `score = RRF(BM25, vector=0) × recency_decay × salience_weight ×
  pinned_boost × scope_priority`, где `RRF = 1/(60+rank)` (не-FTS
  лексический/decision fallback — малая база), `recency_decay =
  0.5^(age/7d)` (floor 0.05, отсчёт от max ts в кандидатах — детерминированно),
  `salience_weight = 0.5 + salience`, `pinned_boost`: pinned evidence 4.0,
  decision 2.5, иначе 1.0; `scope_priority`: session 1.0, subtree 0.85,
  project 0.6, global 0.4. Diversity: одинаковые/почти одинаковые
  (Jaccard ≥ 0.8 по токенам) сниппеты и `duplicate_of` схлопываются до
  первого с пометкой `…[+N similar duplicate(s) collapsed]`. Сниппет —
  из `normalized_body` (fallback `text_body`) через `repo::snippet`/head,
  ≤ `max_snippet_chars=500`; полные тексты/1MB tool-дампы не отдаются.

- **Бюджетная упаковка** (`pack_recall_response`, timeline/expand/brief/
  project_brief): эффективный бюджет =
  `min(requested, harness_mcp_output_cap=25000)`; default recall 6000,
  timeline/expand 4000, brief 1500, project_brief 2000; `budget_tokens == 0`
  или `< MIN_BUDGET_TOKENS=32` → ошибка валидации, значения выше cap
  клампятся. `used_tokens` считается `HeuristicTokenEstimator` (`heuristic_v1`,
  задача 19) по фактическому сериализованному ответу; жадная упаковка по
  рангу/странице до бюджета, нарезка только по границам items (сниппет не
  режется посередине item), `truncated=true` при выбросе кандидатов;
  recall-ответ: `{scope, budget_tokens, used_tokens, items:[{event_id, ts,
  role, kind, snippet, expand}], truncated}` + флаги (`fallback`,
  `scope_extended`, `requested_scope`, `suggestion`, `outside_session_scope`,
  `explicit_project_scope`, `project_id` — по случаю); `expand =
  "session_expand(event_id=<id>)"`. `session_timeline` —
  lossless-пейджинг своей сессии по `(origin_server_ts, event_id) ASC`,
  курсор `<ts>:<event_id>`, `next_cursor`, лимит `timeline_max_items=100`
  (default 50), `from_ts/to_ts`; ответ той же бюджетной схеме + `next_cursor`.
  `session_expand(event_id, before=3, after=3, budget_tokens)` — окно того же
  чата `(ts,event_id)` вокруг якоря, before/after clamp 0..20, только события
  своей сессии (чужой event → NotFound-ошибка tool), якорь имеет приоритет
  при упаковке, итог в хронологическом порядке, сниппет ≤
  `max_expand_snippet_chars=1200`, ответ `{scope, anchor_event_id,
  budget_tokens, used_tokens, items, truncated}`.

- **Project brief** (`project_brief`): из core-данных + `summary_nodes`
  (v1; факты плагина 27 позже): цель (description/name + status),
  архитектурные решения/ограничения (pinned/active notes проекта),
  активные задачи (`todo`/`open_question` notes + `session_state.current_task`
  сессий проекта), важные факты (project/session summary nodes), последние
  изменения (5 последних non-deleted сообщений project_chats), ссылки на
  источники (`project:`, `note:`, `session_state:`, `summary:`, `event:`);
  бюджет `budget_tokens` (default 2000, clamp cap), ответ
  `{project_id, scope, budget_tokens, used_tokens, brief_md, references,
  truncated, outside_session_scope}`. Session token — только свой project
  (чужой → Forbidden), global bearer — обязателен `project_id`.

- **Hierarchical `summary_nodes`** (`rebuild_summary_nodes`): уровни
  window (30–50, конфиг `summary_window_messages=40`; `level=1`,
  `scope_type=session`), session (`level=2`), project (`level=3`,
  `scope_type=project`); message-уровень = исходные `events`/`messages`,
  не дублируется. Детерминированная сборка (`model=NULL`, первые
  содержательные фрагменты, provenance `from_event_id/to_event_id`,
  `prompt_hash=sha256(body|event_ids)`, `token_count`, детерминированные
  `summary_id`, upsert идемпотентен, старые derived-узлы scope удаляются).
  Сырой архив `events`/`messages` не изменяется. Триггеры: compaction
  rebuild (endpoint/flush), tailer fallback compaction (фон), лениво в
  recall при большом бюджете; AI-путь — `enqueue_ai_summary`
  (`#[cfg(feature="ai")]`, `AiQueue::enqueue_for_plugin` с
  `ai_summarizer`/`summarize`), проверен тестом постановки pending-задачи и
  отказом при disabled AI; **автоматическое преобразование AI-результата
  обратно в `summary_nodes` не подключено** — гарантированный путь всегда
  детерминированный. Retrieval: при `budget_tokens >= 10000` recall/
  project_recall добавляет `overview` из project/session summary nodes
  (level ≥ 2) с учётом бюджета, drill-down — явный `session_expand`.

## MCP-регистрация и конфиг

- В `ChatSinkMcp`/`list_tools`/`call_tool`/`get_tool` зарегистрированы 10
  новых tools поверх `session_whoami` (итого 22 core tool):
  `session_brief`, `session_recall`, `session_timeline`, `session_expand`,
  `session_note`, `session_checkpoint`, `session_resume`, `session_status`,
  `project_recall`, `project_brief`. Схемы аргументов — JSON schema с
  игнорируемым `session_id` hint; аннотации: read-only/hint=true для
  чтения (`session_whoami/brief/recall/timeline/expand/resume/status/
  project_*`), `session_note`/`session_checkpoint` — `readOnlyHint=false`,
  `destructiveHint=false`, `idempotentHint=false`. Имена добавлены в
  `plugin_tools::CORE_TOOL_NAMES` (плагин не может их перекрыть).
- Авторизация: `session_*` без серверного `SessionScope` возвращают
  MCP tool error (не панику, не 401 на уровне middleware для global bearer);
  HTTP per-session/bearer binding и stdio env (18) дают scope автоматически,
  `resolve_scope` перепроверяет binding/revoke на каждом вызове. `project_*`
  работают с session scope (в пределах своего project) и с global bearer при
  явном `project_id`. Токены не логируются.
- `SessionToolsConfig` в `AppConfig.session_tools` (serde defaults; корневой
  `config.yaml` дополнен): `default_recall_budget_tokens=6000`,
  `default_timeline_budget_tokens=4000`, `default_expand_budget_tokens=4000`,
  `default_brief_budget_tokens=1500`,
  `default_project_brief_budget_tokens=2000`, `harness_mcp_output_cap=25000`,
  `max_brief_tokens=2000`, `max_snippet_chars=500`,
  `max_expand_snippet_chars=1200`, `auto_project_fallback_min_hits=3`,
  `summary_window_messages=40`, `recall_candidate_limit=200`,
  `timeline_max_items=100`, `expand_max_before_after=20`; валидация
  `validate_session_tools` (все >0, окно ≥2) → `ConfigError::
  InvalidSessionTools`. `ChatSinkMcp::with_session_tools_config`,
  `mcp::http::router_with_registry_and_session_tools` и stdio
  `run_stdio_with_registry_stdio_and_config`; `serve`/`mcp` CLI передают
  `config.session_tools`.

## Тесты и замеры (`core/tests/session_mcp.rs`, target `session_mcp`)

13 обычных тестов + 2 ignored-бенча (SQLite, temp-файлы):
compaction → `session_brief` (stale до rebuild, версия/секции/provenance,
summary) + `session_recall` находит pre-compact решение; 1MB/100KB дампы и
5 дублей → recall/timeline ≤ budget, snippet ≤ cap, `expand`, diversity
collapse, lossless timeline paging (27/27); два HTTP-токена разных сессий,
подмена `session_id`, subtree subagent/main, auto→project флаг, global только
явно, `project_recall`/`project_brief` границы и пометки, без scope → tool
error; notes append-only/supersedes/pinned/evidence/created_by/brief
version; checkpoint/resume/hook hint + валидация state; точная схема
`session_status` + fallback gap (`tc_`/пустой summary) + post-compaction
estimated tokens + пустая сессия; ranking (pinned > decision > recent > old,
salience/kind filter, LIKE fallback, diversity); expand окно/clamp/бюджет/
якорь/чужой event; summary_nodes уровни/`model=NULL`/provenance/
идемпотентность/overview/drill-down; AI enqueue (`ai_summarizer/summarize`
pending task + disabled AI error); ошибки/валидация/кламп 25000/LIKE/повторный
ingest без дубля; recovery 10/10 (100% ≥ 90%); latency smoke + budget 100%
на 400 сообщениях.

Фактические прогоны (общий `CARGO_TARGET_DIR=…/tmp/shared-target`,
`--offline --locked`, dev/test profile `debug=0/incremental=false`, SQLite):
- `cargo test --offline --locked --test session_mcp` — 13 passed, 2 ignored;
- ignored bench `latency_p95_under_150ms_bench` (3000 сообщений, 40 вызовов
  `session_recall`, budget 1000, query `bench_unique_target decision`,
  после batch-fetch кандидатов): **p50 ≈ 29.3 ms, p95 ≈ 35.2 ms** на
  dev-стенде (debug, без vector rerank) — `< 150 ms`;
- ignored bench `ten_k_messages_does_not_inflate_ram` (10k сообщений,
  10 вызовов recall, `/proc/self/status VmRSS`): RSS `26.8 MB → 34.1 MB`,
  **delta ≈ 7.3 MB** (< 128 MB порог теста); это процессный RSS теста, не
  отдельный профиль ядра;
- `--test sessions_registry --test jsonl_tailer --test mcp_core --test
  mcp_projects --test mcp_plugin_tools --test ai_queue` — все passed
  (9/10/7/6/7/28); `--lib` (180 passed), `--test cli` (12 passed, stdio
  `tools/list` = 22); `cargo fmt --all -- --check`, `cargo clippy --offline
  --locked --all-targets -- -D warnings`, `cargo check --offline --locked
  --no-default-features`, `cargo check --offline --locked
  --no-default-features --features media`.

## Отклонения / честные ограничения

- **Leases (P2 stretch)** `session_lease_acquire/release` не реализованы
  (таблица `session_leases` из 18 остаётся без API); в критерий M4.5 не
  входили.
- **AI summary path**: `enqueue_ai_summary` и тест постановки задачи в
  очередь 13 есть; авто-вызов из compaction/MCP-сервера и обратное
  сохранение AI-ответа в `summary_nodes` не подключены — фактически
  summary-узлы всегда строятся детерминированно (`model=NULL`), плагин 27
  сможет обогащать факты позже.
- **Векторный член ranking** вырожден (`vector=0`, `RRF` от BM25/позиции);
  семантический/векторный поиск — задача 24.
- **Токены — `heuristic_v1`** (оценка с запасом), не точный токенизатор;
  `budget_tokens`/`used_tokens` основаны на этой оценке.
- **PostgreSQL/MySQL** ветки новых SQL-запросов (recall/summary/notes/
  checkpoints/status) собраны и покрыты диалектными плейсхолдерами, но
  живые PG/MySQL стенды не запускались (env-gated smoke 18 пропущен).
- **Latency/RAM** замерены на SQLite/dev-стенде в debug-профиле на
  синтетическом корпусе; отдельный профиль памяти ядра (не RSS процесса
  теста) и CI-бенч не настраивались.
