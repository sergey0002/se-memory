# Session MCP tools, brief и recall (задача 20, M4.5)

**Обновлено:** 2026-12-18 (review fixes + merge main `e92ca57`, включая задачу 23 kv/vectorizer; vector-recall задачи 24 — [semantic-graph.md](semantic-graph.md)), ветка `feat/20-session-mcp` + `feat/24-semantic-graph`.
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
  `messages.metadata.files`/`content.transcript.files` с event provenance
  (artifact-заметки больше не попадают в «Открытые вопросы»). Жёсткое
  соблюдение `max_brief_tokens`: если секции/маркер не помещаются, итоговый
  markdown усекается по границе символов с маркером
  `…[brief truncated to budget]` (проверено на лимитах 60/90/120/200).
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
  rejected_hypotheses/pending_actions/open_questions`; `notes` —
  только серверное поле и отклоняется как agent-input; неизвестный ключ или
  неверный тип → ошибка). Лимиты agent state: сериализованный JSON ≤ 65536
  символов, строка `task` ≤ 4000, элементы массивов ≤ 2000 символов, массив
  ≤ 200 элементов; `plan` объединяется union как остальные массивы;
  `sources.plan=agent` при непустом agent-plan. Сервер собирает детерминированную часть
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
  `token_count` сообщений строго после его `to_event_id`; без compaction —
  все сообщения; если `token_count=0` после границы — heuristic-оценка
  **только post-boundary сообщений**; если boundary event не найден —
  только `post_tokens` (сжатый префикс никогда не суммируется повторно).
  `gaps`: compaction-строки с `gap=true` (`tc_`/пустой summary) как
  `kind=compaction, reason=compaction_without_precompact_summary`;
  `no_precompact_checkpoint` проверяется для **последнего** compaction по
  `session_checkpoints.trigger_kind='pre_compact' AND covered_to_event_id =
  compaction.to_event_id` (старый PreCompact не маскирует новый compaction);
  `tailer_cursor` gap появляется, только если у сессии есть events с
  provenance `tailer` и нет `core_file_cursors` с путём, содержащим
  `external_session_id` (или его суффикс после `:` для subagent), т.е. курсор
  другой сессии того же harness не маскирует gap. Пустые значения корректны
  (`null`/`[]`/0).

- **Recall** (`session_recall`, `project_recall`, `RecallRequest`):
  `scope=session|subtree|project|global|auto`; default — `session` для main и
  `subtree` для `agent_kind=subagent` (своя сессия + только собственные
  потомки; для subagent дополнительно цепочка предков — без
  субагентов-сиблингов и их веток);
  `auto` при `< auto_project_fallback_min_hits` (3) хитах в сессии и
  наличии project-binding применяет project fallback (с overview при
  бюджете ≥10000) и помечает `scope="project"`, `scope_extended=true`,
  `requested_scope="auto"`, `suggestion`; `global` — только явным
  `scope=global` (scope priority 0.4) и помечается `scope_extended=true`,
  `outside_session_scope=true`; `project` — также `scope_extended=true`,
  `outside_session_scope=true`.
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

- **Ранжирование v1 + vector participant (задачи 20/24)**: кандидаты = BM25/`SearchProvider::
  search_scored` (SQLite FTS5 bm25, PG ts_rank, MySQL FULLTEXT; при
  ошибке/пустом результате — LIKE fallback с `fallback=true`) + последние
  150 сообщений scope + до 60 `decision`-сообщений + evidence pinned-заметок.
  При `RecallRequest.use_vectors = Some(true)` (MCP `use_vectors` у
  `session_recall`/`project_recall`, необязательный; по умолчанию поведение
  20 прежнее) добавляются кандидаты `SemanticRetriever` по нормализованному
  запросу (`semantic::normalize_query_text`, embeddings endpoint/VectorStore
  23) в том же scope-пуле; ошибка/отсутствие ретривера/пустой индекс или
  нулевые кандидаты не ломают вызов — `vector_mode="fts_fallback"`,
  `vector_fallback=true` и `vector_fallback_reason`
  (`provider_error`/`vector_unavailable`/`empty_index`/`no_vector_hits`);
  scope передаётся в ретривер как `chat_ids` allow-list (итеративное
  расширение kNN), чтобы чужие ближайшие векторы не вытесняли in-scope;
  успешный непустой vector-пул — `vector_mode="hybrid"`. Флаги добавляются
  в ответ только при `use_vectors=true`. `score = RRF(BM25, vector) × recency_decay × salience_weight ×
  pinned_boost × scope_priority`, где `RRF = fts_component + vector_component`,
  `fts_component = 1/(60+fts_rank)` (не-FTS лексический fallback — `1/360`,
  pinned/decision — `1/1200`, без запроса — `1/60`), `vector_component =
  1/(60+vector_rank)` (0, если векторы не запрошены/не сработали или
  события нет в vector-списке; pure vector hit получает 0 лексической части),
  `recency_decay =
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
  клампятся. Если `budget_tokens` мал для минимального JSON-envelope
  (оценка `heuristic_v1`), возвращается явная ошибка `budget_tokens ... is
  too small for ... envelope (minimum N)` — over-budget ответы не отдаются;
  все fit-проверки используют `used_tokens=budget` как консервативную оценку
  ширины поля, финальный `used_tokens` — фактическая оценка ответа и
  гарантированно ≤ бюджета. `project_brief` пакует `references` в тот же
  бюджет (жадно вместе с envelope) и не подменяет `used_tokens` через
  `min(budget)`; при малом бюджете `brief_md` усекается с маркером. `used_tokens` считается `HeuristicTokenEstimator` (`heuristic_v1`,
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

- **Project brief** (`project_brief`): из core-данных + `knowledge_extractor`
  фактов (задача 27, если плагин установлен и enabled; иначе секция из
  `summary_nodes`/пусто) + `summary_nodes`: цель (description/name + status),
  архитектурные решения/ограничения (pinned/active notes проекта),
  активные задачи (`todo`/`open_question` notes + `session_state.current_task`
  сессий проекта), важные факты (project/session summary nodes), последние
  изменения (5 последних non-deleted сообщений project_chats), ссылки на
  источники (`project:`, `note:`, `session_state:`, `summary:`, `event:`);
  бюджет `budget_tokens` (default 2000, clamp cap), ответ
  `{project_id, scope, budget_tokens, used_tokens, brief_md, references,
  truncated, outside_session_scope}`. Session token — только свой project
  (чужой → Forbidden), global bearer — обязателен `project_id`.

- **Hierarchical `summary_nodes`** (`collect_summary_targets`,
  `rebuild_summary_nodes`, `trigger_summary_rebuild`, `enqueue_ai_summary`):
  уровни window (30–50, конфиг `summary_window_messages=40`; `level=1`,
  `scope_type=session`), session (`level=2`), project (`level=3`,
  `scope_type=project`); message-уровень = исходные `events`/`messages`, не
  дублируется. `collect_summary_targets` строит детерминированные цели с
  `summary_id`, `scope_type/id`, `level`, `from/to_event_id`, телом и
  набором событий окна; сырой архив не изменяется.
  **AI lifecycle подключён по-настоящему:** `trigger_summary_rebuild(pool,
  session_id, cfg, ai: Option<&SummaryAiContext>)` при feature `ai` +
  `AiQueue::is_ready()` (`ai.enabled=true` и резолвнутый API-ключ) загружает
  манифест `plugins/ai_summarizer`, для каждой цели вызывает
  `enqueue_ai_summary` через `AiQueue::enqueue_for_plugin` с
  `preprocessor=summarize`, `mode=batch`, `prepared_batch=true` (payload —
  готовый массив `[summary_target header, events...]`), `batch
  {max_messages:1,max_window_seconds:0}`, `hook=session.summary:<summary_id>`,
  `priority=20`, trusted `session_id/scope/from/to` в payload и
  `prompt_hash` по `(prompt,payload,model)`; активный дедуп очереди не плодит
  одинаковые pending-задачи. `AiQueue::execute_claimed_task` →
  `apply_and_finish` для hook-префикса `session.summary` валидирует
  JSON-ответ (`summary` — непустая строка ≤16000) и в **той же TX** делает
  upsert в `summary_nodes` (`summary_id/scope_type/scope_id/level/from/to/
  body/token_count/model/prompt_hash/created_at`), не используя plugin
  mapper/whitelist; невалидный JSON (`not json` / `summary=""`) →
  `AiError::InvalidJson` → retry по `max_attempts` → `failed`, узлы не
  пишутся/не портятся. При выключенном AI/неготовой очереди/ошибке
  enqueue — детерминированная сборка (`model=NULL`, `prompt_hash`, upsert
  идемпотентен). Триггеры: compaction endpoint/flush, checkpoint
  (`create_agent_checkpoint_with_context`), tailer fallback compaction (через
  `Tailer::with_session_context` и `router_with_context`); CLI `serve`
  передаёт `SummaryAiContext {queue: ai_queue, plugins_dir}` в HTTP MCP,
  session-protocol и tailer.
  Retrieval: при `budget_tokens >= 10000` recall/project_recall добавляет
  `overview` из project/session summary nodes (level ≥ 2) с учётом бюджета
  (AI-узлы с `model != null` видны в overview), drill-down — явный
  `session_expand`.

## MCP-регистрация и конфиг

- В `ChatSinkMcp`/`list_tools`/`call_tool`/`get_tool` зарегистрированы 10
  новых tools поверх `session_whoami` (итого 22 core tool; с `semantic_search`
  задачи 24 — 23):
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

21 обычный тест (включая 3 AI-lifecycle теста под `#[cfg(feature="ai")]`) +
2 ignored-бенча (SQLite, temp-файлы):
compaction → `session_brief` (stale до rebuild без `sleep` — метка
`updated_at+1ns`, версия/секции/provenance, summary) + `session_recall`
находит pre-compact решение; 1MB/100KB дампы и 5 дублей → recall/timeline
≤ budget, snippet ≤ cap, `expand`, diversity collapse, lossless timeline
paging (27/27); два HTTP-токена разных сессий, подмена `session_id`, subtree
subagent/main + сиблинги не видны субагенту, auto→project флаг,
global/project флаги, `project_recall`/`project_brief` границы и пометки,
без scope → tool error, cross-session leakage=0 для notes/checkpoint/status/
resume/brief/timeline/expand; notes append-only/supersedes/pinned/evidence/
created_by/brief version; checkpoint/resume/hook hint + лимиты state
(`notes` отклоняется, >4000 строка, >200 массив, >65536 JSON); точная схема
`session_status` + границы compaction (`post_tokens` only, token_count=0
только post-boundary, missing boundary → post only, без compaction — все) +
fallback gap (`tc_`/пустой summary) + per-compaction `no_precompact_checkpoint`
(старый PreCompact не маскирует новый) + session-specific `tailer_cursor`
gap (курсор другой сессии не маскирует); ranking (pinned > decision > recent
> old, salience -5/+5 finite clamp, kind filter, LIKE fallback, diversity);
expand окно/clamp/бюджет/якорь/чужой event; brief artifact вне Open
Questions + строгий маленький лимит (60/90/120/200) + мини-бюджет 32;
нижняя граница бюджета 32..128 для recall/timeline/expand/project_brief/
brief (Ok→used==estimate≤budget, иначе явная ошибка) + references учтены в
бюджете; summary_nodes уровни/`model=NULL`/provenance/идемпотентность/
overview/drill-down; AI lifecycle с mock-endpoint и воркером (`run_once`):
pending batch-задачи `ai_summarizer/summarize` (hook `session.summary:<id>`),
повторный trigger дедуплицируется, worker сохраняет `summary_nodes` с
model/prompt_hash/from/to, overview видит AI-узлы, повторный запуск
upsert-ит без дублей, checkpoint-триггер ставит задачи; невалидный JSON
(`not json`, пустой summary) → retry 2 → `failed`, sentinel-узел не изменён;
AI disabled → детерминированные `model=NULL`, задач нет; ошибки/валидация/
кламп 25000/LIKE/повторный ingest без дубля; recovery 10/10 (100% ≥ 90%,
10 сессий с шумом, unpinned-заметками, supersede old-wrong и FTS-recall);
latency smoke + budget 100% на 400 сообщениях; config unit-тесты
`validate_session_tools` (нули/>max/кэпы/`summary_window_messages`).

Фактические прогоны (общий `CARGO_TARGET_DIR=…/tmp/shared-target`,
`--offline --locked`, dev/test profile `debug=0/incremental=false`, SQLite):
- `cargo test --offline --locked --test session_mcp` — 21 passed, 2 ignored;
- ignored bench `latency_p95_under_150ms_bench` (3000 сообщений, 40 вызовов
  `session_recall`, budget 1000, query `bench_unique_target decision`,
  после batch-fetch кандидатов): **p50 ≈ 24.6 ms, p95 ≈ 32.9 ms** на
  dev-стенде (debug, SQLite, без vector rerank) — `< 150 ms`;
- ignored bench `ten_k_messages_does_not_inflate_ram` (10k сообщений,
  10 вызовов recall, `/proc/self/status VmRSS`): RSS `32.0 MB → 35.5 MB`,
  **delta ≈ 3.5 MB** (< 128 MB порог теста); это процессный RSS теста, не
  отдельный профиль ядра;
- `--test sessions_registry --test jsonl_tailer --test mcp_core --test
  mcp_projects --test mcp_plugin_tools --test ai_queue --test cli --test
  schema` — все passed (9/10/7/6/7/28/12/3); `--lib` (181 passed);
  `--test modules_kv_vector --features kv,vectorizer` — 13 passed (после
  мержа main `e92ca57`, задача 23); `cargo fmt --all -- --check`,
  `cargo clippy --offline --locked --all-targets -- -D warnings`,
  `cargo check --offline --locked --no-default-features`,
  `cargo check --offline --locked --no-default-features --features media`,
  `cargo check --offline --locked --features kv,vectorizer`.

## Отклонения / честные ограничения

- **Leases (P2 stretch)** `session_lease_acquire/release` не реализованы
  (таблица `session_leases` из 18 остаётся без API); в критерий M4.5 не
  входили.
- **AI summary path** подключён через существующую очередь 13
  (`ai_summarizer/summarize`, mode batch/prepared_batch, hook
  `session.summary:<id>`) и сохраняет ответ в `summary_nodes` без plugin
  mapper/whitelist; при AI disabled/ошибке enqueue работает детерминированный
  fallback. При AI-пути старые derived-узлы не удаляются до прихода
  результата (обновление идёт upsert по тем же `summary_id`); при неудаче
  AI-задачи остаётся прежнее состояние/узлы, полный проект-узел строится по
  доступным session-узлам на момент сбора цели (AI-результат сессии может
  прийти позже — следующий trigger/rebuild обновит project-node).
- **Векторный член ranking** реализован задачей 24 как opt-in
  (`use_vectors=true` + `SemanticRetriever`): RRF-член `1/(60+vector_rank)`
  поверх тех же умножений; при выключенном/недоступном векторе или ошибке
  провайдера — FTS+recency fallback с `vector_mode="fts_fallback"`.
  Cross-encoder rerank и vector-default для recall не включены (см.
  [semantic-graph.md](semantic-graph.md)); 21 обычный тест `session_mcp`
  сохранён, vector-enabled сценарии (session/project, scope pool, empty index)
  проверяются в `modules_semantic`.
- **Токены — `heuristic_v1`** (оценка с запасом), не точный токенизатор;
  `budget_tokens`/`used_tokens` основаны на этой оценке.
- **PostgreSQL/MySQL** ветки новых SQL-запросов (recall/summary/notes/
  checkpoints/status) собраны и покрыты диалектными плейсхолдерами, но
  живые PG/MySQL стенды не запускались (env-gated smoke 18 пропущен).
- **Latency/RAM** замерены на SQLite/dev-стенде в debug-профиле на
  синтетическом корпусе; отдельный профиль памяти ядра (не RSS процесса
  теста) и CI-бенч не настраивались.


## Заметка о конкурентности SQLite (ревью/мерж)

Фоновая пересборка brief/summary_nodes после fallback compaction ждёт
`tailer::SCAN_LOCK`, чтобы не конкурировать с активным сканом транскриптов;
SQLite-транзакции ingest/repo используют `BEGIN IMMEDIATE` (write-lock до
чтения), поэтому параллельная фоновая запись не приводит к
`SQLITE_BUSY_SNAPSHOT`. Повторный `scan_once` после truncation сбрасывает
курсор детерминированно, не полагаясь на переиспользование inode ФС.

## Project brief: факты knowledge_extractor (задача 27)

- Секция «Важные факты» в `project_brief` (`core/src/session_mcp.rs`) при
  `knowledge::knowledge_plugin_active(pool)` (таблица фактов есть и плагин
  `knowledge_extractor` enabled в `core_plugins`) дополняется до 5 фактами
  проекта из `knowledge_extractor_facts` (`ORDER BY created_at DESC, fact_id`,
  `summary` или `fact_text`, truncate 400) со строкой
  `- [kind] text [fact:<fact_id>] [event:<event_id>]` и ссылками
  `fact:<id>`/`event:<id>`; строки и references участвуют в существующем
  бюджете/упаковке response (`used_tokens <= budget`). До установки, при
  disabled или uninstall плагина запрос не выполняется — секция остаётся из
  `summary_nodes`/`- (нет)` как в задаче 20, без ошибок. Активность также
  требует наличия всех четырёх таблиц плагина (`partial install` пропускает
  секцию фактов без SQL-ошибки). Тесты — в
  `core/tests/knowledge_extractor.rs` (до/после установки, disabled,
  uninstall, бюджет), плюс прежние 21+2 `session_mcp` зелёные.
