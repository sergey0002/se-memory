# Плагин knowledge_extractor: факты, домены, граф, статистика и brief (задача 27, M7)

**Обновлено:** 2026-12-19, ветка `feat/27-knowledge` (задача 27: declarative AI-плагин
`knowledge_extractor`, core pipeline, graph-проекция, MCP-tools, stats/brief).
Фактическое состояние; контракт задачи — `.doc/plan/se-memory/tasks/27-knowledge-extractor-plugin.md`,
ТЗ §13.1/§10.4–10.5/§13.2/FR-3.6.

## Плагин `plugins/knowledge_extractor/` (data-only)

- Каталог отслеживается negations в `.gitignore` (`!/plugins/knowledge_extractor/`,
  `!/plugins/knowledge_extractor/**`); `git check-ignore` его не игнорирует, как и
  `ai_summarizer`/`jira_connector`. `kind: declarative`, `requires_modules: [ai]`
  (graph не обязателен), `depends_on: []`, version `1.0.0`,
  `core_version: ">=0.1.0, <2.0.0"`. Whitelist таблиц — только четыре
  `knowledge_extractor_*`. Hook: `message.created` `post_commit`
  `on_error: continue` → `preprocessors/hook/message.created.yaml`.
  `mcp_tools`: `get_facts`, `graph_neighbors`.
- `config.yaml` + `config.schema.json` — defaults (`enabled: true`, `model: null`,
  `json_mode: null`, `mode: batch`, `batch {max_messages: 20,
  max_window_seconds: 1800}`, `min_text_length: 20`, `priority: 50`, `limits
  {max_facts_per_batch: 50, max_domains_per_fact: 8, max_domains_per_batch: 100,
  max_relations_per_batch: 100}`) + source/chat(`*`)/project overrides
  (§10.5): пример `sources.telegram_main.chats."!devchat:local"` и
  `projects.project_alpha`. Merged effective-config валидируется loader'ом
  через `jsonschema` исходного документа; `limits` применяются core pipeline
  дополнительно к JSON Schema (`maxItems`). `handle_hook_event`/`tick_cron`
  отдают приоритет effective-config `mode` над дефолтом hook YAML (`mode:
  batch` в `message.created.yaml` — только fallback для плагинов без config
  `mode`), поэтому per-source/chat/project override `mode` (например
  `per_message`) реально применяется; `batch`/`min_text_length`/`priority`/
  `enabled`/`model` также берутся из effective-config.
- `preprocessors/hook/message.created.yaml` — condition
  `len(project_ids) > 0 and len(text_body) >= min_text_length` (сообщения без
  проекта и короткие не ставят задачи), `mode: batch`, schema
  `schemas/extraction.yaml`. Окна batch — персистентные, по чату, из
  существующего механизма 13/14 (тот же `batch_key`/`active_batch_key`,
  рестарт не теряет окно; per-source/chat/project overrides параметров
  batch/priority/model/enabled работают через `ai_queue`/`config_get`).
- `preprocessors/extract/prompt.md` — системная инструкция с плейсхолдерами
  `{{batch}}`/`{{chat}}`/`{{project}}`/`{{config}}`, few-shot и требованием
  строгого JSON `{facts, relations}`. Каждый факт ссылается на исходные
  сообщения батча **индексами** `source_indices` (целые 0..N-1), связи —
  `evidence_indices`; модель не должна и не может передавать `event_id`,
  `chat_id`, `project_id` (схема `additionalProperties: false`).
- Схемы (`schemas/*.yaml`): `extraction.yaml` — `pipeline: knowledge_graph`,
  строгий документ JSON Schema (`facts[].text/summary/kind/confidence/
  source_indices/domains`, `relations[].type/source_fact/target_fact/
  target_domain/evidence_indices`, `kind ∈ fact|decision|task`,
  `type ∈ supports|contradicts|depends_on|mentions`, лимиты maxItems);
  `facts.yaml`, `domains.yaml`, `fact_domains.yaml`, `relations.yaml` —
  обычные mapper-схемы строк (upsert/ignore/upsert), используемые ядром для
  каждой записи через `insert_mapped_in_tx`. `domains.yaml` объявляет
  `preserve_columns: [created_at]` и `coalesce_columns: [parent_id,
  description]` (обратно совместимое расширение mapper задачи 10:
  `preserve_columns` исключает колонку из UPSERT-update, `coalesce_columns`
  генерирует `COALESCE(new, existing)` для SQLite/PG/MySQL; схемы без этих
  полей дают прежний SQL; unit-тест
  `upsert_preserve_and_coalesce_columns_generation`). `DomainRow::row_json`
  опускает отсутствующие `parent_id`/`description`, поэтому повторный батч без
  parent/description не затирает сохранённые значения и `created_at`.
- Миграции `migrations/install.sql`/`uninstall.sql` — портативный DDL
  (SQLite/PG/MySQL), только свои таблицы и индексы с префиксом
  `knowledge_extractor_`:
  - `knowledge_extractor_domains(domain_id PK, project_id, name, domain_key,
    parent_id, description, created_at, updated_at, UNIQUE(project_id,
    domain_key), FOREIGN KEY parent_id → domains(domain_id))` + индексы
    project/parent;
  - `knowledge_extractor_facts(fact_id PK, project_id, chat_id, event_id,
    kind, fact_text, summary, confidence DOUBLE PRECISION, author_id,
    source_indices, event_ts, model, prompt_hash, created_at, updated_at)` +
    индексы project/event/author;
  - `knowledge_extractor_fact_domains(fact_id, domain_id, project_id,
    created_at, PK(fact_id, domain_id), FK на facts/domains)` + индексы;
  - `knowledge_extractor_relations(relation_id PK, project_id, source_type,
    source_id, target_type, target_id, relation_type, weight DOUBLE PRECISION,
    evidence_event_id NOT NULL, metadata, created_at, updated_at,
    UNIQUE(project_id, source_type, source_id, target_type, target_id,
    relation_type))` + индексы src/tgt/evidence. `evidence_event_id` обязателен;
    полиморфные концы (message|fact|domain|participant|...). `uninstall.sql`
    дропает только эти 4 таблицы (порядок child→parent).
- `mcp/get_facts.yaml` — read-only `TemplateQuery` (LEFT JOIN
  facts/fact_domains/domains, `SUBSTR(fact_text,1,500)`), `project_id`
  required, `domain_id?`, **обязательный** `limit` (max 100, значения выше
  клампятся), `ORDER BY created_at DESC, fact_id, domain_id`.
- `mcp/graph_neighbors.yaml` — read-only `TemplateQuery` с `WITH RECURSIVE
  reach` поверх `knowledge_extractor_relations` (работает без модуля graph):
  `entity` required (id факта/домена/участника/сообщения), `project_id?`,
  `depth` 1..2 (иное значение отклоняется валидацией), `limit` default 20 max
  100; возвращает компактные рёбра (`relation_id, project_id, source_type,
  source_id, target_type, target_id, relation_type, weight, evidence_event_id,
  depth`). SQL только с named bind-параметрами, без интерполяции.

## Core pipeline (задача 27)

- `core/src/knowledge.rs` (экспортируется `pub mod knowledge`, компилируется
  без feature-гейтов) — `normalize_document`, `normalize_domain_name`,
  `domain_id`/`fact_id`/`relation_id`, `KnowledgeLimits`, `KnowledgeMeta`,
  `KnowledgePlan`, `GraphEdgeSpec`, а также `table_exists` и
  `normalize_document_with_existing`, `ExistingDomainParents`,
  `knowledge_plugin_active(pool)` (проверка наличия **всех четырёх** таблиц
  плагина и `core_plugins.enabled=TRUE`; disabled plugin или partial install
  с отсутствующей любой таблицей считается неактивным для stats/brief —
  базовые ответы/нули без SQL-ошибки; declarative tools при частичной схеме
  возвращают типизированную ошибку/MCP tool error, не паникуя).
- `core/src/plugin_api.rs` расширен минимально: `RawSchema`/`CompiledSchema`
  получили optional `pipeline` (`knowledge_graph` — единственное известное
  значение; unknown отклоняется при compile), `preserve_columns`/
  `coalesce_columns` (только для `on_conflict: upsert`, валидируются как
  колонки mapping вне conflict_key, не пересекаются), `CompiledSchema::pipeline()`,
  `validate_document`, `PluginApi::validate_document`. Обычные схемы/маппер
  (10/13/14/11) не изменили поведение.
- `core/src/ai_queue.rs`: в `TaskContext` маппера добавлен `prompt_hash`;
  `Tx::apply_knowledge_document` валидирует модель по
  `schemas/extraction.yaml` (до любых записей), строит `KnowledgeMeta`
  (`project_id`/`chat_id` — из trusted task context; `model` — resolved
  `response.model` AI-клиента/кэша, не из JSON модели; `prompt_hash` —
  вычисленный очередью), загружает существующую иерархию доменов проекта
  (`Tx::fetch_domain_hierarchy`), затем `normalize_document_with_existing` и
  пишет **каждую строку** через `insert_mapped_in_tx` (`domains` → `facts` →
  `fact_domains` → `relations`) в той же TX `apply_and_finish` (ошибка/валидация
  → rollback, retry→failed по политике очереди). **Cache-hit путь**
  `serve_cache_hit` выполняет mapped/pipeline-запись и переход `pending→done`
  в одной TX; при ошибке TX откатывается (нет `done` без строк/частичных
  строк), повреждённый `core_ai_cache` entry удаляется, enqueue возвращает
  ошибку и следующая попытка идёт через модель; валидный cache-hit
  переписывает строки из кэша и переиспользует существующую done-задачу без
  HTTP. Плагин по-прежнему data-only; ручного SQL в коде плагина нет.
- **Индекс→event_id (аудит C5):** `batch_messages(payload)` берёт массив
  сообщений батча (`event_id`, `sender_id`, `chat_id`, `origin_server_ts`).
  `source_indices`/`evidence_indices` — целые индексы 0..N-1; выход за границы,
  пустой список или отсутствие trusted `event_id` → `ApiError::SchemaValidation`
  → retry/failed **без частичных строк**. Первичный `event_id` факта —
  минимальный индекс; `author_id`/`event_ts`/`chat_id` — из этого сообщения;
  все identifier-поля из ответа модели запрещены схемой
  (`additionalProperties: false`, тесты на подмену event_id/chat_id/project_id
  отклоняют ответ).
- **Доменная иерархия:** имя нормализуется `trim → lowercase → ё→е →
  collapse whitespace` (`normalize_domain_name`), хранится как `name` и
  `domain_key`; `domain_id = dom_<sha256(project_id \x1f domain_key)[..32]>`,
  уникальность в БД `UNIQUE(project_id, domain_key)` + upsert по `domain_id`
  (повторный батч/регистр/`ё`/лишние пробелы не плодят дублей). Родитель из
  `parent` имени создаётся при отсутствии; если parent совпадает с доменом —
  ссылка снимается; более позднее явное упоминание домена обогащает
  auto-parent placeholder (`parent`/`description`). При повторном батче без
  parent/description существующие `parent_id`/`description` и `created_at`
  сохраняются (mapper `coalesce_columns`/`preserve_columns`); явные непустые
  parent/description обновляют значения. Циклы и глубина > 8 проверяются с
  учётом **уже записанной в БД иерархии**: `normalize_document_with_existing`
  принимает `ExistingDomainParents` из `fetch_domain_hierarchy`, при конфликте
  новый parent-link отклоняется с возвратом к прежнему parent (или NULL для
  нового домена), существующая иерархия не портится; внутри одного батча
  цикл/глубина также разрываются отвержением ссылки. Строки доменов
  сортируются parent-before-child для self-FK. `mentions target_domain` также
  создаёт/находит домен.
- **Факты:** `fact_id = fact_<sha256(project_id \x1f sorted_event_ids \x1f
  normalized_fact_text)[..32]>`, upsert по `fact_id` (повторный ingest/батч
  идемпотентен); поля `kind` (`fact|decision|task`), `summary`, `confidence
  0..1`, `source_indices` JSON, `event_ts`; `fact_domains` — ignore-вставка
  `(fact_id, domain_id)` с дедупом. Лимиты `config.limits` проверяются в
  pipeline (facts/batch, domains/fact, domains/batch, relations/batch).
- **Рёбра/relations:** для каждого факта автоматически создаются
  `authored` (`participant` → `fact`, evidence = event_id первичного
  сообщения) при наличии `sender_id`, и `derived_from` (`fact` → `message`,
  по одному на каждый source index, evidence = event_id сообщения). Модель
  добавляет `supports`/`contradicts`/`depends_on` (`fact` → `fact`,
  target_fact) и `mentions` (`fact` → `domain`, target_domain) с обязательным
  `evidence_indices`; все `relation_id` детерминированы natural key
  (`rel_<sha256(...)[..32]>`), upsert; `evidence_event_id` берётся из
  индекс→event_id (всегда непустой).
- **Graph-проекция:** `AiQueue::from_config` при `cfg(feature = "graph")` и
  `graph.is_enabled(&modules)` (`modules.graph && graph.enabled`, backend `sql`)
  создаёт `SqlGraphStore`. После коммита основной TX (плагинная SQL-таблица —
  источник истины) `project_knowledge_edges` дублирует каждое ребро через
  `GraphStore::upsert_edge` (`Edge` с polymorphic type/id, `project_id`,
  `relation_type`, `weight`, `evidence_event_id`, `metadata`); ошибка
  проекции логируется `warn` и не ломает основную запись/статус задачи. Без
  feature `graph` или при `modules.graph=false`/`graph.enabled=false` SQL
  plugin-relations работают полностью, core `relations` не пишется. Тест с
  `--features graph` проверяет совпадение `relation_id`/полей 11 рёбер.

## MCP-tools, статистика, project_brief

- `get_facts`/`graph_neighbors` регистрируются в общем `PluginToolRegistry`
  при install/enable/load_enabled и исчезают из `tools/list`/`tools/call`
  после disable/uninstall (как demo_echo/jira); read-only hints; лимиты
  обязательные/ограниченные, ответ проверяется JSON Schema; тесты вызывают
  `tools/list` по HTTP и инструменты через registry, проверяют отсутствие
  `limit` у get_facts, фильтр `project_id`/`domain_id`, компактность ответа,
  `graph_neighbors` depth 1/2/>2, пустой entity, disable/enable/uninstall.
- **`get_project_stats`** (`core/src/mcp/store.rs`/`tools.rs`): базовый SQL
  §13.2 не изменён; к каждому участнику аддитивно добавлены поля `facts`
  (все authored-факты), `decisions` (`kind=decision`), `tasks`
  (`kind=task`). Запрос обогащения идёт только если
  `knowledge_plugin_active(pool)` (все 4 таблицы плагина присутствуют и
  плагин enabled в `core_plugins`): `knowledge_extractor_relations` (`participant`→`fact`,
  `authored`) JOIN `knowledge_extractor_facts` по `fact_id/project_id`, с
  учётом date-фильтра по `event_ts`; без плагина/таблиц или при disabled
  плагине поля равны 0, базовые totals/сообщения/chars/топ-чаты прежние.
  `core/tests/mcp_projects.rs` обновлён (нули в базовом фикстуре);
  `knowledge_extractor` проверяет фактический вклад участников (alice 2/1/1,
  bob 1/0/0), базу и политику disabled.
- **`project_brief`** (`core/src/session_mcp.rs`): при активном плагине (все
  4 таблицы присутствуют, enabled) секция «Важные факты» обогащается до 5 фактами проекта из
  `knowledge_extractor_facts` (`ORDER BY created_at DESC, fact_id`, текст
  summary/fact_text, truncate 400) со строками вида
  `- [kind] text [fact:<fact_id>] [event:<event_id>]` и ссылками
  `fact:<id>`/`event:<id>`; учитывается в существующем бюджете/упаковке
  `references`/`brief_md`. До установки, при disabled или uninstall плагина
  запрос не выполняется, секция остаётся из `summary_nodes`/`- (нет)` как
  раньше; тесты проверяют до/после/disabled/uninstall и бюджет 2000.

## Тесты и проверки

- `core/tests/knowledge_extractor.rs` (target `knowledge_extractor`,
  `#![cfg(all(feature = "ai", feature = "mcp"))]`, **14 тестов по умолчанию**
  (+1 graph-only = **15 с `--features graph`**), SQLite + локальный axum mock,
  без реальной модели):
  1. `batch_flow_extracts_facts_domains_relations_tools_stats_and_brief` —
     install/таблицы, ingest 20 сообщений через `Ingestor`+`HookEngine`,
     pending batch-задача (`plugin/preprocessor/hook/chat/project/mode/
     result_schema/payload`), mock-ответ → `done`, prompt с батчем/индексами,
     3 факта с реальными `event_id` из индексов и trusted
     project/chat/event (model — resolved `response.model`, prompt_hash —
     очереди), нормализованная иерархия доменов
     (`Инженерия`→`команда`, `ХРАНИЛИЩЕ`→`инженерия`, `Ёмкость   Дисков`→
     `емкость дисков`, без дублей), 4 fact_domains, 11 relations
     (authored 3, derived_from 4, supports/contradicts/depends_on/mentions
     по 1, все evidence — реальные event_id), MCP `tools/list` содержит
     `get_facts`/`graph_neighbors`, get_facts без limit → ошибка, limit=1,
     domain/project фильтры, компактность; graph_neighbors depth1=5 рёбер,
     depth2 включает mentions через соседа (depth=2), depth3 → ошибка,
     отсутствующий entity → `[]`; stats алисы/боба; project_brief до
     плагина без фактов и после — с фактами/provenance/бюджетом;
     `relations` core = 0 без graph.
  2. `repeated_batches_case_variants_and_reingest_do_not_duplicate_rows` —
     два батча с `Ёлка`/`  ЁЛКА ` и `Лес`/`лес` → 2 домена, 2 факта,
     4 ребра; повторный ingest тех же событий + drain очереди не плодит
     дубли (детерминированные id/upsert).
  3. `invalid_json_retries_then_fails_without_rows` — невалидный JSON →
     retry с backoff → failed, 0 строк, `core_hook_failures`.
  4. `out_of_range_index_and_model_identifier_injection_fail_without_rows` —
     `source_indices:[99]` (Semantic/JSON Schema → retry→failed без строк) и
     попытка модели передать `event_id`/`chat_id`/`project_id` в факте или
     корне → `JSON Schema validation failed`, 0 строк, без мусора.
  5. `graph_projection_follows_feature_and_module_switches` — graph off: 11
     plugin-relations, core `relations`=0; под `--features graph` при
     `modules.graph=true` — 11 core-рёбер с совпадающими полями/`relation_id`.
  6. `disable_enable_uninstall_tools_stats_brief_and_reinstall` — disable:
     tools исчезают из registry/`tools/list`, stats facts=0, brief без факта;
     enable возвращает tools/stats/brief; uninstall удаляет только 4
     plugin-таблицы (чужая таблица цела), brief не падает; reinstall создаёт
     пустые таблицы и возвращает tools.
  7. `config_merge_and_domain_normalization_cycles` — config_get defaults/
     source/chat wildcard/project overrides, нормализация `ё→е`/пробелов,
     разрыв цикла A↔B и глубины >8, parent-before-child порядок,
     детерминированность id.
  8. `domain_upsert_preserves_fields_and_rejects_db_cycles` — 4 батча:
     батч1 domain parent+description; батч2 без parent/description сохраняет
     `parent_id`/`description`/`created_at`; батч3 явно меняет parent+
     description (`created_at` сохраняется); батч4 циклы через БД-иерархию
     отклоняются с сохранением прежних parent, новый child существующего
     auto-parent валиден без перезаписи auto-parent, проверка отсутствия
     циклов по всем доменам.
  9. `db_aware_parent_validation_rejects_cycles_and_depth_over_existing_chain` —
     unit: цикл через существующие A→B→C отклоняет новый C→A; цепочка глубины
     9 в `ExistingDomainParents` отклоняет depth>8.
  10. `hook_condition_skips_unlinked_short_and_overrides_apply` — skip для
      чата без project_ids и короткого текста; temp-config overrides:
      per-chat `mode=per_message`+`min_text_length=5` (2 задачи), per-chat
      `batch.max_messages=5` (немедленный flush), per-project
      `min_text_length=5`+`priority=20` (короткое сообщение создаёт задачу),
      дренаж очереди.
  11. `partial_install_missing_tables_is_safe_for_stats_brief_and_tools` —
      drop `relations`: stats → базовые totals/факты 0 без SQL-ошибки, brief
      без фактов, get_facts работает, graph_neighbors → ошибка; затем drop
      `fact_domains`+`domains`: get_facts → ошибка, stats/brief безопасны.
  12. `cache_hit_is_transactional_and_invalid_cache_retries_without_done_task` —
      cache включён, batch=1: первый прогон пишет строки+кэш; валидный
      cache-hit после удаления строк переписывает их из кэша в той же TX без
      HTTP/новой задачи; битый кэш (`source_indices:[99]`) без done-задачи →
      ошибка, 0 задач/строк, cache-entry инвалидирован; повтор идёт через HTTP
      (mock count 2) и создаёт done+строки без дублей.
  13. `graph_projection_failure_is_best_effort_and_keeps_sql_relations`
      (`cfg(feature="graph")`) — `DROP TABLE relations` перед прогоном:
      plugin `relations` записаны (2), задача `done`, в логе `plugin=
      knowledge_extractor ... module="graph" ... graph projection failed`.
  14–15. env-gated `postgres_knowledge_extractor_smoke_env_gated` /
      `mysql_knowledge_extractor_smoke_env_gated` — без
     `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL` пропускаются; при URL
     ставят плагин, проверяют `get_facts` и рекурсивный `graph_neighbors` на
     живом бэкенде, удаляют плагин.
- Прогоны (общий `CARGO_TARGET_DIR=se-memory/tmp/shared-target`,
  `--offline --locked`, dev/test профиль `debug=0/incremental=false`, SQLite):
  - `cargo test --offline --locked --test knowledge_extractor` — **14 passed**;
  - `cargo test --offline --locked --features graph --test knowledge_extractor`
    — **15 passed** (включая graph-on проекцию и best-effort ошибку);
  - релевантные `--test ai_summarizer` 5, `ai_queue` 28, `plugin_mapper` 15,
    `plugins_lifecycle` 24, `mcp_projects` 6, `mcp_plugin_tools` 7,
    `session_mcp` 21 passed + 2 ignored, `schema` 3, `cli` 12 — все зелёные;
  - `cargo fmt --all -- --check` — ок; `cargo clippy --offline --locked
    --all-targets -- -D warnings` — ок;
  - `cargo check --offline --locked` для `--no-default-features`, `--features
    media`, `--features graph`, `--features semantic,graph` — ок;
  - финальные полные прогоны: `cargo test --offline --locked --quiet` —
    **448 passed, 2 ignored, 0 failed**; `cargo test --offline --locked --quiet --features media`
    — **468 passed, 2 ignored, 0 failed**;
  - `cargo clippy --offline --locked --all-targets -- -D warnings` — ок
    (default, `--features graph`, `--features semantic,graph`).

## Ограничения / честные пометки

- Живая LLM-модель и качество извлечения не проверялись: все e2e-проверки
  идут на SQLite + локальном axum mock; сеть/ключи не задействованы.
- PostgreSQL/MySQL ветки миграций/SQL/tools скомпилированы и проверены
  AST-валидацией на load (все 3 диалекта), но живые PG/MySQL smoke-тесты без
  `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL` пропускаются; отдельного
  CI-стенда в рамках задачи не поднимали.
- Graph-проекция выполняется после коммита основной TX (best effort): при
  ошибке `upsert_edge` пишется warn, задача остаётся `done`, SQL plugin
  relations — источник истины; транзакционной атомарности между plugin SQL и
  core `relations` нет (осознанный выбор, чтобы не блокировать SQLite TX).
- Домен при повторном батче с явным новым `parent`/`description` обновляет их
  (upsert по детерминированному `domain_id`), при отсутствии — сохраняет
  прежние значения и `created_at`; циклы/глубина >8 (включая существующую
  БД-иерархию) отклоняют только новый link с возвратом к прежнему parent/NULL,
  не портя иерархию и не отклоняя весь батч. Модель не может задать
  `event_id`/`chat_id`/`project_id` (строгая схема отклоняет их как
  дополнительные поля); неизвестные/выходящие за батч индексы, пустой или
  out-of-range `evidence_indices` отклоняют весь ответ. `model` в facts —
  resolved модель AI-клиента (`response.model`/кэша), не значение из JSON
  модели.
- **Multi-project чаты:** задача очереди несёт один `project_id`; при чате,
  привязанном к нескольким проектам, knowledge_extractor обрабатывает только
  первый гидрированный `project_ids[0]` (фанаута по остальным проектам нет;
  зафиксировано в `handle_hook_event`/README/плане).
- **Partial install:** активность плагина для stats/brief требует наличия всех
  четырёх таблиц и `enabled=TRUE`; при отсутствии любой таблицы stats/brief
  возвращают базовые значения без SQL-ошибки, а declarative tools
  (`get_facts`/`graph_neighbors`) возвращают ошибку выполнения, не паникуя.
- **Cache-hit:** mapped/pipeline-запись и переход в `done` выполняются в одной
  TX; ошибка откатывает задачу и строки, удаляет повреждённый cache-entry и
  возвращает ошибку enqueue (следующая попытка идёт через модель), т.е.
  `done` без данных не остаётся.
- `get_facts` возвращает по строке на пару факт–домен (LEFT JOIN), поэтому
  `limit` ограничивает строки выдачи, а не число уникальных фактов; при
  `domain_id` остаются только строки выбранного домена. Это соответствует
  декларативному `TemplateQuery` без JSON-агрегации/подзапросов.
- `get_project_stats` обогащает только уже присутствующих в базовой выдаче
  участников (у кого есть не удалённые сообщения проекта); факты
  participant→fact учитываются через `authored`; `derived_from` используется
  как provenance-связь факт→message. При disabled/uninstall плагина поля
  обнуляются, базовый SQL §13.2 не меняется.
- Внешний поиск/семантический слой (24) не изменялся; факты не индексируются
  в FTS/embeddings этим плагином.
