# Модули semantic и graph (задача 24, M6)

**Обновлено:** 2026-12-18, ветка `feat/24-semantic-graph` (от main `caca49e`).
Фактическое состояние кода; контракт/приёмка —
`.doc/plan/se-memory/tasks/24-semantic-graph-modules.md`, ТЗ §6.1/§6.2/§13.1/§14/§15/§21.1.

## Feature flags и зависимости

- `core/Cargo.toml`: `semantic = ["vectorizer"]` (тянет `vectorizer-base` +
  `vectorizer-sqlite` + `vectorizer-pg`, т.е. `reqwest`, `sqlite-vec`,
  `libsqlite3-sys`; `vectorizer-qdrant` остаётся отдельной sub-feature),
  `graph = []` (без единого бэкенд-крейта). Корневой `Cargo.toml`
  пробрасывает `semantic`/`graph` в `se-memory-core` (было подготовлено в 23).
- Код: `core/src/semantic.rs` компилируется всегда (чистая нормализация/RRF
  и FTS-фолбэк без лишних зависимостей); векторная часть через
  `SemanticRetriever` и impl для `Vectorizer` — только под
  `#[cfg(feature = "semantic")]`. `core/src/graph.rs` — под
  `#[cfg(feature = "graph")]`; таблица `relations` создаётся common-миграцией
  всегда (как и common-таблицы 0005/0006, безвредна без модуля).
- Проверка `cargo check --offline --locked` (2026-12-18): `--no-default-features`,
  `--no-default-features --features semantic`, `--no-default-features
  --features graph`, `--no-default-features --features semantic,graph`,
  default, `--features semantic`, `--features graph`,
  `--features semantic,graph`, `--features media` — все ок без предупреждений.
- `cargo tree -e no-dev`: default и `--no-default-features --features graph`
  не содержат `redb`/`sqlite-vec`/`qdrant-client`/`kuzu`/`ladybug`/`lbug`;
  `--features semantic,graph` содержит `sqlite-vec v0.1.9` (через
  `vectorizer`), без `redb`/`qdrant-client`/`kuzu`/`ladybug`.

## Semantic (`core/src/semantic.rs`)

- **Нормализация**: `normalize_text` — Unicode-lowercase, `ё → е`, схлопывание
  пробелов; `tokenize_normalized` — токены по `is_alphanumeric() || '_'`
  (пунктуация — разделитель); `normalize_query`/`normalize_query_text` —
  lowercase + `ё→е` + удаление русских/английских стоп-слов (если все токены
  стоп-слова, остаются нефильтрованные токены); пустая/пунктуационная строка
  даёт пустой нормализованный запрос → ошибка валидации.
- **Retrieval**:
  - FTS/BM25 кандидаты через `SearchProvider::search_scored` (SQLite FTS5,
    PG ts_rank, MySQL FULLTEXT; при пустом результате/ошибке — существующий
    LIKE-fallback `repo::search_raw` и флаг `fts_fallback` в ответе). Поиск
    идёт по нормализованному запросу; если он пуст/не дал совпадений и
    отличается от исходного (например, ё/регистр), выполняется повторный
    запрос по исходной строке. Если оба не дали результатов — FTS-fallback
    по ограниченным (≤32) вариантам `е↔ё`-замен в токенах
    (`yo_query_variants`), поэтому запрос `елка`/`елка растет` находит stored
    `ёлка растёт` без векторов.
  - Векторные кандидаты: `SemanticRetriever` (`model()`, `retrieve(normalized_query,
    k, SemanticVectorFilter)`, `index_is_empty()`); impl для `Vectorizer` под
    `feature="semantic"` вызывает `Vectorizer::embed_query` (embeddings
    endpoint `ai.base_url`, модель `vectorizer.embedding_model`, кэш запроса)
    и `Vectorizer::search` (kNN через `VectorStore` 23: sqlite-vec/pgvector/Qdrant;
    фильтр `embedding_model`, `entity_type=message`, опционально `chat_id`;
    сортировка score desc + id asc для детерминизма). `SemanticVectorFilter`
    несёт `chat_id` (single pushdown), `chat_ids` (allow-list для project/
    subtree scope) и `project_id` (hint только без chat_ids): при multi-chat
    scope impl итеративно расширяет окно kNN (×4 до `count()`), фильтруя hits
    по `meta.chat_id` до truncate(k), чтобы чужие ближайшие векторы не
    вытесняли in-scope кандидатов. `project_id` в векторный фильтр не
    передаётся (у multi-project чатов `messages.project_id` может быть NULL),
    а заменяется списком чатов проекта из `project_chats` + авторитетным SQL
    после кандидатов.
  - Scope-фильтры (`project_id` через `project_chats`, `chat_id`,
    `NOT is_deleted`) применяются в SQL-загрузке строк и к FTS, и к vector
    кандидатам до RRF-рангов/обрезки; полный текст не отдаётся — только
    сниппет `repo::snippet` ≤ 240 символов.
- **RRF**: `rrf_fuse(fts_ids, vector_hits, rrf_k)` — `score = Σ 1/(k + rank)`
  (1-based ранги, стандарт `k = 60`; `rrf_k` можно задать в API, невалидный
  fallback на 60), дедуп по `event_id` внутри списков и при слиянии,
  `source = fts|vector|both`, сортировка score desc → лучший ранг asc →
  `event_id` asc. Cross-encoder rerank не реализован (опциональный stretch
  по ТЗ).
- **`semantic_search`** (`core/src/mcp/tools.rs` + tool в
  `core/src/mcp/server.rs`): MCP tool `semantic_search(query, project_id?,
  chat_id?, k?, use_vectors?)`, read-only hints (`readOnlyHint=true`,
  `destructiveHint=false`, `idempotentHint=true`, `openWorldHint=false`).
  `k` по умолчанию 10, clamp 1..20. Ответ компактный:
  `{query, normalized_query, mode:"hybrid"|"fts_fallback", vector_fallback,
  fallback_reason?, k, rrf_k, fts_fallback, hits:[{event_id, chat_id,
  project_id, ts, score, source, fts_rank, vector_rank, vector_score,
  snippet}]}`. Ошибки: пустой запрос/`project_id`/`chat_id`/невалидный
  `rrf_k` → tool error; отсутствие данных → пустые `hits`.
- **Деградация**: без retriever (feature/modules выключены) — `mode=fts_fallback`,
  `fallback_reason="vector_unavailable"`; `use_vectors=false` — `"vector_disabled"`;
  ошибка embeddings/kNN (HTTP 500, timeout, ModelMismatch и т.п.) —
  `mode=fts_fallback`, `fallback_reason="provider_error: <санитизированный
  текст ≤160>"`, FTS-выдача возвращается без ошибки; секрет API-ключа не
  утекает (провайдер 23 редактирует excerpt, `fallback_reason` дополнительно
  обрезается). Пустой индекс (`VectorStore::count()==0`, `index_is_empty`)
  — `mode=fts_fallback`, `fallback_reason="empty_index"` без вызова
  embeddings; непустой индекс без кандидатов в scope — `"no_vector_hits"`.
  `mode="hybrid"` только при непустом vector-списке (`vector_fallback=false`).
- **MCP-интеграция**: `ChatSinkMcp::with_semantic_retriever`; HTTP
  `router_with_registry_session_tools_ai_and_semantic` (старые конструкторы
  делегируют с `None`), stdio
  `run_stdio_with_registry_stdio_config_and_semantic`; `serve` переиспользует
  `Vectorizer` (если `modules.vectorizer=true`) как ретривер при
  `modules.semantic=true && modules.vectorizer=true`; `mcp` CLI строит
  query-ретривер через `build_semantic_retriever` (ошибка init → warn и FTS
  fallback). `semantic_search` добавлен в `plugin_tools::CORE_TOOL_NAMES`
  (плагин не может перекрыть), `tests/cli` и `mcp_*` ожидания обновлены:
  23 core tool / 24 с demo plugin tool.
- **Тестовая метрика** (`core/tests/modules_semantic.rs`, SQLite + локальный
  axum mock `/embeddings`, детерминированные concept-эмбеддинги 24-мерные):
  корпус 14 документов, ручная разметка 16 запросов (6 с точным лексическим
  совпадением и 10 синонимичных/перефразированных, которые FTS не находит
  по токенам): `FTS-only hit@3 = 3/16`, `hybrid hit@3 = 16/16`,
  `FTS top1 = 3/16`, `hybrid top1 = 16/16`, `synonym_lifts = 13`;
  проверены `source=vector` для синонима, RRF score/ранги, фильтры
  project/chat/deleted, k clamp, compact snippet, пустые данные, ошибка
  provider 500 → `fts_fallback` без утечки секрета, MCP вызов через HTTP.

## Интеграция в `session_recall` (задача 20 + 24)

- `RecallRequest.use_vectors: Option<bool>` (по умолчанию `None` — поведение
  задачи 20 не меняется и лишние поля в ответе не добавляются); MCP схемы
  `session_recall`/`project_recall` получили опциональный `use_vectors`.
- Публичные функции `session_recall_with_retriever` и
  `project_recall_with_retriever` (старые `session_recall`/`project_recall`
  делегируют `None`); MCP `ChatSinkMcp::call_session_tool` передаёт
  `self.semantic_retriever`.
- В `rank_scope` при `use_vectors == Some(true)` и непустом запросе:
  - запрос нормализуется общим `semantic::normalize_query_text`, вызывается
    `retriever.retrieve(normalized, recall_candidate_limit, scope_filter)`,
    где `scope_filter` содержит `chat_ids` целевого scope (и `chat_id` для
    одно-чатового scope), поэтому чужие/вне-scope ближайшие векторы не
    вытесняют in-scope кандидатов; ошибка/отсутствие ретривера/пустой индекс
    → FTS-fallback с `vector_fallback_reason` (`provider_error`/
    `vector_unavailable`/`empty_index`/`no_vector_hits`);
  - векторные id добавляются в общий пул кандидатов (с `fts_rank`,
    `recent`, `decision`, `pinned` evidence), проходят те же scope/date/kind
    фильтры и `fetch_messages_by_ids` (чужие события не попадают);
  - формула ранга: `RRF = fts_component + vector_component`, где
    `vector_component = 1/(60+vector_rank)`, `fts_component` прежний
    (`1/(60+fts_rank)` / база `1/60` без запроса / `1/360` token-overlap /
    `1/1200` pinned/decision; pure vector hit даёт `0`); далее те же
    множители `recency_decay × salience_weight × pinned_boost × scope_priority`
    и тот же diversity collapse/бюджетная упаковка.
  - В ответ добавляются `vector_mode: "hybrid"|"fts_fallback"`,
    `vector_fallback: true` и `vector_fallback_reason` при fallback только
    когда `use_vectors=true`; при `None/false` контракт ответа 20 прежний.
- Тесты `session_recall_vector_enabled_preserves_scope_budget_and_falls_back`
  и `session_and_project_recall_vector_scope_not_crowded_by_foreign_neighbors`:
  mock embeddings, hybrid находит synonym-событие, FTS-only его не находит;
  `vector_mode=hybrid`; pinned evidence сохранён; diversity collapse
  сохранён; бюджет ≤ 1200; сессия B/чужой проект не протекают; ошибка
  provider → `fts_fallback`/`provider_error`; отсутствие retriever → fallback;
  `use_vectors` отсутствует → старый ответ; малый бюджет → ошибка;
  `project_recall_with_retriever`/MCP `project_recall(use_vectors=true)`
  работают в своём проекте; 210 чужих ближайших векторов не вытесняют
  in-scope сообщение (session и multi-chat project scope).
  Все 21 обычный тест `session_mcp` (+2 ignored бенча) зелёные.

## Graph (`core/src/graph.rs`, feature `graph`)

- **Миграция** `core/migrations/common/0007_common_relations.sql` (следующая после
  0006; портативна SQLite/PG/MySQL): таблица `relations`
  - `relation_id VARCHAR(255) PRIMARY KEY`
  - `project_id VARCHAR(191) NOT NULL`
  - `source_type VARCHAR(32)`, `source_id VARCHAR(191)`,
    `target_type VARCHAR(32)`, `target_id VARCHAR(191)` — полиморфные концы
    по §13.1, без FK (цели могут быть `message|fact|domain|participant|issue|file`)
  - `relation_type VARCHAR(64) NOT NULL` (имя по §13.1; не `relation`, чтобы
    не конфликтовать с зарезервированными/семантическими именами)
  - `weight DOUBLE PRECISION NOT NULL DEFAULT 1.0` (PG FLOAT8 под sqlx `f64`,
    MySQL DOUBLE, SQLite REAL affinity; `REAL` в PG был FLOAT4 и ломал
    `Option<f64>`/`f64` decode), `evidence_event_id VARCHAR(255)`,
    `metadata TEXT` (JSON), `created_at VARCHAR(64) NOT NULL`,
    `updated_at VARCHAR(64) NOT NULL`
  - `UNIQUE (project_id, source_type, source_id, target_type, target_id,
    relation_type)` (701 символ = 2804 байта utf8mb4 < 3072 InnoDB),
    индексы `idx_relations_src`, `idx_relations_tgt`, `idx_relations_evidence`.
  Итого на чистой SQLite: **9 применений** (common 0001–0007 + sqlite FTS
  00000001/00000002), **39 таблиц**; повторный `migrate` — no-op.
  `core/tests/schema.rs` и тест в `modules_semantic.rs` обновлены.
- **Типы/трейт**: `Edge { relation_id?, project_id, source_type, source_id,
  target_type, target_id, relation_type, weight?, evidence_event_id?,
  metadata?, created_at? }` с builders; `GraphStore::{upsert_edge, traverse}`;
  `SqlGraphStore` (`new`/`with_config`/`from_config`/`get_edge`),
  `store_from_config -> Arc<dyn GraphStore>`; `GraphQuery::new(project,
  start_type, start_id)` + builders `with_direction(TraverseDirection::{Out,In,Both})`,
  `with_relation_types`, `with_target_types`, `with_max_depth/width/nodes/edges`;
  результат `Vec<GraphPath { nodes: Vec<GraphNode>, edges: Vec<EdgeRecord> }>`
  (BFS-путь от старта до каждого вновь обнаруженного узла, отличный от
  стартового).
- **`upsert_edge`**: валидация (непустые/длины/конечный weight,
  `InvalidEdge`); `relation_id` по умолчанию детерминированный
  `rel_<sha256(natural_key)[..32]>`; идемпотентный upsert по естественному
  ключу через диалектный `Dialect::upsert_clause` (SQLite/PG
  `ON CONFLICT ... DO UPDATE`, MySQL `AS new ON DUPLICATE KEY UPDATE`),
  обновляет `weight/evidence_event_id/metadata/updated_at`, сохраняет
  `relation_id` и `created_at`; multi-edge с разными `relation_type` между
  одной парой узлов хранится раздельно. Все значения — placeholders.
- **`traverse`**: валидация (`project_id`/start, лимиты >0, непустые фильтры
  при наличии → `InvalidQuery`); эффективные лимиты =
  `min(request_or_default, GraphConfig.*)` (конфиг всегда ограничивает
  глубину/ширину/узлы/рёбра); BFS с `visited` (start входит в `max_nodes`,
  цикл/self-loop не зацикливают, повторные узлы не дублируются), `max_width`
  ограничивает число подходящих соседей на узел, `max_edges` — число
  выданных путей/рёбер; SQL `WHERE project_id=? AND ...` с `relation_type IN
  (...)` и направлением `in/out/both` (для `both` — `(source=...) OR
  (target=...)`), `ORDER BY relation_type, source_type, source_id,
  target_type, target_id, relation_id` + Rust-фильтр `target_types` даёт
  детерминированный порядок; `direction`-парсинг строк
  (`out|in|both` + `outgoing/incoming/any`).
- **Конфиг graph** (`AppConfig.graph: GraphConfig`): `backend` default
  `"sql"`, `enabled` default `true`, `max_depth=4`, `max_width=50`,
  `max_nodes=500`, `max_edges=1000`; `GraphConfig::is_enabled(&modules)`
  проверяет `modules.graph && graph.enabled`; валидация
  `ConfigError::InvalidGraph`: backend только `sql` (ladybug/neo4j не
  подключены в v1), все лимиты >0. `config.yaml` дополнен секцией `graph`.
  `SqlGraphStore::from_config`/`store_from_config` проверяют
  `GraphConfig::is_enabled(&modules)` (`modules.graph && graph.enabled`) и для
  выключенного модуля возвращают `GraphError::Disabled` (до 27 knowledge-
  плагина контракт явный), для не-`sql` — `GraphError::UnsupportedBackend`
  (программная заглушка; конфиг раньше отклоняется валидацией).
  В `plugin_api.rs` остаётся отдельный placeholder
  трейт `GraphStore { neighbors }` (интеграция knowledge-плагина — задача 27).
- **SQLite-тесты** (`graph_upsert_traverse_limits_filters_cycles_and_config`):
  конфиг/валидация, `from_config` (`Disabled` при `modules.graph=false`/
  `graph.enabled=false`, `UnsupportedBackend` для ladybug), upsert
  overwrite/идемпотентность/created_at/multi-edge, f64 `weight` round-trip,
  фикстурный граф с циклом/self-loop/входящими, expected BFS-пути,
  `max_depth` (в т.ч. clamp `GraphConfig.max_depth=2`), `max_width`
  (clamp `GraphConfig.max_width=2`; отдельный store с width=50), `max_nodes`,
  `max_edges`, `in/out/both`, `relation_types`/`target_types`, проектная
  изоляция, SQL-injection-shaped значения как литералы, ошибки валидации.
  Env-gated smoke `postgres_graph_smoke_env_gated`/`mysql_graph_smoke_env_gated`
  (upsert/overwrite/traverse + decode f64 weight/cleanup; `schema.rs`
  дополнительно проверяет `Option<f64>` decode `salience` после
  PG/MySQL-миграции `00000003`) пропускаются без
  `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`.

## Спайк Ladybug/Kùzu (решение 2026-12-18)

**Не берём в v1: SQL relations достаточно.** Внешний граф — только
опциональная проекция позже, за отдельным feature-флагом и после бенчмарка.

- Kùzu (`github.com/kuzudb/kuzu`, crate `kuzu 0.11.3` от 2025-10-10)
  заархивирован в октябре 2025; MIT; Rust-обёртка тянет C++ ядро (~526k
  строк в крейте, 4.7 МБ исходников) через FFI.
- LadybugDB (`github.com/LadybugDB/ladybug`, сайт `ladybugdb.com`, MIT) —
  активный community-форк Kùzu (репозиторий создан 2025-10-07, тысячи
  коммитов, релизы/блоги 2026). Rust-биндинг `lbug`
  (`crates.io/crates/lbug`, `github.com/LadybugDB/ladybug-rust`): v0.23.1
  опубликована 2026-11-29, 35 версий, ~1.3M скачиваний, MSRV 1.81, MIT;
  крейт ~10.2 МБ / ~539k SLoC (C++/C header ядро + ~5k Rust), по умолчанию
  статически собирает C++ библиотеку из исходников (нужен C++ toolchain);
  есть Python/Node/Go/Java/.NET/Wasm bindings, ADBC/Bolt/pg_ladybug.
- Почему не берём сейчас: размер/сборка C++/линковка в single-binary,
  высокая частота мажорных релизов (0.15.0/0.15.4 → 0.23.1, ≈7–9 мес.;
  в R-виньетке описан workflow чтения старого storage через compatibility
  fixture 0.15.x и рекомендация backup перед новой версией, в блоге заявлен
  стабильный формат — совместимость требует отдельной проверки), отдельная
  схема/Cypher, а наш граф — полиномиальные рёбра с BFS глубины ≤4 и
  фильтрами, что покрывает индексированный SQL без зависимостей (и сохраняет
  транзакционность с core-таблицами для плагина 27).
- Условия пересмотра: >~10^6 рёбер/глубокие аналитические обходы с
  доказанной деградацией SQL BFS, стабильный формат и приемлемая сборка
  `lbug`/dynamic binary. Ссылки: `https://github.com/kuzudb/kuzu`,
  `https://crates.io/api/v1/crates/kuzu`,
  `https://github.com/LadybugDB/ladybug`,
  `https://crates.io/api/v1/crates/lbug`,
  `https://docs.ladybugdb.com/`.

## Тесты и проверки (2026-12-18)

- `core/tests/modules_semantic.rs` — **9 тестов** (cfg `semantic,graph,mcp`):
  `semantic_fts_fallback_filters_compaction_validation_and_mcp_tool`,
  `semantic_hybrid_corpus_manual_annotation_and_rrf_metrics`,
  `semantic_empty_index_user_is_not_reported_as_hybrid`,
  `session_recall_vector_enabled_preserves_scope_budget_and_falls_back`,
  `session_and_project_recall_vector_scope_not_crowded_by_foreign_neighbors`,
  `graph_upsert_traverse_limits_filters_cycles_and_config`,
  `schema_relation_migration_and_repeat_migrate_is_noop`,
  `postgres_graph_smoke_env_gated`, `mysql_graph_smoke_env_gated` (skip без URL).
  Команда: `cargo test --offline --locked --features semantic,graph --test
  modules_semantic` — 9 passed.
- Unit в `semantic::tests` (нормализация/стоп-слова/unicode, RRF дедуп/
  источники/детерминизм, реальный tie-break по event_id при равных score/rank)
  и `graph::tests` (валидация Edge/relation_id/direction, `from_config`
  Disabled/UnsupportedBackend). `semantic::tests` (2) компилируются всегда —
  default unit 183; `graph::tests` (2) только при `--features graph`.
- Обновлены ожидания существующих тестов: `schema` (9 миграций/39 таблиц на
  SQLite + `relations.weight DOUBLE PRECISION` + decode `salience: Option<f64>`
  на всех диалектах), `mcp_core` (список tools с `semantic_search`),
  `mcp_plugin_tools` (24 tool), `tests/cli.rs` (23 core tool). Фактически
  зелёные: full default **433** (183 unit + 12 root CLI + 238 интеграционных;
  `modules_semantic` 0), `--features media` **453** (192 unit + 12 + 249);
  `--test session_mcp` 21 passed + 2 ignored; `--test mcp_core` 7,
  `--test mcp_projects` 6, `--test mcp_plugin_tools` 7, `--test schema` 3,
  `--test cli` 12, `--test modules_kv_vector --features kv,vectorizer` 13.
- `cargo fmt --all -- --check` — ок; `cargo clippy --offline --locked
  --all-targets -- -D warnings` и с `--features semantic,graph` — ок;
  feature-combination `cargo check` см. выше; `cargo tree` см. выше.
- Latency/RAM ignored-бенчи `session_mcp` запускались без vector rerank;
  отдельный vector-enabled ignored-бенч не добавлен (в контракт 24 не входит).

## Не реализовано / ограничения

- Cross-encoder rerank через AI-endpoint не реализован (RRF-слияние —
  обязательная часть, cross-encoder — опциональный stretch по контракту).
- Внешние графовые бэкенды (Ladybug/Kùzu/Neo4j) не подключены; только
  `graph.backend=sql`; любой внешний граф остаётся возможной проекцией позже.
- Нет CLI/HTTP-команды для `upsert_edge`/`traverse`: доступны публичные
  функции/трейт `GraphStore`, `SqlGraphStore`, `store_from_config`
  (knowledge_extractor MCP `graph_neighbors` — задача 27).
- Живые PostgreSQL/MySQL/PGVector/Qdrant стенды не проверялись (env-gated
  graph smoke и pgvector/qdrant тесты 23 пропускаются без URL); семантика
  проверена на SQLite + локальном axum mock embeddings endpoint.
- `semantic_search` не поддерживает `from_ts`/`to_ts`/kinds (только
  `query`, `project_id?`, `chat_id?`, `k?`, `use_vectors?`); FTS-нормализация
  `ё→е` применяется к запросу, а stored `normalized_body` не переписывается —
  при промахе нормализованного/исходного FTS срабатывает fallback по
  ограниченным (≤32) вариантам `е↔ё` в токенах, поэтому `елка`/`елка растет`
  находят stored `ёлка`/`ёлка растёт` и без векторов (тесты в
  `modules_semantic`). Комбинаторный взрыв для очень длинных запросов ограничен
  cap 32 вариантов; запросы с более редкими морфологическими формами по-прежнему
  полагаются на векторный путь.
- `GraphQuery` `target_types` фильтрует соседа в Rust после SQL-выборки
  инцидентных рёбер (ширина применяется после фильтра); при очень больших
  степенях узла выборка может вернуть много инцидентных рёбер до лимита —
  ограничение приемлемо для v1/локального SQLite.
- `graph.max_nodes` считает стартовый узел (start + `max_nodes - 1`
  обнаруженных); `max_edges` ограничивает число выданных BFS-путей/рёбер
  (не суммарную длину всех путей).
