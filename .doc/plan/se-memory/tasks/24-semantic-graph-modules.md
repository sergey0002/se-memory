# 24 — Модули semantic и graph (+ спайк Ladybug)

**Этап:** M6 · **Порядок:** 24 · **Зависит от:** 16, 20, 23 · **Блокирует:** 27

## Цель

Гибридный поиск §14 ТЗ как MCP-инструмент и графовый слой без ставки на незрелый бэкенд: SQL-relations — источник истины по умолчанию, Ladybug/Kùzu-класс — только после валидационного спайка (открытый вопрос §21.1).

## Вход

- ТЗ §6.1 (`GraphStore`), §6.2, §14 (semantic), §21.1; ранжирование сессии из задачи 20; векторный слой из задачи 23

## Работы

- [x] Semantic-пайплайн: normalize (lowercase, ё→е, опц. стоп-слова) → hybrid retrieval (FTS BM25 + vector kNN) → RRF-слияние → rerank (RRF; cross-encoder — опционально через AI-endpoint) → MCP `semantic_search(query, project_id?, k≤20)` — *реализовано 2026-12-18: `core/src/semantic.rs` (`normalize_text`/`tokenize_normalized`/`normalize_query`, `rrf_fuse` `1/(k+rank)` дедуп по `event_id`, `SemanticRetriever`), FTS через `SearchProvider`, vector kNN через `Vectorizer` (feature `semantic`), MCP tool `semantic_search` (`query, project_id?, chat_id?, k?, use_vectors?`, k clamp 1..20, read-only hints), деградация `mode=fts_fallback` при выключенном/недоступном векторе или ошибке провайдера; cross-encoder не реализован (stretch).*
- [x] Тот же ранкинг-интерфейс подхватывается `session_recall` (20): векторы включаются флагом скоупа, FTS+recency остаются fallback’ом — *реализовано: `RecallRequest.use_vectors` (`Some(true)` опционально; по умолчанию поведение 20 не меняется), `session_recall_with_retriever`/`project_recall_with_retriever`, общий `semantic::normalize_query_text`/`SemanticRetriever`, RRF-член вектора `1/(60+rank)` поверх тех же `recency/salience/pinned/scope`-множителей; при ошибке/отсутствии ретривера `vector_mode=fts_fallback`, `vector_fallback=true`.*
- [x] GraphStore поверх SQL: таблица рёбер `relations` (полиморфные концы по §13.1), `upsert_edge`, `traverse` с ограничением глубины/ширины; SQL остаётся источником истины, любой внешний граф — только проекция — *реализовано: common-миграция `0007_common_relations.sql` (`relation_id` PK, `project_id NOT NULL`, полиморфные `source_type/source_id/target_type/target_id`, `relation_type`, `weight DOUBLE PRECISION` (совместимо с sqlx `f64` в PG/MySQL/SQLite), `evidence_event_id`, `metadata`, `created_at/updated_at`, UNIQUE natural key, индексы src/tgt/evidence), `core/src/graph.rs`: `GraphStore` trait + `SqlGraphStore::{upsert_edge, traverse, get_edge}`, идемпотентный upsert/overwrite, BFS с direction in/out/both, relation/target-type фильтрами, cycle protection, детерминированный порядок, лимиты `max_depth/max_width/max_nodes/max_edges` clamp к `GraphConfig`; конфиг `graph.{backend=sql, enabled, max_depth, max_width, max_nodes, max_edges}` + валидация `InvalidGraph`; внешний бэкенд — `UnsupportedBackend`/ошибка валидации.*
- [x] Спайк Ladybug/Kùzu: проверить конкретный проект, зрелость Rust-биндингов, лицензию, RAM/вес; критерий «берём/не берём» записать в этот файл с ссылками. Не прошёл валидацию → не тянем в бинарь — *проведён 2026-12-18, решение «не берём в v1» (см. раздел «Спайк» ниже); зависимость не добавлена, `cargo tree -e no-dev` без `kuzu`/`ladybug`/`lbug`.*
- [x] Feature flags: `semantic` тянет `vectorizer`, `graph` без бэкенд-крейта в default (пустой набор зависимостей, как в §14) — *проверено: `core/Cargo.toml` `semantic = ["vectorizer"]`, `graph = []`; корневой `Cargo.toml` пробрасывает оба; `cargo check` для `--no-default-features`, `--features semantic`, `--features graph`, `--features semantic,graph`, `--features media`; `cargo tree` default/graph-only без redb/sqlite-vec/qdrant/kuzu/ladybug, `semantic,graph` тянет `vectorizer`/`sqlite-vec` без красных лишних.*

## Не входит

Knowledge-плагин поверх графа (27), Neo4j как обязательный сервис (только опция при валидации), ML-ранжировщики локально в бинарнике.

## Приёмка

- [x] `semantic_search` на тестовом корпусе выдаёт релевантный топ (ручная разметка 10–20 запросов в тесте/фикстуре); при выключенном векторе деградирует в FTS, а не в ошибку — *`core/tests/modules_semantic.rs`: корпус 14 документов, 16 размеченных запросов (6 лексических + 10 синонимичных), `hybrid hit@3 = 16/16`, `FTS hit@3 = 3/16`, `hybrid top1 = 16/16`, `FTS top1 = 3/16`, `synonym_lifts = 13`; FTS-only fallback и ошибка mock-провайдера 500 -> `mode=fts_fallback` без ошибки и без утечки ключа; MCP tool проверен через HTTP transport.*
- [x] Traverse по SQL-графу из фикстурных рёбер возвращает ожидаемые пути; глубина ограничена конфигом — *тест `graph_upsert_traverse_limits_filters_cycles_and_config`: фикстурный граф с циклом/self-loop/multi-edge/входящими/исходящими, BFS-пути, `out/in/both`, фильтры, ширина/узлы/рёбра, `GraphConfig.max_depth/max_width` реально ограничивают запрос (`max_depth=2`/`max_width=2`), SQL-параметры только placeholders.*
- [x] Решение по Ladybug записано: или «не берём, SQL достаточно» с обоснованием, или бэкенд за отдельным флагом с бенчмарком — *«не берём в v1: SQL relations достаточно», см. раздел ниже.*

## Проверка

```bash
cargo test --quiet --features semantic,graph --test modules_semantic
cargo tree -e no-dev | grep -i -E "kuzu|ladybug" || echo "ladybug в default нет - ок"
```

Фактические прогоны 2026-12-18 (общий `CARGO_TARGET_DIR=…/tmp/shared-target`, `--offline --locked`):
`cargo test --features semantic,graph --test modules_semantic` — 9 passed (после review-fixes: PG/MySQL `salience`/`weight` type, `Disabled` graph, scope-фильтр vector pool, `empty_index`, FTS `е↔ё` fallback);
`--test session_mcp` — 21 passed + 2 ignored; `--test mcp_core` (7),
`--test mcp_projects` (6), `--test mcp_plugin_tools` (7), `--test schema` (3),
`--test cli` (12), `--test modules_kv_vector --features kv,vectorizer` (13);
`cargo fmt --all -- --check`, clippy `--all-targets --features semantic,graph` и
default с `-D warnings`; `cargo tree` default/graph-only/semantic,graph.
Живые PG/MySQL env-gated smoke пропущены (URL не заданы); Qdrant/pgvector
live-стенды не проверялись.

## Спайк Ladybug/Kùzu (2026-12-18)

**Решение: не берём в v1.** SQL-таблица `relations` — источник истины и
достаточный бэкенд для задач графа знаний (проекты/факты/домены/рёбра,
соседи, пути ограниченной глубины). Внешний граф (Ladybug/Neo4j) возможен
позже отдельным feature-флагом только после бенчмарка на реальном корпусе и
появления стабильного контракта биндингов. В `Cargo.toml` ничего не
добавлено; `cargo tree -e no-dev | grep -i -E "kuzu|ladybug"` пусто.

Проверенные факты:

- **Kùzu** (`https://github.com/kuzudb/kuzu`, crate `kuzu`): проект заархивирован
  в октябре 2025; последняя версия на crates.io `0.11.3` опубликована
  2025-10-10 (`https://crates.io/api/v1/crates/kuzu`), 161 версия, 365k
  скачиваний; MIT; Rust-обёртка собирает C++ ядро (крупный C++ код, ~526k
  строк в crate `0.11.3`), C API/FFI. Использовать архивный проект как
  основу нового слоя нецелесообразно.
- **LadybugDB** (`https://github.com/LadybugDB/ladybug`,
  `https://ladybugdb.com/`, доки `https://docs.ladybugdb.com/`): активный
  community-форк Kùzu (создан 2025-10-07, MIT, тысячи коммитов; блог
  «Ladybug: Spreading its Wings», 2026-03-01, и «Ladybug Flying Solo»,
  2026-07-01). Rust-биндинг — `lbug` (`https://crates.io/crates/lbug`,
  репозиторий `https://github.com/LadybugDB/ladybug-rust`, MIT): последняя
  версия `0.23.1` от 2026-11-29, 35 версий, ~1.3M скачиваний, MSRV 1.81;
  крейт ~10.2 МБ, ~539k SLoC (в основном C/C++ ядро: ~234k C++,
  ~240k C header, ~45k C, Rust-обёртка ~5k строк); по умолчанию собирает и
  статически линкует C++ библиотеку из исходников (нужен C++ toolchain;
  есть precompiled-варианты). Есть Python/Node/Go/Java/.NET/Wasm-биндинги,
  активная экосистема (ADBC, Bolt, pg_ladybug, расширения).
- **Ограничения для нашего сценария:** тяжёлая C++ сборка/линковка в
  single-binary локальный сервис (цель NFR — минимальный RAM/размер, без
  внешних сервисов), высокая частота мажорных релизов (0.15.0/0.15.4 →
  0.23.1, ≈7–9 месяцев; в R-виньетке описан workflow чтения старого storage
  через compatibility fixture для формата 0.15.x и рекомендация делать backup
  перед открытием новой версией, тогда как в блоге заявлен стабильный формат —
  совместимость требует отдельной проверки, а не готового гаранта), отдельная
  схема узлов/рёбер и Cypher, тогда как 90% сценария (полиморфные рёбра, BFS
  глубины ≤4 с лимитами, фильтры по relation/type) закрывается
  индексированным SQL за десятки миллисекунд без зависимостей. Для плагина 27
  (knowledge_extractor) SQL `relations` даёт транзакционность вместе с
  core-таблицами и простые join/фильтры по `project_id`; внешний граф как
  проекция не нужен.
- **Критерий возврата к вопросу (позже):** появление >~10^6 рёбер/глубоких
  аналитических обходов, где замер покажет, что SQL BFS деградирует, и при
  этом приемлемая сборка `lbug`/готовый dynamic binary + проверенная
  совместимость формата хранения. До этого — только SQL,
  `graph.backend=sql` (иные значения отклоняются валидацией; программный
  `SqlGraphStore::from_config` для не-`sql` возвращает `UnsupportedBackend`,
  а при `modules.graph=false`/`graph.enabled=false` — `GraphError::Disabled`).
