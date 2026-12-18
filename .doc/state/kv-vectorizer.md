# Модули kv и vectorizer (задача 23, M6)

**Обновлено:** 2026-12-18, ветка `feat/23-kv-vectorizer` (мерж main `653915e`, задачи 19/26 сохранены).
Фактическое состояние кода; контракт/приёмка — `.doc/plan/se-memory/tasks/23-kv-vectorizer-modules.md`,
ТЗ §6.1/§6.2/§14/§18, аудит A7.

## Feature flags и зависимости

- `core/Cargo.toml`:
  - `kv = ["dep:redb"]` (`redb 5.0.1`, optional).
  - `vectorizer = ["vectorizer-base", "vectorizer-sqlite", "vectorizer-pg"]`
    (default-набор SQLite+PostgreSQL для `--features vectorizer`).
  - `vectorizer-base = ["dep:reqwest"]` (общий HTTP-код эмбеддингов; модуль
    `core/src/vectorizer/` компилируется при `vectorizer-base`).
  - `vectorizer-sqlite = ["vectorizer-base", "dep:sqlite-vec", "dep:libsqlite3-sys"]`
    (`sqlite-vec 0.1.9`, `libsqlite3-sys 0.30.1` — та же bundled SQLite, что у
    `sqlx-sqlite`).
  - `vectorizer-pg = ["vectorizer-base"]` (только SQL `pgvector`, без крейта).
  - `vectorizer-qdrant = ["vectorizer-base", "dep:qdrant-client"]`
    (`qdrant-client 1.20.0`, `default-features = false`, `serde`) — отдельная
    тяжёлая sub-feature, в default/`vectorizer` не входит.
  - `jira` (задача 26, default) включает `reqwest/rustls-no-provider` +
    `rustls` (ring). Поэтому `ring`-провайдер rustls устанавливается перед
    любым `reqwest::Client::builder()`: в `ai.rs`, `jira.rs` и
    `vectorizer/embedding.rs` (`OpenAiEmbeddingProvider::new` под
    `#[cfg(feature="jira")]`) — иначе тесты/`serve` с `modules.vectorizer=true`
    при `ai.enabled=false`/без AI-ключа падали с паникой rustls crypto provider.
  - `sled = "0.34.7"` добавлен только в `[dev-dependencies]` для
    воспроизводимого бенчмарка `core/examples/kv_bench.rs`
    (`required-features = ["kv"]`); в runtime/default графе отсутствует.
  - Root `Cargo.toml` пробрасывает `kv`, `vectorizer`, `vectorizer-sqlite`,
    `vectorizer-pg`, `vectorizer-qdrant` (рядом с `jira`/`tailer` из main);
    `semantic = ["vectorizer"]`.
- Модуль `kv` не компилируется без `kv`; `vectorizer` — без `vectorizer-base`.
  `db::connect_sqlite` вызывает `vectorizer::register_sqlite_vec_once()` только
  под `#[cfg(feature = "vectorizer-sqlite")]`. `cli::serve` поднимает воркер
  векторизатора только при `cfg(feature = "vectorizer-base")` и
  `modules.vectorizer=true`; при ошибке инициализации backend/конфига старт
  завершается кодом 1. Интеграции tailer (19) и jira (26) в `serve`/`config`/
  `lib.rs` сохранены.
- Проверка `cargo tree` (2026-12-18): при default features
  `cargo tree -i redb|sled|sqlite-vec|qdrant-client -e no-dev` — пусто;
  `cargo tree -e no-dev --features kv,vectorizer` содержит `redb`/`sqlite-vec`,
  без `sled`/`qdrant-client`.

## Гейт sqlite-vec (аудит A7): GO

- Дата: 2026-12-17/18. Крейт `sqlite-vec 0.1.9`: опубликованный
  `0.1.10-alpha.4` не собирается (`#include "sqlite-vec-diskann.c"` отсутствует
  в пакете), поэтому зафиксирован стабильный `0.1.9`.
- Регистрация: `sqlite3_auto_extension(transmute(sqlite3_vec_init))` через
  прямой `libsqlite3-sys 0.30.1`, один раз (`Once`) в
  `register_sqlite_vec_once()` **до** `SqlitePoolOptions::connect_with(options)`
  в `db::connect_sqlite`. `auto_extension` действует на все новые соединения
  процесса, поэтому каждая connection пула sqlx получает `vec0`/`vec_version()`;
  существующий `after_connect` с `PRAGMA foreign_keys=ON` сохранён.
- Факты (тест `sqlite_vec_gate_registers_every_pool_connection_and_survives_restart`):
  3 одновременно удерживаемых соединения пула (`acquire`) выполняют
  `SELECT vec_version()`, затем три параллельных запроса через пул
  (`tokio::join!` на клонах пула) отвечают `v`; `CREATE VIRTUAL TABLE
  core_vec_embeddings USING vec0(id TEXT PRIMARY KEY, embedding float[N]
  distance_metric=cosine, embedding_model text, metadata text)`, upsert/KNN
  (`distance` cosine, score = `1 - distance`), метаданные и фильтр по
  `chat_id`; после `pool.close()` и переоткрытия того же SQLite-файла
  `count()==3`, KNN возвращает ближайший вектор, данные на месте. Смена модели
  на store отклоняется `ModelMismatch`.
- Фильтрованный kNN (`filtered_knn_iterates_past_oversampling_window`): при
  `chat_id`/`project_id`/`entity_type` кандидатное окно стартует с
  `max(k*8, 64)` и **итеративно расширяется** (×4, ограничено `count()`,
  точный fallback до полного сканирования) до набора `k` совпадений; тест со
  100 не подходящими ближайшими соседями и 2 подходящими дальше находит оба.
  Ограничение: при очень селективном фильтре fallback может просканировать
  весь индекс (O(total)); pushdown фильтра в SQL/Qdrant не делался.
- Критерий no-go не сработал; fallback Qdrant остаётся опцией по конфигу
  (`vectorizer.backend=qdrant` + `vectorizer-qdrant`).

## KV (`core/src/kv.rs`)

- Трейт `KvStore` (spec §6.1): `async fn get/put/delete/contains/scan/clear`
  (`ns: &str`, ключи/значения `&[u8]`; `scan(ns, prefix)` возвращает
  отсортированные `(key, value)`; `clear(ns)` — число удалённых).
- `RedbKvStore` (`redb 5.0.1`): один файл (`kv.path`, default
  `data/kv.redb`), таблица `se_memory_kv`, ключ кодируется
  `[u32 BE len(ns)][ns][key]` с проверкой длины namespace
  (`MAX_NAMESPACE_BYTES = 255`, `u32::try_from`, пустой namespace — ошибка
  `InvalidConfig`), блокирующие операции redb вынесены в
  `tokio::task::spawn_blocking`. `RedbKvStore::open(path)`,
  `open_configured(&AppConfig)` (проверяет `kv.backend=redb`),
  `KvError::{InvalidConfig,Backend,Task}`. Повторное writable-открытие того же
  файла при живом store отклоняется redb (`ExclusiveWriter`); клоны store
  (`Arc<Database>`) безопасно работают конкурентно (тест
  `redb_second_open_is_rejected_and_cloned_store_allows_concurrent_access`).
- Бенчмарк выбора (воспроизводимый): `core/examples/kv_bench.rs`, команда
  `cargo run --release --offline --locked -p se-memory-core --features kv --example kv_bench`,
  сырой вывод — `bench/kv-bench-result.txt`. Сценарий: AI-кэш/дедуп, `N=5000`
  durable put (ключ 32B → значение 256B, commit/flush на запись), 20000
  случайных чтений, reopen, размер на диске, 3 прогона (дата вывода
  2026-12-17 UTC):
  - `redb 5.0.1`: запись **262.1–268.0 оп/с**, чтение **628 484–796 743 оп/с**,
    файл **3 297 280 Б**, reopen — данные на месте.
  - `sled 0.34.7`: запись **6 548–6 884 оп/с**, чтение **816 080–978 431 оп/с**,
    каталог **3 609 245–3 620 777 Б**, reopen — данные на месте.
  - Решение: **redb** — активнее поддерживается (sled 0.34 без развития, 1.0
    alpha), один файл/ACID, меньше размер; для редких записей AI-кэша (~1 на
    вызов LLM) durable-скорость достаточна, чтение сопоставимо. `sled` —
    только dev-dependency бенчмарка.
- Конфиг: `kv.{backend: "redb", path: "data/kv.redb"}`; валидация
  `kv.backend=redb`, непустой `kv.path` (`ConfigError::InvalidKv`).

## Vectorizer (`core/src/vectorizer/`)

- Публичные трейты/типы (`se_memory_core::vectorizer`):
  - `EmbeddingProvider { fn model(); async fn embed(texts) -> Vec<Vec<f32>> }`.
  - `OpenAiEmbeddingProvider::new(base_url, model, api_key, timeout)` /
    `from_app_config(&AppConfig, lookup)`: `POST {ai.base_url}/embeddings`,
    тело `{model, input:[text...]}`, модель из `vectorizer.embedding_model`,
    таймаут `vectorizer.request_timeout_s`, ключ из `ai.api_key_env` (если
    переменной нет — запрос без Authorization, локальный endpoint допустим);
    ключ не попадает в `Debug`/ошибки, HTTP excerpt (≤200 символов, до 512
    байт) редактируется, таймаут/сетевые ошибки типизированы. Перед
    `reqwest::Client::builder()` при feature `jira` устанавливается ring-
    провайдер rustls.
  - `VectorStore { upsert(id, emb, meta), knn(emb, k, VectorFilter),
    delete(id), clear(), count() }`; `VectorHit { id, score, meta }`;
    `VectorFilter { chat_id, project_id, entity_type, embedding_model }`
    (фильтры применяются к meta; `embedding_model` дополнительно проверяет
    модель индекса). Каждый `upsert` требует `meta.embedding_model`; микс
    моделей в одном индексе отклоняется `ModelMismatch`.
  - `embedding_content_hash(text, model) = sha256(text + "\0" + model)` hex.
- Бэкенды:
  - SQLite `SqliteVecStore`: `vec0` virtual table `core_vec_embeddings`
    (`id TEXT PRIMARY KEY`, `embedding float[N]`, `embedding_model`, `metadata`),
    таблица создаётся лениво по первому вектору (размерность проверяется),
    `clear()` делает `DROP TABLE`; живёт в SQLite-файле. KNN — итеративное
    расширение окна/точный fallback (см. гейт).
  - PostgreSQL `PgVectorStore`: SQL-расширение; при upsert/KNN/clear лениво
    `CREATE EXTENSION IF NOT EXISTS vector` и таблица `core_vec_embeddings
    (id, embedding vector, embedding_model, metadata, updated_at)`; KNN через
    `embedding <=> $1::vector` (cosine, score `1 - distance`), итеративное
    расширение LIMIT/точный fallback; при отсутствии расширения —
    `BackendUnavailable`. В общую миграцию не входит.
  - Qdrant `QdrantVectorStore` (feature `vectorizer-qdrant`): `qdrant-client`;
    коллекция `vectorizer.qdrant_collection`, URL `vectorizer.qdrant_url`;
    id маппится в детерминированный UUID (sha256), оригинальный id в payload;
    `query` с payload, `upsert`/`delete`/`clear`/`count`; kNN также итеративно
    расширяет limit/точный fallback. Live-стенд Qdrant не проверялся.
  - Выбор: `Vectorizer::from_config` по `vectorizer.backend`: `auto` →
    SQLite=`sqlite-vec`, PostgreSQL=`pgvector`, MySQL=`UnsupportedBackend`
    (подсказка `qdrant`); явные `sqlite-vec|pgvector|qdrant` проверяют
    диалект/наличие скомпилированной sub-feature и дают `BackendUnavailable`
    без неё.
- Пайплайн (`Vectorizer`):
  - `index_text(id, text, meta)`, `process_pending(limit)`,
    `backfill(max_messages)` (0 = без лимита), `reindex(max_messages)` —
    явная операция полной переиндексации, `embed_query(text)`,
    `search(emb, k, filter)`, `purge_expired_cache()`.
  - **Сериализация записи/`reindex`:** глобальный (process-wide)
    `INDEX_WRITE_LOCK` захватывается `index_text`/`process_pending`/`backfill`/
    `reindex`; in-flight воркер-батч старой модели завершается до очистки
    `reindex`, поэтому после reindex остаются только векторы новой модели и
    нет орфанов. `reindex` очищает `core_embeddings`, backend-store и
    `core_vector_index_meta` и переиндексирует; при частичной ошибке ранее
    записанные строки остаются в новой модели, проблемный элемент очищается в
    backend, повторный `backfill` доиндексирует оставшиеся.
  - Модель индекса хранится в `core_vector_index_meta(index_name='messages',
    embedding_model, dim, updated_at)`, `core_embeddings.embedding_model` и
    backend-таблице. Несовпадение модели — `ModelMismatch` до HTTP/записи;
    `reindex` — явный способ смены модели (тесты, в т.ч. конкурентный
    reindex+in-flight worker).
  - Кэш/дедуп: `core_embedding_cache(content_hash, embedding_model, dim,
    vector TEXT(JSON), created_at)` PK `(content_hash, embedding_model)`;
    `process_pending` выбирает сообщения без строки в `core_embeddings`
    (`status` indexed/failed/skipped исключаются), дедуплицирует тексты батча
    по hash, кэш-хиты не вызывают HTTP, промахи уходят одним `embed(batch)`.
    `cache_put` — best-effort: ошибка записи кэша логируется `warn` и не
    ломает успешную индексацию (тест с trigger-ошибкой кэша).
  - **Политика текстов/ошибок:** пустые/whitespace-only сообщения помечаются
    `core_embeddings.status='skipped'` (`error='empty text'`) и больше не
    выбираются; текст длиннее `vectorizer.max_text_chars` (default 8000)
    усекается по границе символа до хэширования/HTTP; при батчевом HTTP 4xx
    (кроме 408/429) провайдер вызывается по одному элементу, постоянные
    отказы помечаются `status='failed'` (`error` с обрезанным текстом ошибки
    без секретов) и не блокируют следующие сообщения; retryable ошибки
    (timeout/сеть/5xx/429) по-прежнему возвращают ошибку до любых записей.
    Тест `poison_batch_skips_bad_text_and_applies_empty_long_policy`.
  - **Cleanup при частичной ошибке:** в `process_pending` ошибка
    `store.upsert`/`ensure_index_meta`/`upsert_embedding_row` приводит к
    best-effort `store.delete(id)` — backend-вектор не остаётся сиротой
    (тесты `process_pending_cleans_backend_vector_on_metadata_failure`,
    частичная ошибка в `reindex`).
  - **TTL кэша:** `vectorizer.cache_ttl_days` (default 30, `0` отключает);
    `purge_expired_cache()` удаляет строки `created_at < now - ttl` (RFC3339
    UTC-строки), воркер вызывает очистку при старте и не чаще раза в час
    (константа `CACHE_PURGE_INTERVAL = 1h`). Тест
    `purge_expired_cache_respects_ttl_and_zero_disables`.
  - Воркер: `Vectorizer::start_worker()` (`VectorizerWorker::shutdown()` —
    graceful shutdown, Drop шлёт shutdown) периодически вызывает
    `process_pending(batch_size)` и просыпается по `Notify`; post-commit hook
    `register_vectorizer_hook` (`message.created`, plugin `vectorizer`) только
    вызывает `wake()`, не выполняя HTTP/индексацию в ingest-TX.
- Конфиг: `vectorizer.{backend: "auto"|"sqlite-vec"|"pgvector"|"qdrant",
  embedding_model: "text-embedding-3-small", request_timeout_s: 30,
  batch_size: 32, poll_interval_ms: 1000, max_text_chars: 8000,
  cache_ttl_days: 30, qdrant_url?, qdrant_collection: "se_memory_messages"}`;
  валидация (`ConfigError::InvalidVectorizer`): backend из списка, непустые
  model/collection, timeout/batch/poll/max_text_chars > 0,
  `qdrant_url` http(s) обязателен при `backend=qdrant`. Runtime-переключатель
  модуля — `modules.vectorizer` (default false), `kv` — `modules.kv`.
- Хранилище: миграция `core/migrations/common/0006_common_embeddings.sql`
  создаёт `core_embedding_cache`, `core_embeddings` (со столбцами
  `status`/`error`), `core_vector_index_meta`; сосуществует с backend-FTS
  `00000002_*` задачи 19. После задачи 24 (миграция `0007_common_relations.sql`
  + backend `00000003_*` для `messages.salience` PG/MySQL) ожидания
  `core/tests/schema.rs`: 9 применений на SQLite (common 0001–0007 + sqlite
  00000001/00000002), 39 таблиц; на PG/MySQL — 10 (7 common + 3 backend).

## Тесты

- `core/tests/modules_kv_vector.rs` (только при `kv`+`vectorizer`; **13 тестов**,
  `cargo test --offline --locked --features kv,vectorizer --test
  modules_kv_vector` — 13 passed 2026-12-18): KV CRUD/scan/namespaces/reopen;
  конфиг-валидация; sqlite-vec gate (3 соединения пула + параллельные запросы
  `tokio::join!`, KNN, фильтр, рестарт, отказ микса); фильтрованный kNN с 100
  неподходящими соседями; пайплайн с локальным axum-моком `/embeddings`
  (батч, Authorization, `model`, KNN, кэш/дедуп, 500 без утечки ключа,
  таймаут без записи, ретрай, `ModelMismatch`, `reindex`, `embedding_model`);
  poison/empty/long policy; cache_put best-effort; cleanup при ошибке
  metadata; TTL purge; конкурентный reindex+in-flight worker и частичная
  ошибка reindex + повторный backfill; воркер+hook (ingest не блокируется
  медленным HTTP, индексация после commit, graceful shutdown); env-gated
  smoke новых таблиц для PostgreSQL/MySQL (отдельные execute-запросы,
  `core_vector_index_meta` задействована, без URL skip).
- Unit: `kv::tests` (4, включая double-open/concurrent clone),
  `vectorizer::embedding::tests` (4), `vectorizer::store_qdrant::tests` (1,
  под sub-feature).
- Проверено после мержа main: `--test ai_client` — 15 passed,
  `--test jira_connector` — 15 passed, `--test schema` — 3 passed,
  `--test cli` — 12 passed; clippy `--features kv,vectorizer`, default и
  `--all-features` с `-D warnings` — ок; `cargo fmt --all -- --check` — ок.
- Не проверялось live (нет стенда/URL): PostgreSQL+pgvector запросы,
  Qdrant-коллекция, MySQL common-таблицы (env-gated smoke пропускается).

## Не реализовано / ограничения

- Отдельной CLI-команды/HTTP-эндпоинта для `backfill`/`reindex` нет:
  операции доступны как публичные функции `Vectorizer::{backfill,reindex}` и
  фоновый воркер (контракт допускает «команда/API/функция»).
- `pgvector` колонка `vector` без фиксированной размерности (индекс и
  `vector(N)` не создаются); pgvector-индекс/ANN не настраивается, KNN —
  точный перебор `<=>` с итеративным расширением LIMIT.
- Qdrant-бэкенд реализован и компилируется, но не проверялся на живом
  Qdrant; семантический поиск (24) использует модуль через `SemanticRetriever`
  (`embed_query` + `search`/`VectorStore`), подробности —
  [semantic-graph.md](semantic-graph.md).
- Фильтрованный kNN без pushdown: итеративное расширение окна + точный
  fallback до `count()`; при очень селективном фильтре возможен полный скан
  индекса.
- Кэш эмбеддингов хранится в common-таблице как JSON-текст, а не в KV;
  очистка по TTL — явная `purge_expired_cache` / воркер раз в час.
- Провалившиеся/пустые сообщения (`core_embeddings.status='failed'|'skipped'`)
  не ретраятся автоматически; повторить их можно явным `reindex`.
- SQLite `vec0` таблица создаётся лениво и не отражена в общей миграции;
  при выключенной фиче крейты sqlite-vec/redb/qdrant в `cargo tree` отсутствуют.
