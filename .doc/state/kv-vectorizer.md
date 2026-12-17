# Модули kv и vectorizer (задача 23, M6)

**Обновлено:** 2026-12-18, ветка `feat/23-kv-vectorizer`.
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
  - Root `Cargo.toml` пробрасывает `kv`, `vectorizer`, `vectorizer-sqlite`,
    `vectorizer-pg`, `vectorizer-qdrant`; `semantic = ["vectorizer"]` как было.
- Модуль `kv` не компилируется без `kv`; `vectorizer` — без `vectorizer-base`.
  `db::connect_sqlite` вызывает `vectorizer::register_sqlite_vec_once()` только
  под `#[cfg(feature = "vectorizer-sqlite")]`. `cli::serve` поднимает воркер
  векторизатора только при `cfg(feature = "vectorizer-base")` и
  `modules.vectorizer=true`; при ошибке инициализации backend/конфига старт
  завершается кодом 1.
- Проверка `cargo tree` (2026-12-18, default features = `ai`+`mcp`):
  `cargo tree -i redb -e no-dev`, `-i sled -e no-dev`, `-i sqlite-vec -e no-dev`,
  `-i qdrant-client -e no-dev` — пусто (`did not match any packages`).
  С `--features kv,vectorizer` в дереве есть `redb` и `sqlite-vec`, нет `sled`
  и `qdrant-client`. `cargo check --offline --locked --no-default-features`,
  `--features kv`, `--features vectorizer`, `--features media`,
  `--no-default-features --features kv,vectorizer`,
  `--features vectorizer-qdrant` — успешно.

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
  `SELECT vec_version()` (префикс `v`), затем параллельные запросы через пул
  работают; `CREATE VIRTUAL TABLE core_vec_embeddings USING vec0(id TEXT PRIMARY
  KEY, embedding float[N] distance_metric=cosine, embedding_model text,
  metadata text)`, upsert/KNN (`distance` cosine, score = `1 - distance`),
  метаданные и фильтр по `chat_id`; после `pool.close()` и переоткрытия того же
  SQLite-файла `count()==3`, KNN возвращает ближайший вектор, данные на месте.
  Смена модели на store отклоняется `ModelMismatch`.
- Критерий no-go не сработал; fallback Qdrant остаётся опцией по конфигу
  (`vectorizer.backend=qdrant` + `vectorizer-qdrant`), но SQLite-режим работает
  на `sqlite-vec`.

## KV (`core/src/kv.rs`)

- Трейт `KvStore` (spec §6.1): `async fn get/put/delete/contains/scan/clear`
  (`ns: &str`, ключи/значения `&[u8]`; `scan(ns, prefix)` возвращает
  отсортированные `(key, value)`; `clear(ns)` — число удалённых).
- `RedbKvStore` (`redb 5.0.1`): один файл (`kv.path`, default
  `data/kv.redb`), таблица `se_memory_kv`, ключ кодируется
  `[u32 BE len(ns)][ns][key]` (изоляция namespace и диапазонный prefix-scan),
  блокирующие операции redb вынесены в `tokio::task::spawn_blocking`.
  `RedbKvStore::open(path)`, `open_configured(&AppConfig)` (проверяет
  `kv.backend=redb`), `KvError::{InvalidConfig,Backend,Task}`.
- Бенчмарк выбора (2026-12-17, отдельный release-стенд `opt-level=2`,
  сценарий AI-кэш/дедуп: 5000 durable put ключ 32B → значение 256B, 20000
  случайных чтений, commit/flush на запись, reopen; 3 прогона):
  - `redb 5.0.1`: запись **214–263 оп/с**, чтение **530–728 тыс. оп/с**,
    файл **3 297 280 Б**, reopen — данные на месте.
  - `sled 0.34.7`: запись **1683–2039 оп/с**, чтение **763–1107 тыс. оп/с**,
    каталог **3 504 012–3 673 029 Б**, reopen — данные на месте.
  - Решение: **redb** — активнее поддерживается (sled 0.34 без развития, 1.0
    alpha), один файл/ACID, меньше размер; для редких записей AI-кэша (~1 на
    вызов LLM) durable-скорость достаточна, чтение сопоставимо. `sled` в
    runtime/dev-зависимости не оставлен.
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
    байт) редактируется, таймаут/сетевые ошибки типизированы.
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
    `clear()` делает `DROP TABLE`; живёт в SQLite-файле (рестарт пула не
    теряет).
  - PostgreSQL `PgVectorStore`: SQL-расширение; при upsert/KNN/clear лениво
    `CREATE EXTENSION IF NOT EXISTS vector` и таблица `core_vec_embeddings
    (id, embedding vector, embedding_model, metadata, updated_at)`; KNN через
    `embedding <=> $1::vector` (cosine, score `1 - distance`). Если расширения
    нет — `BackendUnavailable` с текстом ошибки SQL. В общую миграцию не
    входит, чтобы PostgreSQL без pgvector продолжал мигрировать.
  - Qdrant `QdrantVectorStore` (feature `vectorizer-qdrant`): `qdrant-client`;
    коллекция `vectorizer.qdrant_collection`, URL `vectorizer.qdrant_url`;
    id маппится в детерминированный UUID (sha256), оригинальный id в payload;
    `query` с payload, `upsert`/`delete`/`clear`/`count`. Live-стенд Qdrant не
    проверялся (компиляция под `vectorizer-qdrant` проверена).
  - Выбор: `Vectorizer::from_config` по `vectorizer.backend`: `auto` →
    SQLite=`sqlite-vec`, PostgreSQL=`pgvector`, MySQL=`UnsupportedBackend`
    (подсказка `qdrant`); явные `sqlite-vec|pgvector|qdrant` проверяют
    диалект/наличие скомпилированной sub-feature и дают `BackendUnavailable`
    без неё.
- Пайплайн (`Vectorizer`):
  - `index_text(id, text, meta)`, `process_pending(limit)`,
    `backfill(max_messages)` (0 = без лимита), `reindex(max_messages)` —
    явная операция полной переиндексации, `embed_query(text)`,
    `search(emb, k, filter)`.
  - Модель индекса хранится в `core_vector_index_meta(index_name='messages',
    embedding_model, dim, updated_at)` и в `core_embeddings`/backend-таблице.
    Если активная модель индекса отличается от модели провайдера,
    `index_text`/`process_pending`/`backfill`/`search` возвращают
    `ModelMismatch` до HTTP и до записи; `reindex` удаляет строки
    `core_embeddings`, очищает store, удаляет meta и переиндексирует все
    сообщения новой моделью (старые векторы не остаются).
  - Кэш/дедуп: `core_embedding_cache(content_hash, embedding_model, dim,
    vector TEXT(JSON), created_at)` PK `(content_hash, embedding_model)`;
    `process_pending` выбирает сообщения без строки в `core_embeddings`
    (`text_body` непустой, `is_deleted=FALSE`), дедуплицирует тексты батча по
    hash, кэш-хиты не вызывают HTTP, промахи уходят одним `embed(batch)`
    (один HTTP на батч уникальных текстов). Ошибка/таймаут провайдера
    возвращается до любых записей индекса/кэша — мусор не пишется.
  - Воркер: `Vectorizer::start_worker()` (`VectorizerWorker::shutdown()` —
    graceful shutdown, Drop шлёт shutdown) периодически вызывает
    `process_pending(batch_size)` и просыпается по `Notify`; post-commit hook
    `register_vectorizer_hook` (`message.created`, plugin `vectorizer`) только
    вызывает `wake()`, не выполняя HTTP/индексацию в ingest-TX.
  - Логи: `plugin="core", module="vectorizer"` (батч/ошибки); секреты не
    логируются.
- Конфиг: `vectorizer.{backend: "auto"|"sqlite-vec"|"pgvector"|"qdrant",
  embedding_model: "text-embedding-3-small", request_timeout_s: 30,
  batch_size: 32, poll_interval_ms: 1000, qdrant_url?, qdrant_collection:
  "se_memory_messages"}`; валидация (`ConfigError::InvalidVectorizer`):
  backend из списка, непустые model/collection, timeout/batch/poll > 0,
  `qdrant_url` http(s) обязателен при `backend=qdrant`. Runtime-переключатель
  модуля — `modules.vectorizer` (default false), `kv` — `modules.kv` (default
  false).
- Хранилище: миграция `core/migrations/common/0006_common_embeddings.sql`
  создаёт `core_embedding_cache`, `core_embeddings`, `core_vector_index_meta`
  (портативно SQLite/PG/MySQL; безвредны без фичи). Ожидания
  `core/tests/schema.rs` обновлены: 7 миграций, 38 таблиц.

## Тесты

- `core/tests/modules_kv_vector.rs` (только при `kv`+`vectorizer`; 7 тестов,
  запуск `cargo test --offline --locked --features kv,vectorizer --test
  modules_kv_vector` — 7 passed 2026-12-18): KV CRUD/scan/namespaces/reopen;
  конфиг-валидация; sqlite-vec gate (3 соединения пула, vec_version, KNN,
  фильтр, рестарт пула, отказ микса моделей); пайплайн с локальным
  axum-моком `/embeddings` (батч-запрос, Authorization, `model`, KNN,
  кэш/дедуп без второго HTTP, 500 без утечки ключа и без записи мусора,
  таймаут без записи, ретрай, `ModelMismatch` без HTTP, `reindex` удаляет
  старые векторы и индексирует новой моделью, `embedding_model` в таблицах);
  воркер+hook (ingest не блокируется медленным HTTP, индексация после commit,
  graceful shutdown); env-gated smoke новых таблиц для PostgreSQL/MySQL
  (`SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`, без URL skip).
- Unit: `kv::tests` (3), `vectorizer::embedding::tests` (4),
  `vectorizer::store_qdrant::tests` (1, под sub-feature).
- Прочие точечные прогоны: `--test schema` — 3 passed; `--test cli` — 12
  passed; `config::tests` — 40 passed; `db::tests` — 34 passed; clippy
  `--features kv,vectorizer --all-targets -D warnings` — ок; `cargo fmt --all
  -- --check` — ок.
- Не проверялось live (нет стенда/URL): PostgreSQL+pgvector запросы,
  Qdrant-коллекция, MySQL common-таблицы (env-gated smoke пропускается).

## Не реализовано / ограничения

- Отдельной CLI-команды/HTTP-эндпоинта для `backfill`/`reindex` нет:
  операции доступны как публичные функции `Vectorizer::{backfill,reindex}` и
  фоновый воркер (контракт допускает «команда/API/функция»).
- `pgvector` колонка `vector` без фиксированной размерности (индекс и
  `vector(N)` не создаются); pgvector-индекс/ANN не настраивается, KNN —
  точный перебор `<=>`.
- Qdrant-бэкенд реализован и компилируется, но не проверялся на живом
  Qdrant; семантический поиск (24) использует модуль через `VectorStore`.
- Кэш эмбеддингов хранится в common-таблице как JSON-текст, а не в KV
  (работает независимо от `kv`); очистка устаревших строк кэша (TTL) не
  реализована.
- SQLite `vec0` таблица создаётся лениво и не отражена в общей миграции
  (нужна загруженная extension); при выключенной фиче крейты sqlite-vec/redb
  в `cargo tree` отсутствуют.
