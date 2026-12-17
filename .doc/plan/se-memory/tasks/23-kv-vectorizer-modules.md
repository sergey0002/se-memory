# 23 — Модули kv и vectorizer (выборы и бенчмарки)

**Этап:** M6 · **Порядок:** 23 · **Зависит от:** 01, 15 · **Блокирует:** 24 · **Параллельно:** можно с 20–22

## Цель

Опциональные бэкенды §6.2/§14 ТЗ за feature flags: KV-хранилище и векторный индекс. До выбора — короткий бенчмарк кандидатов, решение фиксируется в этом файле; выключенный модуль не тянет зависимостей (критерий M6).

## Вход

- ТЗ §6.1 (трейты `KvStore`/`VectorStore`), §6.2, §14, §18; эмбеддинги — через OpenAI-compatible endpoint (HTTP), без candle в бинарнике

## Работы

- [x] **Гейт-спайк sqlite-vec (аудит A7, до реализации vectorizer):** проверить, что sqlite-vec регистрируется в каждом соединении пула sqlx (per-connection init-хук из задачи 02 / `sqlite3_auto_extension`), вектора переживают рестарт пула, `cargo tree` при выключенном модуле чист. Критерий go/no-go записать в этот файл; при no-go SQLite-режим векторов не делаем — fallback Qdrant отдельным процессом по конфигу, а semantic (24) работает на FTS+recency
  — **GO** (2026-12-17/18): `sqlite-vec 0.1.9` + прямой optional `libsqlite3-sys 0.30.1` (та же bundled SQLite, что у sqlx); `sqlite3_auto_extension(sqlite3_vec_init)` вызывается один раз до `SqlitePoolOptions::connect_with` в `db::connect_sqlite` (feature `vectorizer-sqlite`), поэтому расширение получает каждое новое соединение пула. Спайк и тест `sqlite_vec_gate_registers_every_pool_connection_and_survives_restart`: 3 одновременно удерживаемых соединения пула отвечают на `SELECT vec_version()` (`v0.1.9`), `CREATE VIRTUAL TABLE ... USING vec0(id TEXT PRIMARY KEY, embedding float[N] distance_metric=cosine, embedding_model text, metadata text)`, KNN возвращает ближайший вектор, после `pool.close()` + переоткрытия того же SQLite-файла `count()==3` и KNN снова работает. `sqlite-vec 0.1.10-alpha.4` не собирается (в опубликованном крейте нет `sqlite-vec-diskann.c`), поэтому зафиксирован `0.1.9`; `cargo tree -i sqlite-vec -e no-dev` без фичи пуст. Подробные факты/команды — в `.doc/state/kv-vectorizer.md`.
- [x] KV: кандидаты `redb` (default-кандидат) vs `sled` — бенчмарк на сценарии кэша AI/дедупа (запись/чтение, размер, поведение при рестарте); реализация трейта; фиксация выбора с цифрами
  — Выбран **`redb 5.0.1`** (дата замера 2026-12-17; стенд: release `opt-level=2`, сценарий AI-кэш/дедуп `N=5000` durable put ключ 32B → значение 256B, 20000 случайных чтений, `flush/commit` на каждую запись, переоткрытие). 3 прогона: redb — запись **214–263 оп/с**, чтение **530–728 тыс. оп/с**, файл **3 297 280 Б**, после reopen данные на месте; `sled 0.34.7` — запись **1683–2039 оп/с**, чтение **763–1107 тыс. оп/с**, каталог **3 504 012–3 673 029 Б**, после reopen данные на месте. Выбор redb: активнее поддерживается (sled 0.34 без развития, 1.0 — alpha), один файл/ACID, меньше размер на диске; для AI-кэша с редкими записями (~1 запись на LLM-вызов) пропускной способности durable-записи с запасом достаточно, а чтение сопоставимо. `sled` в итоговые зависимости не добавлен; `cargo tree -i redb -e no-dev`/`-i sled` при выключенной фиче `kv` пусты.
- [x] Vectorizer: трейтов бэкенды по драйверу БД — SQLite→`sqlite-vec`, PostgreSQL→`pgvector`, внешний→`qdrant-client`; выбор бэкенда конфигом, не feature-комбинаторикой вслепую
  — Трейты `EmbeddingProvider`/`VectorStore`; выбор `vectorizer.backend` = `auto` (SQLite→`sqlite-vec`, PostgreSQL→`pgvector`, MySQL→ошибка с подсказкой qdrant) | `sqlite-vec` | `pgvector` | `qdrant`. `vectorizer-sqlite`/`vectorizer-pg` входят в `vectorizer`; `vectorizer-qdrant` — отдельная тяжёлая sub-feature (`qdrant-client 1.20`, компиляция проверена `cargo check --offline --locked --features vectorizer-qdrant`, live-стенда Qdrant не было). PostgreSQL-бекенд — SQL-расширение `vector` (таблица `core_vec_embeddings` создаётся лениво, без обязательного крейта; при отсутствии расширения — явная `BackendUnavailable`); live-стенда PG/Qdrant нет, env-gated smoke для новых common-таблиц добавлен.
- [x] Эмбеддинг-пайплайн: асинхронно через AI-очередь/отдельного воркера (никогда в ingest-TX), HTTP-вызов к `ai.base_url` (endpoint embeddings), кэш векторов/дедуп по hash(text+model); `messages` дополняется индексом по мере обработки, бэкфилл индекса — отдельной джобой; в индексных таблицах хранится `embedding_model` — смена модели эмбеддинга означает полную переиндексацию джобой, микс векторов разных моделей в одном индексе запрещён
  — Отдельный `vectorizer` воркер (`start_worker`/graceful shutdown) + post-commit hook `message.created` только будит воркер (в ingest-TX HTTP/индексации нет); `process_pending`/`backfill(max)` — явная операция бэкфилла, `reindex(max)` — явная полная переиндексация. `OpenAiEmbeddingProvider` делает `POST {ai.base_url}/embeddings`, ключ из `ai.api_key_env` (не логируется, excerpt редактируется), модель/таймаут из `vectorizer.*`; кэш `core_embedding_cache` по `sha256(text + "\0" + model)` + `embedding_model`; `core_vector_index_meta` хранит активную модель индекса, `core_embeddings` и backend-таблицы — `embedding_model`. При смене модели индексация/бэкфилл возвращают `ModelMismatch` без HTTP и без записи; `reindex` очищает старые векторы и перестраивает индекс новой моделью (тест).
- [x] Feature flags §14: `kv`, `vectorizer` (+ вариантные под-фичи); проверка, что при выключенном модуле его крейты отсутствуют в `cargo tree`
  — core: `kv = ["dep:redb"]`; `vectorizer = ["vectorizer-base", "vectorizer-sqlite", "vectorizer-pg"]` (base→`dep:reqwest`; sqlite→`dep:sqlite-vec`, `dep:libsqlite3-sys`; pg→base); `vectorizer-qdrant = ["vectorizer-base", "dep:qdrant-client"]`; root пробрасывает `kv`/`vectorizer`/`vectorizer-sqlite`/`vectorizer-pg`/`vectorizer-qdrant`. Проверено: без фич `cargo tree -i redb|sled|sqlite-vec|qdrant-client -e no-dev` — «did not match any packages»; с `--features kv,vectorizer` присутствуют redb/sqlite-vec, нет sled/qdrant-client. `--no-default-features`, `--features kv`, `--features vectorizer`, `--features media`, `--no-default-features --features kv,vectorizer` — `cargo check` ок.

## Не входит

Семантический поиск как продукт (24), хранение векторов session-скоупа в обход общего пути (20 использует этот модуль через тот же трейт).

## Приёмка

- [x] Решение по KV записано (цифры бенчмарка, выбранный крейт, дата). Выбор без бенчмарка не засчитывается — см. выше: `redb 5.0.1`, замер 2026-12-17 (214–263 зап/с, 530–728 тыс. чт/с, 3.30 МБ; sled 1683–2039 зап/с, 763–1107 тыс. чт/с, 3.50–3.67 МБ; оба переживают reopen).
- [x] На SQLite-стенде: тексты индексируются, `knn` возвращает ближайшие по тестовому корпусу; на выключенном флаге `cargo tree` чист от sqlite-vec/redb по профилю модуля — покрыто `core/tests/modules_kv_vector.rs` (7 тестов: KV CRUD/scan/restart, конфиг, sqlite-vec gate/KNN/рестарт, пайплайн с мок-HTTP/кэш/ошибки/таймаут/смена модели/`reindex`, воркер+hook, env-gated PG/MySQL smoke).
- [x] Рестарт не теряет индекс; переиндексация после смены модели — явная операция, а не молчаливый микс векторов от разных моделей — тесты gate (close/reopen пула) и пайплайна (`ModelMismatch` до `reindex`; после `reindex` старые `mock-a` векторы удалены, все `mock-b`, KNN работает).

## Проверка

```bash
cargo test --quiet --features kv,vectorizer --test modules_kv_vector
cargo tree -i redb -e no-dev 2>/dev/null || true   # при выключенном kv — пусто
```

## Итог задачи 23 (2026-12-18)

- Файлы: `core/src/kv.rs`, `core/src/vectorizer/{mod,embedding,pipeline,store_sqlite,store_pg,store_qdrant}.rs`, миграция `core/migrations/common/0006_common_embeddings.sql` (`core_embedding_cache`, `core_embeddings`, `core_vector_index_meta`), `core/tests/modules_kv_vector.rs`, конфиг-секции `kv`/`vectorizer` в `core/src/config.rs` и `config.yaml`, интеграция воркера/hook в `cli::serve` (только при `cfg(feature="vectorizer-base")` и `modules.vectorizer`), регистрация sqlite-vec в `db::connect_sqlite` (только при `vectorizer-sqlite`).
- Схема: 3 новые портативные common-таблицы (миграция 0006), ожидания `core/tests/schema.rs` обновлены (7 миграций, 38 таблиц). Backend-таблица `core_vec_embeddings` создаётся лениво: SQLite — `vec0` virtual table, PostgreSQL — обычная таблица с колонкой `vector` после `CREATE EXTENSION IF NOT EXISTS vector` (не в общей миграции, чтобы БД без pgvector продолжала мигрировать); Qdrant — коллекция.
- Тесты/проверки: `cargo test --offline --locked --features kv,vectorizer --test modules_kv_vector` — 7 passed; `--test schema` — 3 passed; `--test cli` — 12 passed; `config::tests` — 40 passed; `db::tests` — 34 passed; unit `kv::` — 3, `vectorizer` — 4; `cargo clippy --offline --locked --features kv,vectorizer --all-targets -- -D warnings` — ок; `cargo fmt --all -- --check` — ок. PG/MySQL/Qdrant live-стенды не проверялись (нет URL/процесса; env-gated smoke без URL пропускается).
- Ограничение/отклонение: бэкфилл/переиндексация доступны как явные функции `Vectorizer::backfill`/`reindex` и воркер, отдельной CLI-команды/HTTP-эндпоинта в этой задаче нет (контракт допускает «команда/API/функция»); embedding-кэш хранит вектор как JSON-текст в portable common-таблице, а не в KV-модуле (работает и без `kv`).
