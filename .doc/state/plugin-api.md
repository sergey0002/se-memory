# Plugin API и declarative mapper (задача 10, M2)

**Обновлено:** 2026-12-17, ветка `feat/16-projects-mcp` (задача 16: расширение `TemplateQuery` для plugin MCP-tools).
Фактическое состояние; контракт задачи — `.doc/plan/se-memory/tasks/10-plugin-api-mapper.md`.

## Модуль и публичный API

`core/src/plugin_api.rs` экспортируется из `se_memory_core::{PluginApi, ApiError,
TaskContext, EnqueueOpts, InsertOutcome, CompiledSchema, QueryScope, TemplateQuery,
Row}`.

- `PluginApi` инстанцируется для плагина через `PluginApi::from_descriptor`
  (имя, pool, HookEngine, `schemas/*.yaml`, config.yaml) или
  `PluginLoader::plugin_api(&descriptor)`; `PluginApi::new(name, pool, hooks)` —
  без директории/config. `with_context(&self, TaskContext) -> PluginApi` создаёт
  клон с доверенным контекстом задачи (идентификаторы, model, source/chat/project).
  `with_kv`/`with_graph` — опциональные инъекции за трейты `KvStore`/`GraphStore`.
- Методы:
  - `insert_mapped(schema, table, json) -> Result<InsertOutcome, ApiError>` —
    своя транзакция; `insert_mapped_in_tx(&mut HookTx, schema, table, json)` —
    запись в отрытой TX ingest/задачи (ошибка → rollback вызывающим/HookEngine).
  - `query(template, params) -> Result<Vec<Row>, ApiError>` — read-only через
    `TemplateQuery`; scope строится из явного whitelist таблиц плагина
    (`descriptor.manifest.tables` + таблицы загруженных схем) и
    `CORE_READ_ONLY_RELATIONS`, без разрешения по одному префиксу `<plugin>_`.
    Контекстные identifier-параметры (`project_id`, `chat_id`, `source_id`,
    `event_id`) инжектируются из `TaskContext`; противоречащее значение в
    params → `ApiError::ScopeViolation`. Запросы к core-отношениям требуют
    `project_id` в `TaskContext`/scope и условия `WHERE ... project_id =
    :project_id` в каждом SELECT (см. ниже).
  - `ai_enqueue(preprocessor, input, EnqueueOpts) -> Result<TaskId, ApiError>` —
    ставит персистентную задачу через подключённую `AiQueue`
    (`PluginApi::with_ai_queue(Arc<AiQueue>)`, `PluginLoader::with_ai_queue`);
    синхронного HTTP нет, cache-hit пишется через `insert_mapped`). Без
    подключённой очереди/дескриптора — `ApiError::Config`, пустой
    preprocessor — `ApiError::InvalidParams`. `EnqueueOpts` дополнен
    необязательными `hook`/`schema`; детали очереди — [ai.md](ai.md).
  - `config_get()` / `config_get_for(source, chat, project)` — `config.yaml`
    плагина + merges из §10.5 (defaults → source → chat `*` → chat → project);
    источник контекста — `source_id`/`chat_id`/`project_id` из `TaskContext`.
    Валидация `config.schema.json` и merge выполняются `plugins::config_get`.
  - `emit(hook, payload)` — через `HookEngine::emit_plugin_event` в namespace
    `plugin.<name>.<suffix>` (принимает суффикс или полное `plugin.<name>.*`);
    чужой namespace/невалидный суффикс логируется и игнорируется. Без
    HookEngine событие отбрасывается (debug log).
  - `log(level, msg)` — `tracing` с автоматическим полем `plugin=<name>`.
  - `kv()` / `graph()` — `async -> Option<Arc<dyn ...>>`; по умолчанию `None`
    (модули 23/24 не реализованы).
- `Row = serde_json::Map<String, Value>`.

## Declarative schemas (`schemas/*.yaml`)

Источник истины — файл схемы, PRAGMA/information_schema не читаются.

```yaml
table: notes_items                 # SQL identifier с префиксом <plugin>_ и в manifest.tables
on_conflict: upsert               # upsert | ignore | error (default error)
conflict_key: [chat_id, window_start]
validation: {type: object, additionalProperties: false, ...} # JSON Schema (jsonschema 0.29)
mapping:
  summary: {path: "$.summary", type: text, required: true}
  topics: {path: "$.topics", type: json, transform: json_encode}
  chat_id: {from: context, key: chat_id, type: text}
  created_at: {from: system, key: now_iso, type: text}
```

- Загрузка: `load_plugin_schemas(plugin, manifest_tables, root)` читает
  `schemas/*.yaml`, компилирует JSON Schema, проверяет table/prefix/whitelist,
  идентификаторы таблицы/колонок/conflict_key, типы, transforms, JSON paths.
  `plugins.rs::validate_plugin_files` вызывает `validate_plugin_schemas` при
  `load_manifest`/install/upgrade/enable/load_enabled: семантическая ошибка даёт
  `PluginError::InvalidSchema { plugin, schema, message }` до выполнения DDL;
  синтаксически битый YAML по-прежнему `PluginError::Manifest`. Upsert требует
  непустой `conflict_key` из колонок mapping; дубликаты conflict_key отклоняются.
- JSON path — собственный безопасный subset (`$.a.b[0]['key']`), без добавления
  зависимости `jsonpath-rust`; wildcard отклоняется.
- Типы: `text|string`, `integer|int`, `bigint|int64`, `json`, `boolean|bool`,
  `real|float|double`; неизвестный тип — ошибка загрузки. Тип `json` сериализует
  значение в JSON-строку и передаёт её bind-параметром (для переносимых схем
  используйте TEXT/VARCHAR колонки; автоматического cast в native JSONB/JSON
  нет).
- Трансформации (whitelist): `json_encode`, `parse_iso8601` (ISO-8601 →
  Unix seconds integer), `to_lowercase`, `to_uppercase`, `sha256` (hex),
  `trim`, `default`, `trunc`. Аргументы: строка `trunc:10` / `default:foo`,
  map `{name: trunc, length: 10}` / `{name: default, value: x}` /
  `{default: x}` / `{trunc: 10}`, либо поля mapping
  `args`/`default`/`value`/`length`/`max_len`/`max_length`/`truncate`.
  Ключи map `transform` проверяются строго по whitelist конкретной
  трансформации: у no-arg transforms допустим только `name`, у `trunc` —
  `name` + один из `length`/`max_len`/`max_length`/`truncate`/`trunc`/`value`/
  `arg`, у `default` — `name` + один из `value`/`default`/`arg`; лишний ключ,
  второй аргумент, неизвестный transform или отсутствие обязательного
  аргумента → ошибка загрузки (`InvalidSchema`).
- Системные ключи: `now_iso`, `now_unix`, `now_unix_ms`, `ulid`, `plugin`.
- Конвейер `insert_mapped`: strip ```json fences (если вход — строка) → parse
  (`InvalidJson`) → JSON Schema validation (`SchemaValidation`) → source
  `path`/`context`/`system` → transform (`Transform`/`TypeMismatch`) →
  `required`/`MissingRequired`/`ContextMissing` → параметризованный SQL.
  `from: context` читает только `TaskContext`: поле `chat_id`/`project_id`/
  `event_id` в JSON модели игнорируется (даже если validation его пропускает).
- SQL: `sqlx::QueryBuilder` собирает `INSERT` и conflict clause по диалекту,
  значения только bind-параметры, идентификаторы — только из проверенной схемы
  и цитируются. SQLite/PostgreSQL: `ON CONFLICT (conflict_key) DO NOTHING` /
  `DO UPDATE SET ... = excluded...`; MySQL: plain INSERT для ignore с маппингом
  duplicate key `1062` в `Ignored` (без `INSERT IGNORE`; любой 1062 считается
  конфликтом, не только по `conflict_key` — ограничение задокументировано),
  upsert через `AS new ON DUPLICATE KEY UPDATE`; upsert без не-key колонок на
  MySQL генерирует no-op `` ON DUPLICATE KEY UPDATE `key` = `new`.`key` `` и
  возвращает `Upserted`, как `ON CONFLICT ... DO NOTHING` + `Upserted` на
  SQLite/PostgreSQL. `ON CONFLICT` на SQLite/PG нацелен на `conflict_key`:
  конфликт по другому UNIQUE-ограничению в режиме `ignore` не глотается, а даёт
  `ApiError::Db` (в режиме `upsert` — тоже `Db`; в `error` — `Conflict`).
  `InsertOutcome`: `Inserted`, `Upserted`, `Ignored`; в error-режиме дубликат →
  `ApiError::Conflict`, прочие ошибки БД → `ApiError::Db`; в своей TX ошибка
  откатывает транзакцию.
- `ApiError` типизирует `InvalidJson`, `SchemaValidation`, `TypeMismatch`,
  `MissingRequired`, `ContextMissing`, `Transform`, `UnknownSchema`,
  `UnknownTable`, `InvalidSchema`, `Conflict`, `Db`, `InvalidTemplate`,
  `ForbiddenStatement`, `TableNotAllowed`, `MissingParam`, `InvalidParams`,
  `ScopeViolation`, `DialectMismatch`, `Config`, `NotImplemented`.

## Шаблонный движок чтения (аудит A6)

- `QueryScope::for_plugin(plugin)` создаёт пустой whitelist таблиц плагина +
  core-представления из `CORE_READ_ONLY_RELATIONS` (projects, files, sources,
  chats, participants, chat_participants, project_chats, project_sources,
  project_participants, events, messages, attachments, reactions, mentions).
  `with_table(name)` / `with_tables(iter)` добавляют разрешённые таблицы
  плагина (обычно `manifest.tables`); префикс `<plugin>_` сам по себе доступа
  не даёт (`notes_evil_items`/`ai_summarizer_items` при чужом/соседнем
  whitelist отклоняются). `with_project_id(project_id)` задаёт доверенный
  project из контекста; `project_id()` — геттер. `.with_table(name)` для
  интеграций остаётся явным разрешением.
- `TemplateQuery::prepare(template, params, dialect, scope)`:
  - именованные `:name` плейсхолдеры; значения bind-параметрами, в SQL не
    интерполируются; `?`/`$N` в шаблоне запрещены; `::` cast сохраняется;
    строковые литералы и quoted identifiers с удвоенными кавычками
    поддерживаются; комментарии поддерживаются (но `;` в них запрещён).
  - ровно один statement; `;` вне строковых литералов отклоняется до
    выполнения (внутри `'...'` допустим); первый ключевой токен — `SELECT` или
    `WITH`; запрещены DML/DDL/`INTO`/`FOR UPDATE`/`FOR SHARE` и т.п. AST
    sqlparser (SQLite/PostgreSQL/MySQL dialect) требует `Statement::Query`,
    отклоняет SELECT INTO, любые блокировки (`query.locks`, включая `FOR
    UPDATE`/`FOR SHARE`), table-valued functions, qualified names,
    неподдерживаемые TableFactor/SetExpr; таблицы проверяются по scope.
  - CTE: имя нерекурсивного CTE становится видимым только ПОСЛЕ проверки его
    тела (self-reference и forward-reference разрешаются как base-таблица и
    проверяются по scope — `WITH core_appservices AS (SELECT * FROM
    core_appservices) ...` и forward на чужую/`core_*` таблицу отклоняются).
    В `WITH RECURSIVE` self-reference разрешён только для собственного CTE,
    кроме защищённых имён `core_*` (они проверяются по scope и отклоняются).
    Валидные CTE/derived subqueries/JOIN/UNION работают; подзапросы в
    выражениях (WHERE/SELECT) отклоняются (счётчик SELECT против посещённых
    AST Select).
  - project-скоуп core-отношений: любой SELECT, читающий core-отношение из
    `CORE_READ_ONLY_RELATIONS`, требует `scope.project_id()` (из
    `TaskContext`; параметр модели его не подменяет — при конфликте
    `ScopeViolation`) и условия `WHERE project_id = :project_id` (или
    `alias.project_id = :project_id`; допускаются вложенность и `AND`-цепочка,
    `OR` не принимается). Для таблиц без собственного `project_id` (chats,
    sources и т.п.) фильтр пишется через JOIN с `project_*` и предикат по
    `project_id` в том же SELECT. Без project в контексте/scope или без
    условия — `ApiError::ScopeViolation`. Свои таблицы плагина этим фильтром не
    ограничиваются.
  - трансляция: SQLite/MySQL `?`, PostgreSQL `$1..$N`; `TemplateQuery::sql()`,
    `bindings()`, `relations()` доступны для задачи 16; дополнительно
    `placeholders()` (имена `:name` по порядку использования),
    `has_limit()` и `limit_placeholder()` (имя named-placeholder'а прямо из
    AST `query.limit`, например `Some("limit")` для `LIMIT :limit`; литерал,
    другой placeholder и выражения вроде `:limit + :other` дают `None`)
    используются валидацией `plugin_tools` (обязательный именно
    `LIMIT :limit`).
  - `execute(&DbPool)` выполняет на SQLite/PostgreSQL/MySQL (диалект должен
    совпадать); Row декодируется в JSON: SQLite — int/real/text/blob-hex/null;
    PostgreSQL/MySQL — int/real/bool/text/blob (BYTEA/BLOB → hex)/native JSON
    (JSON/JSONB/JSON → JSON value)/null.
- `PluginApi::query` использует этот же движок и строит `QueryScope` из
  дескриптора (manifest tables + schema tables) и `TaskContext.project_id()`;
  повторно используемая точка для plugin MCP-tools (задача 16) — `QueryScope`
  + `TemplateQuery`; `plugin_tools::CompiledPluginTool` строит scope только из
  `manifest.tables` (без project scope core-отношения недоступны) и исполняет
  один SELECT/WITH с bind-параметрами.

## Интеграция

- `plugins.rs`: добавлен `PluginError::InvalidSchema`; `validate_plugin_schemas`
  вызывается в `validate_plugin_files` (load_manifest, install, upgrade, enable,
  load_enabled). `PluginLoader::plugin_api(&descriptor)` возвращает PluginApi с
  общим pool/HookEngine; query scope получает whitelist таблиц из дескриптора.
- `hooks.rs`: PluginApi `emit` вызывает `HookEngine::emit_plugin_event`
  (post_commit, namespace `plugin.<name>.*`); изменений в API HookEngine не
  требовалось.
- Зависимости: новых крейтов нет (использованы существующие `jsonschema`,
  `sqlparser`, `serde_yaml`, `chrono`, `sha2`, `hex`, `sqlx`). `jsonpath-rust`
  не подключён — реализован ограниченный JSONPath subset.

## Тесты и покрытие

`core/src/plugin_api.rs` inline unit-тесты (11 тестов: fences/jsonpath/
transforms/coercion/schema compile/SQL-генерация всех диалектов/placeholder
translation/keyword scan; расширены проверками строгих опций transform, CTE
scoping/self/forward, запрета locks (`FOR SHARE`/`FOR UPDATE`), project-фильтра
и whitelist таблиц). `core/tests/plugin_mapper.rs` — 15 тестов: 13
безусловных SQLite-тестов (mapper, подмена id моделью, validation/type/transform
errors, все on_conflict режимы, conflict_key, `ignore` по чужому UNIQUE → `Db`,
tx rollback, template query SELECT/WITH/инъекции/запреты/диалектные
плейсхолдеры/CTE-обходы/project-фильтр, PluginApi scope/config/log/emit/
ai_enqueue/kv-graph, `PluginLoader::plugin_api` whitelist и соседний префикс
`ai_summarizer_*`, отказ установки невалидных schemas до DDL, DB-ошибка и
rollback, install → plugin_api end-to-end) + 2 env-gated smoke-теста
`postgres_mapper_smoke_env_gated`/`mysql_mapper_smoke_env_gated`
(`SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`; без env пропускаются):
установка плагина и миграций, insert/upsert/ignore/error, upsert только по
conflict_key (no-op на MySQL), `TemplateQuery::execute` на живой СУБД,
`insert_mapped_in_tx` rollback, `ignore` по другому UNIQUE (PG → `Db`, MySQL →
широкий `Ignored`), декодирование blob/JSON/int/real/text, json-transform bind.

LLVM coverage `core/src/plugin_api.rs` после правок ревью (локальный прогон
`cargo test --workspace --all-targets` с `-C instrument-coverage`, `llvm-cov`
по `core/src/plugin_api.rs`; `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`
локально не заданы, поэтому env-gated smoke пропущены): **87.75% строк
(2478/2824), 87.49% регионов (2693/3078), 83.64% функций (179/214)**. Цифра
включает inline `#[cfg(test)]`-модуль `plugin_api.rs` и SQLite-ветки
`plugin_mapper`; прежние 89.19% относились к версии до ревью и также включали
inline unit-тесты. Непокрыты локально: живые PostgreSQL/MySQL ветки
`bind_*`/`execute_*`/`fetch_*`/`decode_*`/`insert_mapped` (покрываются только
при наличии env URL), OS-ошибки чтения schemas-файлов, defensive-ветви
`is_unique_violation` fallback по message, строки tracing macro expansions
(проверка вывода `plugin=` есть), а также часть защитных веток новых проверок
scope/locks.

## Не реализовано (не выдавать за сделанное)

- AI-очередь и воркеры, реальная постановка `ai_enqueue` реализованы задачей
  13 (`core/src/ai_queue.rs`, см. [ai.md](ai.md)); без подключённой `AiQueue`
  вызов возвращает `ApiError::Config`.
- Модули `kv` (`KvStore`, задача 23) и SQL-граф (`crate::graph::GraphStore`,
  задача 24, [semantic-graph.md](semantic-graph.md)) реализованы; placeholder
  трейт `plugin_api::GraphStore::neighbors` остаётся отдельным публичным
  трейтом; knowledge-плагин задачи 27 использует `crate::graph::GraphStore::upsert_edge`
  напрямую из `AiQueue` при включённом graph-модуле ([knowledge-extractor.md](
  knowledge-extractor.md)); `PluginApi::graph` по-прежнему отдаёт `None` без
  инъекции.
- Задача 27 расширила compiled schema минимальным optional полем `pipeline`
  (`knowledge_graph` — единственное допустимое значение; unknown отклоняется
  при load) и методами `CompiledSchema::pipeline()/validate_document`,
  `PluginApi::validate_document`. Схемы без `pipeline` (`ai_summarizer`,
  `jira_connector`, mapper-тесты) работают по-прежнему; pipeline-схема
  `knowledge_extractor/schemas/extraction.yaml` валидирует документ
  `{facts, relations}` до записи и маршрутизирует запись через
  `core/src/knowledge.rs`/`ai_queue::Tx::apply_knowledge_document` (каждая
  строка — через обычный `insert_mapped_in_tx` по схемам facts/domains/
  fact_domains/relations). Дополнительно mapper получил обратно совместимые
  опциональные поля схемы `preserve_columns` (колонки, не обновляемые при
  upsert, например `created_at`) и `coalesce_columns` (колонки, обновляемые
  как `COALESCE(new, existing)` на SQLite/PG/MySQL, чтобы NULL не затирал
  сохранённые значения); валидируются только для `on_conflict: upsert`, без
  пересечений/конфликтных ключей; старые схемы генерируют прежний SQL
  (unit-тест `upsert_preserve_and_coalesce_columns_generation`). Подробности —
  [knowledge-extractor.md](knowledge-extractor.md).
- Реестр/исполнение declarative plugin MCP-tools реализован задачей 16 в
  отдельном модуле `core/src/plugin_tools.rs` поверх этого движка (свой SQL-
  синтаксис не вводился): формат `mcp/<tool>.yaml`, валидация на load,
  `PluginToolRegistry` в MCP `tools/list`/`tools/call`, demo tool
  `demo_echo_get_seen`; ограничения и детали — [mcp.md](mcp.md). В этом
  модуле `PluginApi::query` по-прежнему доступен плагинам для AI-чтения.
- AI-суммаризатор — задача 14; демо-плагин `demo_echo` реализован задачей 11
  ([plugins.md](plugins.md)).
- Живые PostgreSQL/MySQL тесты требуют env-gated переменных и в локальном
  прогоне без них пропускаются; MySQL `ignore` не различает, по какому именно
  UNIQUE произошёл 1062 (широкий `Ignored`), в отличие от SQLite/PG.
