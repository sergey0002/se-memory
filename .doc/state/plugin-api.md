# Plugin API и declarative mapper (задача 10, M2)

**Обновлено:** 2026-12-16, ветка `feat/10-plugin-api-mapper`.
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
    `TemplateQuery`, контекстные identifier-параметры (`project_id`, `chat_id`,
    `source_id`, `event_id`) инжектируются из `TaskContext`; противоречащее
    значение в params → `ApiError::ScopeViolation`.
  - `ai_enqueue(preprocessor, input, EnqueueOpts) -> Result<TaskId, ApiError>` —
    только точка постановки; до задачи 13 возвращает `ApiError::NotImplemented`
    и ничего не пишет в `core_ai_tasks` (синхронного HTTP в API нет).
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
  `real|float|double`; неизвестный тип — ошибка загрузки.
- Трансформации (whitelist): `json_encode`, `parse_iso8601` (ISO-8601 →
  Unix seconds integer), `to_lowercase`, `to_uppercase`, `sha256` (hex),
  `trim`, `default`, `trunc`. Аргументы: строка `trunc:10` / `default:foo`,
  map `{name: trunc, length: 10}` / `{default: x}` / `{trunc: 10}`, либо поля
  mapping `args`/`default`/`value`/`length`/`max_len`/`max_length`/`truncate`.
  Неизвестный transform, лишний аргумент или отсутствие обязательного
  аргумента → ошибка загрузки.
- Системные ключи: `now_iso`, `now_unix`, `now_unix_ms`, `ulid`, `plugin`.
- Конвейер `insert_mapped`: strip ```json fences (если вход — строка) → parse
  (`InvalidJson`) → JSON Schema validation (`SchemaValidation`) → source
  `path`/`context`/`system` → transform (`Transform`/`TypeMismatch`) →
  `required`/`MissingRequired`/`ContextMissing` → параметризованный SQL.
  `from: context` читает только `TaskContext`: поле `chat_id`/`project_id`/
  `event_id` в JSON модели игнорируется (даже если validation его пропускает).
- SQL: `sqlx::QueryBuilder` собирает `INSERT` и conflict clause по диалекту,
  значения только bind-параметры, идентификаторы — только из проверенной схемы
  и цитируются. SQLite/PostgreSQL: `ON CONFLICT ... DO NOTHING` /
  `DO UPDATE SET ... = excluded...`; MySQL: plain INSERT для ignore с маппингом
  duplicate key `1062` в `Ignored`, upsert через `AS new ON DUPLICATE KEY
  UPDATE` (без `INSERT IGNORE`). `InsertOutcome`: `Inserted`, `Upserted`,
  `Ignored`; в error-режиме дубликат → `ApiError::Conflict`, прочие ошибки БД →
  `ApiError::Db`; в своей TX ошибка откатывает транзакцию.
- `ApiError` типизирует `InvalidJson`, `SchemaValidation`, `TypeMismatch`,
  `MissingRequired`, `ContextMissing`, `Transform`, `UnknownSchema`,
  `UnknownTable`, `InvalidSchema`, `Conflict`, `Db`, `InvalidTemplate`,
  `ForbiddenStatement`, `TableNotAllowed`, `MissingParam`, `InvalidParams`,
  `ScopeViolation`, `DialectMismatch`, `Config`, `NotImplemented`.

## Шаблонный движок чтения (аудит A6)

- `QueryScope::for_plugin(plugin)` разрешает собственные таблицы `<plugin>_*`
  и core-представления из `CORE_READ_ONLY_RELATIONS` (projects, files, sources,
  chats, participants, chat_participants, project_chats, project_sources,
  project_participants, events, messages, attachments, reactions, mentions);
  `core_*` служебные таблицы (appservice-хэши, AI payloads и т.п.) запрещены.
  `.with_table(name)` добавляет явное разрешение (для интеграций).
- `TemplateQuery::prepare(template, params, dialect, scope)`:
  - именованные `:name` плейсхолдеры; значения bind-параметрами, в SQL не
    интерполируются; `?`/`$N` в шаблоне запрещены; `::` cast сохраняется;
    строковые литералы и quoted identifiers с удвоенными кавычками
    поддерживаются; комментарии поддерживаются (но `;` в них запрещён).
  - ровно один statement; `;` вне строковых литералов отклоняется до
    выполнения (внутри `'...'` допустим); первый ключевой токен — `SELECT` или
    `WITH`; запрещены DML/DDL/`INTO`/`FOR UPDATE` и т.п. Дополнительно AST
    sqlparser (SQLite/PostgreSQL/MySQL dialect) требует `Statement::Query`,
    отклоняет SELECT INTO/locks-модификации, table-valued functions,
    qualified names, неподдерживаемые TableFactor/SetExpr; таблицы проверяются
    по scope; CTE имена разрешены; подзапросы в выражениях (WHERE/SELECT)
    отклоняются (счётчик SELECT против посещённых AST Select).
  - трансляция: SQLite/MySQL `?`, PostgreSQL `$1..$N`; `TemplateQuery::sql()`,
    `bindings()`, `relations()` доступны для задачи 16.
  - `execute(&DbPool)` выполняет на SQLite/PostgreSQL/MySQL (диалект должен
    совпадать); Row декодируется в JSON (int/real/bool/text/blob-hex/null).
- `PluginApi::query` использует этот же движок; повторно используемая точка для
  plugin MCP-tools (задача 16) — `QueryScope` + `TemplateQuery`.

## Интеграция

- `plugins.rs`: добавлен `PluginError::InvalidSchema`; `validate_plugin_schemas`
  вызывается в `validate_plugin_files` (load_manifest, install, upgrade, enable,
  load_enabled). `PluginLoader::plugin_api(&descriptor)` возвращает PluginApi с
  общим pool/HookEngine.
- `hooks.rs`: PluginApi `emit` вызывает `HookEngine::emit_plugin_event`
  (post_commit, namespace `plugin.<name>.*`); изменений в API HookEngine не
  требовалось.
- Зависимости: новых крейтов нет (использованы существующие `jsonschema`,
  `sqlparser`, `serde_yaml`, `chrono`, `sha2`, `hex`, `sqlx`). `jsonpath-rust`
  не подключён — реализован ограниченный JSONPath subset.

## Тесты и покрытие

`core/src/plugin_api.rs` unit-тесты (11 тестов: fences/jsonpath/transforms/
coercion/schema compile/SQL-генерация всех диалектов/placeholder translation/
keyword scan) + `core/tests/plugin_mapper.rs` (11 интеграционных SQLite-тестов:
mapper, подмена id моделью, validation/type/transform errors, все on_conflict
режимы, conflict_key, tx rollback, template query SELECT/WITH/инъекции/запреты/
диалектные плейсхолдеры, PluginApi scope/config/log/emit/ai_enqueue/kv-graph,
отказ установки невалидных schemas до DDL, DB-ошибка и rollback, install →
plugin_api end-to-end).

LLVM coverage `core/src/plugin_api.rs` (unit + `plugin_mapper`): **89.19% строк
(2245/2517), 88.85% регионов, 86.00% функций** (llvm-tools, stable rustc
1.100.1). Непокрыты: PostgreSQL/MySQL ветки `bind_*`/`execute_*`/`fetch_*`/
`decode_*`/`insert_mapped` (env-gated живые СУБД-стенды; сгенерированный SQL
для PG/MySQL проверен тестами), OS-ошибки чтения schemas-директории/файла и
недостижимые defensive-ветви сериализации `serde_json::Value`/`is_unique_
violation` fallback по message, а также строки внутри tracing macro expansions
(проверка вывода `plugin=` есть). Вне этих исключений чистая логика mapper/
template/schema покрыта близко к 100%.

## Не реализовано (не выдавать за сделанное)

- AI-очередь и воркеры, реальная постановка `ai_enqueue` — задача 13 (сейчас
  `ApiError::NotImplemented`, строк в `core_ai_tasks` не создаётся).
- Модули `kv` (`KvStore`) и `graph` (`GraphStore`) — задачи 23/24; API отдаёт
  `None` без инъекции.
- Реестр/исполнение plugin MCP-tools — задача 16 (движок `TemplateQuery` готов
  к переиспользованию; YAML-формат MCP-шаблонов не изобретался).
- Демо-плагин и AI-суммаризатор — задачи 11/14.
- Живые PostgreSQL/MySQL интеграционные тесты PluginApi env-gated
  (`SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`); MySQL duplicate `1062`
  маппинг проверен только генерацией SQL/юнит-ветками, не живым сервером.
