# 10 — Plugin API и declarative mapper (schemas.yaml)

**Этап:** M2 · **Порядок:** 10 · **Зависит от:** 09 · **Блокирует:** 11, 12, 13

## Цель

Контракт §10.3–10.4 ТЗ: плагин не пишет SQL. Ядро даёт API (`insert_mapped`, `query`, `ai_enqueue`, `config_get`, `emit`, `log`, опционально kv/graph), а запись AI-результатов идёт через декларативную схему плагина с валидацией и параметризованным INSERT.

## Вход

- ТЗ §10.3, §10.4, FR-4.5, FR-4.6; библиотеки §18 (`jsonschema`, `jsonpath-rust`, sqlx QueryBuilder)
- Задача 09 (manifest, whitelist таблиц)

## Работы

- [x] Трейт `PluginApi` по §10.3; скоуп доступа: свои таблицы + разрешённые core-представления, read-only, фильтр по project где применимо — реализовано структурой `core/src/plugin_api.rs::PluginApi` (см. `.doc/state/plugin-api.md`): свои `notes_*`-подобные таблицы + allowlist `CORE_READ_ONLY_RELATIONS`; контекстные идентификаторы (#project_id/#chat_id) инжектируются и защищены от подмены параметрами; `kv`/`graph` — опциональные трейты-заглушки за `Option`
- [x] Загрузка `schemas/*.yaml`: `table`, `on_conflict` (upsert/ignore/error), `conflict_key`, секция `validation` (JSON Schema), секция `mapping` (колонка ← jsonpath | context | system + тип + transform) — `load_plugin_schemas`/`compile_schema`; валидация подключена в `plugins.rs::validate_plugin_files` (ошибка `PluginError::InvalidSchema` до DDL)
- [x] Конвейер §10.4: strip ```json fences → parse → jsonschema validate → извлечь значения → только из контекста задачи подставить идентификаторы (chat_id, project_id, event_id — **никогда из ответа модели**) → transform по whitelist (`json_encode`, `parse_iso8601`, `to_lowercase`, `sha256`, `default`, `trunc`) → проверка типов → параметризованный INSERT/UPSERT через QueryBuilder в TX задачи — реализовано (`map_model` + `build_insert_sql` на `sqlx::QueryBuilder`; `TaskContext`; `insert_mapped`/`insert_mapped_in_tx`; SQLite/PG/MySQL-диалекты, без `INSERT IGNORE`)
- [x] Ошибка валидации/типов → типизированная ошибка вызывающему (AI-очередь превратит в retry/failed) — `ApiError::{InvalidJson, SchemaValidation, TypeMismatch, MissingRequired, ContextMissing, Transform, Conflict, Db, ...}`; в своей TX ошибка откатывается, в `HookTx` — ответственность вызывающего rollback
- [x] Шаблонный движок чтения `query(template, params)` (аудит A6): синтаксис — SQL с именованными плейсхолдерами `:name`; ядро транслирует их в dialect-плейсхолдеры (`?`/`$1`) и привязывает значения из `params` параметрами, интерполяции значений в SQL нет; разрешён ровно один стейтмент, первый ключевой токен — `SELECT` или `WITH`; содержащие `;` вне строковых литералов и модифицирующие стейтменты отклоняются до выполнения; таблицы — только whitelist плагина + разрешённые core-представления. Тот же движок переиспользуют plugin MCP-tools (задача 16) — публичный `QueryScope` + `TemplateQuery::prepare/execute` для задачи 16
- [x] `ai_enqueue(preprocessor, input, opts)` — только постановка в очередь (реализация очереди — 13), синхронный HTTP из хука запрещён интерфейсом — стабильная сигнатура/`EnqueueOpts`; до задачи 13 возвращает типизированный `ApiError::NotImplemented` и не пишет фейковые задачи
- [x] `emit("plugin.<name>.*")` — chaining через hook engine (08); `log` автоматически пишет `plugin=<name>` — `emit` принимает суффикс или полное `plugin.<name>.*`, чужой namespace отклоняется; `log(level,msg)` пишет `plugin=<name>` через tracing

## Не входит

Сама AI-очередь и клиент (12, 13), конкретные плагины (11, 14).

## Приёмка

- [x] Тест: валидный JSON по схеме из §10.4 пишется в таблицу плагина; идентификаторы в строке берутся из контекста, подмена их в ответе модели игнорируется — `core/tests/plugin_mapper.rs`
- [x] Битый JSON / лишнее поле при `additionalProperties: false` → ошибка валидации, в таблице ничего нет — проверено `InvalidJson`/`SchemaValidation` и отсутствием строк; также tx-rollback
- [x] `grep` по коду плагинов-приёмок: прямого SQL в API плагина нет, только `insert_mapped`/`query` — PluginApi не предоставляет raw SQL; запись только mapper, чтение только template engine (тестовые фикстуры SQL только в migrations/фикстурах)

## Проверка

```bash
cargo test --quiet --test plugin_mapper
```
