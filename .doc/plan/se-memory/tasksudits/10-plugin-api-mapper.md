# Аудит кода: задача 10 — Plugin API и mapper

**Дата:** 2026-12-17 · **Ветка:** `arena/5988e9aa-se-memory` (base `5c0fe72`) · **Статус задачи:** 8/8 чекбоксов.
**Метод:** статическое чтение `core/src/plugin_api.rs` (3978 строк: ~2200 реализация, ~1700 тесты); прогонов нет.

**Проверено:** `core/src/plugin_api.rs` — `QueryScope`, `prepare_query`/AST-валидатор (`collect_set_expr`, `expr_has_project_filter`, `collect_table_factor`), `PluginApi::query`, `compile_schemas`/`map_model`/`build_insert_sql`/`append_conflict_clause`/`coerce_value`, `config_get`/`validate_config_schema`; `core/src/plugins.rs:782-897`; `plugins/ai_summarizer/schemas/*`; `core/tests/plugin_mapper.rs` (15 тестов) и 11 unit-тестов в самом файле.

## Вердикт

Самая защищённая часть кодовой базы с точки зрения «недоверенного плагина»: SQL не собирается из значений, `:name`-параметры биндятся, `?`/`$N`/`;`/подзапросы в выражениях/`FOR UPDATE`/рекурсивные CTE запрещены, `core_*`-таблицы не доступны, а чтение «core»-отношений требует `project_id` в доверенном TaskContext **и** AST-проверенного предиката `project_id = :project_id`. Маппер модели валидирует JSON Schema, все идентификаторы берутся из скомпилированной схемы (BTreeMap → детерминированный порядок колонок), значения — только через bind.

Найдено 8 замечаний, критичных нет. Главное — контракт `CORE_READ_ONLY_RELATIONS` шире, чем реально работающий фильтр: таблицы без колонки `project_id` (chats, events, files, sources, participants, chat_participants, attachments, reactions, mentions) напрямую прочитать нельзя, и это нигде не сказано.

## Что фактически реализовано

| Требование | Код | Оценка |
|---|---|---|
| `TaskContext` с trusted-полями (`project_id`, `chat_id`, `source_id`, `event_id`) | `plugin_api.rs:150-200`, `2371-2410` | соответствует |
| `QueryScope`: whitelist таблиц плагина + `CORE_READ_ONLY_RELATIONS` | `plugin_api.rs:1420-1530`, `44-60` | соответствует |
| AST-валидация: только SELECT/WITH, запрет `?`/`$N`/`;`/`FOR UPDATE`/рекурсивных CTE | `plugin_api.rs:1950-2110` | соответствует |
| Обязательный `project_id`-фильтр для core-отношений | `plugin_api.rs:2030-2105` | см. Н-01/Н-02 |
| Биндинг `:name` → плейсхолдеры диалекта | `plugin_api.rs:2770-2820` | соответствует |
| Компиляция схем (`validation`, `mapping`, `conflict_key`, transforms) | `plugin_api.rs:450-620` | соответствует |
| Маппер модели: JSON Schema → bind-план, `System`/`Context`-источники | `plugin_api.rs:1204-1330` | соответствует, см. Н-04 |
| Upsert по `conflict_key` на 3 диалектах | `plugin_api.rs:1330-1420` (`append_conflict_clause`) | см. Н-03 |
| `config_get` с `defaults/sources/chats/projects` и deep-merge | `plugins.rs:782-846` | соответствует |
| Валидация `config.schema.json` при загрузке и при каждом `config_get` | `plugins.rs:847-897` | соответствует |

## Находки

| # | Серьёзность | Где | Суть | Рекомендация |
|---|---|---|---|---|
| Н-01 | Средняя (функциональная) | `plugin_api.rs:44-60` + `2030-2052` | `CORE_READ_ONLY_RELATIONS` содержит `chats`, `events`, `files`, `sources`, `participants`, `chat_participants`, `attachments`, `reactions`, `mentions` — у них **нет** колонки `project_id`. Правило «core-отношение требует `WHERE project_id = :project_id`» делает прямой SELECT по ним невозможным (ошибка «no such column» на уровне SQL, а не внятный `ScopeViolation`). Реально читаются только `messages` (и link-таблицы `project_*`), остальные — лишь через join с `messages`. | Либо ввести таблицу-«мостик» (`project_chats`-join) как официальный способ, либо добавить в валидатор отдельные правила для таблиц без `project_id` (require `EXISTS (SELECT 1 FROM project_chats …)`), либо сузить список read-only до реально доступного и задокументировать. |
| Н-02 | Низкая | `plugin_api.rs:2069-2105` | Проверка `expr_has_project_filter` — синтаксическая: достаточно, чтобы в `AND`-дереве был один конъюнкт `project_id = :project_id`. Она не проверяет, что фильтр относится к **каждому** core-отношению запроса (например, `FROM messages m, attachments a WHERE m.project_id = :project_id` — `attachments` не ограничен, но утечки нет, т.к. join по event_id). Правило корректно только при аккуратном SQL плагина; это «контракт на честность», а не защита. | Явно описать в документации API: «фильтр обязателен, но семантику соединений контролирует автор плагина»; для `attachments`/`reactions` добавить проверку, что они соединены с `messages` по `event_id`. |
| Н-03 | Низкая (диалект) | `plugin_api.rs:1330-1420` | `append_conflict_clause` для MySQL использует `ON DUPLICATE KEY UPDATE`, т.е. конфликт по **любому** уникальному ключу таблицы срабатывает как «наша» строка. Если у плагина несколько уникальных индексов, upsert может обновить не ту строку. | Задокументировать требование «один уникальный ключ на таблицу-цель» (или проверять его при компиляции схемы по `schema.on_conflict`). |
| Н-04 | Низкая | `plugin_api.rs:1255-1290` | `ValueSource::Context` для отсутствующего ключа даёт `Value::Null` и ошибку только если колонка `required`. Для `NOT NULL`-колонки без `required: true` ошибка придёт из БД (`MissingRequired` vs `Database`) — разные типы ошибок, разное поведение ретраев в очереди (см. аудит 13). | При компиляции схемы требовать `required: true` для всех колонок, объявленных `NOT NULL` в `tables`-манифесте (или проверять схему БД). |
| Н-05 | Низкая (GoF-стиль) | `plugin_api.rs:770-800` (`coerce_value`) | Приведение типов различается по диалектам неявно: bool → 0/1 на SQLite/MySQL, `true/false` на PG; `json_encode` кладёт строку JSON в TEXT. Плагин, написанный под SQLite, может «сломаться» на PG без внятной ошибки. | Табличный тест «тип × диалект» и явное описание в доке API. |
| Н-06 | Средняя (DoS) | `plugin_api.rs:2760-2820` | `query` выполняет `fetch_all` **без лимита строк и без statement timeout**: плагин (или ошибка в его SQL) может вытянуть весь `messages` в память процесса и держать соединение из пула 2–5 на неопределённое время. В MCP-инструментах caps есть, здесь — нет. | Добавить `QueryScope::max_rows` (например, 10 000) с явной ошибкой при превышении и `SET LOCAL statement_timeout` на PG / `MAX_EXECUTION_TIME` на MySQL. |
| Н-07 | Низкая | `plugins.rs:782-846` | `config_get` перечитывает и валидирует `config.yaml` с диска **на каждый вызов** (`fs::read_to_string` синхронно). Если он вызывается из async-пути (AI-очередь, hook), это блокирующий I/O на горячем пути. | Кешировать разобранный+валидированный конфиг по (path, mtime) или грузить при загрузке плагина и передавать `Arc<Value>`. |
| Н-08 | Замечание | `plugin_api.rs` | 11 unit-тестов на 2200 строк — в основном на валидатор; `map_model`/`coerce_value`/`append_conflict_clause` покрыты только интеграционно (`core/tests/plugin_mapper.rs`, 15). | Добавить unit-тесты на «тип × диалект» и на upsert-клаузу. |

## Сильные стороны

- Валидация запросов идёт по **AST** `sqlparser`, а не по regex: комментарии, вложенные SELECT'ы, UNION, CTE и `SELECT INTO` обрабатываются явно.
- Запрет `?`/`$N` закрывает подмену порядка биндов; параметры передаются отдельным словарём `:name`.
- `:project_id` нельзя переопределить из параметров запроса: `QueryScope` хранит доверенное значение, а конфликт с params ловится отдельной ошибкой (`plugin_api.rs:1511`).
- Маппер не позволяет модели выбирать таблицу/колонки: SQL собирается из скомпилированной схемы, значения — только bind.
- `BTreeMap` для `mapping` даёт детерминированный порядок колонок и стабильный SQL-текст (кэш prepared statements не «мусорится»).
- Понятные типизированные ошибки (`SchemaValidation`, `ContextMissing`, `TypeMismatch`) — очередь может различать «ретраить» и «сразу failed».

## Чем покрыто

`core/src/plugin_api.rs` — 11 unit-тестов (валидатор: JOIN/UNION/подзапросы/`FOR UPDATE`/CTE), `core/tests/plugin_mapper.rs` — 15 интеграционных (маппинг, конфликты, трансформы, `config_get`, на 3 СУБД).

## Пробелы проверки

- Реальная эксфильтрация через «правильный» `project_id`-фильтр + join не проверялась атакующим тестом; вывод о безопасности основан на чтении AST-правил.
- MySQL-путь `ON DUPLICATE KEY UPDATE` не прогонялся.

## Приоритетные действия

1. Н-06 — лимит строк и statement timeout (это защита ядра от плагина, а не наоборот).
2. Н-01 — привести контракт `CORE_READ_ONLY_RELATIONS` в соответствие с фактом.
3. Н-04/Н-05 — согласовать типы/required со схемой БД.
4. Н-07 — кеш `config_get`.
