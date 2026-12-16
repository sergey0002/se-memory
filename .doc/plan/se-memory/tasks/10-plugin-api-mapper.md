# 10 — Plugin API и declarative mapper (schemas.yaml)

**Этап:** M2 · **Порядок:** 10 · **Зависит от:** 09 · **Блокирует:** 11, 12, 13

## Цель

Контракт §10.3–10.4 ТЗ: плагин не пишет SQL. Ядро даёт API (`insert_mapped`, `query`, `ai_enqueue`, `config_get`, `emit`, `log`, опционально kv/graph), а запись AI-результатов идёт через декларативную схему плагина с валидацией и параметризованным INSERT.

## Вход

- ТЗ §10.3, §10.4, FR-4.5, FR-4.6; библиотеки §18 (`jsonschema`, `jsonpath-rust`, sqlx QueryBuilder)
- Задача 09 (manifest, whitelist таблиц)

## Работы

- [ ] Трейт `PluginApi` по §10.3; скоуп доступа: свои таблицы + разрешённые core-представления, read-only, фильтр по project где применимо
- [ ] Загрузка `schemas/*.yaml`: `table`, `on_conflict` (upsert/ignore/error), `conflict_key`, секция `validation` (JSON Schema), секция `mapping` (колонка ← jsonpath | context | system + тип + transform)
- [ ] Конвейер §10.4: strip ```json fences → parse → jsonschema validate → извлечь значения → только из контекста задачи подставить идентификаторы (chat_id, project_id, event_id — **никогда из ответа модели**) → transform по whitelist (`json_encode`, `parse_iso8601`, `to_lowercase`, `sha256`, `default`, `trunc`) → проверка типов → параметризованный INSERT/UPSERT через QueryBuilder в TX задачи
- [ ] Ошибка валидации/типов → типизированная ошибка вызывающему (AI-очередь превратит в retry/failed)
- [ ] Шаблонный движок чтения `query(template, params)` (аудит A6): синтаксис — SQL с именованными плейсхолдерами `:name`; ядро транслирует их в dialect-плейсхолдеры (`?`/`$1`) и привязывает значения из `params` параметрами, интерполяции значений в SQL нет; разрешён ровно один стейтмент, первый ключевой токен — `SELECT` или `WITH`; содержащие `;` вне строковых литералов и модифицирующие стейтменты отклоняются до выполнения; таблицы — только whitelist плагина + разрешённые core-представления. Тот же движок переиспользуют plugin MCP-tools (задача 16)
- [ ] `ai_enqueue(preprocessor, input, opts)` — только постановка в очередь (реализация очереди — 13), синхронный HTTP из хука запрещён интерфейсом
- [ ] `emit("plugin.<name>.*")` — chaining через hook engine (08); `log` автоматически пишет `plugin=<name>`

## Не входит

Сама AI-очередь и клиент (12, 13), конкретные плагины (11, 14).

## Приёмка

- [ ] Тест: валидный JSON по схеме из §10.4 пишется в таблицу плагина; идентификаторы в строке берутся из контекста, подмена их в ответе модели игнорируется
- [ ] Битый JSON / лишнее поле при `additionalProperties: false` → ошибка валидации, в таблице ничего нет
- [ ] `grep` по коду плагинов-приёмок: прямого SQL в API плагина нет, только `insert_mapped`/`query`

## Проверка

```bash
cargo test --quiet --test plugin_mapper
```
