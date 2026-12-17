# 16 — Проекты, статистика вклада, реестр plugin MCP-tools

**Этап:** M4 · **Порядок:** 16 · **Зависит от:** 09, 15 · **Блокирует:** 24, 26, 27 · **Закрывает:** критерий M4

## Цель

Проектная фильтрация поверх core tools, `get_project_stats` (§13.2) и механизм регистрации декларативных read-only MCP-tools плагинов из manifest (§10.1).

## Вход

- ТЗ §13.2, §15 (`get_project_stats`, plugin tools), FR-3.5; таблицы проектов из задачи 03; manifest из задачи 09

## Работы

- [x] Привязка к проектам: источники/чаты/участники ↔ project_* (many-to-many); fast-path — денормализованный `messages.project_id` только при единственной привязке, multi-project — JOIN через `project_chats`. Пересчёт обязателен (аудит B4): при добавлении чату второй привязки (хук `project.assigned`) все его `messages.project_id` обнуляются одной UPDATE-транзакцией, при снятии лишней привязки обратно — заполняются единственным оставшимся проектом; «быстрый» путь не должен врать после смены привязок — `core/src/projects.rs::ProjectRepository::{assign,unassign}_{chat,source,participant}` + `recalculate_chat_messages[_in_tx]`; `HookEngine::dispatch_pre_commit` пересчитывает по `project.assigned` до подписчиков; `repo::list_messages` переведён на `EXISTS project_chats`
- [x] `project_id`-фильтр во всех core tools из задачи 15, где предусмотрен параметром; без фильтра — прежнее поведение — `list_sources`/`list_chats`/`get_messages`/`search_messages` уже фильтровали в 15; добавлен опциональный `project_id` в `get_context`, `get_thread`, `list_participants`, `get_chat_info`, `get_coverage`; `list_sources` фильтрует через `project_sources`; `list_chats`/`get_messages`/`search_messages`/`get_context`/`get_thread`/`list_participants`/`get_chat_info` — через `project_chats`; `get_coverage` чаты — через `project_chats`, джобы — через чат проекта или `project_sources`-fallback для job без `chat_id`; multi-project-safe, deleted исключены, курсоры/лимиты не затронуты
- [x] `get_project_stats(project_id, from?, to?)`: SQL из §13.2 с диалектной функцией длины в **символах** (аудит X-S8: PG/SQLite `length(text)` = символы, MySQL `LENGTH()` = байты — используем `CHAR_LENGTH` на MySQL; метрика называется `chars`) (сообщения/символы/первое-последнее по участникам), только не удалённые; топ-чаты по активности — `mcp::tools::get_project_stats` + `mcp::store::get_project_stats` (11-й core tool, `{project_id, totals, participants, top_chats}`, top_chats ≤ 10, `from`/`to` включительно)
- [x] Реестр plugin-tools: `mcp_tools` из manifest → декларативный обработчик (`mcp/<tool>.yaml`: SQL-шаблон + параметры + схема ответа), исполнение **только** шаблонным движком задачи 10 (аудит A6: именованные плейсхолдеры, один SELECT, whitelist таблиц) с обязательным limit; свой синтаксис шаблонов здесь не изобретать; выгрузка при disable/uninstall плагина — `core/src/plugin_tools.rs::{load_plugin_tools,CompiledPluginTool,PluginToolRegistry}`; `TemplateQuery` расширен `placeholders()`/`has_limit()`/`limit_placeholder()`; schema-load проверяет все три диалекта, запрещает `{`/`}`/`${`-интерполяцию, требует именно `LIMIT :limit` по AST (другой placeholder/выражение/литерал отклоняются) и `limit.max`; ответ валидируется JSON Schema; имена core tools и дубли между плагинами отклоняются при load/validate и preflight install/enable/upgrade до DDL/`enabled`/хуков, регистрация registry-then-hooks атомарна, конфликт upgrade сохраняет старый tool/хуки/БД, успешный upgrade заменяет tool; реестр общий у `PluginLoader` и MCP-сервера (live list/call)
- [x] Демо-тул на примере демо-плагина (11) или ai_summarizer: например `get_summaries(chat_id, limit)` читает только свои таблицы `ai_summarizer_*` — в `plugins/demo_echo/` добавлен `mcp_tools: demo_echo_get_seen` (`mcp/demo_echo_get_seen.yaml`, `(chat_id?, limit ≤ 100)`) по whitelist-таблице `demo_echo_seen_messages`
- [x] Открытый вопрос §21.4: при объёмах, где JOIN дорог (замер на синтетике из задачи 28 позже) — зафиксировать решение «оставляем JOIN» или материализуем `message_projects`, в этом файле — решение ниже: оставляем JOIN через `project_chats`, замер на синтетике 28 позже

## Не входит

Запись привязок через UI (нет UI в v1; привязка — конфигом/прямым SQL/core API по мере надобности), обогащение статистики фактами (27).

## Приёмка

- [x] Одна фикстура проекта из двух источников (TG + импорт): `get_messages(project_id)` возвращает единую ленту; фильтр по другому проекту пуст — `core/tests/mcp_projects.rs::project_filter_builds_unified_feed_and_applies_to_all_core_tools`
- [x] `get_project_stats` совпадает с ручным SQL-подсчётом на тех же фикстурах — `core/tests/mcp_projects.rs::project_stats_match_manual_sql_with_chars_deleted_and_date_filters` (chars в символах на кириллице, deleted/date-фильтры, топ-чаты, multi-project)
- [x] Plugin-tool демо-плагина виден в `tools/list`, работает, после disable исчезает; SQL-шаблон с интерполяцией значения отклоняется при загрузке схемы — `core/tests/mcp_plugin_tools.rs` (7 тестов: list/call/disable/enable/uninstall + отказы интерполяции/limit :other/выражения/литерала/max/whitelist + семантика limit min/max/default/required + core-tool имя + дубликаты/откат install/enable/upgrade)
- [x] Агент получает контекст проекта в заданном бюджете: проверка на фикстуре — `get_context`/`get_messages` с лимитами не превышают согласованный размер ответа (критерий M4) — `bounded_context_and_messages_fit_agreed_response_budget` (фикстурный бюджет 16 КиБ, limit 5 / окно 11 сообщений)

## Проверка

```bash
cargo test --quiet --test mcp_projects --test mcp_plugin_tools
```

## Решение §21.4 (открытый вопрос о `message_projects`, 2026-12-17)

**Оставляем JOIN через `project_chats`.** Материализованная таблица
`message_projects` не вводится: проектные фильтры и `get_project_stats` ходят
авторитетным `EXISTS (SELECT 1 FROM project_chats ...)` / `JOIN project_chats`,
поэтому корректны для multi-project чатов и не зависят от ручных правок
привязок. Денормализованный `messages.project_id` остаётся только fast-path-
полем для чата с единственной привязкой и синхронно пересчитывается при
изменении `project_chats` (API `ProjectRepository` и pre-commit hook
`project.assigned`). Замер на синтетике 10M+ — в задаче 28: если JOIN станет
узким местом, вернуться к материализации отдельным решением/миграцией с
пересчётом; до замера сложность не добавляем.
