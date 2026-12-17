# Аудит кода: задача 11 — demo_echo (builtin-плагин)

**Дата:** 2026-12-17 · **Ветка:** `arena/5988e9aa-se-memory` (base `5c0fe72`) · **Статус задачи:** 10/10 чекбоксов.
**Метод:** статическое чтение данных плагина (`plugins/demo_echo/**`) и кода фабрик (`core/src/builtin_plugins.rs`, 152 строки); прогонов нет.

**Проверено:** `plugins/demo_echo/{manifest.yaml,config.yaml,config.schema.json,README.md,migrations/install.sql,mcp/demo_echo_get_seen.yaml}`, `core/src/builtin_plugins.rs` целиком, `core/src/plugins.rs:1048-1171` (install builtin), `core/tests/demo_plugin.rs` (6 тестов).

## Вердикт

Демо-плагин выполняет свою роль «эталонного шаблона»: манифест с объявленными таблицами, схемой конфига, pre/post-commit хуками и MCP-инструментом; исполняемый код отделён от данных и регистрируется только при наличии имени в `builtin_plugins`; конфиг читается через `config_get` (т.е. с учётом `defaults/sources/chats/projects`). Покрытие — 6 интеграционных тестов, включая rollback.

Найдено 6 замечаний, все низкой/средней важности. Самое неприятное — поставляемый `config.yaml` включает «отравляющий» текст `BOOM` в сочетании с `on_error: rollback`: включив плагин «как в репозитории», получаешь нерабочий ingest любого сообщения с этим словом и бесконечные ретраи CS-клиента.

## Что фактически реализовано

| Требование | Код/данные | Оценка |
|---|---|---|
| Манифест: builtin, semver, `core_version`, `tables`, `hooks`, `mcp_tools` | `manifest.yaml:1-23` | соответствует |
| Таблица `demo_echo_seen_messages` + миграция | `migrations/install.sql` | см. Н-01 |
| Конфиг с `defaults.fail_on_text` + схема | `config.yaml`, `config.schema.json` | соответствует |
| Pre-commit: запись в таблицу, rollback при совпадении | `builtin_plugins.rs:52-128` | соответствует, см. Н-02 |
| Post-commit: наблюдаемость (info-лог) | `builtin_plugins.rs:130-150` | соответствует |
| MCP-инструмент `demo_echo_get_seen` с clamped `limit` | `mcp/demo_echo_get_seen.yaml` | соответствует |
| Включение только через `builtin_plugins` | `plugins.rs:1050-1060` (`BuiltinNotEnabled`) | соответствует |
| Per-source/chat/project overrides | `config_get` (`plugins.rs:782`) | схема их запрещает — соответствует заявлению в README |

## Находки

| # | Серьёзность | Где | Суть | Рекомендация |
|---|---|---|---|---|
| Н-01 | Средняя | `migrations/install.sql:1-6` | У `demo_echo_seen_messages` нет PK/уникального индекса по `event_id`. Идемпотентность держится исключительно на том, что ingest не запустит хук дважды; любой повторный прогон (баг, ручной re-ingest, будущий replay) даёт дубли строк, а `get_seen` вернёт их дважды. Плагин — шаблон, его копируют. | `PRIMARY KEY (event_id)` или `UNIQUE(event_id, chat_id)`, и `INSERT ... ON CONFLICT DO NOTHING` в хендлере. |
| Н-02 | Средняя (эксплуатация) | `plugins/demo_echo/config.yaml:1-2` + `manifest.yaml` (`on_error: rollback`) | Поставляемый конфиг содержит `fail_on_text: "BOOM"`, т.е. «из коробки» плагин откатывает транзакцию любого сообщения с этим словом. В сочетании с `core_send_txns` (строка тоже откатывается) CS-клиент будет ретраить отправку бесконечно. | В `config.yaml` по умолчанию `fail_on_text: null`, а `"BOOM"` — только в README/тестах; либо явно предупреждать в README, что включение плагина ломает ingest. |
| Н-03 | Низкая | `manifest.yaml:9-10` | `requires_modules: []`, при этом плагин объявляет `mcp_tools`. При `modules.mcp: false` инструмент регистрируется в реестр, который никем не обслуживается — «плагин загружен, инструмент недоступен» без диагностики. | `requires_modules: [mcp]` (или сделать `mcp_tools` опциональными и логировать предупреждение). |
| Н-04 | Низкая | `builtin_plugins.rs:41-48` | `demo_echo_fail_on_text` читает **только** `defaults`-уровень (`config_get(...None,None,None)`), хотя `config_get` поддерживает per-chat/project override. Для builtin это осознанно (README), но контракт «builtin = только defaults» нигде не проверяется — плагин с `sources:`-секцией в конфиге молча её проигнорирует. | Логировать `warn`, если в `config.yaml` есть `sources/projects` у builtin-плагина с defaults-only-хендлером. |
| Н-05 | Низкая | `config.schema.json` | Схема запрещает `sources/projects` (`additionalProperties: false` на верхнем уровне), т.е. валидация отклонит конфиг с overrides — это хорошо, но означает, что `config_get`-ветки overrides для этого плагина мертвы. | Задокументировать в схеме (уже частично сделано через `description`) и покрыть тестом «overrides отвергаются». |
| Н-06 | Замечание | `mcp/demo_echo_get_seen.yaml` | Инструмент читает таблицу плагина без `project_id`-скоупа (что разрешено для plugin-таблиц), т.е. любой MCP-клиент с доступом к серверу видит префиксы сообщений всех проектов. Для демо это ок, но как шаблон — плохой пример. | В README подчеркнуть «для демо; в реальном плагине фильтруйте по scope», а в YAML добавить `:project_id`-пример. |

## Сильные стороны

- Разделение данных и кода (builtin) реализовано ровно как описано в аудите A1: в каталоге плагина нет исполняемых файлов, а манифест может связаться с хендлером только при явном включении в `config.yaml`.
- `config_get` отдаёт merged-конфиг, поэтому `defaults.fail_on_text` работает, и тот же механизм готов для per-chat override (проверено чтением `plugins.rs:814-830`).
- Pre-commit хендлер пишет в **ту же** транзакцию и возвращает `HookError` — откат события и записи согласован, тест на rollback есть.
- Логи post-commit содержат `plugin/hook/event_id/chat_id` — соответствует требованию «каждое событие с `plugin=`».
- MCP-инструмент ограничивает `limit` и не содержит динамического SQL.

## Чем покрыто

`core/tests/demo_plugin.rs` — 6 тестов (install builtin, rollback по `fail_on_text`, post-commit лог, MCP-инструмент, `BuiltinNotEnabled`, идемпотентность записи).

## Пробелы проверки

- Поведение «отравленного» сообщения на уровне CS-клиента (бесконечный ретрай) не воспроизводилось — вывод из кода `core_send_txns` + rollback.
- MySQL-путь вставки в таблицу плагина не прогонялся.

## Приоритетные действия

1. Н-01 — PK по `event_id` (плагин копируют как шаблон).
2. Н-02 — дефолт `fail_on_text: null`, `"BOOM"` — только в документации/тестах.
3. Н-03 — `requires_modules: [mcp]`.
