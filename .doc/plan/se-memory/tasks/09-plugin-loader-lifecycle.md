# 09 — Plugin loader и жизненный цикл

**Этап:** M2 · **Порядок:** 9 · **Зависит от:** 02, 08 · **Блокирует:** 10, 16, 26

## Цель

Загрузка плагинов-директорий по §10.1–10.2 ТЗ: manifest, проверка совместимости, prefix-guard миграций, install/upgrade/disable/uninstall с учётом в `core_plugins`.

## Вход

- ТЗ §10.1, §10.2, §19 (безопасность плагинов), FR-4.1, FR-4.2, FR-4.7

## Работы

- [x] Виды плагинов (аудит A1, решение фиксируется здесь): **(а) declarative** — директория с манифестом, промптами, схемами, YAML-конфигами, без исполняемого кода (AI-плагины вида ai_summarizer); **(б) builtin** — Rust-модуль, скомпилированный в `core`, его манифест только включает/настраивает и декларирует таблицы/хуки; **(в) external connectors** — отдельные процессы в `matrix_connectors/` (mautrix), плагинами ядра не являются. Loader обязан отклонять исполняемый код внутри (а) и не включать (б) без явного флага в конфиге — `PluginKind`, data-only guard, code registration + `builtin_plugins`.
- [x] Парсинг `plugins/<name>/manifest.yaml`: name, version, `core_version` (semver range), `requires_modules`, `depends_on`, hooks, whitelist таблиц, `mcp_tools`, `config_schema` — `core/src/plugins.rs`.
- [x] Проверки при загрузке: core_version совместима с версией ядра; зависимости разрешены (топологический порядок); требуемые модули присутствуют в обоих слоях (аудит X-M8): feature скомпилирована в бинарь **и** модуль включён runtime-конфигом; ошибки различают «не скомпилировано» (пересборка с фичей) и «выключено конфигом» (включить в конфиге) — SQL-драйверы при этом всегда скомпилированы и модулями не считаются (задача 01/02) — `discover_plugins()`/M8 gates.
- [x] Prefix-guard: парсинг DDL из `migrations/install.sql` — все `CREATE TABLE[ IF NOT EXISTS]` обязаны начинаться с `<name>_` и входить в whitelist manifest; нарушение → отказ установки с причиной. Запрет DROP/ALTER чужих таблиц (аудит: парсинг — крейт `sqlparser`, обход AST только `CREATE TABLE`/`DROP TABLE`; regex допустим лишь как быстрый пре-фильтр, не как механизм решения) — sqlparser AST, whitelist применяется также к uninstall/upgrades.
- [x] Жизненный цикл: install (миграции в TX + запись `core_plugins`/`core_plugin_migrations` с checksum) → подписка хуков (08) → регистрация MCP-tools (реестр, реализация в 16) — SQLite lifecycle проверен; MCP пока registry placeholder.
- [x] Upgrade: `migrations/upgrades/NNN.sql` по `schema_version`, checksum-контроль уже применённых; disable = отписка хуков, таблицы целы; uninstall = `uninstall.sql` (только свои таблицы) + дерегистрация, флаг `--purge-data` — SQLite upgrade/checksum и uninstall проверяются тестами.
- [x] Config плагина: `config.yaml` + валидация по `config.schema.json`; per-source/per-chat overrides (§10.5) — слой чтения `config_get` в API (10) — чтение/валидация реализованы; Plugin API остаётся задачей 10.
- [x] CLI-команды: `install-plugin`, список установленных, enable/disable (§16 структура CLI) — дополнительно `uninstall-plugin`/`--purge-data`.

## Не входит

Plugin API и mapper (10), сами плагины (11, 14, 26, 27).

## Приёмка

- [x] Плагин с таблицей без префикса `<name>_` отклоняется при установке; валидный проходит install → хуки подписаны → `core_plugins` запись есть — покрыто prefix-guard/lifecycle SQLite.
- [x] Несовместимый `core_version` и отсутствующая зависимость дают явные ошибки до запуска миграций — проверки до plugin DDL.
- [x] Uninstall сносит только таблицы плагина; данные ядра не тронуты — uninstall ограничен whitelist, SQLite тест проверяет сохранность чужой таблицы.

## Проверка

```bash
cargo test --quiet --test plugins_lifecycle
cargo run --quiet -- install-plugin plugins/example_bad_prefix  # должен отказать
```
