# Plugin loader и lifecycle (задача 09, M2)

**Обновлено:** 2026-12-16, ветка `feat/10-plugin-api-mapper`.
Фактическое состояние; контракт задачи — `.doc/plan/se-memory/tasks/09-plugin-loader-lifecycle.md`.

## Модель и границы безопасности

- `core/src/plugins.rs` различает `declarative`, `builtin` и
  `external_connector`. Declarative plugins — data-only директории. Builtin —
  скомпилированный Rust-модуль в `core`; каталог плагина остаётся data-only,
  а executable hook доступен только через `PluginLoader::register_builtin_handler`
  и явный список `builtin_plugins` в runtime config. Встроенных демо-модулей
  пока нет (задача 11). `external_connector` намеренно отклоняется: процессы
  мостов принадлежат `matrix_connectors/`, не plugin loader.
- Declarative/builtin-каталоги принимают только ожидаемые manifest/config,
  SQL migrations, YAML schemas/MCP/preprocessor hooks, Markdown prompts и
  README. Symlink, executable bit, NUL/binary content, неизвестные расширения
  и файлы исполняемого кода отклоняются.
- Имя ограничено `[a-z0-9_]+`; директория должна совпадать с `manifest.name`.
  Версии читаются как semver (`semver` crate); `core_version` проверяется
  относительно `env!("CARGO_PKG_VERSION")` (сейчас `0.1.0`).
- `requires_modules` проверяется по двум независимым слоям:
  `bootstrap::compiled_modules()` и runtime config (`ai.enabled` либо
  `modules.<name>`). Ошибки отдельно предлагают пересборку с Cargo feature
  или включение runtime-настройки. SQL-драйверы не являются модулями.
- `discover_plugins()` проверяет совместимость/модули/зависимости и возвращает
  топологический порядок; отсутствующая зависимость и цикл дают отдельные
  ошибки. Установка и upgrade требуют, чтобы зависимости уже были
  зарегистрированы в `core_plugins`; enable требует, чтобы каждая зависимость
  была установлена и включена. Установленные зависимости плагинов хранятся в
  `core_plugin_dependencies` (миграция
  `core/migrations/common/0002_common_plugin_dependencies.sql`). Disable и
  uninstall отклоняются, пока на плагин ссылается другой установленный
  включённый плагин; ссылки от отключённых плагинов не блокируют операции.

## Manifest и каталог

Поддерживаются `name`, semver `version`, `description`, `kind`, semver range
`core_version`, `requires_modules`, `depends_on`, `hooks` (`event`, `phase`,
`on_error`, `handler`), таблицы-whitelist, `mcp_tools` (`name`, `handler`) и
`config_schema`. Manifest и вложенные hook/MCP-структуры запрещают неизвестные
поля, поэтому опечатки в ключах не игнорируются. Таблицы обязаны иметь префикс
`<name>_`, быть SQL identifiers и быть уникальны.

Структурно declarative plugin может содержать:

```text
manifest.yaml
config.yaml
config.schema.json
migrations/install.sql
migrations/uninstall.sql
migrations/upgrades/NNN.sql
preprocessors/**/{prompt.md,*.yaml}
schemas/*.yaml
mcp/*.yaml
README.md
```

YAML preprocessors/schemas/MCP читаются и синтаксически проверяются;
`schemas/*.yaml` дополнительно валидируются и компилируются как declarative
mapper-схемы (`validate_plugin_schemas` из задачи 10): невалидная схема
(prefix/whitelist/тип/transform/JSON Schema/conflict_key) даёт
`PluginError::InvalidSchema` при load/install/upgrade/enable до DDL. Исполнение
preprocessor/MCP — задачи 13/16. Исходный документ `config.yaml`
валидируется по `config.schema.json` через `jsonschema` 0.29 (без HTTP/file
resolver features); схема должна описывать и структуру overrides. `config_get()`
объединяет defaults, source, chat wildcard, chat-specific и project overrides,
но каждый effective-смерженный контекст отдельно по схеме не валидируется.

## Prefix guard и миграции

- DDL разбирается AST `sqlparser` 0.53 (`GenericDialect`), не regex.
  Разрешены только `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` и
  `CREATE INDEX`; каждый затронутый table должен быть и с `<name>_` prefix,
  и в manifest whitelist. Индексы также получают plugin prefix. Qualified
  object names, `CREATE TABLE AS SELECT`, `LIKE`, `CLONE`, операции смены/
  обмена таблиц (`ALTER TABLE ... RENAME`/`SWAP`) и прочие SQL statements
  (включая DDL/procedural statements) отклоняются.
- Установка валидирует manifest, core semver, module gates, зависимости,
  handlers, config и все SQL до plugin DDL. `install.sql` выполняется вместе
  с `core_plugins`/`core_plugin_migrations` записью и SHA-256 checksum;
  начальный `schema_version` равен 1 при наличии install migration, иначе 0.
- Upgrade до миграций проверяет совместимость, установленные зависимости,
  builtin opt-in, handlers, config и файлы. Он применяет последовательные
  `NNN.sql` начиная с `schema_version + 1`, фиксирует checksum и обновляет
  версию схемы и `config_hash` по текущему `config.yaml`. Изменённый или
  удалённый файл уже применённой миграции даёт `ChecksumMismatch`.
- SQLite/PostgreSQL migrations запускаются в транзакции. MySQL DDL имеет
  implicit commit: metadata пишется после успешного SQL, но DDL не обещает
  rollback.
- Повторная установка уже установленного имени выдаёт `AlreadyInstalled`.
  Disable выставляет `enabled=false`, снимает in-process hooks/MCP metadata,
  таблицы не меняет. Uninstall выполняет только проверенный `uninstall.sql`;
  без него таблицы сохраняются, кроме явного `--purge-data`. Metadata удаляется
  транзакционно вместе с teardown там, где это поддерживает backend.

## Hooks, MCP и CLI

- `PluginLoader` регистрирует declarative handlers как `PreprocessorBinding`
  (метаданные для будущего AI queue), а builtin `handler: internal` только
  связывается с Rust handler, ранее зарегистрированным кодом. `HookEngine`
  получил `unregister_plugin`; `serve` поднимает HookEngine и регистрирует
  persisted enabled plugins. Отключение снимает подписки.
- MCP tool declarations доступны в in-memory `PluginLoader::mcp_tools()` как
  registry placeholder. Реальная регистрация/исполнение — задача 16.
- Реализованы `install-plugin <path> [--config config.yaml]`,
  `list-plugins`, `enable-plugin <name>`, `disable-plugin <name>` и
  `uninstall-plugin <name> [--purge-data]`; plugin operations используют
  выбранный config/DB. `serve` восстанавливает enabled subscriptions при
  старте; изменения отдельной CLI-командой видны серверному процессу после
  перезапуска (in-process `PluginLoader::disable` отписывает сразу).
  `backfill` и `import` остаются заглушками (exit 2).

## Проверки и не входит

`core/tests/plugins_lifecycle.rs` проверяет на SQLite manifest/name/unknown
fields, semver/dependency order/cycle/module layers, AST prefix whitelist
(включая CTAS/LIKE/CLONE/table rename), executable file rejection, config
schema/overrides, install/idempotency/DB metadata, upgrade/dependency/checksum,
enabled dependency protection, hook unsubscribe, builtin opt-in, uninstall и
сохранность чужих/не удаляемых без purge таблиц. `tests/cli.rs` проверяет
install и list на временном config/DB.
PostgreSQL/MySQL plugin lifecycle пока не имеют отдельных env-gated smoke
тестов; MySQL implicit commit отмечен выше.

Покрытие LLVM после review-изменений не пересчитывалось; PostgreSQL/MySQL
lifecycle branches требуют env-gated стендов.

Plugin API/mapper реализован задачей 10 (`PluginLoader::plugin_api`, см.
[plugin-api.md](plugin-api.md)); `describe`/`mcp_tools` остаётся registry
placeholder. Не реализованы: AI preprocessor execution — задача 13; настоящее
выполнение plugin MCP-tools — задача 16; builtin demo — задача 11. `matrix_connectors/` остаётся отдельной системой процессов.
