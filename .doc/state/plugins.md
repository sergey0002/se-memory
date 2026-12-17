# Plugin loader и lifecycle (задача 09, M2)

**Обновлено:** 2026-12-17, ветка `feat/16-projects-mcp` (задача 16: declarative MCP-tools/registry; demo_echo tool).
Фактическое состояние; контракт задачи — `.doc/plan/se-memory/tasks/09-plugin-loader-lifecycle.md`.

## Модель и границы безопасности

- `core/src/plugins.rs` различает `declarative`, `builtin` и
  `external_connector`. Declarative plugins — data-only директории. Builtin —
  скомпилированный Rust-модуль в `core`; каталог плагина остаётся data-only,
  а executable hook доступен только через `PluginLoader::register_builtin_handler` /
  `register_builtin_factory` и явный список `builtin_plugins` в runtime config.
  Встроенный демо-модуль `demo_echo` реализован в
  `core/src/builtin_plugins.rs` (задача 11) и регистрируется явным вызовом
  `register_builtin_plugins` из CLI (`serve`/plugin-команды) и тестов.
  `external_connector` намеренно отклоняется: процессы мостов принадлежат
  `matrix_connectors/`, не plugin loader.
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
`PluginError::InvalidSchema` при load/install/upgrade/enable до DDL. Исполнение preprocessor — задача 13; `mcp/*.yaml` валидируются и исполняются
в задаче 16 через `plugin_tools::load_plugin_tools`/`TemplateQuery` (формат:
`name`, `description`, `sql` с named `:placeholders` и обязательным bound
`LIMIT :limit`, `params` с `limit.max`, `response` JSON Schema; интерполяция
`{`/`}`/`${` и чужие таблицы отклоняются до DDL). Исходный документ `config.yaml`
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

- `PluginLoader::register_builtin_factory` (задача 11) — вариант
  `register_builtin_handler`, где фабрика получает проверенный дескриптор при
  регистрации и может прочитать validated config плагина (используется
  `demo_echo`); `register_builtin_handler` сохранён для фиксированных
  обработчиков.
- `PluginLoader` регистрирует declarative handlers как `PreprocessorBinding`,
  а builtin `handler: internal` только связывается с Rust handler, ранее
  зарегистрированным кодом. `HookEngine` получил `unregister_plugin`; `serve`
  поднимает HookEngine и регистрирует persisted enabled plugins. Отключение
  снимает подписки. `PluginLoader::with_ai_queue` подключает
  `AiQueue` к `PluginLoader::plugin_api`; declarative
  `preprocessors/hook/*.yaml` исполняются post-commit обработчиком задачи 13
  ([ai.md](ai.md)).
- MCP tools: `PluginLoader` держит `PluginToolRegistry` (общий с MCP-сервером,
  `PluginLoader::tool_registry()`/`with_tool_registry`); `install`/`enable`/
  `load_enabled`/`upgrade` компилируют `mcp_tools` и регистрируют в
  `tools/list`, `disable`/`uninstall` удаляют. `PluginLoader::mcp_tools()`
  возвращает manifest-declarations из registry. Реализация движка/валидации —
  `core/src/plugin_tools.rs`, демо-тул `demo_echo_get_seen` — [mcp.md](mcp.md).
  Имена tool, совпадающие с core tools, и дубли между плагинами отклоняются
  при load/validate (`PluginError::DuplicateMcpTool`) и на preflight
  install/enable/upgrade до DDL/изменения `core_plugins`/хуков; регистрация
  registry-then-hooks атомарна, конфликт upgrade сохраняет старый tool/хуки/БД,
  успешный upgrade заменяет tool.
- Реализованы `install-plugin <path> [--config config.yaml]`,
  `list-plugins`, `enable-plugin <name>`, `disable-plugin <name>` и
  `uninstall-plugin <name> [--purge-data]`; plugin operations используют
  выбранный config/DB. `serve` восстанавливает enabled subscriptions при
  старте; изменения отдельной CLI-командой видны серверному процессу после
  перезапуска (in-process `PluginLoader::disable` отписывает сразу).
  `backfill` и `import` остаются заглушками (exit 2).

## Демо-плагин demo_echo (задача 11, M2)

- Каталог `plugins/demo_echo/` (отслеживается в git как исключение из
  `/plugins/*` в `.gitignore`): `manifest.yaml` (`kind: builtin`, version
  `1.0.0`, `core_version: ">=0.1.0, <2.0.0"`, whitelist
  `[demo_echo_seen_messages]`, hooks `message.created` pre_commit/internal с
  `on_error: rollback` и post_commit/internal, `config_schema:
  config.schema.json`, `mcp_tools: [{name: demo_echo_get_seen, handler:
  mcp/demo_echo_get_seen.yaml}]`), `config.yaml` (`defaults.fail_on_text:
  "BOOM"`) и `config.schema.json` (defaults-only: per-source/chat/project
  overrides не поддерживаются и отклоняются схемой), `mcp/demo_echo_get_seen.yaml`
  (declarative read-only SELECT по `demo_echo_seen_messages` с `chat_id?` и
  `limit ≤ 100`),
  `migrations/install.sql` (таблица `demo_echo_seen_messages(event_id,
  chat_id, text_prefix, created_at)`) / `uninstall.sql` (`DROP TABLE IF EXISTS
  demo_echo_seen_messages`) и `README.md`. Каталог остаётся data-only.
- Хендлеры скомпилированы в `core/src/builtin_plugins.rs`:
  `DemoEchoPreCommit` в `message.created` pre_commit вставляет параметризованным
  SQL (SQLite/PostgreSQL/MySQL ветки `HookTx`) строку `(event_id, chat_id,
  text_prefix, created_at)` в той же TX батча; `text_prefix` — первые 64
  символа `text_body`, `created_at` — RFC3339 UTC. Если `text_body` совпадает
  с `fail_on_text` из валидированного конфига плагина, хендлер возвращает
  `HookError`; manifest `on_error: rollback` откатывает весь батч ingest (в
  т.ч. `ingest_send`), `core_hook_failures` получает запись `plugin=demo_echo`,
  `rolled_back=true`, в лог пишется `plugin=demo_echo hook=message.created ...
  rolled_back=true`. `DemoEchoPostCommit` после commit пишет
  `plugin=demo_echo hook=message.created event_id=... chat_id=...`.
- Регистрация builtin: `register_builtin_plugins(&mut PluginLoader)` вызывается
  в `cli::serve` перед `load_enabled` и в `run_plugin_command` для
  `install-plugin`/`enable`/`disable`/`uninstall`; `load_enabled` и `install`
  подключают подписки только если плагин установлен/enabled и
  `config.builtin_plugins` содержит `demo_echo` (иначе
  `PluginError::BuiltinNotEnabled`). В корневом `config.yaml` opt-in
  `builtin_plugins: [demo_echo]`; `AppConfig::default()` остаётся без opt-in.
- Установка/удаление: `install-plugin <path>` валидирует manifest/config/SQL и
  выполняет миграции + `core_plugins`/`core_plugin_migrations` (schema_version
  1) + подписки; `uninstall-plugin demo_echo` выполняет `uninstall.sql`
  (удаляет только `demo_echo_seen_messages`), чистит metadata и снимает
  подписки; повторная установка создаёт чистую пустую таблицу. `install.sql`
  использует portable `TEXT`-колонки; MySQL DDL implicit commit — общее
  ограничение lifecycle.

## Проверки и не входит

`core/tests/plugins_lifecycle.rs` проверяет на SQLite manifest/name/unknown
fields, semver/dependency order/cycle/module layers, AST prefix whitelist
(включая CTAS/LIKE/CLONE/table rename), executable file rejection, config
schema/overrides, install/idempotency/DB metadata, upgrade/dependency/checksum,
enabled dependency protection, hook unsubscribe, builtin opt-in, uninstall и
сохранность чужих/не удаляемых без purge таблиц. `tests/cli.rs` проверяет
install и list на временном config/DB. `core/tests/demo_plugin.rs` (6 тестов,
SQLite) проверяет `plugins/demo_echo`: manifest/pre+post hooks, builtin opt-in
(`BuiltinNotEnabled` для install и `load_enabled` без `builtin_plugins`,
восстановление подписок с opt-in), install → ingest/ingest_send → строка в
`demo_echo_seen_messages` (включая обрезку `text_prefix` до 64 символов) и
post-commit-строка лога `plugin=demo_echo hook=message.created`, `BOOM` →
rollback всего батча (`events=0`), `core_hook_failures rolled_back=true` и
лог с `plugin=demo_echo` (включая сценарий через `ingest_send`), uninstall
удаляет только таблицу плагина (чужая таблица цела), снимает хуки и
повторная установка чистая.
PostgreSQL/MySQL plugin lifecycle пока не имеют отдельных env-gated smoke
тестов; MySQL implicit commit отмечен выше.

Покрытие LLVM после review-изменений не пересчитывалось; PostgreSQL/MySQL
lifecycle branches требуют env-gated стендов.

Plugin API/mapper реализован задачей 10 (`PluginLoader::plugin_api`, см.
[plugin-api.md](plugin-api.md)); declarative plugin MCP-tools и registry
реализованы задачей 16 (`core/src/plugin_tools.rs`, см. [mcp.md](mcp.md)).
Демо-плагин `demo_echo` реализован задачей 11 (выше) и получил tool
`demo_echo_get_seen` в задаче 16. Не реализованы: AI preprocessor execution —
задача 13. `matrix_connectors/` остаётся отдельной системой процессов.
