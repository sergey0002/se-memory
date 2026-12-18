# Hook Engine (задача 08, M2)

**Обновлено:** 2026-12-16, ветка `feat/08-hook-engine`.
Фактическое состояние; контракт задачи — `.doc/plan/se-memory/tasks/08-hook-engine.md`.

## API и регистрация

- `core/src/hooks.rs` предоставляет `HookEngine`, реализующий публичный
  `ingest::HookDispatcher`. Создание: `HookEngine::new(DbPool, HooksConfig)`;
  подключение к ingest выполняется через `Ingestor::with_hooks(&pool, engine)`.
- `HookRegistration` задаёт plugin, имя события или wildcard с окончанием
  `.*`, фазу `PreCommit|PostCommit`, `on_error` и timeout. Регистрация Rust
  обработчика — `register_internal` / `register_shared`; callbacks используют
  `InternalHandler`. Порядок вызова подписчиков намеренно не является контрактом.
- `PreCommit` получает только `HookTx` и `HookEvent`: быстрые DB-операции
  разрешены, API AI/очереди нет. `PostCommit` получает событие без транзакции.
- `register_preprocessor` хранит декларативные bindings (config ref + event)
  как метаданные. Задача 13 (`ai_queue::register_declarative_hooks`, вызов в
  `serve`) регистрирует для post-commit bindings реальный обработчик,
  читающий `preprocessors/hook/*.yaml` и ставящий задачи в AI-очередь
  (pre-commit declarative AI-хуки отклоняются warn-логом); см. [ai.md](ai.md).
- Задача 09 добавила `unregister_plugin(name)` для удаления всех подписок и
  preprocessor bindings владельца. `PluginLoader` использует его при disable,
  uninstall и перед повторной регистрацией включённых manifest hooks.
- Declarative manifest hooks становятся только preprocessor metadata;
  `handler: internal` принимается лишь builtin-плагином с совпадающим
  handler/event/phase, зарегистрированным Rust-кодом. Подробности — [plugins.md](plugins.md).

## События

Подписка и общий `emit_pre_commit` / `emit_post_commit` принимают события:
`source.created`, `chat.created`, `message.created`, `message.updated`,
`message.deleted`, `attachment.stored`, `backfill.progress`,
`backfill.completed`, `project.assigned`, `plugin.installed`,
`plugin.removed`, `plugin.<name>.*` и `approval.required`.

При Matrix ingest автоматически формируются `message.created`,
`message.updated` (m.replace) и `message.deleted` (redaction) с полями payload
по §9.1: для created — event/chat/sender IDs, project IDs, тип/текст сообщения,
timestamp, reply и исходный JSON; для updated/deleted — target event ID и
время изменения. `project_ids` подгружаются из `project_chats`, если есть
подписчик на событие. Задача 16 добавила в `dispatch_pre_commit` обработку
`project.assigned`: при наличии `chat_id` в payload чат пересчитывает
`messages.project_id` (`projects::recalculate_chat_messages_in_tx`) до вызова
подписчиков в той же TX; `ProjectRepository` эмитит это событие при
assign/unassign чата/источника/участника. Задача 25 добавила фактическую эмиссию
post-commit `attachment.stored` через `HookDispatcher::post_commit_attachments`:
ingest собирает только что вставленные `attachments` в TX и после commit
передаёт в `HookEngine`, который формирует payload §9.1
`{attachment_id, event_id, sha256, disk_path, mime}` (event_id хука = event_id
вложения). Повторный ingest того же event_id вложение не вставляет и событие
не эмитит; ошибки подписчиков post-commit (в т.ч. media) ingest не ломают.
Остальные перечисленные события могут эмитить их будущие владельцы через общий
API. `emit_plugin_event` и `emit_plugin_event_pre_commit` формируют namespace
`plugin.<plugin>.<suffix>`.

`approval.required` принимает payload `{session_id?, action, resource, actor,
plugin}`. `require_approval` — fail-closed точка эмиссии: ошибка любого
подписчика отклоняет вызов независимо от `on_error`; UI и workflow одобрения
нет.

## Ошибки, timeout и аудит

- Глобальные настройки — `HooksConfig`: default timeout 100 ms и
  `default_on_error=rollback`; registration override имеет приоритет.
  Известное ограничение: тот же timeout сейчас применяется и к `post_commit`
  (по ТЗ §§9.2 он нужен для pre_commit; выделенный post-commit timeout — TODO).
- Pre-commit `rollback`: ingest явно откатывает DB transaction, после чего
  `HookDispatcher::after_rollback` пишет `core_hook_failures` через отдельный
  pool/connection. Поэтому audit row переживает rollback исходного батча.
- `continue`: failure записывается в той же транзакции с
  `rolled_back=false`, следующие обработчики продолжают выполняться, ingest
  коммитится. Ошибки и timeout содержат structured tracing fields
  `plugin=...`, `hook=...`, `event_id`, error и rolled_back.
- Ошибки post-commit не изменяют результат ingest; пишутся в лог и
  `core_hook_failures(rolled_back=false)`. Retry не входит в эту задачу.
- Ошибка DB-аудита пишется в tracing log; rollback-аудит после ошибки записи
  не может быть гарантирован без доступной БД.

## Границы

Plugin API/mapper реализован задачей 10 (см. [plugin-api.md](plugin-api.md));
его `emit` использует `HookEngine::emit_plugin_event`. AI-preprocessors через
очередь реализованы задачами 13–14 (`ai_queue`, `ai_summarizer`); не
реализованы approval UI/workflow. Произвольный
код из директорий плагинов не исполняется; executable handlers — только
скомпилированный Rust-код.

Тесты SQLite: `core/tests/hooks.rs` (17 интеграционных проверок registry/
wildcard, payload, pre/post, rollback и durable audit, continue, timeout,
approval fail-closed, plugin log field); ещё 3 unit-теста покрывают политику,
wildcard и преобразование Matrix payload.

Проверка после задачи 09: `cargo test --workspace` — 207 тестов;
`cargo test --workspace --no-default-features` — 206;
`cargo fmt --check` и `cargo clippy --all-targets -- -D warnings` успешны.
LLVM coverage `core/src/hooks.rs`: **79.49% строк, 82.36% регионов, 85.06%
функций** (instrument-coverage, unit + hooks integration). Непокрыты главным
образом PostgreSQL/MySQL branches (sqlite-only обязательные тесты), отказные
ветви DB begin/commit/audit/lock poisoning; LLVM не учитывает вызовы внутри
tracing macro expansions, хотя проверка лога подтверждает `plugin=` и
`rolled_back=true`. PG/MySQL-ветви SQL в `hooks.rs` пока не имеют env-gated
smoke в `core/tests/hooks.rs` — это известный пробел, CI-проверка этих ветвей
не выполняется. Дополнительно не покрыты отдельными тестами: timeout→rollback,
`plugin=` для `continue` и payload `approval.required`.

## Knowledge extractor hook (задача 27)

- `plugins/knowledge_extractor/manifest.yaml` подписан на `message.created`
  (post_commit, `on_error: continue`, declarative preprocessor binding →
  `preprocessors/hook/message.created.yaml`); `serve`/`load_enabled` передаёт
  binding в `register_declarative_hooks`, который регистрирует
  `DeclarativeHookHandler` в `HookEngine`; disable/uninstall снимает
  подписку (`unregister_plugin`). Condition очереди
  `len(project_ids) > 0 and len(text_body) >= min_text_length`; `project_ids`
  гидрируется из `project_chats` существующим post-commit механизмом
  `hydrate_project_ids`. Подробности — [knowledge-extractor.md](
  knowledge-extractor.md).
