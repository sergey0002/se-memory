# demo_echo

Эталонный **builtin**-плагин (аудит A1, задача 11): директория плагина
содержит только данные (manifest/config/schema/миграции), а Rust-хендлеры
скомпилированы в `core` (`core/src/builtin_plugins.rs`).

## Поведение

- `pre_commit` на `message.created`: в той же транзакции батча пишет строку в
  `demo_echo_seen_messages(event_id, chat_id, text_prefix, created_at)`
  (`text_prefix` — первые 64 символа `text_body`). Если `text_body` совпадает с
  `config.yaml → defaults.fail_on_text` (по умолчанию `"BOOM"`), хендлер
  возвращает ошибку; manifest задаёт `on_error: rollback`, поэтому ingest
  откатывает весь батч, а в `core_hook_failures` появляется запись
  `rolled_back=true`.
- `post_commit` на `message.created`: пишет в лог строку
  `plugin=demo_echo hook=message.created ...` для проверки grep-фильтра.
- Конфиг `config.yaml` — **defaults-only**: builtin-хендлер читает только
  `defaults.fail_on_text`; per-source/chat/project overrides не
  поддерживаются, и `config.schema.json` их не допускает
  (`additionalProperties: false`).

## Установка и удаление

Builtin-плагины требуют явного opt-in в конфиге ядра (`config.yaml`):

```yaml
builtin_plugins: [demo_echo]
```

```bash
cargo run -- install-plugin plugins/demo_echo
cargo run -- uninstall-plugin demo_echo
```

`install-plugin` проверяет manifest, конфиг, prefix-guard миграций,
выполняет `migrations/install.sql` и подписывает хуки. `uninstall-plugin`
выполняет `migrations/uninstall.sql` (удаляет только `demo_echo_seen_messages`)
и снимает подписки; повторная установка чистая.
