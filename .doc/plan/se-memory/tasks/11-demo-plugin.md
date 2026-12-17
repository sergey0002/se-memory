# 11 — Демо-плагин (приёмка M2)

**Этап:** M2 · **Порядок:** 11 · **Зависит от:** 08, 09, 10 · **Блокирует:** 14, 26

## Цель

Минимальный, но настоящий плагин как эталон формата директории §10.5/§16 и доказательство механики M2: ставится миграциями, реагирует на хук, при ошибке откатывает батч.

## Вход

- ТЗ §10, §16 (структура `plugins/<name>/`), задачи 08–10

## Работы

- [x] Плагин `demo_echo` (имя префикса `demo_echo_`): `manifest.yaml`, `config.yaml` + `config.schema.json`, `migrations/install.sql`/`uninstall.sql`, `README.md` — сделано: `plugins/demo_echo/`, kind builtin, `.gitignore` разрешает демо-каталог
- [x] Таблица `demo_echo_seen_messages(event_id, chat_id, text_prefix, created_at)` — сделано в `migrations/install.sql`, удаление в `uninstall.sql`
- [x] Pre-commit хук на `message.created` (быстрый DB-handler через API ядра; вид плагина — **builtin** по задаче 09: хендлер скомпилирован в `core`, манифест только включает его и задаёт конфиг): пишет строку в свою таблицу в той же TX батча; режим ошибки из manifest: по умолчанию `rollback` — `core/src/builtin_plugins.rs`, `PluginLoader::register_builtin_factory`, rollback по manifest
- [x] Post-commit хук-запись в лог: `plugin=demo_echo hook=message.created ...` для проверки grep-фильтра — tracing-запись в `DemoEchoPostCommit`
- [x] Сценарий отказа для теста: конфиг `config.yaml: fail_on_text: "BOOM"` — сообщение с этим текстом заставляет хук упасть — `fail_on_text` читается из validated config плагина

## Не входит

AI-логика (14), MCP-tools плагина (16 — демо позже добавит свой tool как образец).

## Приёмка

- [x] `install-plugin` → тестовая транзакция (fixture из 05) → строка в `demo_echo_seen_messages` и в логе — покрыто `core/tests/demo_plugin.rs` (install + ingest/ingest_send)
- [x] Сообщение с `BOOM` → батч откачен целиком (`events` не выросло), в `core_hook_failures` запись `rolled_back=true`, в логе есть `plugin=demo_echo` — проверено тестом rollback/audit/лога
- [x] `uninstall-plugin` сносит таблицу плагина; повторная установка чиста (критерий M2 ТЗ) — проверено тестом uninstall + сохранность чужой таблицы + reinstall

## Проверка

```bash
cargo test --quiet --test demo_plugin
grep "plugin=demo_echo" logs/app.log
```
