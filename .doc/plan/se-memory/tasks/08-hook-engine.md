# 08 — Hook engine: фазы, rollback/continue, аудит

**Этап:** M2 · **Порядок:** 8 · **Зависит от:** 04 · **Блокирует:** 09, 11

## Цель

Диспетчер системных хуков §9 ТЗ поверх интерфейса из задачи 04: две фазы, семантика ошибок `rollback` (default) / `continue`, таймаут pre_commit, запись в `core_hook_failures`, лог с полем плагина.

## Вход

- ТЗ §9 целиком, FR-4.3, FR-7; задача 04 (границы TX в ingest)

## Работы

- [x] Реестр подписчиков: событие → список хендлеров (плагин, фаза, on_error, таймаут); контакт с реестром плагинов — регистрация из loader (09), здесь — API регистрации. Виды хендлеров (аудит A1): **internal** — Rust-код builtin-плагинов, скомпилированных в `core` (регистрируются кодом); **preprocessor** — декларативные AI-привязки из `preprocessors/hook/*.yaml` (исполняет очередь задачи 13, не диспетчер напрямую); произвольный код из директорий плагинов не исполняется
- [x] Зарезервировать системный хук `approval.required` (источник «Бесконечная память» §4.3): payload `{session_id?, action, resource, actor, plugin}`; в v1 — только точка эмиссии и возможность fail-closed отказа для вызвавшего плагина, без UI/воркфлоу одобрения (потенциальные подписчики `dangerous_commands`/`external_send`/`jira_write`/`git_push` — позже)
- [x] Хуки §9.1: `source.created`, `chat.created`, `message.created` (pre+post), `message.updated`, `message.deleted`, `attachment.stored`, `backfill.progress/completed`, `project.assigned`, `plugin.installed/removed`, `plugin.<name>.*`
- [x] Payload — JSON по таблице §9.1; порядок подписчиков произвольный (не документировать как контракт)
- [x] pre_commit: только быстрые DB-операции через API ядра; обработчик не имеет доступа к AI-вызову (разделение интерфейсов), таймаут 100 мс из конфига `hooks.pre_commit_timeout_ms`
- [x] on_error rollback: ошибка → откат TX батча → `core_hook_failures(rolled_back=true)` + лог + проброс наверх (sink ответит 500); continue → лог + аудит (`rolled_back=false`), коммит продолжается
- [x] post_commit: асинхронно вне TX, ошибка не откатывает, уходит в retry/логику вызывающего (AI-очередь — задача 13)

## Не входит

Manifest/lifecycle плагинов (09), AI-enqueue реализация (10/13) — здесь только точка вызова.

## Приёмка

- [x] Тест: хук с `rollback`, бросающий ошибку, откатывает весь батч; с `continue` — батч коммитится, обе ситуации видны в `core_hook_failures` и `grep plugin=` в логе
- [x] Превышение таймаута 100 мс в pre_commit обрабатывается как ошибка по on_error
- [x] Хук не может вызвать AI-API из pre_commit на уровне типов/доступа

**Заметка о реализации:** `HookEngine` реализует `HookDispatcher`; rollback-аудит записывается отдельным pool после явного rollback. `approval.required` имеет fail-closed API без UI. Retry post-commit, Plugin loader/manifest lifecycle (09) и исполнение AI-preprocessors (13) остаются вне этой задачи.

## Проверка

```bash
cargo test --quiet --test hooks
```
