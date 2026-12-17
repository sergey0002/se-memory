# 14 — Плагин ai_summarizer end-to-end

**Этап:** M3 · **Порядок:** 14 · **Зависит от:** 11, 13 · **Блокирует:** 27 · **Закрывает:** критерий M3

## Цель

Первый настоящий AI-плагин по образцу §10.5/§11.3 ТЗ: суммаризация чатов батчами через очередь и mapper, без единой строчки «ручного» SQL в плагине.

## Вход

- ТЗ §10.4 (пример схемы), §10.5 (config.yaml плагина), §11.3 (preprocessors), FR-5.3; задачи 11 (формат плагина), 13 (очередь)

## Работы

- [x] Директория `plugins/ai_summarizer/`: manifest (hook post_commit на `message.created`, `on_error: continue`, `requires_modules: [ai]`), миграции (`ai_summarizer_summaries`, `ai_summarizer_chat_state`), `config.yaml` по §10.5 (defaults/mode/batch/min_text_length, per-source/per-project overrides) — сделано: `plugins/ai_summarizer/` (+ `config.schema.json`, `.gitignore` negation, `kind: declarative`)
- [x] `preprocessors/summarize/prompt.md`: системная инструкция + плейсхолдеры + жёсткое требование JSON-ответа по схеме + few-shot пример — сделано (`{{batch}}`/`{{message_json}}`/`{{chat}}`/`{{project}}`/`{{config}}`)
- [x] `preprocessors/hook/message.created.yaml`: условие (`chat.type in [group,channel] and len(text_body) >= min_text_length`), режим `batch` с параметрами из конфига плагина — сделано (`chat.type in ['group', 'channel'] and len(text_body) >= min_text_length`, `mode: batch`, batch/priority/model/enabled из effective config; очередь учитывает source_id и `enabled: false`)
- [x] `schemas/summaries.yaml` по §10.4 как есть: validation (summary/message_count/topics), mapping, `chat_id`/`project_id`/`window_start` — из контекста задачи — сделано (upsert по `(chat_id, window_start)`, model из контекста, `additionalProperties: false`; эхо-поля chat_id/project_id валидируются, но маппинг игнорирует)
- [ ] Прогон на фикстурах: поток сообщений через sink-fixture (задача 05) с мок-endpoint, настроенным как в тесте 12, плюс один ручной прогон на реальном локальном endpoint из конфига узла (если задан) — фикстуры/мок выполнены в `core/tests/ai_summarizer.rs` (5 тестов, SQLite + axum mock через `Ingestor`/`HookEngine`/очередь); ручной прогон на реальном локальном endpoint не выполнялся (реальный endpoint/ключ не использовались)

## Не входит

MCP-tools плагина (16), knowledge-граф (27), семантика (24).

## Приёмка

- [x] Батч коротких сообщений ниже `min_text_length` не создаёт AI-задач; длинный чат создаёт батч-задачу и строку в `ai_summarizer_summaries` — проверено `batch_flow_ingest_to_queue_to_summary_row_ignores_model_ids`
- [x] Рестарт ядра посреди батча не теряет задачу (наследует проверку 13) — проверено `restart_mid_batch_keeps_persistent_task_and_completes_once`
- [x] Ответ модели с подменёнными chat_id/project_id не влияет на запись: значения из контекста — проверено в `batch_flow_ingest_to_queue_to_summary_row_ignores_model_ids`
- [x] Невалидный JSON от модели → retry → failed + лог (критерий M3 ТЗ) — проверено `invalid_json_retries_with_backoff_then_fails_with_log_and_no_row` (+ schema-invalid в `schema_invalid_model_response_retries_then_fails_without_row`; лог `plugin=ai_summarizer`)

## Проверка

```bash
cargo test --quiet --test ai_summarizer
grep "plugin=ai_summarizer" logs/app.log
```

## Итог реализации (2026-12-17)

Реализовано в ветке `feat/14-summarizer`: declarative-плагин
`plugins/ai_summarizer/` (manifest/config/config.schema.json/migrations/
prompt.md/hook YAML/schemas/summaries.yaml/README) и минимальные доработки
`core/src/ai_queue.rs` (source-aware effective config для declarative hooks,
пропуск при `enabled: false`, batch/priority/model из effective config,
`AiScope.source` в `prepare_request`, info-лог enqueue с `plugin=`).
Проверки: `cargo test --offline --locked --test ai_summarizer` — 5 passed;
`--test ai_queue` 28, `plugin_mapper` 15, `plugins_lifecycle` 24,
`demo_plugin` 6; `cargo fmt --all -- --check`, `cargo clippy --offline
--locked --all-targets -- -D warnings`, `cargo check --offline --locked
--no-default-features` — ок. Ручной реальный endpoint не запускался.
