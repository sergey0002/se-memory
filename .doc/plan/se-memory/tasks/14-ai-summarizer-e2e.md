# 14 — Плагин ai_summarizer end-to-end

**Этап:** M3 · **Порядок:** 14 · **Зависит от:** 11, 13 · **Блокирует:** 27 · **Закрывает:** критерий M3

## Цель

Первый настоящий AI-плагин по образцу §10.5/§11.3 ТЗ: суммаризация чатов батчами через очередь и mapper, без единой строчки «ручного» SQL в плагине.

## Вход

- ТЗ §10.4 (пример схемы), §10.5 (config.yaml плагина), §11.3 (preprocessors), FR-5.3; задачи 11 (формат плагина), 13 (очередь)

## Работы

- [ ] Директория `plugins/ai_summarizer/`: manifest (hook post_commit на `message.created`, `on_error: continue`, `requires_modules: [ai]`), миграции (`ai_summarizer_summaries`, `ai_summarizer_chat_state`), `config.yaml` по §10.5 (defaults/mode/batch/min_text_length, per-source/per-project overrides)
- [ ] `preprocessors/summarize/prompt.md`: системная инструкция + плейсхолдеры + жёсткое требование JSON-ответа по схеме + few-shot пример
- [ ] `preprocessors/hook/message.created.yaml`: условие (`chat.type in [group,channel] and len(text_body) >= min_text_length`), режим `batch` с параметрами из конфига плагина
- [ ] `schemas/summaries.yaml` по §10.4 как есть: validation (summary/message_count/topics), mapping, `chat_id`/`project_id`/`window_start` — из контекста задачи
- [ ] Прогон на фикстурах: поток сообщений через sink-fixture (задача 05) с мок-endpoint, настроенным как в тесте 12, плюс один ручной прогон на реальном локальном endpoint из конфига узла (если задан)

## Не входит

MCP-tools плагина (16), knowledge-граф (27), семантика (24).

## Приёмка

- [ ] Батч коротких сообщений ниже `min_text_length` не создаёт AI-задач; длинный чат создаёт батч-задачу и строку в `ai_summarizer_summaries`
- [ ] Рестарт ядра посреди батча не теряет задачу (наследует проверку 13)
- [ ] Ответ модели с подменёнными chat_id/project_id не влияет на запись: значения из контекста
- [ ] Невалидный JSON от модели → retry → failed + лог (критерий M3 ТЗ)

## Проверка

```bash
cargo test --quiet --test ai_summarizer
grep "plugin=ai_summarizer" logs/app.log
```
