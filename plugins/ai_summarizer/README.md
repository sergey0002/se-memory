# ai_summarizer

Декларативный AI-плагин (ТЗ §10.4/§10.5/§11.3, FR-5.3): суммаризирует чаты
батчами через персистентную AI-очередь и declarative mapper. В каталоге только
данные — Rust-кода и ручного SQL вне миграций/схемы нет; запись результата идёт через
схему `schemas/summaries.yaml` и `PluginApi::insert_mapped`/очередь.

## Состав

- `manifest.yaml` — `kind: declarative`, `requires_modules: [ai]`, hook
  `message.created` (`post_commit`, `on_error: continue`) →
  `preprocessors/hook/message.created.yaml`, таблицы
  `ai_summarizer_summaries` и `ai_summarizer_chat_state`.
- `config.yaml` + `config.schema.json` — defaults (`enabled`, `model: null`,
  `mode: batch`, `batch: {max_messages: 50, max_window_seconds: 3600}`,
  `min_text_length: 20`, `priority: 50`) и overrides
  `sources.<source>.chats.<chat|*>` / `projects.<project>` (порядок слияния:
  defaults → source → chat `*` → chat → project).
- `preprocessors/summarize/prompt.md` — системная инструкция, плейсхолдеры
  `{{batch}}`/`{{message_json}}`/`{{chat}}`/`{{project}}`/`{{config}}`,
  жёсткое требование JSON-ответа по схеме и few-shot пример.
- `preprocessors/hook/message.created.yaml` — условие
  `chat.type in ['group', 'channel'] and len(text_body) >= min_text_length`,
  режим `batch` (N/T берутся из effective `config.yaml`).
- `schemas/summaries.yaml` — validation (`summary`, `message_count`,
  `topics`; `additionalProperties: false`), mapping в
  `ai_summarizer_summaries`; `chat_id`, `project_id`, `window_start`, `model`
  берутся только из доверенного контекста задачи (подмена в ответе модели
  игнорируется), `created_at` — системное время. `on_conflict: upsert` по
  `(chat_id, window_start)`.
- `migrations/install.sql` / `uninstall.sql` — создание/удаление только своих
  таблиц `ai_summarizer_*` (prefix guard loader проверяет AST миграций).

## Установка и запуск

```bash
cargo run -- install-plugin plugins/ai_summarizer
cargo run -- list-plugins
```

Плагин declarative: opt-in в `builtin_plugins` не требуется. Нужны Cargo
feature `ai` (по умолчанию), `ai.enabled: true` и доступный ключ через
`ai.api_key_env` (иначе очередь не ставит задачи и `serve` не регистрирует
declarative AI-hooks). `serve` загружает enabled-плагины (`load_enabled`) и
регистрирует post-commit обработчики `register_declarative_hooks`; при ошибке
обработки post-commit задача не создаётся, событие ingest продолжается
(`on_error: continue`).

## Ограничения

- `ai_summarizer_chat_state` создаётся миграцией как состояние чата, но
  declarative-схема/код очереди его пока не обновляет.
- MCP-tools плагина (например `get_summaries`) — вне задачи 14.
- `mode` в hook YAML имеет приоритет над `mode` конфига; параметры `batch`,
  `min_text_length`, `enabled`, `priority`, `model` берутся из effective
  конфига с учётом per-source/per-chat/per-project override.
- MySQL DDL имеет implicit commit (общее ограничение lifecycle плагинов).
