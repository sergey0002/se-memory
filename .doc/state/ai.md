# AI-клиент и prompt pipeline (задача 12, M3)

**Обновлено:** 2026-12-17, ветка `feat/12-ai-client`.
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/12-ai-config-client.md`
и ТЗ §11.1/§11.2 (FR-5.1/FR-5.4). Очередь/воркеры (13), конкретный плагин
`ai_summarizer` (14), dedup/cache/retry/rate-limit в клиент не входят.

## Feature flag и зависимости

- Код модуля — `core/src/ai.rs`, включается только Cargo-фичей `ai`
  (`#[cfg(feature = "ai")] pub mod ai;` в `core/src/lib.rs`); типы также
  реэкспортируются из корня `se_memory_core` под `cfg(feature = "ai")`.
- `core/Cargo.toml`: `ai = ["dep:reqwest"]`. Зависимость `reqwest 0.13`
  объявлена `optional = true`, `default-features = false`, `features = ["json"]`:
  без TLS-стека (endpoint §11.1 локальный, HTTP) и без ML-фреймворков.
  При `--no-default-features` (и `--no-default-features --features media`)
  `reqwest` не компилируется, модуль `ai` отсутствует.
- Корневой `Cargo.toml` пробрасывает `ai = ["se-memory-core/ai"]`;
  default-набор — `ai` + `mcp`.
- `Cargo.lock` обновлён офлайн под `reqwest 0.13.5` и его транзитивные
  зависимости (`ipnet`, расширения `hyper-util` и т.п.); последующие
  проверки идут с `--offline --locked`.

## Конфиг (`config.yaml`, §11.1 / §17)

`AiConfig` (serde defaults, `Deserialize` + `Serialize`, PartialEq):
- `enabled: bool` (default `true`);
- `base_url: String` (default `http://127.0.0.1:8081/v1`);
- `api_key_env: Option<String>` (default `Some("CHATSINK_AI_KEY")`) — только
  имя env-переменной, не значение;
- `model: String` (default `qwen4-35b-a3b`);
- `request_timeout_s: u64` (default `120`);
- `json_mode: JsonMode` (`auto` default | `json_object` | `json_schema` |
  `prompt_only`, serde `snake_case`, `as_str`/`Display`/`FromStr`/`parse`);
- существующие `queue` и `cache` не менялись.

Валидация `AppConfig::validate()` дополнена `ConfigError::InvalidAi(String)`:
`ai.base_url` непустой `http://`/`https://` URL без пробелов, `ai.model`
непустой, `ai.request_timeout_s > 0`; неизвестный `json_mode` отклоняется
serde как `ConfigError::Parse`. Ошибка отображается как
`invalid config: <detail>`. `AppConfig`/его секции теперь также реализуют
`Serialize` (проверен YAML round-trip и JSON-сериализация `AiConfig`).

## Ключ и выключение AI

- `AiClient::from_config(&AiConfig, EnvLookup)` разрешает ключ только через
  `ai.api_key_env` (lookup-замыкание `config::env_lookup` в проде, карта в
  тестах). `AppConfig::ai_api_key()` сохранён как helper.
- `ai.enabled=false` → `Ok(disabled client)`, `is_enabled() == false`,
  `complete()` → `AiError::Disabled`.
- `ai.enabled=true`, но env-переменная не задана/пуста → `Ok(disabled client)`
  (не ошибка старта), `is_enabled() == false`, `complete()` →
  `AiError::Disabled`; в лог пишется явный `warn`: `plugin=core module=ai
  "AI disabled: environment variable '<NAME>' is not set"` (без значения ключа).
  `ai.enabled` сам по себе не делает клиент доступным.
- `serve` (`core/src/cli.rs`) при `cfg(feature="ai")` вызывает
  `AiClient::from_config(&config.ai, &env_lookup)` после инициализации лога:
  отсутствие ключа логируется и не роняет старт; ошибка сборки HTTP-клиента
  логируется `warn` и также не роняет старт.
- Ключ хранится приватно; `Debug` для `AiClient` печатает `[REDACTED]`.
  Ключ не попадает в логи и `Display` ошибок. Для HTTP-ошибки читается не
  более 512 байт тела, ключ заменяется на `[REDACTED]`, переводы строк
  схлопываются, фрагмент обрезается до 200 символов + `…`; успешный ответ и
  `InvalidJson` тело/контент в ошибку и лог не выводят.

## Публичный API (`se_memory_core::ai`)

- `AiRequest { prompt, payload, model, json_mode, json_schema, timeout }` —
  `new(prompt, payload, model)`, builder-методы `with_json_mode`,
  `with_json_schema`, `with_timeout`; `prompt_hash()` считает
  `sha256(rendered_prompt + payload_json + model)` (§11.2), где `payload_json`
  — компактный `serde_json::to_string(payload)`. Тройка prompt/payload/model
  доступна очереди 13 для дедупа/кэша.
- `AiResponse { json, model, prompt_hash, attempts, used_prompt_only_fallback }`
  — структурированный результат одного логического вызова (`json` — уже
  распарсенный JSON ответа модели).
- `AiClient::from_config(&AiConfig, lookup)` /
  `from_app_config(&AppConfig, lookup)` → `Result<AiClient, AiError>`;
  `is_enabled()`, `config()`, `async complete(&AiRequest) ->
  Result<AiResponse, AiError>`.
- `AiError` (Clone/PartialEq/Eq, `thiserror`): `Disabled`, `Config`, `Prompt`,
  `Timeout { timeout_ms }`, `Request`, `HttpStatus { status, excerpt }`,
  `InvalidResponse`, `InvalidJson`. `is_retryable()` — подсказка очереди
  (`InvalidJson`/`InvalidResponse`/`Request`/`Timeout`/5xx/429 — true;
  `Disabled`/`Config`/`Prompt`/прочие 4xx — false). Внутри клиента ретраев
  нет, кроме контрактного fallback для `auto`.
- `PromptContext { message_json, chat, project, batch, config }` + builder-методы
  `with_*`; `render_prompt(template, &context)` подставляет
  `{{message_json}}`, `{{chat}}`, `{{project}}`, `{{batch}}`, `{{config}}`
  (допускаются пробелы внутри скобок; строки рендерятся как есть, `null` —
  пусто, объекты/массивы/числа/булы — компактным JSON; неизвестные
  плейсхолдеры остаются как есть).
- `load_preprocessor_prompt(plugin_root, name)` читает
  `preprocessors/<name>/prompt.md` (имя проверяется на безопасный набор
  `[A-Za-z0-9_-]`; `prompt.md` принадлежит плагину).
- `resolve_ai_settings(&AiConfig, Option<&PluginDescriptor>, Option<&str>,
  AiScope<'_>) -> Result<ResolvedAiSettings, AiError>` — итоговые
  `{ model, json_mode }`. `AiScope { source, chat, project }` передаётся в
  `plugins::config_get`.
- `prepare_request(&AiConfig, &PluginDescriptor, preprocessor, &PromptContext,
  payload, AiScope<'_>) -> Result<AiRequest, AiError>` — разрешает override,
  читает/рендерит prompt, кладёт payload для `prompt_hash`.
- `strip_json_fences`, `parse_model_content` — срез фенсов ```json / ```
  (включая однострочные) и парсинг JSON; невалидный JSON → `AiError::InvalidJson`.

### Порядок override модели и json_mode

1. Preprocessor: файл в `preprocessors/<name>/` — канонически `config.yaml`,
   также поддержаны `preprocessor.yaml`, `settings.yaml`, `overrides.yaml`,
   `<name>.yaml` (и `preprocessors/<name>.yaml`); ключи `model`/`json_mode` или
   вложенный `ai.{model,json_mode}` (также `defaults.*`/`defaults.ai.*`).
2. Плагин: effective-результат `plugins::config_get(descriptor, source, chat,
   project)` из `config.yaml` (`model`/`json_mode`/`ai.*`, например
   `defaults.model` из §10.5; `null` означает «не переопределять»); если в
   effective-значении ключа нет — читается top-level `config.yaml`.
3. Ядро: `ai.model` / `ai.json_mode`.

Невалидное значение override (`json_mode` не из списка, `model` не
строка/null) → `AiError::Config`. `model` обрезается по краям; пустая строка
трактуется как отсутствие override, пустой итоговый модель → `AiError::Config`.

## HTTP-вызов (`POST {base_url}/chat/completions`)

- URL: `base_url.trim_end_matches('/') + "/chat/completions"`;
  `Authorization: Bearer <key>`; JSON-тело:
  `{"model": ..., "messages": [{"role": "user", "content": <rendered prompt>}]}`
  и при необходимости `response_format`.
- `response_format` по `json_mode`: `auto` и `json_object` →
  `{"type":"json_object"}`; `json_schema` → `{"type":"json_schema",
  "json_schema":{"name":"response","schema": <AiRequest.json_schema или
  {"type":"object"}>}}`; `prompt_only` — поле не отправляется.
- Один вызов = один запрос (или два только для fallback): при
  `json_mode=auto` и HTTP 400 на первый запрос с `response_format` клиент
  делает ровно один повтор без `response_format`; оба запроса используют тот
  же prompt/model, результат помечается `attempts=2`,
  `used_prompt_only_fallback=true`. Для `json_object`/`json_schema` 400 не
  ретраится; сетевые ошибки/таймауты/5xx не ретраятся (политика — у 13).
- Таймаут: `tokio::time::timeout` вокруг отправки + чтения ответа, по
  умолчанию `ai.request_timeout_s`, per-request override через
  `AiRequest::with_timeout(Duration)`; отмена — отменой future (tokio).
  Превышение → `AiError::Timeout { timeout_ms }`; сетевая ошибка →
  `AiError::Request`; не-2xx → `AiError::HttpStatus { status, excerpt }`.
- Разбор ответа: OpenAI-совместимый конверт, обязателен строковый
  `choices[0].message.content`; иначе `AiError::InvalidResponse`. Контент
  проходит `strip_json_fences` → `serde_json::from_str`; ошибка парсинга →
  `AiError::InvalidJson` (без содержимого ответа).
- Логи: успех — `debug` с `plugin=core module=ai model prompt_hash attempts
  prompt_only_fallback` без prompt/ответа; ошибка — `warn` с санитизированным
  `error` (см. выше); fallback — `debug`.

## Тесты и проверки

- `core/tests/ai_client.rs` (target `ai_client`, `#![cfg(feature = "ai")]`),
  **15 тестов** с локальным axum-моком на `127.0.0.1:0` (без реальной модели):
  валидный JSON + проверка пути/заголовка Authorization/model/messages/
  response_format и `prompt_hash = sha256(prompt+payload+model)`; фенсы
  ```json → успех; мусор → `InvalidJson` без утечки тела/ключа в ошибку и
  лог; override модели/json_mode препроцессора доходит до мока; приоритет
  плагина над ядром и дефолт ядра; без ключа в env `validate`/`bootstrap`
  проходят, `AiClient` disabled, явный warn с именем env, `Disabled`-ошибка;
  `ai.enabled=false`; `auto` + HTTP 400 → ровно один повтор без
  `response_format`; явный `json_object` + 400 без ретрая; HTTP 503 →
  `HttpStatus`, ключ заредактирован, excerpt обрезан; таймаут → `Timeout` и
  быстрая отмена; connection refused → `Request`; все режимы
  `response_format`; рендер всех плейсхолдеров/загрузка prompt.md/ошибки
  имени; невалидный override mode; ключ берётся только по настроенному имени
  env и не виден в `Debug`.
- Unit-тесты конфига (`core/src/config.rs`): проверены новые дефолты
  (`request_timeout_s=120`, `json_mode=auto`), парсинг/сериализация/round-trip
  `AppConfig`, валидация `InvalidAi` (URL/model/timeout) и невалидный
  `json_mode` → `Parse`.
- Фактически прогнано (общий `CARGO_TARGET_DIR=se-memory/tmp/shared-target`,
  `--offline --locked`):
  - `cargo test --offline --locked -p se-memory-core --test ai_client --test
    plugins_lifecycle` — **15 passed** (`ai_client`) + **24 passed**
    (`plugins_lifecycle`).
  - `cargo test --offline --locked -p se-memory-core --lib config::tests` —
    **39 passed** (122 filtered out).
  - `cargo test --offline --locked --test cli` (корень, default features) —
    **12 passed**, включая `serve_writes_startup_line_to_log_and_waits`:
    `serve` стартует без `CHATSINK_AI_KEY` и корректно завершается по SIGINT.
  - `cargo fmt --all -- --check` — ок.
  - `cargo clippy --offline --all-targets -- -D warnings` — ок.
  - `cargo check --offline --locked --no-default-features` — ок (reqwest не
    компилируется).
  - `cargo check --offline --locked --no-default-features --features media` — ок.
- Полный `cargo test --workspace`/coverage в этой задаче не запускались
  (по правилам AGENTS — точечные прогоны; полный прогон в CI/финале).

## Не реализовано (не выдавать за сделанное)

- Очередь AI-задач, `prompt_hash`-дедуп, кэш, rate-limit, retry/backoff,
  батчинг, воркеры и `ai_enqueue` — задача 13 (клиент делает только один
  вызов с контрактным auto-fallback).
- Плагин `ai_summarizer`/end-to-end mapper-интеграция — задача 14;
  `schemas/*.yaml` → `json_schema` для `json_mode=json_schema` автоматически
  не связываются (вызывающий передаёт `AiRequest::with_json_schema`).
- TLS/HTTPS-транспорт: `reqwest` собран без TLS-фич (endpoint §11.1
  локальный HTTP); при необходимости внешнего HTTPS — отдельное решение с
  добавлением TLS-стека.
