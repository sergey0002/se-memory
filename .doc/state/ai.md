# AI-клиент, prompt pipeline и очередь (задачи 12–13, M3)

**Обновлено:** 2026-12-17, ветка `feat/14-summarizer` (задача 14: плагин `ai_summarizer`).
Фактическое состояние кода; контракты — `.doc/plan/se-memory/tasks/12-ai-config-client.md`
и `13-ai-queue-worker.md`, ТЗ §11.1/§11.2 (FR-5.1/FR-5.4, FR-5.2/FR-5.3).
Очередь/воркеры реализованы в задаче 13 (ниже); конкретный плагин
`ai_summarizer` реализован задачей 14 (см. ниже и [plugins.md](plugins.md));
семантические эмбеддинги (24) не входят.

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
  **15 тестов** задачи 12 с локальным axum-моком на `127.0.0.1:0` (без реальной модели):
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

## Персистентная AI-очередь и воркеры (задача 13, `core/src/ai_queue.rs`)

Модуль включается Cargo-фичей `ai` (`#[cfg(feature = "ai")] pub mod ai_queue;`);
при `--no-default-features` не компилируется. Публичные типы реэкспортированы
из корня: `AiQueue`, `AiQueueError`, `EnqueueOutcome`, `TaskRow`, `WorkerHandle`.

### Схема и миграция

`core/migrations/common/0003_common_ai_queue_queue_fields.sql` расширяет
`core_ai_tasks` переносимыми `ALTER TABLE ADD COLUMN` (SQLite/PG/MySQL):
`updated_at`, `claimed_at`, `claim_token`, `batch_key`, `model`,
`result_schema`, `mode`, `window_start` и индекс
`idx_ai_tasks_batch(batch_key, status)`.
`core/migrations/common/0004_common_ai_queue_locks.sql` (ревью задачи 13)
добавляет `active_batch_key`/`cron_key` с UNIQUE-индексами
`idx_ai_tasks_active_batch`/`idx_ai_tasks_cron_key` (NULL допускается
многократно во всех трёх СУБД) — портативные ключи-локи открытого batch-окна
и cron-окна. Типы колонок читаются/биндуются диалект-корректно: `priority`/
`attempts` — INTEGER (`i32` для PG/MySQL), `window_start` — BIGINT (`i64`),
`rolled_back` — BOOLEAN; claimed_at/created_at/updated_at/next_attempt_at —
VARCHAR. Таблицы задачи 03 (`core_ai_tasks`, `core_ai_active_dedup`,
`core_ai_cache`, `core_hook_failures`) используются как есть;
`UNIQUE(prompt_hash, status)` не создаётся (аудит A3).

### Постановка (`ai_enqueue`)

- `PluginApi::ai_enqueue(preprocessor, input, opts)` (через
  `PluginApi::with_ai_queue(Arc<AiQueue>)`; `PluginLoader::with_ai_queue`
  пробрасывает очередь в `plugin_api`; в `serve` очередь подключается
  автоматически) вызывает `AiQueue::enqueue_for_plugin`; без подключённой
  очереди/дескриптора — типизированная `ApiError::Config` (не `NotImplemented`).
- `EnqueueOpts` расширен необязательными `hook`/`schema` (serde default,
  обратная совместимость); `extra` принимает `mode`, `batch`, `cron`.
  `chat_id`/`project_id` берутся из доверенного `TaskContext`/контекста
  hook-события (ответ модели в контекст записи не попадает).
- `prompt_hash = AiRequest::prompt_hash()` = `sha256(rendered_prompt +
  payload_json + model)`; prompt/model/json_mode разрешаются
  `prepare_request`/`resolve_ai_settings` (preprocessor → plugin → core),
  `opts.model` — явный override. В `core_ai_tasks` пишутся `priority`
  (default 50), `hook`, `chat_id`, `project_id`, `payload`, `prompt_hash`,
  `status='pending'`, `attempts=0`, `next_attempt_at`, `created_at`,
  `updated_at`, `batch_key`, `model`, `result_schema`, `mode`,
  `window_start`.
- Кэш `core_ai_cache` проверяется в TX по `prompt_hash` с учётом
  `ai.cache.enabled` и `ttl_days`; hit → `insert_mapped` (через существующий
  `PluginApi` схема-маппер) и `emit plugin.<name>.result` без HTTP; повторный
  вызов возвращает id существующей done-задачи (новая строка не создаётся).
- Активный дедуп: в той же TX (SQLite `BEGIN IMMEDIATE`) проверяется
  `core_ai_active_dedup`, затем `INSERT ... ON CONFLICT (prompt_hash) DO
  NOTHING` (SQLite/PG) / `INSERT IGNORE` (MySQL); при конкурентной гонке
  проигравший откатывает свою вставку задачи и возвращает существующий
  `task_id` как `deduplicated` (без `ApiError::Db`). Строка удаляется при
  переходе в `done`/`failed`/`cancelled` (`cancel_task` снимает
  pending/running и чистит dedup).
- `ai.enabled=false` или недоступный клиент (нет ключа/не сконфигурирован):
  `enqueue_for_plugin`/`handle_hook_event` возвращают
  `AiQueueError::Ai(AiError::Disabled(...))` без вставки задач (через
  `PluginApi` — `ApiError::Config` с текстом Disabled), `tick_cron` — пустой
  список; `serve` в этом состоянии не регистрирует declarative AI-hooks и не
  стартует воркеры, поэтому pending-строки не копятся. Существующие pending-
  задачи остаются в БД до запуска с рабочим ключом.

### Воркеры, claim и shutdown

- Диалектный claim в одной TX: SQLite — `BEGIN IMMEDIATE` + `SELECT ... WHERE
  status='pending' AND next_attempt_at<=? ORDER BY priority ASC, created_at ASC
  LIMIT 1` + условный `UPDATE ... WHERE status='pending'` (rowcount 1), single
  writer сериализует; PostgreSQL/MySQL — `SELECT ... FOR UPDATE SKIP LOCKED`
  внутри TX. Одна задача не выдаётся двум воркерам (тест конкурентного
  claim).
- `AiQueueConfig::effective_workers(driver)`: SQLite использует
  `sqlite_workers` (default **1**), PG/MySQL — `workers` (default **2**).
- Все TX очереди обёрнуты в `sqlx::Transaction` (`begin_tx`: SQLite
  `pool.begin_with("BEGIN IMMEDIATE")`, PG/MySQL `pool.begin()`), поэтому
  отмена future/shutdown во время DB-операции откатывает транзакцию при drop
  и не возвращает соединение с открытой TX. Lease heartbeat обновляет
  `claimed_at` раз в `claim_timeout_s/3` (clamp 50..60000 мс) в отдельной
  задаче, пока воркер ждёт rate-limit или выполняет HTTP/mapper.
- `claim_timeout_s` default **300** (> `ai.request_timeout_s` default 120);
  `validate()` требует `claim_timeout_s > request_timeout_s`. Heartbeat
  предотвращает реквей живого долгого вызова; `requeue_expired_claims`
  возвращает в pending только реально истёкшие `running`-claims
  (`claimed_at < now - claim_timeout_s` или NULL), очищая claim-поля и
  `active_batch_key`. При `claim_lost`/cancel во время выполнения результат
  отбрасывается: mapper-запись выполняется в одной TX с проверкой
  `SELECT ... FOR UPDATE`/BK-локом claim (`lock_claim`) и условным
  `status='done'`, cache/событие не пишутся, попытка не инкрементится.
  `start_workers()`/`WorkerHandle::shutdown()` отменяют выполнение/ожидание
  rate-limit и возвращают running-задачу в pending по `claim_token`;
  `WorkerHandle::drop` также посылает shutdown (нет busy-loop при
  закрытом канале; `rx.changed() Err` трактуется как остановка).
- `run_once()` — детерминированный шаг (requeue → claim → heartbeat +
  rate-limit + execute) для тестов и воркеров.

### Rate limit, исполнение, ошибки

- Собственный async token bucket (capacity 1, refill `rate_limit_rpm/60` в
  секунду; `0` = без лимита) — документированное отклонение от `governor`
  (новая зависимость не добавлялась). Лимитер вызывается только воркером
  после claim/перед выполнением; `ai_enqueue`/post_commit хуки не ждут.
- Execution: `prepare_request` рендерит prompt → `AiClient::complete` →
  одна TX: `lock_claim` → `PluginApi::insert_mapped_in_tx(schema, table,
  response.json)` с `TaskContext` (`chat_id`/`project_id`/`model`/
  `window_start`/`task_id` из задачи/контекста, не из ответа модели) →
  условный `status='done'`, удаление dedup, замена `core_ai_cache`
  (`response` JSON) → commit → post-commit `plugin.<name>.result` через
  `PluginApi::emit`/HookEngine с payload `{task_id, plugin, preprocessor,
  hook, chat_id, project_id, prompt_hash, model, cached, result}`. Схема
  выбирается из `result_schema` или единственной схемы плагина; без схемы
  выполняется только result/cache. Cache-hit в enqueue по-прежнему пишет
  через `insert_mapped` без HTTP.
- Ошибки (`AiError`/mapper): `attempts++`; retryable и
  `attempts < max_attempts` → `status='pending'`,
  `next_attempt_at = now + min(base_s * 2^(attempts-1), max_s)`
  (`base_s=0` — немедленный retry для тестов); иначе/не-retryable →
  `status='failed'`, `finished_at`, `error`, удаление dedup, `error!`-лог с
  `plugin`, `task_id`, `preprocessor`, `attempts`, `max_attempts`, `error`;
  для hook-инициированных (`hook IS NOT NULL`) —
  `core_hook_failures(plugin, hook, event_id, error, rolled_back=false)`.
  Невалидный JSON/ошибка mapper не пишут `core_ai_cache` и таблицу плагина.

### Батчинг, cron и declarative hooks

- Режимы `per_message` (default), `batch`, `cron` из `EnqueueOpts.extra` или
  `preprocessors/hook/<hook>.yaml` (`handlers: [{preprocessor, schema,
  condition, mode, batch:{max_messages,max_window_seconds}, cron:{interval_s},
  priority, model}]`; поддерживается и краткая форма `preprocessor: ...`).
  Параметры `batch` по умолчанию из `ai.queue.batch` или plugin `config.yaml`.
- Окно `batch` **персистентно в БД**: первая задача создаётся с
  `batch_key=stable_key("batch", plugin/preprocessor/hook/chat)` (хэш 64 hex),
  `active_batch_key` (UNIQUE-лок открытого окна), `payload` = JSON-массив
  сообщений, `window_start`, `created_at`, дедлайн
  `next_attempt_at = created_at + T` (T=0 — сразу due). Последующие события
  того же чата в той же TX (SQLite `BEGIN IMMEDIATE`, PG/MySQL
  `SELECT ... FOR UPDATE`) и после рестарта находят pending-строку с
  неистёкшим окном, дописывают payload, пересчитывают `prompt_hash`/dedup,
  при `count >= N` ставят `next_attempt_at=now`; истёкшее pending-окно
  детачится (`active_batch_key=NULL`) перед открытием нового. Конкурентная
  вставка нового окна защищена UNIQUE `active_batch_key` + retry TX (5
  попыток), дубль события с тем же `event_id` в окне не добавляет повтор.
  Пропуск сообщения не происходит; состояние окна не в памяти.
- `cron`: `AiQueue::tick_cron()` сканирует зарегистрированные дескрипторы и
  `preprocessors/hook/*.yaml` с `mode: cron`; якорь — `MAX(created_at)`
  последней cron-задачи (`core_ai_tasks` `plugin/preprocessor/hook/mode='cron'`)
  в БД, новая задача создаётся при истечении `interval_s`. Окно
  резервируется уникальным `cron_key = stable_key("cron",
  plugin/preprocessor/hook/anchor)` (UNIQUE `idx_ai_tasks_cron_key` +
  проверка в TX + retry по unique violation), поэтому конкурентные
  `tick_cron()`/воркеры создают одну задачу на окно; при race возвращается
  существующая задача как deduplicated. Внешний cron-планировщик не
  подключался. Parsed hook YAML кэшируется в `AiQueue::hook_cache` (не
  читается с диска на каждой итерации), а `worker_loop` вызывает
  `tick_cron()` не чаще раза в секунду.
- `serve` вызывает `register_declarative_hooks` (post-commit подписчик на
  declarative bindings; pre-commit AI-хуки отклоняются warn-логом) и стартует
  воркеры только при `ai.enabled && client.is_enabled()` (нет ключа/disabled —
  хуки не регистрируются, enqueue отклоняется). Регистрация declarative
  AI-hooks выполняется один раз при старте `serve`; динамический
  enable/disable плагинов через CLI-команды подхватывается после перезапуска
  серверного процесса (in-process перерегистрации при lifecycle нет —
  задокументированное ограничение).
- Условия `condition` в hook YAML вычисляются минимальным безопасным
  парсером (path config/payload, `len`, `and/or/not/in`, сравнения, литералы);
  ошибка условия логируется и пропускает handler. Для `chat.*` при
  наличии `chat_id` подгружается контекст `chats`.

### Плагин ai_summarizer и доработки задачи 14

- `plugins/ai_summarizer/` — declarative AI-плагин: hook
  `preprocessors/hook/message.created.yaml` (`chat.type in ['group',
  'channel'] and len(text_body) >= min_text_length`, `mode: batch`),
  `preprocessors/summarize/prompt.md`, `schemas/summaries.yaml` (upsert в
  `ai_summarizer_summaries` по `(chat_id, window_start)`, ids из
  `TaskContext`), миграции `ai_summarizer_summaries` и
  `ai_summarizer_chat_state`, `config.yaml`/`config.schema.json` (§10.5
  defaults + per-source/chat/project overrides).
- В `core/src/ai_queue.rs` declarative hook/queue теперь учитывает
  `source_id` из `payload.chat.source_id`/`payload.source_id` при чтении
  effective-конфига плагина (`effective_plugin_config`), пропускает обработку
  при `enabled: false` в effective-конфиге, переносит `batch`/`priority`/
  `model` из effective-конфига в `EnqueueOpts` (handler YAML имеет приоритет
  для `mode`, `batch` — handler.batch, иначе config.batch), передаёт
  `AiScope.source` в `prepare_request` и пишет info-лог
  `plugin=<name> hook=<hook> preprocessor=... task_id=... "AI task enqueued"`
  (grep `plugin=ai_summarizer`). Ошибки/фатальный failed уже логируются с
  `plugin=<plugin>`.
- Тесты задачи 14: `core/tests/ai_summarizer.rs` (target `ai_summarizer`,
  5 тестов) — install/lifecycle, короткий/длинный батч через ingest+хук,
  ignore подменённых моделью ids, restart посередине batch, невалидный JSON →
  retry/backoff → failed + лог + `core_hook_failures`, schema-invalid JSON,
  group/channel/room condition и per-source/chat/project overrides. Ручной
  реальный endpoint не запускался (мок axum; реальный ключ/сеть не
  использовались).

### Конфиг

`AiQueueConfig` (serde defaults, `Serialize`/`Deserialize`): `workers` (2),
`sqlite_workers` (1), `rate_limit_rpm` (30), `max_attempts` (3),
`backoff: {base_s: 5, max_s: 300}`, `claim_timeout_s` (300),
`poll_interval_ms` (100), `batch: {max_messages: 50, max_window_seconds: 30}`.
`validate()` (`InvalidAi`) отклоняет нулевые `workers`, `sqlite_workers`,
`max_attempts`, `claim_timeout_s`, `poll_interval_ms`,
`batch.max_messages`, а также `claim_timeout_s <= ai.request_timeout_s`;
старые конфиги без новых полей валидны (дефолты). Корневой `config.yaml`
обновлён полным набором полей очереди.

### Тесты (фактически прогнано)

- `core/tests/ai_queue.rs` (target `ai_queue`, `#![cfg(feature = "ai")]`):
  **28 тестов** с локальным axum-моком на `127.0.0.1:0` (2 env-gated
  PG/MySQL smoke пропускаются без env): (a) рестарт с pending-задачами;
  (b) активный дедуп (последовательный/конкурентный) и cache-hit без HTTP;
  (c) битый JSON → retry → failed + attempts/лог/`core_hook_failures`;
  реальный backoff `next_attempt_at` и exponential/cap; non-retryable HTTP
  400 → сразу failed без ретраев; (d) атомарный claim двух воркеров и
  SQLite default workers=1; heartbeat удерживает живой claim при медленном
  HTTP (2 воркера, мок=1); claim lost/cancel во время выполнения не пишет
  mapper/cache/событие; (e) graceful shutdown и drop `WorkerHandle`
  возвращают running в pending; отмена ожидания rate-limit при shutdown;
  (f) mapper пишет из контекста (игнорирует chat_id модели) и
  `plugin.ai_test.result`; (g) персистентное batch-окно через рестарт, по
  N и по T, конкурентный batch enqueue; cron-якорь и конкурентный
  `tick_cron`; (h) token-bucket ждёт между задачами, enqueue не
  блокируется; (i) claim timeout возвращает pending; (j) ошибка не пишет
  cache/таблицу/result-событие; `opts.model`/prompt_hash; успешный retry
  после рестарта, `cancel_task`, `PluginApi::ai_enqueue` через
  `PluginLoader::with_ai_queue`, declarative hook с condition/batch;
  disabled/missing-key отклоняют enqueue без pending-строк.
- Unit-тест `ai_queue::tests::dropped_transaction_rolls_back_and_connection_is_reusable`
  проверяет rollback-on-drop `sqlx::Transaction` и повторное использование
  соединения; `config::tests` проверяет валидацию `claim_timeout_s`.
- Env-gated `postgres_queue_smoke_env_gated`/`mysql_queue_smoke_env_gated`
  (`SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`, без env skip):
  миграции 0003/0004, конкурентный enqueue, чтение/claim задачи с
  `window_start BIGINT`/`priority`, отмена и конкурентный `tick_cron` с
  unique `cron_key`; локально без env не выполнялись.
- Отдельные прогоны (`CARGO_TARGET_DIR=se-memory/tmp/shared-target`,
  `--offline --locked`): `cargo test --offline --locked --test ai_queue` —
  28 passed; `cargo test ... --test schema` — 3 passed (чистая SQLite-БД
  применяет 0001,0002,0003,0004 common + 00000001 sqlite); `cargo test ...
  --test ai_client --test plugin_mapper --test plugins_lifecycle --test
  hooks` — 15+15+24+17 passed; `cargo test -p se-memory-core --lib
  config::tests` — 39 passed; `cargo clippy --offline --locked --all-targets
  -- -D warnings` — ок; `cargo check --offline --locked
  --no-default-features` — ок; `cargo fmt --all -- --check` — ок.
- Полный `cargo test --workspace`/coverage в задаче не запускались
  (точечные прогоны по AGENTS).
- Rate limiting: `governor` не подключён (осознанное отклонение) —
  собственный async token-bucket; в задаче 13 пункт помечен с пояснением,
  а не как буквальное выполнение через governor.

## Не реализовано (не выдавать за сделанное)

- Плагин `ai_summarizer` (задача 14) реализован выше; его
  `ai_summarizer_chat_state` пока не обновляется, MCP-tools плагина — задача 16
  (для этого плагина не добавлялись).
- `schemas/*.yaml` → `json_schema` для `json_mode=json_schema` автоматически
  не связываются (вызывающий передаёт `AiRequest::with_json_schema`).
- TLS/HTTPS-транспорт: `reqwest` собран без TLS-фич (endpoint §11.1
  локальный HTTP); при необходимости внешнего HTTPS — отдельное решение с
  добавлением TLS-стека.

## Knowledge extraction pipeline (задача 27)

- `mapper_context` задачи 13 дополнен `prompt_hash` из `TaskRow`/request
  (нужен facts-схеме knowledge_extractor; существующие схемы его игнорируют).
- `handle_hook_event`/`tick_cron` отдают приоритет effective-config `mode`
  над дефолтом hook YAML (`mode` в yaml — fallback), поэтому per-source/chat/
  project override `mode` применяется; плагины без config `mode` сохраняют
  прежнее поведение.
- Для multi-project чата задача очереди берёт только первый гидрированный
  `project_id` (`project_ids[0]`); knowledge-плагин наследует это ограничение
  (фанаута по проектам нет).
- Cache-hit путь `serve_cache_hit` выполняет валидацию/pipeline-запись (или
  обычный `insert_mapped_in_tx`) и `pending→done` в одной TX; ошибка
  откатывает задачу/строки, удаляет cache-entry и возвращает ошибку enqueue
  (следующая попытка идёт через модель), поэтому `done` без данных не
  остаётся. Валидный cache-hit переписывает строки из кэша и переиспользует
  существующую done-задачу без HTTP.
- При `result_schema` с `CompiledSchema::pipeline() == Some("knowledge_graph")`
  `apply_and_finish` (и cache-hit путь `apply_mapped_result`) вместо
  одиночного `insert_mapped` вызывает `Tx::apply_knowledge_document`:
  валидация `schemas/extraction.yaml` → `Tx::fetch_domain_hierarchy` +
  `knowledge::normalize_document_with_existing` (индексы батча→
  `event_id`/sender/ts, нормализация доменов с учётом существующей
  БД-иерархии, лимиты из effective config плагина, детерминированные id) →
  запись каждой строки
  через `insert_mapped_in_tx` в той же TX задачи (`domains`, `facts`,
  `fact_domains`, `relations`). Ошибки валидации/индексов →
  `ApiError::SchemaValidation` → retry/backoff→failed без частичных строк;
  невалидный JSON модели — как в задаче 14.
- После успешного коммита (включая cache-hit) `AiQueue` при
  `cfg(feature="graph")` и `modules.graph && graph.enabled` дублирует рёбра
  через `SqlGraphStore::upsert_edge` (best-effort: ошибка `warn`-лог, задача
  остаётся `done`); без graph feature/config SQL plugin relations —
  единственный граф. Подробности и тесты — [knowledge-extractor.md](
  knowledge-extractor.md).
