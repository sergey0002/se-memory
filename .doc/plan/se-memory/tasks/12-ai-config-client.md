# 12 — AI-клиент: OpenAI-compatible endpoint

**Этап:** M3 · **Порядок:** 12 · **Зависит от:** 01, 10 · **Блокирует:** 13 · **Параллельно:** можно с 11

## Цель

Клиент к локальному OpenAI-совместимому API (§11.1 ТЗ): конфиг ядра + override per-plugin/preprocessor, режимы JSON, один вызов = структурированный результат или типизированная ошибка для очереди (13).

## Вход

- ТЗ §11.1, §11.2 (шаги render/POST), FR-5.1, FR-5.4; библиотеки §18 (`reqwest`, без ML-фреймворков)

## Работы

- [x] Конфиг: `ai.base_url`, `api_key_env`, `model` по умолчанию, `request_timeout_s`, `json_mode` (auto|json_object|json_schema|prompt_only); override модели и json_mode на уровне плагина/препроцессора — сделано: `AiConfig`/`JsonMode` (defaults 120/Auto, serde+Serialize, валидация `InvalidAi`); override порядка preprocessor → plugin config.yaml (`config_get`) → `ai.*` в `ai::resolve_ai_settings`/`prepare_request`
- [x] Ключ только из env по имени из конфига; отсутствует env → AI выключен с явным логом, ядро не падает — сделано: `AiClient::from_config` резолвит только `ai.api_key_env`; без ключа/при `ai.enabled=false` возвращает disabled-клиент с warn-логом (`AI disabled: environment variable ...`), `complete` → `AiError::Disabled`; `serve` стартует без ключа
- [x] Разрешение модели (аудит: порядок уточнён): модель препроцессора (`preprocessors/<name>/`, если задана) → override плагина в его `config.yaml` → модель ядра `ai.model`; тот же порядок — для `json_mode`. Итоговая тройка (prompt, payload, model) входит в `prompt_hash` очереди (13) — сделано: `ResolvedAiSettings`/`AiScope`; препроцессор читает `preprocessors/<name>/config.yaml` (и alias-файлы), плагин — effective `config.yaml`; `AiRequest { prompt, payload, model }::prompt_hash()` = sha256(prompt + payload_json + model)
- [x] Вызов `POST {base_url}/chat/completions`: `response_format` по json_mode; при `json_mode=auto` и HTTP 400 на `response_format` — один повтор без него (prompt_only); ретраи здесь **нет** (политика retry — у очереди, задача 13) — сделано: `AiClient::complete` с reqwest (feature `ai`), `auto`/`json_object` → `json_object`, `json_schema` → `json_schema`, `prompt_only` без поля; ровно один fallback-повтор только для `auto` + HTTP 400; прочих ретраев нет
- [x] Пост-обработка ответа: срез ```json-фенсов, парсинг JSON; невалидный JSON → отдельная ошибка `InvalidJson` (очередь сделает retry → failed) — сделано: `strip_json_fences`/`parse_model_content`, обязательный `choices[0].message.content` (`InvalidResponse` при иной обёртке), невалидный JSON → `AiError::InvalidJson` без тела ответа
- [x] Рендер промпта: плейсхолдеры `{{message_json}}`, `{{chat}}`, `{{project}}`, `{{batch}}`, `{{config}}` из задачи/контекста; сам `prompt.md` принадлежит плагину — сделано: `PromptContext` + `render_prompt`; `load_preprocessor_prompt` читает `preprocessors/<name>/prompt.md` из дескриптора плагина; `prepare_request` собирает готовый `AiRequest`
- [x] Таймауты/отмена через tokio; тело ответа и ключ не попадают в лог целиком (фрагмент без секретов — допустим) — сделано: `tokio::time::timeout` (`ai.request_timeout_s`/`AiRequest::with_timeout`), отмена отменой future; ключ хранится приватно/редактируется в `Debug`, тело успеха/`InvalidJson` не логируется, HTTP-фрагмент ≤200 символов с `[REDACTED]` ключа

## Не входит

Очередь, дедуп, кэш, rate-limit (13) — клиент делает ровно один вызов; mapper-интеграция проверяется в 14.

## Приёмка

- [x] Интеграционный тест с локальным мок-сервером (stub HTTP в тесте, не реальная модель): валидный JSON → успех; фенсированный JSON → успех; мусор → `InvalidJson` — проверено: `core/tests/ai_client.rs`, 15 тестов с axum-моком на loopback (включая эти три сценария); `cargo test --offline --locked --test ai_client` — 15 passed
- [x] Без ключа в env `ai.enabled` фактически выключен, старт ядра не падает — проверено: тест `missing_key_disables_ai_and_startup_does_not_fail` (`validate`/`bootstrap` ok, `is_enabled()==false`, `AiError::Disabled`, warn-лог); root `cargo test --offline --locked --test cli` — 12 passed, включая serve-smoke без `CHATSINK_AI_KEY`
- [x] Override модели per-preprocessor доходит до запроса (проверяется моком) — проверено: `preprocessor_model_and_json_mode_override_reach_request` и `plugin_override_beats_core_and_core_default_applies_without_overrides` (мок видит `model`/`response_format` в теле запроса)

## Проверка

```bash
cargo test --quiet --test ai_client
```
