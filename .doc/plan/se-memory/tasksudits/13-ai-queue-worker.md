# Аудит кода: задача 13 — AI-очередь и воркеры

**Дата:** 2026-12-17 · **Ветка:** `arena/5988e9aa-se-memory` (base `5c0fe72`) · **Статус задачи:** 10/10 чекбоксов.
**Метод:** статическое чтение `core/src/ai_queue.rs` (3618 строк: ~1800 реализация, ~1800 тесты), миграций 0001/0003/0004, `core/tests/ai_queue.rs` (28 тестов); прогонов нет.

**Проверено:** `enqueue_for_plugin`/`enqueue_plan`/`enqueue_internal`, `claim_next_task`, `requeue_expired_claims`, `backoff_delay`, `handle_task_failure`, `apply_and_finish`, `begin_tx/commit_tx/rollback_tx`, кеш (`core_ai_cache`), планировщик/cron (`cron_key`), запуск воркеров (`watch`/`Notify`), `tick_cron`.

## Вердикт

Самая сложная подсистема после plugin_api — и сделана она по-взрослому: захват задачи через `FOR UPDATE SKIP LOCKED` (PG/MySQL) и `BEGIN IMMEDIATE` (SQLite), `claim_token` из двух ULID, все финальные переходы — под `AND claim_token = ?`, реклейм «зависших» задач по `claim_timeout_s`, экспоненциальный backoff с капом, кеш по `sha256(prompt+payload+model)`, дедуп по `active_batch_key`/`cron_key` с UNIQUE-индексами (NULL-ы не конфликтуют), аудит провалов в `core_hook_failures`.

Найдено 9 замечаний. Ключевые: на MySQL батч-`payload` (JSON-массив сообщений) не влезает в `TEXT` (64 KiB) уже при ~20–50 сообщениях — задача падает на вставке/обновлении; `claim_timeout_s` не валидируется и при малом значении даёт повторный платный вызов модели; кеш не имеет очистки и ограничения роста.

## Что фактически реализовано

| Требование | Код | Оценка |
|---|---|---|
| Ключ дедупа/кеша `sha256(prompt + payload + model)` | `ai_queue.rs:81-95`, `enqueue_internal` | соответствует |
| `active_batch_key` + `cron_key` с UNIQUE (NULL не конфликтуют) | `0004_common_ai_queue_locks.sql:5-7` | соответствует |
| Захват: `SELECT … pending AND next_attempt_at <= now ORDER BY priority, created_at`, `FOR UPDATE SKIP LOCKED` | `ai_queue.rs:1082-1120` | соответствует |
| `claim_token`, UPDATE под `status='pending'` | `ai_queue.rs:1100-1115` | соответствует |
| Возврат зависших: `requeue_expired_claims` по `claim_timeout_s` | `ai_queue.rs:1130-1180` | см. Н-02 |
| Backoff `base << min(attempts-1, 31)` с капом `max_s` | `ai_queue.rs:1709-1735` | см. Н-03 |
| Исчерпание попыток → `failed` + очистка dedup + `core_hook_failures` | `ai_queue.rs:1580-1640` | соответствует |
| Успех → `done` под `claim_token = ?` | `ai_queue.rs:1520-1535` | соответствует |
| Транзакции: `begin/commit/rollback` с rollback-on-drop | `ai_queue.rs:3143-3180` | соответствует |
| Кеш `core_ai_cache` с TTL | `ai_queue.rs` (cache-ветка `enqueue_internal`) | см. Н-04 |
| Batch-склейка сообщений в окне | `ai_queue.rs:400-500` | соответствует, см. Н-01 |
| Воркеры на `watch` + `Notify`, graceful shutdown | `ai_queue.rs` (worker loop), `cli.rs:540-560` | см. Н-05/Н-06 |

## Находки

| # | Серьёзность | Где | Суть | Рекомендация |
|---|---|---|---|---|
| Н-01 | **Высокая (MySQL)** | `0001` (`core_ai_tasks.payload TEXT`); `ai_queue.rs:465-485` (merge), `535-545` (создание) | В batch-режиме `payload` — это JSON-массив полных hook-пейлоадов, который дописывается на каждое сообщение до `max_messages` (по умолчанию 50). В MySQL `TEXT` = 64 КиБ: 20–50 сообщений по 1–3 КБ текста гарантированно переполняют колонку → `Data too long for column 'payload'` при `UPDATE`/`INSERT`, т.е. окно «ломается» на ровном месте, а при `on_error: continue` плагин тихо перестаёт суммаризировать. Проверки размера нет. | Использовать `MEDIUMTEXT`/`LONGTEXT` в MySQL-ветке (отдельная миграция) **и** ограничивать суммарный размер (например, 256 КБ) с усечением старых сообщений батча; добавить тест «50 сообщений × 2 КБ». |
| Н-02 | Средняя (стоимость/дубли) | `ai_queue.rs:1130-1180`, `1445-1460`; `config.rs:711-724` | `claim_timeout_s` валидируется (>0 и **>** `request_timeout_s`) — это хорошо, но lease **не продлевается**: время после ответа модели (mapper + insert + cache в `apply_and_finish`) идёт за счёт того же окна, а запас между `request_timeout_s` и `claim_timeout_s` может быть минимальным. Тогда `requeue_expired_claims` вернёт задачу в `pending`, второй воркер вызовет модель повторно, а первый «проиграет» финальный UPDATE. Потеря claim обрабатывается как `Ok(())` с логом на уровне **debug** (`ai_queue.rs:1449-1456`) — оплаченный вызов исчезает незаметно. | Требовать `claim_timeout_s ≥ 2 × request_timeout_s` (или продлевать lease перед записью результата); логировать потерю claim как `warn` и считать метрикой `ai_claim_lost_total`. |
| Н-03 | Низкая | `ai_queue.rs:1709-1735`; `config.rs:424` (`ai.backoff.*`) | Backoff без jitter, и `ai.backoff.*` — единственная часть AI-секции, которая **не** валидируется (`validate_ai` смотрит таймауты/воркеров/попытки/поллинг, но не `base_ms`/`max_ms`). `base_ms = 0` даёт нулевую задержку (горячий цикл до `max_attempts`); при нескольких инстансах все воркеры просыпаются синхронно (thundering herd). | Валидировать `base_ms ≥ 100`, `max_ms ≥ base_ms`; добавить jitter ±20 % (full jitter) и тест на «не все одновременно». |
| Н-04 | Средняя (рост БД) | `core_ai_cache`, `config.ai.cache.ttl_days` | Кеш не имеет ни ограничения размера, ни фоновой очистки (TTL проверяется только при чтении). `cache.ttl_days` не валидируется (0 → кеш всегда «просрочен», огромное значение → неограниченный рост). На «болтливом» чате `payload`+`result` в TEXT дают гигабайты. | Валидировать TTL; периодическая задача `DELETE FROM core_ai_cache WHERE created_at < now - ttl` (в `tick_cron`); лимит на размер `result` при вставке. |
| Н-05 | Средняя (простой после рестарта) | `ai_queue.rs` (worker loop), `cli.rs:540-560` | На graceful shutdown воркеры завершаются, оставляя захваченные задачи в `running`. Они вернутся в очередь только по `claim_timeout_s` (минуты). Быстрый рестарт = «тишина» в AI-обработке на весь таймаут. | При остановке явно `UPDATE … SET status='pending', claim_token=NULL, next_attempt_at=now WHERE status='running' AND claim_token IN (свои)`. |
| Н-06 | Низкая | `ai_queue.rs` (worker loop) | Нет per-plugin лимита конкурентности: один плагин с тяжёлыми/частыми задачами занимает все воркеры, а приоритеты статичны (`priority` из конфига). «Срочные» задачи другого плагина стоят в очереди. | Ввести `max_in_flight` на плагин (счётчик в памяти) или fair-share по `plugin` в SQL-выборке. |
| Н-07 | Низкая | `ai_queue.rs:1580-1640` | При исчерпании попыток в `core_hook_failures` пишется `error` из последней попытки, но **история** попыток не сохраняется (только счётчик `attempts`). Диагностика «почему 5 раз упало» требует логов. | Хранить `last_errors` (JSON-массив ≤ N) в `core_ai_tasks` или отдельной таблице. |
| Н-08 | Низкая | `ai_queue.rs:1195-1215` (`enqueue_plan`) | `chat_id`/`project_id` берутся из `opts` или **payload** (`extra`), если контекст не передан явно. Для хуков контекст передаётся, но для ручного `ai_enqueue` из плагина scope может «прийти» из данных события. Плагины доверенные — но это размывает границу «trusted context». | Логировать `warn`, когда `project_id` пришёл из payload, а не из TaskContext; в доке API явно назвать это небезопасным. |
| Н-09 | Замечание | `0001:229` | Индекс `(status, priority, next_attempt_at)` не покрывает `ORDER BY priority, created_at` — планировщик сортирует отфильтрованный набор по `created_at` в памяти. На десятках тысяч задач это заметно. | Добавить `created_at` в индекс или сортировать по `priority, next_attempt_at`. |

## Сильные стороны

- `FOR UPDATE SKIP LOCKED` + `claim_token` + финальные UPDATE под `AND claim_token = ?` — корректная схема lease-захвата без «двух исполнителей одного результата».
- SQLite-ветка использует `BEGIN IMMEDIATE`, а не «повезёт/не повезёт» — единственный писатель не даёт двум воркерам взять одну строку.
- Дедуп на уровне схемы (`UNIQUE` по `active_batch_key`/`cron_key`), а не в коде — гонки закрыты БД; комментарий в миграции объясняет, почему NULL-ы безопасны.
- Batch-склейка сделана корректно: новое сообщение дописывается в **pending**-задачу под `FOR UPDATE`/`BEGIN IMMEDIATE`, `prompt_hash` и `core_ai_active_dedup` пересчитываются, при достижении `max_messages` дедлайн сокращается до «сейчас» — потерь сообщений внутри окна нет.
- `backoff_delay` защищён от переполнения (`min(attempts-1, 31)`).
- Провал задачи гарантированно чистит `core_ai_active_dedup` и пишет аудит — нет «вечно занятого окна».
- 28 интеграционных тестов, включая три диалекта и реклейм.

## Чем покрыто

`core/tests/ai_queue.rs` — 28 тестов (enqueue/дедуп/кеш/claim/requeue/backoff/failure/история/cron); 1 unit-тест в `ai_queue.rs` (backoff).

## Пробелы проверки

- Реальная конкуренция двух процессов на одной БД (SKIP LOCKED) не воспроизводилась.
- Влияние `claim_timeout_s` на дубли вызовов оценено по коду, не измерено.

## Приоритетные действия

1. Н-01 — `MEDIUMTEXT`/лимит размера батча (иначе MySQL-инсталляция не работает в batch-режиме).
2. Н-02 — запас lease и `warn` при потере claim (деньги/диагностика).
3. Н-05 — возврат задач в очередь при shutdown.
4. Н-04 — очистка кеша и валидация TTL.
