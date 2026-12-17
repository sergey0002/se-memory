# 13 — Персистентная AI-очередь и воркеры

**Этап:** M3 · **Порядок:** 13 · **Зависит от:** 10, 12 · **Блокирует:** 14

## Цель

Очередь §11.2 ТЗ поверх таблиц из задачи 03: задачи переживают рестарт, дедуп по `prompt_hash`, приоритеты, rate-limit, retry с backoff, батчинг входных payload-ов. Реализация `ai_enqueue` из Plugin API (10).

## Вход

- ТЗ §11.2, FR-5.2, FR-5.3; клиент задачи 12; mapper задачи 10 (запись результата — через него, здесь только вызов)

## Работы

- [x] `ai_enqueue(preprocessor, payload, opts)`: `prompt_hash = sha256(rendered_prompt + payload + model)`, проверка кэша `core_ai_cache` (hit → сразу `insert_mapped` без API), дедуп активных задач по таблице `core_ai_active_dedup` (аудит A3): в той же TX ставится строка `(prompt_hash, task_id)`, дубль pending/running с тем же хэшем не создаётся; строка удаляется при переходе задачи в терминальный статус; `UNIQUE(prompt_hash,status)` из ТЗ §7.2 не используем
- [x] Вставка в `core_ai_tasks` (persistent): priority, hook, chat_id/project_id из контекста, status=pending
- [x] Воркеры и атомарный захват (аудит A4): выборка кандидатов `WHERE status='pending' AND next_attempt_at<=now ORDER BY priority, created_at`, затем claim одной атомарной операцией по диалекту (dialect-стратегия внешней ревизии X-S4: PG/MySQL — `SELECT … FOR UPDATE SKIP LOCKED` внутри TX захвата; SQLite — захват внутри `BEGIN IMMEDIATE`-транзакции (single-writer сериализует claim) и **workers=1 по умолчанию в конфиге для SQLite** (больше воркеров — только если тест захвата докажет безопасность на SQLite); возврат строк — `RETURNING`/rowcount по диалекту) — одна задача не может уйти двум воркерам; зависший claim (процесс умер) возвращается в pending по таймауту claim’а; число воркеров из конфига (default 2)
- [x] Rate limiting: governor token-bucket по `rate_limit_rpm` конфига; лимит не блокирует post_commit хуки (задачи уже в очереди) — выполнено с отклонением: без зависимости `governor` реализован собственный async token-bucket (capacity 1, refill `rate_limit_rpm/60`), лимитер работает в воркере после claim, enqueue/хуки не ждут; см. Итог.
- [x] Исполнение: render prompt → вызов клиента (12) → mapper-конвейер (10) → status=done + запись в кэш → `emit plugin.<name>.result`
- [x] Ошибки: `attempts++`, backoff (`base_s/max_s` из конфига), после `max_attempts` → status=failed + лог + (для hook-инициированных) запись в `core_hook_failures` где применимо
- [x] Батчинг: режимы `per_message` / `batch` (N сообщений или T секунд per-chat, параметры из `hook/*.yaml` плагина) / `cron`; окно батча **персистентно, не в памяти** (аудит A4): начало окна выводится из БД (последняя задача этого препроцессора/чата или хвост `messages` по курсору), рестарт процесса окно не теряет и не дублирует
- [x] Graceful shutdown: running-задача на завершении возвращается в pending, а не теряется

## Итог реализации (2026-12-17)

Реализовано в `core/src/ai_queue.rs` + миграции
`core/migrations/common/0003_common_ai_queue_queue_fields.sql` и
`0004_common_ai_queue_locks.sql`; `PluginApi::ai_enqueue` подключён через
`AiQueue`/`PluginLoader::with_ai_queue`, `serve` регистрирует declarative
post-commit hooks и запускает/останавливает воркеры только при готовом AI
(`ai.enabled && client.is_enabled()`), graceful shutdown возвращает running в
pending. Ревью-исправления: диалект-корректные типы чтения/биндинга
(priority/attempts i32 для PG/MySQL, `window_start` BIGINT → i64), lease
heartbeat и `claim_timeout_s` 300 (> request_timeout_s), mapper+done+cache в
одной TX с `lock_claim` (claim lost/cancel не пишут результат), атомарные
concurrency-защиты (`core_ai_active_dedup` upsert `ON CONFLICT`/`INSERT
IGNORE`, batch-окно по UNIQUE `active_batch_key` + `FOR UPDATE`/retry,
cron-окно по UNIQUE `cron_key`), `sqlx::Transaction` с rollback-on-drop,
`WorkerHandle::drop`, кэш hook YAML и throttle `tick_cron`, отказ enqueue при
disabled/missing key. Token bucket — собственный async (без зависимости
`governor`); cron — persistent-интервал по последней cron-задаче в БД (без
внешнего scheduler); batch-окно хранится в pending-строке `core_ai_tasks`
(`batch_key`/`active_batch_key`, payload-массив, `window_start`,
`next_attempt_at`). Динамический enable/disable declarative AI-hooks в
работающем процессе не перерегистрируется (изменения после рестарта сервера).
Тесты: `core/tests/ai_queue.rs` — 28 passed (2 PG/MySQL env-gated skip без
env), `schema` — 3 passed (5 миграций на чистой SQLite-БД, включая
0004_common), unit `ai_queue::tests` — 1 passed; `ai_client` 15,
`plugin_mapper` 15, `plugins_lifecycle` 24, `hooks` 17; `config::tests` 39;
clippy/fmt/no-default-features — ок. Детали и ограничения —
`.doc/state/ai.md`.

## Не входит

Конкретный плагин-препроцессор (14), семантический поиск (24) — эмбеддинги сюда не входят.

## Приёмка

- [x] Рестарт процесса с pending-задачами: после старта задачи довыполняются, потерянных нет
- [x] Дублирующий enqueue того же payload+prompt+model создаёт одну задачу; повторный вызов после done берётся из кэша без HTTP (метрика мока)
- [x] Битый JSON от мока → retry по backoff → failed, в логе видна задача и причина

## Проверка

```bash
cargo test --quiet --test ai_queue   # мок-клиент, без реальной модели
```
