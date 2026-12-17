# 21 — Backfill-оркестрация и ConnectorDriver

**Этап:** M5 · **Порядок:** 21 · **Зависит от:** 03, 04, 05 · **Блокирует:** 22

## Цель

Выгрузка за период как управляемые джобы (§12.2 ТЗ, FR-2): API запуска, трейт драйвера коннектора, чекпоинты/возобновление, cron gap-filling. Лимиты мессенджеров соблюдает мост; ядро дозирует и не теряет прогресс.

## Вход

- ТЗ §12.1, §12.2, FR-2.1…FR-2.5; таблица `core_backfill_jobs` (03); sink (05)

## Работы

- [x] `ConnectorDriver` трейт: `start` / `backfill(range)` / `status` / `stop`; `driver.yaml` коннектора выбирает режим: `admin_api | command | config_only` — сделано: `core/src/backfill/driver.rs` (`ConnectorDriver`, `DriverMode`/`DriverConfig` с trim-нормализацией и валидацией, `FixtureBackfillDriver`, `MautrixDriver`, `load_configured_drivers`; `config_only` запрещает лишние секции, `admin_api` — только `http://` с хостом без пробелов/userinfo, `https://` отклоняется; диагностика/URL в логах и ошибках санитизируются и ограничиваются по длине)
- [x] API `POST /api/v1/backfill {source_id, chat_id?, from_ts, to_ts}` → запись в `core_backfill_jobs` (queued) → запуск через драйвер; `GET` статуса джобы (для MCP `get_coverage` из задачи 15). Подключение — роутером bootstrap’а на `api_port` из конфига (задача 01, аудит B8); auth — тот же bearer-env, что MCP (`mcp_bearer_env`), bind loopback: локальный API без авторизации не оставлять — сделано: `core/src/backfill/{api,orchestrator}.rs`, `serve` поднимает `api_port` с bearer всегда (даже при `modules.mcp=false`/без feature `mcp`), fail-closed без env, 401/202, graceful shutdown
- [x] Драйвер mautrix: директория `matrix_connectors/telegram/` по §12.1 (`manifest.yaml`, `config.yaml` с homeserver.url на sink, `registration.yaml`, `driver.yaml`); backfill включается в конфиге моста **до первого логина** (`backfill.enabled`, лимиты) — это честное ограничение FR-2.5, фиксируется в driver.yaml, а не лечится магией — сделано: бандл в git (negation в `.gitignore`), placeholder-токены, `mode: config_only`; живой mautrix/Telegram стенд не запускался (только парсинг/тесты fixture и honest error)
- [x] Чекпоинты — два разных понятия, не дублировать (внешняя ревизия X-S7): `core_backfill_jobs.cursor` — позиция конкретной джобы для resume после падения (живёт в джобе, умирает вместе с ней); `chats.backfill_cursor` — перманентный watermark коннектора «что выгружено навсегда по этому чату», переживает чистку джоб и питает cron gap-filling выше; watermark двигается только на сплошном завершённом диапазоне (частичная джоба его не ломает); `stats` JSON: скачано/пропущено/ошибки; идемпотентность — за счёт `ingest` (04) — сделано: `backfill/store.rs` использует колонки `job_cursor`/`stats`/`backfill_cursor` схемы 03 (миграция не понадобилась); watermark двигается до выставления `done`, с числовым current при `from_ts <= current+1 && to_ts > current`, при NULL/пустом — только с `from_ts == 0`, opaque не затирается (warn); тесты прерывания/failed/partial/повтора/дыры cron
- [x] Дозирование: `batch_pause_ms` из конфига, паузы между батчами; FloodWait/rate-limits обрабатывает мост, ядро видит только backoff-прогресс в логе драйвера — сделано: `JobBatchSink` спит `batch_pause_ms` между батчами (не перед первым; пауза cancellable по shutdown), `progress/backoff` логируют `plugin=backfill`; тест с короткими 25мс паузами
- [x] Cron gap-filling: расписание `backfill.cron` (§17), `tokio-cron-scheduler`; алгоритм v1 (аудит: без него «gap» неопределён): ночной проход ставит importer-джобы за вчерашний день для источников с локальными экспортами и сверяет `chats.last_activity_ts` с курсором бэкфилла — чаты, где курсор отстаёт от последнего события, получают дозадачу до `last_activity_ts`; живой поток не блокируется, джобы идут в ту же очередь — сделано: `backfill/cron.rs` (минимальный cron-парсер 5 полей + 6-полевое расширение с секундами, горизонт ~8 лет/2930 дней, DOM/DOW как в Vixie cron: `*/n` — wildcard-AND, явные поля — OR; unit-тесты, вместо отсутствующего в offline-кэше `tokio-cron-scheduler`), `run_gap_fill_once` (вчерашняя джоба только для local exports + дозадачи по чатам для всех зарегистрированных драйверов, дедуп по диапазону, персистентная очередь/recovery; graceful shutdown worker/cron с возвратом активной джобы в `queued` и курсором, command-драйвер читает stdout/stderr параллельно и санитизирует секреты в ошибках/`stats.last_error`)

## Не входит

Произвольный период по уже существующим комнатам через mautrix (невозможен — только importer-драйвер, задача 22), импортёры сами (22).

## Приёмка

- [ ] Запуск backfill на стендовом мосту с ограниченным объёмом: сообщения за период в БД, `provenance=backfill` — не выполнено на живом mautrix-стенде (нет Telegram-аккаунта/моста в среде); путь API/оркестратор/драйвер проверен fixture-драйвером (`core/tests/backfill_jobs.rs`: сообщения в БД, `provenance=backfill`, статус/stats/курсор), ограничение FR-2.5 зафиксировано в `matrix_connectors/telegram/driver.yaml`/README
- [x] Убийство процесса на середине → перезапуск → джоба продолжается с курсора, дублей нет — сделано: тесты `interrupted_job_resumes_from_cursor_after_restart_without_duplicates` (новый экземпляр оркестратора + переоткрытая SQLite-БД, `recover_on_start`, resume с `job_cursor`, дублей нет, watermark не сдвинут до завершения) и `shutdown_mid_job_requeues_with_cursor_and_resumes_without_duplicates` (graceful shutdown активной многобатчевой джобы → `queued` с курсором, быстрый выход worker, resume без дублей)
- [x] Cron gap-fill ставит джобу по расписанию (тест с коротким интервалом); `get_coverage` показывает статус/курсор — сделано: тесты `cron_gap_fill_enqueues_followup_up_to_last_activity_and_dedups` (`* * * * * *`) и `api_backfill_runs_fixture_driver_and_reports_status_and_cursor` (проверка `get_coverage`)

## Проверка

```bash
cargo test --quiet --test backfill_jobs
curl -X POST localhost:8085/api/v1/backfill -d '{"source_id":"telegram_main","from_ts":0,"to_ts":1735689600000}'
```
