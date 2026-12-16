# 21 — Backfill-оркестрация и ConnectorDriver

**Этап:** M5 · **Порядок:** 21 · **Зависит от:** 03, 04, 05 · **Блокирует:** 22

## Цель

Выгрузка за период как управляемые джобы (§12.2 ТЗ, FR-2): API запуска, трейт драйвера коннектора, чекпоинты/возобновление, cron gap-filling. Лимиты мессенджеров соблюдает мост; ядро дозирует и не теряет прогресс.

## Вход

- ТЗ §12.1, §12.2, FR-2.1…FR-2.5; таблица `core_backfill_jobs` (03); sink (05)

## Работы

- [ ] `ConnectorDriver` трейт: `start` / `backfill(range)` / `status` / `stop`; `driver.yaml` коннектора выбирает режим: `admin_api | command | config_only`
- [ ] API `POST /api/v1/backfill {source_id, chat_id?, from_ts, to_ts}` → запись в `core_backfill_jobs` (queued) → запуск через драйвер; `GET` статуса джобы (для MCP `get_coverage` из задачи 15). Подключение — роутером bootstrap’а на `api_port` из конфига (задача 01, аудит B8); auth — тот же bearer-env, что MCP (`mcp_bearer_env`), bind loopback: локальный API без авторизации не оставлять
- [ ] Драйвер mautrix: директория `matrix_connectors/telegram/` по §12.1 (`manifest.yaml`, `config.yaml` с homeserver.url на sink, `registration.yaml`, `driver.yaml`); backfill включается в конфиге моста **до первого логина** (`backfill.enabled`, лимиты) — это честное ограничение FR-2.5, фиксируется в driver.yaml, а не лечится магией
- [ ] Чекпоинты: `chats.backfill_cursor` + курсор/статистика джобы (`stats` JSON: скачано/пропущено/ошибки); падение/рестарт → resume с курсора, идемпотентность — за счёт `ingest` (04)
- [ ] Дозирование: `batch_pause_ms` из конфига, паузы между батчами; FloodWait/rate-limits обрабатывает мост, ядро видит только backoff-прогресс в логе драйвера
- [ ] Cron gap-filling: расписание `backfill.cron` (§17), `tokio-cron-scheduler`; алгоритм v1 (аудит: без него «gap» неопределён): ночной проход ставит importer-джобы за вчерашний день для источников с локальными экспортами и сверяет `chats.last_activity_ts` с курсором бэкфилла — чаты, где курсор отстаёт от последнего события, получают дозадачу до `last_activity_ts`; живой поток не блокируется, джобы идут в ту же очередь

## Не входит

Произвольный период по уже существующим комнатам через mautrix (невозможен — только importer-драйвер, задача 22), импортёры сами (22).

## Приёмка

- [ ] Запуск backfill на стендовом мосту с ограниченным объёмом: сообщения за период в БД, `provenance=backfill`
- [ ] Убийство процесса на середине → перезапуск → джоба продолжается с курсора, дублей нет
- [ ] Cron gap-fill ставит джобу по расписанию (тест с коротким интервалом); `get_coverage` показывает статус/курсор

## Проверка

```bash
cargo test --quiet --test backfill_jobs
curl -X POST localhost:8085/api/v1/backfill -d '{"source_id":"telegram_main","from_ts":0,"to_ts":1735689600000}'
```
