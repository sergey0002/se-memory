# 05 — Matrix-sink: приём appservice-транзакций

**Этап:** M1 · **Порядок:** 5 · **Зависит от:** 04 · **Блокирует:** 06, 07, 21

## Цель

HTTP-эндпоинт `PUT /_matrix/app/v1/transactions/{txnId}` (FR-1.1): проверка `as_token`, дедуп по `(source_id, txn_id)`, одна SQL-транзакция на батч, семантика ошибок для retry моста.

## Вход

- ТЗ §8.1 шаги 1, 4–6; FR-1.1, FR-1.3; NFR-3, NFR-6
- Задача 04 (ingest + интерфейс хуков)

## Работы

- [ ] Axum-сервер: bind из конфига `server.appservice_port` (default 8080), таймауты тела запроса, лимит размера батча (конфиг)
- [ ] Авторизация: `Authorization: Bearer <as_token>` против зарегистрированных источников; регистрация источников из `matrix_connectors/*/registration.yaml` (загрузка на старте, токен не логируется)
- [ ] Дедуп: `(source_id, txn_id)` уже есть в `core_transactions` → `200 {}` no-op; запись `core_transactions` — внутри той же TX батча
- [ ] Ошибки: невалидный JSON/токен → 4xx; ошибка pre-commit хука rollback → 500 (мост повторит транзакцию — штатный путь, §8.1); прочее → 500 с логом
- [ ] После COMMIT — post_commit хуки по трейту `HookDispatcher` из 04 (полная реализация — 08; sink при этом не правится, контракт аудита B1: ошибка pre_commit с `rollback` → HTTP 500, мост повторит транзакцию); ответ `200 {}`
- [ ] Структурированный лог батча: source, txn_id, кол-во событий, длительность

## Не входит

HS-shim CS API (06), медиа-скачивание (06), backfill API (21).

## Приёмка

- [ ] curl-скрипт теста: валидная транзакция принимается; повтор той же → 200 и без дублей; чужой токен → 401
- [ ] Задержка приёма батча из ~10 событий < 50 мс на SQLite в dev-стенде (ориентир M1)

## Проверка

```bash
cargo test --quiet --test sink
# ручной smoke: curl -X PUT localhost:8080/_matrix/app/v1/transactions/t1 -H "Authorization: Bearer <as_token>" -d @test-fixtures/txn1.json
```
