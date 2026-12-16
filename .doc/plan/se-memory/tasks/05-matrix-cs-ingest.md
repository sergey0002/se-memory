# 05 — CS-приём от мостов (sink как mini-homeserver)

**Этап:** M1 · **Порядок:** 5 · **Зависит от:** 04 · **Блокирует:** 06, 07, 21

> **Исправленная модель (внешняя ревизия X-B1, сверено со спецификацией Matrix Appservice API):** транзакции `PUT /_matrix/app/v1/transactions/{txnId}` шлёт **homeserver → appservice**, а не наоборот. Мост (appservice) пишет в homeserver через Client-Server API с identity assertion: `Authorization: Bearer <as_token>` + `?user_id=<виртуальный пользователь>`. Sink играет роль homeserver’а, поэтому основной путь приёма — CS-эндпоинты ниже. Входящий `/transactions` sink **не реализует**.

## Цель

От мостов в sink попадают события `send`/`state` через CS API с проверкой as_token и маппингом токена в source; каждое событие — через `ingest()` (04) в своей транзакции, с идемпотентностью по send-txnId. Это и есть primary path (бывшее «эхо» из §8.2 ТЗ).

## Вход

- Спецификация Matrix Application Service API (направление HS↔AS, identity assertion, registration: `as_token` — мост→HS, `hs_token` — HS→мост)
- ТЗ §8.1 (алгоритм TX/хуков — адаптирован под CS-события), §8.2 (CS-поверхность), FR-1.1/FR-1.3 в исправленной трактовке выше
- Таблицы `core_appservices`/`core_send_txns` (03), ingest (04)

## Работы

- [x] Реестр appservice’ов (X-B2): на старте автоскан `matrix_connectors/*/registration.yaml` (каталог из конфига `connectors_dir`, задача 01); из каждого файла — `id`, `as_token`, `sender_localpart`, `namespaces`; `source_id` берётся из соседнего `manifest.yaml` коннектора, при отсутствии — детерминированно `matrix:<id>`; в `core_appservices` пишется только **hash** as_token (plaintext в БД/логах запрещён), `hs_token` в БД не хранится (он нужен только если sink сам пойдёт к мосту — вне v1) — реализовано и протестировано на SQLite.
- [x] `server_name` homeserver’а: в §17 ТЗ поля нет — добавить `server.server_name` в конфиг (дефолт `localhost`) — нужен для генерации user_id/room_id/event_id/mxc — добавлено в config/bootstrap.
- [x] Авторизация CS-запросов: Bearer as_token → lookup по хэшу в `core_appservices` (неизвестный → 401 Matrix-стиля `{errcode:"M_UNKNOWN_TOKEN"}`); `?user_id=` обязан попадать в `users`-namespace регистрации (regex из registration.yaml, проверка «содержится ли user_id в namespace»), отсутствие → `@<sender_localpart>:<server_name>`; user_id вне namespace → 403 — покрыто HTTP-тестами.
- [x] `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}` (+ r0-алиас, если спайк 06 покажет нужду): тело = content события; sink генерирует `event_id` (`$` + ULID-подобный) и `origin_server_ts=now`; одно событие = одна ingest-TX (pre_commit хуки внутри, rollback → 500 Matrix-стиля, мост повторит своим ретраем) — send и транзакция записываются атомарно.
- [x] Идемпотентность send: ключ `(token_hash, user_id, room_id, event_type, txnId)` в `core_send_txns`; повтор того же ключа → `200 {event_id: прежний}` без повторного ingest (даже если тело другое — как у настоящих HS по txnId) — повтор не меняет проекцию.
- [x] `PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}/{stateKey}`: событие со state_key → ingest как state-событие (метаданные чата/участников применит нормализация из 04) — включая пустой state key.
- [x] Ответы строго Matrix-формата: send/state → `200 {event_id}`; ошибки → `{errcode, error}` — реализовано.
- [x] Явное «не делаем»: приём `PUT /_matrix/app/v1/transactions/{txnId}` на sink не реализуется; исходящий push sink→мост (HS→AS transactions с hs_token на `registration.url` моста) — вне v1, если спайк 06 докажет, что без него мост не работает в archive-режиме, это отдельное решение по итогам спайка — transactions роут отсутствует (404).

## Не входит

HS-shim остальное (register/login/createRoom/profile/media — задача 06; send/state выше — часть shim, но выделены сюда как ingest-путь), E2EE (только `encryption: false`, см. 06), backfill (21).

## Приёмка

- [x] Fixture-вызовы curl: send с as_token+user_id в namespace → событие в `events`+`messages`, ответ содержит event_id — эквивалент проверяется HTTP integration test.
- [x] Повтор того же txnId → тот же event_id, новых строк нет; тот же event_id новым txnId невозможен (event_id генерит sink), но повтор content с новым txnId = новое событие — зафиксировано тестом.
- [x] Неизвестный токен → 401; user_id вне namespace → 403; без user_id → sender = sender_localpart — проверено.
- [x] В БД/логах нет plaintext as_token (только хэш) — секрет в DB только как SHA-256; приложение не логирует токен.

## Проверка

```bash
cargo test --quiet --test cs_ingest
# ручной smoke: curl -X PUT "localhost:8080/_matrix/client/v3/rooms/!r:localhost/send/m.room.message/t1?user_id=@alice:localhost" -H "Authorization: Bearer <as_token>" -d '{"msgtype":"m.text","body":"hi"}'
```
