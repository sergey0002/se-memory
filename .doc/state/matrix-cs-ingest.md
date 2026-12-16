# Matrix CS ingest sink (задача 05, M1)

**Обновлено:** 2026-12-16, задача 06, ветка `feat/06-hs-shim`.
Фактическое состояние; первоначальный контракт и границы — в
`.doc/plan/se-memory/tasks/05-matrix-cs-ingest.md`.

## HTTP surface

`core/src/sink/matrix_cs.rs` экспортирует axum router:

- `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}` и r0-алиас
  принимают JSON content, генерируют `$` + ULID event ID и серверный
  `origin_server_ts`, после чего передают нормализованный envelope в live
  ingest.
- `PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}/{stateKey}`
  сохраняет state event; пустой state key поддержан каноническим путём
  `.../state/{eventType}` (без `/`) и вариантом с завершающим `/`.
- Успех: `200 {"event_id":"…"}`. Ошибки авторизации, JSON и SQL имеют Matrix
  JSON `{errcode,error}` и HTTP статусы 400/401/403/500 соответственно.
- `PUT /_matrix/app/v1/transactions/{txnId}` намеренно не смонтирован
  (неизвестный маршрут возвращает 404).
- Тот же router монтирует HS-shim и media CAS; полный перечень и честный статус
  live bridge gate — в [hs-shim.md](hs-shim.md).

## Authorization and registry

- Authorization принимает Bearer as_token, вычисляет SHA-256 hex и ищет только
  по hash в `core_appservices`. Plaintext `as_token` и `hs_token` в БД/лог не
  записываются.
- Неизвестный/отсутствующий токен → `401 M_UNKNOWN_TOKEN`; отсутствие
  `user_id` выбирает `@sender_localpart:server_name` **всегда** (собственный
  sender_localpart не обязан попадать в users namespace); явно переданный
  `?user_id=` должен пройти regex из users namespace, иначе `403 M_FORBIDDEN`. Регулярное
  выражение проверяется на полную строку (`\A(?:…)\z`); `exclusive` сохраняется
  в namespaces, но само по себе не меняет правило сопоставления.
- На старте `serve` сканирует непосредственные каталоги
  `connectors_dir/*/registration.yaml`. Рядом читается `manifest.yaml`, source
  ID берётся из `source_id`, затем из `id`, иначе `matrix:<appservice id>`.
  Перед регистрацией старая таблица `core_appservices` очищается, поэтому
  ротация as_token и удалённые коннекторы не оставляют валидных старых hash.
  Для каждого connector upsert-ятся source и appservice registry записи.
  Отсутствующий connectors-каталог означает пустой реестр.

## Idempotency and transaction semantics

- `core_send_txns` ключуется `(token_hash,user_id,room_id,event_type,txn_id)`.
  Для send резервирование ключа, события, message projection и pre-commit hook
  происходят в одной DB-транзакции. При повторе исходный event ID возвращается
  без ingest/hook, независимо от тела повтора.
- Ошибка ingest/pre-commit откатывает и событие, и send key. State events не
  используют клиентский txn ID, но каждый сохраняется одной ingest-транзакцией.
- Все ingest события имеют `provenance=live`; нормализация и проекции описаны
  в [ingest.md](ingest.md).
- `router_with_hooks` принимает `HookDispatcher` (по умолчанию
  `NoopHookDispatcher`); HTTP send/state пути используют `Ingestor::with_hooks`,
  поэтому pre-commit hook пишет в ту же TX и его ошибка даёт `500 M_UNKNOWN` с
  полным откатом (проверено HTTP-тестом). `HookEngine` задачи 08 можно передать
  тем же injection API; при rollback ошибки он пишет failure audit после
  отката основной транзакции.

## Tests and limits

`core/tests/cs_ingest.rs` проверяет авторизацию, namespaces, дефолтного sender
вне namespace, send/state (канонический пустой state_key)/r0 маршруты,
timestamp и полный message body, повтор txn ID, новый txn ID с тем же content,
отсутствие `/transactions`, registry scan с очисткой старых записей, manifest
mapping, отсутствие plaintext токенов, совместный rollback send key и ingest
через pre-commit hook, а также HTTP-инъекцию `HookDispatcher` с `500` и откатом.
В `core/tests/ingest.rs` env-gated smoke для PG/MySQL дополнительно выполняет
`ingest_send` (повтор txnId).

Проверено после задачи 06: `cargo test` — **162** теста; `cargo test
--no-default-features` — **161**; `cargo fmt --check` и
`cargo clippy --all-targets -- -D warnings` успешны. LLVM coverage по
`core/src/*.rs` + `src/main.rs` — **89.72% строк**; `matrix_cs.rs` — **94.75%**
строк. Методика, регионы/функции и причины остатка — [hs-shim.md](hs-shim.md).

Не реализованы: outbound HS→AS transactions, federation, E2EE/keys, настоящие
sync и backfill (задача 21). Реальные вызовы mautrix не проверены — фаза A
задачи 06 ожидает стенд задачи 07.
