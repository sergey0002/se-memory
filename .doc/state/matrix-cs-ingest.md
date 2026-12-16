# Matrix CS ingest sink (задача 05, M1)

**Обновлено:** 2026-12-16, ветка `feat/05-matrix-cs-ingest`.
Фактическое состояние; первоначальный контракт и границы — в
`.doc/plan/se-memory/tasks/05-matrix-cs-ingest.md`.

## HTTP surface

`core/src/sink/matrix_cs.rs` экспортирует axum router:

- `PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}` и r0-алиас
  принимают JSON content, генерируют `$` + ULID event ID и серверный
  `origin_server_ts`, после чего передают нормализованный envelope в live
  ingest.
- `PUT /_matrix/client/v3/rooms/{roomId}/state/{eventType}/{stateKey}`
  сохраняет state event; поддержан пустой state key через завершающий `/`.
- Успех: `200 {"event_id":"…"}`. Ошибки авторизации, JSON и SQL имеют Matrix
  JSON `{errcode,error}` и HTTP статусы 400/401/403/500 соответственно.
- `PUT /_matrix/app/v1/transactions/{txnId}` намеренно не смонтирован
  (неизвестный маршрут возвращает 404).

## Authorization and registry

- Authorization принимает Bearer as_token, вычисляет SHA-256 hex и ищет только
  по hash в `core_appservices`. Plaintext `as_token` и `hs_token` в БД/лог не
  записываются.
- Неизвестный/отсутствующий токен → `401 M_UNKNOWN_TOKEN`; отсутствие
  `user_id` выбирает `@sender_localpart:server_name`; переданный user ID должен
  пройти regex из users namespace, иначе `403 M_FORBIDDEN`. Регулярное
  выражение проверяется на полную строку (`\A(?:…)\z`); `exclusive` сохраняется
  в namespaces, но само по себе не меняет правило сопоставления.
- На старте `serve` сканирует непосредственные каталоги
  `connectors_dir/*/registration.yaml`. Рядом читается `manifest.yaml`, source
  ID берётся из `source_id`, затем из `id`, иначе `matrix:<appservice id>`.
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

## Tests and limits

`core/tests/cs_ingest.rs` проверяет авторизацию, namespaces, дефолтного sender,
send/state/r0 маршруты, timestamp и полный message body, повтор txn ID,
новый txn ID с тем же content, отсутствие `/transactions`, registry scan,
manifest mapping, отсутствие plaintext токенов в registry, а также совместный
rollback send key и ingest через pre-commit hook.

Проверено: `cargo test` — **157** тестов; `cargo test --no-default-features` —
**156**; `cargo fmt --check` и `cargo clippy --all-targets -- -D warnings`
успешны. LLVM coverage (все project source `core/src` + `src/main.rs`,
inline test-код включён): **89.12% строк**, 89.70% регионов, 92.20% функций;
`matrix_cs.rs` — **93.00% строк**.
Непокрытое в основном связано с
PostgreSQL/MySQL send-txn ветками (env-gated БД не заданы), ошибками ОС при
чтении/сканировании connector каталогов и ошибками HTTP bind/signal glue.

Не реализованы: остальные HS-shim endpoints (versions/register/createRoom,
profile, joined_rooms/sync, media и appservice ping — задача 06), outbound
HS→AS transactions, E2EE и backfill (задача 21).
