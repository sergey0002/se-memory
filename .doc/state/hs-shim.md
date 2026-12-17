# Matrix homeserver shim и media CAS (задача 06, M1)

**Обновлено:** 2026-12-16 (правки по аудиту задачи 06), ветка `fix/audit-06`.
Реализованный контракт описывает стартовый список ТЗ §8.2 и доступный референс
задачи; живой mautrix-клиент в этой среде не запускался.

## HTTP surface

Один router в `core/src/sink/matrix_cs.rs` объединяет CS ingest задачи 05,
homeserver shim и локальный media endpoint:

| Метод и путь | Поведение |
|---|---|
| `GET /_matrix/client/versions` | Статический список Matrix CS versions до `v1.11`. |
| `POST /_matrix/client/v3/register` | Принимает только Bearer as_token из реестра (параметр `kind` может быть `appservice`); возвращает sender user ID и тот же appservice token как фиктивный `access_token`, чтобы последующие CS запросы проходили существующую auth-проверку. Другие `kind` → `400 M_INVALID_PARAM`. |
| `POST /_matrix/client/v3/login` | Не реализован: `m.login.application_service` попадает в fallback и получает `404 M_UNRECOGNIZED`; register выдаёт фиктивный `access_token`. Необходимость login проверит фаза A/задача 07. |
| `POST /_matrix/client/v3/createRoom` | Создаёт `chats` с source appservice; ID `!<ULID>:<server_name>`, ответ `{"room_id": ...}`. Хранит `name`, `topic`; переданный alias сохраняется в metadata. |
| `PUT /_matrix/client/v3/rooms/{room}/send/{type}/{txn}` (+ r0) | CS ingest задачи 05, без изменения идемпотентности и hook semantics. |
| `PUT /_matrix/client/v3/rooms/{room}/state/{type}/{key}` | CS state ingest задачи 05. |
| `GET/PUT /_matrix/client/v3/profile/{user_id}` | GET возвращает displayname, если он известен; PUT поддерживается на `/displayname`. |
| `GET/PUT /_matrix/client/v3/profile/{user_id}/displayname` | Читает/записывает displayname в `participants`; разрешены sender appservice и user ID из users namespace. |
| `GET /_matrix/client/v3/joined_rooms` | Список `chat_id` для source appservice. |
| `GET /_matrix/client/v3/sync` | Заглушка: уникальный `next_batch` и пустой `rooms.join`. Настоящий sync не выполняется. |
| `POST /_matrix/client/v1/appservice/{appservice_id}/ping` | AS→HS MSC2659 минимум: авторизует as_token, сверяет appservice ID и отвечает `{"duration_ms":0}`. HS→AS ping не реализован. |
| `POST /_matrix/media/{v3,r0}/upload` | Авторизация тем же as_token и `?user_id=`; тело читается чанками в temp-файл с инкрементальным SHA-256 и лимитом 20 MiB (превышение → JSON `413 M_TOO_LARGE`), затем атомарная публикация в CAS и ответ `content_uri`. Полное тело в RAM не буферизуется. |
| `GET /_matrix/media/{v3,r0}/download/{server}/{id}` | Намеренно без Bearer (legacy Matrix media): только локальный настроенный server_name и валидный 64-hex sha256; проверяет `files`/`core_media_map` и CAS disk_path, отдаёт файл и MIME type, без federation/proxy. |

Неизвестный маршрут получает `404 {"errcode":"M_UNRECOGNIZED"}`; известный
путь с неподдерживаемым методом получает `405 {"errcode":"M_UNRECOGNIZED"}`.
В обоих случаях WARN логирует метод и фиксированный path-класс (`/_matrix/*`
или `/<unmatched>`), но не URL, query, user ID, номера телефонов или токены.
`/_matrix/app/v1/transactions/{txnId}`, login и E2EE keys эндпоинты
отсутствуют.

## Media CAS

- CAS root — `files_dir` в корневом `config.yaml`, по умолчанию `data/files`.
  Тесты передают изолированный каталог в системном temp с уникальным суффиксом.
- Путь объекта относительный к root:
  `{первые 2 hex}/{следующие 2 hex}/{sha256}.bin`. Расширение `.bin` выбрано
  намеренно: оно детерминировано содержимым и не зависит от пользовательского
  имени файла или потенциально меняющегося MIME. Upload читает `Body` чанками
  в уникальный `.upload-<ULID>.tmp` в `files_dir`, параллельно считает SHA-256 и
  проверяет лимит 20 MiB на каждом чанке; при превышении или ошибке чтения/записи
  temp удаляется, ответ на превышение — JSON `413 M_TOO_LARGE`. После `sync_all`
  завершённый temp публикуется rename в CAS; если объект уже существует (дедуп),
  temp удаляется. Одинаковые uploads имеют один CAS путь и одну строку `files`.
- MXC стабилен: `mxc://<server_name>/<sha256>`. `core_media_map` связывает его
  с SHA-256; SQL FK гарантирует ссылку на `files`. Пользовательский filename
  не участвует в пути и не создаёт attachment. Ingest задачи 04 связывает
  MXC-событие с уже загруженным файлом.
- Upload публикует CAS-файл до записи в БД. `insert_file` и `upsert_media_map`
  выполняются раздельно, не в одной транзакции. При ошибке `insert_file` новый
  (не дедупнутый) файл best-effort удаляется; ранее существовавший/дедупнутый
  файл не удаляется. Если `insert_file` успешен, а `upsert_media_map` упал,
  файл остаётся (на него ссылается строка `files`), повторный upload того же
  контента может восстановить map. Падение процесса или гонка между публикацией
  файла и записью в БД могут оставить orphan CAS-файл — для таких объектов нужен
  будущий GC.
- Превью и метаданные вложений не генерируются shim’ом: upload создаёт строку
  `files` с `thumb_path=NULL`, а модуль media (задача 25) после ingest
  `attachment.stored` пишет превью в `{xx}/{yy}/{sha256}.thumb.webp`
  относительно `files_dir` и обновляет `files.thumb_path`/`width`/`height`/
  `mime_type` (см. [media.md](media.md)).
- Download намеренно не требует Bearer (legacy Matrix media): принимает только
  точный настроенный `server_name` и 64 lowercase hex символа, находит файл по
  `core_media_map`+`files`, проверяет совпадение `files.sha256` с id и
  сохранённый CAS-relative `disk_path` против ожидаемого пути. Неизвестный
  mxc/файл или некорректные/несовпадающие строки БД → Matrix JSON `404
  M_NOT_FOUND` без паники. Upload ограничен 20 MiB; лимит соблюдается и для
  chunked-тела, ответ превышения — JSON `413 M_TOO_LARGE`.
- Аватары проходят тем же upload→CAS путём; отдельный endpoint не добавлялся.
  `encryption:false` — обязательная политика конфигурации коннекторов. Если
  `m.room.encrypted` всё же поступит, ingest сохраняет его как raw event без
  текстовой проекции. Файла `driver.yaml` пока нет, так как коннектор/стенд
  появится в задаче 07.

## Стадия проверки и ограничения

- Фаза B проверена SQLite HTTP-тестами: versions/register/createRoom,
  joined_rooms/sync, profile, ping, unknown 404, wrong-method 405 JSON,
  upload auth/limit/JSON 413, CAS/map dedup, v3/r0 download, bytes/MIME,
  неизвестный mxc и регрессии некорректных строк `files`/`core_media_map`;
  отдельный тест проверяет best-effort cleanup нового CAS-файла при ошибке БД
  и сохранение существующего/дедупнутого файла. Существующие CS ingest и
  ingest attachment тесты остаются зелёными.
- Проверка workspace: `cargo test` — **184** теста; `cargo test
  --no-default-features` — **183**; `cargo fmt --check` и `cargo clippy
  --all-targets -- -D warnings` успешны.
- LLVM coverage (замер до правок аудита; `llvm-tools-preview`, instrumented `cargo test
  --workspace --all-targets`, `core/src/*.rs` + `src/main.rs`, включая inline
  test code): **89.72% строк**, 89.84% регионов, 92.65% функций. В
  `matrix_cs.rs` — **94.75% строк**, 92.08% регионов, 90.32% функций. Чистые
  CAS/path/MIME helper-ветки покрыты тестами; остаток shim в основном —
  принудительно не вызываемые SQL/FS failure handling, cleanup на ошибках ОС и
  legacy CS ingest error paths.
- Общие непокрытые пути: env-gated PostgreSQL/MySQL операции (test URL не
  заданы), а также ОС/runtime glue — media filesystem failure/cleanup,
  connector scan races, HTTP bind/signal errors и SQL backend failures.
- **Фаза A не выполнена:** нет реального Telegram-аккаунта и mautrix-моста.
  Гейт остаётся открытым до стенда задачи 07: нужны фактический старт,
  доставленное живое событие в `events`/`messages` и зафиксированный
  `cs_calls` в connector `driver.yaml`. CS контракт сейчас основан на §8.2 и
  референсном инвентаре bridgekit; логи или фактические вызовы не выдумывались.
- Не проверялись вызовы/ответы живого моста. Нет federation, outbound HS→AS
  transactions, настоящего sync, E2EE/keys и очереди скачивания внешней медиа.
