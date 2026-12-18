# 06 — HS-shim: спайк по логам моста (фаза A) + полный shim и media CAS (фаза B)

**Этап:** M1 · **Порядок:** 6 · **Зависит от:** 05 · **Блокирует:** 07, 25

> Ревизия X-B5: HS-shim — главный риск M1, поэтому вынесен спайк фазой A с гейтом до достройки фазы B. Направление исправлено (X-B1): мост пишет в sink через CS API (задача 05), shim — всё остальное, что мост дёргает как homeserver.

## Цель

Фаза A: поднять реальный mautrix-мост против sink и собрать фактический контракт его CS-вызовов. Фаза B: реализовать shim по контракту + media upload→CAS. Критерий фазы A — гейт: мост стартует и доставляет ≥1 реальное событие в БД.

## Вход

- ТЗ §8.2 (стартовый список — не догма), задача 05 (send/state + реестр appservice’ов), задача 03 (`core_media_map`, `files`)
- Референс bridgekit (ConnectChats) — инвентарь эндпоинтов, которые реально требует bridgev2

## Работы — фаза A (спайк, гейт)

> **Статус (2026-12-19):** стартовая часть выполнена на стенде 07 — пин
> mautrix-telegram `v0.2612.0` (bridgev2 Go) стартует против sink, стартовые
> `cs_calls` (`versions`, `register`, `whoami`, `ping`, `media/config`,
> `profile/displayname|avatar_url`) записаны в `driver.yaml`; для shim
> дореализованы `whoami`/`media/config`/`avatar_url`. Живой Telegram-логин,
> ≥1 сообщение и CS-вызовы этапа логина/порталов всё ещё не выполнены — нет
> реальных кредов тестового аккаунта (`tmp/telegram-stand.env`); чекбоксы
> фазы A не закрыты.

- [ ] Логирующая заглушка: все `/_matrix/*` → 404 с санитизированным логом (method, path, query-ключи — без токенов и тел с секретами) поверх уже рабочих send/state из 05
- [ ] Поднять mautrix-telegram (пин версии — задача 07) против sink: пройти его старт (appservice-пинг/register/login/createRoom/join — что реально вызовет), отправить ≥1 сообщение из мессенджера, увидеть его в `events`+`messages`
- [ ] Зафиксировать контракт: список CS-вызовов моста (method+path+ожидаемый ответ) — в `matrix_connectors/telegram/driver.yaml`, секция `cs_calls`; расхождения с §8.2 ТЗ отметить
- [ ] **Гейт:** без ≥1 доставленного события и записанного контракта фаза B не начинается; если мост требует исходящих HS→AS транзакций — отдельное решение (см. «не делаем» в 05), не тихое расползание scope

## Работы — фаза B (полный shim по контракту)

- [x] Эндпоинты из контракта + стартовый список §8.2: `GET /_matrix/client/versions` (статика), register appservice (по факту спайка: kind=appservice с Bearer as_token; login appservice `m.login.application_service` **не реализован** — 404, необходимость проверит фаза A/задача 07), `createRoom` (создаёт `chats`, возвращает room_id в нашем server_name), `joined_rooms`, минимальный `sync` (пустой/заглушечный в объёме, достаточном мосту с логов спайка), profile get/put (displayname в metadata участников), appservice ping
- [x] Media upload — основной путь файлов (X-S6): `POST /_matrix/media/v3/upload` (auth как в 05: as_token+user_id) → поток чанками во временный файл (лимит 20 MiB; превышение → JSON `413 M_TOO_LARGE`) → SHA-256 → CAS `data/files/{xx}/{yy}/{sha256}.bin` + строка `files` + `core_media_map` (сгенерированный mxc `mxc://<server_name>/<id>` → sha256) → ответ `{content_uri}`. Дедуп: повторная загрузка того же контента не пишет второй файл. Attachment-строку при этом **не** создаём (event_id ещё не существует) — её ставит ingest при событии с этим mxc (задача 04)
- [x] Media download: `GET /_matrix/media/v3/download/{server}/{id}` — отдать байты из CAS по `core_media_map`; нет в карте → 404. Проксирования внешней/федеративной медиа нет (federation вне v1)
- [x] Аватары — тот же upload→CAS путь (`avatar_sha256` в chats/participants проставит ingest по правилам 04)
- [ ] E2EE жёстко выключено (X-B4): во всех конфигах коннекторов `encryption: false` — требование фиксируется в driver.yaml каждого коннектора; события `m.room.encrypted` если придут — сохраняются сырыми в `events`, проекции в `messages` не получают текста (это не ошибка)
- [x] Keys-эндпоинты (`/keys/upload|query|claim` и т.п.) не реализуем: при `encryption:false` мост их не дёргает; если спайк фазы A показал вызовы — это находка для driver.yaml, а не повод молча писать половину E2EE

Решения реализации §8.2, не подтверждённые живым bridge: register использует
Bearer as_token и возвращает его как фиктивный access_token (login
`m.login.application_service` не реализован — 404); ping реализован
только в направлении AS→HS (`/_matrix/client/v1/appservice/{id}/ping`).
CAS root — конфиг `files_dir` (default `data/files`), mxc ID — SHA-256, CAS
suffix — `.bin`; детали и ограничения перечислены в `.doc/state/hs-shim.md`.
Коннекторные `driver.yaml` отсутствуют до задачи 07; поэтому настройка
`encryption: false` в них остаётся открытой, хотя ingest raw-only семантика и
обязательное E2EE-ограничение задокументированы.

## Не входит

Превью/метаданные медиа (25 — триггер `attachment.stored` после CAS), federation, настоящий sync, входящий `/transactions` (см. 05).

## Приёмка

- [ ] Фаза A: ≥1 реальное событие от живого моста в БД; контракт `cs_calls` записан в driver.yaml; гейт отмечен в этом файле
- [ ] Фаза B: мост проходит старт без ошибок homeserver-вызовов в его логе; неизвестный путь → 404 + WARN-строка в нашем логе, не паника
- [x] Upload одного файла двумя сообщениями: одна строка `files`, один файл на диске, два `attachments` после событий; download по mxc отдаёт те же байты; неизвестный mxc → 404
- [ ] Конфиг моста с `encryption:false` зафиксирован; plaintext-секретов (as_token/hs_token) в логах sink нет

> Реализация фазы B и локальные SQLite тесты готовы; критерии живого старта
> моста и connector `driver.yaml` остаются незакрытыми до стенда задачи 07.

## Проверка

```bash
cargo test --quiet --test hs_shim --test cs_ingest
# фаза A/B - стенд задачи 07; контроль: SELECT count(*) FROM events;
```
