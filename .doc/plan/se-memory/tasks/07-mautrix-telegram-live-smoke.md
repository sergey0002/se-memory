# 07 — Smoke с mautrix-telegram: live-поток end-to-end

**Этап:** M1 · **Порядок:** 7 · **Зависит от:** 05, 06 · **Закрывает:** критерий M1

## Прогресс 2026-12-19 (стенд подготовлен, live-логин ещё заблокирован)

- Выбран maintained bridgev2 Go: `mautrix/telegram` **`v0.2612.0`** (`mautrix-telegram
  v26.12`, sha256 `e5311399…b97c2b`), пин и `cs_calls` — в `driver.yaml`.
  Legacy Python mautrix-telegram не используется.
- Добавлен `matrix_connectors/telegram/stand/` (`prepare.sh`, `run.sh`,
  `config.bridge.yaml`, `README.md`): скачивание бинаря с проверкой sha256,
  генерация `config.yaml`/`registration.yaml` штатной командой `-g` в
  `tmp/telegram-stand/` (каталоги `0700`, файлы `0600`), sink-конфиг с
  `connectors_dir` в `tmp/`, `encryption.allow: false`, `homeserver.address:
  http://127.0.0.1:8080`, `domain: localhost`.
- Фактический старт моста против sink (без Telegram-логина): все стартовые
  CS-вызовы 200 — `versions`, `register` (`m.login.application_service`),
  `account/whoami`, `appservice/{id}/ping`, `media/config`,
  `profile/displayname`, `profile/avatar_url` (аватар отключён пустым
  `appservice.bot.avatar`, иначе bridge скачивает mxc-аватар и получает 404).
  Для этого в shim добавлены `whoami`, `media/config`, `avatar_url` (задача 06
  дореализована по логу моста) и тест
  `hs_shim.rs::bridge_startup_contract_whoami_media_config_and_avatar`.
- **Не выполнено (блокер):** реальный тестовый Telegram-аккаунт. В
  `tmp/telegram-stand.env` пока заглушки `TG_API_ID`/`TG_API_HASH`/`TG_PHONE`
  (my.telegram.org ранее отдавал `Too many attempts`). Поэтому live-логин,
  сообщение из Telegram, эдит/удаление, повтор txn на рестарте моста, замер
  RAM/time и CS-вызовы этапа логина/порталов — все ещё не проверены; чекбоксы
  ниже не отмечены. Нужно вписать реальные значения в
  `tmp/telegram-stand.env` и выполнить `stand/prepare.sh` + `stand/run.sh`.

## Цель

Доказать, что sink работает с реальным мостом: логин, portal-комната, live-сообщенияTelegram → `events`+`messages`. Попутно собрать фактический список CS-вызовов моста и дозакрыть shim (06).

## Вход

- ТЗ §8.2 примечание, §20 критерий M1; задачи 05, 06
- Отдельный тестовый TG-аккаунт (не основной!), конфиг моста до первого логина

## Работы

- [ ] Стенд: mautrix-telegram **зафиксированной версии** (пин в driver.yaml, бинарь/образ не «latest») с `homeserver.url` на наш sink (127.0.0.1:8080); `registration.yaml` генерируется штатной командой моста и прописывается в `matrix_connectors/telegram/`; `as_token`/`hs_token` — не в git (env/локальный файл 0600); тестовый TG-аккаунт отдельный от основного; в конфиге моста обязателен `encryption: false` (аудит X-B4: HS-shim шифрованные комнаты не тянет, мосты сами расшифровывают и отдают plaintext); тип моста зафиксирован по upstream на момент стенда (аудит X-M10: mautrix-telegram legacy-Python vs bridgev2-Go — проверить, какой релиз maintained и совместим с bridgekit-контрактом задачи 06, выбор и версия — в driver.yaml)
- [ ] Включить лог обращений моста к homeserver (shim WARN/404-лог из 06); прогнать логин → создать чат → отправить себе сообщение из Telegram
- [ ] По логу дореализовать недостающие CS-вызовы в shim (06) до чистого live-потока; зафиксировать итоговый список в `matrix_connectors/telegram/driver.yaml`
- [ ] Проверить: повторная доставка транзакции (рестарт моста) не плодит дубли; эдит и удаление в Telegram видны в проекции
- [ ] Замер RAM процесса sink в idle на SQLite и времени приёма батча по методике аудита C4: idle — серия `ps -o rss=` после warm-up (медиана), пик приёма — `/usr/bin/time -v`; обе цифры записать в этот файл

## Не входит

Backfill истории (настройка до логина — в стенде допустимо включить ограниченный, но полнота выгрузки — задача 21), другие мессенджеры.

## Приёмка

- [ ] Сообщение из реального Telegram появилось в `messages` с полным текстом и верным `origin_server_ts`
- [ ] В логе моста нет ошибок обращений к homeserver; список CS-вызовов зафиксирован в driver.yaml
- [ ] RAM idle ≤ 30 МБ; повтор txn без дублей (критерий M1 ТЗ)

## Проверка

```bash
# ручные шаги стенда по driver.yaml; контрольные SQL:
# SELECT count(*) FROM events; SELECT text_body FROM messages ORDER BY origin_server_ts DESC LIMIT 5;
ps -o rss= -p <pid-sink>
```
