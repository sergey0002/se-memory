# 25 — Модуль media: превью и метаданные вложений

**Этап:** M6 · **Порядок:** 25 · **Зависит от:** 06 · **Параллельно:** в любой момент после 06

## Цель

Держимые производные поверх CAS (задача 06): превью изображений и метаданные файлов/аудио — асинхронно, с сохранением дедупа по SHA-256 и бюджета RAM (ТЗ §6.3, §14, §18).

## Вход

- ТЗ §6.3, §14 (`media`), §18 (media: `image`, `webp`, exif); CAS из задачи 06, хук `attachment.stored` (08)

## Работы

- [x] Feature flag `media`: крейты `image` (+webp), exif; выключен → зависимостей модуля в бинаре нет (проверка `cargo tree`) — сделано: optional `image 0.25.10` (features jpeg/png/gif/webp, default-features=false) и `kamadak-exif 0.6.2`, default без `media`; см. `.doc/state/media.md`
- [x] Генерация превью: `image` → resize/конвертация в webp → `files/{xx}/{yy}/{sha256}.thumb.webp` (путь в `files.thumb_path`); лимиты входного размера/пикселей против zip-бомб — сделано: относительный `thumb_path` `{xx}/{yy}/{sha}.thumb.webp` от `files_dir`, атомарная запись, лимиты 20 MiB / 16 MP / 8192 / 128 MiB alloc
- [x] Метаданные: размер уже есть в 06; добавить width/height (картинки/видео по доступным средствам), duration_ms (аудио — где читается из контейнера/exif; видео в v1 — NULL допустим и ожидаем, ffmpeg в бинарь не тянем, аудит B10), mime-верификацию по содержимому, а не расширению — сделано: width/height с EXIF-orientation для jpeg/png/gif/webp, mime по содержимому, WAV duration из RIFF, видео/прочее аудио duration=NULL без ffmpeg
- [x] Триггер: post_commit хук `attachment.stored` → фоновая задача (не в ingest-TX); идемпотентность — повторная обработка того же sha256 ничего не пересоздаёт — сделано: ingest→`post_commit_attachments`→`HookEngine` `attachment.stored`, `MediaHookHandler` запускает tokio-задачу; повторный вызов — `AlreadyProcessed` no-op
- [x] Ошибки (битый файл, неподдерживаемый формат): лог + статус в metadata, ingest и CAS-оригинал не страдают — сделано: `tracing` warn (`plugin=core module=media`) + `MediaError`; отдельной колонки статуса в схеме `files` нет, строка/original не изменяются, ingest не падает

## Не входит

Скачивание медиа с мостов (06), распознавание/транскрипция аудио-видео (нет в ТЗ v1), отдача медиа MCP (только метаданные/ссылки — задача 15).

## Приёмка

- [x] Фикстура jpg/png → thumb.webp создан, `thumb_path` заполнен, повторная обработка — no-op — тесты `core/tests/media_module.rs`
- [x] Битый «jpg» (текст с расширением) → ошибка в логе модуля, оригинал и запись `files` на месте — проверено тестами (лог + сохранность строки/оригинала), в т.ч. через hook
- [x] `cargo tree` без фичи `media` не содержит `image`/webp-крейтов — проверено `cargo tree --no-default-features` и default

## Проверка

```bash
cargo test --quiet --features media --test media_module
```
