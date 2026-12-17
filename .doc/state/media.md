# Модуль media: превью и метаданные вложений (задача 25, M6)

**Обновлено:** 2026-12-17, ветка `feat/25-media-module`.
Фактическое состояние кода; контракт/приёмка — `.doc/plan/se-memory/tasks/25-media-module.md`.

## Feature flag и зависимости

- `core/Cargo.toml`: `media = ["dep:image", "dep:kamadak-exif"]`.
  Обе зависимости объявлены `optional = true`:
  `image = { version = "0.25.10", optional = true, default-features = false, features = ["jpeg", "png", "gif", "webp"] }`
  и `kamadak-exif = { version = "0.6.2", optional = true }`.
  В `image` включены только jpeg/png/gif/webp и pure-Rust WebP-энкодер;
  `rayon`, avif/tiff/bmp и прочие форматы не тянутся. `ffmpeg` отсутствует
  принципиально (аудит B10).
- Корневой `Cargo.toml` пробрасывает `media = ["se-memory-core/media"]`;
  default-набор — `ai` + `mcp` без `media`. При выключенной фиче модуль
  `core/src/media.rs` не компилируется (`#[cfg(feature = "media")] pub mod media;`),
  зависимости модуля в дерево не попадают (проверено `cargo tree`).
- Runtime-слой: `serve` регистрирует media-хук только при одновременном
  `cfg(feature = "media")` и `modules.media = true` (default конфига — true).
  Если фича выключена или `modules.media=false`, ничего не регистрируется.

## Публичный API (`core/src/media.rs`)

- `MediaProcessor::new(pool: DbPool, files_dir)` + `with_limits(MediaLimits)`
  — обработчик производных поверх CAS; основной метод
  `process_attachment(&AttachmentStored) -> Result<MediaOutcome, MediaError>`.
  `MediaOutcome` — `Processed(MediaMetadata)` или `AlreadyProcessed`.
- `AttachmentStored::from_payload(&serde_json::Value)` парсит payload
  `attachment.stored` §9.1 `{attachment_id, event_id, sha256, disk_path, mime}`
  (`mime` допускается отсутствующим/null).
- `MediaLimits` (default): `max_input_bytes = 20 MiB` (совпадает с upload
  лимитом HS-shim), `max_pixels = 16_000_000`, `max_dimension = 8192`,
  `max_alloc_bytes = 128 MiB`, `thumb_max_dimension = 320`.
- `MediaHookHandler` + `register_media_hook(&HookEngine, pool, files_dir)`
  регистрируют internal-подписчика `attachment.stored` (фаза `PostCommit`,
  plugin `media`) и возвращают `Arc<MediaProcessor>`.
- `MediaError` — типизированные ошибки (`InvalidPayload`, `InvalidSha256`,
  `FileNotFound`, `InvalidDiskPath`, `Io`, `InputTooLarge`,
  `PixelLimitExceeded`, `DimensionLimitExceeded`, `UnsupportedFormat`,
  `Decode`, `Encode`, `Task`, `Repo`).

## Триггер и связь с ingest/hook engine

- `ingest::HookDispatcher` получил метод `post_commit_attachments(&[StoredAttachment])`
  с default no-op (существующие реализации не ломаются).
- `write_batch` собирает внутри ingest-TX только реально вставленные
  `attachments` вместе с `files.disk_path`/`files.mime_type` (join
  `core_media_map`→`files`); после успешного commit `ingest`/`ingest_send`
  вызывают `post_commit(events)` и затем `post_commit_attachments(&attachments)`.
  Повторный event_id не вставляет attachment и `attachment.stored` не эмитит.
- `HookEngine::post_commit_attachments` формирует `HookEvent("attachment.stored")`
  с payload §9.1 и `event_id` = event_id вложения и шлёт через обычный
  post-commit dispatch.
- `MediaHookHandler::post_commit` валидирует payload, сразу возвращает `Ok(())`
  и запускает обработку в `tokio::spawn` (фоновая задача, не в ingest-TX).
  Ошибки обработки логируются и не ломают ingest; невалидный payload
  логируется и игнорируется. `serve` (`core/src/cli.rs`) вызывает
  `register_media_hook(&hooks, pool.clone(), PathBuf::from(&config.files_dir))`
  при включённых feature+config; ingest (`Ingestor::with_hooks`) и HTTP sink
  используют тот же `HookEngine`, поэтому путь работает end-to-end.

## Обработка и хранилище

- Валидация: sha256 — 64 lowercase hex; строка `files` загружается через
  `Repository::get_file`; `files.disk_path` и payload `disk_path` должны
  совпадать с CAS-путём `{xx}/{yy}/{sha256}.bin` (проверка против path
  traversal). Оригинал читается из `files_dir.join(disk_path)`.
- Идемпотентность: если у строки уже есть `width`/`height` и `thumb_path`
  указывает на ожидаемый `{xx}/{yy}/{sha}.thumb.webp`, а файл превью существует
  на диске, возвращается `AlreadyProcessed` без чтения/перезаписи оригинала,
  превью и строки БД. Для не-картинок (аудио/видео) совпадение вычисленных
  метаданных со строкой также даёт `AlreadyProcessed` без UPDATE.
  Если строка уже содержит метаданные, но файл превью пропал, превью
  восстанавливается атомарно (`Processed`), строка не меняется.
- Форматы изображений по содержимому (`image::guess_format`, расширение/имя
  файла не используются): jpeg, png, gif, webp. Размеры читаются из заголовка
  через `image::ImageReader` и проверяются лимитами до полного decode; decode
  повторяется с `image::Limits` (ширина/высота/alloc). EXIF orientation
  (`kamadak-exif`, теги 1–8 для JPEG/PNG/WebP) применяется к превью и
  учитывается в `width`/`height` (ориентированные display-размеры).
- Превью: уменьшение до 320×320 с сохранением пропорций, без апскейла малых
  картинок, кодирование lossless WebP (`image` 0.25 / `image-webp`), запись на
  диск атомарно во временный `.thumb-<ULID>.tmp` в целевом каталоге +
  `sync_all` + `rename`. Физический путь —
  `files_dir/{xx}/{yy}/{sha256}.thumb.webp`; в `files.thumb_path` пишется
  относительный путь `{xx}/{yy}/{sha256}.thumb.webp` (единый стиль с
  `disk_path` `.bin` из задачи 06).
- Метаданные:
  - изображения: `width`, `height`, `mime_type` по формату содержимого
    (`image/jpeg`, `image/png`, `image/gif`, `image/webp`), `thumb_path`;
  - WAV (`RIFF`/`WAVE`): `mime_type = audio/wav`, `duration_ms` best-effort из
    RIFF-чанков `fmt `/`data` (byte_rate/data_size), без ffmpeg;
  - прочие распознанные аудио/видео сигнатуры (FLAC, Ogg, MP3/ID3, MP4/ftyp,
    WebM, AVI): только `mime_type` по содержимому; `duration_ms` остаётся
    NULL; для видео `width`/`height` тоже NULL (аудит B10: ffmpeg не тянем);
  - `files.mime_type` перезаписывается проверенным по содержимому MIME (даже
    если upload прислал другой Content-Type).
- Обновление БД — `Repository::update_file_media`: диалект-независимый
  параметризованный `UPDATE files SET thumb_path=?, mime_type=?, width=?,
  height=?, duration_ms=? WHERE sha256=?` через `DbPool`; неизменяемые поля
  `sha256`, `size_bytes`, `disk_path`, `created_at` не трогаются. Схема и
  миграции не менялись.

## Ошибки и границы

- Битый/неподдерживаемый/слишком большой файл, превышение пикселей/размеров/
  alloc, corrupt header, ошибка I/O: `process_attachment` пишет
  `tracing::warn!(plugin="core", module="media", attachment_id, event_id, sha256,
  error, "media processing failed")` и возвращает `MediaError`; оригинал CAS и
  строка `files` остаются без изменений, временные файлы превью удаляются.
- **Отклонение от формулировки «статус в metadata»**: в схеме `files` нет
  колонки статуса/metadata, а задача требует не менять строку при ошибке;
  поэтому статус ошибки фиксируется логом модуля и возвращаемым `MediaError`,
  отдельная таблица/миграция не добавлялись. В `serve`/фоновой задаче ошибка
  только логируется (в `core_hook_failures` не пишется, т.к. handler вернул
  `Ok(())`, а фоновая задача уже после hook-dispatch).
- Не реализовано (вне задачи v1): извлечение `duration_ms` для видео и
  не-WAV аудио (ffmpeg не тянем, B10), `width`/`height` для видео, хранение
  прочих EXIF-тегов, транскрипция/распознавание аудио-видео, отдача превью/MCP
  (задача 15), GC осиротевших thumb-файлов, отдельный статус ошибок в БД.

## Тесты и покрытие

- `core/tests/media_module.rs` (11 SQLite/fs интеграционных тестов, только с
  `--features media`): png/jpeg фикстуры → `.thumb.webp` (WebP, resize 320×160,
  малая не апскейлится), `thumb_path`/width/height/mime, no-op повторной
  обработки (строка и байты превью не меняются), восстановление пропавшего
  превью, EXIF orientation 6 (поворот размеров и превью), WAV duration=1000 мс
  и MP4 mime/duration=NULL, битый «jpg» с проверкой лога (`module=media`,
  sha, `media processing failed`) и сохранности оригинала/строки, бинарный/
  TIFF/PDF мусор, повреждённый PNG (Decode), лимиты input bytes/pixels/
  dimension/alloc, невалидные sha/путь/отсутствующая строка/отсутствующий
  оригинал, реальная цепочка ingest → `attachment.stored` → фоновая обработка
  (payload §9.1, thumb появляется, битое вложение не ломает ingest), повторный
  event_id не эмитит `attachment.stored`.
- Unit-тесты `media::tests` (9, с `--features media`): парсинг payload,
  sha/CAS/thumb-пути, поддержка форматов, валидация пикселей/размеров,
  EXIF orientation 1–8 и чтение EXIF из JPEG, детект аудио/видео сигнатур,
  WAV-парсер (валидный/битый/усечённый/odd chunk/clamp), Display ошибок.
- Покрытие (LLVM `llvm-tools`/`llvm-cov`, instrumented
  `cargo test --workspace --all-targets --features media`): `core/src/media.rs`
  — **91.62% строк, 92.43% регионов, 88.14% функций** (фильтр включает inline
  `#[cfg(test)]`-код; непокрытые строки — в основном макроросширения
  `tracing` (llvm-cov показывает их как 0 при реальном срабатывании логов),
  OS/glue-ветви записи/rename превью, гонка `update_file_media` с удалением
  строки и практически недостижимые ошибки WebP-энкодера; env-gated PG/MySQL
  SQL-ветви `Repository::get_file`/`update_file_media` локально не
  исполняются — только SQLite-тесты). Общий замер по `core/src/*.rs` до
  финальной чистки: 85.43% строк.
- Проверки: default workspace — 214 тестов зелёные; `--no-default-features` —
  213 (без cfg-теста bootstrap); `--features media` — 234 (149 unit + 11
  `media_module` + остальные интеграционные). `cargo fmt --check`,
  `cargo clippy --all-targets -- -D warnings` (default, `--features media`,
  `--all-features`) успешны. `cargo tree` без `media` не содержит
  `image`/`image-webp`/`kamadak-exif`/`png`/`zune-jpeg`/`gif`; с
  `--features media` они присутствуют. В CI job `check` добавлен прогон
  `cargo test --workspace --all-targets --features media`.
- При выключенной фиче тесты `media_module` пустые (0 тестов) и модуль не
  компилируется.
