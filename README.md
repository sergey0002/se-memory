# se-memory (ChatSink)

Пакет/репозиторий: `se-memory`; отображаемое имя продукта — **ChatSink** (решение задачи 01, переименование — только отдельным решением).

Локальный агрегатор истории сообщений (Matrix-sink, плагины, MCP) на Rust. Сейчас реализованы M0 (скелет репозитория: конфиг §17 ТЗ, единый лог, CLI-каркас, bootstrap-шов) и задача 02 (SQL-слой: sqlx-драйверы SQLite/PostgreSQL/MySQL, пулы, раннер миграций с checksum, CI-матрица). `serve` подключает БД по `db.driver` и применяет миграции из `core/migrations`. Схема таблиц — задача 03; HTTP/плагины/MCP — далее. Состояние кода: `.doc/state/foundation.md`, `.doc/state/storage.md`.

Запуск: `cargo run -- serve` (читает `./config.yaml`, пишет в `logs/app.log`, останавливается по Ctrl-C). Справка: `cargo run -- --help`.
