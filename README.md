# se-memory (ChatSink)

Пакет/репозиторий: `se-memory`; отображаемое имя продукта — **ChatSink** (решение задачи 01, переименование — только отдельным решением).

Локальный агрегатор истории сообщений (Matrix-sink, плагины, MCP) на Rust. Реализованы базовый конфиг/CLI/bootstrap (01), SQL-слой (02), схема и репозитории (03), единый ingest-путь (04) и Matrix CS ingest (05). `serve` подключает и мигрирует БД, сканирует регистрации appservice и поднимает CS API sink на `server.bind:server.appservice_port`. Состояние кода: `.doc/state/README.md`.

Запуск: `cargo run -- serve` (читает `./config.yaml`, пишет в `logs/app.log`, останавливается по Ctrl-C). Справка: `cargo run -- --help`.
