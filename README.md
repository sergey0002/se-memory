# se-memory (ChatSink)

Пакет/репозиторий: `se-memory`; отображаемое имя продукта — **ChatSink** (решение задачи 01, переименование — только отдельным решением).

Локальный агрегатор истории сообщений (Matrix-sink, плагины, MCP) на Rust. Реализованы базовый конфиг/CLI/bootstrap (01), SQL-слой (02), схема и репозитории (03), единый ingest-путь (04), Matrix CS ingest (05), минимальный homeserver shim и локальный media CAS (06), Hook Engine (08), plugin loader/lifecycle (09), Plugin API и declarative mapper `schemas/*.yaml` с шаблонным read-движком (10), AI-клиент (12) и персистентная AI-очередь с воркерами, дедупом/кэшем, retry/backoff, rate-limit и батчингом (13). `serve` подключает и мигрирует БД, сканирует регистрации appservice и поднимает общий CS/shim API на `server.bind:server.appservice_port`. Живой mautrix-спайк не выполнен и ожидает стенд задачи 07. Состояние кода: `.doc/state/README.md`.

Запуск: `cargo run -- serve` (читает `./config.yaml`, пишет в `logs/app.log`, останавливается по Ctrl-C). Справка: `cargo run -- --help`.
