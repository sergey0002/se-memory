# 01 — Решения по старту и скелет репозитория

**Этап:** M0 · **Порядок:** 1 · **Зависит от:** — · **Блокирует:** 02, 12, 23

## Цель

Зафиксировать стартовые решения (имя пакета, структура workspace) и получить собирающийся скелет: конфиг §17 ТЗ + единый лог + CLI-каркас `serve`. Никакой бизнес-логики.

## Вход

- ТЗ §1 (имя «заменяемо»), §14 (feature flags), §16 (структура файлов), §17 (конфиг целиком)
- Стек окружения: `/home/newuser/projects/.doc/ruststek.md`

## Работы

- [ ] Решение по имени: пакет/репозиторий остаётся `se-memory` (уже создан `cargo init`), отображаемое имя продукта — ChatSink; переименование — только отдельным решением, бинарь при этом не ломаем
- [ ] Cargo workspace из двух членов (аудит C2): корневой тонкий бинарь `se-memory` (`main` только вызывает `core::run`) и библиотека `core/` по структуре §16 ТЗ — builtin-плагины живут модулями внутри `core` (аудит A1); feature flags `sqlite`/`postgres`/`mysql`/`ai`/`mcp`/`kv`/`vectorizer`/`semantic`/`graph`/`media` из §14 (default: sqlite, ai, mcp)
- [ ] Bootstrap и сборка сервера (аудит B8): `core::bootstrap` в фиксированном порядке config → драйвер БД → модули по флагам → плагины/коннекторы → HTTP; роутеры sink (appservice), API и MCP собираются отдельными `Router` в одном axum-процессе по портам конфига §17 — каждая следующая задача подключается только в свой шов, а не создаёт свой сервер
- [ ] `config.yaml` по §17: server/db/ai/modules/hooks/backfill/logging/plugins_dir; секреты только как `*_env`, сам файл без секретов; имена URL-переменных зафиксированы как в §17 (`PG_URL`, `MY_URL` — аудит C1) и едины для всех задач
- [ ] Загрузка конфига (`config` + env overlay), валидация на старте с понятными ошибками
- [ ] Единый лог `logs/app.log`: tracing + tracing-subscriber/appender, ротация по размеру (50 МБ, keep 7), поле `plugin=`
- [ ] CLI-каркас (clap): подкоманды `serve`, `install-plugin`, `backfill`, `import` — пока заглушки с `not implemented` и кодом выхода
- [ ] `.gitignore` (`target/`, `data/`, `logs/`), `data/` и `logs/` с `.gitkeep`, README-заготовка на 5 строк

## Не входит

БД, миграции, HTTP-эндпоинты, плагины (задачи 02+).

## Приёмка

- [ ] `cargo run -- serve` стартует, читает `config.yaml`, пишет стартовую строку в `logs/app.log`, останавливается по Ctrl-C
- [ ] `cargo run -- --help` показывает подкоманды
- [ ] Битый конфиг (неверный `db.driver`) — отказ на старте с внятной ошибкой, не паника
- [ ] Имя пакета/продукта зафиксирован в README и в этом файле

## Проверка

```bash
cargo run --quiet -- --help
cargo run --quiet -- serve   # Ctrl-C через секунду, проверить logs/app.log
cargo test --quiet && cargo clippy --all-targets -- -D warnings && cargo fmt --check
```
