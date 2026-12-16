# 02 — Драйверы sqlx и раннер миграций

**Этап:** M1 · **Порядок:** 2 · **Зависит от:** 01 · **Блокирует:** 03, 09

## Цель

Слой доступа к БД: один код, три драйвера (SQLite/PostgreSQL/MySQL) переключаются конфигом, миграции применяются идемпотентно. Ядро и плагины работают через трейт драйвера (ТЗ §6.1).

## Вход

- ТЗ §6.1, §6.3, §7 (портабельные соглашения), NFR-4, NFR-5
- Задача 01 (feature flags, конфиг `db`)

## Работы

- [x] Диспетчер драйверов (аудит A2): пулы sqlx разных типов единым трейтом не выражаются, поэтому `enum DbPool { Sqlite(SqlitePool), Postgres(PgPool), MySql(MySqlPool) }` с методами-«швами» (`execute`, `fetch`, `begin_tx` (не вводится, см. storage.md)) и match по варианту; трейт `SqlDriver` — только операции драйвера (`migrate`, `dialect`), не тип пула. `Dialect`: плейсхолдеры (`?` vs `$1`), upsert-синтаксис, FTS-набор — per-backend
- [x] Per-connection init-хук драйвера (`after_connect`, аудит A7): место, куда позже встанет регистрация sqlite-vec и `PRAGMA foreign_keys=ON` для SQLite; хук пула, не разовая настройка одного соединения
- [x] Пулы: SQLite WAL + `busy_timeout`, pool size из конфига (default 3, диапазон 2–5 по NFR-1); PG/MySQL — по `url_env`
- [x] Все три SQL-бэкенда sqlx в сборке всегда (аудит B3): фичи `sqlite+postgres+mysql` у sqlx включены в default/release любого бинаря, `db.driver` в конфиге выбирает рантайм; сборка только с одним драйвером не является релизным артефактом. Не-SQL модули — единственные настоящие feature flags (задача 01)
- [x] CI-матрица ×3 СУБД (аудит M9): GitHub Actions (репо на GitHub) — матрица sqlite (файл)/postgres/mysql (service-контейнеры): миграции common+per-backend применяются с нуля, интеграционные тесты драйвера/миграций зелёные на всех трёх; локально те же тесты env-gated (правило плана)
- [x] Runtime API sqlx (`query`/`query_as` с параметрами), **без** compile-time `query!` — иначе сборка требует живых трёх БД
- [x] Раннер миграций: каталоги `migrations/{common,sqlite,postgres,mysql}`; два мигратора подряд — сначала common, затем backend-набор — в одну таблицу учёта с checksum, повторный запуск — no-op; именование файлов в общем порядке следования `NNNN_common_<name>.sql`, затем `NNNNNNNN_<backend>_<name>.sql` (аудит A2: одним `sqlx::migrate!` общий+backend набор не собирается)
- [x] ULID-генератор (`ulid` crate) и ISO-8601 время — приложение, не дефолты БД (NFR-4)
- [x] SQLite-библиотека (аудит C3): выбран **bundled SQLite** (sqlx feature `sqlite`) — в системе только `libsqlite3.so.0` без dev-симлинка/заголовков; записано в `.doc/state/storage.md`
- [x] Тестовые БД (аудит B9): интеграционные тесты PG/MySQL только при `SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL` в env (иначе skip), SQLite — всегда на временной БД; локально URL’ы берутся из devstack-стендов
- [x] Ошибки БД → `thiserror`-типы домена, без утечки текста запроса с параметрами в лог

## Не входит

Доменные таблицы и репозитории (03), FTS-содержимое (03, только каркас каталогов здесь).

## Приёмка

- [x] Один и тот же бинарь стартует на SQLite без внешних процессов; на PG и MySQL (стенды devstack: postgres 5432, mysql 3307) применяет common-миграции
- [x] Повторный старт не накатывает применённые миграции повторно; подмена файла миграции ловится по checksum
- [x] RAM idle процесса на SQLite ≤ 30 МБ (замер `ps`/метрикой процесса)

## Проверка

```bash
cargo run --quiet -- serve   # sqlite: мигрирует, второй старт — no-op
cargo test --quiet           # тесты драйвера/миграций на временной SQLite
```
