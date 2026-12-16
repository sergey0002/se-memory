# Foundation: workspace, конфиг, лог, CLI, bootstrap (задача 01, M0)

**Обновлено:** задача 01 (M0, скелет репозитория), ветка `feat/01-repo-skeleton`.
Фактическое состояние кода; планы — в `.doc/plan/`, здесь только реализованное
и явно помеченное нереализованное.

## Имена и решение по переименованию

- Пакет/репозиторий/бинарь: **`se-memory`** (решение задачи 01; переименование —
  только отдельным решением, бинарь при этом не ломаем).
- Отображаемое имя продукта: **ChatSink**.
- Библиотека: пакет `se-memory-core`, crate-имя **`se_memory_core`** — никогда
  `core`, иначе stdlib `core` затеняется. В `src/main.rs` — `use se_memory_core as core;`.

## Структура workspace

Два члена (`[workspace] members = [".", "core"]`, `default-members` те же):

| Путь | Что |
|---|---|
| `Cargo.toml` (корень) | Пакет-бинарь `se-memory`. Зависит от `se-memory-core` (`default-features = false`) и пробрасывает feature-флаги корня в core (см. ниже). |
| `src/main.rs` | Тонкий бинарь: `main` только вызывает `se_memory_core::run()` и выходит с её кодом. Никакой логики. |
| `core/Cargo.toml` | Пакет `se-memory-core`, библиотека `se_memory_core`. |
| `core/src/lib.rs` | Точка входа библиотеки: модули + `run()` (argv без argv[0] → `cli::run_cli`). |
| `core/src/config.rs` | Конфиг §17: структуры, дефолты, валидация, `*_env`-секреты. |
| `core/src/logging.rs` | Единый лог `logs/app.log`, ротация по размеру, поле `plugin=`. |
| `core/src/cli.rs` | Clap-каркас: `serve` (работает) + три заглушки; коды выхода. |
| `core/src/bootstrap.rs` | Bootstrap-шов (аудит B8): валидация конфига → `BootstrapInfo`. |
| `tests/cli.rs` | Интеграционные тесты реального бинаря. |
| `config.yaml` | Конфиг по §17, без секретов (только имена env-переменных). |
| `core/migrations/{common,sqlite,postgres,mysql}/` | Каталоги созданы (`common` — общее ядро миграций, задача 02); в репозитории пустыми не хранятся (git пустые каталоги не берёт), наполнит задача 02. |
| `data/`, `logs/`, `plugins/`, `matrix_connectors/` | Runtime-каталоги в рабочем дереве; содержимое в git не попадает (`.gitignore`), каталоги при необходимости создаёт код (лог — `create_dir_all` родителя). |

Builtin-плагины по аудиту A1 будут жить модулями внутри `core`, а не
отдельными крейтами — структура выше это уже предполагает.

## Feature flags (аудит B3, M8)

Два неперемешиваемых слоя: **compile-feature** = что скомпилировано в бинарь,
**runtime-config** = что включено конфигом.

- **SQL-драйверы — НЕ feature flags.** Бэкенды sqlx `sqlite`+`postgres`+`mysql`
  в release-сборке включены **всегда все три** (подключит безусловно задача 02;
  в скелете sqlx ещё нет — зависимостей под фичи не тянем). Выбор СУБД —
  **только** `db.driver` в `config.yaml` (+2–4 МБ бинаря, 0 RAM). В `core`
  фич `sqlite/postgres/mysql` нет; `bootstrap::compiled_modules()` их никогда
  не перечисляет (это проверено тестом).
- **Настоящие feature flags — только не-SQL модули:**
  `ai`, `mcp`, `kv`, `vectorizer`, `semantic` (зависит от `vectorizer`), `graph`, `media`.
  Default в обоих пакетах: **`ai` + `mcp`**.
- Корневой пакет пробрасывает флаги в core (`ai = ["se-memory-core/ai"]` и т.д.),
  зависимость объявлена с `default-features = false`, поэтому набор бинаря
  управляется именно корневыми флагами:
  `cargo build` (ai+mcp), `cargo build --no-default-features`,
  `cargo build --all-features` — все три комбинации проверяются.
- Runtime-переключатели модулей (`modules.kv/vectorizer/semantic/graph/media`,
  `ai.enabled`) — отдельный слой в конфиге; сверка плагинных
  `requires_modules` с **обоими** слоями — задача 09.
- Флаги пока декларативны: ни один модуль ещё не гейтится `#[cfg(feature)]`
  в продуктовом коде (единственное место — `compiled_modules()` в bootstrap).
  Бэкенд-крейты (rmcp, redb и т.д.) подключают их владельцы-задачи (23 и др.).

## Конфиг (`config.yaml`, §17)

Секции: `server` (bind, три порта, `mcp_bearer_env`), `db` (`driver`,
`sqlite{path,wal,pool}`, `postgres{url_env,pool}`, `mysql{url_env,pool}`),
`ai` (enabled, base_url, `api_key_env`, model, queue, cache), `modules`
(kv/vectorizer/semantic/graph/media/graph_backend), `hooks`
(pre_commit_timeout_ms, default_on_error), `backfill` (cron, batch_pause_ms),
`logging` (file, level, rotate_mb, keep_files), `plugins_dir`, `connectors_dir`.

- **Секреты в файле не живут**: поля `*_env` хранят только *имена* переменных
  окружения; значения резолвятся lookup-closure (`config::env_lookup` в проде,
  фиктивная mapa в тестах — тесты процессное окружение не мутируют, кроме
  чтения заведомо отсутствующей переменной и `PATH`).
- Имена URL-переменных зафиксированы (§17, аудит C1): **`PG_URL`**, **`MY_URL`**
  (дефолты `db.postgres.url_env` / `db.mysql.url_env`). Прочие: `CHATSINK_MCP_TOKEN`
  (`server.mcp_bearer_env`), `CHATSINK_AI_KEY` (`ai.api_key_env`).
- Дефолты из примера §17: bind `127.0.0.1`, порты 8080/8085/8090,
  sqlite `data/chatsink.db` wal pool 3, pg/my pool 5, AI
  `http://127.0.0.1:8081/v1` модель `qwen4-35b-a3b` (workers 2, 30 rpm,
  3 попытки; кеш 30 дней), модули: media=true, остальные false,
  hooks 100 мс / rollback, backfill cron `0 4 * * *` пауза 500 мс,
  лог `logs/app.log` info 50 МБ keep 7, `plugins`, `matrix_connectors`.
  Отсутствующие секции/поля подставляются дефолтами (частичный YAML валиден),
  неизвестные ключи игнорируются.
- **Валидация на старте** (`validate()`, без паник, ошибки `ConfigError`
  с человекочитаемыми сообщениями): `db.driver ∈ sqlite|postgres|mysql`
  (регистр важен; пустая строка и `"42"` отклоняются — serde_yaml коэрсит
  число в строку, дальше ловит эта проверка) → `InvalidDriver`;
  порты не нулевые (`ZeroPort`) и попарно различны (`DuplicatePort`);
  `server.bind` парсится как IP (IPv4 и IPv6; имя хоста — нет) → `InvalidBind`.
  Битый YAML/типы полей → `Parse`, отсутствующий файл → `Io` с путём.
  `logging.level` конфигом **не** валидируется — это проверяет `init_logging`
  (иначе уровень нельзя было бы проверить до установки подписчика).
- Резолв секретов: `db_url()` — SQLite всегда `Ok(None)`; postgres/mysql
  резолвят URL из переменной `url_env` (при отсутствии секции — фикс. имена
  `PG_URL`/`MY_URL`), отсутствие переменной → `MissingEnv` с именем;
  `ai_api_key()`/`mcp_bearer()` — `None`, если поле не задано или переменной нет.

## Единый лог

- Один файл из конфига (по умолчанию `logs/app.log`), только файл: stderr-слоя
  нет, ANSI выключен. Уровень — `logging.level` (parse в `tracing::Level`;
  невалидный → `LogInitError::InvalidLevel`, т.е. отказ старта с кодом 1).
- **Ротация по размеру**: лимит `rotate_mb` МиБ (дефолт 50), проверка перед
  записью, выбрасывающей файл за лимит (файл не режется посреди строки,
  одно событие больше лимита пишется целиком в свежий файл); архивы
  `app.log.1 … app.log.<keep_files>` (дефолт 7), старые за keep удаляются,
  `keep_files=0` — ротированное содержимое удаляется, `rotate_mb=0` — ротации нет.
  Реализовано собственным `RotatingMakeWriter` (`core/src/logging.rs`):
  `tracing-appender` умеет только ротацию по времени, размера 50 МБ не даёт,
  поэтому крейт `tracing-appender` не подключён — отклонение от буквальной
  формулировки задачи 01 («tracing-subscriber/appender») в пользу требуемой
  семантики §9.3/FR-7; зависимости — `tracing` + `tracing-subscriber`
  (fmt/registry/env-filter).
- Атрибуция плагинов — поле события: `tracing::info!(plugin = %name, …)`
  рендерится как `plugin=<name>` (`grep "plugin=ai_summarizer" logs/app.log`).
  Ядро пишет `plugin=core` явно (старт/остановка в `cli::serve`).
- `init_logging` идемпотентна: повторный вызов возвращает `Ok(false)` и
  сохраняет первую конфигурацию. Родительские каталоги лога создаются
  автоматически; недоступный путь (напр. родитель — файл) → `LogInitError::Io`.

## CLI-каркас

`run_cli(args без argv[0]) -> i32` — тестируемая точка входа (код возврата,
не `process::exit`). Коды: **0** успех/справка/версия, **1** конфиг/лог/старт,
**2** ошибка парсинга или заглушка.

| Подкоманда | Поведение сейчас |
|---|---|
| `serve [--config <path>]` (дефолт `config.yaml`) | Читает+валидирует конфиг, ставит лог, bootstrap, пишет стартовую строку `plugin=core … starting` (driver/bind/три порта), ждёт Ctrl-C, пишет `shutdown requested, stopping`, выход 0. Ошибки конфига/уровня лога — stderr-сообщение и код 1, без паники. |
| `install-plugin <path>` | Заглушка: `<path>: not implemented`, код 2 (реализация — задача 09). |
| `backfill` | Заглушка: `not implemented`, код 2 (задача 21). |
| `import` | Заглушка: `not implemented`, код 2 (задача 22). |

Без аргументов clap печатает справку (в stderr) и процесс выходит с 0;
`--help`/`-h`, `--version`/`-V`, `help <подкоманда>` — код 0; неизвестная
подкоманда/флаг, `install-plugin` без пути — код 2.

## Bootstrap-шов

`bootstrap::bootstrap(&AppConfig) -> Result<BootstrapInfo, ConfigError>` —
чистая функция (без I/O, сокетов и пулов), фиксированный порядок аудита B8:
config → драйвер БД → модули по флагам → плагины/коннекторы → HTTP.
Сейчас реализованы шаги 1–2 и сериализация шага 3: `BootstrapInfo` несёт
`driver` (парсеный `DbDriver`), `compiled_modules` (см. feature flags),
`bind` (`IpAddr`), три порта, `plugins_dir`/`connectors_dir` (`PathBuf`),
клон `LoggingConfig`. Существующие тесты обеспечивают проброс значений
и отказ bootstrap при невалидном конфиге (driver/порты/bind).

**Шов для будущих роутеров (B8):** sink (appservice), API и MCP будут
собираться отдельными `Router` в **одном** axum-процессе на портах
`appservice_port`/`api_port`/`mcp_port` из конфига; HTTP-сервера и axum-зависимости
в скелете нет — каждая следующая задача подключается в свой шов bootstrap,
а не создаёт собственный сервер.

## Как запустить

```bash
cargo run -- --help                 # справка (подкоманды serve/install-plugin/backfill/import)
cargo run -- serve                  # ./config.yaml, лог в logs/app.log, Ctrl-C — выход 0
cargo run -- serve --config <path>  # другой конфиг
cargo run -- backfill               # заглушка: not implemented, код 2
cargo test                          # unit (core) + интеграционные (tests/cli.rs)
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Проверено вручную: `--help` код 0; `serve` пишет стартовую строку
(`… starting plugin=core driver=sqlite bind=127.0.0.1 appservice_port=8080
api_port=8085 mcp_port=8090`), SIGINT → строка shutdown, код 0.

## Тесты

Всего **88** (78 unit в `core` + 10 интеграционных против реального бинаря;
doc-тестов нет): config 33 (дефолты/полный/частичный YAML, битый YAML и типы,
неизвестный/пустой/регистровый driver, нулевые и одинаковые порты, bind IPv4/IPv6,
отсутствующий файл, round-trip через диск, все варианты `ConfigError` —
Display и PartialEq, `db_url` для трёх драйверов вкл. fallback на `PG_URL`/`MY_URL`
при отсутствующей секции, кастомные `*_env`, env-lookup), logging 21 (ротация:
ниже/на/выше лимита, сдвиг архивов, keep 1/0, отсутствующий файл, отключённая
ротация; writer: append, ротация перед записью, oversized-чанк, создание
каталогов, keep на нескольких ротациях, reopen пустого хэндла, отравленный
мьютекс, невалидный уровень, IO-ошибка, однократная установка),
cli 13 (help/version/подкоманды, заглушки=2, ошибки парсинга=2,
serve: нет файла/битый driver/битый YAML/дубли портов/невалидный уровень лога=1),
bootstrap 11 (проброс дефолтов и кастомных значений, отказы, compiled_modules),
интеграционные 10 (help/version, заглушки, serve с битым конфигом=1 без паники,
smoke `serve`: стартовая строка с `plugin=core` в логе, процесс жив до kill).

Осознанно вне unit-покрытия (glue): ожидание Ctrl-C и сборка рантайма в
`cli::serve`, `process::exit` в `main`, сбор argv в `lib::run` — покрыты
интеграционным smoke и ручным прогоном выше, а не моками. Ветка пустого
`parent` у лога (голое имя файла без каталога) не тестируется: потребовала бы
смены cwd всего тест-процесса, параллельные тесты сломаются.

## Что НЕ реализовано (не выдавать за сделанное)

- **БД и sqlx** (подключение, пулы, миграции, репозитории) — задача 02+;
  `core/migrations/*` пусты, драйвера в конфиге пока только валидируются и
  выбираются именем. Все три sqlx-бэкенда появятся безусловно (аудит B3).
- **HTTP**: axum, три роутера (sink/API/MCP), эндпоинты — задачи 05+/06/15;
  порты в конфиге и `BootstrapInfo` — только шов.
- **Плагины/коннекторы**: загрузчик, жизненный цикл, хуки, `requires_modules` —
  задачи 08–11; `plugins/` и `matrix_connectors/` — пустые runtime-каталоги.
- **Модули ai/mcp/kv/vectorizer/semantic/graph/media**: только feature-флаги
  и runtime-тогглы конфига; самого кода модулей нет (задачи 13/15/23…).
- **Ingest, backfill, import** — задачи 04/21/22, сейчас только CLI-заглушки.
- **tracing-appender** — не подключён сознательно (см. «Единый лог»).
