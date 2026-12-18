# Харденинг релиза v1 (задача 28): безопасность, перф, бэкап, лицензии

**Обновлено:** 2026-12-18, ветка `feat/28-hardening` (main `bab74ff` + задачи 01–27, кроме живой 07).
Фактическое состояние и замеры; контракт — `.doc/plan/se-memory/tasks/28-release-hardening-v1.md`, чек-лист — [release-checklist.md](release-checklist.md).

## 1. Безопасность

### Loopback bind по умолчанию (NFR-6, §19)

- `ServerConfig::default().bind = "127.0.0.1"`; `bootstrap` отдаёт этот же `bind`, и `serve`
  биндит на `SocketAddr::new(info.bind, port)` **все три** сервера: Matrix CS sink/HS-shim
  (`appservice_port`), backfill API + session-протокол (`api_port`), MCP HTTP (`mcp_port`).
  Других `TcpListener::bind` в коде серверов нет.
- `AppConfig::validate()` дополнительно отклоняет не-loopback `server.bind` (`0.0.0.0`, `::`,
  внешний IP), если не задано имя `server.mcp_bearer_env` (`ConfigError::InvalidBind`).
  При явном не-loopback bind `serve` пишет `warn` в лог (`server.bind is not a loopback address...`);
  bearer для API/MCP остаётся обязательным всегда (без env — код 1), sink защищён appservice
  `as_token`.
- Проверено тестами: `core/tests/release_hardening.rs::default_bind_is_loopback_and_non_loopback_requires_bearer_env`,
  `tests/cli.rs::serve_writes_startup_line_to_log_and_waits` (реальный `serve`: лог `bind=127.0.0.1`,
  ответы `/_matrix/client/versions` 200 на appservice_port, `/api/v1/backfill` 401/200 на api_port,
  `/mcp` 401 без/с неверным bearer на mcp_port, отсутствие bearer в логе), `core/tests/backfill_jobs.rs`
  (loopback api_port).

### Секреты только через `*_env`, маскирование (NFR-6, §19)

- Конфиг хранит только имена env-переменных: `server.mcp_bearer_env`, `ai.api_key_env`,
  `db.postgres/mysql.url_env`, Jira `email_env`/`api_token_env`/`personal_access_token_env`
  (в `plugins/jira_connector/config.yaml`). Значений секретов в `config.yaml`,
  `matrix_connectors/telegram/*`, плагинах и `.doc/state` нет.
- **Config URL hardening (новое):** `validate_plain_http_url` (config.rs) требует `http(s)://`,
  непустой host, отсутствие whitespace, userinfo (`user:pass@`), query и fragment для
  `ai.base_url` и `vectorizer.qdrant_url`; ошибка валидации **не эхоит** исходный URL
  (иначе пароль/query попали бы в stderr/лог). Покрыто `endpoint_urls_reject_credentials_query_and_fragment`.
- **AI:** `AiClient` Debug печатает `api_key=[REDACTED]`; HTTP-ошибки читают ограниченный
  excerpt и заменяют ключ на `[REDACTED]` (`core/src/ai.rs`, тесты `core/tests/ai_client.rs`
  `debug_does_not_expose_key`/`http_error_is_typed_and_redacts_key...` + новый
  `release_hardening::ai_client_debug_and_http_error_redact_api_key`).
- **Vectorizer:** `OpenAiEmbeddingProvider` Debug `[REDACTED]`, transport/HTTP excerpt
  санитайзятся (`core/src/vectorizer/embedding.rs::sanitize_excerpt_redacts_key_and_truncates`,
  интеграционный `core/tests/modules_kv_vector.rs` проверяет отсутствие `SECRET_KEY` в error/log).
- **Jira:** `JiraAuth`/`JiraClient`/`JiraConnectorDriver` Debug редактированы; `JiraError::Transport`
  проходит `sanitize_diagnostic` (URL userinfo/query/fragment, Bearer/Basic, key=value, обрезка);
  `validate_base_url` отклоняет credentials/query/fragment; тесты `core/tests/jira_connector.rs`
  проверяют отсутствие токена в логах/ошибках/URL и `release_hardening::jira_auth_and_client_debug_redact_credentials`.
- **MCP/API:** токены сравниваются constant-time, per-session токен только sha256 в БД,
  ответы 401 не эхоят токен, токены не логируются (`core/src/mcp/http.rs`, `tests/cli.rs`).
- **Backfill driver:** `sanitize_diagnostic`/`sanitize_url_for_log` редактируют URL query,
  bearer/basic и `token/secret/password/api_key=...`; `core/tests/backfill_jobs.rs` проверяет
  отсутствие секретов в `stats.last_error`/прогрессе/логах.
- **Importers (новое):** `sanitize_error_message` теперь редактирует URL (userinfo/query/fragment),
  Bearer/Basic и `token|secret|password|api_key|authorization = value`, затем схлопывает пробелы
  и обрезает до 400 символов; используется для `report.last_error` и всех warning-логов
  `plugin=importers`. Unit-тесты в `core/src/importers/common.rs`.
- **Tailer:** JSONL-парсер возвращает только `malformed JSON: ...`/`not an object` (без текста
  строки); warning-логи пишут путь/ошибку разбора, не содержимое. Тесты
  `release_hardening::tailer_parser_error_does_not_echo_line_secret` и
  `tailer_scan_logs_do_not_echo_malformed_line_secret` (реальный `Tailer::scan_once` с
  захватом `tracing`-логов и секретом в битой строке).
- **Matrix registration (новое):** `sink::matrix_cs::load_and_register` проверяет права
  `registration.yaml`: для реальных токенов (не `REPLACE_ME_*`) на Unix требуется mode
  `0600` (group/other bits запрещены), иначе `RegistryError::InsecurePermissions` с подсказкой
  `chmod 600`. Отслеживаемая заглушка `matrix_connectors/telegram/registration.yaml` содержит
  `REPLACE_ME_*` и освобождена, чтобы свежий checkout с `connectors_dir: matrix_connectors`
  стартовал; в README/комментариях указано `chmod 600` для реального стенда. Тест
  `release_hardening::real_registration_tokens_require_0600_and_placeholders_are_exempt`,
  существующие `cs_ingest`-тесты выставляют 0600 helper'ом.
- Ручная проверка: лог `serve` после 2000 CS-сообщений/дублей не содержит ни bearer
  (`measure-token-do-not-log`), ни appservice `as_token` (`measure-as-token`).

### Plugin DDL-guard (регрессионные тесты)

`plugins::validate_migration_sql` (sqlparser AST, не regex) разрешает только
`CREATE TABLE` (без AS/LIKE/CLONE), `DROP TABLE`, `ALTER TABLE` (без RENAME/SWAP таблицы),
`CREATE INDEX`; имя таблицы обязано иметь префикс `<plugin>_` и быть в manifest whitelist,
имя индекса — префикс плагина; qualified names и любые другие statements запрещены.
Регрессионный тест `release_hardening::plugin_ddl_guard_rejects_foreign_prefix_drop_multistatement_and_injection`
проверяет отказ для: чужого префикса/не-whitelist таблицы, `DROP TABLE core_plugins/messages`,
`ALTER` чужих таблиц, `CREATE INDEX` на чужой таблице/с чужим именем, multi-statement
инъекций (`CREATE TABLE demo_items...; DROP TABLE messages; INSERT ...`), `CREATE TABLE AS/LIKE/CLONE`,
`VIEW`, `PRAGMA`, `INSERT` и битого хвоста. Плюс существующий
`core/tests/plugins_lifecycle.rs::prefix_guard_parses_ast_and_checks_create_drop_alter_and_whitelist`
и lifecycle-тесты установки/удаления.

### Аудит параметризации SQL (NFR-5)

Команда аудита (из корня репозитория):

```bash
# 1) все format! со SQL-ключевыми словами и их интерполяции:
python3 - <<'PY'
import re, pathlib
for p in sorted(pathlib.Path('core/src').rglob('*.rs')):
    s = p.read_text()
    for m in re.finditer(r'format!\(\s*r?#?"([^"]*(?:SELECT|INSERT|UPDATE|DELETE|WHERE|FROM|JOIN|CREATE|DROP|ALTER)[^"]*)"', s, re.I | re.S):
        lit = m.group(1)
        if '{' in lit:
            print(p, s[:m.start()].count('\n') + 1, re.findall(r'\{([^{}]*)\}', lit))
PY
# 2) значения-литералы в SQL-строках:
grep -rnE "format!\(.*(SELECT|INSERT|UPDATE|DELETE|WHERE|FROM|JOIN)" core/src --include='*.rs' | grep -E "'.*\{|\{[a-zA-Z_]+\}.*'"
```

Результат аудита (2026-12-18):

- **Найдено и исправлено 2 реальных интерполяции значений:**
  1. `core/src/knowledge.rs::knowledge_plugin_active` — имя плагина подставлялось в
     `WHERE name = '{}'`; заменено на диалектный placeholder + `.bind(PLUGIN_NAME)`.
  2. `core/src/session_mcp.rs` (`recent_candidate_ids`, `decision_candidate_ids`,
     `collect_summary_targets`) — числовые `LIMIT {limit}`/`LIMIT {window_size} OFFSET {offset}`
     интерполировались в SQL; заменены на связанные параметры (диалектные placeholder'ы),
     поведение покрыто существующими `session_mcp`-тестами recall/summary.
- **Остальные `format!` в SQL — только:** диалектные placeholders/списки placeholders
  (`p(d, N)`, `ph`, `phs`, `placeholders()`), списки колонок из статических констант
  (`MESSAGE_COLUMNS`, `MSG_COLUMNS`, `SESSION_COLUMNS`, `BINDING_COLUMNS`, `JOB_COLUMNS`,
  `RELATION_COLUMNS`), статические conflict/upsert clauses (`conflict`, `lock_suffix`,
  `first_key`, `cols`/`sets` из static enum/dialect), имя таблицы/колонок из **валидированных**
  идентификаторов (`repo.rs` внутренние literal-хелперы; `plugins.rs` manifest whitelist +
  `valid_sql_identifier`; `plugin_api.rs` `QueryBuilder` с bound-значениями и валидированными
  identifiers; `vectorizer` константа `VEC_TABLE`), числовой `dim` в DDL
  `CREATE VIRTUAL TABLE ... float[{dim}]` из проверенной длины embedding-вектора (не строка
  пользователя; sqlite-vec DDL требует literal-размерность).
- Все INSERT/UPDATE/SELECT-значения в ingest/репозиториях/MCP/session/tailer/importers/Jira/
  vectorizer/backfill/plugin-tools связываются через `.bind(...)`/`QueryBuilder::push_bind`.
  Declarative plugin MCP templates отклоняют `{`/`}`/`${` и требуют named `:placeholders` +
  bound `LIMIT :limit` (`core/src/plugin_tools.rs`); mapper-схемы валидируют имена колонок.

## 2. Перф и RAM (NFR-1, NFR-2, §21.4, §21.5)

Профиль: **release** (`cargo build --release --offline --locked`, rustc 1.100.1, `debug=0`,
jobs=2, `CARGO_TARGET_DIR=/home/newuser/projects/se-memory/tmp/shared-target`). Бинарь
`45,783,928` байт (default features `ai+mcp+jira`, без `media`/`kv`/`vectorizer`).
Методика и команды — в задаче 28/`release_hardening`; `/usr/bin/time` в окружении отсутствует,
поэтому пик снят эквивалентно через `/proc/<pid>/status VmHWM` и `os.wait4` → `ru_maxrss`
(честное отклонение от буквального `/usr/bin/time -v`).

### RSS idle SQLite (методика C4)

Конфиг замера (минимальный, `server.bind: 127.0.0.1`, `modules.mcp: true`,
`tailer.enabled: false`, `ai.enabled: false`, `modules.media/kv/vectorizer/semantic/graph: false`,
`db.driver: sqlite`, `wal: true`, `pool: 3`, пустые `plugins_dir/connectors_dir`):
`serve` запущен, дождались стартовой строки в логе, warm-up 2 с, затем 25 замеров
`ps -o rss= -p <pid>` с интервалом 100 мс.

- **RSS idle: median = 18 032 КБ = 17.61 МБ** (min=max=18 032 КБ, стабильно; все 25 отсчётов
  одинаковы). NFR-1 (10–30 МБ) **выполнен**. SIGINT → graceful exit 0.

### Пик RSS на приёме батча через реальный CS HTTP sink

Тот же релизный бинарь, в `connectors_dir/telegram/registration.yaml` (mode 0600) реальный
тестовый `as_token`; 2000 уникальных сообщений отправлены `PUT /_matrix/client/v3/rooms/.../send/...`
с 8 потоками (synthetic батч), затем 10 повторных отправок тех же txnId.

- Время: **6.58 с** для 2000 HTTP-запросов (≈ **304 msg/s** через HTTP с 8-way concurrency;
  это оценка HTTP-контура, не только ingest).
- Результат: `events = 2000`, `messages = 2000`; повторные txnId не добавили дублей.
- **Пик RSS: VmHWM = 23 864 КБ, ru_maxrss = 23 872 КБ = 23.31 МБ** (до батча idle 18 236 КБ →
  после 23 944 КБ); NFR-1 по пику на батче также ≤30 МБ.
- Токены (`CHATSINK_MEASURE_TOKEN`, `as_token`) в логе отсутствуют; exit 0.

### Синтетический корпус и запись батчами

Генератор — `core/tests/support/synthetic.rs` (`SyntheticSpec`, `synthetic_event`,
`synthetic_batch`, `ingest_synthetic`; переиспользуется замерами 16/20/28 через
`#[path = "support/synthetic.rs"] mod synthetic;`). Ignored release-бенчи:
`cargo test --release --offline --locked --test release_hardening -- --ignored --nocapture --test-threads=1`.

| Сценарий (release, SQLite WAL) | Время | Скорость | Размер БД | Примечание |
|---|---:|---:|---:|---|
| batch ingest 10 000, batch=200 | 7 901 мс | **1 265.6 msg/s** | 9 945 088 Б | 20 чатов, 100 отправителей |
| scale 10 000, batch=500 | 8 589 мс | 1 164.2 msg/s | 10 645 504 Б | list_messages limit=50: 3 мс |
| scale 100 000, batch=500 | 95 063 мс | **1 051.9 msg/s** | 103 895 040 Б | list_messages limit=50: 29 мс |

Запись линейна по объёму (~1.05–1.27 тыс. сообщений/с на этом CPU/диске в release), 100k
сообщений ≈104 МБ (включая FTS-индексы), выборка последней страницы 29 мс — для NFR-2 SQLite
до ~5M и PG 10M+ требуется реальный стенд, но масштабирование не деградирует на 10k→100k.

### §21.4 Multi-project JOIN vs материализованный `message_projects`

Синтетика: 20 000 сообщений, 20 чатов, каждый чат привязан к **двум** проектам
(`proj-alpha`, `proj-beta`), поэтому `messages.project_id` (fast-path) = NULL у всех (проверено).
20 итераций; медианы:

| Запрос | JOIN через `project_chats` | Материализованный `message_projects` |
|---|---:|---:|
| Страница 100 сообщений проекта (`ORDER BY ts DESC LIMIT 100`) | **17 748 µs (17.7 мс)** | 18 864 µs (18.9 мс) |
| `COUNT(*)` всех сообщений проекта (20 000) | **85 563 µs (85.6 мс)** | 15 738 µs (15.7 мс) |
| Полная материализация (INSERT SELECT + index) | — | **135 мс** (разово на 20k) |

Обе выборки вернули идентичные страницы/счётчики. **Вывод: оставляем JOIN из задачи 16 для v1**
(подтверждено цифрами): типичная страничная/ленточная выборка через `project_chats` идёт не
медленнее (планировщик использует PK `project_chats(project_id, chat_id)` + индекс
`messages(chat_id, origin_server_ts)`), а материализованный `message_projects` даёт выигрыш
только на полном `COUNT(*)` (86 мс → 16 мс на 20k), но добавляет запись/поддержку при каждом
ingest/перепривязке (135 мс на 20k единоразово + амортизация) и усложняет multi-project
семантику. При реальном 10M+ PG-стенде решение можно пересмотреть отдельно (Known issue / §21.4),
но для v1 JOIN достаточен.

### §21.5 Партиционирование PostgreSQL при больших объёмах

Живого PostgreSQL в окружении нет, поэтому проверка — на SQLite-синтетике 10k/100k выше:
время записи линейное (~1.05k msg/s), размер 100k ≈104 МБ, страничная выборка 29 мс;
деградации/необходимости партиционирования на достижимых локально объёмах не видно.
**Вывод: для v1 партиционирование PG не требуется** (общий набор таблиц и индексы
`idx_messages_chat_ts/...` достаточны для заявленных SQLite ~5M/стартовых PG-объёмов);
партиционирование по `origin_server_ts` остаётся задокументированной опцией для >10M на PG,
включать только после реального PG-бенчмарка на 10M+ (Known issue/отложено, без live PG
неподтверждено).

## 3. Бэкап и восстановление

- `sqlite3` CLI в окружении отсутствует, поэтому реализован встроенный Rust/sqlx-путь:
  `core/src/backup.rs` + CLI `se-memory backup --config ... --out DIR` и
  `se-memory restore --config ... --from DIR`.
- SQLite: `VACUUM INTO ?` (консистентный standalone-снимок, WAL/SHM не нужны) → `PRAGMA
  integrity_check` → атомарная публикация; режим файла `0600`; в `manifest.json` пишутся
  `format_version=1`, `created_at`, `driver=sqlite`, имя БД, `database_sha256`, счётчики CAS.
- CAS: рекурсивное копирование только `files_dir` с сохранением относительных путей; symlink
  отклоняются; **`logs/` не копируется**; секреты не пишутся. В `manifest.json` нет секретов.
- Restore: проверяет `manifest.json`/версию/sha256, `integrity_check` БД, копирует БД в
  **чистое** место (существующая БД не перезаписывается — отказ с ошибкой), копирует CAS.
- Скрипты: `scripts/backup.sh [config.yaml] [out_dir]` и `scripts/restore.sh [config.yaml] <backup_dir>`
  (обёртки над бинарём; `SE_MEMORY_BIN` или `target/release|debug/se-memory`). PG/MySQL-команды
  (`pg_dump --format=custom` / `pg_restore`, `mysqldump --single-transaction` / `mysql`,
  `rsync -a --delete`/`rclone`) документированы в шапках скриптов и README; живьём PG/MySQL не
  проверялись (нет стендов). CLI при не-SQLite драйвере возвращает явную ошибку с этими командами
  (`backup_rejects_non_sqlite_driver_with_documented_dump_commands`).
- Проверено:
  - `core/tests/release_hardening.rs::backup_and_restore_roundtrip_sqlite_and_cas_on_clean_directory`:
    импорт события + файл CAS + лог → backup → restore в чистый каталог → БД читается
    (`list_messages`/`get_file`), CAS байты совпадают, лог не восстановлен, повторный restore
    отклонён, пост-рестор ingest пишет новое сообщение.
  - `tests/cli.rs::backup_and_restore_cli_roundtrip_sqlite_and_cas`: импорт `fixtures/tg-export`
    (8 событий, 1 файл CAS `photos/pic.jpg`), `backup`/`restore` бинарём, повторный импорт
    `inserted=0 skipped=8`, CAS идентичен, лог не в бэкапе, повторный restore — код 1.
  - Ручной e2e релизным бинарём + `scripts/backup.sh`/`scripts/restore.sh`:
    `backup complete: db=db.sqlite cas_files=1 cas_bytes=29`, `restore complete`; на
    восстановленной БД `mcp` stdio `initialize` + `list_chats` вернул 2 чата; `serve` на
    восстановленном конфиге: `/_matrix/client/versions` 200, `/api/v1/backfill` 401/200,
    `/mcp` 401, SIGINT exit 0, bearer в логе отсутствует.

## 4. Лицензии и граница AGPL

- Добавлен `LICENSE` — полный текст **Apache-2.0**, `Copyright 2026 sergey0002`;
  `Cargo.toml`/`core/Cargo.toml` уже `license = "Apache-2.0"`.
- `THIRD-PARTY-LICENSES.md` — таблица 393 пакетов из `Cargo.lock` (395 пакетов минус два
  workspace-крейта), лицензии взяты из локальных манифестов крейтов devstack-кэша
  (`cargo metadata --offline` не сработал: отсутствует Windows/Redox-only `bitflags 1.3.2`,
  поэтому парсились `.crate`/распакованные `Cargo.toml`; 5 Windows/Redox-only пакетов без
  манифеста в кэше отмечены явно).
- Проверка на GPL/AGPL: в графе зависимостей нет GPL/AGPL-only пакетов; единственный
  copyleft-вариант — `r-efi` (`MIT OR Apache-2.0 OR LGPL-2.1-or-later`, выбирается permissive,
  не Linux); `sled` и `tower` — только dev-dependencies; `image`/`kamadak-exif`/`redb`/
  `sqlite-vec`/`qdrant-client`/`reqwest`/`rustls` — опциональные feature-зависимости и
  отсутствуют в выключенных сборках.
- Граница AGPL: mautrix-коннекторы (`matrix_connectors/`) — отдельные AGPL-процессы/дистрибуция;
  в бинарь `se-memory` не линкуются, общение только через Matrix CS HTTP/конфиги/файлы
  (см. README и `THIRD-PARTY-LICENSES.md`).

## 5. Проверки и счётчики

- `cargo fmt --all -- --check` — зелёный.
- `cargo clippy --offline --locked --all-targets -- -D warnings` — зелёный (default);
  также проверены `cargo clippy --offline --locked --all-targets --all-features -- -D warnings`
  и `cargo check --offline --locked --no-default-features` — зелёные.
- `cargo test --offline --locked --quiet` — **463 passed, 5 ignored, 0 failed** (default
  `ai+mcp+jira`; +11 новых тестов `release_hardening`, +2 unit sanitize importers, +1 CLI
  backup/restore, +1 shipped config/driver check; ignored: 3 perf-бенча `release_hardening` +
  2 session MCP bench).
- `cargo test --offline --locked --quiet --features media` — **483 passed, 5 ignored, 0 failed**
  (+20 media-тестов/юнитов).
- `cargo test --offline --locked --release --quiet` — **463 passed, 5 ignored, 0 failed**
  (полный релизный прогон, не только `release_hardening`).
- `cargo check --offline --locked --no-default-features` — зелёный (backup/config/cli доступны
  без feature-модулей).
- Immutable `fixtures/` и `matrix_connectors/telegram/registration.yaml` не ломались; реальные
  токены в git не добавлялись.

## 6. Known issues / отклонения

- **Живой mautrix-telegram/Telegram (задача 07)** не выполнен — нет стенда/аккаунта; M1 live
  criterion и пин версии моста остаются в Known issues (`matrix_connectors/telegram/driver.yaml`).
- **Живые PG/MySQL/Qdrant/pgvector/Jira/LLM endpoints** не проверялись; PG/MySQL — env-gated
  CI-тесты, Jira/LLM — локальные HTTP-моки, Qdrant/pgvector компилируются, но live-стендов нет.
  PG-партиционирование >10M не подтверждено живым замером (отложено).
- **`/usr/bin/time` отсутствует** — пик RSS снят через `VmHWM`/`ru_maxrss` (эквивалентно).
- **`sqlite3` CLI отсутствует** — бэкап SQLite сделан через Rust/sqlx `VACUUM INTO`.
- **Cross-encoder rerank**, **leases P2** session memory, **внешний граф Ladybug/Neo4j**,
  **media duration видео/транскрипция**, **UI/federation/E2EE** — вне v1/не реализованы
  (см. README «Ограничения v1»).
- **Multi-project knowledge_extractor** обрабатывает только первый проект для multi-project
  чата (ограничение задачи 27, зафиксировано в README/state); MCP-лента/статистика проектов
  работают через JOIN.
- **Реальные экспорты** Telegram Desktop/Discord/Claude проверены на фикстурах, не на живых
  архивах.
- `cargo metadata --offline` не работает из-за отсутствующего в кэше `bitflags 1.3.2`
  (Windows/Redox-only); лицензии собраны из локальных crate-манифестов, пробел отмечен в
  `THIRD-PARTY-LICENSES.md`.
