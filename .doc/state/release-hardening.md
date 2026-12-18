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
  проходит `sanitize_diagnostic` (URL userinfo/query/fragment, явные secrets, Bearer/Basic-заголовки,
  обрезка — без generic `key=value` эвристики); `validate_base_url` отклоняет
  credentials/query/fragment; тесты `core/tests/jira_connector.rs` проверяют отсутствие токена
  в логах/ошибках/URL и `release_hardening::jira_auth_and_client_debug_redact_credentials`.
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
- **Matrix registration:** `sink::matrix_cs::load_and_register` читает `registration.yaml`
  через один открытый fd: symlink и не-regular файл отклоняются (`RegistryError::UnsafeRegistration`),
  на Unix сверяются `dev/ino` lstat и fstat (защита от подмены пути), права проверяются по
  metadata того же fd. Для реальных токенов требуется owner-only `mode & 0o077 == 0` (`0600`
  или строже, например `0400`), иначе `RegistryError::InsecurePermissions` с подсказкой
  `chmod 600` без раскрытия токенов. Освобождена только заглушка, где **оба** токена
  `as_token`/`hs_token` начинаются с `REPLACE_ME_` (если `hs_token` отсутствует или один из
  токенов реальный — проверка прав применяется). Тесты
  `release_hardening::real_registration_tokens_require_0600_and_placeholders_are_exempt`
  покрывают 0644/0600/0400, оба placeholder, mixed/missing hs_token и symlink; в
  `matrix_connectors/telegram/README.md`/`registration.yaml` указано `chmod 600` для стенда.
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
≈46.2 МБ (`46,214,896` байт; default features `ai+mcp+jira`, без `media`/`kv`/`vectorizer`).
Методика и команды — в задаче 28/`release_hardening`; `/usr/bin/time` в окружении отсутствует,
поэтому пик снят эквивалентно через `/proc/<pid>/status VmHWM` и `os.wait4` → `ru_maxrss`
(честное отклонение от буквального `/usr/bin/time -v`).

### RSS idle SQLite (методика C4)

Конфиг замера (минимальный, `server.bind: 127.0.0.1`, `modules.mcp: true`,
`tailer.enabled: false`, `ai.enabled: false`, `modules.media/kv/vectorizer/semantic/graph: false`,
`db.driver: sqlite`, `wal: true`, `pool: 3`, пустые `plugins_dir/connectors_dir`):
`serve` запущен, дождались стартовой строки в логе, warm-up 2 с, затем 25 замеров
`ps -o rss= -p <pid>` с интервалом 100 мс.

- **RSS idle: median = 17 224 КБ = 16.82 МБ** (min=max=17 224 КБ, стабильно; все 25 отсчётов
  одинаковы). NFR-1 (10–30 МБ) **выполнен**. SIGINT → graceful exit 0.
- Воспроизводимый скрипт: `scripts/rss_smoke.sh [path/to/se-memory]` (release-бинарь;
  создаёт временный конфиг/БД/registration в `<repo>/tmp`, выполняет обе фазы — idle 25×
  `ps -o rss=` после warm-up 2 с и батч 2000 CS HTTP + 10 дублей — печатает
  `IDLE_RSS ...`/`BATCH ...`, проверяет порог ≤30 МБ и отсутствие токенов в логе, удаляет
  временный каталог). Контрольный запуск скрипта на финальном release-бинарнике (2026-12-18):
  `IDLE_RSS median_kb=17224 median_mb=16.82`; `BATCH events=2000 messages=2000
  elapsed_s=6.97 http_msg_s=287.0 peak_vmhwm_kb=23836 ru_maxrss_kb=23604 ru_maxrss_mb=23.05
  duplicate_retries_noop=true tokens_in_log=False exit=0` (расхождения с ручным прогоном
  выше в пределах ~1 МБ/шума планировщика; оба запуска ≤30 МБ).

### Пик RSS на приёме батча через реальный CS HTTP sink

Тот же релизный бинарь, в `connectors_dir/telegram/registration.yaml` (mode 0600) реальный
тестовый `as_token`; 2000 уникальных сообщений отправлены `PUT /_matrix/client/v3/rooms/.../send/...`
с 8 потоками (synthetic батч), затем 10 повторных отправок тех же txnId.

- Ручной прогон: **6.58 с** для 2000 HTTP-запросов (≈304 msg/s с 8-way concurrency; оценка
  HTTP-контура, не только ingest); до батча idle 18 236 КБ → после 23 944 КБ; пик
  **VmHWM = 23 864 КБ, ru_maxrss = 23 872 КБ = 23.31 МБ**.
- Контрольный запуск `scripts/rss_smoke.sh` на финальном release-бинарнике: **6.97 с**
  (≈287 msg/s), baseline HWM 18 112 КБ → после 23 920 КБ; пик **VmHWM = 23 836 КБ,
  ru_maxrss = 23 604 КБ = 23.05 МБ**.
- Результат: `events = 2000`, `messages = 2000`; повторные txnId (10 шт.) не добавили дублей;
  NFR-1 по пику на батче также ≤30 МБ.
- Токены (`CHATSINK_MEASURE_TOKEN`, `as_token`) в логе отсутствуют; exit 0 в обоих прогонах.

### Синтетический корпус и запись батчами

Генератор — `core/tests/support/synthetic.rs` (`SyntheticSpec`, `synthetic_event`,
`synthetic_batch`, `ingest_synthetic`); сейчас он подключён только в
`core/tests/release_hardening.rs` через `#[path = "support/synthetic.rs"] mod synthetic;`
и может переиспользоваться будущими замерами 16/20. Ignored release-бенчи:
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
- **Формат manifest v2** (`BACKUP_FORMAT_VERSION=2`): `database_file`/`files_dir` должны
  быть ровно `db.sqlite`/`files`; `database_sha256`; `cas_files: [{path, size_bytes, sha256}]`
  (полный список с per-file sha256 и размером) + `cas_bytes`; `driver=sqlite`, `created_at`.
  Пути CAS — только безопасные относительные (`/`-разделители, без absolute/`..`/`\`/`//`/
  symlink), дубликаты/неизвестные/недостающие/изменённые файлы отклоняются.
- **Backup:** staging-каталог рядом с `out_dir` (0700) → `VACUUM INTO` + `integrity_check`
  (0600) → копирование CAS с проверкой размера/sha256 и повторным сканом staged-дерева →
  `manifest.json` (0600) → атомарный `rename` всего каталога в `out_dir`. `out_dir` должен
  отсутствовать или быть пустым; непустой `out_dir` отклоняется с ошибкой до любых изменений
  (старый бэкап не смешивается с новыми CAS-файлами и остаётся нетронутым). Каталоги/CAS-
  подкаталоги бэкапа — 0700, все файлы (БД, manifest, CAS) — 0600. `backup_sqlite` отдельно
  делает атомарную замену через temp+rename (без pre-delete). Логи не копируются; секреты
  не пишутся.
- **Restore (staged + атомарная публикация):** до касания target проверяются:
  `from_dir`/manifest/DB/CAS не symlink (lstat), canonical containment внутри `from_dir`,
  manifest v2 (фиксированные имена, безопасные пути, sha256/размеры каждого CAS-файла,
  `cas_bytes`, отсутствие лишних/недостающих/изменённых файлов), sha256 БД + `PRAGMA
  integrity_check`, а также чистый target: `target_db` не существует, `files_dir`
  отсутствует или пуст (непустой/файл/symlink отклоняются; пересечение путей запрещено).
  Затем БД и CAS копируются в staging-локации рядом с target, проверяются повторно
  (sha256 БД, integrity, staged CAS == manifest), после чего публикуются: CAS-каталог
  (rename в чистый/отсутствующий, 0700/0600) → БД через `hard_link` no-clobber (0600).
  При любой ошибке staging и созданные пустые родительские каталоги удаляются, уже
  опубликованный CAS откатывается (пустой существовавший `files_dir` восстанавливается),
  target остаётся нетронутым; повторный restore после исправления бэкапа успешен.
- Скрипты: `scripts/backup.sh [config.yaml] [out_dir]` и `scripts/restore.sh [config.yaml] <backup_dir>`
  (обёртки над бинарём; `SE_MEMORY_BIN` или `target/release|debug/se-memory`). PG/MySQL-команды
  (`pg_dump --format=custom` / `pg_restore`, `mysqldump --single-transaction` / `mysql`,
  `rsync -a --delete`/`rclone`) документированы в шапках скриптов и README; живьём PG/MySQL не
  проверялись (нет стендов). CLI при не-SQLite драйвере возвращает явную ошибку с этими командами
  (`backup_rejects_non_sqlite_driver_with_documented_dump_commands`).
- Проверено:
  - `core/tests/release_hardening.rs::backup_and_restore_roundtrip_sqlite_and_cas_on_clean_directory`:
    импорт события + файл CAS + лог → backup → проверка manifest v2/sha256/прав 0700-0600 →
    restore в чистый каталог → БД читается (`list_messages`/`get_file`), CAS байты совпадают,
    лог не восстановлен, повторный restore отклонён, пост-рестор ingest пишет новое сообщение.
  - `restore_rejects_tampered_manifest_paths_symlinks_and_cas_mismatches`: tampered manifest
    `database_file`/`files_dir` (`../`/absolute), CAS path traversal/absolute, symlink CAS/DB,
    missing/corrupted/extra CAS, substituted size-only update, `cas_bytes`/DB digest mismatch —
    всё отклонено с ошибкой до копирования, target не создан, валидный бэкап после отката
    изменений восстанавливается.
  - `restore_is_staged_clean_only_and_retryable_after_cas_failure`: сбой CAS → target не создан
    и staging удалён; повторный restore исправного бэкапа успешен; непустой `files_dir` и
    существующая БД отклоняются без порчи sentinel-данных; пустой `files_dir` принимается;
    `restore_cas` проверяет non-empty/clean.
  - `repeated_backup_requires_clean_out_dir_atomic_sqlite_replace_and_permissions`: повторный
    backup в непустой `out_dir` отклоняется, старый manifest/CAS байт-в-байт цел; пустой
    `out_dir` и свежий каталог дают консистентный manifest без старых файлов; `backup_sqlite`
    дважды атомарно заменяет dest без `.tmp`; проверены 0700/0600.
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
- `cargo test --offline --locked --quiet` — **470 passed, 5 ignored, 0 failed** (default
  `ai+mcp+jira`; `release_hardening` 15 passed + 3 ignored, включая tampered manifest/CAS,
  staged restore/rollback/retry, repeated backup/0700-0600, importer redaction, registration
  permissions/symlink, DDL-guard, loopback/URL/config/driver, AI/Jira/tailer redaction;
  +1 тест `ai_queue` 1000 сообщений после рестарта; +1 unit `backup::tests` пути/манифест;
  +2 unit sanitize importers; +1 CLI backup/restore; +1 hs_shim тест стартового контракта
  bridgev2 после задачи 07; ignored: 3 perf-бенча `release_hardening`
  + 2 session MCP bench).
- `cargo test --offline --locked --quiet --features media` — **490 passed, 5 ignored, 0 failed**
  (+20 media-тестов/юнитов к default).
- `cargo test --offline --locked --release --quiet` — **469 passed, 5 ignored, 0 failed**
  (полный релизный прогон после задачи 28; +1 тест задачи 07 в release не перезапускался).
- `cargo check --offline --locked --no-default-features` — зелёный (backup/config/cli доступны
  без feature-модулей).
- Immutable `fixtures/` и `matrix_connectors/telegram/registration.yaml` не ломались; реальные
  токены в git не добавлялись.

## 6. Known issues / отклонения

- **Живой mautrix-telegram/Telegram (задача 07, live TG-часть)** не выполнен — нет реального
  тестового аккаунта (креды в `tmp/telegram-stand.env` пока заглушки). Стенд подготовлен и
  пин `v0.2612.0` проверен: мост стартует против sink, стартовые `cs_calls` записаны в
  `matrix_connectors/telegram/driver.yaml`; **гейт фазы A задачи 06 (живой логин/сообщение и
  CS-вызовы этапа логина) остаётся открытым** (см. `.doc/state/hs-shim.md`,
  `tasks/06-hs-shim-and-media-cas.md`); это часть M1 live-блока.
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
- **Формат бэкапа v2** (manifest со списком CAS sha256) сознательно несовместим с бэкапом v1
  (v1 отклоняется проверкой версии); до релиза v1 формат изменён ревью-исправлением,
  старые v1-каталоги нужно пересоздать.
- `cargo metadata --offline` не работает из-за отсутствующего в кэше `bitflags 1.3.2`
  (Windows/Redox-only); лицензии собраны из локальных crate-манифестов, пробел отмечен в
  `THIRD-PARTY-LICENSES.md`.
