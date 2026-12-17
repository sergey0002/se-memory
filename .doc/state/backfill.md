# Backfill-оркестрация и ConnectorDriver (задача 21, M5)

**Обновлено:** 2026-12-17, ветка `feat/21-backfill`.
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/21-backfill-jobs-connector-driver.md`,
ТЗ §§12.1/12.2, FR-2.1…2.5, аудит B8/X-S7.

## Модуль и границы

- `core/src/backfill/` (`se_memory_core::backfill`, без отдельного Cargo-флага —
  собирается всегда, включая `--no-default-features`):
  - `store.rs` — персистентный доступ к `core_backfill_jobs` и
    `chats.backfill_cursor` (SQLite/PostgreSQL/MySQL, диалектные плейсхолдеры).
  - `driver.rs` — трейт `ConnectorDriver`, режимы `driver.yaml`,
    `FixtureBackfillDriver`, `MautrixDriver`, загрузчик `load_configured_drivers`.
  - `orchestrator.rs` — `BackfillOrchestrator`: очередь, worker, batch-sink,
    чекпоинты, дозирование, watermark, cron-план gap-fill.
  - `cron.rs` — минимальный cron-парсер и async-цикл планировщика.
  - `api.rs` — axum-роутер `/api/v1/backfill` с bearer-auth.
- Схема задачи 03 уже содержала `core_backfill_jobs(job_cursor,status,stats)` и
  `chats.backfill_cursor`; новых миграций в задаче 21 нет (SQLite-тест
  по-прежнему применяет 3 миграции: common 0001/0002 + backend FTS).

## API и безопасность (FR-2.1, аудит B8)

- `serve` поднимает отдельный роутер `backfill::api::router` на
  `server.bind:server.api_port` (по умолчанию `127.0.0.1:8085`) в том же
  axum-процессе, что CS sink (`appservice_port`) и MCP HTTP (`mcp_port`);
  все три сервера завершаются по общему watch-shutdown при Ctrl-C.
- Маршруты: `POST /api/v1/backfill` — тело
  `{source_id, chat_id?, from_ts, to_ts}` (i64 ms; `source_id`/`chat_id`
  trim-нормализуются при сохранении, валидация непустых, `from_ts >= 0`,
  `from_ts <= to_ts`; отрицательные/overflow/невалидный JSON → `400`) → запись
  `core_backfill_jobs` со статусом `queued` → `202 Accepted` с JSON джобы;
  `GET /api/v1/backfill/{job_id}` (алиас `/api/v1/backfill/status/{job_id}`) —
  статус/курсор/stats джобы (`404` для неизвестной); `GET /api/v1/backfill`
  (`source_id?`, `chat_id?`, `status?`) — список джоб.
- **Bearer обязателен всегда**: используется тот же env
  `server.mcp_bearer_env` (дефолт `CHATSINK_MCP_TOKEN`), сравнение
  constant-time; отсутствие/неверный/не-Bearer заголовок → `401` с
  `WWW-Authenticate: Bearer` до обработчика. Значение из env и
  переданный в `api::router` токен trim-нормализуются; пустая/пробельная
  переменная считается незаданной (fail-closed). В `serve` токен требуется
  при старте даже при `modules.mcp=false` и в сборке без feature `mcp`;
  секрет не логируется.
- JSON джобы: `job_id, source_id, chat_id, from_ts, to_ts, cursor, status
  (queued|running|done|failed|paused — paused зарезервирован), stats
  {downloaded, skipped, errors, last_error?}, created_at, updated_at`.

## Чекпоинты X-S7, stats и идемпотентность

- Два независимых курсора:
  - `core_backfill_jobs.job_cursor` (`cursor` в API/JSON) — opaque-позиция
    возобновления конкретной джобы; пишется batch-sink'ом после каждого
    успешного батча, переживает рестарт, удаляется вместе с джобой.
  - `chats.backfill_cursor` — перманентный watermark «что выгружено по чату
    навсегда», хранится как строка epoch-ms (v1-конвенция для драйверов
    ядра). Двигается **только** после успешного завершения джобы с
    заполненными `from_ts/to_ts` (и до выставления `status=done`, чтобы
    читатель `done` не видел устаревший курсор):
    - если текущий watermark числовой, требуется `from_ts <= current + 1`
      (сплошной диапазон без разрыва) и `to_ts > current`; назад не
      откатывается;
    - если watermark `NULL`/пустой, первый завершённый диапазон двигает его
      **только при `from_ts == 0`**; завершённая джоба `[3000..4000]` оставляет
      курсор пустым, чтобы дыра `0..2999` не скрылась от cron навсегда;
    - существующий нечисловой/opaque курсор **не перезаписывается молча**:
      `store::advance_chat_watermark` пишет `tracing::warn!` и оставляет
      значение драйвера как есть (cron при этом видит отсутствие числового
      прогресса и может поставить дозадачу с дедупом).
    `failed`/прерванная (`running`) джоба watermark не трогает. Для
    chat-less (`chat_id = NULL`) завершённой джобы watermark двигается у
    контигуальных чатов источника по тем же правилам. `store::
    advance_chat_watermark` — публичная точка правила.
- `stats` JSON: `downloaded` — события, переданные из батчей драйвера в
  `ingest(provenance="backfill")`; `skipped` — уже существовавшие event_id
  (идемпотентность ingest задачи 04); `errors` — число ошибок джобы/батча;
  `last_error` — текст последней ошибки (опционально).
- Все записи backfill идут через единый `Ingestor::new(&pool).ingest(...,
  "backfill", &events)`; messages/events получают `provenance=backfill`.
  Hook-события `backfill.progress`/`backfill.completed` оркестратором v1 не
  эмитятся (только `tracing` лог `plugin=backfill`); это не входило в
  контракт задачи 21.

## ConnectorDriver, `driver.yaml` и режимы

- Трейт `ConnectorDriver` (`async_trait`): `source_id()`, `mode()`,
  `local_exports_dir()`, `start()`, `backfill(BackfillRange, &dyn
  BackfillBatchSink)`, `status()`, `stop()`. `BackfillRange` несёт job_id,
  source_id, chat_id?, from_ts, to_ts и `cursor` (job_cursor). Sink:
  `write_batch(events, next_cursor)` + `progress()`/`backoff()` (лог
  прогресса/backoff драйвера; FloodWait/rate-limit остаются в мосту).
- `DriverMode` (`driver.yaml` `mode`): ровно `admin_api | command |
  config_only`; `DriverConfig::parse/load_from_path/validate` с ошибками
  `DriverConfigError::{Io,Parse,Invalid}`. `parse()` нормализует trim
  `source_id`/`admin_api.url`/`command.program`. Валидация: `admin_api`
  требует `admin_api.url` строго `http://` с хостом (пробелы внутри, `https://`
  без TLS-стека, userinfo/credentials отклоняются как Config-ошибка;
  query допускается, но не попадает в логи/ошибки), `command` — непустой
  `command.program`, `config_only` — **без** секций `admin_api`/`command`;
  неизвестный режим — ошибка парсинга. `load_configured_drivers(connectors_dir)`
  обходит `<connectors_dir>/*/driver.yaml`, source_id берёт из `driver.yaml`,
  иначе `manifest.yaml` (`source_id`/`id`), иначе `matrix:<registration.id>`;
  дубли source_id отклоняются.
- Диагностика драйверов: URL в `progress`/`status` рендерится
  `sanitize_url_for_log` (схема/host/путь, без userinfo/query/fragment).
  stderr команды и ответы HTTP проходят `sanitize_diagnostic` (редактирование
  Bearer/`token|secret|password|api_key|authorization`-форм, удаление
  userinfo/query из URL, ограничение 400 символов + `...(truncated)`) до
  попадания в `DriverError::CommandFailed/AdminApi`, `stats.last_error` и
  логи/API.
- `FixtureBackfillDriver` — встроенный тестовый/importer-драйвер: батчи
  программно (`with_batch`) или из каталога/файла JSON/JSONL
  (`from_fixture_dir`, батчи по `batch_size`), фильтрует события по
  `from_ts..=to_ts` и `chat_id` (room_id), возобновляется с `cursor` (ищет
  сохранённый курсор батча и продолжает со следующего; неизвестный курсор →
  `InvalidCursor`); `with_local_exports(dir)` помечает источник как имеющий
  локальные экспорты для cron; `with_interrupt_after_batches(n)` эмулирует
  падение процесса после сохранённого курсора, `with_fail_after_batches(n)`
  — ошибку моста.
- `MautrixDriver`:
  - `config_only` — загружает конфиг, `start/status/stop` работают,
    `backfill()` честно возвращает `DriverError::UnsupportedMode` с
    ограничением FR-2.5: backfill включается в конфиге моста до первого
    логина; произвольный период по существующим комнатам — importer-драйвер
    задачи 22.
  - `admin_api` — POST JSON `{source_id, chat_id, from_ts, to_ts, cursor}` на
    `admin_api.url`; минимальный HTTP/1.1-клиент через `TcpStream` (только
    `http://`; `https://` отклоняется уже валидацией; не-2xx/connect/timeout →
    `DriverError::AdminApi` с санитизированным и ограниченным сообщением);
    после 2xx джоба завершается (экспорт выполняет мост).
  - `command` — запуск `command.program` с `args` без shell (`Command::new`):
    подстановка `{source_id}`, `{job_id}`, `{chat_id}`, `{from_ts}`,
    `{to_ts}`, `{cursor}` в плейсхолдерах, иначе аргументы `--source-id/
    --chat-id/--from-ts/--to-ts/--cursor`; stdout/stderr читаются
    параллельными фоновыми потоками (большой вывод >64КБ не блокирует
    процесс), timeout убивает процесс, ненулевой exit/ошибка spawn →
    `DriverError::CommandFailed` с санитизированным/ограниченным stderr.
    Никакого реального Telegram/mautrix не запускается.
- Бандл `matrix_connectors/telegram/` (отслеживается через negation в
  `.gitignore`): `manifest.yaml` (`source_id: telegram_main`, capabilities
  live/backfill/media), `config.yaml` (homeserver.url на sink
  `http://127.0.0.1:8080`, `encryption.allow: false`, `bridge.backfill.
  enabled: true` + лимиты), `registration.yaml` (только placeholder-токены,
  без реальных секретов), `driver.yaml` (`mode: config_only`, ограничение
  FR-2.5, версия моста честно `unverified`), `README.md`. Живой
  Telegram/mautrix-стенд в среде не запускался; это не выдаётся за проверку.
  `bin/mautrix-telegram` в git не хранится.

## Очередь, дозирование, recovery

- `BackfillOrchestrator::submit_job` вставляет `queued` и будит `Notify`
  worker'а. `run_worker` (spawn в `serve`) в цикле атомарно claim'ит самый
  старый `queued` (`UPDATE ... WHERE status='queued'`), вызывает
  `driver.start()`, выполняет `backfill`, затем `done`/`failed`.
  Нет зарегистрированного драйвера → `failed` с `errors=1`, `last_error`.
- `JobBatchSink`: перед каждым батчем кроме первого спит
  `backfill.batch_pause_ms`; пишет батч через `ingest`; сразу после ingest
  обновляет `job_cursor` и `stats` в БД. Ошибка ingest/драйвера переводит
  джобу в `failed`, сохраняя курсор и увеличивая `errors`. `Interrupted`
  (эмуляция убийства процесса) оставляет статус `running` и сохранённый
  курсор.
- `recover_on_start` в `serve` (и публичный метод) переводит `running` →
  `queued` с сохранением `job_cursor`; worker продолжает с курсора. Если
  падение случилось между commit ingest и записью курсора, повторный батч
  идемпотентно пропускается по `event_id` (`skipped`), дублей нет.
  `process_all_queued`/`process_job` — синхронные точки для тестов.
- **Graceful shutdown активной джобы**: `run_worker` передаёт shutdown-watch
  в `process_next_queued_with_shutdown`/`JobBatchSink`; `driver.backfill`
  выполняется в `tokio::select!` с shutdown, пауза между батчами тоже
  cancellable, sink проверяет сигнал до/после батча. При остановке активная
  джоба возвращается в `queued` (не `failed`/`running`) с сохранёнными
  `job_cursor`/`stats`, worker завершается быстро и `serve` не ждёт всю
  джобу; следующий запуск продолжает с курсора без дублей. Cron-цикл
  завершается по тому же watch-сигналу.
- `claim_next_queued` атомарен: `SELECT ... queued LIMIT 1` + условный
  `UPDATE ... WHERE job_id=? AND status='queued'` с проверкой
  `rows_affected` (повтор при гонке), поэтому два воркера не забирают одну
  джобу (покрыто тестом с `tokio::join!`).

## Cron gap-filling (FR-2.4, аудит)

- Отклонение от плана: `tokio-cron-scheduler` отсутствует в offline-кэше
  зависимостей, поэтому реализован собственный минимальный парсер
  `CronSchedule` (5 полей: минута/час/день месяца/месяц/день недели;
  `*`, списки, диапазоны, шаги; плюс расширение из 6 полей с секундами первым —
  для тестов короткого интервала `* * * * * *`) и async-цикл `run_cron_loop` с
  graceful shutdown. Семантика DOM/DOW — как в Vixie cron: если хотя бы одно
  поле начинается с `*` (включая `*/n`), оба поля объединяются по AND; OR —
  только когда оба поля заданы явными списками/диапазонами. Горизонт поиска
  следующего запуска — ~8 лет (2930 дней), поэтому `0 0 29 2 *` находится и
  после пропущенного високосного 2100; если подходящего момента в горизонте
  нет, цикл логирует ошибку и завершает планировщик (не молчит). Unit-тесты парсера
  в `cron.rs` (списки/диапазоны/шаги, 0/7, `*/2`, 29 февраля, невалидные
  выражения, 6 полей). В `serve` `backfill.cron` (дефолт `0 4 * * *`,
  пусто/`null` — без планировщика) парсится на старте, невалидное выражение —
  ошибка старта (код 1).
- Алгоритм v1 `BackfillOrchestrator::run_gap_fill_once(now)`:
  1. Для каждого зарегистрированного драйвера с `local_exports_dir()`
     ставит в очередь `queued`-джобу importer'а за вчерашний день UTC
     (`chat_id = NULL`, `[00:00 вчера, 00:00 сегодня - 1ms]`).
  2. Для каждого зарегистрированного драйвера (importer, `admin_api`,
     `command`) и каждого чата его источника с `last_activity_ts` сравнивает
     числовой `chats.backfill_cursor` с `last_activity_ts`; если курсор
     отсутствует/opaque или меньше `last_activity_ts`, ставит дозадачу по
     чату `[cursor+1 или 0, last_activity_ts]`.
  3. Дедуп по точному диапазону (`source_id`, `chat_id`, `from_ts`,
     `to_ts`): существующая джоба в статусе `queued|running|paused|done`
     пропускается. Джобы идут в ту же очередь и обрабатываются worker'ом;
     живой поток не блокируется. Персистентность/рестарт: джобы и курсоры в
     SQL, `recover_on_start` возвращает прерванные `running`, дедуп
     предотвращает повторную постановку при повторном тике.
- `gaps` в MCP `get_coverage` по-прежнему `[]` (наполнение поля не входило
  в контракт 21); `get_coverage` показывает статусы/курсоры/jobs из этой же
  таблицы.

## Тесты и проверки

`core/tests/backfill_jobs.rs` (SQLite, 16 тестов): API/оркестратор с
fixture-драйвером (4 message, `provenance=backfill`, status/stats/cursor/
watermark, `get_coverage`), прерывание после батча → новый экземпляр
оркестратора и переоткрытая БД → `recover_on_start` → дозагрузка с курсора
без дублей, `failed`-джоба и неконтигуальный диапазон не ломают watermark,
watermark-политика (NULL только с `from_ts=0`, opaque не затирается, cron
видит дыру и ставит дозадачу), graceful shutdown активной многобатчевой
джобы → быстрое завершение worker, возврат в `queued` с курсором и resume без
дублей, параллельный `claim_next_queued` (одна джоба — один worker), cron
gap-fill с коротким интервалом (`* * * * * *`) ставит вчерашнюю джобу и
дозадачу до `last_activity_ts` с дедупом, чаты без local_exports тоже
получают дозадачу, API auth 401/202/400 (валидация `from_ts>to_ts`,
отрицательные/overflow, 404, алиас `/status/{id}`, trim `source_id`/
`chat_id`/токена, реальные HTTP-запросы на loopback `api_port` из bootstrap),
режимы `driver.yaml`/валидация (`https`/userinfo/пробелы, `config_only` без
лишних секций), команда с >64КБ stdout/stderr не зависает и timeout остаётся,
редактирование секретов в диагностике/`stats.last_error` и query в
admin-логах, `batch_pause_ms` (25мс×2 паузы), повторный прогон периода
(skipped=4, событий столько же), чтение JSONL-фикстуры. Unit-тесты
`cron.rs` (5) и `config.rs` (trim bearer) также пройдены.

Пройдено после правок: `cargo fmt --all -- --check`,
`cargo test --offline --locked --test backfill_jobs` (16/16),
`cargo test --offline --locked --lib backfill::cron` (5/5) и
`--lib mcp_bearer_trims_whitespace`, `--test mcp_core --test mcp_projects
--test cli` (7/6/12), `cargo clippy --offline --locked --all-targets -- -D
warnings`, `cargo check --offline --locked --no-default-features`.
Живые PostgreSQL/MySQL ветки SQL backfill и живой mautrix/Telegram стенд не
проверялись; CLI-подкоманда `backfill` остаётся заглушкой (задача 21
реализует API/оркестратор, не CLI), импортёры — задача 22. В `.gitignore`
кроме negation для `matrix_connectors/telegram/**` добавлены игноры
рантайм-артефактов моста (`*.db*`, `*.sqlite*`, `*.session`, `*.log`, `bin/`).

## Importer-драйвер (задача 22)

- `core/src/importers/driver.rs`: `ImporterBackfillDriver` + `load_configured_importers`;
  конфиг `AppConfig.importers: Vec<ImporterConfig>` (`source_id`, `kind`,
  `path`, `chat?`, `project?`, `batch_size?`; `config.yaml` содержит
  `importers: []`). `serve` регистрирует их в `BackfillOrchestrator` рядом с
  драйверами `connectors_dir`; дубли `source_id`/невалидный kind — ошибка
  старта.
- Драйвер использует общий конвейер `importers::common::prepare_import`
  (те же парсеры/регистрация source-scoped чатов/участников/CAS), фильтрует по
  `from_ts..=to_ts` и `chat_id` (external id; для Claude также внутренний
  chat_id), пишет батчи через `JobBatchSink` с курсором `batch:<n>`
  (resume после shutdown/рестарта, проверено продолжением батчей с
  `batch:1`), `tailer.max_line_bytes` прокидывается через
  `ImportOptions::with_tailer_config`, provenance `import`
  (`ConnectorDriver::backfill_provenance`, дефолт `backfill` для 21), для
  Claude ingest-source override `sessions:claude_code`
  (`ConnectorDriver::ingest_source_id`, дефолт None). `stats` дополнены
  опциональными `sources`/`chats` (опускаются при 0); нефатальные ошибки
  записей идут через `BackfillBatchSink::record_error` (default no-op для
  существующих sink'ов). Cron gap-fill видит `local_exports_dir()` импортёров.
  API/`get_coverage` не менялись; тесты — `core/tests/importers.rs` (15).
- `ConnectorDriver`/`BackfillBatchSink` получили только дефолтные методы,
  поэтому все 16 тестов `core/tests/backfill_jobs.rs` остались зелёными.

## Jira polling-коннектор (задача 26)

Builtin Jira-драйвер `core/src/jira.rs` (feature `jira`, ветка
`feat/26-jira`) реализует `ConnectorDriver` (`start`/`status`/`stop`;
диапазонный `backfill()` возвращает `UnsupportedMode`, MVP — polling-only) и
работает отдельным polling-циклом в `serve`, не через очередь
`core_backfill_jobs`: per-issue курсор хранится в `chats.backfill_cursor`
(epoch ms `updated`), детерминированные `event_id`/идемпотентность — ingest
задачи 04. Подробности, креды/endpoints и ограничения — [jira.md](jira.md).
