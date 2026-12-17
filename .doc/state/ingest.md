# Ingest pipeline (задача 04, M1)

**Обновлено:** 2026-12-16, задачи 04–08 и аудит задачи 04, ветка `fix/audit-04`.
Описывает реализованный единый SQL-путь записи; план и приёмка находятся в
`.doc/plan/se-memory/tasks/04-ingest-pipeline.md`.

## API и нормализация

- `core/src/ingest.rs`, экспортирован `se_memory_core::ingest`:
  `NormalizedEvent::from_matrix(source_id, provenance, json, external_id)`
  парсит Matrix envelope в доменную структуру; `Ingestor::new(pool).ingest(
  source_id, provenance, &[NormalizedEvent])` — единая точка записи для live,
  backfill и импорта. Source должен быть заранее зарегистрирован.
- Matrix-события читаются через `serde_json::Value`, **без `ruma`**. Решение:
  ingest использует небольшой стабильный subset (`event_id`, `room_id`,
  `sender`, `type`, `origin_server_ts`, `state_key`, `content`), а исходный
  payload хранится целиком в `events.json`; это снижает зависимость от версии
  Matrix SDK и сохраняет неизвестные поля/типы без потерь. Обязательные поля
  валидируются; для import создаётся стабильный
  `import:{source_id}:{external_id}`.
- Задача 19: `metadata()` дополнительно поднимает ключи `content.transcript`
  (tailer-события `m.room.message` с `content.transcript`) на верхний уровень
  `messages.metadata` — `role`/`kind`/`harness`/`files`/`session_id` и т.д.;
  обычные Matrix-события без `transcript` сохраняют прежний вид
  `{content,mxc}`. `normalized_body`/`token_count`/`salience` ingest-TX не
  заполняет — это отдельный post-commit шаг tailer’а (см. [tailer.md](tailer.md)).
- `sender` в Matrix envelope опционален (валидация обязательности не вводилась):
  при отсутствии `events.sender_id`/`messages.sender_id` получают `NULL`, реакции
  без `sender` не создаются; для `m.room.member` субъект по-прежнему берётся из
  `state_key` (с fallback на `sender`).
- Поддержана классификация `m.room.message`, замен `m.replace`, `m.room.member`,
  `m.room.name`, `m.room.topic`, `m.room.redaction` и `m.reaction`. Неизвестные
  типы и `m.room.encrypted` сохраняются в `events`, но не получают проекцию.
- Задача 22 расширила проекцию импортных `m.room.message` без изменения live
  пути: `content.mentions: [external_id]` резолвит/создаёт участников и пишет
  `mentions(event_id, participant_id)` в той же TX; `content.
  import_attachments: [{mxc, filename?, role?}]` вставляет несколько
  `attachments` (`{event_id}:att:{index}`) через `core_media_map`→`files`.
  Обычные события с одним `content.url`/`content.file.url` по-прежнему идут
  прежним single-mxc путём (`{event_id}:{role}`). Импортёры (задача 22)
  пишут provenance=`import` и сохраняют полный raw-объект в `events.json`
  (неизвестные поля не теряются, аудит C8). Импортные чаты/участники
  предсоздаются с детерминированными source-scoped PK
  (`import_chat_id`/`import_participant_id`: `import:chat:{source}:{external}`
  или SHA-256-вариант при `:`/длине >255), при этом `chats.external_id`/
  `participants.external_id` хранят внешний id; ingest резолвит их по
  `(source_id, external_id)`, поэтому одинаковые external id из разных source
  не смешиваются. Подробности — [importers.md](importers.md).

## Транзакция и проекции

- Один `ingest` = одна транзакция для всего батча. Диспетчеризация выполняется
  через `DbPool::{Sqlite,Postgres,MySql}`. SQL параметризован и использует
  dialect placeholders; PostgreSQL/SQLite применяют `ON CONFLICT (...) DO
  NOTHING`, MySQL для events/messages — проверку существования `SELECT ...
  FOR UPDATE` + обычный INSERT (не `INSERT IGNORE` и не `rows_affected()`, т.к.
  sqlx-mysql включает FOUND_ROWS и ON DUPLICATE KEY возвращает 1 даже для
  дубля). Если при MySQL INSERT events/messages всё же возникает гонка, код
  ошибки `ER_DUP_ENTRY` (1062) трактуется как duplicate: events → `inserted =
  false` без проекции, messages → `projected = false`; остальные ошибки
  пробрасываются, транзакция при 1062 не считается аварийной.
- Чаты и участники резолвятся внутри уже открытой TX, а не через
  `conflict_nothing`: для `chats` ищется существующая строка по
  `(source_id, external_id = event.chat)` или по `chat_id = event.chat`; для
  `participants` — по `(source_id, external_id)` или `participant_id`. Если
  строка найдена (в т.ч. предсозданная `Repository` с ULID PK и
  `external_id = Some(...)`, либо с `chat_id`/`participant_id` = Matrix ID и
  `external_id = NULL`), используется её фактический PK; если не найдена —
  выполняется обычный INSERT с `chat_id = external_id = event.chat`
  (participant аналогично) и этот PK используется дальше. Резолв кэшируется в
  `HashMap` на батч и применяется во всех последующих записях: `events`,
  `messages`, `chat_participants`, `reactions`, state updates, attachment и
  поиске `project_id`; события одного батча видят созданные ранее
  чаты/участников. Поэтому оба уникальных ограничения закрыты без PK-хака.
  Для остальных идемпотентных INSERT (`events`/`messages` SQLite/PG,
  `attachments`, `reactions`, `chat_participants`) `conflict_nothing` на
  SQLite/PG даёт `ON CONFLICT (...) DO NOTHING`, а на MySQL — no-op `ON
  DUPLICATE KEY UPDATE <первая колонка> = <первая колонка>` без `INSERT
  IGNORE` (это первая колонка переданного ключа, а не обязательно PK; FK и
  прочие ошибки не проглатываются).
- В `core/src/repo.rs` MySQL-хелперы `insert_new_bool!` (`insert_file`,
  `insert_attachment`) и `insert_send_txn` неатомарный SELECT+INSERT заменены
  на обычный INSERT без `ON DUPLICATE KEY`/`INSERT IGNORE`: только ошибка
  `ER_DUP_ENTRY` (код 1062) возвращает `false`, остальные ошибки (включая FK)
  пробрасываются. SQLite/PG по-прежнему используют `RETURNING` + `ON CONFLICT
  DO NOTHING`. `insert_event_and_message` сохраняет проверку существования
  `SELECT ... FOR UPDATE` в MySQL TX.
- До записи события резолвятся (или создаются как placeholder) chat, участники
  `sender`/member-subject и `chat_participants`; поэтому первые сообщения
  допускают участников-призраков. Member state обновляет display name,
  membership, join/leave timestamps по фактическому `participant_id`; name/topic
  state обновляет chat по фактическому `chat_id`.
- Проекции выполняются только если строка `events` реально вставлена. Message
  body берётся из `content.body`, для замены — из `m.new_content`; проекция
  хранит тип, reply/thread, provenance, content metadata и fast-path
  `project_id` только при ровно одной связи chat→project. Редакции обновляют
  существующее сообщение (`is_edited`, `edit_ts`), redaction выставляет
  `is_deleted`; исходные события остаются append-only. Правка до оригинала
  остаётся только в `events` (v1: «последний пришедший выигрывает»).
- Повторные event ID не повторяют проекции и не создают retry-ошибку.
  Out-of-order replacement без оригинала — успешный no-op проекции.
- Медиаданные в транзакции не загружаются. MXC сохраняется в `events.json` и
  `messages.metadata`; attachment создаётся только при существующем
  `core_media_map`→`files` CAS-объекте. MXC без отображения остаётся
  metadata-only; download queue отсутствует. Для каждого реально вставленного
  attachment (`attachments` + join `core_media_map`→`files`) после commit
  вызывается `HookDispatcher::post_commit_attachments`; `HookEngine` эмитит
  post-commit хук `attachment.stored` с `{attachment_id, event_id, sha256,
  disk_path, mime}` — это триггер модуля media (задача 25).

## Hooks

- `HookDispatcher::{pre_commit(tx: &mut HookTx<'_>, events), post_commit(events)}`
  — публичный async trait; обратная совместимость сохранена, `after_rollback`
  и `post_commit_attachments(attachments)` (задача 25, default no-op) имеют
  default implementations. `HookTx` — enum над активным соединением
  транзакции (`Sqlite(&mut SqliteConnection)`, `Postgres(&mut PgConnection)`,
  `MySql(&mut MySqlConnection)`) с методами `dialect()` и `execute(sql)`;
  типизированные запросы доступны через match по вариантам.
- Задача 08 реализовала `HookEngine` поверх этого seam: ingest автоматом
  эмитит `message.created`, `message.updated` (m.replace) и `message.deleted`
  (redaction); дополнительные системные/plugin events доступны через общий
  HookEvent emit API. `pre_commit` выполняется внутри открытой транзакции;
  `post_commit` только после успешного commit. `NoopHookDispatcher` остаётся
  реализацией по умолчанию.
- `serve` после задачи 09 создаёт `HookEngine`, загружает persisted enabled
  plugins через `PluginLoader` и передаёт dispatcher в Matrix CS router.
  Declarative preprocessor subscriptions исполняются через AI-очередь
  (задачи 13–14, `ai_summarizer`); подробности — [ai.md](ai.md),
  [plugins.md](plugins.md).
- Для rollback failures ingest сначала явно откатывает транзакцию, потом
  зовёт `after_rollback`; Engine записывает аудит через отдельный pool.
  Продолженные ошибки аудируются внутри ingest TX с `rolled_back=false`.
  Подробности API/событий/ограничений — [hooks.md](hooks.md).

## Тесты и ограничения

- `core/tests/ingest.rs`: SQLite интеграционный тест; env-gated PostgreSQL и
  MySQL smoke через `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL` (общий
  `ingest_scenarios` гоняется на всех трёх бэкендах). Проверяются batch
  member/message/reply, повторы (включая повтор edit/redaction новым батчем),
  edit/redaction, missing original, повтор старого edit не откатывает новое
  состояние, `m.room.encrypted`/неизвестные типы только в `events`, FK rollback,
  hook rollback/commit и запись хука в TX, mxc→CAS attachment, metadata-only,
  импортные ID, реакции, thread, multi-project fast-path, а также резолв
  предсозданных чатов/участников (ULID PK + `external_id`, PK = Matrix ID +
  `external_id = NULL`).
- HTTP sink подключён задачей 05; hook engine — задача 08; media upload — задача 06.
  Шифрованные `m.room.encrypted` и неизвестные Matrix event types сохраняются
  как raw events без проекции. Source registration не является частью ingest.
