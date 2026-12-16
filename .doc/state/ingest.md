# Ingest pipeline (задача 04, M1)

**Обновлено:** 2026-12-16, задачи 04–08, ветка `feat/08-hook-engine`.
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
- Поддержана классификация `m.room.message`, замен `m.replace`, `m.room.member`,
  `m.room.name`, `m.room.topic`, `m.room.redaction` и `m.reaction`. Неизвестные
  типы сохраняются в `events`, но не получают проекцию.

## Транзакция и проекции

- Один `ingest` = одна транзакция для всего батча. Диспетчеризация выполняется
  через `DbPool::{Sqlite,Postgres,MySql}`. SQL параметризован и использует
  dialect placeholders; PostgreSQL/SQLite применяют `ON CONFLICT DO NOTHING`,
  MySQL — проверка существования `SELECT ... FOR UPDATE` + обычный INSERT для
  events/messages (не `INSERT IGNORE` и не `rows_affected()`, т.к. sqlx-mysql
  включает FOUND_ROWS и ON DUPLICATE KEY возвращает 1 даже для дубля);
  прочие INSERT используют `ON DUPLICATE KEY UPDATE pk = pk` без `INSERT IGNORE`,
  чтобы не проглатывать FK и другие ошибки. Аналогично исправлены вставки в
  `core/src/repo.rs` (`insert_event_and_message`, `insert_file`,
  `insert_attachment`, `insert_send_txn`): SQLite/PG `RETURNING`, MySQL —
  явная проверка существования.
- До записи события создаются placeholder chat/participant/chat-participant
  записи; поэтому первые сообщения допускают участников-призраков. Member
  state обновляет display name, membership, join/leave timestamps; name/topic
  state обновляет chat.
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
  metadata-only; download queue отсутствует.

## Hooks

- `HookDispatcher::{pre_commit(tx: &mut HookTx<'_>, events), post_commit(events)}`
  — публичный async trait; обратная совместимость сохранена, `after_rollback`
  имеет default no-op implementation. `HookTx` — enum над активным соединением
  транзакции (`Sqlite(&mut SqliteConnection)`, `Postgres(&mut PgConnection)`,
  `MySql(&mut MySqlConnection)`) с методами `dialect()` и `execute(sql)`;
  типизированные запросы доступны через match по вариантам.
- Задача 08 реализовала `HookEngine` поверх этого seam: ingest автоматом
  эмитит `message.created`, `message.updated` (m.replace) и `message.deleted`
  (redaction); дополнительные системные/plugin events доступны через общий
  HookEvent emit API. `pre_commit` выполняется внутри открытой транзакции;
  `post_commit` только после успешного commit. `NoopHookDispatcher` остаётся
  реализацией по умолчанию.
- Для rollback failures ingest сначала явно откатывает транзакцию, потом
  зовёт `after_rollback`; Engine записывает аудит через отдельный pool.
  Продолженные ошибки аудируются внутри ingest TX с `rolled_back=false`.
  Подробности API/событий/ограничений — [hooks.md](hooks.md).

## Тесты и ограничения

- `core/tests/ingest.rs`: SQLite интеграционный тест; env-gated PostgreSQL и
  MySQL smoke через `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL`.
  Проверяются batch member/message/reply, повторы, edit/redaction, missing
  original, FK rollback, hook rollback/commit и запись хука в TX, mxc→CAS
  attachment, metadata-only, импортные ID, реакции, thread и multi-project
  fast-path.
- HTTP sink подключён задачей 05; hook engine — задача 08; media upload — задача 06.
  Шифрованные `m.room.encrypted` и неизвестные Matrix event types сохраняются
  как raw events без проекции. Source registration не является частью ingest.
