# Ingest pipeline (задача 04, M1)

**Обновлено:** 2026-12-16, ветка `feat/04-ingest`.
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
  MySQL — `ON DUPLICATE KEY UPDATE pk = pk` (не `INSERT IGNORE`), чтобы не
  проглатывать FK и другие ошибки.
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

- `HookDispatcher::{pre_commit,post_commit}` — публичный async trait без
  SQLx-типов, чтобы не связывать задачу 05 с реализацией драйвера. `pre_commit`
  получает нормализованный батч внутри открытой транзакции; `Err` или
  `HookOutcome::Rollback` откатывают её. `post_commit` вызывается только после
  успешного commit, его результат не возвращается. `NoopHookDispatcher` —
  реализация по умолчанию.
- Отличие от буквальной сигнатуры в задаче: вместо `&mut Tx` используется
  разрешённый аудитом B1 чисто-доменный API; подключение Hook Engine остаётся
  задачей 08 и не меняет интерфейс.

## Тесты и ограничения

- `core/tests/ingest.rs`: SQLite интеграционный тест; env-gated PostgreSQL и
  MySQL smoke через `SEMEMORY_TEST_PG_URL` / `SEMEMORY_TEST_MYSQL_URL`.
  Проверяются batch member/message/reply, повторы, edit/redaction, missing
  original, FK rollback, hook rollback/commit, mxc→CAS attachment, metadata-only,
  импортные ID, реакции, thread и multi-project fast-path.
- HTTP sink — задача 05; hook engine — задача 08; media upload — задача 06.
  Шифрованные `m.room.encrypted` и неизвестные Matrix event types сохраняются
  как raw events без проекции. Source registration не является частью ingest.
