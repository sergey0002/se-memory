# 03 — Схема ядра (ТЗ §7) и репозитории

**Этап:** M1 · **Порядок:** 3 · **Зависит от:** 02 · **Блокирует:** 04, 15, 18, 21

## Цель

Таблицы ядра по ТЗ §7.1/§7.2 в common-миграциях + per-backend FTS (§7.3), тонкие репозитории поверх драйвера. Схема из раннего черновика в файле целей не используется (актуальна §7 ТЗ).

## Вход

- ТЗ §7 целиком (доменные таблицы, `core_*`, FTS), FR-3, NFR-2, NFR-4

## Работы

- [x] Common DDL: `projects`, `sources`, `chats`, `participants`, `chat_participants`, `project_chats`, `project_sources`, `project_participants`, `events`, `messages`, `files`, `attachments`, `reactions`, `mentions`
- [x] Служебные: `core_transactions`, `core_plugins`, `core_plugin_migrations`, `core_ai_tasks`, `core_ai_active_dedup` (таблица активного дедупа из аудита A3 — **без** `UNIQUE(prompt_hash,status)` из ТЗ §7.2: он запрещает повторные done-задачи и не переносится на MySQL), `core_ai_cache`, `core_backfill_jobs`, `core_hook_failures`, `core_appservices` (`token_hash` PK, `source_id` FK, `appservice_id`, `connector`, `sender_localpart`, `namespaces` TEXT, `registered_at` — маппинг as_token→source, внешняя ревизия B2; токены только хэшами), `core_send_txns` (`token_hash, user_id, room_id, event_type, txn_id` PK, `event_id` — дедуп CS-send по txnId, задача 05), `core_media_map` (`mxc` PK, `sha256` FK→files — карта медиа моста, задача 06)
- [x] Портабельные типы: PK TEXT/VARCHAR (ULID), event-time BIGINT ms, service time VARCHAR ISO-8601, JSON TEXT; MySQL PK columns use bounded VARCHAR.
- [x] Отступление от §7 (аудит M3): `messages.chat_id` получает FK на `chats`; `messages` — rowid-table для FTS5 (M4).
- [x] Индексы из §7; `messages.project_id` — денормализация только при единственной привязке чата к проекту (заполнение — в задаче 04).
- [x] FTS per-backend: SQLite FTS5 external-content + triggers, PG generated `tsvector`+GIN (`russian/english`), MySQL FULLTEXT; `SearchProvider` с FTS и LIKE fallback; snippet из `text_body` строится приложением.
- [x] Репозитории: upsert source/chat/participant/appservice, атомарная вставка события+проекции, файлы/вложения/send-txn, чтение чата/сообщений/списка и search; все значения параметризованы.

## Не входит

Нормализация Matrix-событий (04), MCP-запросы (15; здесь только примитивы чтения для тестов).

## Приёмка

- [x] Интеграционный тест schema: миграции с нуля на SQLite; PG/MySQL используют те же env-gated CI URLs.
- [x] Интеграционный тест: upsert чата/участника, вставка event+message, повтор event_id не дублирует.
- [x] FTS/fallback/snippet на SQLite; PG/MySQL поиск тестируется env-gated.

## Проверка

```bash
cargo test --quiet --test schema   # три бэкенда по env-URL, sqlite — всегда
```

**Итог 2026-12-16:** `cargo test --test schema`, `cargo test`,
`cargo test --no-default-features`, `cargo fmt --check` и
`cargo clippy --all-targets -- -D warnings` успешны. При локальной проверке
`SEMEMORY_TEST_PG_URL` и `SEMEMORY_TEST_MYSQL_URL` не были заданы, поэтому
backend smoke пропущены; CI выполняет их с сервисами PostgreSQL/MySQL.
