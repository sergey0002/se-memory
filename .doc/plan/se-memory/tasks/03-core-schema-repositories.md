# 03 — Схема ядра (ТЗ §7) и репозитории

**Этап:** M1 · **Порядок:** 3 · **Зависит от:** 02 · **Блокирует:** 04, 15, 18, 21

## Цель

Таблицы ядра по ТЗ §7.1/§7.2 в common-миграциях + per-backend FTS (§7.3), тонкие репозитории поверх драйвера. Схема из раннего черновика в файле целей не используется (актуальна §7 ТЗ).

## Вход

- ТЗ §7 целиком (доменные таблицы, `core_*`, FTS), FR-3, NFR-2, NFR-4

## Работы

- [x] Common DDL: `projects`, `sources`, `chats`, `participants`, `chat_participants`, `project_chats`, `project_sources`, `project_participants`, `events`, `messages`, `files`, `attachments`, `reactions`, `mentions`
- [x] Служебные: `core_transactions`, `core_plugins`, `core_plugin_migrations`, `core_ai_tasks`, `core_ai_active_dedup` (таблица активного дедупа из аудита A3 — **без** `UNIQUE(prompt_hash,status)` из ТЗ §7.2: он запрещает повторные done-задачи и не переносится на MySQL), `core_ai_cache`, `core_backfill_jobs`, `core_hook_failures`, `core_appservices` (`token_hash` PK, `source_id` FK, `appservice_id`, `connector`, `sender_localpart`, `namespaces` TEXT, `registered_at` — маппинг as_token→source, внешняя ревизия B2; токены только хэшами), `core_send_txns` (`token_hash, user_id, room_id, event_type, txn_id` PK, `event_id` — дедуп CS-send по txnId, задача 05), `core_media_map` (`mxc` PK, `sha256` FK→files — карта медиа моста, задача 06)
- [x] Портабельные типы только: PK TEXT (ULID), время события BIGINT ms, служебное время TEXT ISO-8601, JSON как TEXT; BOOLEAN — как в §7
- [x] Отступление от §7 (аудит M3): `messages.chat_id` получает FK на `chats` (в ТЗ там денорм без FK при FK у `events.chat_id` — унифицируем строгостью; ingest всегда upsert’ит чат раньше проекции, задача 04)
- [x] Индексы из §7; `messages.project_id` — денормализация только при единственной привязке чата к проекту (логика заполнения — в ingest, задача 04; здесь только поле+индекс)
- [x] FTS per-backend: SQLite FTS5 external-content (+триггеры синхронизации; `messages` обязана остаться обычной rowid-таблицей — `WITHOUT ROWID` для неё запрещён, аудит M4), PG `tsvector`+GIN (`russian/english`), MySQL FULLTEXT; единый `SearchProvider` с методом `search(query, filters) -> Vec<Hit{event_id, score}>` (аудит B3): перевод запроса в диалект (FTS5 MATCH / `plainto_tsquery` / `MATCH…AGAINST`) — внутри провайдера драйвера, вызывающий код диалектов не знает; fallback `LIKE` документированно медленнее; сниппет режет уже приложение из `text_body` (±120 симв), а не SQL
- [x] Репозитории: upsert source/chat/participant, вставка события+проекции одной TX (методы для ingest), параметризация везде (NFR-5)

## Не входит

Нормализация Matrix-событий (04), MCP-запросы (15; здесь только примитивы чтения для тестов).

## Приёмка

- [x] Миграции применяются на трёх СУБД в CI-стендах (sqlite temp, pg, mysql) без диалектных ошибок
- [x] Интеграционный тест: upsert чата/участника, вставка event+message, повтор event_id не дублирует
- [x] FTS: поиск по русскому тексту находит сообщение на sqlite и pg; на mysql — минимум LIKE-fallback без ошибок

## Проверка

```bash
cargo test --quiet --test schema   # три бэкенда по env-URL, sqlite — всегда
```

**Итог 2026-12-16:** правки по ревью внесены: табличные FK во всех 25 таблицах (MySQL не игнорирует inline REFERENCES), env-gated smoke проверяет FK и идемпотентен на постоянной БД (уникальный sha256), MySQL duplicate handling через `ON DUPLICATE KEY UPDATE pk=pk` без `INSERT IGNORE`, upsert при NULL external_id конфликтует по PK, FTS5-запрос санитизирован, сниппет ищет любой токен запроса; PG/MySQL локально не заданы — CI job `test-db`.
