# 15 — MCP-сервер: core tools (rmcp, read-only)

**Этап:** M4 · **Порядок:** 15 · **Зависит от:** 03, 04 · **Блокирует:** 16, 17, 18, 20, 23

## Цель

Read-side §15 ТЗ: rmcp-сервер, stdio + Streamable HTTP на loopback с bearer, core tools с жёсткой экономией токенов. Записывающих tools в v1 нет (FR-6.1).

## Вход

- ТЗ §15 (таблица tools и параметры), FR-6; FTS из задачи 03; данные — через ingest (04)

## Работы

- [ ] Транспорты: stdio (CLI-агенты) и Streamable HTTP `127.0.0.1:{mcp_port}/mcp` с bearer из `mcp_bearer_env`; bind только loopback по умолчанию (NFR-6)
- [ ] Tools v1: `list_projects`, `list_sources`, `list_chats`, `get_messages`, `search_messages`, `get_context`, `get_thread`, `get_coverage`, плюс недорогие `list_participants(chat_id)` и `get_chat_info(chat_id)` (аудит X-M5: «кто участвовал в чате» — частый агентский запрос, данные уже в core) (параметры/ответы — таблица §15 для core; два последних — по тому же компактному стилю)
- [ ] Экономия токенов: обязательный `limit` у всех списочных tools (потолки: chats ≤50, messages ≤100, hits ≤50), курсор `(origin_server_ts,event_id)` вместо offset, проекция `fields`, сниппеты ±120 символов в поиске, компактный JSON без обёрток
- [ ] `search_messages` через `SearchProvider` задачи 03: провайдер возвращает только `event_id`+score на своём диалекте (FTS5/tsvector/FULLTEXT; LIKE-fallback — с пометкой в ответе), сниппет ±120 симв вокруг совпадения собирает приложение из `text_body` (для сессионных сообщений — из `normalized_body`, если заполнен: задача 19, аудит B3), чтобы все три бэкенда отдавали одинаково устроенный ответ
- [ ] `get_messages`: лента по фильтрам chat/project/date/sender; удалённые (`is_deleted`) не отдаются; вложения — только ссылки/метаданные, не контент
- [ ] `get_context(event_id, before≤50, after≤50)`: окно по тому же chat_id, сортировка по `origin_server_ts`
- [ ] `get_coverage`: статус бэкфилла источника/чата из `core_backfill_jobs` и `chats.backfill_cursor` (джобы появятся в 21; здесь — чтение с пустыми статусами допустимо)

## Не входит

Проектные фильтры и статистика (16 — `get_project_stats` там же), plugin-tools (16), session-tools (20), semantic_search (24).

## Приёмка

- [ ] MCP-инспектор/клиент: handshake на обоих транспортах, `tools/list` = набор выше, без bearer HTTP отклоняется
- [ ] На фикстурах: курсорная пагинация `get_messages` не пропускает и не дублирует сообщения на границах страниц
- [ ] `search_messages` по русскому запросу находит сообщение; сниппет содержит контекст, а не весь текст
- [ ] Ответы не содержат удалённых сообщений и секретов; лимиты сверх максимума обрезаются, а не падают

## Проверка

```bash
cargo test --quiet --test mcp_core
# ручной handshake: stdio-вариант через mcp-inspector или curl+tunnel для HTTP
```
