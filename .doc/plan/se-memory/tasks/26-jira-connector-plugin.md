# 26 — Jira-коннектор как плагин (issue = chat)

**Этап:** M7 · **Порядок:** 26 · **Зависит от:** 11, 15, 16 · **Блокирует:** 28

## Цель

Плагин `jira_connector` по паттерну §12.3 ТЗ: задача трекера — обычный чат, комментарии — сообщения; единая лента проекта в MCP смешивает Telegram/Jira без спец-кода в ядре.

## Вход

- ТЗ §12.3, FR-3.6; plugin engine (08–11), MCP и проекты (15, 16); CAS (06)

## Работы

- [ ] Директория `plugins/jira_connector/`: manifest, config (инстанс Jira, креды только через env-ключи), миграции `jira_connector_issues` (+комментарные связи при необходимости)
- [ ] Источник в MVP — **только polling** (аудит B7: webhook — stretch после приёмки, не в MVP-объёме): JQL из конфига, пагинация `startAt/maxResults`, инкремент по `updated` с курсором per-issue, auth — email + API-token только из env (Cloud) / персональный PAT (Server-DC) по типу инстанса из конфига; события ведут в `ingest()`: задача → `chats{chat_type:'issue', external_id:'PROJ-123'}`, свойства (status/assignee/priority/sprint/…) → `jira_connector_issues`; описание/комментарий/переход статуса → `messages{msg_type:'comment'|'system'}`
- [ ] Инкрементальность: курсор обновления per-issue (updated после курсора), идемпотентные `event_id` из id комментариев/версий задачи; правки комментариев — через тот же edit-путь ingest (04)
- [ ] Вложения задачи/комментариев → CAS (06), ссылки в сообщениях
- [ ] Привязка к проекту: `project_chats` (правило одной привязки из 16 — fast-path `messages.project_id`)
- [ ] Plugin MCP-tool `get_issue(issue_key)` декларативно (реестр 16): свойства + лента комментариев issue в компактном виде

## Не входит

Двусторонняя синхронизация ( sink → Jira ) — v1 read-only со стороны трекера; GitHub/Linear — тот же паттерн отдельными плагинами позже, не в этой задаче.

## Приёмка

- [ ] На стенде/фикстурах Jira: issue из JQL попал в `chats`, комментарии — в `messages`, свойства — в `jira_connector_issues`
- [ ] `get_messages(project_id)` возвращает TG-переписку и Jira-комментарии одной лентой в хронологии
- [ ] Переpolling того же инкремента без дублей; креды отсутствуют в конфиге и логах (только env)

## Проверка

```bash
cargo test --quiet --test jira_connector
```
