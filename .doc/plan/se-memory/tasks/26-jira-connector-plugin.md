# 26 — Jira-коннектор как плагин (issue = chat)

**Этап:** M7 · **Порядок:** 26 · **Зависит от:** 11, 15, 16 · **Блокирует:** 28

## Цель

Плагин `jira_connector` по паттерну §12.3 ТЗ: задача трекера — обычный чат, комментарии — сообщения; единая лента проекта в MCP смешивает Telegram/Jira без спец-кода в ядре.

## Вход

- ТЗ §12.3, FR-3.6; plugin engine (08–11), MCP и проекты (15, 16); CAS (06)

## Работы

- [x] Директория `plugins/jira_connector/`: manifest, config (инстанс Jira, креды только через env-ключи), миграции `jira_connector_issues` (+комментарные связи при необходимости) — сделано: manifest/config/схемы/миграции `jira_connector_issues`+`jira_connector_comments`, `mcp/get_issue.yaml`, README; negation в `.gitignore`
- [x] Разделение driver/plugin (внешняя ревизия X-S5): poll/webhook-источник — **builtin-модуль драйвера в ядре** (вид (б) из задачи 09, реализует `ConnectorDriver` из задачи 21: HTTP-клиент, расписание, пагинация, вызовы `ingest()`); плагин `jira_connector` в директории — только таблицы `jira_connector_*`, маппинг свойств задачи и декларативный MCP-tool `get_issue`. Плагин сам HTTP/расписание не получает (PluginApi из задачи 10 их намеренно не даёт) — в манифесте источник не декларируется, driver включается секцией коннекторов в конфиге ядра — сделано: `core/src/jira.rs` (feature `jira`), `connectors.jira` (`enabled/source_id/plugin`), `ConnectorDriver`+polling-loop в `serve`; плагин declarative data-only
- [x] Источник в MVP — **только polling** (аудит B7: webhook — stretch после приёмки, не в MVP-объёме): JQL из конфига, пагинация `startAt/maxResults`, инкремент по `updated` с курсором per-issue, auth — email + API-token только из env (Cloud) / персональный PAT (Server-DC) по типу инстанса из конфига; события ведут в `ingest()`: задача → `chats{chat_type:'issue', external_id:'PROJ-123'}`, свойства (status/assignee/priority/sprint/…) → `jira_connector_issues`; описание/комментарий/переход статуса → `messages{msg_type:'comment'|'system'}` — сделано: Cloud v3 Basic (email+API token env) `/rest/api/3/search/jql` (`nextPageToken`/`isLast`, fallback legacy `/search` на 404/410) / Server-DC v2 Bearer (PAT env) `/rest/api/2/search` (`startAt`/`maxResults`), `sprint_field` custom field; заголовки/пути проверяются моком; webhook не в MVP
- [x] Инкрементальность: курсор обновления per-issue (updated после курсора), идемпотентные `event_id` из id комментариев/версий задачи; правки комментариев — через тот же edit-путь ingest (04) — сделано: курсор per-issue в `chats.backfill_cursor` (updated ms), детерминированные event_id с hash содержимого для правок/очистки описания и комментариев, m.replace; повторный poll без дублей; смена project_bindings перепривязывает без updated
- [x] Вложения задачи/комментариев → CAS (06), ссылки в сообщениях — сделано: вложения issue (`fields.attachment`) скачиваются с auth только на точный origin, redirects не следуются, bounded stream до `max_attachment_bytes`, `files`+`core_media_map`, ingest создаёт `attachments`; ошибки 404/403/oversize не валят poll. Вложения комментариев не реализованы (Jira REST comment не имеет такого поля; ADF media вне MVP)
- [x] Привязка к проекту: `project_chats` (правило одной привязки из 16 — fast-path `messages.project_id`) — сделано: `project_bindings` из config плагина, `ProjectRepository::assign_chat` + пересчёт fast-path
- [x] Plugin MCP-tool `get_issue(issue_key)` декларативно (реестр 16): свойства + лента комментариев issue в компактном виде — сделано: `get_issue(issue_key, source_id?, limit?)`, один TemplateQuery SELECT LEFT JOIN с опциональным фильтром source_id, плоский компактный массив строк; реестр 16, disable/enable/uninstall/reinstall lifecycle

## Не входит

Двусторонняя синхронизация ( sink → Jira ) — v1 read-only со стороны трекера; GitHub/Linear — тот же паттерн отдельными плагинами позже, не в этой задаче.

## Приёмка

- [x] На стенде/фикстурах Jira: issue из JQL попал в `chats`, комментарии — в `messages`, свойства — в `jira_connector_issues` — сделано на фикстурах/локальном axum-моке (SQLite); HTTPS через rustls+ring подключён и валидируется, но живой Jira/HTTPS-стенд не проверялся (env-gated PG/MySQL smoke добавлен, локально пропущен без URL)
- [x] `get_messages(project_id)` возвращает TG-переписку и Jira-комментарии одной лентой в хронологии — сделано: проектный фильтр `project_chats`, `chat_type=issue` не исключается; покрыто MCP HTTP-тестом
- [x] Переpolling того же инкремента без дублей; креды отсутствуют в конфиге и логах (только env) — сделано: env-имена в config, значения только из env, редактирование Debug/ошибок/логов и URL-санитайзер (IPv6/userinfo/query); 401/timeout не двигают курсор; вложения-ошибки не блокируют poll

## Проверка

```bash
cargo test --quiet --test jira_connector
```
