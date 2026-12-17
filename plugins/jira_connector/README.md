# jira_connector

Jira-коннектор как declarative-плагин (ТЗ §12.3, FR-3.6, задача 26, аудит
X-S5/B7): задача трекера — чат (`chat_type: issue`, `external_id: PROJ-123`),
описание/комментарии/переходы статуса — сообщения, свойства задачи — строки
`jira_connector_issues`, комментарии — `jira_connector_comments`.

## Разделение plugin / driver (X-S5)

- Каталог `plugins/jira_connector/` — **только данные**: manifest, config,
  migrations, декларативные mapping-схемы и MCP-tool. HTTP-клиента, расписания
  или исполняемого кода здесь нет; `PluginApi` из задачи 10 их намеренно не
  предоставляет.
- Polling-драйвер скомпилирован в ядро (`core/src/jira.rs`, Cargo feature
  `jira`, включён в default) и реализует `ConnectorDriver` из задачи 21.
  Включается секцией `connectors.jira` в конфиге ядра (`enabled`,
  `source_id`, `plugin`), а параметры инстанса читает из валидированного
  `plugins/jira_connector/config.yaml`. Manifest не декларирует источник.
- MVP — **только polling** (аудит B7); webhook не реализован.

## Состав

- `manifest.yaml` — `kind: declarative`, таблицы `jira_connector_issues` и
  `jira_connector_comments`, MCP-tool `get_issue`; hooks отсутствуют.
- `config.yaml` + `config.schema.json` — `defaults`-only:
  `instance_type` (`cloud` | `server_dc`), `base_url`, **имена** env-переменных
  (`email_env`, `api_token_env`, `personal_access_token_env`), `jql`,
  `poll_interval_s`, `request_timeout_s`, `page_size`,
  `max_attachment_bytes`, `project_bindings` (Jira project key → локальный
  `project_id`). Значений секретов в конфиге нет.
- `migrations/install.sql` / `uninstall.sql` — создание/удаление только своих
  таблиц с префиксом `jira_connector_` (prefix guard loader проверяет AST).
- `schemas/issue.yaml`, `schemas/comment.yaml` — declarative mapper-схемы
  (`PluginApi::insert_mapped`): свойства issue и строка комментария.
- `mcp/get_issue.yaml` — декларативный read-only SELECT через
  `TemplateQuery` (реестр задачи 16): `get_issue(issue_key, limit?)` одним
  запросом `LEFT JOIN` возвращает компактный массив строк — свойства issue и
  по строке на комментарий (при отсутствии комментариев одна строка с
  `null`-полями комментария), `limit` 1..200 (дефолт 50).

## Установка и конфигурация

```bash
cargo run -- install-plugin plugins/jira_connector
cargo run -- enable-plugin jira_connector
```

В `config.yaml` ядра:

```yaml
connectors:
  jira:
    enabled: true
    source_id: jira_main
    plugin: jira_connector
```

Креды задаются только в окружении процесса (значения не логируются и не
попадают в ошибки/state):

- `instance_type: cloud` — `JIRA_EMAIL` + `JIRA_API_TOKEN` (HTTP Basic,
  `/rest/api/3/search`, `/rest/api/3/issue/{key}/comment`);
- `instance_type: server_dc` — `JIRA_PAT` (Bearer, `/rest/api/2/search`,
  `/rest/api/2/issue/{key}/comment`).

Без заданных env-переменных `serve` пишет явный warn и не запускает
polling-цикл; старт не падает.

## Поведение драйвера

- JQL из конфига, пагинация `startAt`/`maxResults` (при наличии
  `nextPageToken`/`isLast=false` поддерживается и токен Cloud), комментарии —
  пагинируемый `/issue/{key}/comment`.
- Инкремент per-issue: курсор `chats.backfill_cursor` (epoch ms `updated`
  issue) двигается только после успешной обработки issue; повторный poll не
  создаёт дублей. `event_id` детерминированы из ключа issue, id комментария и
  `updated`; правки комментариев/описания идут через `m.replace`-путь ingest.
- Описание и комментарии → `messages.msg_type = comment`, смена статуса →
  `system`; свойства → `jira_connector_issues` через mapping-схему;
  вложения скачиваются в CAS (`files` + `core_media_map`) и привязываются
  через `attachments`.
- Привязка к проекту: при ingest issue из Jira-проекта, указанного в
  `project_bindings`, выполняется `ProjectRepository::assign_chat` в
  `project_chats` (fast-path `messages.project_id` пересчитывается по
  правилам задачи 16).

## Ограничения (честно)

- Живой Jira Cloud/Server-DC стенд **не проверялся**: тесты используют
  локальный axum-мок Jira REST. Webhook — stretch после MVP.
- `reqwest` в офлайн-кэше собран без TLS-стека (`default-features = false`,
  feature `json`), поэтому фактически доступен `http://` (локальный стенд/
  прокси). Для боевого `https://*.atlassian.net` потребуется сборка с TLS
  feature (вне объёма задачи; новый TLS-крейт не добавлялся).
- Двусторонняя синхронизация (sink → Jira) не входит в v1: только чтение.
- Jira Cloud v3 `description`/`body` в виде ADF (JSON) извлекаются в
  plain-text best-effort; rich-форматирование не сохраняется.
