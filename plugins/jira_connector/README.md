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
  `sprint_field` (custom field id спринта, по умолчанию `customfield_10020`;
  `null` отключает),
  `poll_interval_s`, `request_timeout_s`, `page_size`,
  `max_attachment_bytes`, `project_bindings` (Jira project key → локальный
  `project_id`). Значений секретов в конфиге нет.
- `migrations/install.sql` / `uninstall.sql` — создание/удаление только своих
  таблиц с префиксом `jira_connector_` (prefix guard loader проверяет AST).
- `schemas/issue.yaml`, `schemas/comment.yaml` — declarative mapper-схемы
  (`PluginApi::insert_mapped`): свойства issue и строка комментария.
- `mcp/get_issue.yaml` — декларативный read-only SELECT через
  `TemplateQuery` (реестр задачи 16): `get_issue(issue_key, source_id?, limit?)`
  одним запросом `LEFT JOIN` возвращает компактный массив строк — свойства
  issue и по строке на комментарий (при отсутствии комментариев одна строка с
  `null`-полями комментария), `limit` 1..200 (дефолт 50). Необязательный
  `source_id` фильтрует одинаковые ключи разных Jira-инстансов.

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
  `/rest/api/3/search/jql` с `nextPageToken`/`isLast`, fallback на
  `/rest/api/3/search` при 404/410; комментарии
  `/rest/api/3/issue/{key}/comment`);
- `instance_type: server_dc` — `JIRA_PAT` (Bearer, `/rest/api/2/search` с
  `startAt`/`maxResults`, `/rest/api/2/issue/{key}/comment`).

Без заданных env-переменных `serve` пишет явный warn и не запускает
polling-цикл; старт не падает.

## Поведение драйвера

- JQL из конфига; Cloud использует `/rest/api/3/search/jql`
  (`nextPageToken`/`isLast`), Server/DC — `/rest/api/2/search`
  (`startAt`/`maxResults`); комментарии — пагинируемый `/issue/{key}/comment`.
- `fields=` собирается из базовых полей и `sprint_field` (custom field);
  sprint нормализуется из строки/массива объектов или строк.
- Инкремент per-issue: курсор `chats.backfill_cursor` (epoch ms `updated`
  issue) двигается только после успешной обработки issue; повторный poll не
  создаёт дублей. `event_id` детерминированы из ключа issue, id комментария и
  `updated`; правки/очистка описания и правки комментариев идут через
  `m.replace`-путь ingest (edit id включает хеш содержимого, поэтому правки с
  тем же `updated` ms не конфликтуют).
- Описание и комментарии → `messages.msg_type = comment`, смена статуса →
  `system`; свойства → `jira_connector_issues` через mapping-схему;
  вложения issue (`fields.attachment`) скачиваются в CAS (`files` +
  `core_media_map`) и привязываются через `attachments`; ошибка/404/403/
  oversize одного вложения логируется и пропускается, не блокируя issue.
  Auth отправляется только на точный origin `base_url` (scheme/host/port),
  редиректы не следуются, тело вложения читается чанками с лимитом
  `max_attachment_bytes`.
- Привязка к проекту: при ingest issue из Jira-проекта, указанного в
  `project_bindings`, выполняется `ProjectRepository::assign_chat` в
  `project_chats` (fast-path `messages.project_id` пересчитывается по
  правилам задачи 16); смена `project_bindings` перепривязывает уже
  обработанный issue даже без изменения `updated`.

## Ограничения (честно)

- Живой Jira Cloud/Server-DC стенд **не проверялся**: тесты используют
  локальный axum-мок Jira REST. Webhook — stretch после MVP.
- HTTPS: включён `reqwest/rustls-no-provider` + `rustls` с провайдером `ring`
  (feature `jira`; без cmake/aws-lc); `https://*.atlassian.net` проходит
  валидацию и TLS-клиент собирается. Живой HTTPS-стенд не проверялся (только
  локальный HTTP-мок; TLS-соединение в тестах не поднималось).
- Вложения комментариев не реализованы: Jira Cloud v3/Server-DC v2 не отдают
  у комментария поле `attachments`; поддержаны только вложения issue из
  `fields.attachment` (ADF `media` — вне MVP).
- Двусторонняя синхронизация (sink → Jira) не входит в v1: только чтение.
- Jira Cloud v3 `description`/`body` в виде ADF (JSON) извлекаются в
  plain-text best-effort; rich-форматирование не сохраняется.
- Диапазонный `backfill()` через backfill-jobs API не реализован: `serve`
  запускает polling-цикл; `ConnectorDriver::backfill` возвращает
  `UnsupportedMode`.
