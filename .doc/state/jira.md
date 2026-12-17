# Jira-коннектор (плагин + builtin polling driver, задача 26, M7)

**Обновлено:** 2026-12-17 (ревью-правки), ветка `feat/26-jira`.
Фактическое состояние кода; контракт — `.doc/plan/se-memory/tasks/26-jira-connector-plugin.md`,
ТЗ §12.3, FR-3.6, аудит X-S5/B7.

## Разделение plugin / driver (X-S5)

- `plugins/jira_connector/` — **data-only declarative-плагин** (`kind: declarative`):
  manifest/конфиг/миграции/декларативные mapper-схемы/MCP-tool/README; своего
  HTTP-клиента, расписания и hook-исполнения у плагина нет. Отслеживается в
  git через negation в `.gitignore` (остальные `plugins/*` ignored).
- Polling-драйвер — **builtin-модуль ядра** `core/src/jira.rs` (Cargo feature
  `jira`, включён в `default`), реализует `ConnectorDriver` из задачи 21
  (`start/status/stop`; `run_polling` выставляет/снимает started, `stop()`
  будит цикл через watch-канал; `backfill` для диапазона явно возвращает
  `DriverMode::UnsupportedMode`, т.к. MVP — polling-only). Включается секцией
  ядра `connectors.jira` (`enabled: false` по умолчанию, `source_id: jira_main`,
  `plugin: jira_connector`); в manifest источник не декларируется.
- MVP — **только polling** (аудит B7); webhook не реализован.

## Плагин `plugins/jira_connector/`

- `manifest.yaml`: `name: jira_connector`, `version: 1.0.0`,
  `core_version: ">=0.1.0, <2.0.0"`, `tables: [jira_connector_issues,
  jira_connector_comments]`, `mcp_tools: [{name: get_issue, handler:
  mcp/get_issue.yaml}]`, hooks пустые.
- `config.yaml` + `config.schema.json` — `defaults`-only:
  `instance_type` (`cloud|server_dc`), `base_url`, **имена** env-переменных
  `email_env`/`api_token_env`/`personal_access_token_env` (по умолчанию
  `JIRA_EMAIL`/`JIRA_API_TOKEN`/`JIRA_PAT`), `jql`,
  `sprint_field` (custom field id, по умолчанию `customfield_10020`;
  `null` отключает), `poll_interval_s`, `request_timeout_s`, `page_size`
  1..100, `max_attachment_bytes`, `project_bindings` (Jira project key →
  локальный `project_id`). Секретов в файле нет; схема запрещает неизвестные
  ключи.
- `migrations/install.sql` создаёт только свои таблицы (prefix guard AST):
  - `jira_connector_issues(source_id, issue_key, project_key, summary, status,
    status_category, assignee, priority, sprint, issue_type, reporter,
    description, url, updated_ts, updated_at, PK(source_id, issue_key))` +
    индексы `jira_connector_issues_key_idx/project_idx`;
  - `jira_connector_comments(source_id, issue_key, comment_id, author, body,
    created_ts, updated_ts, event_id, updated_at, PK(source_id, issue_key,
    comment_id))` + индекс `jira_connector_comments_issue_idx`.
  `uninstall.sql` удаляет только эти таблицы; disable таблицы сохраняет;
  uninstall→reinstall проверен тестом.
- `schemas/issue.yaml` (`ON CONFLICT upsert` по `(source_id, issue_key)`) и
  `schemas/comment.yaml` (upsert по `(source_id, issue_key, comment_id)`) —
  запись свойств/комментариев driver'ом через `PluginApi::insert_mapped`
  (whitelist/prefix-guard не обходятся; `source_id` из trusted `TaskContext`,
  `updated_at` системный).
- `mcp/get_issue.yaml` — декларативный read-only tool через `TemplateQuery`
  (реестр задачи 16), без нового движка: один `SELECT ... LEFT JOIN
  jira_connector_issues i ... jira_connector_comments c ... WHERE
  i.issue_key = :issue_key AND (:source_id IS NULL OR i.source_id = :source_id)
  ORDER BY c.created_ts, c.comment_id LIMIT :limit`. Параметры `issue_key`
  (required string), `source_id` (optional string для нескольких инстансов с
  одинаковым ключом) и `limit` (integer, default 50, max 200). Результат —
  компактный JSON-массив строк: `source_id` + свойства issue + по строке на
  комментарий (`comment_id`, `comment_author`, `comment_body`,
  `comment_created_ts`, `comment_updated_ts`); при отсутствии комментариев —
  одна строка с `null`-полями комментария. Свойства повторяются на строку —
  осознанный компромисс одного SELECT без диалект-зависимой JSON-агрегации.
- `README.md` — установка, конфиг, ограничения (живой стенд не проверялся,
  TLS собирается но не проверялся на живом HTTPS, вложения комментариев не
  поддерживаются).

## Builtin driver (`core/src/jira.rs`)

- Feature wiring: `core/Cargo.toml` `default = ["ai", "mcp", "jira"]`,
  `ai = ["dep:reqwest"]`, `jira = ["dep:reqwest", "reqwest/rustls-no-provider",
  "dep:rustls"]`; `rustls` 0.23 с `ring` (без cmake/aws-lc), `reqwest`
  features `json` + `query` + TLS только при `jira`. Корневой `Cargo.toml`
  пробрасывает `jira = ["se-memory-core/jira"]`, default `ai+mcp+jira`.
  `--no-default-features` не компилирует модуль/не тянет reqwest/rustls;
  `--features media` и `--no-default-features --features jira` собираются;
  `cargo tree` с `jira` содержит rustls/hyper-rustls/ring, без фич — нет.
  В `Cargo.lock` добавлены TLS-крейты (rustls/ring/hyper-rustls/
  rustls-platform-verifier и др.) и `serde_urlencoded` для `query`.
- Конфиг/креды: `JiraSettings::from_descriptor` читает и валидирует
  `config.yaml` плагина; `base_url` проверяется через `Url::parse` (http/https,
  host, без userinfo/query/fragment; HTTPS принимается);
  `JiraAuth::resolve(settings, env_lookup)`:
  - `cloud` — `JIRA_EMAIL` + `JIRA_API_TOKEN` (HTTP Basic), API v3:
    основной поиск `/rest/api/3/search/jql` (`jql`/`fields`/`maxResults`/
    `nextPageToken`, ответ `issues`/`nextPageToken`/`isLast`), fallback на
    legacy `/rest/api/3/search` (`startAt`/`maxResults`/`total`) при HTTP
    404/410; комментарии `/rest/api/3/issue/{key}/comment`;
  - `server_dc` — `JIRA_PAT` (Bearer), API v2:
    `/rest/api/2/search` (`startAt`/`maxResults`), комментарии
    `/rest/api/2/issue/{key}/comment`;
  - поиск передаёт `fields`, собранные из базовых полей + `sprint_field`;
    legacy-пагинация продолжает запросы до пустой страницы, если `total`/
    `maxResults` отсутствуют в ответе (не останавливается на усечённой
    странице);
  - отсутствующая/пустая env-переменная → `JiraError::MissingCredentials` с
    именем переменной (без значений); `Debug` auth/клиента/драйвера
    редактирует секреты; ошибки транспорта санитизируются: сначала URL
    парсится `reqwest::Url` и очищается от userinfo/query/fragment (корректно
    для IPv6), затем заменяются секреты и Bearer/Basic; лимит 400 символов;
    тела HTTP-ошибок не логируются/не возвращаются.
- HTTP-клиент: reqwest с `redirect(Policy::none())` (редиректы не
  выполняются, Authorization не уходит на другой origin); вложения
  скачиваются только с auth при точном совпадении origin (scheme/host/port),
  cross-origin URL получают запрос без Authorization; тело вложения читается
  чанками и прерывается при превышении `max_attachment_bytes` (без ожидания
  `Content-Length`); userinfo из attachment URL очищается. Ошибка вложения
  (404/403/oversize/invalid URL/transport) логируется `warn` без секретов,
  увеличивает `JiraPollStats.attachments_skipped` и не прерывает обработку
  остальных вложений/issues и не блокирует курсор.
- `poll_once()`:
  1. JQL из конфига → `search_all_issues()`; per-issue пропуск, если
     `chats.backfill_cursor` и `jira_connector_issues.updated_ts` уже >=
     `issue.fields.updated`; при пропуске `project_bindings` всё равно
     переприменяются (смена привязки в конфиге без изменения `updated`
     перевязывает чат и пересчитывает `messages.project_id`).
  2. Source `jira` (`source_id` из `connectors.jira`) upsert; чат issue
     `chat_id = jira:{source_id}:{key}` (или найденный PK по
     `(source_id, external_id=key)`), `chat_type = 'issue'`,
     `external_id = 'PROJ-123'`, title `KEY: summary`, topic = url.
  3. `project_bindings[project_key]` → `ProjectRepository::assign_chat` в
     `project_chats` (если локальный project существует; иначе warn); прежние
     другие привязки этого чата снимаются через `unassign_chat`, fast-path
     `messages.project_id` пересчитывается по правилам задачи 16.
  4. События в `ingest(provenance = "live")` (Matrix-формат):
     - описание → `msg_type=comment`, детерминированный `event_id
       jira:{source}:{key}:desc`, изменение/очистка — `m.replace` с id
       `...:desc:edit:{updated_ms}:{hash(body)}`; повторное появление описания
       после очистки — `m.replace` на существующий базовый event (не
       дублирующий базовый id);
     - комментарии → `msg_type=comment`, `event_id
       jira:{source}:{key}:comment:{id}`; изменённый комментарий —
       `m.replace` `...:comment:{id}:edit:{updated_ms}:{hash(body)}`
       (edit-путь ingest: `text_body`, `is_edited=true`, `edit_ts`), правки с
       одинаковым `updated_ms`, но разным телом получают разные id;
     - смена/начальный статус → `msg_type=system`, id
       `jira:{source}:{key}:status:{updated_ms}:{hash(body)}`
       («Status changed: Old -> New»);
     - вложения issue из `fields.attachment` → скачивание, CAS-файл `files`
       (`{xx}/{yy}/{sha}.bin`, sha256), `core_media_map`
       (`mxc://{server_name}/{sha}`), событие `m.room.message`
       `m.file`/`m.image` с `url=mxc`, `attachments` создаётся ingest'ом;
       уже вставленный `event_id` вложения повторно не скачивается.
       Вложения комментариев не поддерживаются (Jira REST comment не имеет
       поля `attachments`; ADF media — вне MVP);
     - payload событий сохраняет Jira-идентификаторы в `events.json`/metadata.
  5. После успешного ingest — `PluginApi::insert_mapped` для комментариев и
     свойств issue, затем `chats.backfill_cursor` = `updated_ms` (строка).
     При ошибке API/ingest/маппинга курсор и свойства не сдвигаются; повтор
     идемпотентен по `event_id` (дедуп ingest задачи 04).
- `run_polling(shutdown_rx)`: выставляет `started=true`, цикл `poll_once` с
  `poll_interval_s`, при retryable-ошибке (timeout/transport/429/5xx)
  экспоненциальный backoff 1..300 с, иначе обычный интервал; логирует
  `plugin=jira_connector` без секретов; прерывается по watch-shutdown или
  `stop()`; на выходе `started=false`. `serve` при feature `jira` и
  `connectors.jira.enabled=true` (плагин установлен/enabled + заданы креды
  env) вызывает `ConnectorDriver::start`, запускает `run_polling` и делает
  graceful stop; без env/плагина — явный `tracing::warn!` и старт не падает.

## MCP и единая лента (задача 16)

- `get_issue` регистрируется в общем `PluginToolRegistry` при install/enable,
  виден в `tools/list` и исполняется через `tools/call`; disable/uninstall
  удаляют tool (таблицы сохраняются до uninstall, повторный install после
  uninstall работает). `source_id` опционально фильтрует одинаковые ключи
  разных источников.
- `get_messages(project_id=...)` возвращает TG-текстовые и Jira-сообщения
  (`comment`/`system`/`file`) одной хронологической лентой: проектный фильтр
  идёт через `project_chats`, `chat_type='issue'` не исключается, fast-path
  `messages.project_id` заполняется при привязке чата; изменений в ядре MCP не
  потребовалось.

## Тесты и проверки

`core/tests/jira_connector.rs` (target `jira_connector`, `#![cfg(feature =
"jira")]`, SQLite + локальный axum-мок Jira REST, без сети/реальных секретов;
15 тестов, PG/MySQL smoke пропускаются без `SEMEMORY_TEST_*_URL`); unit-тесты
`jira::tests` (4: настройки/санитайзер с IPv6/query/userinfo/токенами,
строгий origin и HTTPS-валидация, парсер времени/ADF, env-креды/Debug):
- install из `plugins/jira_connector`, poll фикстуры: chat `issue`/`external_id`,
  description/2 комментария/статус/вложение issue в `messages`
  (msg_type/provenance/event_id), свойства в `jira_connector_issues` (sprint из
  `customfield_10020`), комментарии в `jira_connector_comments`, CAS
  `files`/`attachments`/`core_media_map`, привязка `project_chats` и
  `messages.project_id`, `get_issue` (2 строки комментариев);
- Cloud `/rest/api/3/search/jql` с `nextPageToken`/`isLast` (мок проверяет
  путь, `jql`, `fields` включая customfield, пагинацию), Server-DC
  `/rest/api/2/search` (`startAt`/`maxResults`), fallback Cloud при 410 на
  legacy `/rest/api/3/search`; legacy-пагинация без `total`/`maxResults`
  (усечённые страницы) доходит до конца;
- повторный poll без дублей и без лишних comment-запросов; инкремент по
  `updated`: правка описания/комментария через `m.replace`, очистка описания
  и новое описание, правки с тем же `updated_ms` с разными hash-id, системное
  сообщение смены статуса, обновление строк плагина и курсора; пагинация
  комментариев > `page_size` (5 комментариев, 3 страницы);
- вложения: 404/403/oversize не валят poll и курсор, остальные вложения
  обрабатываются, повторный poll не дёргает вложения; cross-origin URL
  (host-prefix/@evil) и 307-редирект не получают Authorization; тело
  ограничено `max_attachment_bytes`;
- Cloud Basic и Server-DC Bearer заголовки (мок проверяет), отсутствие env →
  `MissingCredentials` с именем переменной, токены/email отсутствуют в логах,
  ошибках, конфиге; 401 и timeout не двигают курсор/данные, timeout
  retryable, следующий poll догоняет инкремент;
- MCP HTTP: `tools/list` содержит `get_issue`, `get_messages(project_id)`
  смешивает TG+Jira в хронологии, `get_issue` возвращает свойства+комментарий,
  фильтр `source_id`; disable убирает tool (таблицы живы), enable возвращает,
  uninstall удаляет только таблицы плагина, reinstall работает; lifecycle
  trait start/status/stop, `run_polling` останавливается по `stop()`, явный
  `UnsupportedMode` для диапазонного backfill;
- смена `project_bindings` перепривязывает уже обработанный issue без
  изменения `updated`;
- `JiraSettings::from_descriptor` валидирует `plugins/jira_connector/config.yaml`
  (в т.ч. `sprint_field`) и хранит только имена env;
- env-gated PG/MySQL smoke (`SEMEMORY_TEST_PG_URL`/`SEMEMORY_TEST_MYSQL_URL`):
  миграции + install + poll через мок + `get_issue` + uninstall (локально
  пропущены, URL не заданы).

Пройдено после ревью-правок: `cargo fmt --all -- --check`,
`cargo test --offline --locked --test jira_connector` (15/15),
`cargo test --offline --locked --lib jira::tests` (4/4), `--test mcp_projects
--test mcp_plugin_tools --test backfill_jobs --test cli` (6/7/16/12),
`--lib config::tests` (40/40), `--test plugins_lifecycle --test demo_plugin`
(24/6), `cargo clippy --offline --locked --all-targets -- -D warnings`,
`cargo check --offline --locked --no-default-features`,
`--features media`, `--no-default-features --features jira`; `cargo tree`
проверки TLS. Полный workspace-прогон и coverage не запускались.

## Ограничения (не выдавать за проверенное)

- Живой Jira Cloud/Server-DC стенд **не проверялся** — только фикстуры и
  локальный axum-мок; реальная сеть/секреты не использовались.
- HTTPS/TLS: `rustls` + `ring` подключены и `https://` base_url валидируется,
  TLS-клиент собирается; живое HTTPS-соединение/сертификаты в тестах не
  проверялись.
- Webhook не реализован (MVP polling-only, B7).
- Вложения комментариев не поддерживаются: Jira REST comment не отдаёт
  `attachments`; поддержаны только вложения issue из `fields.attachment`
  (ADF media — вне MVP).
- Двусторонняя синхронизация sink → Jira не входит в v1; ADF-поля
  извлекаются в plain text best-effort; диапазонный `backfill()` через
  backfill-jobs API для Jira не реализован (polling-цикл).
- `get_issue` возвращает плоский массив строк (свойства повторяются на
  комментарий) из-за одного `TemplateQuery` SELECT без JSON-агрегации.
- Env-gated PG/MySQL smoke локально не исполнялся; MySQL DDL плагина имеет
  общее implicit-commit ограничение lifecycle.
