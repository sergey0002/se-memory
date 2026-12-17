# 17 — Верификация источников Session Memory (гейт перед кодом)

**Этап:** M4.5 · **Порядок:** 17 · **Зависит от:** 15 · **Блокирует:** 18, 19 · **Параллельно:** можно с 16

## Цель

Доказанные факты вместо предположений из `.doc/Бесконечные сессии.txt` §6 — по трём вопросам, от которых зависит дизайн привязки сессии и tailer’а. Результат — короткий отчёт в этом файле (или отдельном `.doc/research-session-sources.md`), код здесь не пишется.

## Вход

- `.doc/Бесконечные сессии.txt` §1, §2, §6

## Работы

- [x] **Hermes / OpenClaw:** по коду/докам воспитать, правда ли «сессия = Matrix-комната» (вариант A привязки) и каков формат событий; если частично — зафиксировать, для каких сценариев A применим, где нужен B/C (per-session endpoint+токен / stdio+env wrapper) — *проверено по докам/коду: A только частично, см. §1 «Вывода»*
- [x] **Claude Code:** точные имена hook-событий (`PreCompact`, `SessionStart` с `source=compact` и др.) по актуальной официальной доке; есть ли env-кап на MCP-output и его значение/регулировка — *подтверждено по code.claude.com (v2.1.341 локально): `MAX_MCP_OUTPUT_TOKENS` default 25000, см. §2 «Вывода»*
- [x] **Формат JSONL:** `~/.claude/projects/**/*.jsonl` и аналоги Codex (`~/.codex/sessions/*.jsonl`): есть ли sidechain-записи субагентов, compaction-маркеры, поля для идемпотентного `event_id = hash(session_id, uuid)`; Cursor `state.vscdb` — только констатация доступности — *проверено по локальным транскриптам и офиц. докам; Cursor вне MVP, см. §3 «Вывода»*
- [x] Извлекаемость `session_checkpoints.state_json` (детализация «Бесконечной памяти» §4.2): какие поля (task/plan/active_files/decisions/rejected_hypotheses/pending_actions/artifacts) детерминированно собираются из транскрипта tailer’ом (19), а какие может дать только сам агент через `session_checkpoint` (20) — зафиксировать таблицу «поле → источник» — *таблица в §4 «Вывода»*
- [x] Свести вывод в таблицу решений **прямо в этом файле** (раздел «Вывод» ниже — таблицы источник → способ привязки A/B/C/D → что tailer парсит → что hooks гарантируют); таймбокс задачи 1–2 дня (аудит C7): если по какому-то харнессу данные получить не удалось — фиксируем fallback (для Claude Code — вариант B или C) и помечаем пункт `unverified`, а не блокируем этап — *вывод сведён ниже; fallback/unverified перечислены явно*

## Не входит

Код (18+), поддержка всех харнессов сразу — MVP по источнику: Claude Code + любая Matrix-сессия, остальные — по факту проверки.

## Приёмка

- [x] Каждый из трёх вопросов закрыт ссылкой на код/доку (URL/путь файла), а не пересказом предположений исходника
- [x] Выбраны стартовые способы привязки по харнессам; выбранный для Claude Code (B или C) совместим с дизайном задачи 18 — *Claude Code: B (per-session HTTP endpoint+token), C как fallback; Matrix: A (`room_id` + thread root)*
- [x] Недоступные/закрытые части (Cursor) явно помечены «не делаем в MVP»

## Проверка

Отчёт открыт для ревью; задача 18 не стартует, пока секция «Вывод» не заполнена.

---

## Вывод

**Дата верификации:** 2026-12-17. **Метод:** официальные docs (webfetch), GitHub raw/API, локальные CLI и транскрипты. Websearch был недоступен (HTTP 403), поэтому ниже — только конкретные страницы/файлы/локальные срезы. Код не менялся; `.doc/state/` не обновлялся (непроверенное в state не писалось).

### 1. Hermes / OpenClaw: «сессия = Matrix-комната»?

**Вердикт: частично, не по умолчанию.** Оба харнесса — Matrix-клиенты (боты), но их сессия и тем более внутренний транскрипт агента **не равны Matrix-комнате без явной настройки**:

- **Hermes Agent** (`NousResearch/hermes-agent`, плагин `plugins/platforms/matrix/adapter.py`, дока `apps/docs/content/en/user-guide/messaging/matrix.md`):
  - Матрикс-адаптер подключается через `mautrix` Python SDK, сообщения проходят через pipeline Hermes (tool use, memory, reasoning), ответы шлются в комнату/тред.
  - Модель сессий по умолчанию (дока, «Session Model in Matrix»): каждый DM — своя сессия; каждый thread — своё пространство сессии; **каждый пользователь в общей комнате — своя сессия внутри комнаты** (`group_sessions_per_user: true` по умолчанию). Только `group_sessions_per_user: false` даёт одну общую сессию на комнату.
  - `MATRIX_SESSION_SCOPE=auto|room|thread`: `room` — непотоковые сообщения комнаты в одной стабильной room-сессии, реальные Matrix-треды всё равно используют свой thread root; `thread` — синтетический тред/сессия от event ID триггерного сообщения. `MATRIX_AUTO_THREAD` по умолчанию `true` создаёт тред на ответ в комнате. Для «одна комната = одна сессия» нужна явная конфигурация `MATRIX_SESSION_SCOPE=room`, `MATRIX_AUTO_THREAD=false` и либо один пользователь в комнате, либо `group_sessions_per_user: false`.
  - Формат событий в Matrix — обычные Client-Server события комнаты: адаптер вызывает `send_message_event(RoomID(chat_id), EventType.ROOM_MESSAGE, msg_content)`; треды задаются `m.relates_to` с `rel_type: "m.thread"` и `event_id` корня, правки — `m.replace`; thinking/tool-activity при включённом gateway progress идут редактируемыми тредовыми панелями. Внутренние tool calls/results, память и состояние сессии Hermes в Matrix-комнату целиком не пишутся.
- **OpenClaw** (`openclaw/openclaw`, `docs/channels/matrix*`, `extensions/matrix`):
  - Matrix — канал-плагин (`@openclaw/matrix`, `matrix-js-sdk`), поддержка DM, комнат, тредов, медиа, реакций, E2EE.
  - Маршрутизация сессий **не «комната = сессия»**: `channels.matrix.dm.sessionScope` по умолчанию `per-user` (все DM-комнаты одного peer делят одну сессию), `per-room` — опция; глобальный `session.dmScope` по умолчанию `main` (DMs схлопываются в main-сессию). Группы/комнаты по умолчанию изолированы (`session.groupScope: per-group`, ключ вида `agent:<agentId>:<channel>:channel:<id>`), но могут быть принудительно сведены в `main`. Треды создают отдельную thread-scoped сессию (`threadReplies: inbound|always`, `threadBindings`, ACP-биндинги комнат/тредов).
  - Целиком сессия принадлежит **Gateway** и хранится не в Matrix: runtime-строки и транскрипты — в per-agent SQLite `~/.openclaw/agents/<agentId>/agent/openclaw-agent.sqlite` (по умолчанию), архивы — `~/.openclaw/agents/<agentId>/sessions/`. Формат транскрипта в SQLite (дока `reference/session-management-compaction/schema`): заголовок `session`, записи `message`, `custom_message`, `compaction` (summary + `firstKeptEntryId`/`tokensBefore`), `reset`, `supersedesEntryId`.
  - В Matrix видны сообщения пользователя и ответы/стриминговые правки/прогресс-черновики (streaming modes `off|partial|quiet|progress`), треды и медиа; внутренние tool calls/results и compaction — нет. Входящие дедуплицируются по Matrix event ID.
- **Формат событий для A (Matrix sink):** стандартные Matrix CS events (`m.room.message`, правки `m.replace`, треды `m.thread`; возможные `m.reaction`/`m.notice`/служебные). Sink должен нормализовать правки (`m.replace` — не плодить дубликаты версий) и не считать progress-черновики отдельными сообщениями/шумом; идентичность — `room_id` (+ `thread_root_event_id`, если сессия тредовая).

**Где применим A, где B/C:**
- **A применим** для чат-видимой переписки «человек ↔ агент» в выделенной Matrix-комнате/треде: `room_id → session_id` (плюс thread root при тредовых сессиях), проектные комнаты, боты Hermes/OpenClaw и любые Matrix-native агенты. Для Hermes/OpenClaw — только при конфигурации 1 сессия ↔ 1 комната/тред (см. выше); при дефолтах возможна склейка/разделение сессий (per-user/shared room/main/треды).
- **B (per-session HTTP endpoint+token) / C (stdio+env wrapper) нужны** там, где MCP-tools должны быть привязаны к *агентской* сессии харнесса вне Matrix-комнаты (несколько сессий/пользователей в одной комнате, tool-level контекст, внутренний транскрипт/compaction). Для Claude Code это основной/fallback путь (см. §5). Для Hermes/OpenClaw нативная инъекция per-session MCP-конфига/токена в этой задаче **не проверялась (`unverified`)** и в MVP не входит; их собственный полный транскрипт в MVP не тянем (у OpenClaw есть документированный SQLite-транскрипт — кандидат на будущий отдельный tailer; у Hermes — свой gateway-store, `unverified` формат).
- **D (SessionStart hook + корреляция по cwd/PID)** — только Claude Code и только как вспомогательная корреляция/доставка hook-контекста, не как авторизация (параллельные сессии в одном repo ломают корреляцию).

### 2. Claude Code: hook-события и кап MCP-output

Локально `claude --version` = **2.1.341 (Claude Code)**; официальная дока `https://code.claude.com/docs/en/hooks` (на 2026-12-17) и `env-vars`, `mcp`.

| Событие | Matcher / вход | Что даёт для задачи 19 | Источник |
|---|---|---|---|
| `SessionStart` | matcher и поле `source`: `startup`, `resume`, `clear`, `compact`, `fork`; общие `session_id`, `transcript_path`, `cwd`, `hook_event_name`; опц. `model`, `agent_type`, `session_title` | Для post-compact подсказки: command-hook на matcher `compact` печатает `hookSpecificOutput.additionalContext` (или plain stdout — тоже добавляется в контекст). Поддерживаются **только** `type: "command"` и `type: "mcp_tool"`; при старте/`--continue`/`--resume` `mcp_tool`-hook пропускается (MCP-серверы ещё не подняты), а после `/clear`/compaction `mcp_tool` уже доступен. Надёжный вариант — `command`. | `hooks#sessionstart`, `hooks#matcher-patterns`, `hooks#mcp-tool-hook-fields` |
| `PreCompact` | matcher `manual` (`/compact`) \| `auto` (auto-compact/idle); вход `trigger`, `custom_instructions` (+ общие поля) | Срабатывает **до** сжатия; можно заблокировать (exit 2 или `decision: "block"`). `stdout` при exit 0 используется как инструкции для summary (кап 10 000 символов на hook); `systemMessage`/`continue` отбрасываются. Сюда вешается `POST /sessions/{id}/checkpoint` (дотянуть хвост). Важно: `transcript_path` пишется асинхронно и может отставать от in-memory диалога — hook не гарантирует, что последние сообщения уже на диске. | `hooks#precompact`, `hooks#common-input-fields` |
| `PostCompact` | matcher `manual` \| `auto`; вход `trigger`, **`compact_summary`** (+ общие поля) | Срабатывает **после** сжатия; `compact_summary` — готовый summary сжатия (удобно для `compaction_events`, альтернатива/дополнение к `SessionStart(source=compact)`); decision control нет. | `hooks#postcompact` |
| `SubagentStop` / `SubagentStart` | matcher по типу агента; `SubagentStop` получает `agent_id`, `agent_type`, **`agent_transcript_path`**, `last_assistant_message`; `transcript_path` — родительский | Показывает, что транскрипт субагента лежит в `.../<session>/subagents/agent-<agent_id>.jsonl`; родительская связь — папка/`agent_id`/`session_id`. | `hooks#subagentstop`, `hooks#subagentstart` |
| `SessionEnd`, `Stop`, `PreToolUse`/`PostToolUse`, `UserPromptSubmit`, `TaskCreated`/`TaskCompleted` и др. | — | Не нужны для базового протокола сжатия; перечислены в lifecycle-таблице. | `hooks#hook-lifecycle` |

**Env-кап MCP-output (подтверждено):**
- `MAX_MCP_OUTPUT_TOKENS` — максимум токенов в ответе MCP-tool, **default 25 000**; задаётся в shell (`export MAX_MCP_OUTPUT_TOKENS=50000 claude`) или в `settings.json` → `"env"`. Применяется к tools без собственного лимита; image-контент тоже под ним.
- Фиксированный порог предупреждения в transcript viewer — **10 000 токенов**.
- Для успешного **текстового** результата без `anthropic/maxResultSizeChars`: если он длиннее **50 000 символов**, Claude Code сохраняет его в файл (`~/.claude/projects/.../tool-results/`) и заменяет в диалоге на ссылку-файл, **независимо** от токенов и от `MAX_MCP_OUTPUT_TOKENS` (переменная этот порог не меняет).
- Tool может объявить `_meta["anthropic/maxResultSizeChars"]` в `tools/list` — текстовый порог поднимается до значения (жёсткий потолок **500 000 символов**), независимо от `MAX_MCP_OUTPUT_TOKENS`; image всё равно под token-лимитом.
- HTTP/SSE-ответ > **16 MiB** (после распаковки) — запрос падает; WebSocket-сообщение > 16 MiB — соединение закрывается. Ошибка (`isError: true`) длиннее ~11 000 символов обрезается до первых 5 000 + последних 5 000 с маркером.
- Следствие для 20: `budget_tokens ≤ min(requested, 25000)` с запасом на JSON/обёртку; и держать ответ заметно ниже 50 000 символов, чтобы не улететь в spill-to-file; 10k — порог предупреждения, не hard cap.

### 3. Формат JSONL (Claude Code, Codex, Cursor)

| Источник | Путь и формат | Sidechain/субагенты | Compaction-маркер | Поля для идемпотентного `event_id` | Локальная проверка / статус |
|---|---|---|---|---|---|
| **Claude Code** | `~/.claude/projects/<project>/<session-id>.jsonl`; `<project>` — путь cwd с заменой неалфанум на `-` (при >200 символов — усечение+hash); каждая строка — JSON (message/tool use/result/request metadata/прочее). Формат **internal to Claude Code и меняется между версиями** (офиц. предупреждение — не считать стабильным контрактом). `cleanupPeriodDays` default 30 дней; бывают `.orphaned-*.jsonl`/`.jsonl.superseded-*`, `tool-results/`, `file-history/`. | Офиц. дока: транскрипты субагентов — в `projects/<project>/<session>/subagents/` **в том же формате**; `SubagentStop.agent_transcript_path` пример `.../<session>/subagents/agent-<agent_id>.jsonl`; SDK-сообщения субагента несут `parent_tool_use_id` и `agent_id`; результат Agent tool содержит `agentId: <id>`. Локальные 13 файлов (v2.1.337/2.1.341) имеют поле `isSidechain`, но в них нет субагентов/`true` — точные поля записей subagent-файла локально не наблюдали (`unverified exact fields`). | Офиц. SDK-тип `SDKCompactBoundaryMessage`: `{"type":"system","subtype":"compact_boundary","uuid":UUID,"session_id":string,"compact_metadata":{"trigger":"manual"|"auto","pre_tokens":number}}`; SDK также шлёт его в stream. В локальных JSONL есть `type:"system"` с `subtype` (`stop_hook_summary`, `api_error`) и `uuid`, но compaction-примера локально нет — точная JSONL-строка `compact_boundary` локально не наблюдалась (`unverified exact line`); hooks дают `PreCompact.trigger`/`PostCompact.compact_summary`. | `uuid` (UUID) + `sessionId`; цепочка `parentUuid`. В локальных user/assistant/attachment/system записях `uuid` есть всегда; служебные (`api-request*`, `queue-operation`, `cost-state`, `last-prompt` и т.п.) `uuid` не имеют — их не ингестить как сообщения. `hash(session_id, uuid)` валиден для контентных записей; для метаданных — игнор/фолбэк. | Локально: 13 `.jsonl` в `~/.claude/projects/`, 14 user + 17 assistant + 132 attachment + 18 system, все с `uuid`, `parentUuid`, `sessionId`, `timestamp`, `isSidechain:false`; варианты v2.1.337/v2.1.341. Sidechain/compact — по докам/SDK, точные строки `unverified`. |
| **Codex** | `~/.codex/sessions/YYYY/MM/DD/rollout-<timestamp>-<id>.jsonl` (в т.ч. имена с суффиксом id через `_`); строка — `{timestamp, ordinal, type, payload}`. | **Есть**, отдельными rollout-файлами: `session_meta.payload` содержит `id` (id child thread), `parent_thread_id`, `forked_from_id`, `thread_source: "subagent"`, `source.subagent.thread_spawn: {parent_thread_id, depth, agent_path, agent_nickname, agent_role}`. Локально: 14 из 54 файлов — subagent/fork (`parent_thread_id`), 3 файла с >1 `session_meta`. `parent_session_id` = `parent_thread_id` / `source.subagent.thread_spawn.parent_thread_id`. | **Есть**: `type:"compacted"`, `payload.message` — summary (строка; в части записей пустая). Локально 16 записей `compacted` в 54 файлах (часть с summary 6–11 КБ, часть `""`). | **Нет uuid на строку.** У каждой строки есть уникальный в пределах файла монотонный `ordinal` (локально 0 дубликатов в 33699 строках). У `response_item` (кроме 12) есть `payload.id`/`call_id` (`msg_...`, `ctc_...`, `call_...`), у `event_msg`/`turn_context`/`world_state`/`token_usage_record`/`compacted` id нет. Идемпотентность: `hash(session_id, ordinal)` или `hash(session_id, payload.id/call_id)` для response_item; `session_id` из `session_meta.payload.id` (child) + `session_id` поля хранить как parent при наличии. | Локально: 54 файла, 33 699 строк, типы `response_item`, `event_msg`, `token_usage_record`, `turn_context`, `world_state`, `session_meta`, `compacted`, `inter_agent_communication_metadata`; CLI 0.172.0. Рядом есть `~/.codex/thread_history_1.sqlite` и CLI `migrate-rollouts` (paginated thread history) — SQLite-история существует параллельно, но rollout JSONL пишется. Для задачи 19 MVP Codex-парсер не обязателен; факты — для 22/будущего. |
| **Cursor** | `~/.cursor`/`state.vscdb` локально **отсутствуют**; схема чата закрытая, MCP-доступа к архиву нет (`.doc/Бесконечные сессии.txt` §2). | — | — | — | **Не делаем в MVP** (закрытая/недоступная схема; констатация). |

**Итог по JSONL:** для Claude Code `event_id = hash(session_id, uuid)` применим к контентным записям (user/assistant/attachment/system/tool_use/tool_result, включая subagent JSONL); метаданные без `uuid` пропускать. Sidechain-файлы докой подтверждены (`subagents/`), точные поля subagent JSONL проверить фикстурой перед реализацией 19. Compaction: официальный SDK-контракт `system/compact_boundary` + hooks `PreCompact`/`PostCompact`; fallback tailer’а — детект `type="system", subtype="compact_boundary"` и/или `PostCompact`. Для Codex `uuid` нет — использовать `ordinal`; subagent/compaction-поля подтверждены локально. Cursor — вне MVP.

### 4. Извлекаемость `session_checkpoints.state_json`

Таблица «поле → источник» (детализация §4.2 «Бесконечной памяти сессии»; `session_checkpoint` — задача 20, tailer — 19):

| Поле `state_json` | Источник | Что tailer 19 может дать детерминированно | Что может дать только агент через `session_checkpoint` 20 (и `session_note`) | Примечание |
|---|---|---|---|---|
| `task` | **только агент** | Кандидат/evidence: последний user prompt, title/custom-title, текст compaction summary; надёжно сформулировать «текущую задачу» детерминированно нельзя | `state.task` (при `session_checkpoint`); pinned `session_note(kind=decision/constraint)` как контекст | Сервер не подменяет агентское поле эвристикой; при отсутствии — `null` + source=`unset` |
| `plan` | **только агент** | Встречающиеся tool_use вроде `TodoWrite`/`TaskCreate` — harness-specific, не гарантируются и не нормализуются в общий план | `state.plan` (JSON-массив шагов) | Если агент не прислал — `[]`; сырые tool-события остаются в архиве для recall |
| `active_files` | **tailer 19 (+ агент)** | Детерминированно: пути из `tool_use` пользовательских/агентских вызовов (Read/Edit/Write/Glob/Grep и аналоги: `file_path`/`path`), из `tool_result`/созданных файлов; плюс `cwd`/`gitBranch` из записи сессии; дедуп и provenance (`event_id`) | Может уточнить/отсортировать активные файлы в `state.active_files` | Кандидаты сервер считает сам при checkpoint; агентское значение — поверх/дополнение |
| `decisions` | **только агент** | Сырые сообщения/поиск по ним; структурного маркера «решение» в транскрипте нет (эвристика/LLM — не детерминированно; derived-слой отдельно) | `state.decisions` + `session_note(kind=decision, evidence_event_ids)` | Pinned notes — первичный источник для `brief`/агентских решений |
| `rejected_hypotheses` | **только агент** | Только поисковый контекст (сырой транскрипт); детерминированно не выделяется | `state.rejected_hypotheses` + `session_note(kind=warning/decision)` | Не выдумывать из отрицаний в тексте |
| `pending_actions` | **только агент** | Возможны сырые todo/task tool-вызовы как evidence, но нет переносимого детерминированного представления | `state.pending_actions` + `session_note(kind=todo)` | Пустой массив, если агент не передал |
| `artifacts` | **tailer 19 (+ агент)** | Детерминированно: пути созданных/изменённых файлов из Write/Edit/tool_use/tool_result, вложения/медиа из транскрипта (дедуп по пути/хэшу, provenance `event_id`) | Агент подтверждает/добавляет внешние артефакты (URL, коммиты, отчёты) в `state.artifacts` | Кандидаты + агентское дополнение |

**Правило для 19/20:** `PreCompact`-checkpoint синхронно создаёт `session_checkpoints(trigger='pre_compact', covered_to_event_id=<последний заингещенный>, state_json)` с детерминированной частью (`active_files`, `artifacts` — кандидаты из транскрипта/`session_state`, плюс ссылки на заметки) и **пустыми/`null`** для `task/plan/decisions/rejected_hypotheses/pending_actions`, если агент не передал их через `session_checkpoint`/`session_note`; поля снабжаются источником (`server`/`agent`/`unset`) и provenance. Агентское дополнение — через `session_checkpoint(state?)` (валидировать ключи/JSON-типы, не принимать от модели чужой session_id). `session_state.brief_md` (20) строится из pinned `session_notes`, детерминированной части checkpoint и `session_state`, без выдачи эвристики за факт.

### 5. Таблица решений: источник → привязка → tailer/ingest → hooks

| Источник | Способ привязки (MVP) | Что парсит tailer 19 / ingest | Что гарантируют hooks / ограничения |
|---|---|---|---|
| **Claude Code** | **B — per-session HTTP endpoint + токен** (основной): лаунчер создаёт сессию/привязку (`session_bindings.transport=http`, только `token_hash`), генерирует per-session MCP-конфиг (`--mcp-config`/`--strict-mcp-config`, поле `"type":"http"` и заголовок `Authorization: Bearer <token>` / URL `/mcp/s/{token}`), сервер маппит токен→`session_id`; агент/model session_id не передаёт. **C — fallback**: per-session stdio-wrapper через `--mcp-config` с env `CHATSINK_SESSION_ID` (+токен привязки), `transport=stdio`; скоуп всё равно проверяется сервером по `session_bindings`. D — не auth. | `~/.claude/projects/**/*.jsonl` и `projects/<project>/<session>/subagents/*.jsonl` (общий парсер для 19/22): user/assistant/tool_use/tool_result/attachment/system, sidechain-сессия (`parent_session_id`), `compact_boundary`/`PostCompact`; `event_id=hash(session_id, uuid)`; игнор метаданных без `uuid`; `tool-results/` как внешние файлы; учёт `cleanupPeriodDays`/superseded/orphaned; формат версионно-хрупкий — фикстуры и defensive-парсер. | `PreCompact` (matcher `manual|auto`) → command-hook POST checkpoint: синхронно дотянуть хвост и создать pre_compact checkpoint (warning: `transcript_path` асинхронен и может отставать — перечитывать/повторять до стабилизации, не обещать hard-lossless только хуком). `SessionStart` matcher/source `compact` → command-hook печатает `additionalContext` с инструкцией вызвать `session_brief()`+`session_recall()`; plain stdout тоже идёт в контекст. `PostCompact` даёт `compact_summary` для `compaction_events`; `SubagentStop` — `agent_transcript_path`/`agent_id`. Без hook’а tailer находит `compact_boundary` → `compaction_events` с gap для `session_status`. |
| **Любая Matrix-сессия (Hermes, OpenClaw, Matrix-native боты)** | **A — `room_id → session_id`** (для тредовых сессий внешний ключ `room_id + thread_root_event_id`; idempotent регистрация `(harness, external id)` в 18, `chat(type='session')`). | Не JSONL-tailer: live-события приходят через sink/CS-ingest (05/06) как Matrix events; нормализовать `m.room.message`, правки `m.replace` (не дублировать версии), треды `m.thread`, вложения; progress/thinking-панели и реакции — как tool-noise/не сообщения; полный внутренний tool-транскрипт агента в Matrix отсутствует. | Harness-hooks Hermes/OpenClaw в MVP не интегрируются; гарантий flush перед их compaction нет. Для A lossless-гарантия = только чат-видимая переписка в комнате/треде; внутренние tool calls/состояние/compaction — вне Matrix (у OpenClaw — SQLite Gateway store, у Hermes — gateway-store `unverified`). Если нужна привязка MCP-tools к внутренней сессии харнесса — B/C wrapper/плагин (поддержка per-session env/headers у Hermes/OpenClaw `unverified`, вне MVP) или будущий tailer нативного store. |
| **Cursor** | — | — | **Не делаем в MVP** (закрытый `state.vscdb`, локально отсутствует; только констатация). |

**Совместимость с задачей 18:** выбранный для Claude Code **B** использует уже заложенные в 18 `session_bindings` (`token_hash`, `transport=http`, `revoked_at`, `last_seen_at`, уникальный индекс по токену) и скоуп по токену на входе MCP HTTP (15); **C** (`stdio` + `CHATSINK_SESSION_ID`) — запасной транспорт той же модели привязки. В обоих случаях `session_id` из аргументов tool-вызовов не участвует в авторизации/изоляции.

### Unverified / fallback (явно)

- **Claude Code JSONL subagent-записи:** папка `subagents/`, `agent_transcript_path`, `agent_id`, «same format», `parent_tool_use_id` — подтверждены офиц. докой/SDK; точные поля самих subagent-строк (включая `isSidechain`/`sessionId`/`agentId` в файле) локально не наблюдались (в 13 локальных файлах нет субагентов). **Fallback:** до реализации 19 собрать реальную фикстуру `subagents/agent-*.jsonl` (запуск с subagent) и проверить парсер; привязка Claude Code (B/C) и hooks от формата JSONL не зависят.
- **Claude Code JSONL compaction-строка:** SDK-схема `system/compact_boundary` подтверждена, точная сериализация в JSONL локально не наблюдалась. **Fallback:** детект по `type=system, subtype=compact_boundary` + hooks `PreCompact`/`PostCompact`; при несовпадении формата — fallback на `PostCompact.compact_summary`/gap в `session_status`, этап не блокируется.
- **Hermes/OpenClaw «сессия = комната»:** подтверждено, что это **не безусловно**; A применим только к чат-видимой Matrix-переписке при явной конфигурации 1 сессия ↔ 1 комната/тред. Внутренний транскрипт/compaction в Matrix не гарантируются; их нативные хранилища и инъекция per-session MCP (B/C) — `unverified`/вне MVP.
- **Codex JSONL:** `uuid` на строку нет, идемпотентность через `ordinal`; subagent/compaction подтверждены локально (54 файла). В MVP tailer 19 — Claude Code; факты Codex — для 22/будущего.
- **Cursor:** локально `~/.cursor`/`state.vscdb` отсутствует; закрытая схема; **не делаем в MVP**.
- **Websearch:** недоступен (HTTP 403); все утверждения выше опираются на прямые страницы официальной документации, GitHub raw/API и локальные файлы.

### Источники

- **Claude Code:**
  - Hooks (lifecycle, matcher, SessionStart/PreCompact/PostCompact/SubagentStop, общие поля, HTTP/mcp_tool ограничения): `https://code.claude.com/docs/en/hooks` (§§ Hook lifecycle, Matcher patterns, Common input fields, SessionStart, PreCompact, PostCompact, SubagentStop)
  - Env variables (`MAX_MCP_OUTPUT_TOKENS`, default 25000): `https://code.claude.com/docs/en/env-vars`
  - MCP output limits (25k default, 10k warning, 50k chars spill, 16 MiB, maxResultSizeChars 500k, error truncation): `https://code.claude.com/docs/en/mcp` (#mcp-output-limits-and-warnings, #raise-the-limit-for-a-specific-tool)
  - Sessions/transcripts (`~/.claude/projects/<project>/<session-id>.jsonl`, internal/version-changes warning, export/script interfaces): `https://code.claude.com/docs/en/sessions` (#where-transcripts-are-stored, #access-conversations-from-scripts)
  - `~/.claude` application data (`projects/<session>.jsonl`, `subagents/`, `tool-results/`, `cleanupPeriodDays` 30, retention): `https://code.claude.com/docs/en/claude-directory` (#application-data, #cleaned-up-automatically)
  - Subagents (`agentId`, `parent_tool_use_id`, `agent_id`): `https://code.claude.com/docs/en/sub-agents` и `https://code.claude.com/docs/en/agent-sdk/subagents`
  - Compaction boundary SDK type `SDKCompactBoundaryMessage` и automatic compaction: `https://code.claude.com/docs/en/agent-sdk/typescript#sdkcompactboundarymessage`, `https://code.claude.com/docs/en/agent-sdk/agent-loop#automatic-compaction`
  - Monitoring/event correlation (формат транскрипта internal; `message.uuid`): `https://code.claude.com/docs/en/monitoring-usage#event-correlation-attributes`
  - Локально: `claude --version` → `2.1.341`; `claude --help` (`--mcp-config`, `--strict-mcp-config`); 13 файлов `~/.claude/projects/**/*.jsonl` (версии 2.1.337/2.1.341) — срез полей/типов/отсутствия subagent/compact.
- **OpenClaw:**
  - Matrix threads & sessions (DM `sessionScope` default `per-user`/`per-room`, thread routing, ACP bindings, history): `https://docs.openclaw.ai/channels/matrix/threads-and-sessions`
  - Channel routing (SessionKey shapes, `session.dmScope` default `main`, `session.groupScope`, thread suffix): `https://docs.openclaw.ai/channels/channel-routing`
  - Session management (Gateway-owned state, SQLite `~/.openclaw/agents/<agentId>/agent/openclaw-agent.sqlite`, archive path, lifecycle): `https://docs.openclaw.ai/concepts/session`
  - Compaction/checkpoint (`session:compact:*` hooks, transcript saved, summary headings): `https://docs.openclaw.ai/concepts/compaction`
  - Session schema/transcript event structure (`message`, `custom_message`, `compaction`, `reset`, `supersedesEntryId`): `https://docs.openclaw.ai/reference/session-management-compaction/schema`
  - Matrix messaging (streaming preview/edits/progress, durable queue, dedupe by event ID): `https://docs.openclaw.ai/channels/matrix/messaging`
  - Исходники: `https://github.com/openclaw/openclaw` (`extensions/matrix/src/session-route.ts`, `docs/channels/matrix/*`)
- **Hermes Agent:**
  - Дока Matrix (session model, `group_sessions_per_user`, `MATRIX_SESSION_SCOPE`, threads/auto-thread, tool-activity panes): `https://github.com/NousResearch/hermes-agent/blob/main/apps/docs/content/en/user-guide/messaging/matrix.md` (веб-дока `https://hermes-agent.nousresearch.com/docs/`)
  - Код: `https://github.com/NousResearch/hermes-agent/blob/main/plugins/platforms/matrix/adapter.py` (`send_message_event(RoomID(chat_id), EventType.ROOM_MESSAGE, ...)`, `m.thread`/`m.replace`, `session_scope`, `PromptContext` с `chat_type/session_key/thread_id/user_id`), `plugins/platforms/matrix/send_targets.py`, `plugins/platforms/matrix/plugin.yaml`
  - Репозиторий: `https://github.com/NousResearch/hermes-agent`
- **Codex:** локально `codex --version` → `codex-cli 0.172.0`, `codex --help` (`migrate-rollouts`, `resume`), 54 файла `~/.codex/sessions/2026/**/rollout-*.jsonl` (33 699 строк; `session_meta` с `parent_thread_id`/`forked_from_id`/`source.subagent.thread_spawn`, `compacted`, `ordinal`), `~/.codex/thread_history_1.sqlite`.
- **Cursor:** локально `~/.cursor` и `state.vscdb` не найдены; closed schema по `.doc/Бесконечные сессии.txt` §2 — **не делаем в MVP**.
