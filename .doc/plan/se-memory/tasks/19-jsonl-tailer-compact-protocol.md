# 19 — JSONL-tailer и протокол вокруг сжатия

**Этап:** M4.5 · **Порядок:** 19 · **Зависит от:** 04, 18 · **Блокирует:** 20, 22

## Цель

Lossless-ingest транскриптов напрямую, минуя лимит Matrix-replay (20 пар): watcher JSONL → общий `ingest()`; и протокол §3.3 источника: flush хвоста перед сжатием харнесса и подсказка агенту после.

## Вход

- `.doc/Бесконечные сессии.txt` §3.2, §3.3; формат файлов — отчёт задачи 17; ingest — задача 04

## Работы

- [ ] Парсер транскриптов (общий модуль, переиспользуется bulk-импортёром задачи 22): user/assistant/tool_use/tool_result, sidechains субагентов (`parent_session_id`), compaction-записи; сессия = chat(`session`). Каждому сообщению присваивается `role` (user|assistant|tool) — в `messages.metadata.role` (колонки role в ядре нет, новую не заводим) и грубый `kind` для recall (decision — по эвристике источника в задаче 20); `agent_kind` сессии при создании sidechain — subagent
- [ ] Watcher на `notify`: каталоги по харнессам из задачи 17; инкрементальный offset-чекпоинт per-file только в `core_file_cursors` (задача 18, аудит A5), идемпотентный `event_id = hash(session_id, uuid записи)`; рестарт не перечитывает обработанное; ротация/truncation файла (размер уменьшился или сменились device/inode) — offset сбрасывается, дедуп по хэшу защищает от повторной записи
- [ ] Tool-noise политика (таблица источника «Бесконечная память» §5.6) в `messages.normalized_body` вместо обрезки «как получится»: user — полностью; assistant decision — приоритетно целиком; tool_use args — кратко; file dump — дедуп/нормализация + snippet; test log — только ошибки и хвост; repeated output — дедуп с ссылкой на первое событие в metadata. Полный текст всегда в `events.json`; FTS для сессионных сообщений индексирует `normalized_body`, если заполнен, иначе `text_body`; `search_messages` ядра (15) наследует выборку через `SearchProvider`. Исходная нормализация (обрезка дампов до бюджета + дедуп повторяющихся) — базовый минимум этой политики: обрезка дампов до бюджета + дедуп повторяющихся (полный текст — в `events.json`, в проекцию/индекс — нормализованный вариант)
- [ ] Подсчёт токенов per message и `salience` (decision > tool_noise — эвристика по типам блоков); асинхронно, не в ingest-TX. Реализация оценщика (аудит B6): трейт `TokenEstimator`; v1 — эвристика (символы/подсчёт по словам с калибровкой на фикстурах) с флагом «оценка» в метаданных, опционально `tiktoken-rs` для OpenAI-совместимых моделей; точный токенизатор Claude недоступен — не обещать точность, для бюджетной упаковки брать запас
- [ ] Протокол сжатия: `POST /sessions/{id}/checkpoint` (PreCompact) — синхронно дотянуть хвост транскрипта, затем создать `session_checkpoints(trigger='pre_compact', covered_to_event_id=<последний заингещенный>)` с детерминированно собираемой частью `state_json` (task/files/decisions из `session_state` и заметок; агентское дополнение — через tool в задаче 20); `POST /sessions/{id}/compaction` (SessionStart source=compact) — summary, covered_range, pre/post tokens, model/prompt_hash → запись `compaction_events`, постановка пересборки `session_state` в AI-очередь/фоновую задачу. Fallback без хука: tailer обнаруживает compaction-маркер в транскрипте (формат — задача 17) → `compaction_events` с пустым summary и разрывом покрытия, который `session_status` покажет как gap; ручная rehydrate в этом случае — те же `session_brief`/`session_recall` (20)
- [ ] Подсказка после compact (шаг 5 источника): hook-инжекция additionalContext «вызови `session_brief()` + `session_recall(<текущая задача>)`» — endpoint/скрипт-обёртка для hook-конфига харнесса, формат по выводу задачи 17

## Не входит

Session MCP-tools (20), bulk-скан всех старых файлов одной пачкой (22; tailer работает инкрементально с момента запуска), замена сжатия харнесса (запрещено источником §4).

## Приёмка

- [ ] На тестовых JSONL-фикстурах: tailer забирает новые строки при дописывании файла; рестарт без дублей; sidechain-сессия связана с родительской
- [ ] Симуляция PreCompact: checkpoint ingest’ит хвост до «сжатия», после которого в БД есть всё, включая последнее сообщение
- [ ] Tool-дамп на 100 КБ хранится в `events`, но в `messages`/индексе — обрезанная нормализованная версия

## Проверка

```bash
cargo test --quiet --test jsonl_tailer
```
