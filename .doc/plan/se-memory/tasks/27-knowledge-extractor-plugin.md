# 27 — Плагин knowledge_extractor: факты, домены, граф

**Этап:** M7 · **Порядок:** 27 · **Зависит от:** 14, 16, 24 · **Блокирует:** 28

## Цель

База знаний по проекту из ТЗ §13.1: AI-препроцессор извлекает факты/домены/связи из сообщений, графовые рёбра с evidence, MCP-отдача и вклад в статистику участников.

## Вход

- ТЗ §13.1 (DDL плагина), §10.4–10.5 (mapper/конфиги), AI-очередь (13) и ai_summarizer как образец (14); graph-модуль (24)

## Работы

- [x] Плагин `knowledge_extractor`: миграции `knowledge_extractor_facts`, `knowledge_extractor_domains` (иерархия `parent_id`), `knowledge_extractor_fact_domains`, `knowledge_extractor_relations` (полиморфные концы, `evidence_event_id` обязателен) — *реализовано: data-only `plugins/knowledge_extractor/` (manifest/config/schema/prompt/schemas/4 таблицы/self-FK доменов/UNIQUE natural keys/индексы `knowledge_extractor_*`, uninstall только свои), mapper-схемы `facts/domains/fact_domains/relations`.*
- [x] Препроцессор на `message.created` (post_commit, `continue`): batch-окна по чату; `prompt.md` требует JSON по схеме (факты с привязкой к исходным сообщениям батча **по индексам**: модель ссылается на порядковые номера сообщений в батче, а не на event_id — ядро мапит индекс→реальный `event_id` из контекста задачи, аудит C5, как и все идентификаторы); запись — только через mapper (10) — *реализовано: hook yaml `len(project_ids)>0 and text_body>=min_text_length` batch, `preprocessors/extract/prompt.md`, `schemas/extraction.yaml` (`pipeline: knowledge_graph`, strict additionalProperties:false) + core `knowledge.rs`/`ai_queue` индекс→event_id (невалидный/out-of-range → SchemaValidation→retry→failed без строк), запись только `insert_mapped_in_tx` по схемам; идентификаторы только из контекста.*
- [x] Доменная иерархия: модель предлагает домен именем → ядро/плагин находит или создаёт с родителем из схемы (никаких доменов «похожих» дублей без нормализации имён) — *реализовано: `normalize_domain_name` (trim/lowercase/ё→е/collapse spaces), детерминированный `domain_id`/`domain_key`, `UNIQUE(project_id, domain_key)` + upsert, неизвестный parent создаётся, циклы/глубина >8 безопасно обнуляют parent_id (задокументировано), parent-before-child порядок.*
- [x] Рёбра: `authored`/`derived_from`/`supports`/`contradicts`/`depends_on`/`mentions` с evidence; при включённом `graph` (24) — дублирование в GraphStore, SQL остаётся источником истины — *реализовано: auto `authored` (participant→fact) и `derived_from` (fact→message) + model `supports/contradicts/depends_on/mentions`, `evidence_event_id NOT NULL` из индекс→event_id; при `cfg(feature="graph")` и `modules.graph && graph.enabled` `AiQueue` дублирует рёбра `SqlGraphStore::upsert_edge` best-effort после коммита (ошибка warn), без graph SQL-вариант работает; тесты с `--features graph` и без.*
- [x] Plugin MCP-tools (реестр 16): `get_facts(project_id, domain_id?, limit)`, `graph_neighbors(entity, depth≤2)` — компактно, с лимитами — *реализовано: декларативные `mcp/get_facts.yaml` (project_id required, domain_id?, обязательный limit max 100) и `mcp/graph_neighbors.yaml` (рекурсивный TemplateQuery по plugin relations, entity required, project_id?, depth 1..2, limit default 20 max 100; работает без graph); read-only, в tools/list/registry, исчезают при disable/uninstall.*
- [x] Обогащение статистики: факты/решения/задачи на участника через `authored`/`derived_from` в `get_project_stats` (16) — аддитивно, базовый SQL §13.2 не ломать — *реализовано: поля `facts/decisions/tasks` у участников (authored participant→fact, event_ts-фильтр), только при активном enabled-плагине/таблице; без плагина/disabled нули, базовый SQL не изменён; `mcp_projects` обновлён, `knowledge_extractor` проверяет вклад и disabled.*

## Не входит

Семантический поиск (24 — здесь только графовая навигация), автоматическое применение фактов как «истины» в core (это плагинная проекция, ядро о ней не знает)

## Приёмка

- [x] Прогон на фикстурах переписки с мок-моделью: факты записаны с валидными `evidence_event_id`, домены не плодят дублей при повторном батче (upsert по ключам схемы) — *реализовано: `core/tests/knowledge_extractor.rs`, 9 тестов на SQLite+axum mock: поток Ingestor/HookEngine/очередь, все relation types с валидными event_id, иерархия/регистр/ё/повторный батч/повторный ingest без дублей, invalid JSON/out-of-range/подмена id → retry→failed без строк, disable/enable/uninstall/reinstall, stats и brief.*
- [x] `graph_neighbors(fact)` возвращает ожидаемых соседей в пределах глубины; без модуля graph работает SQL-вариант — *проверено: depth1=5 рёбер факта, depth2 включает mentions через соседа, depth3 ошибка, отсутствующий entity `[]`; SQL-вариант без graph и graph-проекция под `--features graph` (11/11 рёбер, совпадение relation_id/полей).*
- [x] `get_facts` в бюджете ответа (лимит обязателен); статистика участника учитывает его факты; секция «важные факты» в `project_brief` (задача 20) с этого момента наполняется отсюда, до плагина — пуста/из summary_nodes — *проверено: get_facts без limit ошибка/limit=1/фильтры/компактный ответ; stats alice 2/1/1, bob 1/0/0, без плагина нули; project_brief до плагина без фактов, после — факты + provenance fact:/event: в бюджете 2000, disabled/uninstall без ошибок/без фактов.*

## Проверка

```bash
cargo test --quiet --test knowledge_extractor
```

## Исправления по ревью (2026-12-19)

- **Домены:** `schemas/domains.yaml` использует mapper `preserve_columns:
  [created_at]` и `coalesce_columns: [parent_id, description]`; повторный
  батч без parent/description сохраняет существующие поля и `created_at`,
  явные непустые значения обновляют. `normalize_document_with_existing`
  учитывает загруженную из БД иерархию (`Tx::fetch_domain_hierarchy`):
  циклы/глубина >8 через существующие домены отклоняют новый link с
  сохранением прежнего parent/NULL; auto-parent не перетирает existing.
- **Mode override:** `ai_queue::handle_hook_event`/`tick_cron` отдают
  приоритет effective-config `mode` над дефолтом hook YAML; per-chat/project
  overrides `mode`/`min_text_length`/`batch`/`priority` проверены тестом с
  temp-конфигом. Hook yaml `mode: batch` остаётся fallback.
- **Partial install:** `knowledge_plugin_active` проверяет все 4 таблицы
  плагина (`facts`/`domains`/`fact_domains`/`relations`) и `enabled=TRUE`;
  stats/brief при отсутствии любой таблицы возвращают базовые/пустые данные
  без SQL-ошибки, declarative tools возвращают MCP tool error без паники.
- **Cache-hit:** `serve_cache_hit` выполняет mapped/pipeline-запись и
  переход `pending→done` в одной TX; ошибка откатывает задачу/строки, удаляет
  повреждённый cache-entry и возвращает ошибку enqueue (следующая попытка
  идёт через модель), валидный cache-hit переписывает строки и
  переиспользует done-задачу без HTTP.
- **Multi-project ограничение:** задача очереди несёт один `project_id`;
  для чата с несколькими проектами knowledge_extractor обрабатывает только
  первый `project_ids[0]` (фанаута по проектам нет) — зафиксировано в
  README/state/коде.
- **Метаданные `model`:** в facts пишется resolved модель AI-клиента
  (`response.model`/кэша), не значение из JSON модели; `project_id`/
  `chat_id`/`event_id` — из trusted task context/батча, `prompt_hash` —
  вычисленный очередью.
- **Тесты:** `core/tests/knowledge_extractor.rs` — 14 тестов по умолчанию
  (+1 graph-only = 15 с `--features graph`), добавлены проверки hook
  condition skip, overrides, сохранения полей/DB-циклов доменов, partial
  install, cache-hit (valid/invalid), best-effort ошибки graph-проекции,
  project/entity/clamp для `graph_neighbors`/`get_facts`, пустого/
  out-of-range `evidence_indices`; unit-тест mapper preserve/coalesce.
