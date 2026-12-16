# 20 — Сессионные MCP-tools и recall

**Этап:** M4.5 · **Порядок:** 20 · **Зависит от:** 13, 15, 18, 19 · **Блокирует:** 24 · **Закрывает:** критерий M4.5

## Цель

Инструменты §3.4 источника поверх core MCP (15) и реестра сессий (18): агент после сжатия одной подсказкой получает брифинг и релевантные куски архива — в жёстком токен-бюджете, без надежды на «дисциплину» модели.

## Вход

- `.doc/Бесконечные сессии.txt` §3.3–§3.6, §5; `.doc/Бесконечная память сесии.txt` §§3–9 (детализация: brief-формат, notes, checkpoints, recall-схема, tool-noise, ranking-формула, summary_nodes, project_brief, leases, критерии §9); core tools задачи 15; данные из tailer’а (19); AI-очередь для summary_nodes (13)

## Работы

- [ ] `session_state.brief_md` — детерминированная сборка (не LLM) строго по секциям источника: Текущая задача / Принятые решения / Ограничения / Открытые вопросы / Файлы/модули в работе / Последние важные события; ≤ 1500–2500 токенов; каждый пункт — с provenance (event_id/note_id источника), решения и ограничения берутся прежде всего из pinned `session_notes` (19/18), не из пересказа транскрипта. Триггеры пересборки (аудит C6): `session_note` — синхронно при записи (дёшево: сборка из таблиц сессии); compaction-событие (19) — асинхронно, `version` в `session_state` инкрементируется при каждой пересборке, а ответ `session_brief` отдаёт версию — stale-brief между compaction и пересборкой виден агенту по версии, а не преподносится как актуальный
- [ ] Tools: `session_whoami`, `session_brief`, `session_recall`, `session_timeline`, `session_expand`, `session_note`, `session_checkpoint`, `session_resume`, `session_status`, `project_recall`, `project_brief`. Семантика:
  - `session_note(text, kind=decision|constraint|todo|artifact|warning, evidence_event_ids?)` — только в свою сессию (скоуп по токену), **append-only**: старое не удаляется, а superseded новой заметкой (`supersedes`), каждая заметка с provenance (`created_by` agent|hook|user|plugin) и попадает в brief;
  - `session_checkpoint(state?)` — пишет `session_checkpoints` (state_json: task/plan/active_files/decisions/rejected_hypotheses/pending_actions/artifacts; сервер дополняет детерминированную часть из транскрипта, модель может передать свою); `session_resume(checkpoint_id?)` — возвращает checkpoint + brief, но встраивать его в контекст лучше wrapper’ом/хуком после compact, а не ждать, что модель сама догадается (подсказка из 19);
  - `session_status` — точная схема источника: `indexed_messages, last_indexed_event_id, last_compaction, estimated_context_tokens, compact_threshold_tokens, gaps[], brief_version`; gaps вычисляются из курсоров tailer’а и покрытий compaction (включая fallback-случай без PreCompact из 19);
  - `project_brief(project_id, budget_tokens=2000)` — цель проекта, архитектурные решения, активные задачи, важные факты, последние изменения, ссылки на источники; v1 собирается из core-данных и summary_nodes, секция фактов обогащается плагином 27 позже;
  - leases (P2, stretch): `session_lease_acquire/release` поверх `session_leases` (18) с TTL; в критерий приёмки M4.5 не блокирует.
- [ ] Scope-политика recall (источник §3.3): по умолчанию только текущая сессия; `scope=session|subtree|project|global|auto` — auto при малом числе хитов в сессии предлагает project fallback, global — только явным `scope=global`; субагент по умолчанию видит свою сессию + разрешённый родительский контекст (поддерево по `parent_session_id`/`agent_kind` из 18); `project_recall` — обёртка с `scope=project` поверх того же движка, не отдельный поиск
- [ ] Серверный скоуп по привязке (18): `session_*` без токена сессии не работает; `project_recall` — явный fallback за пределы сессии с флагом расширения в ответе
- [ ] Бюджетная упаковка ответа — точная схема источника §3.3: `{scope, budget_tokens, used_tokens, items:[{event_id, ts, role, kind, snippet, expand}], truncated}`; `budget_tokens ≤ min(requested, harness_mcp_output_cap)` (кап — из отчёта задачи 17); `used_tokens` считается фактически по собранному ответу (оценщик из 19), упаковка жадная по рангу до бюджета, нарезка — только по границам items с маркером `truncated: true` и `expand`-ссылкой на каждый hit; полные тексты и tool-дампы в recall не отдаются никогда (только snippet + expand)
- [ ] Ранжирование v1 (без векторов): `pinned/decisions > recent > BM25 (FTS) + recency decay → RRF-слияние`, буст по `salience`; BM25 берётся из `SearchProvider` задачи 03 (на SQLite — `fts5 bm25()`, на PG — `ts_rank`, на MySQL — relevance FULLTEXT; если провайдер score не отдаёт — recency+LIKE fallback с пометкой); итоговая формула источника §5.7: `score = RRF(BM25, vector) × recency_decay × salience_weight × pinned_boost × scope_priority` (векторный член вырождается до BM25, пока не включён 24); приоритеты pinned/decisions > recent > older > project > global. Плюс diversity: почти одинаковые сниппеты (по нормализованному хэшу/перекрытию) в одной выдаче схлопываются до первого с пометкой — 10 копий одного дампа бюджет не съедают
- [ ] Temporal windows (§5.8 источника): `session_expand(event_id, before=3, after=3, budget_tokens)` возвращает компактное окно вокруг hit’а в пределах бюджета; в самом `session_recall` окно не разворачивается (только snippet), разворот — явным expand
- [ ] Иерархические суммаризации (§5.9): `summary_nodes` (таблица из 18) на уровнях message → window(30–50) → session → project; построение — фоновой задачей через AI-очередь (13) при включённом AI, иначе детерминированно пропускается (уровень окна собирается из первых содержательных фрагментов — пометка `model=null`); retrieval при большом бюджете сначала отдаёт обзор верхнего уровня, drill-down — через `session_expand`. Принцип источника: summary — производный слой с provenance (`from/to_event_id`, `prompt_hash`), архив `events` никогда не заменяется summary

## Не входит

Векторный поиск (23/24), замена compaction харнесса (запрещено), self-editing memory в стиле Letta как обязательный механизм (§4 источника — только `session_note` как пиннинг).

## Приёмка

- [ ] Сценарий: сессия сжата (симуляция) → агент по подсказке вызывает `session_brief` + `session_recall(текущая задача)` и находит нужное решение из пре-compact части архива
- [ ] Ответы `session_recall`/`session_timeline` укладываются в заданный `budget_tokens` на фикстурах с большими tool-дампами
- [ ] Чужая сессия через её токен не видна; `project_recall` явно помечает выход за скоуп сессии
- [ ] Латентность `session_recall` на сессионном корпусе (тысячи сообщений) — p95 < 150 мс без vector rerank на dev-стенде (замер в тесте/бенче, методика как в задаче 28)
- [ ] Измеримые критерии источника §9: восстановление текущей задачи после симулированного compaction ≥ 90% успешных recoveries на тестовом наборе сессий (сценарий brief+recall); cross-session leakage = 0 (чужие события не попадают ни в один session-tool); `session_recall` укладывается в бюджет в 100% ответов выборки; повторный ingest того же транскрипта без дублей; tool-дамп 1 МБ не попадает целиком в MCP-ответ; compaction без PreCompact обнаруживается и виден как `gaps` в `session_status`; корпус 10k сообщений не раскачивает RAM ядра (замер по методике задачи 28)

## Проверка

```bash
cargo test --quiet --test session_mcp
```
