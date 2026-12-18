# knowledge_extractor

Declarative data-only AI plugin (task 27, spec §13.1). It extracts project
knowledge facts, a normalized domain hierarchy and evidenced graph relations
from batched chat messages through the persistent AI queue (task 13) and the
declarative mapper (task 10). Core code does not live in this directory.

## Files

- `manifest.yaml` — `kind: declarative`, `requires_modules: [ai]`, tables
  whitelist (`knowledge_extractor_domains`, `knowledge_extractor_facts`,
  `knowledge_extractor_fact_domains`, `knowledge_extractor_relations`),
  post-commit `message.created` hook (`on_error: continue`) and plugin MCP
  tools `get_facts` / `graph_neighbors`.
- `config.yaml` + `config.schema.json` — defaults plus
  `sources.<source>.chats.<chat|*>` / `projects.<project>` overrides:
  `enabled`, `model`, `json_mode`, `mode`, `batch.max_messages` /
  `max_window_seconds`, `min_text_length`, `priority`, `limits`
  (`max_facts_per_batch`, `max_domains_per_fact`, `max_domains_per_batch`,
  `max_relations_per_batch`).
- `preprocessors/hook/message.created.yaml` — batch windows per chat; skips
  messages not linked to a project (`len(project_ids) > 0`) and shorter than
  `min_text_length`.
- `preprocessors/extract/prompt.md` — extraction prompt: the model receives
  the batch JSON and must answer with strict `{facts, relations}` JSON. Facts
  reference source messages by **batch indices** (`source_indices`), never by
  event ids.
- `schemas/extraction.yaml` — `pipeline: knowledge_graph` document JSON Schema
  (strict `additionalProperties: false`, no event_id/chat_id/project_id fields
  are accepted from the model), plus per-row schemas `facts.yaml`,
  `domains.yaml`, `fact_domains.yaml`, `relations.yaml` used for every write
  through the mapper.
- `migrations/install.sql` / `uninstall.sql` — create/drop only the four
  prefixed tables (all indexes are `knowledge_extractor_*`, uninstall drops
  only its own tables). Domains have a normalized unique `(project_id,
  domain_key)` and self-referencing `parent_id`; relations have polymorphic
  endpoints, a portable natural unique key and mandatory
  `evidence_event_id`.
- `mcp/get_facts.yaml` — read-only `TemplateQuery` with required `project_id`
  and mandatory bounded `limit` (max 100), optional `domain_id`; returns
  compact fact rows with domain/evidence/author columns.
- `mcp/graph_neighbors.yaml` — read-only recursive `TemplateQuery` over
  `knowledge_extractor_relations` with `entity`, optional `project_id`,
  `depth` 1..2, bounded `limit` (default 20, max 100).

## Core pipeline (task 27)

On a model response the core validates `schemas/extraction.yaml`, maps each
`source_indices` element to the real `event_id`/sender/timestamp of the batched
message payload (out-of-range/invalid indices or empty `evidence_indices` reject
the whole response as a schema validation error; retries follow the queue
policy, then `failed` without partial rows). `project_id`, `chat_id` and
`event_id` come only from the trusted task context / batch payload; `model` is
the queue's resolved model (`response.model`, never taken from model JSON) and
`prompt_hash` is computed by the queue.

The effective plugin config overrides the hook YAML default `mode`
(config `mode`/`batch`/`min_text_length`/`priority`/`enabled`/`model`
per-source/chat/project), so per-chat `mode: per_message` and batch limits
really apply; the hook YAML supplies only the default (`batch`) and condition.

Domain names are normalized (trim, lowercase, `ё -> е`, collapse whitespace)
and turned into deterministic ids per `(project_id, normalized name)`.
`schemas/domains.yaml` uses `preserve_columns: [created_at]` and
`coalesce_columns: [parent_id, description]`: a repeated batch without
`parent`/`description` preserves the already stored hierarchy/description and
never rewrites `created_at`; explicit non-NULL values update them. The core
loads the project's persisted domain hierarchy before normalization and
validates new parent links against it, rejecting (keeping the old parent/NULL)
any link that would create a cycle or exceed depth 8. Unknown parents are
created; auto-added parents do not overwrite existing domain rows. Facts and
relations use deterministic ids so repeated batches/ingest are idempotent.

For each fact the core writes `authored` (participant -> fact) and
`derived_from` (fact -> evidence message) relations with the mapped
`evidence_event_id`; model relations `supports`/`contradicts`/`depends_on`
(fact -> fact) and `mentions` (fact -> domain) also carry mandatory evidence.
When the core `graph` feature is compiled and `modules.graph` + `graph.enabled`
are on, relations are additionally projected into the core `relations` table
via `GraphStore::upsert_edge` (best effort after the plugin SQL commit; the
plugin table remains the source of truth). Without the graph module the SQL
plugin relations are fully functional.

`get_project_stats` additively counts authored facts (plus decision/task
breakdown) per participant when the plugin is installed and enabled; without
the plugin/tables the base stats response is unchanged with zero fact counts.
`project_brief` fills its "Важные факты" section from plugin facts when the
plugin is installed and enabled, with `fact:<id>` and `event:<id>` provenance;
it falls back to summary nodes/empty section otherwise.

Limitations: a queue task carries one `project_id`: for a chat linked to
multiple projects only the first hydrated id is processed (no per-project
fan-out yet; documented in `.doc/state/knowledge-extractor.md`). Live model
quality and PostgreSQL/MySQL live runs are not verified by this repository's
default test suite (SQLite + local mock endpoint; env-gated PG/MySQL smoke
skips without URLs). Partial installs (missing any of the four plugin tables)
are treated as inactive by stats/brief; declarative tools return an MCP tool
error instead of panicking.
