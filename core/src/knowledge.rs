//! Core pipeline for the declarative `knowledge_extractor` plugin (task 27,
//! spec §13.1). The plugin directory is data-only: it declares the prompt,
//! hook, JSON Schemas, mapper schemas, migrations and MCP tools. This module
//! turns one validated model response into deterministic mapper rows:
//!
//! - batch `source_indices` (and relation `evidence_indices`) are mapped to
//!   the real `event_id`/sender/timestamp of the batched payload; the model
//!   never supplies event/chat/project identifiers (audit C5);
//! - domain names are normalized (trim, lowercase, `ё -> е`, collapse spaces)
//!   and get deterministic ids per `(project_id, normalized_name)` so repeated
//!   batches upsert instead of duplicating;
//! - facts, fact-domain links and polymorphic relations get deterministic
//!   ids; `authored`/`derived_from` are derived from the message context and
//!   explicit `supports`/`contradicts`/`depends_on`/`mentions` come from the
//!   model document;
//! - every row is written by the AI queue through the task-10 mapper
//!   (`insert_mapped_in_tx`), never by plugin code/SQL in this module.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::db::DbPool;
use crate::plugin_api::ApiError;

pub const PLUGIN_NAME: &str = "knowledge_extractor";
pub const TABLE_FACTS: &str = "knowledge_extractor_facts";
pub const TABLE_DOMAINS: &str = "knowledge_extractor_domains";
pub const TABLE_FACT_DOMAINS: &str = "knowledge_extractor_fact_domains";
pub const TABLE_RELATIONS: &str = "knowledge_extractor_relations";

/// Effective per-batch limits from the plugin config (`defaults` merged with
/// source/chat/project overrides). The extraction JSON Schema enforces hard
/// caps; these limits are additionally enforced by the core pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KnowledgeLimits {
    pub max_facts_per_batch: usize,
    pub max_domains_per_fact: usize,
    pub max_domains_per_batch: usize,
    pub max_relations_per_batch: usize,
}

impl Default for KnowledgeLimits {
    fn default() -> Self {
        Self {
            max_facts_per_batch: 50,
            max_domains_per_fact: 8,
            max_domains_per_batch: 100,
            max_relations_per_batch: 100,
        }
    }
}

impl KnowledgeLimits {
    pub fn from_config(config: &Value) -> Self {
        let defaults = Self::default();
        let Some(limits) = config.get("limits").and_then(Value::as_object) else {
            return defaults;
        };
        let read = |key: &str, fallback: usize| -> usize {
            limits
                .get(key)
                .and_then(Value::as_u64)
                .map(|v| v.max(1) as usize)
                .unwrap_or(fallback)
        };
        Self {
            max_facts_per_batch: read("max_facts_per_batch", defaults.max_facts_per_batch),
            max_domains_per_fact: read("max_domains_per_fact", defaults.max_domains_per_fact),
            max_domains_per_batch: read("max_domains_per_batch", defaults.max_domains_per_batch),
            max_relations_per_batch: read(
                "max_relations_per_batch",
                defaults.max_relations_per_batch,
            ),
        }
    }
}

/// Trusted task metadata supplied by the AI queue (never model JSON).
#[derive(Debug, Clone, Default)]
pub struct KnowledgeMeta {
    pub project_id: Option<String>,
    pub chat_id: Option<String>,
    pub model: String,
    pub prompt_hash: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DomainRow {
    pub domain_id: String,
    pub domain_key: String,
    pub name: String,
    pub parent_id: Option<String>,
    pub description: Option<String>,
    pub depth: usize,
}

impl DomainRow {
    /// Row payload for the domains mapper schema. Missing parent/description
    /// are omitted (resolved to NULL by the mapper) so the domain upsert's
    /// COALESCE policy preserves already stored hierarchy/description.
    pub fn row_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("name".into(), Value::String(self.name.clone()));
        if let Some(parent_id) = &self.parent_id {
            map.insert("parent_id".into(), Value::String(parent_id.clone()));
        }
        if let Some(description) = &self.description {
            map.insert("description".into(), Value::String(description.clone()));
        }
        Value::Object(map)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FactRow {
    pub fact_id: String,
    pub project_id: String,
    pub chat_id: Option<String>,
    pub event_id: String,
    pub kind: String,
    pub text: String,
    pub summary: Option<String>,
    pub confidence: Option<f64>,
    pub author_id: Option<String>,
    pub source_indices: Vec<usize>,
    pub event_ts: Option<i64>,
}

impl FactRow {
    pub fn row_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("text".into(), Value::String(self.text.clone()));
        map.insert("kind".into(), Value::String(self.kind.clone()));
        map.insert(
            "source_indices".into(),
            Value::Array(
                self.source_indices
                    .iter()
                    .map(|index| json!(*index as u64))
                    .collect(),
            ),
        );
        if let Some(summary) = &self.summary {
            map.insert("summary".into(), Value::String(summary.clone()));
        }
        if let Some(confidence) = self.confidence
            && let Some(number) = serde_json::Number::from_f64(confidence)
        {
            map.insert("confidence".into(), Value::Number(number));
        }
        Value::Object(map)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactDomainRow {
    pub fact_id: String,
    pub domain_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationRow {
    pub relation_id: String,
    pub project_id: String,
    pub source_type: String,
    pub source_id: String,
    pub target_type: String,
    pub target_id: String,
    pub relation_type: String,
    pub weight: Option<f64>,
    pub evidence_event_id: String,
    pub metadata: Value,
}

impl RelationRow {
    /// Projection target for the optional core SQL graph module (task 24).
    pub fn graph_edge(&self) -> GraphEdgeSpec {
        GraphEdgeSpec {
            project_id: self.project_id.clone(),
            source_type: self.source_type.clone(),
            source_id: self.source_id.clone(),
            target_type: self.target_type.clone(),
            target_id: self.target_id.clone(),
            relation_type: self.relation_type.clone(),
            weight: self.weight,
            evidence_event_id: self.evidence_event_id.clone(),
            metadata: self.metadata.clone(),
        }
    }
}

/// Edge to duplicate into the core `relations` table when the graph module is
/// enabled (feature `graph` + `modules.graph` + `graph.enabled`).
#[derive(Debug, Clone, PartialEq)]
pub struct GraphEdgeSpec {
    pub project_id: String,
    pub source_type: String,
    pub source_id: String,
    pub target_type: String,
    pub target_id: String,
    pub relation_type: String,
    pub weight: Option<f64>,
    pub evidence_event_id: String,
    pub metadata: Value,
}

#[derive(Debug, Clone, Default)]
pub struct KnowledgePlan {
    /// Ordered parent-before-child so the self-referencing domain FK holds.
    pub domains: Vec<DomainRow>,
    pub facts: Vec<FactRow>,
    pub fact_domains: Vec<FactDomainRow>,
    pub relations: Vec<RelationRow>,
}

impl KnowledgePlan {
    pub fn graph_edges(&self) -> Vec<GraphEdgeSpec> {
        self.relations.iter().map(RelationRow::graph_edge).collect()
    }
}

#[derive(Debug, Clone)]
struct BatchMessage {
    event_id: String,
    sender_id: Option<String>,
    chat_id: Option<String>,
    event_ts: Option<i64>,
}

fn batch_messages(payload: &Value) -> Vec<BatchMessage> {
    let items: Vec<&Value> = match payload {
        Value::Array(items) => items.iter().collect(),
        Value::Object(_) => vec![payload],
        _ => Vec::new(),
    };
    items
        .into_iter()
        .map(|item| {
            let event_id = item
                .get("event_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let sender_id = item
                .get("sender_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            let chat_id = item
                .get("chat_id")
                .or_else(|| item.get("chat").and_then(|chat| chat.get("chat_id")))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            let event_ts = item.get("origin_server_ts").and_then(Value::as_i64);
            BatchMessage {
                event_id,
                sender_id,
                chat_id,
                event_ts,
            }
        })
        .collect()
}

fn map_indices(
    indices: &[i64],
    events: &[BatchMessage],
    field: &str,
) -> Result<Vec<usize>, ApiError> {
    if indices.is_empty() {
        return Err(ApiError::SchemaValidation(format!(
            "{field} must not be empty"
        )));
    }
    let mut mapped = BTreeSet::new();
    for index in indices {
        if *index < 0 || (*index as usize) >= events.len() {
            return Err(ApiError::SchemaValidation(format!(
                "{field} index {index} is outside the batch (0..{})",
                events.len().saturating_sub(1)
            )));
        }
        let event = &events[*index as usize];
        if event.event_id.trim().is_empty() {
            return Err(ApiError::SchemaValidation(format!(
                "batch message {index} has no trusted event_id in task payload"
            )));
        }
        mapped.insert(*index as usize);
    }
    Ok(mapped.into_iter().collect())
}

/// Normalize a domain name: trim, collapse internal whitespace, lowercase and
/// replace Cyrillic `ё` with `е`. The result is the stable upsert key.
pub fn normalize_domain_name(raw: &str) -> String {
    let lowered = raw.to_lowercase().replace('ё', "е");
    lowered.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn normalize_fact_key(raw: &str) -> String {
    raw.to_lowercase()
        .replace('ё', "е")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn stable_id(prefix: &str, payload: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(payload.as_bytes());
    let hex_digest = hex::encode(hasher.finalize());
    format!("{prefix}{}", &hex_digest[..32])
}

pub fn domain_id(project_id: &str, domain_key: &str) -> String {
    stable_id("dom_", &format!("{project_id}\u{1f}{domain_key}"))
}

pub fn fact_id(project_id: &str, event_ids: &[String], fact_text: &str) -> String {
    stable_id(
        "fact_",
        &format!(
            "{project_id}\u{1f}{}\u{1f}{}",
            event_ids.join("\u{1e}"),
            normalize_fact_key(fact_text)
        ),
    )
}

pub fn relation_id(
    project_id: &str,
    source_type: &str,
    source_id: &str,
    target_type: &str,
    target_id: &str,
    relation_type: &str,
) -> String {
    stable_id(
        "rel_",
        &format!(
            "{project_id}\u{1f}{source_type}\u{1f}{source_id}\u{1f}{target_type}\u{1f}{target_id}\u{1f}{relation_type}"
        ),
    )
}

struct DomainProposal {
    description: Option<String>,
    parent_key: Option<String>,
}

fn schema_err(message: impl Into<String>) -> ApiError {
    ApiError::SchemaValidation(message.into())
}

fn parse_string_list(value: Option<&Value>, field: &str) -> Result<Vec<i64>, ApiError> {
    let Some(value) = value else {
        return Err(schema_err(format!("missing required field '{field}'")));
    };
    let array = value
        .as_array()
        .ok_or_else(|| schema_err(format!("field '{field}' must be an integer array")))?;
    array
        .iter()
        .map(|item| {
            item.as_i64()
                .ok_or_else(|| schema_err(format!("field '{field}' must contain integers")))
        })
        .collect()
}

/// Existing domain hierarchy of a project as `normalized domain_key ->
/// normalized parent_key`. Loaded from the plugin table by the AI queue so
/// new parent links cannot create cycles or exceed depth 8 through ancestors
/// that are not mentioned in the current batch.
pub type ExistingDomainParents = BTreeMap<String, Option<String>>;

/// Validate and normalize a model document (already checked against
/// `schemas/extraction.yaml`) into deterministic mapper rows. Pure variant
/// without database context (existing hierarchy is treated as empty).
pub fn normalize_document(
    document: &Value,
    payload: &Value,
    meta: &KnowledgeMeta,
    limits: KnowledgeLimits,
) -> Result<KnowledgePlan, ApiError> {
    normalize_document_with_existing(
        document,
        payload,
        meta,
        limits,
        &ExistingDomainParents::new(),
    )
}

/// Variant of [`normalize_document`] that takes the project's already stored
/// domain hierarchy into account when validating explicit parent links.
pub fn normalize_document_with_existing(
    document: &Value,
    payload: &Value,
    meta: &KnowledgeMeta,
    limits: KnowledgeLimits,
    existing_parents: &ExistingDomainParents,
) -> Result<KnowledgePlan, ApiError> {
    let Some(project_id) = meta
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err(schema_err(
            "missing project_id in trusted task context for knowledge extraction",
        ));
    };
    let root = document
        .as_object()
        .ok_or_else(|| schema_err("knowledge document must be a JSON object"))?;
    let facts = root
        .get("facts")
        .and_then(Value::as_array)
        .ok_or_else(|| schema_err("knowledge document requires 'facts' array"))?;
    let relations = match root.get("relations") {
        Some(Value::Array(items)) => items.as_slice(),
        None | Some(Value::Null) => &[],
        Some(_) => return Err(schema_err("'relations' must be an array")),
    };
    if facts.len() > limits.max_facts_per_batch {
        return Err(schema_err(format!(
            "too many facts in batch: {} > {}",
            facts.len(),
            limits.max_facts_per_batch
        )));
    }
    if relations.len() > limits.max_relations_per_batch {
        return Err(schema_err(format!(
            "too many relations in batch: {} > {}",
            relations.len(),
            limits.max_relations_per_batch
        )));
    }
    let events = batch_messages(payload);
    if events.is_empty() {
        return Err(schema_err(
            "knowledge task payload contains no batched messages",
        ));
    }

    // Intermediate parsed facts and model relations.
    struct ParsedFact {
        fact_id: String,
        project_id: String,
        chat_id: Option<String>,
        event_id: String,
        kind: String,
        text: String,
        summary: Option<String>,
        confidence: Option<f64>,
        author_id: Option<String>,
        source_indices: Vec<usize>,
        event_ts: Option<i64>,
        domains: Vec<String>,
    }
    let mut parsed_facts: Vec<ParsedFact> = Vec::with_capacity(facts.len());
    let mut domain_proposals: BTreeMap<String, DomainProposal> = BTreeMap::new();
    let mut add_domain = |raw: &str,
                          parent: Option<&str>,
                          description: Option<String>|
     -> Result<String, ApiError> {
        let key = normalize_domain_name(raw);
        if key.is_empty() {
            return Err(schema_err("domain name must not be empty"));
        }
        let parent_key = parent
            .map(normalize_domain_name)
            .filter(|value| !value.is_empty() && value != &key);
        if let Some(parent_key) = &parent_key {
            domain_proposals
                .entry(parent_key.clone())
                .or_insert(DomainProposal {
                    description: None,
                    parent_key: None,
                });
        }
        let entry = domain_proposals
            .entry(key.clone())
            .or_insert(DomainProposal {
                description: None,
                parent_key: None,
            });
        // Merge later explicit occurrences into a placeholder created as an
        // auto-parent earlier in the same document: a child mentioned before
        // its parent must not discard the parent's explicit parent/description.
        if entry.parent_key.is_none()
            && let Some(parent_key) = parent_key
        {
            entry.parent_key = Some(parent_key);
        }
        if entry.description.is_none() && description.is_some() {
            entry.description = description;
        }
        Ok(key)
    };

    for fact in facts {
        let object = fact
            .as_object()
            .ok_or_else(|| schema_err("fact items must be JSON objects"))?;
        let text = object
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| schema_err("fact 'text' must be a non-empty string"))?
            .to_string();
        let source_indices = parse_string_list(object.get("source_indices"), "source_indices")?;
        let mapped_indices = map_indices(&source_indices, &events, "source_indices")?;
        let primary_index = mapped_indices[0];
        let primary_event = &events[primary_index];
        let event_ids: Vec<String> = mapped_indices
            .iter()
            .map(|index| events[*index].event_id.clone())
            .collect();
        let kind = object.get("kind").and_then(Value::as_str).unwrap_or("fact");
        if !matches!(kind, "fact" | "decision" | "task") {
            return Err(schema_err(format!(
                "unknown fact kind '{kind}' (expected fact|decision|task)"
            )));
        }
        let summary = object
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let confidence = match object.get("confidence") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let number = value
                    .as_f64()
                    .ok_or_else(|| schema_err("fact 'confidence' must be a number"))?;
                if !number.is_finite() || !(0.0..=1.0).contains(&number) {
                    return Err(schema_err("fact 'confidence' must be within 0..=1"));
                }
                Some(number)
            }
        };
        let mut fact_domains = Vec::new();
        if let Some(domains) = object.get("domains") {
            let items = domains
                .as_array()
                .ok_or_else(|| schema_err("fact 'domains' must be an array"))?;
            if items.len() > limits.max_domains_per_fact {
                return Err(schema_err(format!(
                    "too many domains on one fact: {} > {}",
                    items.len(),
                    limits.max_domains_per_fact
                )));
            }
            for domain in items {
                let domain_obj = domain
                    .as_object()
                    .ok_or_else(|| schema_err("domain entries must be JSON objects"))?;
                let name = domain_obj
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| schema_err("domain 'name' must be a string"))?;
                let parent = domain_obj.get("parent").and_then(Value::as_str);
                let description = domain_obj
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned);
                let key = add_domain(name, parent, description)?;
                if !fact_domains.contains(&key) {
                    fact_domains.push(key);
                }
            }
        }
        let fact_id = fact_id(project_id, &event_ids, &text);
        let chat_id = primary_event
            .chat_id
            .clone()
            .or_else(|| meta.chat_id.clone());
        parsed_facts.push(ParsedFact {
            fact_id,
            project_id: project_id.to_string(),
            chat_id,
            event_id: primary_event.event_id.clone(),
            kind: kind.to_string(),
            text,
            summary,
            confidence,
            author_id: primary_event.sender_id.clone(),
            source_indices: mapped_indices,
            event_ts: primary_event.event_ts,
            domains: fact_domains,
        });
    }

    // Parse model relations after facts so fact indices are known.
    struct ParsedRelation {
        relation_type: String,
        source_fact: usize,
        target_fact: Option<usize>,
        target_domain: Option<String>,
        evidence_indices: Vec<usize>,
    }
    let mut parsed_relations = Vec::with_capacity(relations.len());
    for relation in relations {
        let object = relation
            .as_object()
            .ok_or_else(|| schema_err("relation items must be JSON objects"))?;
        let relation_type = object
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| schema_err("relation 'type' must be a string"))?;
        if !matches!(
            relation_type,
            "supports" | "contradicts" | "depends_on" | "mentions"
        ) {
            return Err(schema_err(format!(
                "unsupported model relation type '{relation_type}'"
            )));
        }
        let source_fact = object
            .get("source_fact")
            .and_then(Value::as_u64)
            .ok_or_else(|| schema_err("relation 'source_fact' must be an integer"))?
            as usize;
        if source_fact >= parsed_facts.len() {
            return Err(schema_err(format!(
                "relation source_fact index {source_fact} is outside facts (0..{})",
                parsed_facts.len().saturating_sub(1)
            )));
        }
        let target_fact = match object.get("target_fact") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let index = value
                    .as_u64()
                    .ok_or_else(|| schema_err("relation 'target_fact' must be an integer"))?
                    as usize;
                if index >= parsed_facts.len() {
                    return Err(schema_err(format!(
                        "relation target_fact index {index} is outside facts (0..{})",
                        parsed_facts.len().saturating_sub(1)
                    )));
                }
                Some(index)
            }
        };
        let target_domain_name = object
            .get("target_domain")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        match relation_type {
            "mentions" => {
                if target_domain_name.is_none() || target_fact.is_some() {
                    return Err(schema_err(
                        "mentions relation requires target_domain and no target_fact",
                    ));
                }
            }
            _ => {
                if target_fact.is_none() || target_domain_name.is_some() {
                    return Err(schema_err(format!(
                        "{relation_type} relation requires target_fact and no target_domain"
                    )));
                }
            }
        }
        let evidence_raw = parse_string_list(object.get("evidence_indices"), "evidence_indices")?;
        let evidence_indices = map_indices(&evidence_raw, &events, "evidence_indices")?;
        let target_domain = match target_domain_name {
            Some(name) => Some(add_domain(name, None, None)?),
            None => None,
        };
        parsed_relations.push(ParsedRelation {
            relation_type: relation_type.to_string(),
            source_fact,
            target_fact,
            target_domain,
            evidence_indices,
        });
    }
    if domain_proposals.len() > limits.max_domains_per_batch {
        return Err(schema_err(format!(
            "too many domains in batch: {} > {}",
            domain_proposals.len(),
            limits.max_domains_per_batch
        )));
    }

    // Sanitize parent links against both the current batch and the existing
    // database hierarchy: cycles/self-links and depth > 8 are resolved by
    // rejecting the new link and keeping the previously stored parent (or
    // NULL for a new domain), never by mutating unrelated existing rows.
    let max_depth = 8usize;
    let existing_parent_of: BTreeMap<String, Option<String>> = existing_parents
        .iter()
        .map(|(key, parent)| {
            (
                normalize_domain_name(key),
                parent
                    .as_deref()
                    .map(normalize_domain_name)
                    .filter(|value| !value.is_empty()),
            )
        })
        .collect();
    let mut effective_parent_of = existing_parent_of.clone();
    for (key, proposal) in &domain_proposals {
        if let Some(parent) = &proposal.parent_key {
            effective_parent_of.insert(key.clone(), Some(parent.clone()));
        } else {
            effective_parent_of.entry(key.clone()).or_insert(None);
        }
    }
    // Include ancestors of explicit parents even if they are not proposals.
    let parent_keys: Vec<String> = domain_proposals
        .values()
        .filter_map(|proposal| proposal.parent_key.clone())
        .collect();
    for parent_key in parent_keys {
        let existing = existing_parent_of.get(&parent_key).cloned().flatten();
        effective_parent_of.entry(parent_key).or_insert(existing);
    }
    let parent_chain_valid =
        |start: &str, parent: Option<&str>, map: &BTreeMap<String, Option<String>>| -> bool {
            let Some(mut current) = parent.map(str::to_owned) else {
                return true;
            };
            let mut seen = BTreeSet::new();
            seen.insert(start.to_string());
            let mut depth = 1usize;
            loop {
                if !seen.insert(current.clone()) || depth > max_depth {
                    return false;
                }
                match map.get(&current).and_then(|parent| parent.clone()) {
                    Some(next) => {
                        current = next;
                        depth += 1;
                    }
                    None => return true,
                }
            }
        };
    let explicit_parents: BTreeMap<String, String> = domain_proposals
        .iter()
        .filter_map(|(key, proposal)| {
            proposal
                .parent_key
                .as_ref()
                .filter(|parent| *parent != key)
                .map(|parent| (key.clone(), parent.clone()))
        })
        .collect();
    let mut accepted_parents: BTreeMap<String, String> = explicit_parents.clone();
    loop {
        let mut changed = false;
        for (key, parent) in &explicit_parents {
            if !accepted_parents.contains_key(key) {
                continue;
            }
            if !parent_chain_valid(key, Some(parent), &effective_parent_of) {
                accepted_parents.remove(key);
                let fallback = existing_parent_of.get(key).cloned().flatten();
                let fallback = fallback.filter(|fb| {
                    if fb == key {
                        return false;
                    }
                    let mut seen = BTreeSet::new();
                    seen.insert(key.clone());
                    let mut current = fb.clone();
                    let mut depth = 1usize;
                    loop {
                        if !seen.insert(current.clone()) || depth > max_depth {
                            return false;
                        }
                        match existing_parent_of.get(&current).and_then(|p| p.clone()) {
                            Some(next) => {
                                current = next;
                                depth += 1;
                            }
                            None => return true,
                        }
                    }
                });
                effective_parent_of.insert(key.clone(), fallback);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    // Defensive final pass: ensure even pre-existing/edge links used by
    // proposals are acyclic and bounded.
    for key in domain_proposals.keys() {
        let explicit = explicit_parents
            .get(key)
            .filter(|_| accepted_parents.contains_key(key))
            .cloned();
        if explicit.is_some() {
            continue;
        }
        let effective = effective_parent_of.get(key).cloned().flatten();
        if !parent_chain_valid(key, effective.as_deref(), &effective_parent_of) {
            effective_parent_of.insert(key.clone(), None);
        }
    }
    let depth_of = |key: &str| -> usize {
        let mut depth = 0usize;
        let mut current = key.to_string();
        while let Some(Some(parent)) = effective_parent_of.get(&current) {
            depth += 1;
            current = parent.clone();
            if depth > max_depth {
                break;
            }
        }
        depth
    };
    let mut domain_keys: Vec<(usize, String)> = domain_proposals
        .keys()
        .map(|key| (depth_of(key), key.clone()))
        .collect();
    domain_keys.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let domain_rows: Vec<DomainRow> = domain_keys
        .into_iter()
        .map(|(depth, key)| {
            let parent_id = accepted_parents
                .get(&key)
                .map(|parent_key| domain_id(project_id, parent_key));
            DomainRow {
                domain_id: domain_id(project_id, &key),
                domain_key: key.clone(),
                name: key.clone(),
                parent_id,
                description: domain_proposals
                    .get(&key)
                    .and_then(|proposal| proposal.description.clone()),
                depth,
            }
        })
        .collect();
    let domain_ids: BTreeMap<String, String> = domain_rows
        .iter()
        .map(|row| (row.domain_key.clone(), row.domain_id.clone()))
        .collect();

    let mut fact_rows: Vec<FactRow> = Vec::with_capacity(parsed_facts.len());
    let mut fact_domain_rows: Vec<FactDomainRow> = Vec::new();
    let mut fact_domain_seen: BTreeSet<(String, String)> = BTreeSet::new();
    for fact in &parsed_facts {
        for domain_key in &fact.domains {
            if let Some(domain_id) = domain_ids.get(domain_key) {
                let pair = (fact.fact_id.clone(), domain_id.clone());
                if fact_domain_seen.insert(pair) {
                    fact_domain_rows.push(FactDomainRow {
                        fact_id: fact.fact_id.clone(),
                        domain_id: domain_id.clone(),
                    });
                }
            }
        }
        fact_rows.push(FactRow {
            fact_id: fact.fact_id.clone(),
            project_id: fact.project_id.clone(),
            chat_id: fact.chat_id.clone(),
            event_id: fact.event_id.clone(),
            kind: fact.kind.clone(),
            text: fact.text.clone(),
            summary: fact.summary.clone(),
            confidence: fact.confidence,
            author_id: fact.author_id.clone(),
            source_indices: fact.source_indices.clone(),
            event_ts: fact.event_ts,
        });
    }

    // Build relation rows (auto provenance + explicit model edges), dedup by
    // natural-key-derived relation_id.
    let mut relation_rows: BTreeMap<String, RelationRow> = BTreeMap::new();
    let mut push_relation = |relation: RelationRow| {
        relation_rows
            .entry(relation.relation_id.clone())
            .or_insert(relation);
    };
    for (index, fact) in parsed_facts.iter().enumerate() {
        let metadata = json!({"origin": "extractor"});
        if let Some(author_id) = fact.author_id.as_deref() {
            let id = relation_id(
                project_id,
                "participant",
                author_id,
                "fact",
                &fact.fact_id,
                "authored",
            );
            push_relation(RelationRow {
                relation_id: id,
                project_id: project_id.to_string(),
                source_type: "participant".into(),
                source_id: author_id.to_string(),
                target_type: "fact".into(),
                target_id: fact.fact_id.clone(),
                relation_type: "authored".into(),
                weight: Some(1.0),
                evidence_event_id: fact.event_id.clone(),
                metadata: metadata.clone(),
            });
        }
        for index in &fact.source_indices {
            let event = &events[*index];
            let id = relation_id(
                project_id,
                "fact",
                &fact.fact_id,
                "message",
                &event.event_id,
                "derived_from",
            );
            push_relation(RelationRow {
                relation_id: id,
                project_id: project_id.to_string(),
                source_type: "fact".into(),
                source_id: fact.fact_id.clone(),
                target_type: "message".into(),
                target_id: event.event_id.clone(),
                relation_type: "derived_from".into(),
                weight: Some(1.0),
                evidence_event_id: event.event_id.clone(),
                metadata: metadata.clone(),
            });
        }
        let _ = index;
    }
    for relation in &parsed_relations {
        let source_fact = &parsed_facts[relation.source_fact];
        let evidence_event = &events[relation.evidence_indices[0]];
        let metadata = json!({
            "origin": "model",
            "evidence_indices": relation.evidence_indices,
        });
        let (target_type, target_id, relation_type): (&str, String, String) =
            match relation.relation_type.as_str() {
                "mentions" => {
                    let domain_key = relation.target_domain.as_deref().unwrap_or_default();
                    let domain_id = domain_ids
                        .get(domain_key)
                        .cloned()
                        .ok_or_else(|| schema_err("mentions target domain was not resolved"))?;
                    ("domain", domain_id, "mentions".to_string())
                }
                other => {
                    let target_fact = &parsed_facts[relation.target_fact.ok_or_else(|| {
                        schema_err(format!("{other} relation requires target_fact"))
                    })?];
                    ("fact", target_fact.fact_id.clone(), other.to_string())
                }
            };
        let id = relation_id(
            project_id,
            "fact",
            &source_fact.fact_id,
            target_type,
            &target_id,
            &relation_type,
        );
        push_relation(RelationRow {
            relation_id: id,
            project_id: project_id.to_string(),
            source_type: "fact".into(),
            source_id: source_fact.fact_id.clone(),
            target_type: target_type.to_string(),
            target_id,
            relation_type,
            weight: Some(1.0),
            evidence_event_id: evidence_event.event_id.clone(),
            metadata,
        });
    }

    Ok(KnowledgePlan {
        domains: domain_rows,
        facts: fact_rows,
        fact_domains: fact_domain_rows,
        relations: relation_rows.into_values().collect(),
    })
}

/// Whether a plugin table exists on the current backend (read-only check, no
/// error propagation: missing tables are normal before plugin installation).
pub async fn table_exists(pool: &DbPool, table: &str) -> bool {
    let result: Result<i64, sqlx::Error> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
            )
            .bind(table)
            .fetch_one(sqlite)
            .await
        }
        DbPool::Postgres(pg) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1",
            )
            .bind(table)
            .fetch_one(pg)
            .await
        }
        DbPool::MySql(mysql) => {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
            )
            .bind(table)
            .fetch_one(mysql)
            .await
        }
    };
    matches!(result, Ok(count) if count > 0)
}

/// Plugin installed AND enabled (in `core_plugins`) AND all four plugin tables
/// exist. Partial installs (for example a dropped `relations`/`domains` table
/// after a non-transactional backend failure) are treated as inactive: stats
/// return zero contributions and `project_brief` skips the fact section
/// instead of issuing SQL against a missing table. Disabled plugins keep their
/// tables but are also treated as inactive, consistent with hooks being
/// unsubscribed.
pub async fn knowledge_plugin_active(pool: &DbPool) -> bool {
    for table in [
        TABLE_FACTS,
        TABLE_DOMAINS,
        TABLE_FACT_DOMAINS,
        TABLE_RELATIONS,
    ] {
        if !table_exists(pool, table).await {
            return false;
        }
    }
    let dialect = pool.dialect();
    let sql = format!(
        "SELECT COUNT(*) FROM core_plugins WHERE name = {} AND enabled = TRUE",
        dialect.placeholder(1)
    );
    let result: Result<i64, sqlx::Error> = match pool {
        DbPool::Sqlite(sqlite) => {
            sqlx::query_scalar(&sql)
                .bind(PLUGIN_NAME)
                .fetch_one(sqlite)
                .await
        }
        DbPool::Postgres(pg) => {
            sqlx::query_scalar(&sql)
                .bind(PLUGIN_NAME)
                .fetch_one(pg)
                .await
        }
        DbPool::MySql(mysql) => {
            sqlx::query_scalar(&sql)
                .bind(PLUGIN_NAME)
                .fetch_one(mysql)
                .await
        }
    };
    matches!(result, Ok(count) if count > 0)
}
