//! GraphStore over portable SQL `relations` (task 24, spec §6.1/§13.1/§21.1).
//!
//! SQL is the single source of truth for graph edges. `upsert_edge` is
//! idempotent by the natural key `(project_id, source_type, source_id,
//! target_type, target_id, relation_type)` and overwrites weight/evidence/
//! metadata; `traverse` performs a bounded deterministic BFS with
//! `in`/`out`/`both` directions, relation/node-type filters, cycle protection
//! and depth/width/node/edge limits from the query clamped to `GraphConfig`.
//!
//! The Ladybug/Kùzu-class embedded graph spike (2026-12-18) concluded that
//! SQL relations are sufficient for v1; no external graph backend dependency
//! is linked. A non-`sql` backend returns [`GraphError::UnsupportedBackend`]
//! if constructed programmatically (config validation rejects it earlier).

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::config::{AppConfig, GraphConfig};
use crate::db::{DbError, DbPool, Dialect};

const RELATION_COLUMNS: &str = "relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, weight, evidence_event_id, metadata, created_at, updated_at";

/// Typed graph errors. SQL values are always bound through placeholders.
#[derive(Debug, thiserror::Error)]
pub enum GraphError {
    #[error("invalid graph edge: {0}")]
    InvalidEdge(String),
    #[error("invalid graph query: {0}")]
    InvalidQuery(String),
    #[error("unsupported graph backend: {0}")]
    UnsupportedBackend(String),
    #[error("graph module is disabled: {0}")]
    Disabled(String),
    #[error("graph database error: {0}")]
    Db(#[from] DbError),
    #[error("graph database error: {0}")]
    Sqlx(#[from] sqlx::Error),
}

impl GraphError {
    fn invalid_edge(message: impl Into<String>) -> Self {
        Self::InvalidEdge(message.into())
    }
    fn invalid_query(message: impl Into<String>) -> Self {
        Self::InvalidQuery(message.into())
    }
}

/// One polymorphic graph edge (spec §13.1 `relations`).
#[derive(Debug, Clone, PartialEq)]
pub struct Edge {
    /// Optional custom primary key. When `None`, a deterministic `rel_<hash>`
    /// id is derived from the natural key so repeated upserts are idempotent.
    pub relation_id: Option<String>,
    pub project_id: String,
    pub source_type: String,
    pub source_id: String,
    pub target_type: String,
    pub target_id: String,
    pub relation_type: String,
    pub weight: Option<f64>,
    pub evidence_event_id: Option<String>,
    pub metadata: Option<Value>,
    pub created_at: Option<String>,
}

impl Edge {
    pub fn new(
        project_id: impl Into<String>,
        source_type: impl Into<String>,
        source_id: impl Into<String>,
        target_type: impl Into<String>,
        target_id: impl Into<String>,
        relation_type: impl Into<String>,
    ) -> Self {
        Self {
            relation_id: None,
            project_id: project_id.into(),
            source_type: source_type.into(),
            source_id: source_id.into(),
            target_type: target_type.into(),
            target_id: target_id.into(),
            relation_type: relation_type.into(),
            weight: None,
            evidence_event_id: None,
            metadata: None,
            created_at: None,
        }
    }

    pub fn with_relation_id(mut self, relation_id: impl Into<String>) -> Self {
        self.relation_id = Some(relation_id.into());
        self
    }

    pub fn with_weight(mut self, weight: f64) -> Self {
        self.weight = Some(weight);
        self
    }

    pub fn with_evidence_event_id(mut self, event_id: impl Into<String>) -> Self {
        self.evidence_event_id = Some(event_id.into());
        self
    }

    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn with_created_at(mut self, created_at: impl Into<String>) -> Self {
        self.created_at = Some(created_at.into());
        self
    }

    pub fn natural_key(&self) -> String {
        format!(
            "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
            self.project_id,
            self.source_type,
            self.source_id,
            self.target_type,
            self.target_id,
            self.relation_type
        )
    }

    fn validate(&self) -> Result<(), GraphError> {
        let required = [
            ("project_id", self.project_id.as_str(), 191usize),
            ("source_type", self.source_type.as_str(), 32),
            ("source_id", self.source_id.as_str(), 191),
            ("target_type", self.target_type.as_str(), 32),
            ("target_id", self.target_id.as_str(), 191),
            ("relation_type", self.relation_type.as_str(), 64),
        ];
        for (name, value, max_len) in required {
            if value.trim().is_empty() {
                return Err(GraphError::invalid_edge(format!(
                    "{name} must not be empty"
                )));
            }
            if value.chars().count() > max_len {
                return Err(GraphError::invalid_edge(format!(
                    "{name} exceeds {max_len} characters"
                )));
            }
        }
        if let Some(relation_id) = &self.relation_id {
            if relation_id.trim().is_empty() {
                return Err(GraphError::invalid_edge(
                    "relation_id must not be empty".to_string(),
                ));
            }
            if relation_id.chars().count() > 255 {
                return Err(GraphError::invalid_edge(
                    "relation_id exceeds 255 characters".to_string(),
                ));
            }
        }
        if let Some(weight) = self.weight
            && !weight.is_finite()
        {
            return Err(GraphError::invalid_edge(
                "weight must be a finite number".to_string(),
            ));
        }
        if let Some(event_id) = &self.evidence_event_id {
            if event_id.trim().is_empty() {
                return Err(GraphError::invalid_edge(
                    "evidence_event_id must not be empty when provided".to_string(),
                ));
            }
            if event_id.chars().count() > 255 {
                return Err(GraphError::invalid_edge(
                    "evidence_event_id exceeds 255 characters".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn resolved_relation_id(&self) -> String {
        if let Some(id) = &self.relation_id {
            return id.clone();
        }
        let mut hasher = Sha256::new();
        hasher.update(self.natural_key().as_bytes());
        let digest = hex::encode(hasher.finalize());
        format!("rel_{}", &digest[..32])
    }
}

/// A polymorphic graph node endpoint (`type` + `id`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct GraphNode {
    pub node_type: String,
    pub node_id: String,
}

impl GraphNode {
    pub fn new(node_type: impl Into<String>, node_id: impl Into<String>) -> Self {
        Self {
            node_type: node_type.into(),
            node_id: node_id.into(),
        }
    }
}

/// Stored edge returned by traversal.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EdgeRecord {
    pub relation_id: String,
    pub project_id: String,
    pub source_type: String,
    pub source_id: String,
    pub target_type: String,
    pub target_id: String,
    pub relation_type: String,
    pub weight: f64,
    pub evidence_event_id: Option<String>,
    pub metadata: Option<Value>,
    pub created_at: String,
    pub updated_at: String,
}

impl EdgeRecord {
    fn target_node(&self) -> GraphNode {
        GraphNode::new(self.target_type.clone(), self.target_id.clone())
    }
    fn source_node(&self) -> GraphNode {
        GraphNode::new(self.source_type.clone(), self.source_id.clone())
    }
}

/// One path from the start node to a discovered node (BFS shortest path).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GraphPath {
    pub nodes: Vec<GraphNode>,
    pub edges: Vec<EdgeRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraverseDirection {
    Out,
    In,
    Both,
}

impl TraverseDirection {
    pub fn parse(raw: &str) -> Result<Self, GraphError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "out" | "outgoing" => Ok(Self::Out),
            "in" | "incoming" => Ok(Self::In),
            "both" | "any" => Ok(Self::Both),
            other => Err(GraphError::invalid_query(format!(
                "direction \"{other}\" is not one of out|in|both"
            ))),
        }
    }
}

/// Bounded traversal query. Optional limits are clamped to `GraphConfig` so
/// configuration always bounds work even if a caller passes larger values.
#[derive(Debug, Clone)]
pub struct GraphQuery {
    pub project_id: String,
    pub start_type: String,
    pub start_id: String,
    pub direction: TraverseDirection,
    /// Optional relation_type allow-list.
    pub relation_types: Option<Vec<String>>,
    /// Optional neighbor node_type allow-list.
    pub target_types: Option<Vec<String>>,
    pub max_depth: Option<usize>,
    pub max_width: Option<usize>,
    pub max_nodes: Option<usize>,
    pub max_edges: Option<usize>,
}

impl GraphQuery {
    pub fn new(
        project_id: impl Into<String>,
        start_type: impl Into<String>,
        start_id: impl Into<String>,
    ) -> Self {
        Self {
            project_id: project_id.into(),
            start_type: start_type.into(),
            start_id: start_id.into(),
            direction: TraverseDirection::Out,
            relation_types: None,
            target_types: None,
            max_depth: None,
            max_width: None,
            max_nodes: None,
            max_edges: None,
        }
    }

    pub fn with_direction(mut self, direction: TraverseDirection) -> Self {
        self.direction = direction;
        self
    }

    pub fn with_relation_types(mut self, relation_types: Vec<String>) -> Self {
        self.relation_types = Some(relation_types);
        self
    }

    pub fn with_target_types(mut self, target_types: Vec<String>) -> Self {
        self.target_types = Some(target_types);
        self
    }

    pub fn with_max_depth(mut self, max_depth: usize) -> Self {
        self.max_depth = Some(max_depth);
        self
    }

    pub fn with_max_width(mut self, max_width: usize) -> Self {
        self.max_width = Some(max_width);
        self
    }

    pub fn with_max_nodes(mut self, max_nodes: usize) -> Self {
        self.max_nodes = Some(max_nodes);
        self
    }

    pub fn with_max_edges(mut self, max_edges: usize) -> Self {
        self.max_edges = Some(max_edges);
        self
    }
}

/// GraphStore trait (spec §6.1). SQL is the default and only v1 backend.
#[async_trait]
pub trait GraphStore: Send + Sync {
    async fn upsert_edge(&self, edge: Edge) -> Result<(), GraphError>;
    async fn traverse(&self, query: GraphQuery) -> Result<Vec<GraphPath>, GraphError>;
}

/// Portable SQL implementation over the common `relations` table.
#[derive(Debug, Clone)]
pub struct SqlGraphStore {
    pool: DbPool,
    config: GraphConfig,
}

impl SqlGraphStore {
    pub fn new(pool: DbPool) -> Self {
        Self {
            pool,
            config: GraphConfig::default(),
        }
    }

    pub fn with_config(pool: DbPool, config: GraphConfig) -> Self {
        Self { pool, config }
    }

    /// Build the configured backend. Only `sql` is implemented in v1; any
    /// other value is rejected with a clear `UnsupportedBackend` error.
    /// Runtime enablement requires both `modules.graph` and `graph.enabled`
    /// (`GraphConfig::is_enabled`), otherwise `GraphError::Disabled` is returned.
    pub fn from_config(pool: DbPool, config: &AppConfig) -> Result<Self, GraphError> {
        let backend = config.graph.backend.trim();
        if backend != "sql" {
            return Err(GraphError::UnsupportedBackend(format!(
                "graph.backend \"{backend}\" is not implemented in v1 (SQL relations only)"
            )));
        }
        if !config.graph.is_enabled(&config.modules) {
            return Err(GraphError::Disabled(
                "enable modules.graph and graph.enabled to use the graph module".to_string(),
            ));
        }
        Ok(Self::with_config(pool, config.graph.clone()))
    }

    pub fn config(&self) -> &GraphConfig {
        &self.config
    }

    pub fn pool(&self) -> &DbPool {
        &self.pool
    }

    pub async fn get_edge(
        &self,
        project_id: &str,
        source_type: &str,
        source_id: &str,
        target_type: &str,
        target_id: &str,
        relation_type: &str,
    ) -> Result<Option<EdgeRecord>, GraphError> {
        let dialect = self.pool.dialect();
        let sql = format!(
            "SELECT {RELATION_COLUMNS} FROM relations WHERE project_id = {} AND source_type = {} AND source_id = {} AND target_type = {} AND target_id = {} AND relation_type = {}",
            dialect.placeholder(1),
            dialect.placeholder(2),
            dialect.placeholder(3),
            dialect.placeholder(4),
            dialect.placeholder(5),
            dialect.placeholder(6),
        );
        let row: Option<EdgeTuple> = match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query_as(&sql)
                    .bind(project_id)
                    .bind(source_type)
                    .bind(source_id)
                    .bind(target_type)
                    .bind(target_id)
                    .bind(relation_type)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::Postgres(pool) => {
                sqlx::query_as(&sql)
                    .bind(project_id)
                    .bind(source_type)
                    .bind(source_id)
                    .bind(target_type)
                    .bind(target_id)
                    .bind(relation_type)
                    .fetch_optional(pool)
                    .await?
            }
            DbPool::MySql(pool) => {
                sqlx::query_as(&sql)
                    .bind(project_id)
                    .bind(source_type)
                    .bind(source_id)
                    .bind(target_type)
                    .bind(target_id)
                    .bind(relation_type)
                    .fetch_optional(pool)
                    .await?
            }
        };
        Ok(row.map(edge_from_tuple))
    }

    async fn incident_edges(
        &self,
        project_id: &str,
        node: &GraphNode,
        direction: TraverseDirection,
        relation_types: Option<&[String]>,
    ) -> Result<Vec<EdgeRecord>, GraphError> {
        let dialect = self.pool.dialect();
        let mut index = 0usize;
        let mut next_ph = || {
            index += 1;
            dialect.placeholder(index)
        };
        let project_ph = next_ph();
        let mut sql =
            format!("SELECT {RELATION_COLUMNS} FROM relations WHERE project_id = {project_ph}");
        let mut binds: Vec<String> = vec![project_id.to_string()];
        if let Some(types) = relation_types {
            let placeholders = types
                .iter()
                .map(|_| next_ph())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND relation_type IN ({placeholders})"));
            binds.extend(types.iter().cloned());
        }
        match direction {
            TraverseDirection::Out => {
                let type_ph = next_ph();
                let id_ph = next_ph();
                sql.push_str(&format!(
                    " AND source_type = {type_ph} AND source_id = {id_ph}"
                ));
                binds.push(node.node_type.clone());
                binds.push(node.node_id.clone());
            }
            TraverseDirection::In => {
                let type_ph = next_ph();
                let id_ph = next_ph();
                sql.push_str(&format!(
                    " AND target_type = {type_ph} AND target_id = {id_ph}"
                ));
                binds.push(node.node_type.clone());
                binds.push(node.node_id.clone());
            }
            TraverseDirection::Both => {
                let s_type = next_ph();
                let s_id = next_ph();
                let t_type = next_ph();
                let t_id = next_ph();
                sql.push_str(&format!(
                    " AND ((source_type = {s_type} AND source_id = {s_id}) OR (target_type = {t_type} AND target_id = {t_id}))"
                ));
                binds.push(node.node_type.clone());
                binds.push(node.node_id.clone());
                binds.push(node.node_type.clone());
                binds.push(node.node_id.clone());
            }
        }
        sql.push_str(
            " ORDER BY relation_type ASC, source_type ASC, source_id ASC, target_type ASC, target_id ASC, relation_id ASC",
        );
        let rows: Vec<EdgeTuple> = match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut query = sqlx::query_as::<_, EdgeTuple>(&sql);
                for bind in &binds {
                    query = query.bind(bind.as_str());
                }
                query.fetch_all(pool).await?
            }
            DbPool::Postgres(pool) => {
                let mut query = sqlx::query_as::<_, EdgeTuple>(&sql);
                for bind in &binds {
                    query = query.bind(bind.as_str());
                }
                query.fetch_all(pool).await?
            }
            DbPool::MySql(pool) => {
                let mut query = sqlx::query_as::<_, EdgeTuple>(&sql);
                for bind in &binds {
                    query = query.bind(bind.as_str());
                }
                query.fetch_all(pool).await?
            }
        };
        Ok(rows.into_iter().map(edge_from_tuple).collect())
    }
}

type EdgeTuple = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<f64>,
    Option<String>,
    Option<String>,
    String,
    String,
);

fn edge_from_tuple(row: EdgeTuple) -> EdgeRecord {
    let metadata = row
        .9
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
    EdgeRecord {
        relation_id: row.0,
        project_id: row.1,
        source_type: row.2,
        source_id: row.3,
        target_type: row.4,
        target_id: row.5,
        relation_type: row.6,
        weight: row.7.unwrap_or(1.0),
        evidence_event_id: row.8,
        metadata,
        created_at: row.10,
        updated_at: row.11,
    }
}

#[async_trait]
impl GraphStore for SqlGraphStore {
    async fn upsert_edge(&self, edge: Edge) -> Result<(), GraphError> {
        edge.validate()?;
        let dialect: Dialect = self.pool.dialect();
        let now = chrono::Utc::now().to_rfc3339();
        let relation_id = edge.resolved_relation_id();
        let weight = edge.weight.unwrap_or(1.0);
        let metadata = edge.metadata.as_ref().map(serde_json::to_string);
        let metadata = match metadata {
            Some(Ok(raw)) => Some(raw),
            Some(Err(error)) => {
                return Err(GraphError::invalid_edge(format!(
                    "metadata is not serializable as JSON: {error}"
                )));
            }
            None => None,
        };
        let created_at = edge.created_at.clone().unwrap_or_else(|| now.clone());
        let (_, conflict) = dialect.upsert_clause(
            &[
                "project_id",
                "source_type",
                "source_id",
                "target_type",
                "target_id",
                "relation_type",
            ],
            &["weight", "evidence_event_id", "metadata", "updated_at"],
            false,
        )?;
        let sql = format!(
            "INSERT INTO relations (relation_id, project_id, source_type, source_id, target_type, target_id, relation_type, weight, evidence_event_id, metadata, created_at, updated_at) VALUES ({}) {conflict}",
            (1..=12)
                .map(|index| dialect.placeholder(index))
                .collect::<Vec<_>>()
                .join(", ")
        );
        // Dispatch per backend because sqlx pools are different types.
        match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query(&sql)
                    .bind(&relation_id)
                    .bind(&edge.project_id)
                    .bind(&edge.source_type)
                    .bind(&edge.source_id)
                    .bind(&edge.target_type)
                    .bind(&edge.target_id)
                    .bind(&edge.relation_type)
                    .bind(weight)
                    .bind(edge.evidence_event_id.as_deref())
                    .bind(metadata.as_deref())
                    .bind(&created_at)
                    .bind(&now)
                    .execute(pool)
                    .await?;
            }
            DbPool::Postgres(pool) => {
                sqlx::query(&sql)
                    .bind(&relation_id)
                    .bind(&edge.project_id)
                    .bind(&edge.source_type)
                    .bind(&edge.source_id)
                    .bind(&edge.target_type)
                    .bind(&edge.target_id)
                    .bind(&edge.relation_type)
                    .bind(weight)
                    .bind(edge.evidence_event_id.as_deref())
                    .bind(metadata.as_deref())
                    .bind(&created_at)
                    .bind(&now)
                    .execute(pool)
                    .await?;
            }
            DbPool::MySql(pool) => {
                sqlx::query(&sql)
                    .bind(&relation_id)
                    .bind(&edge.project_id)
                    .bind(&edge.source_type)
                    .bind(&edge.source_id)
                    .bind(&edge.target_type)
                    .bind(&edge.target_id)
                    .bind(&edge.relation_type)
                    .bind(weight)
                    .bind(edge.evidence_event_id.as_deref())
                    .bind(metadata.as_deref())
                    .bind(&created_at)
                    .bind(&now)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    async fn traverse(&self, query: GraphQuery) -> Result<Vec<GraphPath>, GraphError> {
        if query.project_id.trim().is_empty() {
            return Err(GraphError::invalid_query("project_id must not be empty"));
        }
        if query.start_type.trim().is_empty() || query.start_id.trim().is_empty() {
            return Err(GraphError::invalid_query(
                "start_type and start_id must not be empty",
            ));
        }
        let validate_filter =
            |name: &str, filter: &Option<Vec<String>>| -> Result<(), GraphError> {
                if let Some(values) = filter {
                    if values.is_empty() {
                        return Err(GraphError::invalid_query(format!(
                            "{name} filter must not be empty when provided"
                        )));
                    }
                    if values.iter().any(|value| value.trim().is_empty()) {
                        return Err(GraphError::invalid_query(format!(
                            "{name} filter entries must not be empty"
                        )));
                    }
                }
                Ok(())
            };
        validate_filter("relation_types", &query.relation_types)?;
        validate_filter("target_types", &query.target_types)?;
        let requested_limit = |name: &str, value: Option<usize>| -> Result<usize, GraphError> {
            match value {
                Some(0) => Err(GraphError::invalid_query(format!(
                    "{name} must be greater than zero"
                ))),
                Some(value) => Ok(value),
                None => Ok(usize::MAX),
            }
        };
        let max_depth =
            requested_limit("max_depth", query.max_depth)?.min(self.config.max_depth.max(1));
        let max_width =
            requested_limit("max_width", query.max_width)?.min(self.config.max_width.max(1));
        let max_nodes =
            requested_limit("max_nodes", query.max_nodes)?.min(self.config.max_nodes.max(1));
        let max_edges =
            requested_limit("max_edges", query.max_edges)?.min(self.config.max_edges.max(1));

        let start = GraphNode::new(query.start_type.clone(), query.start_id.clone());
        let mut visited: HashSet<(String, String)> =
            HashSet::from([(start.node_type.clone(), start.node_id.clone())]);
        let mut queue: VecDeque<(GraphNode, Vec<GraphNode>, Vec<EdgeRecord>)> = VecDeque::new();
        queue.push_back((start.clone(), vec![start], Vec::new()));
        let mut paths: Vec<GraphPath> = Vec::new();

        while let Some((current, path_nodes, path_edges)) = queue.pop_front() {
            if path_edges.len() >= max_depth
                || paths.len() >= max_edges
                || visited.len() >= max_nodes
            {
                continue;
            }
            let edges = self
                .incident_edges(
                    &query.project_id,
                    &current,
                    query.direction,
                    query.relation_types.as_deref(),
                )
                .await?;
            let mut selected = 0usize;
            for edge in edges {
                if selected >= max_width || paths.len() >= max_edges || visited.len() >= max_nodes {
                    break;
                }
                let neighbor = match query.direction {
                    TraverseDirection::Out => edge.target_node(),
                    TraverseDirection::In => edge.source_node(),
                    TraverseDirection::Both => {
                        if edge.source_type == current.node_type
                            && edge.source_id == current.node_id
                        {
                            if edge.target_type == current.node_type
                                && edge.target_id == current.node_id
                            {
                                continue; // self-loop
                            }
                            edge.target_node()
                        } else if edge.target_type == current.node_type
                            && edge.target_id == current.node_id
                        {
                            edge.source_node()
                        } else {
                            continue;
                        }
                    }
                };
                if let Some(target_types) = &query.target_types
                    && !target_types
                        .iter()
                        .any(|allowed| allowed == &neighbor.node_type)
                {
                    continue;
                }
                selected += 1;
                let key = (neighbor.node_type.clone(), neighbor.node_id.clone());
                if visited.contains(&key) {
                    continue; // cycle / already discovered
                }
                visited.insert(key.clone());
                let mut next_nodes = path_nodes.clone();
                next_nodes.push(neighbor.clone());
                let mut next_edges = path_edges.clone();
                next_edges.push(edge);
                paths.push(GraphPath {
                    nodes: next_nodes.clone(),
                    edges: next_edges.clone(),
                });
                queue.push_back((neighbor, next_nodes, next_edges));
            }
        }
        Ok(paths)
    }
}

/// Configured graph store handle: `sql` is the default/only backend in v1.
pub fn store_from_config(
    pool: DbPool,
    config: &AppConfig,
) -> Result<Arc<dyn GraphStore>, GraphError> {
    Ok(Arc::new(SqlGraphStore::from_config(pool, config)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_validation_and_relation_id_are_deterministic() {
        let edge = Edge::new("p", "message", "m1", "fact", "f1", "mentions");
        let first = edge.resolved_relation_id();
        let second = edge.clone().resolved_relation_id();
        assert_eq!(first, second);
        assert!(first.starts_with("rel_"));
        assert!(edge.validate().is_ok());

        let empty = Edge::new("", "message", "m1", "fact", "f1", "mentions");
        assert!(matches!(empty.validate(), Err(GraphError::InvalidEdge(_))));
        let bad_weight = edge.clone().with_weight(f64::NAN);
        assert!(matches!(
            bad_weight.validate(),
            Err(GraphError::InvalidEdge(_))
        ));
        assert!(TraverseDirection::parse("both").is_ok());
        assert!(matches!(
            TraverseDirection::parse("sideways"),
            Err(GraphError::InvalidQuery(_))
        ));
    }

    #[tokio::test]
    async fn from_config_requires_enabled_flag_and_sql_backend() {
        let pool = DbPool::Sqlite(
            sqlx::SqlitePool::connect_lazy("sqlite::memory:").expect("lazy sqlite pool"),
        );
        let mut config = AppConfig::default();
        config.graph.backend = "sql".into();
        // Default modules.graph=false -> disabled.
        assert!(matches!(
            SqlGraphStore::from_config(pool.clone(), &config),
            Err(GraphError::Disabled(_))
        ));
        // graph.enabled=false disables even with modules.graph=true.
        config.modules.graph = true;
        config.graph.enabled = false;
        assert!(matches!(
            SqlGraphStore::from_config(pool.clone(), &config),
            Err(GraphError::Disabled(_))
        ));
        config.graph.enabled = true;
        assert!(SqlGraphStore::from_config(pool.clone(), &config).is_ok());
        config.graph.backend = "ladybug".into();
        assert!(matches!(
            SqlGraphStore::from_config(pool.clone(), &config),
            Err(GraphError::UnsupportedBackend(_))
        ));
        assert!(matches!(
            store_from_config(pool, &AppConfig::default()),
            Err(GraphError::Disabled(_))
        ));
    }
}
