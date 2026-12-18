//! Declarative read-only plugin MCP tools (task 16, spec §10.1/§15).
//!
//! A plugin manifest declares `mcp_tools: [{name, handler}]`; each handler is
//! an `mcp/<tool>.yaml` document with an SQL template, parameter specs and a
//! JSON Schema for the response. Execution goes exclusively through the task-10
//! [`TemplateQuery`] engine: named `:name` placeholders bound as parameters,
//! exactly one SELECT/WITH, manifest table whitelist, and a mandatory bounded
//! `:limit` applied as the outer `LIMIT` placeholder. No value interpolation
//! or custom SQL syntax is supported here.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path};
use std::sync::{Arc, RwLock};

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::db::{DbPool, Dialect};
use crate::plugin_api::{ApiError, QueryScope, TemplateQuery};
use crate::plugins::{ManifestMcpTool, PluginError};

/// Maximum allowed `limit.max` for a declarative plugin tool.
pub const MAX_PLUGIN_TOOL_LIMIT: i64 = 1000;
/// Default page size when a tool omits `limit.default`.
pub const DEFAULT_PLUGIN_TOOL_LIMIT: i64 = 20;

/// Core MCP tool names that a declarative plugin tool must not shadow.
const CORE_TOOL_NAMES: &[&str] = &[
    "list_projects",
    "list_sources",
    "list_chats",
    "get_messages",
    "search_messages",
    "get_context",
    "get_thread",
    "get_project_stats",
    "get_coverage",
    "semantic_search",
    "list_participants",
    "get_chat_info",
    "session_whoami",
    "session_brief",
    "session_recall",
    "session_timeline",
    "session_expand",
    "session_note",
    "session_checkpoint",
    "session_resume",
    "session_status",
    "project_recall",
    "project_brief",
];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTool {
    name: String,
    description: String,
    sql: String,
    params: BTreeMap<String, RawParam>,
    response: serde_yaml::Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawParam {
    #[serde(rename = "type")]
    ty: String,
    #[serde(default)]
    required: bool,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    default: Option<serde_yaml::Value>,
    #[serde(default)]
    min: Option<i64>,
    #[serde(default)]
    max: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParamType {
    String,
    Integer,
    Boolean,
}

impl ParamType {
    fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "string" | "text" => Some(Self::String),
            "integer" | "int" => Some(Self::Integer),
            "boolean" | "bool" => Some(Self::Boolean),
            _ => None,
        }
    }

    fn json_name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::Boolean => "boolean",
        }
    }
}

#[derive(Debug, Clone)]
struct ParamSpec {
    ty: ParamType,
    required: bool,
    description: Option<String>,
    default: Option<Value>,
    min: Option<i64>,
    max: Option<i64>,
}

/// A compiled declarative plugin MCP tool. Created only by
/// [`load_plugin_tools`] after YAML/SQL/schema validation.
pub struct CompiledPluginTool {
    plugin: String,
    name: String,
    description: String,
    sql: String,
    params: BTreeMap<String, ParamSpec>,
    tables: Vec<String>,
    response_schema: Value,
    response_validator: Arc<jsonschema::Validator>,
}

impl std::fmt::Debug for CompiledPluginTool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledPluginTool")
            .field("plugin", &self.plugin)
            .field("name", &self.name)
            .field("params", &self.params.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl CompiledPluginTool {
    pub fn plugin(&self) -> &str {
        &self.plugin
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn description(&self) -> &str {
        &self.description
    }

    pub fn response_schema(&self) -> &Value {
        &self.response_schema
    }

    /// Build the JSON Schema object advertised in MCP `tools/list`.
    pub fn input_schema(&self) -> Value {
        let mut properties = Map::new();
        let mut required = Vec::new();
        for (name, spec) in &self.params {
            let mut property = Map::new();
            property.insert("type".into(), json!(spec.ty.json_name()));
            if let Some(description) = &spec.description {
                property.insert("description".into(), json!(description));
            }
            if let Some(default) = &spec.default {
                property.insert("default".into(), default.clone());
            }
            if let Some(min) = spec.min {
                property.insert("minimum".into(), json!(min));
            }
            if let Some(max) = spec.max {
                property.insert("maximum".into(), json!(max));
            }
            if name == "limit" {
                property.entry("minimum".to_string()).or_insert(json!(1));
            }
            if spec.required && spec.default.is_none() {
                required.push(name.clone());
            }
            properties.insert(name.clone(), Value::Object(property));
        }
        required.sort();
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false,
        })
    }

    /// Execute the declarative tool with validated parameters.
    pub async fn execute(&self, pool: &DbPool, args: &Value) -> Result<Value, ApiError> {
        let bound = self.bind_params(args)?;
        let scope = QueryScope::for_plugin(self.plugin.clone()).with_tables(self.tables.clone());
        let prepared =
            TemplateQuery::prepare(&self.sql, &Value::Object(bound), pool.dialect(), &scope)?;
        let rows = prepared.execute(pool).await?;
        let value = Value::Array(rows.into_iter().map(Value::Object).collect());
        self.response_validator
            .validate(&value)
            .map_err(|error| ApiError::ResponseSchema(error.to_string()))?;
        Ok(value)
    }

    fn bind_params(&self, args: &Value) -> Result<Map<String, Value>, ApiError> {
        let args_map = match args {
            Value::Object(map) => map,
            Value::Null => {
                return self.bind_params(&Value::Object(Map::new()));
            }
            _ => {
                return Err(ApiError::InvalidParams(
                    "tool arguments must be a JSON object".into(),
                ));
            }
        };
        for key in args_map.keys() {
            if !self.params.contains_key(key) {
                return Err(ApiError::InvalidParams(format!(
                    "unknown parameter '{key}' for tool '{}'",
                    self.name
                )));
            }
        }
        let mut bound = Map::new();
        for (name, spec) in &self.params {
            let provided = args_map.get(name).filter(|value| !value.is_null());
            let value = match provided {
                Some(value) => self.validate_value(name, spec, value.clone())?,
                None => match &spec.default {
                    Some(default) => default.clone(),
                    None if spec.required => {
                        return Err(ApiError::InvalidParams(format!(
                            "missing required parameter '{name}' for tool '{}'",
                            self.name
                        )));
                    }
                    None => Value::Null,
                },
            };
            bound.insert(name.clone(), value);
        }
        // `limit` is mandatory by construction, validated above and always
        // bound as an integer (requested explicit values are checked against
        // `min` and clamped to `max`; missing values use the validated default
        // or fail for a `required` limit).
        if bound.get("limit").and_then(Value::as_i64).is_none() {
            return Err(ApiError::InvalidParams(
                "tool 'limit' must be an integer".into(),
            ));
        }
        Ok(bound)
    }

    fn validate_value(
        &self,
        name: &str,
        spec: &ParamSpec,
        value: Value,
    ) -> Result<Value, ApiError> {
        match spec.ty {
            ParamType::String => match value {
                Value::String(_) => Ok(value),
                other => Err(ApiError::InvalidParams(format!(
                    "parameter '{name}' must be a string, got {}",
                    json_type_name(&other)
                ))),
            },
            ParamType::Boolean => match value {
                Value::Bool(_) => Ok(value),
                other => Err(ApiError::InvalidParams(format!(
                    "parameter '{name}' must be a boolean, got {}",
                    json_type_name(&other)
                ))),
            },
            ParamType::Integer => {
                let number = value.as_i64().ok_or_else(|| {
                    ApiError::InvalidParams(format!(
                        "parameter '{name}' must be an integer, got {}",
                        json_type_name(&value)
                    ))
                })?;
                if name == "limit" {
                    let min = spec.min.unwrap_or(1);
                    if number < min {
                        return Err(ApiError::InvalidParams(format!(
                            "parameter 'limit' must be >= {min}"
                        )));
                    }
                    let max = spec.max.unwrap_or(MAX_PLUGIN_TOOL_LIMIT);
                    // Above max is a safe ceiling (clamped), below min is an
                    // invalid explicit request.
                    return Ok(json!(number.min(max)));
                }
                if let Some(min) = spec.min
                    && number < min
                {
                    return Err(ApiError::InvalidParams(format!(
                        "parameter '{name}' must be >= {min}"
                    )));
                }
                if let Some(max) = spec.max
                    && number > max
                {
                    return Err(ApiError::InvalidParams(format!(
                        "parameter '{name}' must be <= {max}"
                    )));
                }
                Ok(Value::Number(number.into()))
            }
        }
    }
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Load and validate all MCP tool handler documents declared by a manifest.
/// Called from plugin validation (before DDL) and at registration time.
pub fn load_plugin_tools(
    plugin: &str,
    manifest_tables: &[String],
    manifest_tools: &[ManifestMcpTool],
    plugin_root: &Path,
) -> Result<BTreeMap<String, Arc<CompiledPluginTool>>, ApiError> {
    let mut compiled = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for manifest_tool in manifest_tools {
        if CORE_TOOL_NAMES.contains(&manifest_tool.name.as_str()) {
            return Err(ApiError::DuplicateTool {
                plugin: plugin.to_string(),
                tool: manifest_tool.name.clone(),
            });
        }
        if !seen.insert(manifest_tool.name.clone()) {
            return Err(ApiError::InvalidSchema {
                plugin: plugin.to_string(),
                schema: manifest_tool.name.clone(),
                message: format!("duplicate MCP tool declaration '{}'", manifest_tool.name),
            });
        }
        let tool = load_tool(plugin, manifest_tables, manifest_tool, plugin_root)?;
        compiled.insert(manifest_tool.name.clone(), Arc::new(tool));
    }
    Ok(compiled)
}

/// Convenience wrapper used by the plugin loader when it only needs to reject
/// invalid MCP tool declarations before execution.
pub fn validate_plugin_tools(
    plugin: &str,
    manifest_tables: &[String],
    manifest_tools: &[ManifestMcpTool],
    plugin_root: &Path,
) -> Result<(), PluginError> {
    load_plugin_tools(plugin, manifest_tables, manifest_tools, plugin_root)
        .map(|_| ())
        .map_err(|error| plugin_error_from_api(plugin, "<mcp>", error))
}

pub fn plugin_error_from_api(plugin: &str, fallback_schema: &str, error: ApiError) -> PluginError {
    match error {
        ApiError::InvalidSchema {
            plugin,
            schema,
            message,
        } => PluginError::InvalidSchema {
            plugin,
            schema,
            message,
        },
        ApiError::DuplicateTool { plugin, tool } => PluginError::DuplicateMcpTool { plugin, tool },
        other => PluginError::InvalidSchema {
            plugin: plugin.to_string(),
            schema: fallback_schema.to_string(),
            message: other.to_string(),
        },
    }
}

fn safe_handler_path(value: &str) -> bool {
    let path = Path::new(value);
    !path.is_absolute()
        && !value.is_empty()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn load_tool(
    plugin: &str,
    manifest_tables: &[String],
    manifest_tool: &ManifestMcpTool,
    plugin_root: &Path,
) -> Result<CompiledPluginTool, ApiError> {
    let invalid = |message: String| ApiError::InvalidSchema {
        plugin: plugin.to_string(),
        schema: manifest_tool.name.clone(),
        message,
    };
    if !safe_handler_path(&manifest_tool.handler) {
        return Err(invalid(format!(
            "handler path '{}' is not a safe relative path",
            manifest_tool.handler
        )));
    }
    let path = plugin_root.join(&manifest_tool.handler);
    let text = fs::read_to_string(&path).map_err(|error| {
        invalid(format!(
            "failed to read MCP handler '{}': {error}",
            manifest_tool.handler
        ))
    })?;
    let raw: RawTool = serde_yaml::from_str(&text)
        .map_err(|error| invalid(format!("invalid MCP tool YAML: {error}")))?;
    if raw.name != manifest_tool.name {
        return Err(invalid(format!(
            "tool name '{}' does not match manifest declaration '{}'",
            raw.name, manifest_tool.name
        )));
    }
    if raw.description.trim().is_empty() {
        return Err(invalid("description must not be empty".into()));
    }
    if raw.sql.trim().is_empty() {
        return Err(invalid("sql template must not be empty".into()));
    }
    if raw.sql.contains('{') || raw.sql.contains('}') || raw.sql.contains("${") {
        return Err(invalid(
            "SQL value interpolation is not supported; use named :placeholders".into(),
        ));
    }
    let params = compile_params(&raw.params, &invalid)?;
    if !params.contains_key("limit") {
        return Err(invalid(
            "declarative MCP tool must declare a bounded 'limit' integer parameter".into(),
        ));
    }
    let response_schema = serde_json::to_value(&raw.response)
        .map_err(|error| invalid(format!("invalid response JSON Schema: {error}")))?;
    let validator = jsonschema::validator_for(&response_schema)
        .map_err(|error| invalid(format!("invalid response JSON Schema: {error}")))?;

    // Validate the SQL template for every backend dialect at schema load time.
    let dummy = dummy_params(&params);
    let scope = QueryScope::for_plugin(plugin.to_string()).with_tables(manifest_tables.to_vec());
    for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::MySql] {
        let prepared = TemplateQuery::prepare(&raw.sql, &dummy, dialect, &scope)
            .map_err(|error| invalid(format!("invalid SQL template: {error}")))?;
        if !prepared.has_limit() {
            return Err(invalid(
                "SQL template must end with a bound 'LIMIT :limit' clause".into(),
            ));
        }
        if prepared.limit_placeholder() != Some("limit") {
            return Err(invalid(
                "SQL template LIMIT must bind the named :limit placeholder directly (LIMIT :limit)"
                    .into(),
            ));
        }
    }

    Ok(CompiledPluginTool {
        plugin: plugin.to_string(),
        name: manifest_tool.name.clone(),
        description: raw.description.trim().to_string(),
        sql: raw.sql,
        params,
        tables: manifest_tables.to_vec(),
        response_schema,
        response_validator: Arc::new(validator),
    })
}

fn compile_params(
    raw: &BTreeMap<String, RawParam>,
    invalid: &impl Fn(String) -> ApiError,
) -> Result<BTreeMap<String, ParamSpec>, ApiError> {
    let mut params = BTreeMap::new();
    for (name, param) in raw {
        if !valid_placeholder_name(name) {
            return Err(invalid(format!(
                "parameter name '{name}' must match [A-Za-z_][A-Za-z0-9_]*"
            )));
        }
        let ty = ParamType::parse(&param.ty).ok_or_else(|| {
            invalid(format!(
                "parameter '{name}' has unknown type '{}'",
                param.ty
            ))
        })?;
        let mut default = match &param.default {
            Some(value) => Some(serde_json::to_value(value).map_err(|error| {
                invalid(format!("parameter '{name}' invalid default: {error}"))
            })?),
            None => None,
        };
        if param.required && default.is_some() {
            return Err(invalid(format!(
                "parameter '{name}' cannot be both required and have a default"
            )));
        }
        if let Some(min) = param.min
            && let Some(max) = param.max
            && min > max
        {
            return Err(invalid(format!(
                "parameter '{name}' has min {min} > max {max}"
            )));
        }
        let mut effective_min = param.min;
        if name == "limit" {
            if ty != ParamType::Integer {
                return Err(invalid("parameter 'limit' must have type integer".into()));
            }
            let max = param
                .max
                .ok_or_else(|| invalid("parameter 'limit' must declare a positive max".into()))?;
            if !(1..=MAX_PLUGIN_TOOL_LIMIT).contains(&max) {
                return Err(invalid(format!(
                    "parameter 'limit' max must be between 1 and {MAX_PLUGIN_TOOL_LIMIT}"
                )));
            }
            let min = param.min.unwrap_or(1);
            if min < 1 || min > max {
                return Err(invalid(format!(
                    "parameter 'limit' min must be between 1 and max ({max})"
                )));
            }
            effective_min = Some(min);
            if default.is_none() && !param.required {
                default = Some(json!(DEFAULT_PLUGIN_TOOL_LIMIT.clamp(min, max)));
            }
        }
        if let Some(default) = &default {
            validate_default(name, ty, effective_min, param.max, default, invalid)?;
        }
        params.insert(
            name.clone(),
            ParamSpec {
                ty,
                required: param.required,
                description: param.description.clone(),
                default,
                min: effective_min,
                max: param.max,
            },
        );
    }
    Ok(params)
}

fn validate_default(
    name: &str,
    ty: ParamType,
    min: Option<i64>,
    max: Option<i64>,
    default: &Value,
    invalid: &impl Fn(String) -> ApiError,
) -> Result<(), ApiError> {
    match ty {
        ParamType::String => {
            if !default.is_string() {
                return Err(invalid(format!(
                    "parameter '{name}' default must be a string"
                )));
            }
        }
        ParamType::Boolean => {
            if !default.is_boolean() {
                return Err(invalid(format!(
                    "parameter '{name}' default must be a boolean"
                )));
            }
        }
        ParamType::Integer => {
            let number = default
                .as_i64()
                .ok_or_else(|| invalid(format!("parameter '{name}' default must be an integer")))?;
            if let Some(min) = min
                && number < min
            {
                return Err(invalid(format!(
                    "parameter '{name}' default {number} is below min {min}"
                )));
            }
            if let Some(max) = max
                && number > max
            {
                return Err(invalid(format!(
                    "parameter '{name}' default {number} is above max {max}"
                )));
            }
            if name == "limit" && number < 1 {
                return Err(invalid("parameter 'limit' default must be >= 1".into()));
            }
        }
    }
    Ok(())
}

fn dummy_params(params: &BTreeMap<String, ParamSpec>) -> Value {
    let mut map = Map::new();
    for (name, spec) in params {
        let value = match spec.ty {
            ParamType::String => spec
                .default
                .clone()
                .unwrap_or_else(|| Value::String("x".into())),
            ParamType::Boolean => spec.default.clone().unwrap_or(Value::Bool(true)),
            ParamType::Integer => {
                if name == "limit" {
                    let min = spec.min.unwrap_or(1);
                    let max = spec.max.unwrap_or(MAX_PLUGIN_TOOL_LIMIT);
                    let default = match &spec.default {
                        Some(Value::Number(number)) => number.as_i64().unwrap_or(min),
                        _ => DEFAULT_PLUGIN_TOOL_LIMIT,
                    };
                    json!(default.clamp(min, max))
                } else {
                    spec.default
                        .clone()
                        .or_else(|| spec.min.map(|min| json!(min)))
                        .unwrap_or_else(|| json!(0))
                }
            }
        };
        map.insert(name.clone(), value);
    }
    Value::Object(map)
}

fn valid_placeholder_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && !value.as_bytes()[0].is_ascii_digit()
}

#[derive(Clone)]
struct PluginToolEntry {
    manifest_tools: Vec<ManifestMcpTool>,
    tools: BTreeMap<String, Arc<CompiledPluginTool>>,
}

/// Thread-safe registry of active declarative plugin MCP tools shared between
/// the plugin loader (install/enable/disable/uninstall) and the MCP server.
#[derive(Clone, Default)]
pub struct PluginToolRegistry {
    inner: Arc<RwLock<BTreeMap<String, PluginToolEntry>>>,
}

impl PluginToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn check_conflicts(
        entries: &BTreeMap<String, PluginToolEntry>,
        plugin: &str,
        tools: &BTreeMap<String, Arc<CompiledPluginTool>>,
    ) -> Result<(), ApiError> {
        for name in tools.keys() {
            if CORE_TOOL_NAMES.contains(&name.as_str()) {
                return Err(ApiError::DuplicateTool {
                    plugin: plugin.to_string(),
                    tool: name.clone(),
                });
            }
        }
        for (other_plugin, entry) in entries.iter() {
            if other_plugin == plugin {
                continue;
            }
            for name in tools.keys() {
                if entry.tools.contains_key(name) {
                    return Err(ApiError::DuplicateTool {
                        plugin: plugin.to_string(),
                        tool: name.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Read-only preflight check used by the plugin lifecycle before any DB
    /// DDL or hooks/registry mutation. A plugin's own previous entry is not a
    /// conflict, so upgrade can replace its tool set.
    pub fn preflight_plugin(
        &self,
        plugin: &str,
        tools: &BTreeMap<String, Arc<CompiledPluginTool>>,
    ) -> Result<(), ApiError> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::check_conflicts(&guard, plugin, tools)
    }

    /// Replace the tool set registered for one plugin. Rejects a tool name
    /// already owned by another plugin or one of the core tools. On error the
    /// previous entry is left untouched.
    pub fn register_plugin(
        &self,
        plugin: &str,
        manifest_tools: Vec<ManifestMcpTool>,
        tools: BTreeMap<String, Arc<CompiledPluginTool>>,
    ) -> Result<(), ApiError> {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::check_conflicts(&guard, plugin, &tools)?;
        guard.insert(
            plugin.to_string(),
            PluginToolEntry {
                manifest_tools,
                tools,
            },
        );
        Ok(())
    }

    pub fn remove_plugin(&self, plugin: &str) {
        self.inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(plugin);
    }

    pub fn manifest_tools(&self) -> BTreeMap<String, Vec<ManifestMcpTool>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(plugin, entry)| (plugin.clone(), entry.manifest_tools.clone()))
            .collect()
    }

    pub fn tools(&self) -> Vec<Arc<CompiledPluginTool>> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut tools: Vec<_> = guard
            .values()
            .flat_map(|entry| entry.tools.values().cloned())
            .collect();
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        tools
    }

    pub fn find(&self, name: &str) -> Option<Arc<CompiledPluginTool>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .find_map(|entry| entry.tools.get(name).cloned())
    }

    pub fn contains(&self, name: &str) -> bool {
        self.find(name).is_some()
    }

    pub async fn execute(
        &self,
        name: &str,
        pool: &DbPool,
        args: &Value,
    ) -> Result<Value, ApiError> {
        let tool = self
            .find(name)
            .ok_or_else(|| ApiError::InvalidParams(format!("unknown plugin tool '{name}'")))?;
        tool.execute(pool, args).await
    }
}
