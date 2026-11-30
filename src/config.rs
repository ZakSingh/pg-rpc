use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};

#[derive(Deserialize, Debug, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub connection_string: Option<String>,
    pub output_path: Option<String>,
    pub types: HashMap<String, String>,
    pub exceptions: BTreeMap<String, String>,
    pub schemas: Vec<String>,
    pub task_queue: Option<TaskQueueConfig>,
    pub errors: Option<ErrorsConfig>,
    pub infer_view_nullability: bool,
    pub disable_deserialize: Vec<String>,
    pub strict_domains: Vec<String>,
    /// Composite types and views (as "schema.name") that also derive `bon::Builder`
    pub builders: Vec<String>,
    pub queries: Option<QueriesConfig>,
    /// Query files whose generated functions go to another crate.
    pub query_targets: Vec<QueryTarget>,
    /// Query files (paths or globs) whose generated functions take their
    /// parameters by name, through a `bon` builder:
    /// `f().account_id(1).exec(client)`.
    pub query_builders: Vec<String>,
    pub tracing: Option<TracingConfig>,
}

/// A set of query files generated into a directory of their own, typically
/// inside the crate that calls them, instead of into the main output.
///
/// The crate holding the main output is upstream of everything that touches
/// the database, so a query generated there recompiles all of it when edited.
/// A query generated into the crate that uses it recompiles that crate only.
/// The functions still use the types of the main output, through `types`.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct QueryTarget {
    /// Glob patterns for this target's SQL query files
    pub paths: Vec<String>,
    /// Directory for the generated `mod.rs`, `queries.rs` and `queries/`
    pub output_path: String,
    /// Rust path, as written in the target's crate, of the module holding the
    /// main output: `db` or `db::generated`
    pub types: String,
}

#[derive(Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct TracingConfig {
    /// Enable tracing spans around generated functions
    pub enabled: bool,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct TaskQueueConfig {
    pub schema: String,
    pub task_name_column: String,
    pub payload_column: String,
    pub table_schema: Option<String>,
    pub table_name: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ErrorsConfig {
    pub schema: String,
    pub raise_function: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct QueriesConfig {
    /// Glob patterns for SQL query files
    pub paths: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connection_string: None,
            output_path: None,
            types: HashMap::new(),
            exceptions: BTreeMap::new(),
            schemas: Vec::new(),
            task_queue: None,
            errors: None,
            infer_view_nullability: true,
            disable_deserialize: Vec::new(),
            strict_domains: Vec::new(),
            builders: Vec::new(),
            queries: None,
            query_targets: Vec::new(),
            query_builders: Vec::new(),
            tracing: None,
        }
    }
}

impl Config {
    /// Check if a type should have Deserialize disabled
    pub fn should_disable_deserialize(&self, schema: &str, type_name: &str) -> bool {
        let full_name = format!("{}.{}", schema, type_name);
        self.disable_deserialize.contains(&full_name)
    }

    /// Check if a domain should be generated in strict (validated) mode
    pub fn is_strict_domain(&self, schema: &str, type_name: &str) -> bool {
        let full_name = format!("{}.{}", schema, type_name);
        self.strict_domains.contains(&full_name)
    }
}

impl Config {
    /// Check if a composite type or view should also derive `bon::Builder`
    pub fn derives_builder(&self, schema: &str, type_name: &str) -> bool {
        let full_name = format!("{}.{}", schema, type_name);
        self.builders.contains(&full_name)
    }
}

impl TaskQueueConfig {
    /// Get the table schema, using default if not specified
    pub fn get_table_schema(&self) -> &str {
        self.table_schema.as_deref().unwrap_or("mq")
    }

    /// Get the table name, using default if not specified
    pub fn get_table_name(&self) -> &str {
        self.table_name.as_deref().unwrap_or("task")
    }

    /// Get the full table name (schema.table)
    pub fn get_full_table_name(&self) -> String {
        format!("{}.{}", self.get_table_schema(), self.get_table_name())
    }
}

impl Default for TaskQueueConfig {
    fn default() -> Self {
        Self {
            schema: "tasks".to_string(),
            task_name_column: "task_name".to_string(),
            payload_column: "payload".to_string(),
            table_schema: Some("mq".to_string()),
            table_name: Some("task".to_string()),
        }
    }
}

impl ErrorsConfig {
    /// Get the raise error function name, defaulting to core.raise_error
    pub fn get_raise_function(&self) -> &str {
        self.raise_function.as_deref().unwrap_or("core.raise_error")
    }
}

impl Default for ErrorsConfig {
    fn default() -> Self {
        Self {
            schema: "errors".to_string(),
            raise_function: Some("core.raise_error".to_string()),
        }
    }
}
