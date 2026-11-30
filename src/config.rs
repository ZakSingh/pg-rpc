use std::collections::{BTreeMap, HashMap};

/// What to generate, as set through [`crate::PgrpcBuilder`].
#[derive(Debug, Clone, Default)]
pub struct Config {
    pub types: HashMap<String, String>,
    pub exceptions: BTreeMap<String, String>,
    pub task_queue: Option<TaskQueueConfig>,
    pub errors: Option<ErrorsConfig>,
    pub disable_deserialize: Vec<String>,
    pub strict_domains: Vec<String>,
    /// Composite types and views (as "schema.name") that also derive `bon::Builder`
    pub builders: Vec<String>,
    pub queries: Option<QueriesConfig>,
    /// Query files whose generated functions go to another crate.
    pub query_targets: Vec<QueryTarget>,
    /// Query files (paths or globs) whose generated functions take their
    /// parameters by name, as the fields of a struct:
    /// `f(client, FParams { account_id: 1 })`.
    pub named_params: Vec<String>,
    /// Wrap generated functions in tracing spans
    pub tracing: bool,
}

/// A set of query files generated into a directory of their own, typically
/// inside the crate that calls them, instead of into the main output.
///
/// The crate holding the main output is upstream of everything that touches
/// the database, so a query generated there recompiles all of it when edited.
/// A query generated into the crate that uses it recompiles that crate only.
/// The functions still use the types of the main output, through `types`.
#[derive(Debug, Clone)]
pub struct QueryTarget {
    /// Glob patterns for this target's SQL query files
    pub paths: Vec<String>,
    /// Directory for the generated `mod.rs`, `queries.rs` and `queries/`
    pub output_path: String,
    /// Rust path, as written in the target's crate, of the module holding the
    /// main output: `db` or `db::generated`
    pub types: String,
}

/// Task payload types live in `schema`; tasks are rows of
/// `table_schema.table_name`.
#[derive(Debug, Clone)]
pub struct TaskQueueConfig {
    pub schema: String,
    pub task_name_column: String,
    pub payload_column: String,
    pub table_schema: String,
    pub table_name: String,
}

impl TaskQueueConfig {
    /// The defaults: an `mq.task` table with `task_name` and `payload` columns.
    pub fn new(schema: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            task_name_column: "task_name".to_string(),
            payload_column: "payload".to_string(),
            table_schema: "mq".to_string(),
            table_name: "task".to_string(),
        }
    }

    /// `table_schema.table_name`
    pub fn full_table_name(&self) -> String {
        format!("{}.{}", self.table_schema, self.table_name)
    }
}

/// Typed error payloads are the composite types of `schema`, raised through
/// `raise_function`.
#[derive(Debug, Clone)]
pub struct ErrorsConfig {
    pub schema: String,
    pub raise_function: String,
}

impl ErrorsConfig {
    /// The default raise function is `core.raise_error`.
    pub fn new(schema: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            raise_function: "core.raise_error".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueriesConfig {
    /// Glob patterns for SQL query files
    pub paths: Vec<String>,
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
