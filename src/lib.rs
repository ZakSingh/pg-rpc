use crate::codegen::{codegen_split, datetime_serde_reexport, Module};
use crate::config::Config;
use crate::db::Db;
use crate::fn_index::FunctionIndex;
use crate::rel_index::RelIndex;
use crate::task_index::{generate_task_enum, TaskIndex};
use crate::ty_index::TypeIndex;
use anyhow::Context;
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

// Re-export public types for use in tests and external code
pub use crate::config::{QueriesConfig, QueryTarget};
use crate::config::TaskQueueConfig;

pub mod annotations;
pub mod call_graph;
pub mod cardinality_inference;
mod check_expr;
mod codegen;
mod column_grouping;
mod config;
pub mod constraint_analysis;
mod db;
pub mod composite_index;
pub mod domain_index;
mod error_type_index;
mod exceptions;
mod fn_index;
mod ident;
mod parse_check_facts;
mod parse_domain;
mod where_predicates;
mod pg_constraint;
mod pg_fn;
mod pg_id;
mod pg_rel;
mod pg_type;
pub mod query_index;
pub mod query_introspector;
pub mod read_only;
pub mod rel_index;
mod row_struct;
pub mod sql_parser;
mod sql_state;
pub(crate) mod task_index;
mod trigger_index;
mod tsvector;
pub mod ty_index;
mod unified_error;
pub mod view_nullability;

// Re-export tsvector types for use in generated code
pub use tsvector::{TsQuery, TsVector};

/// Builder for configuring and running pgrpc code generation
#[derive(Default)]
pub struct PgrpcBuilder {
    config: Config,
    connection_string: Option<String>,
    output_path: Option<PathBuf>,
}

impl PgrpcBuilder {
    /// Create a new PgrpcBuilder
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the connection string. Without one, `DATABASE_URL` is used.
    pub fn connection_string(mut self, connection_string: impl Into<String>) -> Self {
        self.connection_string = Some(connection_string.into());
        self
    }

    /// Add a custom type mapping
    pub fn type_mapping(
        mut self,
        pg_type: impl Into<String>,
        rust_type: impl Into<String>,
    ) -> Self {
        self.config.types.insert(pg_type.into(), rust_type.into());
        self
    }

    /// Add a custom exception mapping
    pub fn exception(mut self, sql_state: impl Into<String>, message: impl Into<String>) -> Self {
        self.config.exceptions.insert(sql_state.into(), message.into());
        self
    }

    /// Set the output directory for the generated code
    pub fn output_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.output_path = Some(path.into());
        self
    }

    /// Generate the task enum from the payload types in `schema`. The task
    /// table defaults to `mq.task` with `task_name` and `payload` columns.
    pub fn enable_task_queue(mut self, schema: impl Into<String>) -> Self {
        self.config.task_queue = Some(TaskQueueConfig::new(schema));
        self
    }

    fn task_queue_mut(&mut self) -> &mut TaskQueueConfig {
        self.config.task_queue.get_or_insert_with(|| TaskQueueConfig::new("tasks"))
    }

    /// Configure the task queue table schema (defaults to "mq")
    pub fn task_queue_table_schema(mut self, schema: impl Into<String>) -> Self {
        self.task_queue_mut().table_schema = schema.into();
        self
    }

    /// Configure the task queue table name (defaults to "task")
    pub fn task_queue_table_name(mut self, name: impl Into<String>) -> Self {
        self.task_queue_mut().table_name = name.into();
        self
    }

    /// Configure the task name column (defaults to "task_name")
    pub fn task_queue_task_name_column(mut self, column: impl Into<String>) -> Self {
        self.task_queue_mut().task_name_column = column.into();
        self
    }

    /// Configure the payload column (defaults to "payload")
    pub fn task_queue_payload_column(mut self, column: impl Into<String>) -> Self {
        self.task_queue_mut().payload_column = column.into();
        self
    }

    /// Generate typed errors from the payload types in `schema`, raised
    /// through `core.raise_error` unless [`Self::raise_function`] says otherwise.
    pub fn enable_errors(mut self, schema: impl Into<String>) -> Self {
        self.config.errors = Some(config::ErrorsConfig::new(schema));
        self
    }

    /// The function (as "schema.name") that raises typed errors. Call after
    /// [`Self::enable_errors`].
    pub fn raise_function(mut self, name: impl Into<String>) -> Self {
        if let Some(errors) = &mut self.config.errors {
            errors.raise_function = name.into();
        }
        self
    }

    /// Add a type that should not have Deserialize derived
    pub fn disable_deserialize(mut self, type_name: impl Into<String>) -> Self {
        self.config.disable_deserialize.push(type_name.into());
        self
    }

    /// Add multiple types that should not have Deserialize derived
    pub fn disable_deserialize_types(mut self, types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.config.disable_deserialize.extend(types.into_iter().map(Into::into));
        self
    }

    /// Mark a domain (as "schema.name") as strict: the generated newtype gets a
    /// private inner field and deserialization is routed through a user-provided
    /// `TryFrom<Inner>` impl.
    pub fn strict_domain(mut self, type_name: impl Into<String>) -> Self {
        self.config.strict_domains.push(type_name.into());
        self
    }

    /// Mark multiple domains (as "schema.name") as strict
    pub fn strict_domains(mut self, types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.config.strict_domains.extend(types.into_iter().map(Into::into));
        self
    }

    /// Also derive `bon::Builder` for a composite type or view (as "schema.name")
    pub fn builder_type(mut self, type_name: impl Into<String>) -> Self {
        self.config.builders.push(type_name.into());
        self
    }

    /// Also derive `bon::Builder` for several composite types or views
    pub fn builder_types(mut self, types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.config.builders.extend(types.into_iter().map(Into::into));
        self
    }

    /// Configure SQL query files for code generation
    pub fn queries_config(mut self, config: config::QueriesConfig) -> Self {
        self.config.queries = Some(config);
        self
    }

    /// Add a SQL query file path or glob pattern for code generation
    ///
    /// Can be called multiple times to add multiple paths.
    ///
    /// # Example
    /// ```rust,no_run
    /// use pgrpc::PgrpcBuilder;
    ///
    /// PgrpcBuilder::new()
    ///     .connection_string("postgres://localhost/mydb")
    ///     .query_path("queries/**/*.sql")
    ///     .query_path("sql/queries/*.sql")
    ///     .output_path("src/generated")
    ///     .build()
    ///     .expect("Failed to generate code");
    /// ```
    pub fn query_path(mut self, path: impl Into<String>) -> Self {
        let queries_config = self.config.queries.get_or_insert_with(|| config::QueriesConfig {
            paths: Vec::new(),
        });
        queries_config.paths.push(path.into());
        self
    }

    /// Generate the queries in `paths` into `output_path` instead of the main
    /// output: a directory in the crate that calls them, which then declares
    /// it as a module. `types` is the Rust path of the main output as that
    /// crate writes it.
    ///
    /// Editing such a query recompiles the crate it is generated into, not
    /// the crate holding the main output and everything that depends on it.
    /// Run the generator from somewhere other than the build script of the
    /// main output's crate for that to hold: Cargo recompiles a crate whenever
    /// its build script re-runs, changed output or not.
    ///
    /// # Example
    /// ```rust,no_run
    /// use pgrpc::PgrpcBuilder;
    ///
    /// PgrpcBuilder::new()
    ///     .connection_string("postgres://localhost/mydb")
    ///     .output_path("crates/db/src/generated")
    ///     .query_target(["crates/web/sql/**/*.sql"], "crates/web/src/generated", "db::generated")
    ///     .build()
    ///     .expect("Failed to generate code");
    /// ```
    pub fn query_target(
        mut self,
        paths: impl IntoIterator<Item = impl Into<String>>,
        output_path: impl Into<String>,
        types: impl Into<String>,
    ) -> Self {
        self.config.query_targets.push(QueryTarget {
            paths: paths.into_iter().map(Into::into).collect(),
            output_path: output_path.into(),
            types: types.into(),
        });
        self
    }

    /// Enable or disable tracing spans around generated queries
    ///
    /// Each query's `exec` then runs in a span named
    /// `queries.<name>`, which makes it easier to tell which one caused an
    /// error. Parameters are never captured, so secrets passed to a query
    /// stay out of logs and traces.
    ///
    /// Users must add `tracing = "0.1"` to their Cargo.toml when this is enabled.
    pub fn enable_tracing(mut self, enabled: bool) -> Self {
        self.config.tracing = enabled;
        self
    }

    /// Generate and write the code to the specified output directory
    pub fn build(&self) -> anyhow::Result<()> {
        // Initialize env_logger if not already initialized
        let _ = env_logger::try_init();

        let output_path = self.output_path.as_ref().ok_or_else(|| {
            anyhow::anyhow!("Output path is required: call PgrpcBuilder::output_path")
        })?;

        let start = Instant::now();

        let connection_string = if let Some(conn_str) = &self.connection_string {
            conn_str.clone()
        } else if let Ok(env_conn_str) = std::env::var("DATABASE_URL") {
            env_conn_str
        } else {
            return Err(anyhow::anyhow!("Connection string is required. Provide it via PgrpcBuilder::connection_string or the DATABASE_URL environment variable"));
        };

        let config = &self.config;

        let mut db = Db::new(&connection_string)?;
        let rel_index = RelIndex::new(&mut db.client)?;
        // Composite attribute metadata (annotations, domain CHECKs) so view,
        // query, and SQL-function nullability inference can see through
        // `(col).attr` projections.
        let composite_index = composite_index::CompositeIndex::new(&mut db.client)?;
        // Indexes every user schema, so calls into helpers anywhere can be
        // followed. Triggers come
        // after: trigger functions call indexed functions, and the triggers'
        // effects are then layered onto every function whose DML fires them.
        let mut fn_index = FunctionIndex::new(
            &mut db.client,
            &rel_index,
            config.errors.as_ref(),
        )?;
        let trigger_index = trigger_index::TriggerIndex::new(
            &mut db.client,
            &rel_index,
            config.errors.as_ref(),
            &fn_index,
        )?;
        fn_index.apply_triggers(&trigger_index);

        // The types to look at: every view's row type, the task and error
        // payload types, and (below) whatever a query takes or returns. All
        // but the first are also `used_oids`, the types to generate: a
        // view's row type is one of those only when a query returns it as a
        // value (`select v from some_view v`), not for existing.
        let mut type_oids = rel_index.get_view_type_oids(&mut db.client)?;
        let mut used_oids: Vec<codegen::OID> = Vec::new();

        // If task queue is configured, collect task type OIDs as well
        if let Some(task_config) = &config.task_queue {
            let task_type_oids = task_index::collect_task_type_oids(&mut db.client, task_config)?;
            used_oids.extend(task_type_oids);
        }

        // If errors are configured, collect error type OIDs as well
        if let Some(errors_config) = &config.errors {
            let error_type_oids =
                error_type_index::collect_error_type_oids(&mut db.client, errors_config)?;
            used_oids.extend(error_type_oids);
        }

        // Shared between TypeIndex (for view types) and QueryIndex (for query analysis)
        let view_nullability_cache =
            build_view_nullability_cache(&mut db.client, &rel_index, &composite_index)?;

        // Infer what SQL language functions can return NULL in. Before the
        // queries are looked at: a query that calls a function takes the
        // nullability of its result from here.
        fn_index.apply_sql_function_nullability(
            &rel_index,
            &view_nullability_cache,
            &composite_index,
        )?;

        // If queries are configured, parse and introspect to collect type OIDs
        // We need a temporary TypeIndex for introspection, then rebuild with all OIDs
        // One index over the main query files and every target's: a type
        // that only a target's query uses still has to be generated, and
        // names stay unique across them.
        let all_query_paths = config::QueriesConfig {
            paths: config
                .queries
                .iter()
                .flat_map(|q| &q.paths)
                .chain(config.query_targets.iter().flat_map(|t| &t.paths))
                .cloned()
                .collect(),
        };
        let has_queries = config.queries.is_some() || !config.query_targets.is_empty();
        let query_index_opt = if has_queries {
            let queries_config = &all_query_paths;
            // Map of domain name -> OID so cast-to-domain columns
            // (`expr::currency`) keep the domain instead of the base type that
            // prepared-statement metadata reports. Covers all non-system
            // schemas (a cast may target a domain outside the codegen schema
            // list); resolved in-memory during introspection.
            let domain_index = domain_index::DomainIndex::new(&mut db.client)?;

            // Build query index using the shared view nullability cache and trigger index
            let query_index = query_index::QueryIndex::new(
                &connection_string,
                &rel_index,
                &view_nullability_cache,
                queries_config,
                Some(&trigger_index),
                &domain_index,
                &composite_index,
                Some(&fn_index),
                config.errors.as_ref(),
            )?;

            // Collect query type OIDs
            let query_type_oids = query_index.get_type_oids();
            used_oids.extend(query_type_oids);

            Some(query_index)
        } else {
            None
        };

        type_oids.extend(used_oids.iter().copied());
        let mut ty_index = TypeIndex::new(&mut db.client, type_oids.as_slice(), &config.types)?;
        ty_index.mark_used(used_oids);
        if let Some(query_index) = &query_index_opt {
            ty_index.mark_written(query_index.get_param_type_oids());
        }
        ty_index.mark_domain_parts_written();

        // Apply view nullability inference using the pre-built cache
        ty_index.apply_view_nullability_from_cache(&view_nullability_cache)?;

        let (schema_files, shared_modules) =
            codegen_split(&fn_index, &ty_index, &rel_index, config)?;

        // Every generated module, keyed by module name, in the order mod.rs
        // declares them: one per schema that has types, then the modules
        // pgrpc generates itself.
        let mut modules: BTreeMap<String, Module> = BTreeMap::new();
        let mut schema_of_module: HashMap<String, String> = HashMap::new();
        for (schema, code) in schema_files {
            let module = module_name(&schema);
            if let Some(other) = schema_of_module.insert(module.clone(), schema.clone()) {
                anyhow::bail!(
                    "schemas \"{other}\" and \"{schema}\" both map to the module name `{module}`"
                );
            }
            modules.insert(module, code);
        }
        // A module of pgrpc's own takes the place of a schema module of the
        // same name. That is how the payload types of the errors and tasks
        // schemas end up in `custom_errors` and `tasks` only; for any other
        // schema it would lose the schema's types.
        let mut add_own_module = |name: &str, code: Module| -> anyhow::Result<()> {
            if let Some(schema) = schema_of_module.get(name) {
                let payload_schema = config.errors.as_ref().is_some_and(|e| &e.schema == schema)
                    || config.task_queue.as_ref().is_some_and(|t| &t.schema == schema);
                if !payload_schema {
                    anyhow::bail!(
                        "schema \"{schema}\" cannot be generated: its module name `{name}` is \
                         reserved for a module pgrpc generates itself"
                    );
                }
            }
            modules.insert(name.to_string(), code);
            Ok(())
        };
        for (name, code) in shared_modules {
            add_own_module(name, code)?;
        }

        if let Some(task_config) = &config.task_queue {
            let task_code = generate_task_code(&mut db.client, task_config, &ty_index, config)
                .context("failed to generate task queue types")?;
            if let Some(task_code) = task_code {
                add_own_module(TASKS_MODULE, task_code)?;
            }
        }

        if let Some(errors_config) = &config.errors {
            let error_code = generate_error_code(&mut db.client, errors_config, &ty_index, config)
                .context("failed to generate custom error types")?;
            add_own_module(CUSTOM_ERRORS_MODULE, error_code)?;
        }

        // Each query goes to the first target whose patterns match its file,
        // or to the main output.
        let target_files: Vec<std::collections::HashSet<PathBuf>> = config
            .query_targets
            .iter()
            .map(|target| sql_parser::matching_files(&target.paths))
            .collect::<anyhow::Result<_>>()?;
        let mut main_queries = Vec::new();
        let mut target_queries: Vec<Vec<&query_introspector::IntrospectedQuery>> =
            vec![Vec::new(); config.query_targets.len()];
        if let Some(query_index) = &query_index_opt {
            for query in query_index.values() {
                let file = sql_parser::canonical(Path::new(&query.file_path));
                match target_files.iter().position(|files| files.contains(&file)) {
                    Some(target) => target_queries[target].push(query),
                    None => main_queries.push(query),
                }
            }
        }

        if !main_queries.is_empty() {
            let query_code =
                generate_query_code(&main_queries, &ty_index, &rel_index, config)
                .context("failed to generate query code")?;
            add_own_module(QUERIES_MODULE, query_code)?;
        }

        let mut files_written = 0;
        let mut files_unchanged = 0;
        let mut write_modules =
            |dir: &Path, modules: &BTreeMap<String, Module>, mod_file: &str| -> std::io::Result<()> {
                let mut write = |file_name: &str, content: &str| -> std::io::Result<()> {
                    if write_if_changed(&dir.join(file_name), content)? {
                        files_written += 1;
                    } else {
                        files_unchanged += 1;
                    }
                    Ok(())
                };
                fs::create_dir_all(dir)?;
                for (module, code) in modules {
                    let files = code.render(module);
                    let unit_dir = dir.join(module);
                    if files.len() > 1 {
                        fs::create_dir_all(&unit_dir)?;
                    }
                    for (file_name, content) in &files {
                        write(file_name, content)?;
                    }
                    remove_stale_units(&unit_dir, module, &files)?;
                }
                write("mod.rs", mod_file)
            };

        write_modules(output_path, &modules, &generate_mod_file(&modules))?;

        for (target, queries) in config.query_targets.iter().zip(&target_queries) {
            let query_code =
                generate_query_code(queries, &ty_index, &rel_index, config)
                .context("failed to generate query code")?;
            let mod_file = generate_target_mod_file(target, &modules)?;
            let target_modules = BTreeMap::from([(QUERIES_MODULE.to_string(), query_code)]);
            write_modules(Path::new(&target.output_path), &target_modules, &mod_file)?;
        }

        // Not worth a line each in a build log, but worth knowing about.
        let redundant = annotations::redundant_count();
        let redundant_casts = annotations::redundant_cast_count();
        if redundant > 0 || redundant_casts > 0 {
            let note = format!(
                "pgrpc: {redundant} @pgrpc annotation(s) and {redundant_casts} parameter cast(s) \
                 are redundant (already inferred); run with RUST_LOG=pgrpc=warn to list them"
            );
            // `OUT_DIR` is set for build scripts, where stderr is hidden.
            if std::env::var_os("OUT_DIR").is_some() {
                println!("cargo:warning={note}");
            } else {
                eprintln!("{note}");
            }
        }

        let stable = read_only::stable_hints();
        if !stable.is_empty() {
            let note = format!(
                "pgrpc: {} function(s) are VOLATILE but look like they only read, which keeps \
                 the queries calling them from being READ_ONLY; declare them STABLE: {}",
                stable.len(),
                stable.join(", ")
            );
            if std::env::var_os("OUT_DIR").is_some() {
                println!("cargo:warning={note}");
            } else {
                eprintln!("{note}");
            }
        }

        let duration = start.elapsed().as_secs_f64();
        let total_files = files_written + files_unchanged;

        let update_message = if files_unchanged == 0 {
            format!("{} files written", files_written)
        } else if files_written == 0 {
            format!("{} files unchanged", files_unchanged)
        } else {
            format!(
                "{} files updated, {} unchanged",
                files_written, files_unchanged
            )
        };

        println!(
            "✅  PgRPC: {} ({} total) in {:.2}s",
            update_message, total_files, duration
        );

        Ok(())
    }
}

const TASKS_MODULE: &str = "tasks";
const CUSTOM_ERRORS_MODULE: &str = "custom_errors";
const QUERIES_MODULE: &str = "queries";

/// Rust module (and file) name for a schema.
fn module_name(schema: &str) -> String {
    crate::ident::sql_to_rs_ident(schema, crate::ident::CaseType::Snake).to_string()
}

/// Generate task queue code if task types are found
fn generate_task_code(
    db_client: &mut postgres::Client,
    task_config: &TaskQueueConfig,
    ty_index: &TypeIndex,
    config: &Config,
) -> anyhow::Result<Option<Module>> {
    let task_index = TaskIndex::new(db_client, task_config)?;

    if task_index.is_empty() {
        return Ok(None);
    }

    let (task_enum_code, referenced_schemas) = generate_task_enum(&task_index, ty_index, config);

    // Generate use statements for referenced schemas
    let schema_imports: Vec<TokenStream> = referenced_schemas
        .into_iter()
        .map(|schema| {
            let schema_ident = quote::format_ident!("{}", module_name(&schema));
            quote! { use super::#schema_ident; }
        })
        .collect();

    let date_serde_module = datetime_serde_reexport();

    let task_code = quote::quote! {
            #(#schema_imports)*

            use serde_json;
            use time;
            use uuid;
            use rust_decimal;
            use std::net::IpAddr;

            #date_serde_module

            #task_enum_code
        };

    Ok(Some(Module::single(task_code)))
}

/// Generate the custom error module.
///
/// Always emitted when errors are configured: `errors.rs` refers to this
/// module (`PgRpcError::CustomError`, `custom_error_message`) even when the
/// errors schema has no types yet.
fn generate_error_code(
    db_client: &mut postgres::Client,
    errors_config: &config::ErrorsConfig,
    ty_index: &TypeIndex,
    config: &Config,
) -> anyhow::Result<Module> {
    let error_index = error_type_index::ErrorTypeIndex::new(db_client, errors_config)?;

    // Error payloads are decoded from the JSON hint, so `disable_deserialize`
    // must not reach them: the generated `from_json` needs the derive.
    let config = &Config {
        disable_deserialize: Vec::new(),
        ..config.clone()
    };

    let (payload_structs, referenced_schemas) =
        error_type_index::generate_error_payload_structs(&error_index, ty_index, config);
    let error_enum = error_type_index::generate_error_type_enum(&error_index);
    let message_lookup = error_type_index::generate_custom_error_message_lookup(&error_index);
    let schema_imports: Vec<TokenStream> = referenced_schemas
        .iter()
        .filter(|s: &&String| s.as_str() != "custom_errors")
        .map(|s| {
            let ident = quote::format_ident!("{}", module_name(s));
            quote::quote! { use super::#ident; }
        })
        .collect();

    let error_code = quote::quote! {
            use serde::{Deserialize, Serialize};
            use serde_json;
            use time;
            use uuid;
            use rust_decimal;
            use std::net::IpAddr;
            #(#schema_imports)*

            #payload_structs

            #error_enum

            #message_lookup
        };

    Ok(Module::single(error_code))
}

fn generate_mod_file(modules: &BTreeMap<String, Module>) -> String {
    modules
        .keys()
        .map(|module| format!("pub mod {module};\n"))
        .collect()
}

/// `mod.rs` of a query target. Generated code reaches every other module as
/// `super::<module>`, so importing the main output's modules here is all it
/// takes for the target's queries to use them from another crate.
fn generate_target_mod_file(
    target: &config::QueryTarget,
    main_modules: &BTreeMap<String, Module>,
) -> anyhow::Result<String> {
    let types: syn::Path = syn::parse_str(&target.types).map_err(|e| {
        anyhow::anyhow!("query target types \"{}\" is not a Rust path: {e}", target.types)
    })?;
    let types = quote!(#types).to_string().replace(' ', "");
    let mut file = format!(
        "//! Queries generated by pgrpc into the crate that calls them. Their types are in `{types}`.\n\
         #![allow(unused_imports)]\n\n"
    );
    for module in main_modules.keys().filter(|m| m.as_str() != QUERIES_MODULE) {
        file.push_str(&format!("use {types}::{module};\n"));
    }
    file.push_str(&format!("\npub mod {QUERIES_MODULE};\n"));
    Ok(file)
}

/// Build view nullability cache by analyzing all views in the database
fn build_view_nullability_cache(
    db: &mut postgres::Client,
    rel_index: &RelIndex,
    composite_index: &composite_index::CompositeIndex,
) -> anyhow::Result<view_nullability::ViewNullabilityCache> {
    use petgraph::algo::toposort;
    use petgraph::graph::{DiGraph, NodeIndex};
    use std::collections::{HashMap, HashSet};

    log::info!("Building view nullability cache");

    // Query all views from the database
    let view_query = r#"
        SELECT
            n.nspname as schema,
            c.relname as view_name,
            pg_get_viewdef(c.oid) as view_definition,
            array_agg(a.attname ORDER BY a.attnum) as column_names,
            c.oid as oid
        FROM pg_class c
        JOIN pg_namespace n ON c.relnamespace = n.oid
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE c.relkind IN ('v', 'm')
        GROUP BY n.nspname, c.relname, c.oid
    "#;

    let rows = db.query(view_query, &[])?;

    // Collect all views. Ordered so that graph construction — and therefore
    // the topological sort's tie-breaking — is the same on every run.
    let mut views: BTreeMap<(String, String), (String, Vec<String>)> = BTreeMap::new();
    // The cache and the dependency extraction identify a view by relation OID.
    let mut view_oids: HashMap<(String, String), u32> = HashMap::new();
    let mut views_by_oid: HashMap<u32, (String, String)> = HashMap::new();

    for row in rows {
        let schema: String = row.get(0);
        let view_name: String = row.get(1);
        let view_def: String = row.get(2);
        let column_names: Vec<String> = row.get(3);

        let oid: u32 = row.get(4);

        let view_key = (schema, view_name);
        view_oids.insert(view_key.clone(), oid);
        views_by_oid.insert(oid, view_key.clone());
        views.insert(view_key, (view_def, column_names));
    }

    log::info!("Found {} views to analyze", views.len());

    if views.is_empty() {
        return Ok(view_nullability::ViewNullabilityCache::new());
    }

    // Build dependency graph
    let mut graph = DiGraph::new();
    let mut node_map: HashMap<(String, String), NodeIndex> = HashMap::new();
    let mut node_to_view: HashMap<NodeIndex, (String, String)> = HashMap::new();

    // Add nodes
    for view_key in views.keys() {
        let node = graph.add_node(view_key.clone());
        node_map.insert(view_key.clone(), node);
        node_to_view.insert(node, view_key.clone());
    }

    // Create a temporary cache for dependency extraction
    let temp_cache = view_nullability::ViewNullabilityCache::new();

    // Add edges based on dependencies
    for (view_key, (view_def, _columns)) in &views {
        let analyzer = view_nullability::ViewNullabilityAnalyzer::new(rel_index, &temp_cache);

        // Extract dependencies, but only consider views we're actually analyzing
        if let Ok(raw_deps) = analyzer.extract_view_dependencies(view_def) {
            // Filter to only include views that exist in our set
            let deps: HashSet<_> = raw_deps
                .into_iter()
                .filter_map(|dep| views_by_oid.get(&dep).cloned())
                .collect();

            log::debug!("View {:?} depends on: {:?}", view_key, deps);

            let from_node = node_map[view_key];
            for dep in deps {
                if let Some(&to_node) = node_map.get(&dep) {
                    // Add edge from dependency TO dependent (reversed for topological sort)
                    graph.add_edge(to_node, from_node, ());
                }
            }
        }
    }

    // Perform topological sort
    let sorted_nodes = match toposort(&graph, None) {
        Ok(nodes) => nodes,
        Err(_) => {
            log::warn!("Circular dependency detected in views, falling back to name-ordered analysis");
            let mut nodes: Vec<NodeIndex> = node_to_view.keys().cloned().collect();
            nodes.sort_by(|a, b| node_to_view[a].cmp(&node_to_view[b]));
            nodes
        }
    };

    // Analyze views in topological order
    let mut nullability_cache = view_nullability::ViewNullabilityCache::new();

    for node in sorted_nodes {
        if let Some(view_key) = node_to_view.get(&node) {
            if let Some((view_def, column_names)) = views.get(view_key) {
                log::info!("Analyzing view {:?} in topological order", view_key);

                let mut analyzer =
                    view_nullability::ViewNullabilityAnalyzer::new(rel_index, &nullability_cache)
                        .with_composite_index(composite_index);

                match analyzer.analyze_view(view_def, column_names) {
                    Ok(nullability_map) => {
                        log::info!(
                            "View nullability analysis results for {:?}: {:?}",
                            view_key,
                            nullability_map
                        );

                        // Store in cache for dependent views
                        nullability_cache.insert(
                            view_oids[view_key],
                            &view_key.0,
                            &view_key.1,
                            nullability_map,
                        );
                    }
                    Err(e) => {
                        log::warn!(
                            "Failed to analyze view nullability for {:?}: {}",
                            view_key,
                            e
                        );
                    }
                }
            }
        }
    }

    log::info!(
        "Built view nullability cache with {} entries",
        nullability_cache.len()
    );

    Ok(nullability_cache)
}

/// Generate query code from parsed SQL files
fn generate_query_code(
    queries: &[&query_introspector::IntrospectedQuery],
    ty_index: &TypeIndex,
    rel_index: &rel_index::RelIndex,
    config: &Config,
) -> anyhow::Result<Module> {
    let date_serde_module = datetime_serde_reexport();

    // Nothing else is imported: a query's struct is named after the query,
    // and an import of that name would collide with it.
    let mut module = Module::single(quote! {
        #date_serde_module
    });
    for (name, tokens) in
        codegen::codegen_queries(queries, ty_index, rel_index, config)?
    {
        module.add_unit(&name, tokens);
    }
    Ok(module)
}

/// Delete the unit files of `module` that this run did not produce: the
/// object they were generated for is gone or renamed. Only `.rs` files
/// directly inside the module's own directory are touched.
fn remove_stale_units(
    unit_dir: &Path,
    module: &str,
    files: &[(String, String)],
) -> std::io::Result<()> {
    let entries = match fs::read_dir(unit_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let current: std::collections::HashSet<String> =
        files.iter().map(|(name, _)| name.clone()).collect();
    for entry in entries {
        let path = entry?.path();
        let is_rs = path.extension().is_some_and(|e| e == "rs");
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if is_rs && path.is_file() && !current.contains(&format!("{module}/{file_name}")) {
            fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Write content to a file only if it has changed
/// Returns true if the file was written, false if it was unchanged
fn write_if_changed(path: &Path, content: &str) -> std::io::Result<bool> {
    // Check if file exists and has the same content
    if path.exists() {
        match fs::read_to_string(path) {
            Ok(existing_content) => {
                if existing_content == content {
                    // Content is the same, no need to write
                    return Ok(false);
                }
            }
            Err(_) => {
                // If we can't read the existing file, we'll write the new content
            }
        }
    }

    // Write the file (either it doesn't exist or content is different)
    fs::write(path, content)?;
    Ok(true)
}
