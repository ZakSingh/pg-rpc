use crate::codegen::{codegen_split, datetime_serde_reexport, Module};
use crate::config::Config;
use crate::db::Db;
use crate::fn_index::FunctionIndex;
use crate::rel_index::RelIndex;
use crate::payload::PayloadIndex;
use crate::task_index::generate_task_enum;
use crate::ty_index::TypeIndex;
use anyhow::Context;
use quote::quote;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

// Re-export public types for use in tests and external code
pub use crate::config::{QueriesConfig, QueryTarget};
use crate::config::TaskQueueConfig;

mod annotations;
mod ast;
mod builtins;
mod call_graph;
mod cardinality_inference;
mod check_expr;
mod codegen;
mod column_grouping;
mod config;
mod constraint_analysis;
mod db;
mod diagnostics;
pub mod composite_index;
pub mod domain_index;
mod error_type_index;
mod exceptions;
pub mod fn_index;
mod ident;
mod parse_check_facts;
mod parse_domain;
mod payload;
mod where_predicates;
mod pg_constraint;
mod pg_fn;
mod pg_id;
mod pg_rel;
mod pg_type;
mod query_index;
pub mod query_introspector;
mod read_only;
pub mod rel_index;
mod row_struct;
pub mod sql_parser;
mod sql_state;
pub(crate) mod task_index;
pub mod trigger_index;
// Copied into the output as text (see `codegen`); compiled here only for
// its tests.
#[cfg(test)]
mod tsvector;
mod ty_index;
mod unified_error;
pub mod view_nullability;

pub use diagnostics::Diagnostics;

/// Builder for configuring and running pgrpc code generation
#[derive(Default)]
pub struct PgrpcBuilder {
    config: Config,
    /// Kept apart so that it applies whichever side of `enable_errors` it is
    /// set on.
    raise_function: Option<String>,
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
        let mut errors = config::ErrorsConfig::new(schema);
        if let Some(raise_function) = &self.raise_function {
            errors.raise_function = raise_function.clone();
        }
        self.config.errors = Some(errors);
        self
    }

    /// The function (as "schema.name") that raises typed errors. Only means
    /// something with [`Self::enable_errors`]: `build` fails without it.
    pub fn raise_function(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        if let Some(errors) = &mut self.config.errors {
            errors.raise_function = name.clone();
        }
        self.raise_function = Some(name);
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

    /// Set the SQL query files for code generation, replacing any given so far
    pub fn queries_config(mut self, config: config::QueriesConfig) -> Self {
        self.config.queries = config.paths;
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
        self.config.queries.push(path.into());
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

    /// Generate and write the code to the specified output directory.
    ///
    /// Returns what the run noticed that is not an error (redundant
    /// annotations and casts, functions that could be `STABLE`); the same is
    /// summarized on stderr, or as cargo warnings from a build script.
    pub fn build(&self) -> anyhow::Result<Diagnostics> {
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
        if self.raise_function.is_some() && config.errors.is_none() {
            anyhow::bail!("raise_function is set but typed errors are not: call PgrpcBuilder::enable_errors");
        }
        let diagnostics = Diagnostics::default();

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

        // The task and error payload types, where configured.
        let task_index = match &config.task_queue {
            Some(tasks) => Some(PayloadIndex::load(&mut db.client, &tasks.schema, false)?),
            None => None,
        };
        let error_index = match &config.errors {
            Some(errors) => Some(PayloadIndex::load(&mut db.client, &errors.schema, true)?),
            None => None,
        };
        for payloads in task_index.iter().chain(&error_index) {
            used_oids.extend(payloads.type_oids());
        }

        // Shared between TypeIndex (for view types) and QueryIndex (for query analysis)
        let view_nullability_cache = view_nullability::ViewNullabilityCache::build(
            &mut db.client,
            &rel_index,
            &composite_index,
        )?;

        // Infer what SQL language functions can return NULL in. Before the
        // queries are looked at: a query that calls a function takes the
        // nullability of its result from here.
        fn_index.apply_sql_function_nullability(
            &rel_index,
            &view_nullability_cache,
            &composite_index,
            &diagnostics,
        )?;

        // One index over the main query files and every target's: a type
        // that only a target's query uses still has to be generated, and
        // names stay unique across them.
        let all_query_paths: Vec<String> = config
            .queries
            .iter()
            .chain(config.query_targets.iter().flat_map(|t| &t.paths))
            .cloned()
            .collect();
        let query_index_opt = if !all_query_paths.is_empty() {
            // Map of domain name -> OID so cast-to-domain columns
            // (`expr::currency`) keep the domain instead of the base type that
            // prepared-statement metadata reports. Covers all non-system
            // schemas (a cast may target a domain outside the codegen schema
            // list); resolved in-memory during introspection.
            let domain_index = domain_index::DomainIndex::new(&mut db.client, rel_index.search_path())?;

            // Build query index using the shared view nullability cache and trigger index
            let query_index = query_index::QueryIndex::new(
                &connection_string,
                &rel_index,
                &view_nullability_cache,
                &all_query_paths,
                &trigger_index,
                &domain_index,
                &composite_index,
                &fn_index,
                config.errors.as_ref(),
                &diagnostics,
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
        ty_index.apply_view_nullability_from_cache(&view_nullability_cache, &diagnostics)?;

        let table_constraints = unified_error::collect_table_constraints(&rel_index);
        // `PgRpcError` names what a query can raise. A function no query
        // reaches contributes nothing.
        let raised: std::collections::BTreeSet<exceptions::PgException> = query_index_opt
            .iter()
            .flat_map(|index| index.values())
            .flat_map(|query| query.exceptions.iter().cloned())
            .collect();

        let (schema_files, shared_modules) =
            codegen_split(&fn_index, &ty_index, &rel_index, &table_constraints, &raised, config)?;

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
        // `tsvector` is only generated when a type in use needs it, but the
        // name is taken either way: a schema must not become ungeneratable
        // the day a query returns a `tsvector`.
        if let Some(schema) = schema_of_module.get(codegen::TSVECTOR_MODULE) {
            anyhow::bail!(
                "schema \"{schema}\" cannot be generated: its module name `{}` is \
                 reserved for a module pgrpc generates itself",
                codegen::TSVECTOR_MODULE
            );
        }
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

        if let (Some(task_config), Some(task_index)) = (&config.task_queue, &task_index) {
            // Without task types there is no module.
            if !task_index.is_empty() {
                add_own_module(TASKS_MODULE, generate_task_code(task_index, task_config, &ty_index))?;
            }
        }

        if let Some(error_index) = &error_index {
            add_own_module(CUSTOM_ERRORS_MODULE, generate_error_code(error_index, &ty_index))?;
        }

        let (main_queries, target_queries) = route_queries(config, query_index_opt.as_ref())?;

        if !main_queries.is_empty() {
            let query_code =
                generate_query_code(&main_queries, &ty_index, &table_constraints, config)
                .context("failed to generate query code")?;
            add_own_module(QUERIES_MODULE, query_code)?;
        }

        let mut output = Output::default();
        output.write_modules(output_path, &modules, &generate_mod_file(&modules))?;

        for (target, queries) in config.query_targets.iter().zip(&target_queries) {
            let query_code =
                generate_query_code(queries, &ty_index, &table_constraints, config)
                .context("failed to generate query code")?;
            let mod_file = generate_target_mod_file(target, &modules)?;
            let target_modules = BTreeMap::from([(QUERIES_MODULE.to_string(), query_code)]);
            output.write_modules(Path::new(&target.output_path), &target_modules, &mod_file)?;
        }

        // Not worth a line each in a build log, but worth knowing about.
        for note in diagnostics.summary() {
            // `OUT_DIR` is set for build scripts, where stderr is hidden.
            if std::env::var_os("OUT_DIR").is_some() {
                println!("cargo:warning={note}");
            } else {
                eprintln!("{note}");
            }
        }

        println!(
            "✅  PgRPC: {} in {:.2}s",
            output.summary(),
            start.elapsed().as_secs_f64()
        );

        Ok(diagnostics)
    }
}

/// The queries of the main output, and those of each query target in the
/// order the targets are configured. A query goes to the first target whose
/// patterns match its file, or to the main output.
#[allow(clippy::type_complexity)]
fn route_queries<'q>(
    config: &Config,
    query_index: Option<&'q query_index::QueryIndex>,
) -> anyhow::Result<(
    Vec<&'q query_introspector::IntrospectedQuery>,
    Vec<Vec<&'q query_introspector::IntrospectedQuery>>,
)> {
    let target_files: Vec<std::collections::HashSet<PathBuf>> = config
        .query_targets
        .iter()
        .map(|target| sql_parser::matching_files(&target.paths))
        .collect::<anyhow::Result<_>>()?;
    let mut main_queries = Vec::new();
    let mut target_queries = vec![Vec::new(); config.query_targets.len()];
    for query in query_index.into_iter().flat_map(|index| index.values()) {
        let file = sql_parser::canonical(Path::new(&query.file_path));
        match target_files.iter().position(|files| files.contains(&file)) {
            Some(target) => target_queries[target].push(query),
            None => main_queries.push(query),
        }
    }
    Ok((main_queries, target_queries))
}

/// What a run wrote, counted for its closing line.
#[derive(Default)]
struct Output {
    written: usize,
    unchanged: usize,
}

impl Output {
    /// Write `modules` and `mod.rs` into `dir`, leaving a file whose content
    /// did not change alone, and delete what an earlier run left there that
    /// this one did not produce.
    fn write_modules(
        &mut self,
        dir: &Path,
        modules: &BTreeMap<String, Module>,
        mod_file: &str,
    ) -> std::io::Result<()> {
        fs::create_dir_all(dir)?;
        for (module, code) in modules {
            let files = code.render(module);
            let unit_dir = dir.join(module);
            if files.len() > 1 {
                fs::create_dir_all(&unit_dir)?;
            }
            for (file_name, content) in &files {
                self.write(&dir.join(file_name), content)?;
            }
            remove_stale_units(&unit_dir, module, &files)?;
        }
        remove_stale_modules(dir, modules)?;
        self.write(&dir.join("mod.rs"), mod_file)
    }

    fn write(&mut self, path: &Path, content: &str) -> std::io::Result<()> {
        if write_if_changed(path, content)? {
            self.written += 1;
        } else {
            self.unchanged += 1;
        }
        Ok(())
    }

    fn summary(&self) -> String {
        let total = self.written + self.unchanged;
        let changes = if self.unchanged == 0 {
            format!("{} files written", self.written)
        } else if self.written == 0 {
            format!("{} files unchanged", self.unchanged)
        } else {
            format!("{} files updated, {} unchanged", self.written, self.unchanged)
        };
        format!("{changes} ({total} total)")
    }
}

const TASKS_MODULE: &str = "tasks";
const CUSTOM_ERRORS_MODULE: &str = "custom_errors";
const QUERIES_MODULE: &str = "queries";

/// Rust module (and file) name for a schema.
fn module_name(schema: &str) -> String {
    crate::ident::sql_to_rs_ident(schema, crate::ident::CaseType::Snake).to_string()
}

/// The `tasks` module: the payload structs and the enum over them.
fn generate_task_code(
    task_index: &PayloadIndex,
    task_config: &TaskQueueConfig,
    ty_index: &TypeIndex,
) -> Module {
    let date_serde_module = datetime_serde_reexport();
    let task_enum_code = generate_task_enum(task_index, ty_index, task_config);
    Module::single(quote! {
        #date_serde_module

        #task_enum_code
    })
}

/// The `custom_errors` module.
///
/// Always emitted when errors are configured: `errors.rs` refers to this
/// module (`PgRpcError::CustomError`, `custom_error_message`) even when the
/// errors schema has no types yet.
fn generate_error_code(error_index: &PayloadIndex, ty_index: &TypeIndex) -> Module {
    let date_serde_module = datetime_serde_reexport();
    let payload_structs = error_type_index::generate_error_payload_structs(error_index, ty_index);
    let error_enum = error_type_index::generate_error_type_enum(error_index);
    let message_lookup = error_type_index::generate_custom_error_message_lookup(error_index);
    Module::single(quote! {
        #date_serde_module

        #payload_structs

        #error_enum

        #message_lookup
    })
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
        "//! Queries generated by pgrpc into the crate that calls them. Their types are in `{types}`.\n\n"
    );
    for module in main_modules.keys().filter(|m| m.as_str() != QUERIES_MODULE) {
        // Every module of the main output, whichever of them the queries use.
        file.push_str(&format!("#[allow(unused_imports)]\nuse {types}::{module};\n"));
    }
    file.push_str(&format!("\npub mod {QUERIES_MODULE};\n"));
    Ok(file)
}

/// Generate query code from parsed SQL files
fn generate_query_code(
    queries: &[&query_introspector::IntrospectedQuery],
    ty_index: &TypeIndex,
    table_constraints: &BTreeMap<pg_id::PgId, Vec<pg_constraint::Constraint>>,
    config: &Config,
) -> anyhow::Result<Module> {
    let date_serde_module = datetime_serde_reexport();

    // Nothing else is imported: a query's struct is named after the query,
    // and an import of that name would collide with it.
    let mut module = Module::single(quote! {
        #date_serde_module
    });
    for (name, tokens) in
        codegen::codegen_queries(queries, ty_index, table_constraints, config)?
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

/// Delete the module files in `dir` that an earlier run generated and this
/// one did not: the schema or feature they were for is gone. A file counts
/// as generated when it opens the way every generated module does, so a file
/// someone put next to the output is left alone. A stale module's unit
/// directory goes with it.
fn remove_stale_modules(dir: &Path, modules: &BTreeMap<String, Module>) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let is_rs = path.extension().is_some_and(|e| e == "rs");
        if !is_rs || !path.is_file() || stem == "mod" || modules.contains_key(stem) {
            continue;
        }
        let generated = fs::read_to_string(&path)
            .is_ok_and(|content| content.starts_with(codegen::GENERATED_MODULE_PREFIX));
        if !generated {
            continue;
        }
        log::info!("removing stale generated module {}", path.display());
        let unit_dir = dir.join(stem);
        remove_stale_units(&unit_dir, stem, &[])?;
        // Only if that emptied it.
        let _ = fs::remove_dir(&unit_dir);
        fs::remove_file(&path)?;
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
