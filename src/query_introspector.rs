use crate::ast::{self, first_stmt, walk_statements};
use crate::cardinality_inference::CardinalityAnalyzer;
use crate::codegen::OID;
use crate::call_graph;
use crate::diagnostics::Diagnostics;
use crate::constraint_analysis::{constraints_from_deps, sql_rel_deps, trigger_rel_deps};
use crate::fn_index::FunctionIndex;
use crate::json_shape::{JsonNode, JSONB_OID, JSON_OID};
use itertools::Itertools;
use crate::exceptions::PgException;
use crate::pg_constraint::Constraint;
use crate::pg_id::PgId;
use crate::rel_index::RelIndex;
use crate::pg_rel::PgRel;
use crate::sql_parser::{ParameterSpec, ParsedQuery, QueryType};
use crate::trigger_index::TriggerIndex;
use crate::view_nullability::{StatementAnalysis, ViewNullabilityAnalyzer};
use anyhow::{Context, Result};
use pg_query::protobuf as pb;
use pg_query::protobuf::node::Node as N;
use postgres::Client;
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone)]
pub struct QueryParam {
    pub name: String,
    /// The type OID to use for the Rust parameter type (may be a domain type).
    pub type_oid: OID,
    /// The type OID that PostgreSQL actually expects at runtime.
    /// This may differ from `type_oid` when PostgreSQL resolves a domain to its base type.
    pub postgres_type_oid: OID,
    pub position: usize,
    pub nullable: bool,
    /// Whether the column has a DEFAULT constraint.
    /// When true and the column is NOT NULL, passing None will emit DEFAULT instead of NULL.
    pub has_default: bool,
    /// Set for an array that is one field of a row group: the `:rows__field`
    /// parameters that one `unnest(...)` call turns back into rows. The
    /// caller passes the rows and this array is built from their `field`.
    pub row_field: Option<RowField>,
}

/// What is known of one field of a row group (see [`QueryParam::row_field`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowField {
    /// A row may hold NULL here: the array's elements are `Option`.
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryColumn {
    pub name: String,
    pub type_oid: OID,
    pub nullable: bool,
    /// True if this column's nullability comes from a LEFT/RIGHT/FULL JOIN.
    /// Used by double-underscore column grouping.
    pub nullable_due_to_join: bool,
    /// For a json / jsonb column the query builds: the shape of the value,
    /// which the column is then decoded into (see [`crate::json_shape`]).
    pub json: Option<JsonNode>,
}

#[derive(Debug, Clone)]
pub struct IntrospectedQuery {
    pub name: String,
    pub query_type: QueryType,
    pub sql: String,
    pub params: Vec<QueryParam>,
    pub return_columns: Option<Vec<QueryColumn>>,
    pub file_path: String,
    pub line_number: usize,
    /// Exceptions that could be raised by this query
    pub exceptions: Vec<PgException>,
    /// Map of table ID to constraints that apply to this query
    pub table_dependencies: BTreeMap<PgId, Vec<Constraint>>,
    /// The query only reads, so a read replica can run it: the `READ_ONLY`
    /// constant of its `Query` impl. See [`crate::read_only`].
    pub read_only: bool,
}

/// What is worked out about a parameter before its type is settled.
#[derive(Debug, Clone, PartialEq)]
struct ParamInfo {
    name: String,
    nullable: bool,
    /// The type taken from a cast or from the column the parameter is
    /// compared with (which keeps a domain). `None`: what Postgres reports.
    inferred_type: Option<OID>,
    has_default: bool,
    /// See [`QueryParam::row_field`].
    row_field: Option<RowField>,
}

impl ParamInfo {
    /// The type the parameter ends up with, given the one Postgres reported.
    fn effective_type(&self, reported: OID) -> OID {
        self.inferred_type.unwrap_or(reported)
    }
}

pub struct QueryIntrospector<'a> {
    rel_index: &'a RelIndex,
    view_nullability_cache: &'a crate::view_nullability::ViewNullabilityCache,
    trigger_index: &'a TriggerIndex,
    domain_index: &'a crate::domain_index::DomainIndex,
    composite_index: &'a crate::composite_index::CompositeIndex,
    /// Functions the query calls contribute their exceptions and DML targets
    /// to the query's error enum (see `FunctionIndex::follow_calls`).
    fn_index: &'a FunctionIndex,
    /// Typed-error configuration, so direct calls to the raise helper in a
    /// query are detected.
    errors_config: Option<&'a crate::config::ErrorsConfig>,
    read_only: crate::read_only::ReadOnlyAnalyzer<'a>,
    diagnostics: &'a Diagnostics,
}

impl<'a> QueryIntrospector<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rel_index: &'a RelIndex,
        view_nullability_cache: &'a crate::view_nullability::ViewNullabilityCache,
        trigger_index: &'a TriggerIndex,
        domain_index: &'a crate::domain_index::DomainIndex,
        composite_index: &'a crate::composite_index::CompositeIndex,
        fn_index: &'a FunctionIndex,
        errors_config: Option<&'a crate::config::ErrorsConfig>,
        diagnostics: &'a Diagnostics,
    ) -> Self {
        Self {
            rel_index,
            view_nullability_cache,
            trigger_index,
            domain_index,
            composite_index,
            fn_index,
            errors_config,
            read_only: crate::read_only::ReadOnlyAnalyzer::new(rel_index, fn_index, diagnostics),
            diagnostics,
        }
    }

    /// Exceptions and per-table constraints for a query: its own DML plus
    /// everything reachable through the functions it calls.
    fn analyze_errors(
        &self,
        query_name: &str,
        parsed: Option<&pg_query::ParseResult>,
    ) -> (Vec<PgException>, BTreeMap<PgId, Vec<Constraint>>) {
        let mut exceptions: Vec<PgException> = Vec::new();

        let Some(parsed) = parsed else {
            log::warn!(
                "Query {}: SQL did not parse; skipping error analysis",
                query_name
            );
            return (exceptions, BTreeMap::new());
        };

        let mut rel_deps = sql_rel_deps(parsed, self.rel_index, self.trigger_index, query_name);

        if let Some(cfg) = self.errors_config {
            exceptions.extend(
                crate::exceptions::extract_custom_errors_from_queries(std::slice::from_ref(parsed), cfg)
                    .into_iter()
                    .map(PgException::CustomError),
            );
        }

        for target in call_graph::sql_callees(parsed) {
            // Query files have no schema of their own; unqualified names
            // resolve along the connection's search path.
            let Some(callee) = self.fn_index.resolve(&target, None) else { continue };
            log::debug!(
                "Query {} calls {}.{}; folding its errors in",
                query_name,
                callee.schema,
                callee.name
            );
            // Callee data is already transitive after `follow_calls`.
            exceptions.extend(callee.exceptions.iter().cloned());
            rel_deps.extend(callee.rel_deps.iter().cloned());
        }

        // Tables written by the triggers that fire for this query's DML.
        rel_deps.extend(trigger_rel_deps(&rel_deps, self.trigger_index));

        let (own_exceptions, table_dependencies) = constraints_from_deps(&rel_deps, self.rel_index);
        exceptions.extend(own_exceptions);
        let exceptions = exceptions.into_iter().unique().collect();
        (exceptions, table_dependencies)
    }

    /// Introspect a parsed query to determine parameter and return types
    pub fn introspect(&self, client: &mut Client, parsed: &ParsedQuery) -> Result<IntrospectedQuery> {
        log::info!(
            "Introspecting query '{}' from {}:{}",
            parsed.name,
            parsed.file_path.display(),
            parsed.line_number
        );

        // Parse once; every analysis below shares this AST. A query the
        // parser rejects will also fail to prepare, which reports the error.
        let ast = match pg_query::parse(&parsed.postgres_sql) {
            Ok(ast) => Some(ast),
            Err(e) => {
                log::debug!("Query '{}': pg_query could not parse SQL: {}", parsed.name, e);
                None
            }
        };
        let ast = ast.as_ref();

        // Name resolution for the whole statement, shared by everything that
        // asks what a column reference or an output column is.
        let analysis = ast.and_then(|ast| self.analyze_statement(&parsed.name, ast));
        let analysis = analysis.as_ref();

        // Infer cardinality from SQL structure and database constraints.
        // Anything unproven is `:many`.
        let inferred_query_type = {
            let analyzer =
                CardinalityAnalyzer::new(self.rel_index).with_fn_index(Some(self.fn_index));
            let inferred = match ast {
                Some(ast) => analyzer.infer_parsed(&ast.protobuf),
                None => Err(anyhow::anyhow!("SQL did not parse")),
            };
            match inferred {
                Ok(inference) => {
                    log::info!(
                        "Inferred {:?} for '{}': {:?} (confidence: {:?})",
                        inference.cardinality,
                        parsed.name,
                        inference.reason,
                        inference.confidence
                    );
                    inference.cardinality.into()
                }
                Err(e) => {
                    if parsed.explicit_query_type.is_none() {
                        log::warn!(
                            "Failed to infer cardinality for '{}': {}. Defaulting to :many",
                            parsed.name,
                            e
                        );
                    }
                    QueryType::Many
                }
            }
        };

        // The type the author wrote wins. One that says what is inferred
        // anyway changes nothing, and is reported like a redundant annotation.
        let final_query_type = match &parsed.explicit_query_type {
            Some(explicit) => {
                if *explicit == inferred_query_type {
                    self.diagnostics.redundant_query_type(
                        &parsed.name,
                        explicit.as_str(),
                        &format!("{}:{}", parsed.file_path.display(), parsed.line_number),
                    );
                }
                explicit.clone()
            }
            None => inferred_query_type,
        };
        // Use rust-postgres prepare() to get statement metadata
        // This works for ALL query types including CTEs with data-modifying statements
        let stmt = client
            .prepare(&parsed.postgres_sql)
            .with_context(|| {
                format!(
                    "Failed to prepare query '{}' from {}:{}\nSQL: {}",
                    parsed.name,
                    parsed.file_path.display(),
                    parsed.line_number,
                    parsed.postgres_sql
                )
            })?;

        // Get parameter types directly from the statement
        // Note: PostgreSQL resolves domain types to their base types here
        let postgres_param_types: Vec<OID> = stmt.params().iter().map(|t| t.oid()).collect();

        // Determine parameter names, nullable flags, and inferred column types
        // The inferred types preserve domain types by looking up the actual column type
        let param_info = self.determine_parameter_info(
            &parsed.name,
            &parsed.parameters,
            ast,
            analysis,
            postgres_param_types.len(),
            true,
        );

        // Build parameter list, preferring inferred column types (preserves domains)
        // over PostgreSQL's resolved types
        let params: Vec<QueryParam> = postgres_param_types
            .into_iter()
            .enumerate()
            .map(|(i, postgres_type_oid)| {
                let info = param_info.get(i).cloned().unwrap_or_else(|| ParamInfo {
                    name: format!("param_{}", i + 1),
                    nullable: false,
                    inferred_type: None,
                    has_default: false,
                    row_field: None,
                });

                QueryParam {
                    // Prefer inferred type (preserves domain) over PostgreSQL's resolved type
                    type_oid: info.effective_type(postgres_type_oid),
                    name: info.name,
                    postgres_type_oid,
                    position: i + 1,
                    nullable: info.nullable,
                    has_default: info.has_default,
                    row_field: info.row_field,
                }
            })
            .collect();

        // A row group is read back by `unnest`, so its fields are arrays.
        // (`unnest` also takes a few things that are not, a `tsvector` for
        // one; such a group is left as the plain parameters it is.)
        let mut params = params;
        let not_arrays: std::collections::HashSet<String> = params
            .iter()
            .zip(stmt.params())
            .filter(|(param, ty)| {
                param.row_field.is_some() && !matches!(ty.kind(), postgres::types::Kind::Array(_))
            })
            .filter_map(|(param, _)| param_group(&param.name).map(str::to_string))
            .collect();
        for param in &mut params {
            if param_group(&param.name).is_some_and(|group| not_arrays.contains(group)) {
                if let Some(field) = param.row_field.take() {
                    param.nullable = field.nullable;
                }
            }
        }

        // `@pgrpc_not_null` names result columns and `:parameters` alike.
        let is_parameter = |name: &String| {
            parsed.parameters.iter().any(
                |spec| matches!(spec, ParameterSpec::Named { name: param, .. } if param == name),
            )
        };

        // Get return columns using statement metadata
        let mut inferred_columns = None;
        let return_columns = match final_query_type {
            QueryType::One | QueryType::Opt | QueryType::Many => {
                let mut cols = self.introspect_return_columns_from_stmt(
                    client,
                    &parsed.postgres_sql,
                    &parsed.name,
                    &stmt,
                    ast,
                    analysis,
                );
                for problem in analysis.iter().flat_map(|a| &a.json_problems) {
                    self.diagnostics.json_problem(&format!("query {}", parsed.name), problem);
                }
                inferred_columns = Some(cols.clone());
                // `-- @pgrpc_not_null(col1, col2)` lets the user assert NOT NULL
                // on columns whose nullability we couldn't (or won't) prove —
                // unnest output, jsonb_to_recordset values, lateral subqueries,
                // anywhere the user's invariants are stronger than the SQL.
                if !parsed.not_null_annotations.is_empty() {
                    for name in &parsed.not_null_annotations {
                        let is_column = cols.iter().any(|col| &col.name == name);
                        match (is_column, is_parameter(name)) {
                            (true, true) => anyhow::bail!(
                                "query {}: @pgrpc_not_null names `{}`, which is both a result column \
                                 and a parameter; rename one",
                                parsed.name,
                                name
                            ),
                            (false, false) => anyhow::bail!(
                                "query {}: @pgrpc_not_null names `{}`, which is neither a result \
                                 column nor a parameter",
                                parsed.name,
                                name
                            ),
                            _ => {}
                        }
                    }
                    for col in &mut cols {
                        if parsed.not_null_annotations.contains(&col.name) {
                            if !col.nullable {
                                self.diagnostics.redundant_not_null(
                                    &format!("query {}", parsed.name),
                                    &col.name,
                                );
                            }
                            // An outer join is the one cause of NULL the
                            // analysis can prove; asserting NOT NULL against
                            // it will fail at decode time.
                            if col.nullable_due_to_join {
                                log::warn!(
                                    "query {}: @pgrpc_not_null on `{}`, which comes from the nullable \
                                     side of an outer join; rows without a match will fail to decode",
                                    parsed.name,
                                    col.name
                                );
                            }
                            col.nullable = false;
                            col.nullable_due_to_join = false;
                        }
                    }
                }
                Some(cols)
            }
            QueryType::Exec | QueryType::ExecRows => {
                // No result columns: every name has to be a parameter.
                if let Some(name) = parsed.not_null_annotations.iter().find(|name| !is_parameter(name)) {
                    anyhow::bail!(
                        "query {}: @pgrpc_not_null names `{}`, which is not a parameter, and the \
                         query returns no columns",
                        parsed.name,
                        name
                    );
                }
                None
            }
        };

        if let Some(ast) = ast {
            self.warn_redundant_casts(
                client,
                parsed,
                ast,
                &stmt,
                &param_info,
                inferred_columns.as_deref(),
            );
        }

        // Analyze exceptions and table dependencies, following function calls
        let (exceptions, table_dependencies) =
            self.analyze_errors(&parsed.name, ast);

        // Whether a read replica can run it. Unknown counts as no.
        let read_only = match ast.map(|ast| self.read_only.blocker(ast)) {
            Some(None) => true,
            Some(Some(why)) => {
                log::debug!("Query '{}' is not read-only: {}", parsed.name, why);
                false
            }
            None => false,
        };

        // No need to DEALLOCATE - Statement is dropped automatically

        Ok(IntrospectedQuery {
            name: parsed.name.clone(),
            query_type: final_query_type,
            sql: parsed.postgres_sql.clone(),
            params,
            return_columns,
            file_path: parsed.file_path.display().to_string(),
            line_number: parsed.line_number,
            exceptions,
            table_dependencies,
            read_only,
        })
    }

    /// Warn about each cast written on a parameter (`$N::bigint`) that
    /// changes nothing: without it the statement still prepares, Postgres
    /// gives every parameter and result column the same type, and the
    /// analysis here comes to the same parameters, columns and cardinality.
    /// The parameter then has the cast's type anyway, so the cast is a no-op
    /// at run time as well.
    ///
    /// A parameter is reported when all of its casts can go. Parameters are
    /// tried one at a time and a removal that changes nothing is kept while
    /// the next is tried, so everything reported for a query can be deleted
    /// together (`coalesce($1::int, $2::int)` needs one of its two). Never reported: a cast to a domain (it applies the domain's
    /// CHECK) and one with a type modifier (`numeric(10, 2)` rounds).
    fn warn_redundant_casts(
        &self,
        client: &mut Client,
        parsed: &ParsedQuery,
        ast: &pg_query::ParseResult,
        stmt: &postgres::Statement,
        param_info: &[ParamInfo],
        columns: Option<&[QueryColumn]>,
    ) {
        let casts = removable_param_casts(ast, &parsed.postgres_sql, self.domain_index);
        if casts.is_empty() {
            return;
        }
        let cardinality = |ast: &pg_query::ParseResult| {
            if parsed.explicit_query_type.is_some() {
                return None;
            }
            CardinalityAnalyzer::new(self.rel_index)
                .with_fn_index(Some(self.fn_index))
                .infer_parsed(&ast.protobuf)
                .ok()
                .map(|inference| inference.cardinality)
        };
        let reported = |stmt: &postgres::Statement| {
            (
                stmt.params().iter().map(|t| t.oid()).collect::<Vec<_>>(),
                stmt.columns()
                    .iter()
                    .map(|c| (c.name().to_string(), c.type_().oid()))
                    .collect::<Vec<_>>(),
            )
        };
        let expected_types = reported(stmt);
        let expected_cardinality = cardinality(ast);

        // A parameter's casts go together or not at all: one that is needed
        // in a single place is better written in every place. Parameters are
        // tried one after another, keeping what could be removed.
        let positions: std::collections::BTreeSet<usize> =
            casts.iter().map(|cast| cast.position).collect();
        let mut removed = std::collections::BTreeSet::new();
        for position in positions.into_iter().rev() {
            // From the end of the text, so a removal does not move the rest.
            let mut candidate = parsed.postgres_sql.clone();
            for cast in casts.iter().rev() {
                if cast.position == position || removed.contains(&cast.position) {
                    candidate.replace_range(cast.range.clone(), "");
                }
            }
            let unchanged = (|| {
                let ast = pg_query::parse(&candidate).ok()?;
                let stmt = client.prepare(&candidate).ok()?;
                if reported(&stmt) != expected_types || cardinality(&ast) != expected_cardinality {
                    return None;
                }
                let analysis = ViewNullabilityAnalyzer::new(self.rel_index, self.view_nullability_cache)
                    .with_composite_index(self.composite_index)
                    .with_fn_index(Some(self.fn_index))
                    .analyze_parsed(&ast.protobuf)
                    .ok();
                let info = self.determine_parameter_info(
                    &parsed.name,
                    &parsed.parameters,
                    Some(&ast),
                    analysis.as_ref(),
                    param_info.len(),
                    false,
                );
                // The type a parameter ends up with: the inferred one, else
                // the one Postgres reported (equal on both sides by now).
                let effective = |info: &[ParamInfo]| {
                    info.iter()
                        .zip(&expected_types.0)
                        .map(|(info, reported)| ParamInfo {
                            inferred_type: Some(info.effective_type(*reported)),
                            ..info.clone()
                        })
                        .collect::<Vec<_>>()
                };
                if effective(&info) != effective(param_info) {
                    return None;
                }
                if let Some(columns) = columns {
                    let refined = self.introspect_return_columns_from_stmt(
                        client,
                        &candidate,
                        &parsed.name,
                        &stmt,
                        Some(&ast),
                        analysis.as_ref(),
                    );
                    if refined != columns {
                        return None;
                    }
                }
                Some(())
            })()
            .is_some();
            if !unchanged {
                continue;
            }
            removed.insert(position);

            let param = parsed
                .parameters
                .iter()
                .find_map(|spec| match spec {
                    ParameterSpec::Named { name, position: at, .. } if *at == position => {
                        Some(format!(":{name}"))
                    }
                    _ => None,
                })
                .unwrap_or_else(|| format!("${position}"));
            let own: Vec<&ParamCast> = casts.iter().filter(|cast| cast.position == position).collect();
            // The line in the query file, as long as the query starts on
            // the line after its `-- name:`.
            let line = parsed.line_number
                + 1
                + parsed.postgres_sql[..own[0].range.start].matches('\n').count();
            self.diagnostics.redundant_cast(
                &format!("query {}", parsed.name),
                &param,
                &own[0].type_text,
                own.len(),
                &format!("{}:{}", parsed.file_path.display(), line),
            );
        }
    }

    /// The declared type of the catalog column or function result a value is
    /// read from.
    fn source_type(&self, source: crate::view_nullability::ColumnSource) -> Option<OID> {
        use crate::view_nullability::SourceKind;
        match source.kind {
            SourceKind::Function => self.fn_index.result_type(source.rel_oid, &source.column),
            SourceKind::Column => self.rel_index.column_type(source.rel_oid, &source.column),
            // Postgres reports the type of what is read out of a parameter.
            SourceKind::ArrayParam => None,
        }
    }

    /// The procedure a `CALL` statement calls, when it is a known one whose
    /// name is not overloaded.
    fn called_procedure(&self, ast: &pg_query::ParseResult) -> Option<&'a crate::pg_fn::PgFn> {
        let N::CallStmt(call) = first_stmt(&ast.protobuf)? else {
            return None;
        };
        let target = call_graph::call_target(&call.funccall.as_ref()?.funcname)?;
        self.fn_index
            .resolve_unique(&target)
            .filter(|f| f.is_procedure)
    }

    /// Resolve the names in a statement: one analysis, by the same engine and
    /// the same rules as view nullability, that answers both "what is this
    /// output column" and "which column does this reference mean".
    fn analyze_statement(
        &self,
        query_name: &str,
        ast: &pg_query::ParseResult,
    ) -> Option<StatementAnalysis> {
        let mut analyzer = ViewNullabilityAnalyzer::new(self.rel_index, self.view_nullability_cache)
            .with_composite_index(self.composite_index)
            .with_fn_index(Some(self.fn_index))
            .with_trigger_index(self.trigger_index);
        match analyzer.analyze_parsed(&ast.protobuf) {
            Ok(analysis) => Some(analysis),
            Err(e) => {
                log::warn!(
                    "Query {query_name}: could not apply nullability analysis, columns stay nullable: {e}"
                );
                None
            }
        }
    }

    /// Introspect return columns using the prepared statement metadata
    fn introspect_return_columns_from_stmt(
        &self,
        client: &mut Client,
        sql: &str,
        query_name: &str,
        stmt: &postgres::Statement,
        ast: Option<&pg_query::ParseResult>,
        analysis: Option<&StatementAnalysis>,
    ) -> Vec<QueryColumn> {
        // Get column info directly from the prepared statement
        let columns: Vec<QueryColumn> = stmt
            .columns()
            .iter()
            .map(|col| QueryColumn {
                name: col.name().to_string(),
                type_oid: col.type_().oid(),
                nullable: true, // Default to nullable, will be refined by analysis
                nullable_due_to_join: false,
                json: None,
            })
            .collect();

        for col in &columns {
            log::debug!(
                "[INTROSPECT] Column from statement: {} (OID: {})",
                col.name,
                col.type_oid
            );
        }

        let mut columns = self.refine_columns(query_name, ast, analysis, columns);
        self.resolve_json_types(client, sql, stmt.params().len(), &mut columns);
        for col in &columns {
            if let Some(json) = &col.json {
                log::debug!("[JSON] {query_name}: column '{}' is {json}", col.name);
            }
        }
        columns
    }

    /// Settle the scalars in the columns' JSON whose type the analysis left
    /// open (an operator's result, a builtin it has no rule for), by asking
    /// Postgres.
    ///
    /// Each such scalar is an argument `E` of a JSON constructor. The
    /// statement is prepared again with every one written
    /// `coalesce(E, $n)`, `$n` a parameter of its own: the statement means
    /// the same, and Postgres reports for `$n` the type it resolved `E` to
    /// (less any domain). Nothing is executed. Should the rewritten
    /// statement not prepare, the arguments are tried one at a time; one
    /// that still fails stays a `serde_json::Value`.
    fn resolve_json_types(
        &self,
        client: &mut Client,
        sql: &str,
        param_count: usize,
        columns: &mut [QueryColumn],
    ) {
        let mut sites: Vec<(i32, usize)> = Vec::new();
        for site in columns.iter().filter_map(|c| c.json.as_ref()).flat_map(|json| json.unresolved()) {
            if !sites.contains(&site) {
                sites.push(site);
            }
        }
        let resolved = probe_json_types(client, sql, param_count, sites);
        for column in columns {
            if let Some(json) = &mut column.json {
                json.resolve(&|call, arg| resolved.get(&(call, arg)).copied());
            }
        }
    }

    /// Refine the nullability and types of a statement's result columns — a
    /// SELECT's target list or a DML statement's RETURNING list — from its
    /// analysis.
    ///
    /// Columns are matched by position. Each takes the nullability the
    /// expression engine inferred. Its type is, in order: the domain it is
    /// cast to; the declared type of the catalog column it is a plain
    /// reference to, or of the user function it is a call of
    /// (prepared-statement metadata reports a domain's base type); the type
    /// the prepared statement reported.
    ///
    /// Without an analysis, or when its column count differs from the
    /// statement's (we misread the query), every column stays nullable with
    /// its reported type.
    fn refine_columns(
        &self,
        query_name: &str,
        ast: Option<&pg_query::ParseResult>,
        analysis: Option<&StatementAnalysis>,
        columns: Vec<QueryColumn>,
    ) -> Vec<QueryColumn> {
        if columns.is_empty() {
            return columns;
        }
        // `CALL p(...)` returns the procedure's OUT / INOUT parameters, in
        // order, as declared and as its comment annotates them.
        if let Some(outs) = ast
            .and_then(|ast| self.called_procedure(ast))
            .map(|procedure| &procedure.out_args)
            .filter(|outs| outs.len() == columns.len())
        {
            return columns
                .into_iter()
                .zip(outs)
                .map(|(col, out)| QueryColumn {
                    name: col.name,
                    type_oid: out.type_oid,
                    nullable: out.nullable,
                    nullable_due_to_join: false,
                    json: None,
                })
                .collect();
        }
        if let Some(target) = ast.and_then(dml_target) {
            if self.rel_index.resolve_range_var(target).is_none() {
                log::warn!(
                    "Query {query_name}: DML target table '{}' not found in the relation index \
                     or on the search path; RETURNING columns stay nullable",
                    target.relname
                );
            }
        }
        let Some(outputs) = analysis
            .and_then(|a| a.columns.as_deref())
            .filter(|outputs| outputs.len() == columns.len())
        else {
            log::debug!("[REFINE] {query_name}: output shape unknown, columns stay nullable");
            return columns;
        };

        // Output column name -> domain OID for `expr::domain` casts.
        // Prepared-statement metadata reports the domain's *base* type for a
        // cast expression, so without this a `least(...)::currency` column
        // would generate the base composite (`_currency`) instead of the
        // `currency` domain that `pg_typeof` reports. Only domain casts are
        // recorded — for non-domain casts (`::int4`, `::text`) the
        // prepared-statement type is already authoritative.
        let cast_domain_map = ast
            .map(|ast| self.infer_cast_domain_types(&ast.protobuf))
            .unwrap_or_default();

        columns
            .into_iter()
            .zip(outputs)
            .map(|(col, output)| {
                let type_oid = cast_domain_map
                    .get(&col.name)
                    .copied()
                    .or_else(|| self.source_type(output.source?))
                    // A computed value of a domain type (a scalar subquery
                    // over a domain column, a `coalesce` of two): Postgres
                    // reports the base type. Nothing else the analyzer
                    // says about a type is taken over what Postgres says.
                    .or_else(|| {
                        output.ty.filter(|ty| {
                            *ty != col.type_oid && self.composite_index.base_type(*ty) == col.type_oid
                        })
                    })
                    .unwrap_or(col.type_oid);
                log::debug!(
                    "[REFINE] Column '{}': nullable={} (join_nullable={}), type_oid={} -> {}",
                    col.name,
                    output.nullability.is_nullable(),
                    output.nullability.nullable_due_to_join,
                    col.type_oid,
                    type_oid
                );
                // A shape is used when it says more than "JSON" and the
                // column is what Postgres, too, calls json.
                let json = output
                    .json
                    .clone()
                    .filter(|json| json.is_structured() && matches!(col.type_oid, JSON_OID | JSONB_OID));
                QueryColumn {
                    name: col.name,
                    type_oid,
                    nullable: output.nullability.is_nullable(),
                    nullable_due_to_join: output.nullability.nullable_due_to_join,
                    json,
                }
            })
            .collect()
    }

    /// Find SELECT columns that are casts to a domain type (`expr::domain`) and
    /// map their output name to the domain's OID.
    ///
    /// Prepared-statement metadata resolves a cast result to the domain's base
    /// type, so a `least(...)::currency` column would otherwise be generated as
    /// the base type (e.g. the composite `_currency`) rather than the `currency`
    /// domain that `pg_typeof` reports. Only casts whose target is a domain are
    /// recorded — for casts to ordinary types the prepared-statement type is
    /// already correct.
    ///
    /// Cost: walks the already-parsed AST (no re-parse) and resolves cast
    /// type-names against the pre-loaded in-memory `DomainIndex` — no DB query.
    fn infer_cast_domain_types(
        &self,
        parse_result: &pg_query::protobuf::ParseResult,
    ) -> HashMap<String, OID> {
        let mut result = HashMap::new();

        // The list that names the result columns: a SELECT's target list, or
        // the RETURNING list of a data-modifying statement.
        let targets = match first_stmt(parse_result) {
            Some(N::SelectStmt(select)) => &select.target_list,
            Some(N::InsertStmt(insert)) => &insert.returning_list,
            Some(N::UpdateStmt(update)) => &update.returning_list,
            Some(N::DeleteStmt(delete)) => &delete.returning_list,
            Some(N::MergeStmt(merge)) => &merge.returning_list,
            _ => return result,
        };

        for target in targets {
            let res_target = match &target.node {
                Some(pg_query::protobuf::node::Node::ResTarget(rt)) => rt,
                _ => continue,
            };
            let val = match &res_target.val {
                Some(v) => v,
                None => continue,
            };
            let type_cast = match &val.node {
                Some(pg_query::protobuf::node::Node::TypeCast(tc)) => tc,
                _ => continue,
            };

            // Reassemble the (possibly schema-qualified) target type name and
            // resolve it against the domain index. Bail early on non-domains so
            // we don't even compute the output name for ordinary casts.
            let type_name = match &type_cast.type_name {
                Some(tn) => tn,
                None => continue,
            };
            let Some(domain_oid) = self.domain_index.resolve(&ast::names(&type_name.names)) else {
                continue;
            };

            // Output name: explicit alias, else the cast argument's column name.
            let output_name = if !res_target.name.is_empty() {
                res_target.name.clone()
            } else if let Some(arg) = &type_cast.arg {
                match ast::column_name(arg) {
                    Some(name) => name.to_string(),
                    None => continue,
                }
            } else {
                continue;
            };

            result.insert(output_name, domain_oid);
        }

        result
    }

    /// Determine parameter names, nullable flags, inferred type OIDs, and has_default from specs, inference, or fallback.
    /// Returns Vec of (name, nullable, Option<inferred_type_oid>, has_default).
    /// The inferred type OID comes from looking up the actual column type in RelIndex,
    /// which preserves domain types that PostgreSQL's type inference resolves to base types.
    fn determine_parameter_info(
        &self,
        query_name: &str,
        param_specs: &[ParameterSpec],
        parse_result: Option<&pg_query::ParseResult>,
        analysis: Option<&StatementAnalysis>,
        param_count: usize,
        report: bool,
    ) -> Vec<ParamInfo> {
        // Infer nullability from expression context (COALESCE, IS NULL, etc.)
        let context_nullability = infer_parameter_nullability_from_ast(parse_result, param_count);

        // Columns each parameter is compared with (`col = $N`), for names and types
        let compared = parse_result.map(compared_columns).unwrap_or_default();

        // The type each parameter is explicitly cast to (`$N::text`)
        let casts = parse_result.map(param_casts).unwrap_or_default();

        // Columns each parameter is written to (INSERT or UPDATE), for
        // column-based nullability/default inference
        let targets = parse_result.map(extract_param_targets).unwrap_or_default();

        // Parameters passed straight to function arguments that default to NULL
        let null_default_args = parse_result
            .map(|parsed| self.params_for_null_default_args(parsed))
            .unwrap_or_default();

        // The arrays that are the fields of a row group
        let row_fields = parse_result
            .map(|parsed| row_group_params(parsed, param_specs))
            .unwrap_or_default();

        // What the statement does with their elements, read back by `unnest`
        let (element_targets, element_contexts) = match (parse_result, analysis) {
            (Some(parsed), Some(analysis)) if !row_fields.is_empty() => (
                extract_element_targets(parsed, analysis),
                element_null_contexts(parsed, analysis),
            ),
            _ => Default::default(),
        };

        let mut param_info = Vec::new();
        // Whether each name was written by the author (`:name`) or inferred.
        let mut inferred_name = Vec::new();

        for i in 0..param_count {
            let position = i + 1;

            // The column this parameter is compared with
            let compared_column = compared.get(&position);

            // The declared type of that column (preserves domain types),
            // when the reference resolves — in the scope it is written in —
            // to a catalog column. Not for `col = ANY($N)`: the parameter is
            // an array there.
            //
            // A cast the author wrote on the parameter wins over that: it is
            // the only way to say what the parameter is. `$N::text` compared
            // with an `email` column is text; `$N::email` is the domain
            // (which the statement's own metadata would report as its base
            // type).
            let inferred_type = match casts.get(&position) {
                Some(type_name) => self.domain_index.resolve(type_name),
                None => compared_column
                    .filter(|compared| compared.same_type)
                    .and_then(|compared| analysis?.column_ref_source(compared.location))
                    .and_then(|source| self.source_type(source)),
            };

            // Get context-inferred nullability for this parameter
            let context_nullable = context_nullability.get(i).copied().unwrap_or(false);

            // A parameter written to columns (in INSERT or UPDATE) may be NULL
            // if every one of them accepts it; and may be replaced by DEFAULT
            // if every one of them has a default.
            let param_targets = targets.get(&position);
            let has_default = param_targets
                .is_some_and(|t| t.default_capable && t.columns.iter().all(|c| self.column_has_default(c)));
            let column_nullable = param_targets.is_some_and(|t| {
                t.columns.iter().all(|c| {
                    self.column_allows_null(c)
                        || (t.default_capable && self.column_has_default(c))
                })
            });

            let nullable =
                context_nullable || column_nullable || null_default_args.contains(&position);

            // Priority 1: an explicit spec (`:name`, `$N`)
            let spec = param_specs.iter().find(|s| match s {
                ParameterSpec::Named { position: pos, .. } => *pos == position,
                ParameterSpec::Positional { position: pos, .. } => *pos == position,
            });
            let (name, explicit_nullable, inferred) = match spec {
                Some(ParameterSpec::Named { name, nullable, .. }) => (Some(name.clone()), *nullable, false),
                Some(ParameterSpec::Positional { .. }) => (None, false, true),
                None => (None, false, true),
            };
            // `@pgrpc_not_null` on the parameter: required, whatever the
            // statement does with it.
            let explicit_not_null = matches!(spec, Some(ParameterSpec::Named { not_null: true, .. }));

            // Priority 2: the compared column's name. Priority 3: a fallback.
            let has_column = compared_column.is_some();
            let name = name
                .or_else(|| compared_column.map(|compared| compared.column.clone()))
                .unwrap_or_else(|| format!("param_{}", position));

            // Only a name the author wrote puts a parameter in a group
            // (`param_group`): one taken from a column (`product__name`, of
            // a view with column groups) is kept flat. It is the same name
            // in Rust either way.
            let name = if inferred {
                name.split('_').filter(|part| !part.is_empty()).join("_")
            } else {
                name
            };

            // (Kept from the original behavior: with neither a spec nor a
            // compared column, a parameter gets no default handling.)
            let has_default = has_default && (spec.is_some() || has_column);

            // A field of a row group is an array the caller never sees: what
            // can be NULL is the field in one row, an element. The array
            // itself is always sent.
            //
            // It may be NULL on the grounds a parameter may: the statement
            // expects it to be (`coalesce`, `IS NULL`, `nullif`), or writes
            // it only to columns that accept NULL.
            if row_fields.contains(&position) {
                let written_nullable = element_targets.get(&position).is_some_and(|t| {
                    !t.columns.is_empty() && t.columns.iter().all(|c| self.column_allows_null(c))
                });
                let inferred_nullable = written_nullable || element_contexts.contains(&position);
                if report && explicit_nullable && inferred_nullable {
                    self.diagnostics.redundant_nullable(&format!("query {query_name}"), &name);
                }
                if report && explicit_not_null && !inferred_nullable {
                    self.diagnostics.redundant_not_null(&format!("query {query_name}"), &name);
                }
                param_info.push(ParamInfo {
                    name,
                    nullable: false,
                    inferred_type,
                    has_default: false,
                    row_field: Some(RowField {
                        nullable: !explicit_not_null && (explicit_nullable || inferred_nullable),
                    }),
                });
                inferred_name.push(inferred);
                continue;
            }

            if report && explicit_nullable && nullable {
                self.diagnostics.redundant_nullable(&format!("query {query_name}"), &name);
            }
            if report && explicit_not_null && !nullable {
                self.diagnostics.redundant_not_null(&format!("query {query_name}"), &name);
            }

            param_info.push(ParamInfo {
                name,
                nullable: !explicit_not_null && (explicit_nullable || nullable),
                inferred_type,
                // A required parameter is always sent: DEFAULT never stands in.
                has_default: has_default && !explicit_not_null,
                row_field: None,
            });
            inferred_name.push(inferred);
        }

        // Two parameters compared with the same column (`a > $1 AND a < $2`,
        // `a IN ($1, $2)`) would both be named after it. Names the author
        // wrote are kept; inferred duplicates get their position appended.
        let mut used: std::collections::HashSet<String> = param_info
            .iter()
            .zip(&inferred_name)
            .filter(|(_, inferred)| !**inferred)
            .map(|(info, _)| info.name.clone())
            .collect();
        for (i, info) in param_info.iter_mut().enumerate() {
            if !inferred_name[i] {
                continue;
            }
            if used.contains(&info.name) {
                let mut candidate = format!("{}_{}", info.name, i + 1);
                while used.contains(&candidate) {
                    candidate.push('_');
                }
                info.name = candidate;
            }
            used.insert(info.name.clone());
        }

        param_info
    }

    /// The parameters that are passed, everywhere they appear, straight to an
    /// argument of a known function whose default is NULL: `f(p_note => $1)`
    /// with `p_note text default null`. The function's author has said the
    /// argument may be NULL, and passing NULL is the same as leaving it out.
    ///
    /// Not for an overloaded name, which does not say whose arguments these
    /// are; nor for a parameter inside an expression (`f(lower($1))`).
    fn params_for_null_default_args(
        &self,
        parse_result: &pg_query::ParseResult,
    ) -> std::collections::HashSet<usize> {
        let fn_index = self.fn_index;
        // How often each parameter appears at all, and as such an argument.
        let mut occurrences: HashMap<usize, usize> = HashMap::new();
        let mut accepted: HashMap<usize, usize> = HashMap::new();

        walk_statements(parse_result, &mut |node| match node {
            N::ParamRef(p) => *occurrences.entry(p.number as usize).or_default() += 1,
            N::FuncCall(call) => {
                let Some(function) = call_graph::call_target(&call.funcname)
                    .and_then(|target| fn_index.resolve_unique(&target))
                else {
                    return;
                };
                for (i, arg) in call.args.iter().enumerate() {
                    // `name => value`, or by position.
                    let (declared, value) = match &arg.node {
                        Some(N::NamedArgExpr(named)) => (
                            function.args.iter().find(|a| a.name == named.name),
                            named.arg.as_deref(),
                        ),
                        _ => (function.args.get(i), Some(arg)),
                    };
                    let position = value.and_then(extract_param_position);
                    if let (Some(declared), Some(position)) = (declared, position) {
                        if declared.default_is_null {
                            *accepted.entry(position).or_default() += 1;
                        }
                    }
                }
            }
            _ => {}
        });

        accepted
            .into_iter()
            .filter(|(position, count)| occurrences.get(position) == Some(count))
            .map(|(position, _)| position)
            .collect()
    }

    /// The relation a written-to column belongs to.
    fn target_rel(&self, column: &TargetColumn) -> Option<&PgRel> {
        self.rel_index
            .resolve(column.schema.as_deref(), &column.table)
    }

    /// Check if a column has a DEFAULT constraint.
    fn column_has_default(&self, column: &TargetColumn) -> bool {
        self.target_rel(column).is_some_and(|rel| {
            rel.constraints.iter().any(
                |c| matches!(c, Constraint::Default(d) if d.column.as_str() == column.column),
            )
        })
    }

    /// Check if a column accepts NULL (has no NOT NULL constraint).
    /// Conservative: if the table can't be found, assume it does not.
    fn column_allows_null(&self, column: &TargetColumn) -> bool {
        self.target_rel(column).is_some_and(|rel| {
            !rel.constraints.iter().any(
                |c| matches!(c, Constraint::NotNull(n) if n.column.as_str() == column.column),
            )
        })
    }

}

/// The target relation of a top-level INSERT / UPDATE / DELETE / MERGE.
fn dml_target(ast: &pg_query::ParseResult) -> Option<&pb::RangeVar> {
    match first_stmt(&ast.protobuf)? {
        N::InsertStmt(stmt) => stmt.relation.as_ref(),
        N::UpdateStmt(stmt) => stmt.relation.as_ref(),
        N::DeleteStmt(stmt) => stmt.relation.as_ref(),
        N::MergeStmt(stmt) => stmt.relation.as_ref(),
        _ => None,
    }
}

/// A column a parameter is compared with: `col = $N`, `$N = col`,
/// `col IN ($N, ...)`, `col = ANY($N)`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ComparedColumn {
    /// Table name or alias the column was qualified with, if any
    qualifier: Option<String>,
    column: String,
    /// `location` of the `ColumnRef`, which identifies it in the statement's
    /// analysis.
    location: i32,
    /// Whether the parameter has the column's type. False for
    /// `col = ANY($N)`, where the parameter is an array of it.
    same_type: bool,
}

/// A column a parameter is written to.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TargetColumn {
    /// Schema the target table was qualified with, if any
    schema: Option<String>,
    table: String,
    column: String,
}

/// Where a parameter is written: `INSERT ... VALUES ($N)`,
/// `INSERT ... SELECT $N`, `UPDATE ... SET col = $N`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ParamTargets {
    columns: Vec<TargetColumn>,
    /// Whether the parameter can be swapped for the keyword `DEFAULT`: every
    /// place it appears in the statement is a bare VALUES item or SET value.
    /// (`SELECT DEFAULT`, `DEFAULT::int` and `WHERE x = DEFAULT` are errors.)
    default_capable: bool,
}

/// The group a parameter name puts it in: `touches` for `touches__gclid`.
/// The name is split at its first `__`, as result columns are.
pub(crate) fn param_group(name: &str) -> Option<&str> {
    name.split_once("__")
        .filter(|(group, field)| !group.is_empty() && !field.is_empty())
        .map(|(group, _)| group)
}

/// The parameters that are fields of a row group: those of a group
/// (`:touches__visitor_id`, `:touches__gclid`) whose every parameter is an
/// argument of one `unnest(...)` call. That call is where Postgres reads the
/// arrays side by side as rows, so the group is rows to the caller as well.
/// A parameter may be used elsewhere in the statement too.
///
/// A group that is not all in one such call is an ordinary nested struct.
fn row_group_params(
    parse_result: &pg_query::ParseResult,
    specs: &[ParameterSpec],
) -> std::collections::HashSet<usize> {
    let mut groups: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for spec in specs {
        if let ParameterSpec::Named { name, position, .. } = spec {
            if let Some(group) = param_group(name) {
                groups.entry(group).or_default().push(*position);
            }
        }
    }
    if groups.is_empty() {
        return Default::default();
    }

    // The parameters each `unnest` call is given directly.
    let mut calls: Vec<Vec<usize>> = Vec::new();
    walk_statements(parse_result, &mut |node| {
        if let N::FuncCall(call) = node {
            if is_unnest(&call.funcname) {
                calls.push(call.args.iter().filter_map(extract_param_position).collect());
            }
        }
    });

    groups
        .into_values()
        .filter(|fields| calls.iter().any(|call| fields.iter().all(|p| call.contains(p))))
        .flatten()
        .collect()
}

/// Whether a function name is the builtin `unnest`.
fn is_unnest(funcname: &[pb::Node]) -> bool {
    let name: Vec<&str> = funcname
        .iter()
        .filter_map(|part| match &part.node {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect();
    matches!(name.as_slice(), ["unnest"] | ["pg_catalog", "unnest"])
}

/// Extract ParamRef position from a node (handles TypeCast wrapping)
fn extract_param_position(node: &pb::Node) -> Option<usize> {
    match &node.node {
        Some(N::ParamRef(p)) => Some(p.number as usize),
        Some(N::TypeCast(tc)) => tc.arg.as_ref().and_then(|a| extract_param_position(a)),
        _ => None,
    }
}

/// For each parameter with an explicit cast written directly on it
/// (`$N::text`, also inside a further cast: `$N::text::citext`), the name of
/// the type it is cast to, as written (`["text"]`, `["public", "email"]`).
/// When a parameter is cast in several places, the first in the query text
/// wins; Postgres itself rejects casts that disagree.
fn param_casts(parse_result: &pg_query::ParseResult) -> HashMap<usize, Vec<String>> {
    // position -> (location of the cast, type name)
    let mut found: HashMap<usize, (i32, Vec<String>)> = HashMap::new();
    walk_statements(parse_result, &mut |node| {
        let N::TypeCast(type_cast) = node else { return };
        let Some(N::ParamRef(param)) = type_cast.arg.as_ref().and_then(|a| a.node.as_ref()) else {
            return;
        };
        let Some(type_name) = &type_cast.type_name else { return };
        // An array cast (`$N::text[]`) names the element type; whatever that
        // is, the parameter is not a value of it.
        let names: Vec<String> = if type_name.array_bounds.is_empty() {
            ast::names(&type_name.names).into_iter().map(str::to_string).collect()
        } else {
            Vec::new()
        };
        let position = param.number as usize;
        match found.get(&position) {
            Some((existing, _)) if *existing <= type_cast.location => {}
            _ => {
                found.insert(position, (type_cast.location, names));
            }
        }
    });
    found.into_iter().map(|(position, (_, names))| (position, names)).collect()
}

/// A cast written directly on a parameter, `$N::type`, as text to cut out.
struct ParamCast {
    position: usize,
    /// `::type` in the statement text.
    range: std::ops::Range<usize>,
    /// The type as written, `text[]`.
    type_text: String,
}

/// The `$N::type` casts of a statement that [`QueryIntrospector::warn_redundant_casts`]
/// may try to remove, in the order they are written. Leaves out `cast($N as
/// type)`, casts with a type modifier, casts to a domain or an array of one,
/// and type names of more than one word (`double precision`).
fn removable_param_casts(
    parse_result: &pg_query::ParseResult,
    sql: &str,
    domain_index: &crate::domain_index::DomainIndex,
) -> Vec<ParamCast> {
    let mut casts = Vec::new();
    walk_statements(parse_result, &mut |node| {
        let N::TypeCast(type_cast) = node else { return };
        let Some(N::ParamRef(param)) = type_cast.arg.as_ref().and_then(|a| a.node.as_ref()) else {
            return;
        };
        let Some(type_name) = &type_cast.type_name else { return };
        if !type_name.typmods.is_empty() || type_name.pct_type || type_name.setof {
            return;
        }
        let names = ast::names(&type_name.names);
        if domain_index.resolve(&names).is_some() {
            return;
        }
        let Ok(start) = usize::try_from(type_cast.location) else { return };
        let Some(end) = type_cast_end(sql, start) else { return };
        casts.push(ParamCast {
            position: param.number as usize,
            type_text: sql[start + 2..end].trim().to_string(),
            range: start..end,
        });
    });
    casts.sort_by_key(|cast| cast.range.start);
    casts.dedup_by_key(|cast| cast.range.start);
    casts
}

/// The types Postgres gives the call arguments `sites` of `sql` (as
/// `(call, arg)`, see [`crate::json_shape::JsonShape::Unresolved`]), for
/// those it can be asked about; `sql` has `param_count` parameters of its
/// own. See [`QueryIntrospector::resolve_json_types`] for how.
pub(crate) fn probe_json_types(
    client: &mut Client,
    sql: &str,
    param_count: usize,
    sites: Vec<(i32, usize)>,
) -> HashMap<(i32, usize), OID> {
    let mut resolved: HashMap<(i32, usize), OID> = HashMap::new();
    if sites.is_empty() {
        return resolved;
    }
    let tokens = scan_tokens(sql);
    let mut spans: Vec<((i32, usize), std::ops::Range<usize>)> = sites
        .into_iter()
        .filter_map(|(call, arg)| {
            let span = call_argument_span(sql, &tokens, usize::try_from(call).ok()?, arg)?;
            // What is wrapped must be an expression by itself.
            pg_query::parse(&format!("SELECT {}", &sql[span.clone()])).ok()?;
            Some(((call, arg), span))
        })
        .collect();
    // Rewritten from the end of the text. Of two arguments one inside the
    // other, only the inner one is asked about.
    spans.sort_by_key(|(_, span)| std::cmp::Reverse(span.start));
    let mut outer_start = usize::MAX;
    spans.retain(|(_, span)| {
        let disjoint = span.end <= outer_start;
        if disjoint {
            outer_start = span.start;
        }
        disjoint
    });

    let mut probe = |spans: &[((i32, usize), std::ops::Range<usize>)]| -> Option<Vec<OID>> {
        let mut candidate = sql.to_string();
        for (i, (_, span)) in spans.iter().enumerate() {
            candidate.insert_str(span.end, &format!(", ${})", param_count + i + 1));
            candidate.insert_str(span.start, "coalesce(");
        }
        let stmt = client.prepare(&candidate).ok()?;
        let types: Vec<OID> = stmt.params().iter().skip(param_count).map(|t| t.oid()).collect();
        (types.len() == spans.len()).then_some(types)
    };
    match probe(&spans) {
        Some(types) => resolved.extend(spans.iter().map(|(site, _)| *site).zip(types)),
        None if spans.len() > 1 => {
            for span in &spans {
                if let Some(types) = probe(std::slice::from_ref(span)) {
                    resolved.insert(span.0, types[0]);
                }
            }
        }
        None => {}
    }
    resolved
}

/// The tokens of `sql` as byte ranges, comments left out.
fn scan_tokens(sql: &str) -> Vec<std::ops::Range<usize>> {
    use pg_query::protobuf::Token;
    let Ok(scanned) = pg_query::scan(sql) else {
        return Vec::new();
    };
    scanned
        .tokens
        .iter()
        .filter(|t| !matches!(t.token(), Token::SqlComment | Token::CComment))
        .filter_map(|t| Some(usize::try_from(t.start).ok()?..usize::try_from(t.end).ok()?))
        .collect()
}

/// Where argument `arg` of the function call that starts at byte `call` is
/// written: from its first token to its last. An aggregate's `DISTINCT` and
/// `ORDER BY` are not part of an argument. `None` if the text there does not
/// read as a call with that many arguments.
fn call_argument_span(
    sql: &str,
    tokens: &[std::ops::Range<usize>],
    call: usize,
    arg: usize,
) -> Option<std::ops::Range<usize>> {
    let text = |token: &std::ops::Range<usize>| sql.get(token.clone()).unwrap_or_default();
    let mut at = tokens.iter().position(|t| t.start == call)?;
    // The (qualified) function name, up to its parenthesis.
    let open = tokens[at..].iter().take(6).position(|t| text(t) == "(")?;
    at += open + 1;
    if matches!(text(tokens.get(at)?).to_ascii_lowercase().as_str(), "distinct" | "all") {
        at += 1;
    }

    let mut depth = 0usize;
    let mut current = 0usize;
    let mut span: Option<std::ops::Range<usize>> = None;
    for token in &tokens[at..] {
        let word = text(token);
        if depth == 0 {
            let ends_argument =
                matches!(word, ")" | ",") || word.eq_ignore_ascii_case("order");
            if ends_argument {
                if current == arg {
                    return span;
                }
                if word != "," {
                    return None;
                }
                current += 1;
                continue;
            }
        }
        match word {
            "(" | "[" => depth += 1,
            ")" | "]" => depth = depth.checked_sub(1)?,
            _ => {}
        }
        if current == arg {
            span = Some(match span {
                Some(span) => span.start..token.end,
                None => token.clone(),
            });
        }
    }
    None
}

/// Where the `::type` starting at `start` ends: after a (qualified, possibly
/// quoted) one-word type name and any `[]`. `None` if `start` is not at `::`.
fn type_cast_end(sql: &str, start: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if !sql.get(start..)?.starts_with("::") {
        return None;
    }
    let mut at = start + 2;
    while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
        at += 1;
    }
    loop {
        if bytes.get(at) == Some(&b'"') {
            at += 1 + sql.get(at + 1..)?.find('"')? + 1;
        } else {
            let word = at;
            while bytes
                .get(at)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
            {
                at += 1;
            }
            if at == word {
                return None;
            }
        }
        if bytes.get(at) == Some(&b'.') {
            at += 1;
        } else {
            break;
        }
    }
    while bytes.get(at) == Some(&b'[') {
        at += 1 + sql.get(at..)?.find(']')?;
    }
    Some(at)
}

/// A comparison operator: `=`, `<>`, `!=`, `<`, `>`, `<=`, `>=`.
fn is_comparison_op(name: &[pb::Node]) -> bool {
    match name.last().and_then(|n| n.node.as_ref()) {
        Some(N::String(s)) => {
            !s.sval.is_empty() && s.sval.chars().all(|c| matches!(c, '=' | '<' | '>' | '!'))
        }
        _ => false,
    }
}

/// A plain column reference as (qualifier, column, location).
fn plain_column_ref(node: &pb::Node) -> Option<(Option<String>, String, i32)> {
    let Some(N::ColumnRef(col_ref)) = &node.node else {
        return None;
    };
    match ast::column_fields(node)?.as_slice() {
        [column] => Some((None, (*column).to_string(), col_ref.location)),
        [.., qualifier, column] => Some((
            Some((*qualifier).to_string()),
            (*column).to_string(),
            col_ref.location,
        )),
        [] => None,
    }
}

/// For each parameter, the column it is compared with, found on the AST:
/// `col = $N` and `$N = col` (any comparison operator, the parameter
/// optionally cast), `col IN ($N, ...)`, and `col = ANY($N)`.
///
/// When a parameter is compared with several columns, the first comparison in
/// the query text wins.
fn compared_columns(parse_result: &pg_query::ParseResult) -> HashMap<usize, ComparedColumn> {
    // position -> (location of the comparison, column)
    let mut found: HashMap<usize, (i32, ComparedColumn)> = HashMap::new();
    let mut record = |position: usize, location: i32, column: ComparedColumn| {
        match found.get(&position) {
            Some((existing, _)) if *existing <= location => {}
            _ => {
                found.insert(position, (location, column));
            }
        }
    };

    walk_statements(parse_result, &mut |node| {
        let N::AExpr(a_expr) = node else { return };
        let (Some(lexpr), Some(rexpr)) = (a_expr.lexpr.as_deref(), a_expr.rexpr.as_deref()) else {
            return;
        };
        let column = |side: &pb::Node, same_type: bool| {
            plain_column_ref(side).map(|(qualifier, column, location)| ComparedColumn {
                qualifier,
                column,
                location,
                same_type,
            })
        };
        match a_expr.kind() {
            pb::AExprKind::AexprOp if is_comparison_op(&a_expr.name) => {
                for (column_side, param_side) in [(lexpr, rexpr), (rexpr, lexpr)] {
                    if let (Some(column), Some(position)) =
                        (column(column_side, true), extract_param_position(param_side))
                    {
                        record(position, a_expr.location, column);
                    }
                }
            }
            pb::AExprKind::AexprIn => {
                if let (Some(column), Some(N::List(list))) = (column(lexpr, true), &rexpr.node) {
                    for position in list.items.iter().filter_map(extract_param_position) {
                        record(position, a_expr.location, column.clone());
                    }
                }
            }
            pb::AExprKind::AexprOpAny if is_comparison_op(&a_expr.name) => {
                if let (Some(column), Some(position)) =
                    (column(lexpr, false), extract_param_position(rexpr))
                {
                    record(position, a_expr.location, column);
                }
            }
            _ => {}
        }
    });

    found
        .into_iter()
        .map(|(position, (_, column))| (position, column))
        .collect()
}

/// For INSERT/UPDATE statements anywhere in the query (including in CTEs),
/// the columns each parameter is written to.
///
/// - `INSERT INTO t (a, b) VALUES ($1, $2), ($3, $4)`: every row.
/// - `INSERT INTO t (a, b) SELECT $1, $2 ...`: the select list, by position.
/// - `UPDATE t SET a = $1`, and the same in `ON CONFLICT DO UPDATE SET`.
fn extract_param_targets(parse_result: &pg_query::ParseResult) -> HashMap<usize, ParamTargets> {
    written_columns(parse_result, &extract_param_position)
}

/// The columns each parameter's elements are written to, for the array
/// parameters a statement reads with `unnest` in FROM: `insert into t (a)
/// select u.a from unnest($1) as u(a)` writes the elements of `$1` to `t.a`.
/// The value written is a reference to the unnested column, with or without
/// casts, however many CTEs and subqueries it has come through; or the
/// columns of `select * from unnest(...)` in order.
fn extract_element_targets(
    parse_result: &pg_query::ParseResult,
    analysis: &StatementAnalysis,
) -> HashMap<usize, ParamTargets> {
    let mut targets = written_columns(parse_result, &|value| element_param(value, analysis));

    walk_statements(parse_result, &mut |node| {
        let N::InsertStmt(insert) = node else { return };
        let Some(relation) = &insert.relation else { return };
        let Some(N::SelectStmt(select)) = insert.select_stmt.as_deref().and_then(|s| s.node.as_ref())
        else {
            return;
        };
        let star = match select.target_list.as_slice() {
            [target] => matches!(
                &target.node,
                Some(N::ResTarget(t)) if t.indirection.is_empty()
                    && t.val.as_deref().is_some_and(|v| match &v.node {
                        // `*` alone, not `u.*`
                        Some(N::ColumnRef(c)) => c.fields.len() == 1 && ast::is_star(v),
                        _ => false,
                    })
            ),
            _ => false,
        };
        let [from] = select.from_clause.as_slice() else { return };
        let Some(N::RangeFunction(range_fn)) = &from.node else { return };
        let [function] = range_fn.functions.as_slice() else { return };
        // One function of a `ROWS FROM` list: [call, column definitions].
        let call = match &function.node {
            Some(N::List(list)) => list.items.first().and_then(|item| match &item.node {
                Some(N::FuncCall(call)) => Some(call),
                _ => None,
            }),
            _ => None,
        };
        let Some(call) = call.filter(|call| is_unnest(&call.funcname)) else { return };
        if !star || select.op() != pb::SetOperation::SetopNone || range_fn.ordinality {
            return;
        }
        let columns = insert.cols.iter().filter_map(|n| match &n.node {
            Some(N::ResTarget(t)) => Some(t.name.as_str()),
            _ => None,
        });
        for (arg, column) in call.args.iter().zip(columns) {
            if let Some(position) = extract_param_position(arg) {
                let column = TargetColumn {
                    schema: (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
                    table: relation.relname.clone(),
                    column: column.to_string(),
                };
                let columns = &mut targets.entry(position).or_default().columns;
                if !columns.contains(&column) {
                    columns.push(column);
                }
            }
        }
    });
    targets
}

/// The array parameter `node` reads an element of: a reference to a column
/// that `unnest` made of the parameter, with or without casts.
fn element_param(node: &pb::Node, analysis: &StatementAnalysis) -> Option<usize> {
    match node.node.as_ref()? {
        N::ColumnRef(column) => analysis
            .column_ref_source(column.location)?
            .array_param_number(),
        N::TypeCast(cast) => element_param(cast.arg.as_deref()?, analysis),
        _ => None,
    }
}

/// The array parameters whose elements the statement expects to be NULL
/// sometimes: it tests one with `IS [NOT] NULL` or gives it a fallback with
/// `coalesce` or `nullif`, as [`infer_parameter_nullability_from_ast`] has it
/// for a parameter itself.
fn element_null_contexts(
    parse_result: &pg_query::ParseResult,
    analysis: &StatementAnalysis,
) -> std::collections::HashSet<usize> {
    fn mark(node: &pb::Node, analysis: &StatementAnalysis, found: &mut std::collections::HashSet<usize>) {
        if let Some(position) = element_param(node, analysis) {
            found.insert(position);
        } else if let Some(N::AExpr(expr)) = &node.node {
            for side in [&expr.lexpr, &expr.rexpr].into_iter().flatten() {
                mark(side, analysis, found);
            }
        }
    }

    let mut found = std::collections::HashSet::new();
    walk_statements(parse_result, &mut |node| match node {
        N::CoalesceExpr(coalesce) => {
            for arg in coalesce.args.iter().take(coalesce.args.len().saturating_sub(1)) {
                mark(arg, analysis, &mut found);
            }
        }
        N::NullTest(null_test) => {
            if let Some(arg) = &null_test.arg {
                mark(arg, analysis, &mut found);
            }
        }
        N::AExpr(expr) if expr.kind() == pb::AExprKind::AexprNullif => {
            if let Some(first) = &expr.lexpr {
                mark(first, analysis, &mut found);
            }
        }
        _ => {}
    });
    found
}

/// The columns each parameter is written to by INSERT and UPDATE, where
/// `value_param` says which parameter a written value is.
fn written_columns(
    parse_result: &pg_query::ParseResult,
    value_param: &dyn Fn(&pb::Node) -> Option<usize>,
) -> HashMap<usize, ParamTargets> {
    // (position, column, whether this occurrence may become DEFAULT)
    let mut writes: Vec<(usize, TargetColumn, bool)> = Vec::new();
    // How often each parameter appears in the statement at all.
    let mut occurrences: HashMap<usize, usize> = HashMap::new();

    let mut record = |value: &pb::Node, relation: &pb::RangeVar, column: &str, in_values: bool| {
        if let Some(position) = value_param(value) {
            let bare = matches!(value.node, Some(N::ParamRef(_)));
            writes.push((
                position,
                TargetColumn {
                    schema: (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
                    table: relation.relname.clone(),
                    column: column.to_string(),
                },
                in_values && bare,
            ));
        }
    };
    // `SET col = value` items; `col[1] = ...` and `col.field = ...` write
    // part of the column, and `(a, b) = (...)` is not a plain value.
    let record_set_list =
        |target_list: &[pb::Node], relation: &pb::RangeVar, record: &mut dyn FnMut(&pb::Node, &pb::RangeVar, &str, bool)| {
            for target in target_list {
                if let Some(N::ResTarget(res_target)) = &target.node {
                    if res_target.name.is_empty() || !res_target.indirection.is_empty() {
                        continue;
                    }
                    if let Some(value) = &res_target.val {
                        record(value, relation, &res_target.name, true);
                    }
                }
            }
        };

    walk_statements(parse_result, &mut |node| match node {
        N::ParamRef(p) => *occurrences.entry(p.number as usize).or_default() += 1,
        N::InsertStmt(insert) => {
            let Some(relation) = &insert.relation else { return };

            if let Some(on_conflict) = &insert.on_conflict_clause {
                record_set_list(&on_conflict.target_list, relation, &mut record);
            }

            // Without an explicit column list, parameters can't be mapped to columns
            let columns: Vec<&str> = insert
                .cols
                .iter()
                .filter_map(|n| match &n.node {
                    Some(N::ResTarget(t)) => Some(t.name.as_str()),
                    _ => None,
                })
                .collect();
            let Some(N::SelectStmt(select)) =
                insert.select_stmt.as_deref().and_then(|s| s.node.as_ref())
            else {
                return;
            };

            if !select.values_lists.is_empty() {
                // VALUES: every row maps onto the column list
                for row in &select.values_lists {
                    if let Some(N::List(list)) = &row.node {
                        for (item, column) in list.items.iter().zip(&columns) {
                            record(item, relation, column, true);
                        }
                    }
                }
            } else if select.op() == pb::SetOperation::SetopNone {
                // INSERT ... SELECT: the select list maps onto the column
                // list -- unless a `*` makes the positions unknowable.
                let values: Option<Vec<&pb::Node>> = select
                    .target_list
                    .iter()
                    .map(|target| match &target.node {
                        Some(N::ResTarget(t)) => t.val.as_deref().filter(|v| !ast::is_star(v)),
                        _ => None,
                    })
                    .collect();
                for (value, column) in values.iter().flatten().zip(&columns) {
                    record(value, relation, column, false);
                }
            }
        }
        N::UpdateStmt(update) => {
            if let Some(relation) = &update.relation {
                record_set_list(&update.target_list, relation, &mut record);
            }
        }
        _ => {}
    });

    let mut result: HashMap<usize, ParamTargets> = HashMap::new();
    let mut capable_occurrences: HashMap<usize, usize> = HashMap::new();
    for (position, column, capable) in writes {
        let targets = result.entry(position).or_default();
        if !targets.columns.contains(&column) {
            targets.columns.push(column);
        }
        if capable {
            *capable_occurrences.entry(position).or_default() += 1;
        }
    }
    for (position, targets) in &mut result {
        targets.default_capable = capable_occurrences.get(position).copied().unwrap_or(0)
            == occurrences.get(position).copied().unwrap_or(0);
    }
    result
}

/// Infer parameter nullability from SQL expression context.
/// Parameters are considered nullable when they appear in contexts that expect NULL values:
/// - Any argument but the last of COALESCE($N, fallback) - COALESCE exists to handle NULL
/// - Argument of IS NULL / IS NOT NULL tests
/// - NULLIF($N, value) - first argument may be NULL
///
/// These are found anywhere in the statement: CTEs, subqueries, ON CONFLICT,
/// RETURNING, ORDER BY / LIMIT, FILTER, and so on.
fn infer_parameter_nullability_from_ast(
    parse_result: Option<&pg_query::ParseResult>,
    param_count: usize,
) -> Vec<bool> {
    let mut nullable = vec![false; param_count];
    let Some(parse_result) = parse_result else {
        return nullable;
    };
    walk_statements(parse_result, &mut |node| match node {
        N::CoalesceExpr(coalesce) => {
            // All arguments to COALESCE except the last are expected to potentially be NULL
            // (if they couldn't be NULL, there'd be no need for the fallback)
            for arg in coalesce.args.iter().take(coalesce.args.len().saturating_sub(1)) {
                mark_params_nullable_in_expr(arg, &mut nullable);
            }
        }
        N::NullTest(null_test) => {
            // Parameter in IS NULL / IS NOT NULL should be nullable
            if let Some(arg) = &null_test.arg {
                mark_params_nullable_in_expr(arg, &mut nullable);
            }
        }
        // `NULLIF(a, b)` parses as an operator expression, not a function call.
        N::AExpr(a_expr) if a_expr.kind() == pb::AExprKind::AexprNullif => {
            if let Some(first_arg) = &a_expr.lexpr {
                mark_params_nullable_in_expr(first_arg, &mut nullable);
            }
        }
        _ => {}
    });
    nullable
}

/// Mark any ParamRef nodes in this expression as nullable
fn mark_params_nullable_in_expr(node: &pb::Node, nullable: &mut [bool]) {
    match &node.node {
        Some(N::ParamRef(param)) => {
            let idx = param.number as usize;
            if idx > 0 && idx <= nullable.len() {
                log::debug!(
                    "[PARAM-NULLABILITY] Marking parameter ${} as nullable from expression context",
                    idx
                );
                nullable[idx - 1] = true;
            }
        }
        Some(N::TypeCast(type_cast)) => {
            // Handle casted parameters like $1::text
            if let Some(arg) = &type_cast.arg {
                mark_params_nullable_in_expr(arg, nullable);
            }
        }
        Some(N::AExpr(aexpr)) => {
            // Handle expressions containing parameters
            if let Some(lexpr) = &aexpr.lexpr {
                mark_params_nullable_in_expr(lexpr, nullable);
            }
            if let Some(rexpr) = &aexpr.rexpr {
                mark_params_nullable_in_expr(rexpr, nullable);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_constraint::{DefaultConstraint, NotNullConstraint};
    use crate::pg_rel::PgRelKind;
    use ustr::ustr;

    fn parse(sql: &str) -> pg_query::ParseResult {
        pg_query::parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A table whose columns are given as (name, type oid, not null, has default).
    fn table(oid: OID, schema: &str, name: &str, cols: &[(&str, OID, bool, bool)]) -> PgRel {
        let mut constraints = Vec::new();
        for (col, _, not_null, has_default) in cols {
            if *not_null {
                constraints.push(Constraint::NotNull(NotNullConstraint {
                    name: ustr(&format!("{name}_{col}_not_null")),
                    column: ustr(col),
                }));
            }
            if *has_default {
                constraints.push(Constraint::Default(DefaultConstraint {
                    name: ustr(&format!("{name}_{col}_default")),
                    column: ustr(col),
                }));
            }
        }
        PgRel {
            oid,
            id: PgId::new(Some(ustr(schema)), ustr(name)),
            kind: PgRelKind::Table,
            constraints,
            columns: cols.iter().map(|(c, ..)| ustr(c)).collect(),
            column_types: cols.iter().map(|(_, t, ..)| *t).collect(),
        }
    }

    const INT: OID = 23;
    const TEXT: OID = 25;
    /// Stand-in for a domain over text.
    const EMAIL: OID = 90001;

    fn test_rel_index() -> RelIndex {
        let mut index = RelIndex::default();
        for rel in [
            table(
                1,
                "public",
                "users",
                &[
                    ("id", INT, true, true),
                    ("email", EMAIL, true, false),
                    ("name", TEXT, true, false),
                    ("bio", TEXT, false, false),
                    ("status", TEXT, true, true),
                ],
            ),
            table(
                2,
                "public",
                "teams",
                &[("id", INT, true, true), ("name", TEXT, false, false), ("slug", TEXT, false, false)],
            ),
            // Same name in two schemas, with opposite nullability and a
            // `code` column of different types.
            table(
                3,
                "core",
                "widget",
                &[("id", INT, true, false), ("label", TEXT, true, false), ("code", INT, true, false)],
            ),
            table(
                4,
                "audit",
                "widget",
                &[("id", INT, false, false), ("label", TEXT, false, false), ("code", TEXT, false, false)],
            ),
            // Shares `email` with `users`, as plain text.
            table(
                5,
                "public",
                "invites",
                &[("id", INT, true, true), ("team_id", INT, true, false), ("email", TEXT, false, false)],
            ),
        ] {
            index.insert(rel.oid, rel);
        }
        index
    }

    struct Fixture {
        rel_index: RelIndex,
        cache: crate::view_nullability::ViewNullabilityCache,
        domains: crate::domain_index::DomainIndex,
        composites: crate::composite_index::CompositeIndex,
        functions: FunctionIndex,
        triggers: TriggerIndex,
        diagnostics: Diagnostics,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_search_path(&["public"])
        }

        fn with_search_path(search_path: &[&str]) -> Self {
            Self {
                rel_index: test_rel_index().with_search_path(search_path),
                cache: Default::default(),
                domains: crate::domain_index::DomainIndex::empty(),
                composites: Default::default(),
                functions: FunctionIndex::default(),
                triggers: TriggerIndex::default(),
                diagnostics: Diagnostics::default(),
            }
        }

        fn with_functions(mut self, fns: impl IntoIterator<Item = crate::pg_fn::PgFn>) -> Self {
            self.functions = FunctionIndex::from_fns(fns);
            self
        }

        fn introspector(&self) -> QueryIntrospector<'_> {
            QueryIntrospector::new(
                &self.rel_index,
                &self.cache,
                &self.triggers,
                &self.domains,
                &self.composites,
                &self.functions,
                None,
                &self.diagnostics,
            )
        }
    }

    fn nullable_params(sql: &str, count: usize) -> Vec<bool> {
        infer_parameter_nullability_from_ast(Some(&parse(sql)), count)
    }

    #[test]
    fn nullif_and_coalesce_mark_params_nullable() {
        // Both parse as dedicated nodes, never as FuncCall.
        assert_eq!(nullable_params("SELECT nullif($1, '')", 1), vec![true]);
        assert_eq!(nullable_params("SELECT nullif($1::text, $2)", 2), vec![true, false]);
        assert_eq!(nullable_params("SELECT coalesce($1, $2, $3)", 3), vec![true, true, false]);
        assert_eq!(nullable_params("SELECT coalesce($1::int + 1, 0)", 1), vec![true]);
        assert_eq!(nullable_params("SELECT $1 IS NULL, $2::int IS NOT NULL, $3", 3), vec![true, true, false]);
        // A function call does not imply anything.
        assert_eq!(nullable_params("SELECT lower($1), greatest($2, 1)", 2), vec![false, false]);
    }

    #[test]
    fn param_nullability_is_found_in_every_clause() {
        for sql in [
            // WITH on each statement kind
            "WITH c AS (SELECT coalesce($1, 1)) SELECT * FROM c",
            "WITH c AS (SELECT coalesce($1, 1)) INSERT INTO t (a) SELECT * FROM c",
            "WITH c AS (SELECT coalesce($1, 1)) UPDATE t SET a = 1",
            "WITH c AS (SELECT coalesce($1, 1)) DELETE FROM t",
            // A data-modifying CTE
            "WITH c AS (UPDATE t SET a = coalesce($1, a) RETURNING a) SELECT * FROM c",
            // INSERT
            "INSERT INTO t (a) VALUES (coalesce($1, 2))",
            "INSERT INTO t (a) VALUES (1), (coalesce($1, 2))",
            "INSERT INTO t (a) SELECT coalesce($1, 2)",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = coalesce($1, 2)",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2 WHERE $1 IS NULL",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) WHERE coalesce($1, true) DO NOTHING",
            "INSERT INTO t (a) VALUES (1) RETURNING coalesce($1, a)",
            // UPDATE
            "UPDATE t SET a = coalesce($1, a)",
            "UPDATE t SET a = 1 FROM (SELECT coalesce($1, 1) AS x) u WHERE t.a = u.x",
            "UPDATE t SET a = 1 FROM u WHERE coalesce($1, true)",
            "UPDATE t SET a = 1 RETURNING nullif($1, a)",
            // DELETE
            "DELETE FROM t USING (SELECT coalesce($1, 1) AS x) u WHERE t.a = u.x",
            "DELETE FROM t WHERE $1 IS NULL OR a = $1",
            "DELETE FROM t RETURNING coalesce($1, a)",
            // SELECT clauses
            "SELECT a FROM t ORDER BY coalesce($1, a)",
            "SELECT a FROM t LIMIT coalesce($1, 10)",
            "SELECT a FROM t OFFSET coalesce($1, 0)",
            "SELECT a FROM t GROUP BY a HAVING coalesce($1, true)",
            "SELECT DISTINCT ON (coalesce($1, a)) a FROM t",
            "SELECT count(*) FILTER (WHERE $1 IS NULL OR a = $1) FROM t",
            "SELECT array_agg(a ORDER BY coalesce($1, a)) FROM t",
            "SELECT sum(a) OVER (PARTITION BY coalesce($1, a)) FROM t",
            "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY coalesce($1, a))",
            "SELECT 1 UNION ALL SELECT coalesce($1, 2)",
            "SELECT * FROM t JOIN u ON coalesce($1, true)",
            "SELECT * FROM (VALUES (coalesce($1, 1))) v",
            "SELECT * FROM t WHERE a IN (SELECT coalesce($1, 1))",
            "SELECT * FROM t WHERE EXISTS (SELECT 1 WHERE $1 IS NULL)",
            // Expression forms
            "SELECT greatest(coalesce($1, 1), 2)",
            "SELECT least(1, nullif($1, 0))",
            "SELECT ROW(coalesce($1, 1), 2)",
            "SELECT ARRAY[coalesce($1, 1), 2]",
            "SELECT (ARRAY[1, 2])[coalesce($1, 1)]",
            "SELECT CASE WHEN $1 IS NULL THEN 1 ELSE 2 END",
            "SELECT f(x => coalesce($1, 1))",
            "SELECT (coalesce($1, 1))::text",
            "SELECT a FROM t WHERE b = ANY(coalesce($1, '{}'))",
            // Functions in FROM
            "SELECT * FROM generate_series(1, coalesce($1, 10))",
            "SELECT * FROM ROWS FROM (generate_series(1, coalesce($1, 10))) x",
            "SELECT * FROM t, LATERAL unnest(coalesce($1, t.tags)) u",
        ] {
            assert_eq!(nullable_params(sql, 1), vec![true], "{sql}");
        }
    }

    fn targets(sql: &str) -> HashMap<usize, ParamTargets> {
        extract_param_targets(&parse(sql))
    }

    fn target_columns(sql: &str, position: usize) -> Vec<String> {
        targets(sql)
            .get(&position)
            .map(|t| t.columns.iter().map(|c| c.column.clone()).collect())
            .unwrap_or_default()
    }

    #[test]
    fn insert_param_targets_cover_every_values_row() {
        let sql = "INSERT INTO users (name, bio) VALUES ($1, $2), ($3, $4::text), ('x', $5)";
        assert_eq!(target_columns(sql, 1), vec!["name"]);
        assert_eq!(target_columns(sql, 2), vec!["bio"]);
        assert_eq!(target_columns(sql, 3), vec!["name"]);
        assert_eq!(target_columns(sql, 4), vec!["bio"]);
        assert_eq!(target_columns(sql, 5), vec!["bio"]);

        let t = targets(sql);
        assert!(t[&1].default_capable);
        // `DEFAULT::text` is not valid SQL.
        assert!(!t[&4].default_capable);
    }

    #[test]
    fn insert_select_param_targets() {
        let sql = "INSERT INTO core.widget (id, label) SELECT $1, $2::text FROM users WHERE id = $3";
        let t = targets(sql);
        assert_eq!(
            t[&1].columns,
            vec![TargetColumn {
                schema: Some("core".into()),
                table: "widget".into(),
                column: "id".into()
            }]
        );
        assert_eq!(target_columns(sql, 2), vec!["label"]);
        assert!(!t.contains_key(&3));
        // `SELECT DEFAULT` is not valid SQL.
        assert!(!t[&1].default_capable);

        // A star makes the positions unknowable.
        assert!(targets("INSERT INTO users (name, bio) SELECT u.*, $1 FROM users u").is_empty());
        // No column list, no mapping.
        assert!(targets("INSERT INTO users VALUES ($1, $2)").is_empty());
    }

    #[test]
    fn update_and_upsert_param_targets() {
        let sql = "INSERT INTO users (email, name) VALUES ($1, $2) \
                   ON CONFLICT (email) DO UPDATE SET name = $2, bio = $3";
        assert_eq!(target_columns(sql, 2), vec!["name"]);
        assert_eq!(target_columns(sql, 3), vec!["bio"]);
        // $2 is a bare VALUES item and a bare SET value: DEFAULT works in both.
        assert!(targets(sql)[&2].default_capable);

        let sql = "WITH up AS (UPDATE users SET bio = $1, tags[1] = $2 WHERE id = $3 RETURNING id) \
                   SELECT * FROM up";
        assert_eq!(target_columns(sql, 1), vec!["bio"]);
        // A subscripted assignment writes an element, not the column.
        assert!(target_columns(sql, 2).is_empty());
        assert!(target_columns(sql, 3).is_empty());

        // Used again outside a VALUES/SET position: DEFAULT would break it.
        let sql = "UPDATE users SET bio = $1 WHERE bio IS DISTINCT FROM $1";
        assert!(!targets(sql)[&1].default_capable);
    }

    fn compared(sql: &str) -> HashMap<usize, (Option<String>, String, bool)> {
        compared_columns(&parse(sql))
            .into_iter()
            .map(|(pos, c)| (pos, (c.qualifier, c.column, c.same_type)))
            .collect()
    }

    #[test]
    fn compared_columns_come_from_the_ast() {
        let c = compared(
            "SELECT * FROM users u WHERE u.id = $1 AND $2 = name AND bio > $3::text \
             AND status IN ($4, $5) AND u.email = ANY($6) AND lower(name) = $7",
        );
        assert_eq!(c[&1], (Some("u".into()), "id".into(), true));
        assert_eq!(c[&2], (None, "name".into(), true));
        assert_eq!(c[&3], (None, "bio".into(), true));
        assert_eq!(c[&4], (None, "status".into(), true));
        assert_eq!(c[&5], (None, "status".into(), true));
        // An array of the column's type, not the column's type.
        assert_eq!(c[&6], (Some("u".into()), "email".into(), false));
        // Compared with an expression, not a column.
        assert!(!c.contains_key(&7));
    }

    #[test]
    fn compared_columns_ignore_text_that_only_looks_like_a_comparison() {
        // The old text search found `$1` inside `$10`, in string literals and
        // in comments, then read whatever word preceded it.
        let c = compared(
            "SELECT 'id = $2' AS note /* name = $3 */ FROM users \
             WHERE a = $10 AND b = $1 -- c = $4\n AND d::text = $5 AND e = f($6)",
        );
        assert_eq!(c[&10], (None, "a".into(), true));
        assert_eq!(c[&1], (None, "b".into(), true));
        for position in [2, 3, 4, 5, 6] {
            assert!(!c.contains_key(&position), "${position}");
        }
    }

    #[test]
    fn first_comparison_in_the_text_wins() {
        let c = compared("SELECT * FROM users WHERE name = $1 OR email = $1");
        assert_eq!(c[&1].1, "name");
        let c = compared("SELECT * FROM users WHERE id IN (SELECT id FROM teams WHERE slug = $1) AND name = $1");
        assert_eq!(c[&1].1, "slug");
    }

    fn param_info(sql: &str, specs: &[ParameterSpec], count: usize) -> Vec<(String, bool, Option<OID>, bool)> {
        param_info_in(&Fixture::new(), sql, specs, count)
    }

    fn param_info_in(
        fixture: &Fixture,
        sql: &str,
        specs: &[ParameterSpec],
        count: usize,
    ) -> Vec<(String, bool, Option<OID>, bool)> {
        let ast = parse(sql);
        let introspector = fixture.introspector();
        let analysis = introspector.analyze_statement("test", &ast);
        introspector
            .determine_parameter_info("test", specs, Some(&ast), analysis.as_ref(), count, true)
            .into_iter()
            .map(|p| (p.name, p.nullable, p.inferred_type, p.has_default))
            .collect()
    }

    /// For a query written with `:name` parameters under the comment lines
    /// `header`: each parameter's name and, for a field of a row group,
    /// whether a row may hold NULL there.
    fn row_fields_with(header: &str, sql: &str) -> Vec<(String, Option<bool>)> {
        annotated_params(header, sql)
            .into_iter()
            .map(|(name, nullable, field)| {
                // The array itself is never optional.
                assert!(field.is_none() || !nullable, "{name}");
                (name, field)
            })
            .collect()
    }

    /// For a query written with `:name` parameters under the comment lines
    /// `header`: each parameter's name, whether it is optional, and what
    /// `row_fields_with` says of it.
    fn annotated_params(header: &str, sql: &str) -> Vec<(String, bool, Option<bool>)> {
        let parsed = crate::sql_parser::SqlParser::new()
            .parse_content(
                &format!("-- name: q :exec\n{header}{sql};\n"),
                std::path::PathBuf::from("q.sql"),
            )
            .unwrap()
            .remove(0);
        let ast = parse(&parsed.postgres_sql);
        let fixture = Fixture::new();
        let introspector = fixture.introspector();
        let analysis = introspector.analyze_statement("q", &ast);
        introspector
            .determine_parameter_info(
                "q",
                &parsed.parameters,
                Some(&ast),
                analysis.as_ref(),
                parsed.parameters.len(),
                true,
            )
            .into_iter()
            .map(|p| (p.name, p.nullable, p.row_field.map(|field| field.nullable)))
            .collect()
    }

    #[test]
    fn not_null_makes_a_parameter_required() {
        // users: bio is nullable, id and status have defaults.
        let sql = "insert into users (id, name, bio) values (:id, :name, coalesce(:bio, :fallback))";
        let optional = |header: &str| -> Vec<bool> {
            annotated_params(header, sql).into_iter().map(|(_, nullable, _)| nullable).collect()
        };
        // id: DEFAULT can stand in; bio: has a fallback; the fallback itself: required.
        assert_eq!(optional(""), vec![true, false, true, false]);
        assert_eq!(optional("-- @pgrpc_not_null(id)\n"), vec![false, false, true, false]);
        assert_eq!(optional("-- @pgrpc_not_null(id, bio)\n"), vec![false, false, false, false]);

        // A field of a row group, inferred optional from the column it is written to.
        let rows = "insert into users (id, name, bio) select * \
                    from unnest(:u__id::int[], :u__name::text[], :u__bio::text[])";
        assert_eq!(row_fields(rows), vec![Some(false), Some(false), Some(true)]);
        let fields: Vec<_> = row_fields_with("-- @pgrpc_not_null(u__bio)\n", rows)
            .into_iter()
            .map(|(_, field)| field)
            .collect();
        assert_eq!(fields, vec![Some(false), Some(false), Some(false)]);
    }

    fn row_fields(sql: &str) -> Vec<Option<bool>> {
        row_fields_with("", sql).into_iter().map(|(_, field)| field).collect()
    }

    #[test]
    fn a_group_read_by_one_unnest_is_rows() {
        // Every parameter of the group in one call.
        assert_eq!(
            row_fields("select * from unnest(:t__a::int[], :t__b::text[]), teams where id = :id"),
            vec![Some(false), Some(false), None]
        );
        assert_eq!(
            row_fields("select pg_catalog.unnest(:only__a::int[])"),
            vec![Some(false)]
        );
        // Used elsewhere as well, and next to an array of no group.
        assert_eq!(
            row_fields(
                "select * from unnest(:t__a::int[], :other::int[], :t__b::text[]) \
                 where :t__a::int[] is not null"
            ),
            vec![Some(false), None, Some(false)]
        );
        // Two groups, each in a call of its own.
        assert_eq!(
            row_fields(
                "select * from unnest(:t__a::int[], :t__b::int[]) x, unnest(:u__a::int[]) y"
            ),
            vec![Some(false), Some(false), Some(false)]
        );
    }

    #[test]
    fn a_group_that_no_single_unnest_reads_is_not_rows() {
        // Two calls: nothing says the arrays are as long as each other.
        assert_eq!(
            row_fields("select * from unnest(:t__a::int[]) x, unnest(:t__b::int[]) y"),
            vec![None, None]
        );
        // One of the group is used some other way.
        assert_eq!(
            row_fields("select * from unnest(:t__a::int[]) x where x = any(:t__b::int[])"),
            vec![None, None]
        );
        assert_eq!(
            row_fields("select * from unnest(array_append(:t__a::int[], 1), :t__b::int[])"),
            vec![None, None]
        );
        // No group: the name has to have both halves.
        assert_eq!(
            row_fields("select * from unnest(:a::int[], :b__::int[], :__c::int[])"),
            vec![None, None, None]
        );
        // Some other function.
        assert_eq!(row_fields("select cardinality(:t__a::int[])"), vec![None]);
    }

    #[test]
    fn a_row_field_is_optional_when_only_written_to_nullable_columns() {
        // users: id and name NOT NULL, bio nullable.
        let unnest = "unnest(:u__id::int[], :u__name::text[], :u__bio::text[])";
        let expected = vec![Some(false), Some(false), Some(true)];

        assert_eq!(
            row_fields(&format!(
                "insert into users (id, name, bio) select t.id, t.name, t.bio \
                 from {unnest} as t(id, name, bio)"
            )),
            expected
        );
        // `*` of the call alone is its arrays in order.
        assert_eq!(
            row_fields(&format!("insert into users (id, name, bio) select * from {unnest}")),
            expected
        );
        // Through a CTE and a subquery, renamed and cast on the way.
        assert_eq!(
            row_fields(&format!(
                "with input as (select * from {unnest} as t(id, name, bio)) \
                 insert into users (id, name, bio) \
                 select s.id, s.label, s.about::text \
                 from (select i.id, i.name as label, i.bio as about from input i) s"
            )),
            expected
        );
        // UPDATE ... FROM; `id` is only compared.
        assert_eq!(
            row_fields(&format!(
                "update users set name = t.name, bio = t.bio from {unnest} as t(id, name, bio) \
                 where users.id = t.id"
            )),
            expected
        );
        // A NOT NULL column among the columns written.
        assert_eq!(
            row_fields(&format!(
                "insert into users (id, name, bio) select t.id, t.bio, t.bio \
                 from {unnest} as t(id, name, bio)"
            )),
            vec![Some(false), Some(false), Some(false)]
        );
        // An expression is a value of its own.
        assert_eq!(
            row_fields(&format!(
                "insert into users (id, name, bio) select t.id, t.name, lower(t.bio) \
                 from {unnest} as t(id, name, bio)"
            )),
            vec![Some(false), Some(false), Some(false)]
        );
        // `*` with anything else in FROM says nothing of positions.
        assert_eq!(
            row_fields(&format!(
                "insert into users (id, name, bio) select * from {unnest} with ordinality"
            )),
            vec![Some(false), Some(false), Some(false)]
        );
    }

    #[test]
    fn a_row_field_is_optional_when_the_statement_expects_null() {
        assert_eq!(
            row_fields(
                "insert into users (id, name, bio) \
                 select t.id, coalesce(t.name, 'none'), nullif(t.bio, '') \
                 from unnest(:u__id::int[], :u__name::text[], :u__bio::text[], :u__flag::bool[]) \
                        as t(id, name, bio, flag) \
                 where t.flag is not null"
            ),
            vec![Some(false), Some(true), Some(true), Some(true)]
        );
    }

    #[test]
    fn an_inferred_name_is_never_a_group() {
        let info = param_info(
            "select * from (select id as owner__id from users) u where owner__id = $1",
            &[],
            1,
        );
        assert_eq!(info[0].0, "owner_id");
    }

    #[test]
    fn an_annotation_makes_a_row_field_optional() {
        let fields = row_fields_with(
            "-- @pgrpc_nullable(u__name)\n",
            "select * from users join unnest(:u__id::int[], :u__name::text[]) as t(id, name) \
             on users.id = t.id",
        );
        assert_eq!(
            fields,
            vec![("u__id".to_string(), Some(false)), ("u__name".to_string(), Some(true))]
        );
    }

    /// The type each parameter takes from the column it is compared with.
    fn param_types(sql: &str, count: usize) -> Vec<Option<OID>> {
        param_info(sql, &[], count).into_iter().map(|i| i.2).collect()
    }

    /// A parameter compared with a column inside a CTE or subquery binds to
    /// the column that name means *there* — never to a same-named column of
    /// a table in the outer query.
    #[test]
    fn compared_columns_resolve_in_the_scope_they_are_written_in() {
        // `email` is `invites.email` (text), not the outer `users.email`.
        assert_eq!(
            param_types("SELECT * FROM users WHERE id IN (SELECT id FROM invites WHERE email = $1)", 1),
            [Some(TEXT)]
        );
        assert_eq!(
            param_types(
                "WITH i AS (SELECT team_id FROM invites WHERE email = $1) \
                 SELECT * FROM users u JOIN i ON i.team_id = u.id WHERE u.email = $2",
                2
            ),
            [Some(TEXT), Some(EMAIL)]
        );
        assert_eq!(
            param_types(
                "SELECT * FROM users u, LATERAL (SELECT 1 FROM invites i WHERE i.email = $1 AND i.id = u.id) x",
                1
            ),
            [Some(TEXT)]
        );
        assert_eq!(
            param_types("SELECT * FROM users u JOIN (SELECT * FROM invites WHERE email = $1) i ON i.id = u.id", 1),
            [Some(TEXT)]
        );
        // The inner query's own table wins over the outer one...
        assert_eq!(
            param_types(
                "SELECT 1 FROM invites i WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = i.id AND email = $1)",
                1
            ),
            [Some(EMAIL)]
        );
        // ...and a name the inner query does not have is a correlated
        // reference to the outer one.
        assert_eq!(
            param_types(
                "SELECT 1 FROM users u WHERE EXISTS (SELECT 1 FROM teams t WHERE t.id = u.id AND email = $1 AND u.bio = $2)",
                2
            ),
            [Some(EMAIL), Some(TEXT)]
        );
        // A scalar subquery in the target list, and one in a join condition.
        assert_eq!(
            param_types("SELECT (SELECT count(*) FROM invites WHERE email = $1) FROM users", 1),
            [Some(TEXT)]
        );
        assert_eq!(
            param_types(
                "SELECT 1 FROM users u JOIN teams t ON t.id = (SELECT team_id FROM invites WHERE email = $1)",
                1
            ),
            [Some(TEXT)]
        );
        // Set-operation arms are scopes of their own.
        assert_eq!(
            param_types(
                "SELECT id FROM users WHERE email = $1 UNION ALL SELECT id FROM invites WHERE email = $2",
                2
            ),
            [Some(EMAIL), Some(TEXT)]
        );
    }

    #[test]
    fn compared_columns_resolve_through_ctes_and_subqueries() {
        // A CTE column that is a plain column keeps that column's type.
        assert_eq!(
            param_types("WITH c AS (SELECT email AS e FROM users) SELECT 1 FROM c WHERE e = $1", 1),
            [Some(EMAIL)]
        );
        assert_eq!(
            param_types("SELECT 1 FROM (SELECT email FROM users) s WHERE s.email = $1", 1),
            [Some(EMAIL)]
        );
        // A computed one has no column behind it.
        assert_eq!(
            param_types("WITH c AS (SELECT lower(email) AS e FROM users) SELECT 1 FROM c WHERE e = $1", 1),
            [None]
        );
        // A CTE named like a table is not that table.
        let info = param_info("WITH users AS (SELECT 'x'::text AS email) SELECT 1 FROM users WHERE email = $1", &[], 1);
        assert_eq!(info[0], ("email".to_string(), false, None, false));
        // Unresolvable relation: named after the column, no type.
        let info = param_info("SELECT 1 FROM nowhere WHERE email = $1", &[], 1);
        assert_eq!(info[0], ("email".to_string(), false, None, false));
    }

    #[test]
    fn compared_columns_resolve_in_dml() {
        assert_eq!(
            param_types("UPDATE users SET bio = $1 WHERE email = $2", 2),
            [None, Some(EMAIL)]
        );
        assert_eq!(
            param_types("UPDATE users u SET bio = i.email FROM invites i WHERE i.email = $1 AND u.email = $2", 2),
            [Some(TEXT), Some(EMAIL)]
        );
        // Both `users` and `invites` have `email`: ambiguous, no type.
        assert_eq!(
            param_types("UPDATE users u SET bio = 'x' FROM invites i WHERE email = $1", 1),
            [None]
        );
        assert_eq!(
            param_types("DELETE FROM users u USING invites i WHERE i.email = $1 AND u.email = $2", 2),
            [Some(TEXT), Some(EMAIL)]
        );
        // INSERT ... SELECT: the SELECT's tables, not the target.
        assert_eq!(
            param_types("INSERT INTO users (name) SELECT email FROM invites WHERE email = $1", 1),
            [Some(TEXT)]
        );
        assert_eq!(
            param_types(
                "INSERT INTO users (id, email) VALUES (1, 'a') \
                 ON CONFLICT (id) DO UPDATE SET bio = 'x' WHERE users.email = $1 AND excluded.email = $2",
                2
            ),
            [Some(EMAIL), Some(EMAIL)]
        );
        // A data-modifying CTE.
        assert_eq!(
            param_types(
                "WITH gone AS (DELETE FROM invites WHERE email = $1 RETURNING email, team_id) \
                 SELECT 1 FROM users u JOIN gone g ON g.team_id = u.id WHERE g.email = $2 AND u.email = $3",
                3
            ),
            [Some(TEXT), Some(TEXT), Some(EMAIL)]
        );
        assert_eq!(
            param_types(
                "MERGE INTO users u USING invites i ON i.id = u.id AND i.email = $1 \
                 WHEN MATCHED AND u.email = $2 THEN DELETE",
                2
            ),
            [Some(TEXT), Some(EMAIL)]
        );
    }

    #[test]
    fn compared_columns_follow_the_search_path() {
        let sql = "SELECT 1 FROM widget WHERE code = $1";
        let types = |path: &[&str], sql: &str| -> Option<OID> {
            param_info_in(&Fixture::with_search_path(path), sql, &[], 1)[0].2
        };
        assert_eq!(types(&["core", "audit"], sql), Some(INT));
        assert_eq!(types(&["audit", "core"], sql), Some(TEXT));
        // Not on the path: unresolved, however unique the column.
        assert_eq!(types(&["public"], sql), None);
        assert_eq!(types(&["public"], "SELECT 1 FROM audit.widget WHERE code = $1"), Some(TEXT));
    }

    #[test]
    fn parameter_names_and_types_from_compared_columns() {
        let info = param_info(
            "SELECT * FROM users u WHERE u.email = $1 AND bio = $2 AND u.email = ANY($3)",
            &[],
            3,
        );
        // The column's declared (domain) type, not the base type.
        assert_eq!(info[0], ("email".to_string(), false, Some(EMAIL), false));
        assert_eq!(info[1], ("bio".to_string(), false, Some(TEXT), false));
        // Named after the column, but an array: no type taken from it.
        assert_eq!(info[2], ("email_3".to_string(), false, None, false));
    }

    #[test]
    fn removable_casts_are_the_plain_ones_written_on_a_parameter() {
        let sql = "select $1::int, $2::text[], $3::pg_catalog.int8, cast($4 as int), \
                   $5::numeric(10, 2), $6::double precision, lower($7)::text, $8::text::\"char\"";
        let ast = parse(sql);
        let domains = crate::domain_index::DomainIndex::default();
        let casts: Vec<(usize, String)> = removable_param_casts(&ast, sql, &domains)
            .into_iter()
            .map(|cast| {
                assert_eq!(&sql[cast.range.start..cast.range.start + 2], "::");
                (cast.position, cast.type_text)
            })
            .collect();
        assert_eq!(
            casts,
            [
                (1, "int".to_string()),
                (2, "text[]".to_string()),
                (3, "pg_catalog.int8".to_string()),
                // Only the first word: what is left does not parse, so it is never reported.
                (6, "double".to_string()),
                (8, "text".to_string()),
            ]
        );
    }

    #[test]
    fn an_explicit_cast_on_a_parameter_decides_its_type() {
        // Compared with the `email` domain column, but the author said text:
        // no type is taken from the column (the name still is).
        let info = param_info("SELECT * FROM users u WHERE u.email = $1::text", &[], 1);
        assert_eq!(info[0].0, "email");
        assert_eq!(info[0].2, None);

        // The cast need not be at the comparison, and an outer cast does not
        // change what the parameter itself is.
        let sql = "SELECT * FROM users u WHERE ($1::text IS NULL OR u.email = $1::text::citext)";
        assert_eq!(param_types(sql, 1), vec![None]);
        let sql = "SELECT * FROM users u WHERE ($1::text IS NULL OR u.email = $1)";
        assert_eq!(param_types(sql, 1), vec![None]);

        // Without a cast the column's declared type is used, as before.
        assert_eq!(param_types("SELECT * FROM users u WHERE u.email = $1", 1), vec![Some(EMAIL)]);
    }

    #[test]
    fn inferred_parameter_names_are_made_distinct() {
        let info = param_info("SELECT * FROM users WHERE id > $1 AND id < $2 AND id IN ($3, $4)", &[], 4);
        let names: Vec<&str> = info.iter().map(|i| i.0.as_str()).collect();
        assert_eq!(names, vec!["id", "id_2", "id_3", "id_4"]);

        // A name the author wrote is never renamed; the inferred one yields.
        let specs = [ParameterSpec::Named {
            name: "id".to_string(),
            position: 2,
            nullable: false,
            not_null: false,
        }];
        let info = param_info("SELECT * FROM users WHERE id > $1 AND name = $2", &specs, 2);
        let names: Vec<&str> = info.iter().map(|i| i.0.as_str()).collect();
        assert_eq!(names, vec!["id_1", "id"]);
    }

    #[test]
    fn ambiguous_unqualified_column_gets_a_name_but_no_type() {
        // Both `users` and `teams` have `name`.
        let info = param_info("SELECT 1 FROM users u JOIN teams t ON t.id = u.id WHERE name = $1", &[], 1);
        assert_eq!(info[0], ("name".to_string(), false, None, false));
    }

    #[test]
    fn insert_param_nullability_and_defaults() {
        // id: NOT NULL DEFAULT; name: NOT NULL; bio: nullable; status: NOT NULL DEFAULT
        let specs: Vec<ParameterSpec> = (1..=8)
            .map(|position| ParameterSpec::Positional { position })
            .collect();
        let info = param_info(
            "INSERT INTO users (id, name, bio, status) VALUES ($1, $2, $3, $4), ($5, $6, $7, $8::text)",
            &specs,
            8,
        );
        let flags: Vec<(bool, bool)> = info.iter().map(|i| (i.1, i.3)).collect();
        assert_eq!(
            flags,
            vec![
                (true, true),   // id: DEFAULT can stand in
                (false, false), // name: required
                (true, false),  // bio: nullable column
                (true, true),   // status
                // The second row is mapped too.
                (true, true),
                (false, false),
                (true, false),
                // Cast: DEFAULT can't stand in, and the column is NOT NULL.
                (false, false),
            ]
        );
    }

    #[test]
    fn insert_select_params_are_never_default_eligible() {
        let specs: Vec<ParameterSpec> = (1..=3)
            .map(|position| ParameterSpec::Positional { position })
            .collect();
        let info = param_info("INSERT INTO users (id, name, bio) SELECT $1, $2, $3", &specs, 3);
        let flags: Vec<(bool, bool)> = info.iter().map(|i| (i.1, i.3)).collect();
        // id is NOT NULL: without DEFAULT, NULL would violate it.
        assert_eq!(flags, vec![(false, false), (false, false), (true, false)]);
    }

    #[test]
    fn param_written_to_several_columns_needs_all_of_them_nullable() {
        let specs = [ParameterSpec::Positional { position: 1 }];
        let info = param_info("INSERT INTO users (name, bio) VALUES ($1, $1)", &specs, 1);
        assert!(!info[0].1, "name is NOT NULL");
        let info = param_info("INSERT INTO teams (name, slug) VALUES ($1, $1)", &specs, 1);
        assert!(info[0].1);
    }

    #[test]
    fn write_targets_resolve_by_schema() {
        let specs = [ParameterSpec::Positional { position: 1 }];
        // audit.widget.label is nullable, core.widget.label is not.
        assert!(param_info("INSERT INTO audit.widget (label) VALUES ($1)", &specs, 1)[0].1);
        assert!(!param_info("INSERT INTO core.widget (label) VALUES ($1)", &specs, 1)[0].1);
        // Unqualified and on no schema of the search path: assume nothing.
        assert!(!param_info("INSERT INTO widget (label) VALUES ($1)", &specs, 1)[0].1);
        assert!(!param_info("UPDATE widget SET label = $1", &specs, 1)[0].1);

        // Unqualified: the first schema on the search path that has it.
        let audit_first = Fixture::with_search_path(&["audit", "core"]);
        let core_first = Fixture::with_search_path(&["core", "audit"]);
        for sql in ["INSERT INTO widget (label) VALUES ($1)", "UPDATE widget SET label = $1"] {
            assert!(param_info_in(&audit_first, sql, &specs, 1)[0].1, "{sql}");
            assert!(!param_info_in(&core_first, sql, &specs, 1)[0].1, "{sql}");
        }
    }

    /// Result columns of `sql` as (name, nullable, type), given the names the
    /// prepared statement would report; every column is reported as `text`.
    fn result_columns(sql: &str, names: &[&str]) -> Vec<(String, bool, OID)> {
        result_columns_in(&Fixture::new(), sql, names)
    }

    fn result_columns_in(fixture: &Fixture, sql: &str, names: &[&str]) -> Vec<(String, bool, OID)> {
        let columns: Vec<QueryColumn> = names
            .iter()
            .map(|name| QueryColumn {
                name: name.to_string(),
                type_oid: TEXT,
                nullable: true,
                nullable_due_to_join: false,
                json: None,
            })
            .collect();
        let ast = parse(sql);
        let introspector = fixture.introspector();
        let analysis = introspector.analyze_statement("test", &ast);
        introspector
            .refine_columns("test", Some(&ast), analysis.as_ref(), columns)
            .into_iter()
            .map(|c| (c.name, c.nullable, c.type_oid))
            .collect()
    }

    fn nullable_flags(columns: &[(String, bool, OID)]) -> Vec<bool> {
        columns.iter().map(|c| c.1).collect()
    }

    fn types(columns: &[(String, bool, OID)]) -> Vec<OID> {
        columns.iter().map(|c| c.2).collect()
    }

    #[test]
    fn returning_plain_target_columns_take_the_columns_nullability_and_type() {
        let cols = result_columns(
            "INSERT INTO users (email, name) VALUES ($1, $2) RETURNING id, email, bio, name AS display",
            &["id", "email", "bio", "display"],
        );
        assert_eq!(
            cols,
            vec![
                ("id".to_string(), false, INT),
                ("email".to_string(), false, EMAIL),
                ("bio".to_string(), true, TEXT),
                // Aliased: still the `name` column.
                ("display".to_string(), false, TEXT),
            ]
        );

        let cols = result_columns(
            "UPDATE users u SET bio = $1 RETURNING u.id, u.*",
            &["id", "id", "email", "name", "bio", "status"],
        );
        assert_eq!(nullable_flags(&cols), vec![false, false, false, false, true, false]);
        assert_eq!(types(&cols), vec![INT, INT, EMAIL, TEXT, TEXT, TEXT]);

        let cols = result_columns(
            "DELETE FROM users WHERE id = $1 RETURNING *",
            &["id", "email", "name", "bio", "status"],
        );
        assert_eq!(nullable_flags(&cols), vec![false, false, false, true, false]);
        assert_eq!(types(&cols), vec![INT, EMAIL, TEXT, TEXT, TEXT]);

        let cols = result_columns(
            "MERGE INTO users u USING invites i ON i.id = u.id WHEN MATCHED THEN DELETE \
             RETURNING u.email, i.email AS invite_email",
            &["email", "invite_email"],
        );
        assert_eq!(cols[0], ("email".to_string(), false, EMAIL));
        assert!(cols[1].1);
    }

    #[test]
    fn where_proves_the_columns_it_can_only_be_true_for_not_null() {
        let nullable = |sql: &str, names: &[&str]| nullable_flags(&result_columns(sql, names));
        // A comparison is not true for a NULL operand, through strict
        // functions and casts.
        assert_eq!(
            nullable("SELECT bio, lower(bio) AS key FROM users WHERE lower(bio) = any($1)", &["bio", "key"]),
            [false, false]
        );
        assert_eq!(nullable("SELECT t.name FROM teams t WHERE t.name > $1", &["name"]), [false]);
        assert_eq!(nullable("SELECT name FROM teams WHERE name::text LIKE $1", &["name"]), [false]);
        // Per table reference, and only what AND implies.
        assert_eq!(
            nullable(
                "SELECT a.name, b.name, a.slug FROM teams a JOIN teams b ON b.id = a.id WHERE a.name = b.slug",
                &["name", "name", "slug"]
            ),
            [false, true, true]
        );
        assert_eq!(nullable("SELECT name FROM teams WHERE name = $1 OR slug = $1", &["name"]), [true]);
        assert_eq!(nullable("SELECT name FROM teams WHERE coalesce(name, '') = $1", &["name"]), [true]);
        // An outer-joined table's columns are NULL in the rows the join adds.
        assert_eq!(
            nullable(
                "SELECT t.name FROM users u LEFT JOIN teams t ON t.id = u.id WHERE u.bio = $1",
                &["name"]
            ),
            [true]
        );
    }

    #[test]
    fn update_returning_keeps_what_where_says_of_the_columns_it_leaves_alone() {
        let sql = "UPDATE teams SET slug = $1 WHERE id = $2 AND name IS NOT NULL AND slug IS NOT NULL \
                   RETURNING name, slug";
        let nullable = |fixture: &Fixture| nullable_flags(&result_columns_in(fixture, sql, &["name", "slug"]));
        // `slug` is assigned: the row returned has the new value.
        assert_eq!(nullable(&Fixture::new()), [false, true]);

        // Rows of a FROM item are only read.
        let cols = result_columns(
            "UPDATE users SET bio = t.name FROM teams t WHERE t.id = users.id AND t.slug = $1 \
             RETURNING t.slug, t.name",
            &["slug", "name"],
        );
        assert_eq!(nullable_flags(&cols), [false, true]);

        // A BEFORE row trigger returns the row that is written, which may
        // differ from the one WHERE saw in any column.
        let trigger = |before_row, update_of: Option<&[&str]>| crate::trigger_index::Trigger {
            oid: 7,
            events: vec![crate::trigger_index::TriggerEvent::Update],
            update_of: update_of.map(|cols| cols.iter().map(|c| ustr(c)).collect()),
            before_row,
            function: crate::trigger_index::TriggerFunction {
                name: "f".into(),
                schema: "public".into(),
                exceptions: Vec::new(),
                rel_deps: Vec::new(),
                callees: Default::default(),
            },
        };
        let with_trigger = |t| Fixture {
            triggers: TriggerIndex::with_trigger(2, t),
            ..Fixture::new()
        };
        assert_eq!(nullable(&with_trigger(trigger(true, None))), [true, true]);
        assert_eq!(nullable(&with_trigger(trigger(true, Some(&["slug"])))), [true, true]);
        // One that does not fire for this statement, or fires after the write.
        assert_eq!(nullable(&with_trigger(trigger(true, Some(&["name"])))), [false, true]);
        assert_eq!(nullable(&with_trigger(trigger(false, None))), [false, true]);
    }

    #[test]
    fn update_returning_shows_an_assigned_column_as_the_expression_assigned_to_it() {
        let nullable = |fixture: &Fixture, sql: &str, cols: &[&str]| nullable_flags(&result_columns_in(fixture, sql, cols));
        let plain = Fixture::new();
        let coalesced = "UPDATE teams SET slug = coalesce(slug, 'none') WHERE id = $1 RETURNING slug";
        assert_eq!(nullable(&plain, coalesced, &["slug"]), [false]);
        assert_eq!(nullable(&plain, "UPDATE teams SET slug = $1 WHERE id = $2 RETURNING slug", &["slug"]), [true]);
        assert_eq!(nullable(&plain, "UPDATE teams SET slug = NULL WHERE id = $1 RETURNING slug", &["slug"]), [true]);
        // Writing part of a column says nothing about the rest of it.
        assert_eq!(nullable(&plain, "UPDATE teams SET slug[1] = 'a' WHERE id = $1 RETURNING slug", &["slug"]), [true]);

        // The expression reads the row WHERE selected, not the one written.
        let swapped = "UPDATE teams SET name = NULL, slug = name WHERE name IS NOT NULL RETURNING name, slug";
        assert_eq!(nullable(&plain, swapped, &["name", "slug"]), [true, false]);

        // A BEFORE row trigger may put anything in the row written.
        let before = Fixture {
            triggers: TriggerIndex::with_trigger(
                2,
                crate::trigger_index::Trigger {
                    oid: 7,
                    events: vec![crate::trigger_index::TriggerEvent::Update],
                    update_of: None,
                    before_row: true,
                    function: crate::trigger_index::TriggerFunction {
                        name: "f".into(),
                        schema: "public".into(),
                        exceptions: Vec::new(),
                        rel_deps: Vec::new(),
                        callees: Default::default(),
                    },
                },
            ),
            ..Fixture::new()
        };
        assert_eq!(nullable(&before, coalesced, &["slug"]), [true]);

        // A generated column is written whenever a column it reads is.
        let kept = "UPDATE teams SET name = $1 WHERE slug IS NOT NULL RETURNING slug";
        assert_eq!(nullable(&plain, kept, &["slug"]), [false]);
        let mut generated = Fixture::new();
        generated.rel_index.add_generated_column(2, "slug");
        assert_eq!(nullable(&generated, kept, &["slug"]), [true]);
    }

    #[test]
    fn returning_expressions_follow_the_expression_rules_not_their_names() {
        // Each output is *named* like a NOT NULL column of `users`, but none
        // of the first three is that column.
        let cols = result_columns(
            "UPDATE users SET bio = $1 FROM teams t WHERE t.id = users.id \
             RETURNING (SELECT max(id) FROM teams WHERE false) AS id, t.name, \
                       nullif(users.email, '') AS email, users.status, \
                       lower(users.email) AS name, t.id AS team_id",
            &["id", "name", "email", "status", "name", "team_id"],
        );
        assert_eq!(
            cols,
            vec![
                ("id".to_string(), true, TEXT),      // subquery
                ("name".to_string(), true, TEXT),    // teams.name, which is nullable
                ("email".to_string(), true, TEXT),   // expression: type as prepared
                ("status".to_string(), false, TEXT), // the target's own column
                // A strict function of a NOT NULL column; its type is its own.
                ("name".to_string(), false, TEXT),
                // A NOT NULL column of the FROM item, with its declared type.
                ("team_id".to_string(), false, INT),
            ]
        );

        // Once aliased, the bare table name is not the target's qualifier.
        let cols = result_columns("UPDATE users u SET bio = $1 FROM teams users RETURNING users.name", &["name"]);
        assert!(cols[0].1);
        // `old` / `new` (PostgreSQL 18) are not the target's name either.
        let cols = result_columns("UPDATE users SET bio = $1 RETURNING old.name", &["name"]);
        assert!(cols[0].1);
        // A column count that does not match the statement's: conclude nothing.
        let cols = result_columns("DELETE FROM users RETURNING *", &["id", "bio"]);
        assert_eq!(nullable_flags(&cols), vec![true, true]);
        assert_eq!(types(&cols), vec![TEXT, TEXT]);
    }

    #[test]
    fn returning_resolves_the_target_by_schema() {
        let insert = |target: &str| format!("INSERT INTO {target} (id, label) VALUES ($1, $2) RETURNING label, code");
        let cols = result_columns(&insert("core.widget"), &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (false, INT));
        let cols = result_columns(&insert("audit.widget"), &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (true, TEXT));
        // Unqualified and on no schema of the search path: nothing is known.
        let cols = result_columns(&insert("widget"), &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (true, TEXT));
        // Unqualified: the first schema on the search path that has it.
        let cols = result_columns_in(&Fixture::with_search_path(&["core", "audit"]), &insert("widget"), &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (false, INT));
        let cols = result_columns_in(&Fixture::with_search_path(&["audit", "core"]), &insert("widget"), &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (true, TEXT));
    }

    /// A result column that is a plain column reference takes the column's
    /// declared type, through aliases, CTEs, subqueries and `*`.
    #[test]
    fn select_columns_take_declared_types_through_ctes_and_subqueries() {
        let cols = result_columns(
            "SELECT u.email, u.email AS e, t.name, email::text AS cast_email, lower(u.email) AS lowered \
             FROM users u LEFT JOIN teams t ON t.id = u.id",
            &["email", "e", "name", "cast_email", "lowered"],
        );
        assert_eq!(types(&cols), vec![EMAIL, EMAIL, TEXT, TEXT, TEXT]);
        assert_eq!(nullable_flags(&cols), vec![false, false, true, false, false]);

        let cols = result_columns("SELECT * FROM users", &["id", "email", "name", "bio", "status"]);
        assert_eq!(types(&cols), vec![INT, EMAIL, TEXT, TEXT, TEXT]);
        let cols = result_columns(
            "SELECT t.*, u.* FROM users u JOIN teams t ON t.id = u.id",
            &["id", "name", "slug", "id", "email", "name", "bio", "status"],
        );
        assert_eq!(types(&cols), vec![INT, TEXT, TEXT, INT, EMAIL, TEXT, TEXT, TEXT]);

        let cols = result_columns(
            "WITH c AS (SELECT email, id AS user_id FROM users) SELECT email, user_id FROM c",
            &["email", "user_id"],
        );
        assert_eq!(types(&cols), vec![EMAIL, INT]);
        let cols = result_columns("SELECT s.email FROM (SELECT * FROM users) s", &["email"]);
        assert_eq!(types(&cols), vec![EMAIL]);
        let cols = result_columns(
            "SELECT (SELECT email FROM users LIMIT 1) AS email, e.email AS direct \
             FROM invites i, LATERAL (SELECT u.email FROM users u WHERE u.id = i.id) e",
            &["email", "direct"],
        );
        // A scalar subquery is an expression; the LATERAL column is a column.
        assert_eq!(types(&cols), vec![TEXT, EMAIL]);

        // A CTE named like a table is not that table.
        let cols = result_columns("WITH users AS (SELECT 'x'::text AS email) SELECT email FROM users", &["email"]);
        assert_eq!(cols, vec![("email".to_string(), false, TEXT)]);

        // Both arms the same column type: kept. Different: as prepared.
        let cols = result_columns("SELECT email FROM users UNION ALL SELECT email FROM users", &["email"]);
        assert_eq!(types(&cols), vec![EMAIL]);
        let cols = result_columns("SELECT email FROM users UNION ALL SELECT email FROM invites", &["email"]);
        assert_eq!(types(&cols), vec![TEXT]);

        // A USING column: its sides agree on `int`; unqualified `email` is
        // owned by both tables, so it is not resolved.
        let cols = result_columns("SELECT id FROM users JOIN invites USING (id)", &["id"]);
        assert_eq!(types(&cols), vec![INT]);
        let cols = result_columns("SELECT i.email, u.email FROM users u JOIN invites i USING (id)", &["email", "email"]);
        assert_eq!(types(&cols), vec![TEXT, EMAIL]);
    }

    #[test]
    fn select_columns_follow_the_search_path() {
        let sql = "SELECT label, code FROM widget";
        let cols = result_columns_in(&Fixture::with_search_path(&["core", "audit"]), sql, &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (false, INT));
        let cols = result_columns_in(&Fixture::with_search_path(&["audit", "core"]), sql, &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (true, TEXT));
        let cols = result_columns(sql, &["label", "code"]);
        assert_eq!((cols[0].1, cols[1].2), (true, TEXT));
    }

    /// A type OID standing for a domain: nothing the statement metadata
    /// (always `TEXT` in these tests) would report.
    const SLUG: OID = 9001;
    const REPORT_ROW: OID = 9002;

    fn function(oid: OID, name: &str, return_type_oid: OID) -> crate::pg_fn::PgFn {
        crate::pg_fn::PgFn {
            oid,
            schema: "public".to_string(),
            name: name.to_string(),
            args: vec![],
            out_args: vec![],
            return_type_oid,
            returns_set: false,
            is_strict: false,
            return_not_null: false,
            return_fields_not_null: Default::default(),
            return_json: None,
            return_json_rounds: 0,
            is_procedure: false,
            overloaded: false,
            definition: String::new(),
            language: "plpgsql".to_string(),
            comment: None,
            exceptions: vec![],
            rel_deps: vec![],
            callees: Default::default(),
        }
    }

    fn out_arg(name: &str, type_oid: OID, nullable: bool) -> crate::pg_fn::PgArg {
        crate::pg_fn::PgArg {
            name: name.to_string(),
            type_oid,
            has_default: false,
            default_is_null: false,
            nullable,
            nullable_due_to_join: false,
            json: None,
        }
    }

    /// An input argument, with a default when `default_is_null` is given.
    fn in_arg(name: &str, default_is_null: Option<bool>) -> crate::pg_fn::PgArg {
        crate::pg_fn::PgArg {
            has_default: default_is_null.is_some(),
            default_is_null: default_is_null == Some(true),
            ..out_arg(name, TEXT, false)
        }
    }

    #[test]
    fn a_parameter_passed_to_an_argument_defaulting_to_null_is_nullable() {
        let args = || vec![in_arg("p_sku", None), in_arg("p_by", Some(false)), in_arg("p_note", Some(true))];
        let fixture = Fixture::new().with_functions([
            crate::pg_fn::PgFn { args: args(), ..function(1, "restock", INT) },
            crate::pg_fn::PgFn { args: args(), overloaded: true, ..function(2, "twice", INT) },
            crate::pg_fn::PgFn { args: args(), is_procedure: true, ..function(3, "tally", 2278) },
        ]);
        let nullable = |sql: &str, count: usize| -> Vec<bool> {
            param_info_in(&fixture, sql, &[], count).into_iter().map(|i| i.1).collect()
        };

        // By name, in any order; only the argument whose default is NULL.
        assert_eq!(
            nullable("SELECT public.restock(p_note => $1, p_by => $2, p_sku => $3)", 3),
            vec![true, false, false]
        );
        // By position, mixed with names, cast, unqualified, in FROM, in CALL.
        assert_eq!(nullable("SELECT restock($1, $2, $3)", 3), vec![false, false, true]);
        assert_eq!(nullable("SELECT restock($1, p_note => $2::text)", 2), vec![false, true]);
        assert_eq!(nullable("SELECT * FROM restock($1, 1, $2)", 2), vec![false, true]);
        assert_eq!(nullable("CALL tally($1, 1, $2)", 2), vec![false, true]);
        assert_eq!(nullable("CALL tally(p_sku => $1, p_note => $2)", 2), vec![false, true]);
        assert_eq!(
            nullable("WITH r AS (SELECT restock('a', 1, $1) AS n) SELECT n FROM r", 1),
            vec![true]
        );

        // Inside an expression the argument is not the parameter.
        assert_eq!(nullable("SELECT restock('a', 1, lower($1))", 1), vec![false]);
        // Used somewhere else as well, where NULL is not known to be fine.
        assert_eq!(
            nullable("SELECT restock('a', 1, $1) FROM widget WHERE name = $1", 1),
            vec![false]
        );
        assert_eq!(nullable("SELECT restock($1, 1, $1)", 1), vec![false]);
        // Twice, both times to such an argument.
        assert_eq!(nullable("SELECT restock('a', 1, $1), restock('b', 1, $1)", 1), vec![true]);
        // An overloaded name, an unknown function, no such argument.
        assert_eq!(nullable("SELECT twice('a', 1, $1)", 1), vec![false]);
        assert_eq!(nullable("SELECT nope('a', 1, $1)", 1), vec![false]);
        assert_eq!(nullable("SELECT restock('a', 1, 'n', $1)", 1), vec![false]);
        assert_eq!(nullable("SELECT restock('a', p_nope => $1)", 1), vec![false]);
    }

    fn function_fixture() -> Fixture {
        let mut composites = crate::composite_index::CompositeIndex::empty();
        composites.insert_composite(REPORT_ROW, None, vec![]);
        let mut fixture = Fixture::new().with_functions([
            // Annotated `@pgrpc_not_null`, or inferred from a SQL body.
            crate::pg_fn::PgFn { return_not_null: true, ..function(1, "slug_of", SLUG) },
            function(2, "maybe_slug", SLUG),
            crate::pg_fn::PgFn {
                out_args: vec![out_arg("o_total", INT, false), out_arg("o_slug", SLUG, true)],
                ..function(3, "report", 2249)
            },
            crate::pg_fn::PgFn { returns_set: true, ..function(4, "report_rows", REPORT_ROW) },
            crate::pg_fn::PgFn { returns_set: true, ..function(5, "slugs", SLUG) },
            crate::pg_fn::PgFn { return_not_null: true, is_strict: true, ..function(6, "strict_slug", SLUG) },
            // One of several functions of that name; the index keeps one.
            crate::pg_fn::PgFn { return_not_null: true, overloaded: true, ..function(7, "twice", SLUG) },
        ]);
        fixture.composites = composites;
        fixture
    }

    #[test]
    fn a_called_function_gives_its_result_the_declared_type_and_nullability() {
        let fixture = function_fixture();
        let one = |sql: &str| result_columns_in(&fixture, sql, &["x"])[0].clone();

        assert_eq!(one("SELECT public.slug_of($1) AS x"), ("x".to_string(), false, SLUG));
        // Unqualified: resolved along the search path.
        assert_eq!(one("SELECT slug_of($1) AS x"), ("x".to_string(), false, SLUG));
        // Nothing says it cannot be NULL; the type is still the declared one.
        assert_eq!(one("SELECT public.maybe_slug($1) AS x"), ("x".to_string(), true, SLUG));
        // A cast, or any other expression around the call, has its own type.
        assert_eq!(one("SELECT public.slug_of($1)::text AS x"), ("x".to_string(), false, TEXT));
        assert_eq!(one("SELECT public.slug_of($1) || '!' AS x"), ("x".to_string(), false, TEXT));

        // The rows of a set of composites are rows; values in a set of
        // scalars may be NULL.
        assert_eq!(one("SELECT public.report_rows($1) AS x"), ("x".to_string(), false, REPORT_ROW));
        assert_eq!(one("SELECT public.slugs($1) AS x"), ("x".to_string(), true, SLUG));

        // STRICT: NULL for a NULL argument, whatever the body returns.
        assert!(one("SELECT public.strict_slug($1) AS x").1);
        assert!(!one("SELECT public.strict_slug('a') AS x").1);

        // An overloaded name does not say which function is meant.
        assert_eq!(one("SELECT public.twice($1) AS x"), ("x".to_string(), true, TEXT));
    }

    #[test]
    fn a_call_returns_the_procedures_out_parameters() {
        let fixture = Fixture::new().with_functions([crate::pg_fn::PgFn {
            is_procedure: true,
            out_args: vec![out_arg("p_total", INT, false), out_arg("p_slug", SLUG, true)],
            ..function(1, "tally", 2249)
        }]);
        let cols = result_columns_in(&fixture, "CALL public.tally($1, NULL, NULL)", &["p_total", "p_slug"]);
        assert_eq!(nullable_flags(&cols), vec![false, true]);
        assert_eq!(types(&cols), vec![INT, SLUG]);
    }

    #[test]
    fn a_function_in_from_gives_its_out_columns() {
        let fixture = function_fixture();
        let cols = result_columns_in(&fixture, "SELECT * FROM public.report($1)", &["o_total", "o_slug"]);
        assert_eq!(nullable_flags(&cols), vec![false, true]);
        assert_eq!(types(&cols), vec![INT, SLUG]);

        // Through aliases, and whatever the column is renamed to.
        let cols = result_columns_in(
            &fixture,
            "SELECT r.o_slug AS slug, r.o_total AS total FROM public.report($1) AS r",
            &["slug", "total"],
        );
        assert_eq!(nullable_flags(&cols), vec![true, false]);
        assert_eq!(types(&cols), vec![SLUG, INT]);

        // An outer join makes them nullable like any other column.
        let cols = result_columns_in(
            &fixture,
            "SELECT r.o_total FROM widget w LEFT JOIN LATERAL public.report(w.id) r ON w.id = r.o_total",
            &["o_total"],
        );
        assert_eq!(nullable_flags(&cols), vec![true]);

        // A scalar function in FROM is one column named after it.
        let cols = result_columns_in(&fixture, "SELECT slug_of FROM public.slug_of($1)", &["slug_of"]);
        assert_eq!(cols, vec![("slug_of".to_string(), false, SLUG)]);
    }

    #[test]
    fn call_arguments_are_located_in_the_query_text() {
        fn argument<'s>(sql: &'s str, name: &str, arg: usize) -> Option<&'s str> {
            let call = sql.find(name).unwrap();
            call_argument_span(sql, &scan_tokens(sql), call, arg).map(|span| &sql[span])
        }
        let sql = "select jsonb_build_object('a', t.x + 1, 'b', f(t.y, array[1, 2]), 'c,d', (select 1)) from t";
        assert_eq!(argument(sql, "jsonb_build_object", 0), Some("'a'"));
        assert_eq!(argument(sql, "jsonb_build_object", 1), Some("t.x + 1"));
        assert_eq!(argument(sql, "jsonb_build_object", 3), Some("f(t.y, array[1, 2])"));
        assert_eq!(argument(sql, "jsonb_build_object", 4), Some("'c,d'"));
        assert_eq!(argument(sql, "jsonb_build_object", 5), Some("(select 1)"));
        assert_eq!(argument(sql, "jsonb_build_object", 6), None);
        // The inner call is found by where it starts.
        assert_eq!(argument(sql, "f(", 1), Some("array[1, 2]"));

        // An aggregate's DISTINCT and ORDER BY are not the argument; a
        // comment is not a token; the name may be qualified.
        let sql = "select pg_catalog.jsonb_agg(distinct x /* , */ * 2 order by x), \
                   jsonb_agg(rank() over (order by y) -- )\n ) filter (where y > 0) from t";
        assert_eq!(argument(sql, "pg_catalog.jsonb_agg", 0), Some("x /* , */ * 2"));
        assert_eq!(argument(sql, "jsonb_agg(rank", 0), Some("rank() over (order by y)"));
        // Not a call.
        assert_eq!(argument("select x from t", "x", 0), None);
    }
}
