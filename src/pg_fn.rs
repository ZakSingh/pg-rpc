use crate::annotations::{self, Annotations, Site};
use crate::codegen::{SchemaName, OID};
use crate::call_graph::{self, CallTarget};
use crate::constraint_analysis::RelDep;
use crate::exceptions::{get_exceptions_from_deps, PgException};
use crate::rel_index::RelIndex;
use log::warn;
use pg_query::parse_plpgsql;
use postgres::Row;
use regex::Regex;
use std::borrow::Cow;
use std::collections::BTreeSet;

use crate::constraint_analysis::{extract_queries, get_rel_deps};
use crate::exceptions::extract_custom_errors_from_queries;

const VOID_TYPE_OID: u32 = 2278;

/// How a function's single returned value is named in diagnostics and in
/// the body analysis.
const RETURN_VALUE: &str = "return value";

/// How many times the shape of the JSON a PL/pgSQL function returns may be
/// refined before it is given up on (see [`PgFn::apply_inferred`]).
const MAX_JSON_ROUNDS: usize = 8;

#[derive(Debug)]
pub struct PgFn {
    pub oid: OID,
    pub schema: SchemaName,
    pub name: String,
    pub args: Vec<PgArg>,
    pub out_args: Vec<PgArg>,
    pub return_type_oid: OID,
    pub returns_set: bool,
    /// `STRICT`: returns NULL, without running, when any argument is NULL.
    pub is_strict: bool,
    /// The single returned value of a `LANGUAGE sql` function was inferred
    /// NOT NULL from its body (see [`PgFn::infer_result_nullability`]).
    pub return_not_null: bool,
    /// When a PL/pgSQL function returns a row: the fields its body proves
    /// are never NULL in it, for the functions that call it.
    pub return_fields_not_null: BTreeSet<String>,
    /// When the function returns json / jsonb that its body builds: the
    /// shape of that value (see [`crate::json_shape`]).
    pub return_json: Option<crate::json_shape::JsonNode>,
    /// How many times the PL/pgSQL analysis has changed `return_json`.
    pub return_json_rounds: usize,
    pub is_procedure: bool,
    /// Other functions share this one's schema and name. Only this one is
    /// indexed, so a call by that name may mean a function with another
    /// result.
    pub overloaded: bool,
    /// `pg_language.lanname`: `sql` or `plpgsql`.
    pub language: String,
    pub definition: String,
    pub comment: Option<String>,
    /// Everything this function can raise: its own `RAISE`s, constraint
    /// violations from its DML, trigger exceptions, and (after
    /// `FunctionIndex::follow_calls`) the same for every function it calls.
    pub exceptions: Vec<PgException>,
    /// Relations this function writes, including those written by the
    /// functions it calls (after `FunctionIndex::follow_calls`). Drives the
    /// `XxxConstraint` variants of the error enum.
    pub rel_deps: Vec<RelDep>,
    /// Functions called from the body, by name as written, before resolution.
    pub callees: BTreeSet<CallTarget>,
}

#[derive(Debug, Clone)]
pub struct PgArg {
    /// The name as declared. An argument declared without one gets the name
    /// Postgres itself would show: `arg<n>` by input position, `column<n>`
    /// by output position for a result column.
    pub name: String,
    pub type_oid: OID,
    /// Declared with a DEFAULT, so a call may leave it out.
    pub has_default: bool,
    /// That default is the literal NULL, so passing NULL for the argument is
    /// the same as leaving it out.
    pub default_is_null: bool,
    pub nullable: bool,
    /// For an OUT parameter of a SQL function: NULL only because it comes
    /// from the nullable side of an outer join. A `prefix__` group whose
    /// members all have this set becomes `Option<Struct>`.
    pub nullable_due_to_join: bool,
    /// For a json / jsonb OUT column of a SQL function: the shape of the
    /// value its body builds (see [`crate::json_shape`]).
    pub json: Option<crate::json_shape::JsonNode>,
}

/// The OUT parameters a function's comment lists in `@pgrpc_not_null(a, b)`
fn parse_out_param_not_null_annotations(comment: &Option<String>) -> BTreeSet<String> {
    Annotations::of(comment.as_deref()).not_null
}

impl PgFn {
    /// What the function's comment is attached to, for checking its
    /// annotations: bare `@pgrpc_not_null` needs a single returned value,
    /// the list form names OUT / TABLE parameters.
    pub fn annotation_problems(&self) -> Vec<String> {
        let Some(comment) = &self.comment else {
            return Vec::new();
        };
        let outs: Vec<&str> = self.out_args.iter().map(|a| a.name.as_str()).collect();
        let returns_value = !self.is_procedure
            && !self.returns_set
            && outs.is_empty()
            && self.return_type_oid != VOID_TYPE_OID;
        annotations::check(comment, Site::Function { returns_value, outs: &outs })
    }

    /// Whether the one value a call returns is known never to be NULL: by a
    /// bare `@pgrpc_not_null` in the function's comment, by inference from a
    /// SQL function's body, or by either for its single OUT parameter. False
    /// for a function that returns a set, several OUT parameters or nothing.
    pub fn result_not_null(&self) -> bool {
        if self.is_procedure || self.returns_set || self.return_type_oid == VOID_TYPE_OID {
            return false;
        }
        let asserted = self.return_not_null || Annotations::of(self.comment.as_deref()).not_null_this;
        match self.out_args.as_slice() {
            [] => asserted,
            [only] => asserted || !only.nullable,
            _ => false,
        }
    }

    /// The function body as SQL text; empty if none was found.
    pub(crate) fn body(&self) -> Cow<'_, str> {
        fn_body(&self.definition).unwrap_or_default()
    }

    pub fn is_sql(&self) -> bool {
        self.language == "sql"
    }

    /// Infer what a `LANGUAGE sql` function's result can be NULL in, from
    /// its body: the OUT parameters, or the single returned value.
    ///
    /// A function that does not return a set yields NULL (every OUT column
    /// NULL) when its last statement returns no row, so nothing is inferred
    /// NOT NULL for it unless that statement provably returns exactly one
    /// row; nor when the function is STRICT and can be called with a NULL
    /// argument, which returns NULL without running the body.
    pub fn infer_result_nullability(
        &mut self,
        rel_index: &RelIndex,
        view_nullability_cache: &crate::view_nullability::ViewNullabilityCache,
        composite_index: &crate::composite_index::CompositeIndex,
        diagnostics: &crate::diagnostics::Diagnostics,
    ) -> anyhow::Result<()> {
        if !self.is_sql() || self.is_procedure {
            return Ok(());
        }
        let scalar = self.out_args.is_empty();
        let is_json = |oid: OID| {
            matches!(composite_index.base_type(oid), crate::json_shape::JSON_OID | crate::json_shape::JSONB_OID)
        };
        // Rows of a set are never NULL-wrapped, and void has no value: the
        // body of such a function is only read for the JSON it returns.
        let shape_only = scalar && (self.returns_set || self.return_type_oid == VOID_TYPE_OID);
        if shape_only && !is_json(self.return_type_oid) {
            return Ok(());
        }

        // Extract the function body, and make sure it parses as SQL
        let body = self.body().into_owned();
        let parsed = match pg_query::parse(&body) {
            Ok(parsed) => parsed,
            Err(e) => {
                log::warn!(
                    "Failed to parse SQL function body for nullability analysis (function: {}): {}",
                    self.name,
                    e
                );
                return Ok(()); // Gracefully fall back to default nullable
            }
        };
        let certain_row = self.returns_set || self.always_yields_a_row(&parsed.protobuf, rel_index);

        // The arguments, for what a reference to one says: its type.
        // Nothing is known NOT NULL about them. A column of the same name
        // is the column, in a SQL function as in a PL/pgSQL one.
        let arguments: crate::plpgsql_nullability::Variables = self
            .args
            .iter()
            .map(|arg| {
                let variable = crate::plpgsql_nullability::Variable {
                    declared_type: Some(arg.type_oid),
                    ..Default::default()
                };
                (arg.name.clone(), variable)
            })
            .collect();

        // Create analyzer
        let mut analyzer = crate::view_nullability::ViewNullabilityAnalyzer::new(
            rel_index,
            view_nullability_cache,
        )
        .with_composite_index(composite_index)
        .with_variables(&arguments);

        // The output columns: the OUT parameters, or the one returned value
        let column_names: Vec<String> = if scalar {
            vec![RETURN_VALUE.to_string()]
        } else {
            self.out_args.iter().map(|arg| arg.name.clone()).collect()
        };

        // Analyze the query
        let nullability_map = match analyzer.analyze_function_body(&body, &column_names) {
            Ok(map) => map,
            Err(e) => {
                log::warn!(
                    "Failed to analyze SQL function nullability (function: {}): {}",
                    self.name,
                    e
                );
                return Ok(()); // Gracefully fall back to default nullable
            }
        };
        log::info!(
            "Inferred nullability for SQL function {} (certain row: {}): {:?}",
            self.name,
            certain_row,
            nullability_map
        );
        let owner = format!("function {}.{}", self.schema, self.name);

        // The JSON the last statement builds: the value returned (each
        // row's, for a set), or the OUT columns that are JSON.
        let mut shapes = analyzer.take_output_json_positional().into_iter();
        drop(analyzer);
        if scalar {
            if is_json(self.return_type_oid) {
                self.return_json = shapes.next().flatten().map(crate::json_shape::JsonNode::closed);
            }
        } else {
            for out_arg in &mut self.out_args {
                let shape = shapes.next().flatten();
                out_arg.json = shape.filter(|_| is_json(out_arg.type_oid)).map(crate::json_shape::JsonNode::closed);
            }
        }
        if shape_only {
            return Ok(());
        }

        if scalar {
            let inferred = certain_row
                && nullability_map.get(RETURN_VALUE).is_some_and(|cn| cn.is_not_null());
            if inferred && Annotations::of(self.comment.as_deref()).not_null_this {
                diagnostics.redundant_not_null(&owner, RETURN_VALUE);
            }
            self.return_not_null = inferred;
            return Ok(());
        }

        // @pgrpc_not_null annotations take precedence over inference
        let not_null_annotations = parse_out_param_not_null_annotations(&self.comment);
        for out_arg in &mut self.out_args {
            let cn = nullability_map.get(&out_arg.name);
            let inferred = certain_row && cn.is_some_and(|cn| cn.is_not_null());

            if not_null_annotations.contains(&out_arg.name) {
                if cn.is_some_and(|cn| cn.nullable_due_to_join) {
                    log::warn!(
                        "{}: @pgrpc_not_null on OUT param `{}`, which comes from \
                         the nullable side of an outer join; rows without a match will fail to decode",
                        owner,
                        out_arg.name
                    );
                }
                if inferred {
                    diagnostics.redundant_not_null(&owner, &out_arg.name);
                }
                out_arg.nullable = false;
                continue;
            }

            if let Some(cn) = cn {
                out_arg.nullable = !inferred;
                out_arg.nullable_due_to_join = cn.nullable_due_to_join;
            }
        }

        Ok(())
    }

    /// Take what the body of a PL/pgSQL function proves about its result.
    /// Returns whether anything became known that was not before.
    pub(crate) fn apply_inferred(&mut self, inferred: &crate::plpgsql_nullability::Inferred) -> bool {
        let mut changed = false;
        if inferred.return_not_null && !self.return_not_null {
            self.return_not_null = true;
            changed = true;
        }
        for (out_arg, not_null) in self.out_args.iter_mut().zip(&inferred.out_not_null) {
            if *not_null && out_arg.nullable {
                out_arg.nullable = false;
                changed = true;
            }
        }
        for field in &inferred.return_fields {
            changed |= self.return_fields_not_null.insert(field.clone());
        }
        // The shape of the JSON returned can become more precise as the
        // functions called become known. One that feeds on its own result
        // would grow for ever, so after a few rounds it is left as it is.
        if inferred.return_json != self.return_json && self.return_json_rounds < MAX_JSON_ROUNDS {
            self.return_json = inferred.return_json.clone();
            self.return_json_rounds += 1;
            if self.return_json_rounds == MAX_JSON_ROUNDS {
                self.return_json = None;
            }
            changed = true;
        }
        changed
    }

    /// Warn about each `@pgrpc_not_null` that the body already proves.
    pub(crate) fn report_redundant_annotations(
        &self,
        inferred: &crate::plpgsql_nullability::Inferred,
        diagnostics: &crate::diagnostics::Diagnostics,
    ) {
        let annotations = Annotations::of(self.comment.as_deref());
        let owner = format!("function {}.{}", self.schema, self.name);
        let single_out = matches!(inferred.out_not_null.as_slice(), [true]);
        if annotations.not_null_this && (inferred.return_not_null || single_out) {
            diagnostics.redundant_not_null(&owner, RETURN_VALUE);
        }
        for (out_arg, not_null) in self.out_args.iter().zip(&inferred.out_not_null) {
            if *not_null && annotations.not_null.contains(&out_arg.name) {
                diagnostics.redundant_not_null(&owner, &out_arg.name);
            }
        }
    }

    /// Whether a call always produces a row from the body's last statement:
    /// the statement returns exactly one row whatever the data, and the
    /// function is not one that skips its body. A STRICT function returns
    /// NULL when given a NULL argument, which a caller can only do by leaving
    /// out an argument whose default is (or may be) NULL.
    fn always_yields_a_row(&self, parsed: &pg_query::protobuf::ParseResult, rel_index: &RelIndex) -> bool {
        if self.is_strict && self.args.iter().any(|arg| arg.has_default) {
            return false;
        }
        let Some(last) = parsed.stmts.last() else {
            return false;
        };
        let last_only = pg_query::protobuf::ParseResult {
            version: parsed.version,
            stmts: vec![last.clone()],
        };
        crate::cardinality_inference::CardinalityAnalyzer::new(rel_index)
            .infer_parsed(&last_only)
            .is_ok_and(|inference| {
                inference.cardinality == crate::cardinality_inference::InferredCardinality::One
            })
    }
}

impl PgFn {
    pub fn from_row(
        row: Row,
        rel_index: &RelIndex,
        errors_config: Option<&crate::config::ErrorsConfig>,
    ) -> Result<Self, anyhow::Error> {
        let comment: Option<String> = row.try_get("comment")?;
        let language: String = row.try_get("language")?;
        let prokind: i8 = row.try_get("prokind")?;

        // `proargtypes` and the defaults flags cover the input arguments
        // only. When a function has OUT, INOUT, VARIADIC or TABLE arguments
        // `proallargtypes`/`proargmodes` list every argument; otherwise they
        // are NULL and every argument is IN. `proargnames` parallels
        // whichever list applies, with an empty string for an unnamed
        // argument, and is NULL when no argument has a name.
        let input_types: Vec<OID> = row.try_get("arg_oids")?;
        let arg_defaults: Vec<bool> = row.try_get("has_defaults")?;
        let null_defaults: Vec<bool> = row
            .try_get::<_, Vec<Option<String>>>("arg_defaults")?
            .iter()
            .map(|default| default.as_deref().is_some_and(is_null_literal))
            .collect();
        let all_types: Vec<OID> = row
            .try_get::<_, Option<Vec<OID>>>("all_arg_types")?
            .unwrap_or(input_types);
        let modes: Vec<i8> = row
            .try_get::<_, Option<Vec<i8>>>("arg_modes")?
            .unwrap_or_else(|| vec![b'i' as i8; all_types.len()]);
        let names: Vec<String> = row
            .try_get::<_, Option<Vec<String>>>("all_arg_names")?
            .unwrap_or_default();

        // Parse @pgrpc_not_null annotations for OUT parameters
        let not_null_params = parse_out_param_not_null_annotations(&comment);

        let (args, out_args) =
            parse_args(&all_types, &modes, &names, &arg_defaults, &null_defaults, &not_null_params);

        let definition = row.try_get::<_, String>("function_definition")?;
        let name: String = row.try_get("function_name")?;
        let schema: String = row.try_get("schema_name")?;

        let (exceptions, rel_deps, callees) = analyze_body(
            &schema,
            &name,
            &language,
            &definition,
            rel_index,
            errors_config,
        )?;

        Ok(Self {
            oid: row.try_get("oid")?,
            name,
            schema,
            definition,
            returns_set: row.try_get("returns_set")?,
            is_strict: row.try_get("is_strict")?,
            return_not_null: false,
            return_fields_not_null: BTreeSet::new(),
            return_json: None,
            return_json_rounds: 0,
            is_procedure: prokind == b'p' as i8, // 'p' for procedure, 'f' for function
            overloaded: row.try_get::<_, i64>("overload_count")? > 1,
            language,
            comment,
            args,
            out_args,
            return_type_oid: row.try_get("return_type")?,
            exceptions,
            rel_deps,
            callees,
        })
    }
}

/// Analyze a function body: what it can raise, which relations it writes,
/// and which functions it calls. `definition` is the whole `CREATE FUNCTION`
/// statement, as `pg_get_functiondef` gives it. A body that libpg_query
/// cannot parse is a warning, not a failure: what the function raises and
/// writes is then unknown, and queries reaching it get no variants from it.
pub(crate) fn analyze_body(
    schema: &str,
    name: &str,
    language: &str,
    definition: &str,
    rel_index: &RelIndex,
    errors_config: Option<&crate::config::ErrorsConfig>,
) -> anyhow::Result<(Vec<PgException>, Vec<RelDep>, BTreeSet<CallTarget>)> {
    let scope = format!("{schema}.{name}");
    Ok(match language {
        "plpgsql" => match parse_plpgsql(definition) {
            Ok(parsed) => {
                // Every statement and expression of the body, parsed once.
                let queries = extract_queries(&parsed, &scope);
                let rel_deps = get_rel_deps(&queries, rel_index, &scope);
                let exceptions =
                    get_exceptions_from_deps(&parsed, &queries, &rel_deps, errors_config);
                let callees = queries.iter().flat_map(call_graph::sql_callees).collect();
                (exceptions, rel_deps, callees)
            }
            Err(e) => {
                warn!(
                    "Failed to parse PL/pgSQL function {}.{}: {}. The errors it raises will be missing from generated error enums.",
                    schema, name, e
                );
                Default::default()
            }
        },
        "sql" => match fn_body(definition).map(|body| pg_query::parse(&body)) {
            Some(Ok(parsed)) => {
                let callees = call_graph::sql_callees(&parsed);
                let queries = vec![parsed];
                let rel_deps = get_rel_deps(&queries, rel_index, &scope);

                let mut exceptions: Vec<PgException> = Vec::new();

                // Typed errors raised through the configured raise function
                if let Some(cfg) = errors_config {
                    exceptions.extend(
                        extract_custom_errors_from_queries(&queries, cfg)
                            .into_iter()
                            .map(PgException::CustomError),
                    );
                }

                (exceptions, rel_deps, callees)
            }
            Some(Err(e)) => {
                warn!(
                    "Failed to parse SQL function body of {}.{}: {}",
                    schema, name, e
                );
                Default::default()
            }
            None => {
                warn!(
                    "Could not find the body of SQL function {}.{}",
                    schema, name
                );
                Default::default()
            }
        },
        _ => {
            // Other languages not supported yet
            Default::default()
        }
    })
}

/// Splits a function's declared arguments into its inputs (IN, INOUT,
/// VARIADIC) and its result columns (OUT, INOUT, TABLE).
///
/// `types`, `modes` and `names` are parallel, one entry per declared argument
/// (`names` may be shorter, or empty), and so is `null_defaults`: whether the
/// argument's default is the literal NULL. `defaults` is per input argument.
fn parse_args(
    types: &[OID],
    modes: &[i8],
    names: &[String],
    defaults: &[bool],
    null_defaults: &[bool],
    not_null_params: &BTreeSet<String>,
) -> (Vec<PgArg>, Vec<PgArg>) {
    let mut args: Vec<PgArg> = Vec::new();
    let mut out_args: Vec<PgArg> = Vec::new();

    for (i, (&type_oid, &mode)) in types.iter().zip(modes).enumerate() {
        let declared = names.get(i).filter(|name| !name.is_empty());
        let mode = mode as u8;

        if matches!(mode, b'i' | b'b' | b'v') {
            let position = args.len() + 1;
            args.push(PgArg {
                name: declared
                    .cloned()
                    .unwrap_or_else(|| format!("arg{position}")),
                type_oid,
                has_default: defaults.get(position - 1).copied().unwrap_or(false),
                default_is_null: null_defaults.get(i).copied().unwrap_or(false),
                nullable: false, // IN parameters are never nullable in function signatures
                nullable_due_to_join: false,
                json: None,
            });
        }

        if matches!(mode, b'o' | b'b' | b't') {
            // Postgres names an unnamed result column `column<n>`.
            let name = declared
                .cloned()
                .unwrap_or_else(|| format!("column{}", out_args.len() + 1));
            out_args.push(PgArg {
                nullable: !not_null_params.contains(&name),
                name,
                type_oid,
                has_default: false,
                default_is_null: false,
                nullable_due_to_join: false,
                json: None,
            });
        }
    }

    (args, out_args)
}

/// Whether a default expression, as `pg_get_function_arg_default` prints it,
/// is the literal NULL: `NULL`, or NULL cast to the argument's type
/// (`NULL::text`, `NULL::text::public.url`).
fn is_null_literal(expr: &str) -> bool {
    use pg_query::protobuf::node::Node as N;
    let Ok(parsed) = pg_query::parse(&format!("SELECT {expr}")) else {
        return false;
    };
    let [stmt] = parsed.protobuf.stmts.as_slice() else {
        return false;
    };
    let Some(N::SelectStmt(select)) = stmt.stmt.as_ref().and_then(|s| s.node.as_ref()) else {
        return false;
    };
    let [target] = select.target_list.as_slice() else {
        return false;
    };
    let Some(N::ResTarget(target)) = &target.node else {
        return false;
    };
    let mut value = target.val.as_deref();
    while let Some(N::TypeCast(cast)) = value.and_then(|v| v.node.as_ref()) {
        value = cast.arg.as_deref();
    }
    matches!(value.and_then(|v| v.node.as_ref()), Some(N::AConst(c)) if c.isnull)
}

/// The body of a function from its `pg_get_functiondef` definition, as SQL
/// text: what is between the dollar quotes, or the statements of a
/// SQL-standard body (`BEGIN ATOMIC ... END`, or `RETURN expr` as `SELECT expr`).
fn fn_body(definition: &str) -> Option<Cow<'_, str>> {
    let dollar = quote_ind(definition);
    // `pg_get_functiondef` indents every header line after the first and
    // starts the body at the beginning of a line.
    let standard = ["\nBEGIN ATOMIC", "\nRETURN "]
        .iter()
        .filter_map(|marker| definition.find(marker))
        .min()
        .map(|at| at + 1);

    match (dollar, standard) {
        (Some((tag, start)), standard)
            if standard.is_none_or(|standard| start - tag.len() < standard) =>
        {
            let end = definition[start..].find(tag)? + start;
            Some(Cow::Borrowed(&definition[start..end]))
        }
        (_, Some(start)) => {
            let body = definition[start..].trim();
            if let Some(statements) = body.strip_prefix("BEGIN ATOMIC") {
                let statements = statements.trim_end();
                let statements = statements.strip_suffix("END").unwrap_or(statements);
                Some(Cow::Borrowed(statements.trim()))
            } else {
                let expr = body.strip_prefix("RETURN")?;
                Some(Cow::Owned(format!("SELECT {}", expr.trim())))
            }
        }
        _ => None,
    }
}

/// The first dollar-quote tag (`$$`, `$function$`) and where the text after
/// it starts. Only what Postgres accepts as a tag matches, so a `$user` in a
/// `SET search_path` clause is not mistaken for one.
fn quote_ind(src: &str) -> Option<(&str, usize)> {
    static TAG: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$").unwrap());
    TAG.find(src).map(|tag| (tag.as_str(), tag.end()))
}

#[cfg(test)]
mod test {

    #[test]
    fn unnamed_arguments_get_positional_names() {
        use super::parse_args;
        let none = Default::default();

        // f(int, text): proargnames is NULL, no modes.
        let (args, out_args) =
            parse_args(&[23, 25], &[b'i' as i8; 2], &[], &[false, false], &[], &none);
        let names: Vec<&str> = args.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["arg1", "arg2"]);
        assert!(args.iter().all(|a| !a.has_default));
        assert!(out_args.is_empty());

        // f(p_a int, int, OUT int, OUT o_b text): partly named.
        let modes = [b'i', b'i', b'o', b'o'].map(|m| m as i8);
        let arg_names = ["p_a", "", "", "o_b"].map(String::from);
        let (args, out_args) =
            parse_args(&[23, 23, 23, 25], &modes, &arg_names, &[false, false], &[], &none);
        let names: Vec<&str> = args.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["p_a", "arg2"]);
        let out_names: Vec<&str> = out_args.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(out_names, ["column1", "o_b"]);
    }

    #[test]
    fn a_variadic_argument_is_an_input_with_its_default() {
        use super::parse_args;
        let none = Default::default();

        // f(p_a int, VARIADIC p_rest int[] DEFAULT '{}')
        let modes = [b'i', b'v'].map(|m| m as i8);
        let arg_names = ["p_a", "p_rest"].map(String::from);
        let (args, _) = parse_args(&[23, 1007], &modes, &arg_names, &[false, true], &[], &none);
        let defaults: Vec<bool> = args.iter().map(|a| a.has_default).collect();
        assert_eq!(defaults, [false, true]);
    }

    #[test]
    fn null_defaults_are_matched_to_arguments_across_out_parameters() {
        use super::parse_args;
        let none = Default::default();

        // f(p_a int, OUT o_x int, p_b text DEFAULT NULL, p_c int DEFAULT 1)
        let modes = [b'i', b'o', b'i', b'i'].map(|m| m as i8);
        let arg_names = ["p_a", "o_x", "p_b", "p_c"].map(String::from);
        let (args, out_args) = parse_args(
            &[23, 23, 25, 23],
            &modes,
            &arg_names,
            &[false, true, true],
            &[false, false, true, false],
            &none,
        );
        let flags: Vec<(bool, bool)> = args.iter().map(|a| (a.has_default, a.default_is_null)).collect();
        assert_eq!(flags, [(false, false), (true, true), (true, false)]);
        assert!(!out_args[0].default_is_null);
    }

    #[test]
    fn a_null_default_is_the_literal_possibly_cast() {
        use super::is_null_literal;

        for expr in ["NULL", "NULL::text", "NULL::timestamp with time zone", "NULL::text::public.url", "NULL::integer[]"] {
            assert!(is_null_literal(expr), "{expr}");
        }
        for expr in ["1", "'NULL'::text", "''::text", "now()", "(NULL::text || 'a'::text)", "NULLIF(1, 1)", "ARRAY[NULL::integer]"] {
            assert!(!is_null_literal(expr), "{expr}");
        }
    }

    #[test]
    fn function_bodies_dollar_quoted_and_sql_standard() {
        use super::fn_body;

        let dollar = "CREATE OR REPLACE FUNCTION public.f(a integer)\n RETURNS integer\n LANGUAGE sql\n SET search_path TO \"$user\", 'public'\nAS $function$ select a + 1 $function$\n";
        assert_eq!(fn_body(dollar).as_deref(), Some(" select a + 1 "));

        let atomic = "CREATE OR REPLACE FUNCTION public.f(a integer)\n RETURNS integer\n LANGUAGE sql\nBEGIN ATOMIC\n INSERT INTO t (x) VALUES (a);\n SELECT $$END$$;\nEND\n";
        assert_eq!(
            fn_body(atomic).as_deref(),
            Some("INSERT INTO t (x) VALUES (a);\n SELECT $$END$$;")
        );

        let ret = "CREATE OR REPLACE FUNCTION public.f(a integer)\n RETURNS integer\n LANGUAGE sql\nRETURN (a + 1)\n";
        assert_eq!(fn_body(ret).as_deref(), Some("SELECT (a + 1)"));

        // A plpgsql body is not mistaken for a SQL-standard one.
        let plpgsql = "CREATE OR REPLACE FUNCTION public.f()\n RETURNS integer\n LANGUAGE plpgsql\nAS $function$\nBEGIN\nRETURN 1;\nEND $function$\n";
        assert_eq!(fn_body(plpgsql).as_deref(), Some("\nBEGIN\nRETURN 1;\nEND "));

        assert_eq!(fn_body("CREATE FUNCTION f() RETURNS int LANGUAGE c"), None);
    }
}
