//! What a PL/pgSQL function returns that can be NULL, from its body.
//!
//! The body is walked statement by statement with, for every variable,
//! whether it is known not to be NULL at that point. Branches are walked
//! separately and joined (a fact holds after an `IF` only when it holds at
//! the end of every branch that gets there); a loop body is walked until
//! nothing changes; an exception handler starts from what holds at every
//! point of its block. Each SQL statement and expression is handed to the
//! query analysis ([`ViewNullabilityAnalyzer`]) with the variables as they
//! are at that statement, so `select count(*) into v from t` or
//! `v := coalesce(p, 0)` are judged by the rules queries are.
//!
//! The result is what holds at every way out: every `RETURN <expr>` of a
//! function that returns one value, the OUT parameters at every `RETURN` and
//! at the end of the body, the columns of every `RETURN QUERY` and
//! `RETURN NEXT` of one that returns a set.
//!
//! Anything the walk does not model (a statement kind it does not know, a
//! labelled `EXIT`, a nested block that redeclares a name) ends the analysis
//! of that function with nothing inferred.

use crate::codegen::OID;
use crate::composite_index::CompositeIndex;
use crate::fn_index::FunctionIndex;
use crate::pg_fn::PgFn;
use crate::rel_index::RelIndex;
use crate::trigger_index::TriggerIndex;
use crate::view_nullability::{OutputColumn, ViewNullabilityAnalyzer, ViewNullabilityCache};
use pg_query::protobuf as pb;
use pg_query::protobuf::node::Node as N;
use regex::Regex;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use crate::json_shape::{JsonNode, JsonShape, JSONB_OID, JSON_OID};
use std::sync::{Arc, LazyLock};

/// What is known about a PL/pgSQL variable at one point of a body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Variable {
    /// Not NULL. For a record or row variable: it holds a row.
    pub not_null: bool,
    /// Fields assigned a value that is not NULL, which holds while the
    /// variable itself is not NULL.
    pub fields: BTreeSet<String>,
    /// The composite type (or domain over one) the variable is declared as,
    /// whose own NOT NULL attributes hold for it too.
    pub type_oid: Option<OID>,
    /// The type the variable is declared as, whatever its kind, when the
    /// declaration is one the catalog resolves.
    pub declared_type: Option<OID>,
    /// For a json / jsonb variable: the shape of the value it holds when it
    /// is not NULL. `None`: any JSON. A variable that has only ever been
    /// NULL holds no JSON at all ([`JsonShape::Never`]), which joined with a
    /// shape gives that shape.
    pub json: Option<std::sync::Arc<crate::json_shape::JsonNode>>,
}

/// The variables of a function body, by name.
pub(crate) type Variables = HashMap<String, Variable>;

/// The catalog the analysis reads.
#[derive(Clone, Copy)]
pub(crate) struct Context<'a> {
    pub rel_index: &'a RelIndex,
    pub view_nullability_cache: &'a ViewNullabilityCache,
    pub composite_index: &'a CompositeIndex,
    pub fn_index: &'a FunctionIndex,
    pub trigger_index: Option<&'a TriggerIndex>,
}

/// What a body proves about the function's result.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Inferred {
    /// The single value the function returns is never NULL.
    pub return_not_null: bool,
    /// Per OUT / TABLE parameter, in order: never NULL.
    pub out_not_null: Vec<bool>,
    /// When the returned value is a row: its fields that are never NULL.
    pub return_fields: BTreeSet<String>,
    /// When the function returns JSON that every `RETURN` builds: the shape
    /// of that value.
    pub return_json: Option<JsonNode>,
}

const VOID_TYPE_OID: OID = 2278;

/// How many passes over a loop body a JSON variable's shape may keep
/// changing before it is given up on.
const JSON_SETTLE_PASSES: usize = 3;
const TRIGGER_TYPE_OID: OID = 2279;
const EVENT_TRIGGER_TYPE_OID: OID = 3838;
/// `ERROR` in elog.h: a `RAISE` at this level or above does not return.
const ELOG_ERROR: i64 = 21;
/// A loop body is walked again until its entry state stops changing. Every
/// pass can only lose facts, so this is a guard, not a tuning knob.
const MAX_LOOP_PASSES: usize = 64;

/// Whether `f` is a function this analysis has something to say about: a
/// PL/pgSQL function that returns a value or has OUT parameters.
pub(crate) fn applies_to(f: &PgFn) -> bool {
    if f.language != "plpgsql" || f.is_procedure {
        return false;
    }
    // A STRICT function called without an argument whose default is (or may
    // be) NULL returns NULL without running its body.
    if f.is_strict && f.args.iter().any(|arg| arg.has_default) {
        return false;
    }
    if f.out_args.is_empty() {
        !f.returns_set
            && !matches!(
                f.return_type_oid,
                VOID_TYPE_OID | TRIGGER_TYPE_OID | EVENT_TRIGGER_TYPE_OID
            )
    } else {
        true
    }
}

/// Analyze the body of `f`, parsed by `pg_query::parse_plpgsql`. `None` when
/// the body is not one the analysis models.
pub(crate) fn infer(f: &PgFn, tree: &Value, cx: Context<'_>) -> Option<Inferred> {
    if !applies_to(f) {
        return None;
    }
    // With `use_column`, a name that is both a column and a variable is the
    // column, silently; the analysis relies on it being an error.
    if f.definition.contains("#variable_conflict") {
        return None;
    }
    let function = tree.get(0)?.get("PLpgSQL_function")?;
    let Some(mut flow) = Flow::new(f, function, cx) else {
        log::debug!("{}.{}: body not analyzed for nullability: its declarations", f.schema, f.name);
        return None;
    };
    let body = function.get("action")?;
    let state = State::of(flow.initial.clone());
    match flow.exec_stmt(body, state) {
        Ok(end) => {
            if let Some(end) = end {
                flow.exits.push(end.vars);
            }
            let result = flow.result();
            log::debug!(
                "{}.{}: {} RETURN value(s) {:?}, {} exit(s), {} row source(s) {:?} => {:?}",
                f.schema,
                f.name,
                flow.returns.len(),
                flow.returns,
                flow.exits.len(),
                flow.rows.len(),
                flow.rows,
                result
            );
            Some(result)
        }
        Err(reason) => {
            log::debug!("{}.{}: body not analyzed for nullability: {reason}", f.schema, f.name);
            None
        }
    }
}

/// What kind of value a variable holds, which decides how `INTO` fills it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Scalar,
    /// A row: of the composite type given, or a `record` whose fields are
    /// whatever was last assigned.
    Row(Option<OID>),
    /// Declared in a way not resolved here (`t.col%TYPE`).
    Unknown,
}

/// Something a statement assigns to.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Var(String),
    Field(String, String),
}

/// A value being assigned.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct AssignedValue {
    not_null: bool,
    fields: BTreeSet<String>,
    /// For JSON the expression builds: its shape.
    json: Option<Arc<JsonNode>>,
    /// The expression is the literal `NULL`.
    null: bool,
}

impl AssignedValue {
    fn scalar(not_null: bool) -> Self {
        AssignedValue {
            not_null,
            fields: BTreeSet::new(),
            json: None,
            null: false,
        }
    }

    fn of(variable: &Variable) -> Self {
        AssignedValue {
            not_null: variable.not_null,
            fields: variable.fields.clone(),
            json: variable.json.clone(),
            null: false,
        }
    }
}

/// The variables at one point, and what the statement just before it left
/// in `FOUND`.
#[derive(Debug, Clone)]
struct State {
    vars: Variables,
    /// Set by a `SELECT … INTO` (or DML `… RETURNING … INTO`) that may find
    /// no row: what its targets hold when `FOUND` is true. Only the
    /// statement right after can use it.
    found: Option<Vec<(Target, AssignedValue)>>,
}

impl State {
    fn of(vars: Variables) -> Self {
        State { vars, found: None }
    }
}

#[derive(Default)]
struct LoopFrame {
    breaks: Vec<Variables>,
    continues: Vec<Variables>,
}

type Step = Result<Option<State>, String>;

struct Flow<'a> {
    cx: Context<'a>,
    f: &'a PgFn,
    kinds: HashMap<String, Kind>,
    /// By datum number: what assigning to that datum assigns to.
    datums: Vec<Option<Target>>,
    /// Declared `NOT NULL`: assigning NULL raises.
    always_not_null: HashSet<String>,
    initial: Variables,
    loops: Vec<LoopFrame>,
    /// One per enclosing block with an `EXCEPTION` clause: the join of the
    /// states at every point of the block reached so far, which is what its
    /// handlers start from.
    handlers: Vec<Variables>,
    /// The value of every `RETURN <expr>`.
    returns: Vec<AssignedValue>,
    /// The variables at every `RETURN` and at the end of the body.
    exits: Vec<Variables>,
    /// Every row a set-returning function emits: per OUT column, not NULL.
    rows: Vec<Vec<bool>>,
}

/// `target :=` at the start of an assignment: the variable, then any field
/// selections and subscripts.
static ASSIGN_TARGET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?s)^\s*("[^"]+"|[A-Za-z_][\w$]*)((?:\s*\.\s*(?:"[^"]+"|[A-Za-z_][\w$]*)|\s*\[[^\]]*\])*)\s*:?=(.*)$"#,
    )
    .unwrap()
});

/// An `INTO` target as the parser names it. The parser has no catalog, so a
/// local of a composite type is a scalar to it, and `INTO v.field` comes out
/// as the variable `v` under the name `v.field`: a write to that field, not
/// to the variable. (A scalar reached through its block's label, `block.v`,
/// has the same form but another first word.)
fn field_of_scalar(target: Target, written: Option<&str>) -> Target {
    let Target::Var(variable) = &target else {
        return target;
    };
    match written.and_then(|written| written.split_once('.')) {
        Some((first, field)) if ident(first) == *variable && !field.contains('.') => {
            Target::Field(variable.clone(), ident(field))
        }
        _ => target,
    }
}

/// An identifier as Postgres reads it: folded to lower case unless quoted.
fn ident(text: &str) -> String {
    let text = text.trim();
    match text.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => text.to_lowercase(),
    }
}

/// A fact holds after two paths meet only if it holds on both.
fn join_into(into: &mut Variables, other: &Variables) {
    for (name, variable) in into.iter_mut() {
        match other.get(name) {
            Some(theirs) => {
                variable.not_null &= theirs.not_null;
                variable.fields.retain(|field| theirs.fields.contains(field));
                // Either path's value: a shape only if both have one.
                if variable.json != theirs.json {
                    variable.json = match (variable.json.take(), &theirs.json) {
                        (Some(ours), Some(theirs)) => {
                            Some(Arc::new((*ours).clone().join((**theirs).clone()).closed()))
                        }
                        _ => None,
                    };
                }
            }
            None => {
                variable.not_null = false;
                variable.fields.clear();
                variable.json = None;
            }
        }
    }
}

fn join(a: Option<State>, b: Option<State>) -> Option<State> {
    match (a, b) {
        (Some(mut a), Some(b)) => {
            join_into(&mut a.vars, &b.vars);
            a.found = None;
            Some(a)
        }
        (a, b) => a.or(b).map(|mut state| {
            state.found = None;
            state
        }),
    }
}

fn expr_query(node: &Value) -> Option<&str> {
    node.get("PLpgSQL_expr")?.get("query")?.as_str()
}

/// The statements under `key`: absent means none.
fn stmts<'v>(node: &'v Value, key: &str) -> &'v [Value] {
    node.get(key).and_then(Value::as_array).map_or(&[], Vec::as_slice)
}

/// The expression a `SELECT <expr>` wrapper selects.
fn sole_target(parsed: &pg_query::ParseResult) -> Option<&pb::Node> {
    let Some(N::SelectStmt(select)) = crate::ast::first_stmt(&parsed.protobuf) else {
        return None;
    };
    let [target] = select.target_list.as_slice() else {
        return None;
    };
    match target.node.as_ref()? {
        N::ResTarget(target) => target.val.as_deref(),
        _ => None,
    }
}

impl<'a> Flow<'a> {
    fn new(f: &'a PgFn, function: &Value, cx: Context<'a>) -> Option<Self> {
        let mut flow = Flow {
            cx,
            f,
            kinds: HashMap::new(),
            datums: Vec::new(),
            always_not_null: HashSet::new(),
            initial: Variables::new(),
            loops: Vec::new(),
            handlers: Vec::new(),
            returns: Vec::new(),
            exits: Vec::new(),
            rows: Vec::new(),
        };
        let datums = function.get("datums")?.as_array()?;

        // An integer FOR loop declares its own variable; two loops may use
        // the same name. Any other name declared twice is a nested block
        // shadowing an outer variable, which names alone cannot tell apart.
        let mut loop_vars: HashMap<String, usize> = HashMap::new();
        for stmt in crate::call_graph::descendants(function, "PLpgSQL_stmt_fori") {
            if let Some(name) = stmt.pointer("/var/PLpgSQL_var/refname").and_then(Value::as_str) {
                *loop_vars.entry(name.to_string()).or_default() += 1;
            }
        }
        let mut declared: HashMap<&str, usize> = HashMap::new();
        for datum in datums {
            let name = datum
                .get("PLpgSQL_var")
                .or_else(|| datum.get("PLpgSQL_rec"))
                .and_then(|d| d.get("refname"))
                .and_then(Value::as_str);
            if let Some(name) = name {
                *declared.entry(name).or_default() += 1;
            }
        }
        for (name, count) in &declared {
            // Every block with an EXCEPTION clause has its own `sqlstate` and
            // `sqlerrm`, set only inside its handlers.
            if matches!(*name, "sqlstate" | "sqlerrm") {
                continue;
            }
            if *count > 1 && loop_vars.get(*name).copied().unwrap_or(0) != *count {
                log::debug!("{}.{}: `{name}` is declared more than once", f.schema, f.name);
                return None;
            }
        }

        let inputs: HashSet<&str> = f.args.iter().map(|a| a.name.as_str()).collect();
        let no_variables = Variables::new();
        for datum in datums {
            let mut initial_json: Option<Arc<JsonNode>> = None;
            let (target, variable) = if let Some(var) = datum.get("PLpgSQL_var") {
                let name = var.get("refname")?.as_str()?.to_string();
                let kind = match flow.argument_type(&name) {
                    Some(type_oid) => flow.kind_of_type(type_oid, false),
                    None => flow.kind_of_declaration(
                        var.pointer("/datatype/PLpgSQL_type/typname").and_then(Value::as_str).unwrap_or(""),
                    ),
                };
                // A default is evaluated again whenever the block is
                // entered, by which time other variables may have changed:
                // only what it proves on its own counts.
                let default = var
                    .get("default_val")
                    .and_then(expr_query)
                    .map(|expr| flow.evaluate(&no_variables, expr, None));
                let default_not_null = default.as_ref().is_some_and(|value| value.not_null);
                // A local without a default starts out NULL: no JSON yet.
                initial_json = match default {
                    Some(value) => value.json,
                    None if inputs.contains(name.as_str()) => None,
                    None => Some(Arc::new(JsonNode::of(JsonShape::Never))),
                };
                if var.get("notnull").and_then(Value::as_bool) == Some(true) {
                    flow.always_not_null.insert(name.clone());
                }
                let not_null = default_not_null
                    || flow.always_not_null.contains(&name)
                    || (f.is_strict && inputs.contains(name.as_str()));
                (Some(Target::Var(name.clone())), Some((name, kind, not_null)))
            } else if let Some(rec) = datum.get("PLpgSQL_rec") {
                let name = rec.get("refname")?.as_str()?.to_string();
                let kind = match flow.argument_type(&name) {
                    Some(type_oid) => flow.kind_of_type(type_oid, true),
                    None => Kind::Row(None),
                };
                let not_null = f.is_strict && inputs.contains(name.as_str());
                (Some(Target::Var(name.clone())), Some((name, kind, not_null)))
            } else if let Some(field) = datum.get("PLpgSQL_recfield") {
                let parent = datum_number(field.get("recparentno"));
                let target = match flow.datums.get(parent)? {
                    Some(Target::Var(record)) => Some(Target::Field(
                        record.clone(),
                        field.get("fieldname")?.as_str()?.to_string(),
                    )),
                    _ => None,
                };
                (target, None)
            } else {
                (None, None)
            };
            flow.datums.push(target);
            if let Some((name, kind, not_null)) = variable {
                let type_oid = match kind {
                    Kind::Row(type_oid) => type_oid,
                    _ => None,
                };
                let declared_type = flow.argument_type(&name).or_else(|| {
                    let typname = datum.pointer("/PLpgSQL_var/datatype/PLpgSQL_type/typname")?.as_str()?;
                    flow.declared_type(typname)
                });
                flow.kinds.insert(name.clone(), kind);
                flow.initial.insert(
                    name,
                    Variable {
                        not_null,
                        fields: BTreeSet::new(),
                        type_oid,
                        declared_type,
                        json: initial_json.filter(|_| flow.is_json_type(declared_type)),
                    },
                );
            }
        }
        Some(flow)
    }

    /// The declared type of the argument (of any mode) called `name`.
    fn argument_type(&self, name: &str) -> Option<OID> {
        self.f
            .args
            .iter()
            .chain(&self.f.out_args)
            .find(|arg| arg.name == name)
            .map(|arg| arg.type_oid)
    }

    /// The type a declaration names, as written (`int`, `numeric(10, 2)`,
    /// `app.status[]`). `None` for what only the catalog of the moment can
    /// say (`t.col%TYPE`) or that does not read as a type.
    fn declared_type(&self, typname: &str) -> Option<OID> {
        if typname.contains('%') {
            return None;
        }
        let parsed = pg_query::parse(&format!("SELECT NULL::{typname}")).ok()?;
        let Some(N::TypeCast(cast)) = sole_target(&parsed)?.node.as_ref() else {
            return None;
        };
        self.cx
            .composite_index
            .resolve_type_name(cast.type_name.as_ref()?, self.cx.rel_index.search_path())
    }

    /// Whether a variable declared as `declared_type` holds json / jsonb
    /// (or a domain over one): only then is what it was assigned still the
    /// JSON that was built, and not its text.
    fn is_json_type(&self, declared_type: Option<OID>) -> bool {
        declared_type.is_some_and(|oid| {
            matches!(self.cx.composite_index.base_type(oid), JSON_OID | JSONB_OID)
        })
    }

    fn kind_of_type(&self, type_oid: OID, is_record: bool) -> Kind {
        if self.cx.composite_index.is_row_type(type_oid) {
            Kind::Row(Some(type_oid))
        } else if is_record {
            Kind::Row(None)
        } else {
            Kind::Scalar
        }
    }

    /// The kind of a variable from its declared type, as written.
    fn kind_of_declaration(&self, typname: &str) -> Kind {
        let typname = typname.trim();
        let lower = typname.to_lowercase();
        if lower.ends_with(']') {
            return Kind::Scalar;
        }
        if lower == "record" {
            return Kind::Row(None);
        }
        if let Some(relation) = lower.strip_suffix("%rowtype") {
            return match self.row_type_named(&typname[..relation.len()]) {
                Some(type_oid) => Kind::Row(Some(type_oid)),
                None => Kind::Unknown,
            };
        }
        if lower.contains('%') {
            return Kind::Unknown;
        }
        match self.row_type_named(typname) {
            Some(type_oid) => Kind::Row(Some(type_oid)),
            None => Kind::Scalar,
        }
    }

    fn row_type_named(&self, name: &str) -> Option<OID> {
        static NAME: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r#"^\s*("[^"]+"|[\w$]+)\s*(?:\.\s*("[^"]+"|[\w$]+))?\s*$"#).unwrap());
        let parts = NAME.captures(name)?;
        let first = ident(parts.get(1)?.as_str());
        let (schema, name) = match parts.get(2) {
            Some(second) => (Some(first), ident(second.as_str())),
            None => (None, first),
        };
        self.cx
            .composite_index
            .row_type_named(schema.as_deref(), &name, self.cx.rel_index.search_path())
    }

    fn result(&self) -> Inferred {
        let all = |facts: &mut dyn Iterator<Item = bool>| {
            let mut any = false;
            let mut every = true;
            for fact in facts {
                any = true;
                every &= fact;
            }
            any && every
        };
        if self.f.out_args.is_empty() {
            let return_not_null = all(&mut self.returns.iter().map(|value| value.not_null));
            let mut values = self.returns.iter();
            let mut return_fields = values.next().map(|value| value.fields.clone()).unwrap_or_default();
            for value in values {
                return_fields.retain(|field| value.fields.contains(field));
            }
            if !return_not_null {
                return_fields.clear();
            }
            // JSON of a known shape whichever `RETURN` is taken. `RETURN
            // NULL` returns no JSON at all, so it says nothing of the shape.
            let return_json = if !self.f.returns_set && self.is_json_type(Some(self.f.return_type_oid)) {
                self.returns
                    .iter()
                    .filter(|value| !value.null)
                    .map(|value| value.json.as_deref().cloned())
                    .collect::<Option<Vec<JsonNode>>>()
                    .and_then(|shapes| shapes.into_iter().reduce(JsonNode::join))
                    // Only ever NULL: nothing to describe.
                    .filter(|json| json.shape != JsonShape::Never)
            } else {
                None
            };
            return Inferred {
                return_not_null,
                out_not_null: Vec::new(),
                return_fields,
                return_json,
            };
        }
        let out_not_null = self
            .f
            .out_args
            .iter()
            .enumerate()
            .map(|(i, out)| {
                if self.f.returns_set {
                    all(&mut self.rows.iter().map(|row| row.get(i).copied().unwrap_or(false)))
                } else {
                    all(&mut self
                        .exits
                        .iter()
                        .map(|vars| vars.get(&out.name).is_some_and(|v| v.not_null)))
                }
            })
            .collect();
        Inferred {
            return_not_null: false,
            out_not_null,
            return_fields: BTreeSet::new(),
            return_json: None,
        }
    }

    // ---- SQL ----------------------------------------------------------

    fn analyzer<'s>(&'s self, vars: &'s Variables) -> ViewNullabilityAnalyzer<'s> {
        let analyzer = ViewNullabilityAnalyzer::new(self.cx.rel_index, self.cx.view_nullability_cache)
            .with_composite_index(self.cx.composite_index)
            .with_fn_index(Some(self.cx.fn_index))
            .with_variables(vars);
        match self.cx.trigger_index {
            Some(triggers) => analyzer.with_trigger_index(triggers),
            None => analyzer,
        }
    }

    /// The output columns of a statement, when their number is known.
    fn columns(&self, vars: &Variables, parsed: &pg_query::ParseResult) -> Option<Vec<OutputColumn>> {
        self.analyzer(vars).analyze_parsed(&parsed.protobuf).ok()?.columns
    }

    /// Whether a statement returns exactly one row, whatever the data.
    fn one_row(&self, parsed: &pg_query::ParseResult) -> bool {
        crate::cardinality_inference::CardinalityAnalyzer::new(self.cx.rel_index)
            .with_fn_index(Some(self.cx.fn_index))
            .infer_parsed(&parsed.protobuf)
            .is_ok_and(|inference| {
                inference.cardinality == crate::cardinality_inference::InferredCardinality::One
            })
    }

    /// An expression's value: whether it is not NULL and, when it is a row
    /// (of type `row_type`, unless a cast in it says which), which of its
    /// fields are not NULL: those of another variable, of a row constructor,
    /// or of the row a called function returns.
    fn evaluate(&self, vars: &Variables, expr: &str, row_type: Option<OID>) -> AssignedValue {
        let Ok(parsed) = pg_query::parse(&format!("SELECT {expr}")) else {
            return AssignedValue::default();
        };
        let target = sole_target(&parsed);
        if let Some(N::ColumnRef(col_ref)) = target.and_then(|n| n.node.as_ref()) {
            if let [name] = col_ref.fields.as_slice() {
                if let Some(variable) = crate::ast::string_value(name).and_then(|name| vars.get(name)) {
                    return AssignedValue::of(variable);
                }
            }
        }
        let columns = self.columns(vars, &parsed);
        let only = match columns.as_deref() {
            Some([only]) => Some(only),
            _ => None,
        };
        let not_null = only.is_some_and(|only| only.nullability.is_not_null());
        let fields = match target {
            Some(target) if not_null => self.row_fields(vars, target, row_type),
            _ => BTreeSet::new(),
        };
        let null = matches!(
            target.map(crate::ast::strip_cast).and_then(|n| n.node.as_ref()),
            Some(N::AConst(constant)) if constant.isnull
        );
        // What the expression builds; for a literal (`'{}'`, `'[]'::jsonb`),
        // what it reads as, which counts where the value is kept as JSON;
        // for `NULL`, no JSON.
        let json = match only.and_then(|only| only.json.clone()) {
            Some(json) => Some(json.closed()),
            None if null => Some(JsonNode::of(JsonShape::Never)),
            None => target.and_then(crate::view_nullability::json_literal),
        }
        .map(Arc::new);
        AssignedValue { not_null, fields, json, null }
    }

    /// The fields of a row-valued expression that are not NULL.
    fn row_fields(&self, vars: &Variables, expr: &pb::Node, row_type: Option<OID>) -> BTreeSet<String> {
        match expr.node.as_ref() {
            Some(N::TypeCast(cast)) => {
                let named = cast.type_name.as_ref().and_then(|type_name| {
                    match crate::ast::names(&type_name.names).as_slice() {
                        [name] => self.row_type(None, name),
                        [schema, name] => self.row_type(Some(schema), name),
                        _ => None,
                    }
                });
                match cast.arg.as_deref() {
                    Some(arg) => self.row_fields(vars, arg, named.or(row_type)),
                    None => BTreeSet::new(),
                }
            }
            // `(a, b)`: the fields of the type it becomes, in order.
            Some(N::RowExpr(row)) => {
                let names = row_type
                    .and_then(|type_oid| self.cx.composite_index.attribute_names(type_oid))
                    .unwrap_or_default();
                if names.len() != row.args.len() {
                    return BTreeSet::new();
                }
                let analyzer = self.analyzer(vars);
                names
                    .iter()
                    .zip(&row.args)
                    .filter(|(_, arg)| analyzer.value_not_null(arg))
                    .map(|(name, _)| name.to_string())
                    .collect()
            }
            Some(N::FuncCall(call)) => crate::call_graph::call_target(&call.funcname)
                .and_then(|target| self.cx.fn_index.resolve_unique(&target))
                .map(|callee| callee.return_fields_not_null.clone())
                .unwrap_or_default(),
            _ => BTreeSet::new(),
        }
    }

    fn row_type(&self, schema: Option<&str>, name: &str) -> Option<OID> {
        self.cx
            .composite_index
            .row_type_named(schema, name, self.cx.rel_index.search_path())
    }

    /// The row type a variable is declared as.
    fn declared_row_type(&self, name: &str) -> Option<OID> {
        match self.kinds.get(name) {
            Some(Kind::Row(row_type)) => *row_type,
            _ => None,
        }
    }

    // ---- assignment ---------------------------------------------------

    fn assign(&self, vars: &mut Variables, target: &Target, value: AssignedValue) {
        match target {
            Target::Var(name) => {
                if let Some(variable) = vars.get_mut(name) {
                    variable.not_null = value.not_null || self.always_not_null.contains(name);
                    variable.fields = value.fields;
                    variable.json = value.json.filter(|_| self.is_json_type(variable.declared_type));
                }
            }
            Target::Field(name, field) => {
                if let Some(variable) = vars.get_mut(name) {
                    if value.not_null {
                        variable.fields.insert(field.clone());
                    } else {
                        variable.fields.remove(field);
                    }
                }
            }
        }
    }

    fn assign_null(&self, vars: &mut Variables, targets: &[Target]) {
        for target in targets {
            self.assign(vars, target, AssignedValue::default());
        }
    }

    /// What an `INTO` clause (or a loop's variable list) assigns to.
    fn targets(&self, target: Option<&Value>) -> Result<Vec<Target>, String> {
        let Some(target) = target else {
            return Ok(Vec::new());
        };
        if let Some(row) = target.get("PLpgSQL_row") {
            return stmts(row, "fields")
                .iter()
                .map(|field| {
                    self.datums
                        .get(datum_number(field.get("varno")))
                        .cloned()
                        .flatten()
                        .map(|target| field_of_scalar(target, field.get("name").and_then(Value::as_str)))
                        .ok_or_else(|| "an INTO target that is not a variable".to_string())
                })
                .collect();
        }
        let name = target
            .get("PLpgSQL_rec")
            .or_else(|| target.get("PLpgSQL_var"))
            .and_then(|t| t.get("refname"))
            .and_then(Value::as_str)
            .ok_or("an INTO target of an unknown kind")?;
        Ok(vec![Target::Var(name.to_string())])
    }

    /// What each target holds once a row with `columns` has been stored in
    /// them.
    fn row_values(&self, targets: &[Target], columns: Option<&[OutputColumn]>) -> Vec<(Target, AssignedValue)> {
        let not_null = |column: &OutputColumn| column.nullability.is_not_null();

        // One row variable takes the whole row, its fields filled in order.
        if let [Target::Var(name)] = targets {
            let row_type = match self.kinds.get(name) {
                Some(Kind::Row(row_type)) => Some(*row_type),
                Some(Kind::Unknown) | None => return vec![(targets[0].clone(), AssignedValue::default())],
                Some(Kind::Scalar) => None,
            };
            if let Some(row_type) = row_type {
                let value = match (columns, row_type) {
                    (None, _) => AssignedValue::default(),
                    // One column into a composite variable may be a value of
                    // that composite type, stored whole.
                    (Some([only]), Some(_)) => AssignedValue::scalar(not_null(only)),
                    (Some(columns), Some(type_oid)) => {
                        let names = self.cx.composite_index.attribute_names(type_oid).unwrap_or_default();
                        let fields = if names.len() == columns.len() {
                            names
                                .iter()
                                .zip(columns)
                                .filter(|(_, column)| not_null(column))
                                .map(|(name, _)| name.to_string())
                                .collect()
                        } else {
                            BTreeSet::new()
                        };
                        AssignedValue { not_null: true, fields, json: None, null: false }
                    }
                    (Some(columns), None) => AssignedValue {
                        not_null: true,
                        fields: columns
                            .iter()
                            .filter(|column| not_null(column) && !column.name.is_empty())
                            .map(|column| column.name.clone())
                            .collect(),
                        json: None,
                        null: false,
                    },
                };
                return vec![(targets[0].clone(), value)];
            }
        }

        targets
            .iter()
            .enumerate()
            .map(|(i, target)| {
                let known = match target {
                    Target::Var(name) => self.kinds.get(name).is_some_and(|kind| *kind != Kind::Unknown),
                    Target::Field(..) => true,
                };
                let column = columns.and_then(|columns| columns.get(i));
                let mut value = AssignedValue::scalar(known && column.is_some_and(not_null));
                if let (Target::Var(_), true) = (target, known) {
                    value.json = column
                        .and_then(|column| column.json.clone())
                        .map(|json| Arc::new(json.closed()));
                }
                (target.clone(), value)
            })
            .collect()
    }

    // ---- conditions ---------------------------------------------------

    /// The states in which `cond` is true, and in which it is not (false or
    /// NULL: either way the `IF` goes on to its next branch).
    fn branch(&self, state: State, cond: Option<&str>) -> (State, State) {
        let found = state.found;
        let mut when_true = State::of(state.vars);
        let mut otherwise = when_true.clone();
        let parsed = cond.and_then(|cond| pg_query::parse(&format!("SELECT {cond}")).ok());
        if let Some(expr) = parsed.as_ref().and_then(sole_target) {
            self.learn(expr, true, found.as_deref(), &mut when_true.vars);
            self.learn(expr, false, found.as_deref(), &mut otherwise.vars);
        }
        (when_true, otherwise)
    }

    /// Record in `vars` what follows from `expr` being true (`holds`), or
    /// from it not being true.
    fn learn(&self, expr: &pb::Node, holds: bool, found: Option<&[(Target, AssignedValue)]>, vars: &mut Variables) {
        match expr.node.as_ref() {
            Some(N::NullTest(test)) => {
                let is_not_null = test.nulltesttype() == pb::NullTestType::IsNotNull;
                if is_not_null == holds {
                    if let Some(arg) = test.arg.as_deref() {
                        self.learn_not_null(arg, vars);
                    }
                }
            }
            Some(N::ColumnRef(_)) if is_found(expr) && holds => {
                for (target, value) in found.unwrap_or_default() {
                    self.assign(vars, target, value.clone());
                }
            }
            Some(N::BoolExpr(bool_expr)) => match bool_expr.boolop() {
                pb::BoolExprType::AndExpr if holds => {
                    for arg in &bool_expr.args {
                        self.learn(arg, true, found, vars);
                    }
                }
                pb::BoolExprType::OrExpr if !holds => {
                    for arg in &bool_expr.args {
                        self.learn(arg, false, found, vars);
                    }
                }
                pb::BoolExprType::NotExpr => {
                    let Some(arg) = bool_expr.args.first() else {
                        return;
                    };
                    // `NOT e` true means `e` false. `NOT e` not true means
                    // `e` true only when `e` cannot be NULL.
                    if holds {
                        self.learn(arg, false, found, vars);
                    } else if never_null(arg) {
                        self.learn(arg, true, found, vars);
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }

    /// `arg` is known not to be NULL: a variable, or a field of one (which
    /// makes the record not NULL too).
    fn learn_not_null(&self, arg: &pb::Node, vars: &mut Variables) {
        let (name, field) = match crate::ast::strip_cast(arg).node.as_ref() {
            Some(N::ColumnRef(col_ref)) => match col_ref.fields.as_slice() {
                [name] => (crate::ast::string_value(name), None),
                [name, field] => (crate::ast::string_value(name), crate::ast::string_value(field)),
                _ => return,
            },
            Some(N::AIndirection(ind)) => {
                let (Some(N::ColumnRef(col_ref)), [field]) =
                    (ind.arg.as_deref().and_then(|a| a.node.as_ref()), ind.indirection.as_slice())
                else {
                    return;
                };
                match (col_ref.fields.as_slice(), crate::ast::string_value(field)) {
                    ([name], Some(field)) => (crate::ast::string_value(name), Some(field)),
                    _ => return,
                }
            }
            _ => return,
        };
        let Some(variable) = name.and_then(|name| vars.get_mut(name)) else {
            return;
        };
        variable.not_null = true;
        if let Some(field) = field {
            variable.fields.insert(field.to_string());
        }
    }

    // ---- statements ---------------------------------------------------

    fn exec_list(&mut self, list: &[Value], state: State) -> Step {
        let mut state = state;
        for stmt in list {
            match self.exec_stmt(stmt, state)? {
                Some(next) => state = next,
                None => return Ok(None),
            }
        }
        Ok(Some(state))
    }

    fn exec_stmt(&mut self, stmt: &Value, mut state: State) -> Step {
        let (kind, node) = stmt
            .as_object()
            .and_then(|object| object.iter().next())
            .ok_or("a statement that is not an object")?;

        // An error raised here reaches the handlers of the enclosing blocks
        // with the variables as they are now.
        for reached in &mut self.handlers {
            join_into(reached, &state.vars);
        }
        if kind != "PLpgSQL_stmt_if" {
            state.found = None;
        }

        let after = self.exec_kind(kind, node, state)?;
        // A statement that stores into several variables may raise between
        // two of them: a handler can see any mix of before and after.
        if let Some(after) = &after {
            for reached in &mut self.handlers {
                join_into(reached, &after.vars);
            }
        }
        Ok(after)
    }

    fn exec_kind(&mut self, kind: &str, node: &Value, mut state: State) -> Step {
        match kind {
            "PLpgSQL_stmt_block" => self.exec_block(node, state),
            "PLpgSQL_stmt_assign" => self.exec_assign(node, state),
            "PLpgSQL_stmt_execsql" => self.exec_sql(node, state),
            "PLpgSQL_stmt_if" => self.exec_if(node, state),
            "PLpgSQL_stmt_case" => {
                // Without ELSE a CASE that matches nothing raises; keeping
                // the path through it anyway only loses facts.
                let mut result = Some(state.clone());
                for when in stmts(node, "case_when_list") {
                    let branch = stmts(when.get("PLpgSQL_case_when").unwrap_or(&Value::Null), "stmts");
                    result = join(result, self.exec_list(branch, state.clone())?);
                }
                Ok(join(result, self.exec_list(stmts(node, "else_stmts"), state)?))
            }
            "PLpgSQL_stmt_loop" | "PLpgSQL_stmt_while" | "PLpgSQL_stmt_fori" | "PLpgSQL_stmt_fors"
            | "PLpgSQL_stmt_forc" | "PLpgSQL_stmt_dynfors" | "PLpgSQL_stmt_foreach_a" => {
                self.exec_loop(kind, node, state)
            }
            "PLpgSQL_stmt_exit" => {
                if node.get("label").is_some() {
                    return Err("EXIT or CONTINUE with a label".into());
                }
                let frame = self.loops.last_mut().ok_or("EXIT outside a loop")?;
                if node.get("is_exit").and_then(Value::as_bool) == Some(true) {
                    frame.breaks.push(state.vars.clone());
                } else {
                    frame.continues.push(state.vars.clone());
                }
                Ok(node.get("cond").map(|_| state))
            }
            "PLpgSQL_stmt_return" => {
                if self.f.out_args.is_empty() {
                    let value = match node.get("expr").and_then(expr_query) {
                        Some(expr) => {
                            let row_type = Some(self.f.return_type_oid)
                                .filter(|type_oid| self.cx.composite_index.is_row_type(*type_oid));
                            self.evaluate(&state.vars, expr, row_type)
                        }
                        None => node
                            // Absent may be datum 0 or no variable at all.
                            .get("retvarno")
                            .and_then(|number| self.variable_number(Some(number)))
                            .and_then(|name| state.vars.get(&name))
                            .map(AssignedValue::of)
                            .unwrap_or_default(),
                    };
                    self.returns.push(value);
                } else if !self.f.returns_set {
                    self.exits.push(state.vars);
                }
                Ok(None)
            }
            "PLpgSQL_stmt_return_next" => {
                let row = self
                    .f
                    .out_args
                    .iter()
                    .map(|out| state.vars.get(&out.name).is_some_and(|v| v.not_null))
                    .collect();
                self.rows.push(row);
                Ok(Some(state))
            }
            "PLpgSQL_stmt_return_query" => {
                let columns = node
                    .get("query")
                    .and_then(expr_query)
                    .and_then(|query| pg_query::parse(query).ok())
                    .and_then(|parsed| self.columns(&state.vars, &parsed))
                    .filter(|columns| columns.len() == self.f.out_args.len());
                self.rows.push(match columns {
                    Some(columns) => columns.iter().map(|c| c.nullability.is_not_null()).collect(),
                    None => vec![false; self.f.out_args.len()],
                });
                Ok(Some(state))
            }
            "PLpgSQL_stmt_raise" => {
                let raises = node.get("elog_level").and_then(Value::as_i64).is_some_and(|l| l >= ELOG_ERROR);
                Ok((!raises).then_some(state))
            }
            "PLpgSQL_stmt_perform" | "PLpgSQL_stmt_assert" | "PLpgSQL_stmt_commit" | "PLpgSQL_stmt_rollback"
            | "PLpgSQL_stmt_open" | "PLpgSQL_stmt_close" => Ok(Some(state)),
            "PLpgSQL_stmt_call" => {
                // `CALL p(v)` stores an INOUT argument's result back in `v`.
                if let Some(parsed) = node.get("expr").and_then(expr_query).and_then(|q| pg_query::parse(q).ok()) {
                    for (node, _, _, _) in parsed.protobuf.nodes() {
                        if let pg_query::NodeRef::ColumnRef(col_ref) = node {
                            if let Some(name) = col_ref.fields.first().and_then(crate::ast::string_value) {
                                self.assign(&mut state.vars, &Target::Var(name.to_string()), AssignedValue::default());
                            }
                        }
                    }
                    Ok(Some(state))
                } else {
                    Err("a CALL that does not parse".into())
                }
            }
            "PLpgSQL_stmt_getdiag" => {
                for item in stmts(node, "diag_items") {
                    if let Some(name) = self.variable_number(item.pointer("/PLpgSQL_diag_item/target")) {
                        self.assign(&mut state.vars, &Target::Var(name), AssignedValue::scalar(true));
                    }
                }
                Ok(Some(state))
            }
            "PLpgSQL_stmt_dynexecute" | "PLpgSQL_stmt_fetch" => {
                let targets = self.targets(node.get("target"))?;
                self.assign_null(&mut state.vars, &targets);
                Ok(Some(state))
            }
            other => Err(format!("statement kind {other}")),
        }
    }

    /// The variable a datum number names.
    fn variable_number(&self, number: Option<&Value>) -> Option<String> {
        match self.datums.get(datum_number(number))? {
            Some(Target::Var(name)) => Some(name.clone()),
            _ => None,
        }
    }

    fn exec_block(&mut self, node: &Value, state: State) -> Step {
        let body = stmts(node, "body");
        let Some(exceptions) = node.get("exceptions") else {
            return self.exec_list(body, state);
        };
        self.handlers.push(state.vars.clone());
        let result = self.exec_list(body, state);
        let reached = self.handlers.pop().unwrap_or_default();
        let mut result = result?;
        for handler in stmts(exceptions.get("PLpgSQL_exception_block").unwrap_or(&Value::Null), "exc_list") {
            let action = stmts(handler.get("PLpgSQL_exception").unwrap_or(&Value::Null), "action");
            result = join(result, self.exec_list(action, State::of(reached.clone()))?);
        }
        Ok(result)
    }

    fn exec_assign(&mut self, node: &Value, mut state: State) -> Step {
        let text = node.get("expr").and_then(expr_query).ok_or("an assignment without an expression")?;
        let parts = ASSIGN_TARGET.captures(text).ok_or("an assignment target that is not understood")?;
        let name = ident(&parts[1]);
        if !state.vars.contains_key(&name) {
            return Err(format!("assignment to `{name}`, which is not a variable"));
        }
        let path = parts[2].trim();
        let expr = &parts[3];
        if path.is_empty() {
            let value = self.evaluate(&state.vars, expr, self.declared_row_type(&name));
            self.assign(&mut state.vars, &Target::Var(name), value);
        } else if path.starts_with('[') {
            // Storing an element never makes the array NULL, and says
            // nothing new about it. A subscripted jsonb is no longer the
            // value that was built.
            if let Some(variable) = state.vars.get_mut(&name) {
                variable.json = None;
            }
        } else {
            let fields: Vec<&str> = path[1..].split(['.', '[']).collect();
            let field = ident(fields[0]);
            let value = if fields.len() == 1 {
                AssignedValue::scalar(self.evaluate(&state.vars, expr, None).not_null)
            } else {
                // Part of the field changes: nothing is known of the whole.
                AssignedValue::default()
            };
            self.assign(&mut state.vars, &Target::Field(name, field), value);
        }
        Ok(Some(state))
    }

    fn exec_sql(&mut self, node: &Value, mut state: State) -> Step {
        if node.get("into").and_then(Value::as_bool) != Some(true) {
            return Ok(Some(state));
        }
        let targets = self.targets(node.get("target"))?;
        let strict = node.get("strict").and_then(Value::as_bool) == Some(true);
        let parsed = node
            .get("sqlstmt")
            .and_then(expr_query)
            .and_then(|query| pg_query::parse(query).ok());
        let (columns, certain_row) = match &parsed {
            Some(parsed) => (self.columns(&state.vars, parsed), strict || self.one_row(parsed)),
            None => (None, strict),
        };
        let values = self.row_values(&targets, columns.as_deref());
        if certain_row {
            for (target, value) in values {
                self.assign(&mut state.vars, &target, value);
            }
        } else {
            // No row stores NULL in every target; `FOUND` tells which.
            self.assign_null(&mut state.vars, &targets);
            state.found = Some(values);
        }
        Ok(Some(state))
    }

    fn exec_if(&mut self, node: &Value, state: State) -> Step {
        let (when_true, mut otherwise) = self.branch(state, node.get("cond").and_then(expr_query));
        let mut result = self.exec_list(stmts(node, "then_body"), when_true)?;
        for elsif in stmts(node, "elsif_list") {
            let elsif = elsif.get("PLpgSQL_if_elsif").unwrap_or(&Value::Null);
            let (when_true, rest) = self.branch(otherwise, elsif.get("cond").and_then(expr_query));
            result = join(result, self.exec_list(stmts(elsif, "stmts"), when_true)?);
            otherwise = rest;
        }
        Ok(join(result, self.exec_list(stmts(node, "else_body"), otherwise)?))
    }

    fn exec_loop(&mut self, kind: &str, node: &Value, state: State) -> Step {
        // What the loop assigns on every pass: its own variable(s).
        let loop_targets = match kind {
            "PLpgSQL_stmt_fori" => node
                .pointer("/var/PLpgSQL_var/refname")
                .and_then(Value::as_str)
                .map(|name| vec![Target::Var(name.to_string())])
                .ok_or("a FOR loop without a variable")?,
            "PLpgSQL_stmt_fors" | "PLpgSQL_stmt_forc" | "PLpgSQL_stmt_dynfors" => self.targets(node.get("var"))?,
            "PLpgSQL_stmt_foreach_a" => match self.variable_number(node.get("varno")) {
                Some(name) => vec![Target::Var(name)],
                None => return Err("a FOREACH target that is not a variable".into()),
            },
            _ => Vec::new(),
        };
        let query = (kind == "PLpgSQL_stmt_fors")
            .then(|| node.get("query").and_then(expr_query).and_then(|q| pg_query::parse(q).ok()))
            .flatten();

        let mut head = state.vars;
        let mut breaks: Vec<Variables> = Vec::new();
        let mut settled = false;
        for pass_number in 0..MAX_LOOP_PASSES {
            let mut pass = State::of(head.clone());
            match kind {
                "PLpgSQL_stmt_fori" => {
                    for target in &loop_targets {
                        self.assign(&mut pass.vars, target, AssignedValue::scalar(true));
                    }
                }
                "PLpgSQL_stmt_fors" => {
                    let columns = query.as_ref().and_then(|parsed| self.columns(&pass.vars, parsed));
                    for (target, value) in self.row_values(&loop_targets, columns.as_deref()) {
                        self.assign(&mut pass.vars, &target, value);
                    }
                }
                _ => self.assign_null(&mut pass.vars, &loop_targets),
            }
            self.loops.push(LoopFrame::default());
            let end = self.exec_list(stmts(node, "body"), pass);
            let frame = self.loops.pop().unwrap_or_default();
            let end = end?;

            let mut next = head.clone();
            if let Some(end) = &end {
                join_into(&mut next, &end.vars);
            }
            for vars in &frame.continues {
                join_into(&mut next, vars);
            }
            breaks.extend(frame.breaks);
            // A shape still changing after a few passes is being grown by
            // the loop: it has no one shape.
            if pass_number >= JSON_SETTLE_PASSES {
                for (name, variable) in next.iter_mut() {
                    if head.get(name).is_some_and(|before| before.json != variable.json) {
                        variable.json = None;
                    }
                }
            }
            if next == head {
                settled = true;
                break;
            }
            head = next;
        }
        if !settled {
            return Err("a loop whose state does not settle".into());
        }

        let mut after = head;
        for vars in &breaks {
            join_into(&mut after, vars);
        }
        // Whether the loop variable keeps its last value is not relied on.
        self.assign_null(&mut after, &loop_targets);
        Ok(Some(State::of(after)))
    }
}

/// A datum number as libpg_query prints it: left out when it is 0.
fn datum_number(number: Option<&Value>) -> usize {
    number.and_then(Value::as_u64).unwrap_or(0) as usize
}

/// `FOUND`
fn is_found(expr: &pb::Node) -> bool {
    matches!(crate::ast::column_ref(expr), Some((None, name)) if name == "found")
}

/// An expression that is true or false, never NULL: tests for NULL, `FOUND`,
/// and AND / OR / NOT of those.
fn never_null(expr: &pb::Node) -> bool {
    match expr.node.as_ref() {
        Some(N::NullTest(_)) => true,
        Some(N::ColumnRef(_)) => is_found(expr),
        Some(N::BoolExpr(bool_expr)) => bool_expr.args.iter().all(never_null),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composite_index::RawAttr;
    use crate::pg_constraint::{Constraint, NotNullConstraint};
    use crate::pg_fn::PgArg;
    use crate::pg_id::PgId;
    use crate::pg_rel::{PgRel, PgRelKind};

    const INT4: OID = 23;
    const USERS_ROW: OID = 5001;
    const PAIR: OID = 5002;

    /// `users (id not null, name, email not null)`
    fn rel_index() -> RelIndex {
        let mut rel_index = RelIndex::default();
        let not_null = |column: &str| {
            Constraint::NotNull(NotNullConstraint {
                name: format!("users_{column}_not_null").into(),
                column: column.into(),
            })
        };
        rel_index.insert(
            1001,
            PgRel {
                oid: 1001,
                id: PgId::new(Some("public".into()), "users".into()),
                kind: PgRelKind::Table,
                constraints: vec![not_null("id"), not_null("email")],
                columns: vec!["id".into(), "name".into(), "email".into()],
                column_types: vec![],
            },
        );
        rel_index
    }

    /// The row type of `users`, and `pair (a, b)` with nothing annotated.
    fn composite_index() -> CompositeIndex {
        let mut index = CompositeIndex::empty();
        let attrs = |names: &[&str]| names.iter().map(|name| RawAttr::new(name, INT4, None)).collect();
        index.insert_composite(USERS_ROW, None, attrs(&["id", "name", "email"]));
        index.insert_name("public", "users", USERS_ROW);
        index.insert_composite(PAIR, None, attrs(&["a", "b"]));
        index.insert_name("public", "pair", PAIR);
        index
    }

    fn arg(name: &str, type_oid: OID) -> PgArg {
        PgArg {
            name: name.to_string(),
            type_oid,
            has_default: false,
            default_is_null: false,
            nullable: true,
            nullable_due_to_join: false,
            json: None,
        }
    }

    /// A function `public.<name>(<args>)` with `outs` as OUT parameters and
    /// `body` between `$$`s.
    fn function(oid: OID, name: &str, args: &[&str], outs: &[&str], body: &str) -> PgFn {
        let declare = |mode: &str, names: &[&str]| {
            names.iter().map(|n| format!("{mode} {n} int")).collect::<Vec<_>>()
        };
        let params = [declare("in", args), declare("out", outs)].concat().join(", ");
        let returns = if outs.is_empty() { "returns int" } else { "" };
        PgFn {
            oid,
            schema: "public".to_string(),
            name: name.to_string(),
            args: args.iter().map(|name| arg(name, INT4)).collect(),
            out_args: outs.iter().map(|name| arg(name, INT4)).collect(),
            return_type_oid: INT4,
            returns_set: false,
            is_strict: false,
            return_not_null: false,
            return_fields_not_null: BTreeSet::new(),
            return_json: None,
            return_json_rounds: 0,
            is_procedure: false,
            overloaded: false,
            definition: format!(
                "create function public.{name}({params}) {returns} language plpgsql as $${body}$$"
            ),
            language: "plpgsql".to_string(),
            comment: None,
            exceptions: vec![],
            rel_deps: vec![],
            callees: Default::default(),
        }
    }

    fn infer_with(f: &PgFn, others: Vec<PgFn>) -> Option<Inferred> {
        let rel_index = rel_index();
        let cache = ViewNullabilityCache::new();
        let composite_index = composite_index();
        let fn_index = FunctionIndex::from_fns(others);
        let tree = pg_query::parse_plpgsql(&f.definition).expect("the body parses");
        infer(
            f,
            &tree,
            Context {
                rel_index: &rel_index,
                view_nullability_cache: &cache,
                composite_index: &composite_index,
                fn_index: &fn_index,
                trigger_index: None,
            },
        )
    }

    /// Whether the value `body` returns is proven not NULL. The function
    /// takes `p` and `q`.
    fn returns_not_null(body: &str) -> bool {
        let f = function(1, "f", &["p", "q"], &[], body);
        infer_with(&f, vec![]).expect("the body is analyzed").return_not_null
    }

    /// Per OUT parameter `a`, `b`: proven not NULL. The function takes `p`.
    fn outs_not_null(body: &str) -> Vec<bool> {
        let f = function(1, "f", &["p"], &["a", "b"], body);
        infer_with(&f, vec![]).expect("the body is analyzed").out_not_null
    }

    #[test]
    fn a_value_is_not_null_when_every_return_is() {
        assert!(returns_not_null("begin return 1; end"));
        assert!(returns_not_null("begin if p > 0 then return 1; end if; return coalesce(q, 0); end"));
        assert!(!returns_not_null("begin if p > 0 then return 1; end if; return q; end"));
        assert!(!returns_not_null("begin return null; end"));
    }

    #[test]
    fn a_variable_is_what_was_last_assigned_on_every_path() {
        assert!(returns_not_null("declare v int := 0; begin return v; end"));
        assert!(!returns_not_null("declare v int; begin return v; end"));
        assert!(returns_not_null("declare v int; begin v := 1; return v; end"));
        assert!(!returns_not_null("declare v int := 0; begin v := p; return v; end"));
        assert!(returns_not_null(
            "declare v int; begin if p > 0 then v := 1; else v := 2; end if; return v; end"
        ));
        assert!(!returns_not_null("declare v int; begin if p > 0 then v := 1; end if; return v; end"));
        assert!(returns_not_null(
            "declare v int; begin if p > 0 then v := 1; elsif p < 0 then v := 2; else raise exception 'zero'; end if; return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int := 0; begin case p when 1 then v := null; else null; end case; return v; end"
        ));
    }

    #[test]
    fn a_test_for_null_that_raises_proves_the_value() {
        assert!(returns_not_null("begin if p is null then raise exception 'no'; end if; return p; end"));
        assert!(returns_not_null("begin if p is not null then return p; end if; return 0; end"));
        assert!(returns_not_null(
            "begin if p is null or p < 0 then raise exception 'no'; end if; return p; end"
        ));
        assert!(returns_not_null(
            "begin if not (p is not null and q is not null) then raise exception 'no'; end if; return p + q; end"
        ));
        // `p > 0` not being true says nothing about NULL.
        assert!(!returns_not_null("begin if p > 0 then raise exception 'no'; end if; return p; end"));
        // A warning returns.
        assert!(!returns_not_null("begin if p is null then raise warning 'no'; end if; return p; end"));
        // AND being false leaves either side possible.
        assert!(!returns_not_null(
            "begin if p is null and q is null then raise exception 'no'; end if; return p; end"
        ));
    }

    #[test]
    fn select_into_assigns_null_when_no_row_is_found() {
        // An ungrouped aggregate always returns a row.
        assert!(returns_not_null("declare v int; begin select count(*) into v from users; return v; end"));
        assert!(!returns_not_null(
            "declare v int; begin select id into v from users where id = p; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int; begin select id into strict v from users where id = p; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int; begin select id into v from users where id = p;
             if not found then raise exception 'missing'; end if; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int; begin select id into v from users where id = p;
             if v is null then raise exception 'missing'; end if; return v; end"
        ));
        // The column itself can be NULL in the row found.
        assert!(!returns_not_null(
            "declare v int; begin select name into strict v from users where id = p; return v; end"
        ));
        // FOUND is about the statement right before.
        assert!(!returns_not_null(
            "declare v int; begin select id into v from users where id = p; perform 1;
             if not found then raise exception 'missing'; end if; return v; end"
        ));
        // No row leaves the earlier value overwritten with NULL.
        assert!(!returns_not_null(
            "declare v int := 0; begin select id into v from users where id = p; return v; end"
        ));
    }

    #[test]
    fn dml_returning_into_follows_the_rows_the_statement_returns() {
        assert!(returns_not_null(
            "declare v int; begin insert into users (email) values ('a') returning id into v; return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int; begin insert into users (email) values ('a') on conflict do nothing
             returning id into v; return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int; begin update users set name = 'x' where id = p returning id into v; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int; begin update users set name = 'x' where id = p returning id into v;
             if not found then raise exception 'missing'; end if; return v; end"
        ));
    }

    #[test]
    fn out_parameters_are_judged_at_every_way_out() {
        assert_eq!(outs_not_null("begin a := 1; b := p; end"), [true, false]);
        assert_eq!(outs_not_null("begin a := 1; if p > 0 then return; end if; b := 2; end"), [true, false]);
        assert_eq!(
            outs_not_null("begin a := 0; b := 0; if p > 0 then return; end if; select count(*), max(id) into a, b from users; end"),
            [true, false]
        );
        assert_eq!(
            outs_not_null("begin select count(*), count(name) into a, b from users; end"),
            [true, true]
        );
        // A path that raises is not a way out.
        assert_eq!(
            outs_not_null("begin a := 1; if p is null then raise exception 'no'; end if; b := p; end"),
            [true, true]
        );
    }

    #[test]
    fn a_loop_body_may_not_run_and_may_run_again() {
        assert!(!returns_not_null(
            "declare v int; begin for i in 1..p loop v := i; end loop; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int := 0; begin for i in 1..p loop v := v + i; end loop; return v; end"
        ));
        // What the second pass reads is what the first pass left.
        assert!(!returns_not_null(
            "declare v int := 0; w int := 0; begin
             while p > 0 loop w := v; v := null; end loop; return w; end"
        ));
        assert!(!returns_not_null(
            "declare v int := 0; begin loop v := null; exit when p > 0; v := 1; end loop; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int := 0; begin loop exit when p > 0; v := 1; end loop; return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int := 0; r record; begin for r in select name from users loop v := r.name; end loop; return v; end"
        ));
        assert!(returns_not_null(
            "declare v int := 0; r record; begin for r in select id from users loop v := r.id; end loop; return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int := 0; x int; begin foreach x in array array[p] loop v := x; end loop; return v; end"
        ));
    }

    #[test]
    fn an_exception_handler_starts_from_any_point_of_its_block() {
        assert!(!returns_not_null(
            "declare v int := 0; begin
               begin v := null; perform 1 / p; v := 1; exception when others then null; end;
               return v; end"
        ));
        assert!(returns_not_null(
            "declare v int := 0; begin
               begin v := 2; perform 1 / p; exception when others then v := 3; end;
               return v; end"
        ));
        assert!(!returns_not_null(
            "declare v int; begin
               begin v := 1; exception when others then null; end;
               return v; end"
        ));
    }

    #[test]
    fn record_fields_come_from_the_row_stored() {
        let found = "declare r record; begin select * into r from users where id = p;
                     if not found then raise exception 'missing'; end if;";
        assert!(returns_not_null(&format!("{found} return r.id; end")));
        assert!(returns_not_null(&format!("{found} return (r).id; end")));
        assert!(!returns_not_null(&format!("{found} return r.name; end")));
        // Without the check the record may hold no row.
        assert!(!returns_not_null(
            "declare r record; begin select * into r from users where id = p; return r.id; end"
        ));
        // A row variable's fields are its type's, filled in order.
        assert!(returns_not_null(
            "declare u users%rowtype; begin select * into strict u from users where id = p; return u.email; end"
        ));
        assert!(!returns_not_null(
            "declare u users; begin select * into strict u from users where id = p; return u.name; end"
        ));
        // Assigning a field, and learning one from a test.
        assert!(returns_not_null(&format!("{found} r.name := 1; return r.name; end")));
        assert!(!returns_not_null(&format!("{found} r.id := q; return r.id; end")));
        assert!(returns_not_null(
            "declare u users; begin select * into u from users where id = p;
             if u.name is null then raise exception 'anonymous'; end if; return u.name; end"
        ));
        assert!(!returns_not_null(
            "declare u users; begin select * into strict u from users where id = p; u := null; return u.id; end"
        ));
        // A local of a composite type is a scalar to the parser, which has
        // no catalog. A field of it is still written on its own, by
        // assignment or by INTO ...
        let loaded = "declare u users; n int; begin select * into strict u from users where id = p;";
        assert!(returns_not_null(&format!("{loaded} u.name := 1; return u.name; end")));
        assert!(!returns_not_null(&format!("{loaded} u.name := 1; u.name := q; return u.name; end")));
        assert!(returns_not_null(&format!(
            "{loaded} select 1 into strict u.name from users where id = q; return u.name; end"
        )));
        assert!(!returns_not_null(&format!(
            "{loaded} u.name := 1; select 1 into u.name from users where id = q; return u.name; end"
        )));
        // ... next to other targets, and without touching the variable or
        // its other fields.
        assert!(returns_not_null(&format!(
            "{loaded} select 1, 2 into strict n, u.name from users where id = q; return u.name; end"
        )));
        assert!(returns_not_null(&format!(
            "{loaded} select name into u.name from users where id = q; return u.email; end"
        )));
    }

    #[test]
    fn a_set_returning_function_is_judged_by_every_row_source() {
        let rows = |body: &str| {
            let mut f = function(1, "f", &["p"], &["a", "b"], body);
            f.returns_set = true;
            f.definition = f.definition.replace(")  language", ") returns setof record language");
            infer_with(&f, vec![]).unwrap().out_not_null
        };
        assert_eq!(
            rows("begin return query select id, name from users; return query select 1, 2; end"),
            [true, false]
        );
        assert_eq!(
            rows("begin return query select id, id from users; return query select 1, 2; end"),
            [true, true]
        );
        assert_eq!(rows("begin a := 1; b := p; return next; b := 2; return next; end"), [true, false]);
        // No row source proves nothing.
        assert_eq!(rows("begin return; end"), [false, false]);
    }

    #[test]
    fn a_strict_function_runs_only_with_arguments() {
        let mut f = function(1, "f", &["p", "q"], &[], "begin return p + q; end");
        assert!(!infer_with(&f, vec![]).unwrap().return_not_null);
        f.is_strict = true;
        assert!(infer_with(&f, vec![]).unwrap().return_not_null);
        // Left out, an argument with a default may be NULL without the body
        // running at all.
        f.args[1].has_default = true;
        assert_eq!(infer_with(&f, vec![]), None);
    }

    #[test]
    fn a_called_function_gives_what_is_known_of_its_result() {
        let callee = |not_null: bool| PgFn {
            return_not_null: not_null,
            ..function(2, "callee", &["x"], &[], "begin return 1; end")
        };
        let f = function(1, "f", &["p"], &[], "declare v int; begin v := callee(p); return v; end");
        assert!(infer_with(&f, vec![callee(true)]).unwrap().return_not_null);
        assert!(!infer_with(&f, vec![callee(false)]).unwrap().return_not_null);
        // A STRICT callee returns NULL for a NULL argument.
        let strict = PgFn { is_strict: true, ..callee(true) };
        assert!(!infer_with(&f, vec![strict]).unwrap().return_not_null);
    }

    #[test]
    fn the_fields_of_a_returned_row_reach_the_caller() {
        let mut maker = function(
            2,
            "make_pair",
            &["x"],
            &[],
            "begin if x > 0 then return (1, x)::pair; end if; return (2, 3)::pair; end",
        );
        maker.return_type_oid = PAIR;
        let made = infer_with(&maker, vec![]).unwrap();
        assert!(made.return_not_null);
        assert_eq!(made.return_fields, BTreeSet::from(["a".to_string()]));
        maker.apply_inferred(&made);

        let caller = |field: &str| {
            function(
                1,
                "f",
                &["p"],
                &[],
                &format!("declare v pair; begin v := make_pair(p); return (v).{field}; end"),
            )
        };
        let index = || vec![PgFn { definition: String::new(), ..function(2, "make_pair", &["x"], &[], "") }]
            .into_iter()
            .map(|mut f| {
                f.return_type_oid = PAIR;
                f.apply_inferred(&made);
                f
            })
            .collect::<Vec<_>>();
        assert!(infer_with(&caller("a"), index()).unwrap().return_not_null);
        assert!(!infer_with(&caller("b"), index()).unwrap().return_not_null);
    }

    #[test]
    fn bodies_the_walk_does_not_model_are_left_alone() {
        // A nested block redeclares `v`: names no longer identify variables.
        let shadow = function(
            1,
            "f",
            &["p"],
            &[],
            "declare v int := 0; begin declare v int; begin v := null; end; return v; end",
        );
        assert_eq!(infer_with(&shadow, vec![]), None);

        let conflict = function(1, "f", &["p"], &[], "#variable_conflict use_column\nbegin return 1; end");
        assert_eq!(infer_with(&conflict, vec![]), None);

        let labelled = function(
            1,
            "f",
            &["p"],
            &[],
            "begin <<outer>> loop loop exit outer; end loop; end loop; return 1; end",
        );
        assert_eq!(infer_with(&labelled, vec![]), None);

        // A loop variable that hides an OUT parameter: the parameter is
        // never assigned, whatever the loop does with the name.
        let mut hidden = function(
            1,
            "f",
            &["p"],
            &["a", "b"],
            "begin for a in 1..p loop b := a * a; return next; end loop; end",
        );
        hidden.returns_set = true;
        hidden.definition = hidden.definition.replace(")  language", ") returns setof record language");
        assert_eq!(infer_with(&hidden, vec![]), None);

        // Two integer loops may share a variable name.
        let loops = function(
            1,
            "f",
            &["p"],
            &[],
            "declare v int := 0; begin for i in 1..2 loop v := i; end loop; for i in 1..2 loop v := i; end loop; return v; end",
        );
        assert!(infer_with(&loops, vec![]).unwrap().return_not_null);
    }

    /// The shape of the JSON `body` returns, rendered (`JsonNode`'s
    /// `Display`); "none" when it has none. The function takes `p` and `q`
    /// (integers) and returns jsonb.
    fn returned_json(body: &str) -> String {
        returned_json_with(body, vec![])
    }

    fn returned_json_with(body: &str, others: Vec<PgFn>) -> String {
        let mut f = function(1, "f", &["p", "q"], &[], body);
        f.return_type_oid = JSONB_OID;
        f.definition = f.definition.replace("returns int", "returns jsonb");
        infer_with(&f, others)
            .expect("the body is analyzed")
            .return_json
            .map_or("none".to_string(), |json| json.to_string())
    }

    #[test]
    fn returned_json_has_the_shape_every_return_builds() {
        assert_eq!(
            returned_json("declare v text := 'x'; begin return jsonb_build_object('id', p, 'label', v); end"),
            "{id: #23|null, label: #25}"
        );
        // Two ways out: either shape.
        assert_eq!(
            returned_json(
                "begin
                   if p is null then return jsonb_build_object('error', 'none'); end if;
                   return jsonb_build_object('id', p);
                 end"
            ),
            "{error?: #25, id?: #23}"
        );
        // `RETURN NULL` returns no JSON; a value of unknown shape does.
        assert_eq!(
            returned_json(
                "begin
                   if p is null then return null; end if;
                   return jsonb_build_object('id', p);
                 end"
            ),
            "{id: #23}"
        );
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   select u.name::jsonb into v from users u where u.id = p;
                   if q is null then return v; end if;
                   return jsonb_build_object('id', p);
                 end"
            ),
            "none"
        );
    }

    #[test]
    fn a_json_variable_holds_what_was_last_assigned_on_every_path() {
        assert_eq!(
            returned_json(
                "declare v jsonb; n bigint; begin
                   select count(*) into n from users;
                   v := jsonb_build_object('count', n);
                   v := v || jsonb_build_object('asked', p);
                   return v;
                 end"
            ),
            "{count: #20, asked: #23|null}"
        );
        // Changed on one path only, in a way that is not followed.
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   v := jsonb_build_object('id', p);
                   if q > 0 then v := jsonb_set(v, '{id}', '0'); end if;
                   return v;
                 end"
            ),
            "none"
        );
        // Grown in a loop: an array, of what cannot be said.
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   v := jsonb_build_array(p);
                   for i in 1..3 loop v := jsonb_build_array(v); end loop;
                   return v;
                 end"
            ),
            "[any|null]"
        );
        // A subscripted assignment changes the value.
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   v := jsonb_build_object('id', p);
                   v['id'] := '1';
                   return v;
                 end"
            ),
            "none"
        );
    }

    #[test]
    fn json_from_a_called_function_has_its_shape() {
        let mut callee = function(2, "g", &["p"], &[], "begin return null; end");
        callee.return_type_oid = JSONB_OID;
        callee.return_json = Some(JsonNode::of(crate::json_shape::JsonShape::Array(Box::new(JsonNode::of(
            crate::json_shape::JsonShape::Scalar(INT4),
        )))));
        assert_eq!(
            returned_json_with("begin return jsonb_build_object('items', g(p)); end", vec![callee]),
            "{items: [#23]|null}"
        );
    }

    #[test]
    fn a_json_variable_has_either_shape_where_two_paths_meet() {
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   if p > 0 then v := jsonb_build_object('id', p);
                   else v := jsonb_build_object('id', p, 'q', q); end if;
                   return v;
                 end"
            ),
            "{id: #23|null, q?: #23|null}"
        );
        // Never assigned on one path: NULL there, which is no JSON.
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   if p > 0 then v := jsonb_build_object('id', p); end if;
                   return v;
                 end"
            ),
            "{id: #23|null}"
        );
        // Of unknown shape on one path: unknown.
        assert_eq!(
            returned_json(
                "declare v jsonb; begin
                   v := jsonb_build_object('id', p);
                   if q > 0 then select u.name::jsonb into v from users u; end if;
                   return v;
                 end"
            ),
            "none"
        );
    }

    #[test]
    fn a_json_variable_built_up_from_a_literal() {
        assert_eq!(
            returned_json(
                "declare v jsonb := '{}'; begin
                   v := v || jsonb_build_object('id', p);
                   if q > 0 then v := v || jsonb_build_object('q', q); end if;
                   return v;
                 end"
            ),
            "{id: #23|null, q?: #23|null}"
        );
        // An array an object is added to on every pass of a loop.
        assert_eq!(
            returned_json(
                "declare v jsonb := '[]'::jsonb; r record; begin
                   for r in select u.id from users u loop
                     v := v || jsonb_build_object('user', p);
                   end loop;
                   return v;
                 end"
            ),
            "[{user: #23|null}]"
        );
        assert_eq!(returned_json("begin if p > 0 then return '[]'; end if; return jsonb_build_array(p, p); end"), "[#23|null]");
    }

    #[test]
    fn a_variable_that_is_not_json_holds_text() {
        // Assigned JSON, a text variable holds its text: put into JSON
        // again it is a string.
        assert_eq!(
            returned_json(
                "declare v text; begin
                   v := jsonb_build_object('id', p);
                   return jsonb_build_object('payload', v);
                 end"
            ),
            "{payload: #25}"
        );
    }
}
