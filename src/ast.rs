//! Readers of pg_query's parse tree shared by the analyzers: the small
//! questions every one of them asks of a node (its names, whether it is a
//! plain column reference or `*`), and a traversal that reaches every clause.

use pg_query::protobuf as pb;
use pg_query::protobuf::node::Node as N;

/// The first statement of a parse result.
pub(crate) fn first_stmt(parsed: &pb::ParseResult) -> Option<&N> {
    parsed.stmts.first()?.stmt.as_ref()?.node.as_ref()
}

/// The text of a name node (`String`), as found in name lists.
pub(crate) fn string_value(node: &pb::Node) -> Option<&str> {
    match node.node.as_ref()? {
        N::String(s) => Some(&s.sval),
        _ => None,
    }
}

/// The names in a name list (`funcname`, a type's `names`, an operator's
/// `name`), skipping anything that is not a name.
pub(crate) fn names(nodes: &[pb::Node]) -> Vec<&str> {
    nodes.iter().filter_map(string_value).collect()
}

/// The names in a name list, or `None` if any part is not a name (`*`).
pub(crate) fn name_parts(nodes: &[pb::Node]) -> Option<Vec<&str>> {
    nodes.iter().map(string_value).collect()
}

/// `node` without the cast written on it, if there is one: `(col)::text` is
/// how `pg_get_constraintdef` and friends spell a column.
pub(crate) fn strip_cast(node: &pb::Node) -> &pb::Node {
    match &node.node {
        Some(N::TypeCast(cast)) => cast.arg.as_deref().unwrap_or(node),
        _ => node,
    }
}

/// The names of a column reference (`col`, `t.col`, `s.t.col`). `None` for
/// anything else, including `*` and `t.*`.
pub(crate) fn column_fields(node: &pb::Node) -> Option<Vec<&str>> {
    match node.node.as_ref()? {
        N::ColumnRef(col_ref) => name_parts(&col_ref.fields),
        _ => None,
    }
}

/// `col` or `qualifier.col` as (qualifier, column).
///
/// Longer references are rejected: `schema.table.col` and `alias.col.attr`
/// look alike, and reading the latter as a column of a table named `col`
/// would be wrong.
pub(crate) fn column_ref(node: &pb::Node) -> Option<(Option<&str>, &str)> {
    match column_fields(node)?.as_slice() {
        [column] => Some((None, *column)),
        [qualifier, column] => Some((Some(*qualifier), *column)),
        _ => None,
    }
}

/// The column a column reference names: its last field.
pub(crate) fn column_name(node: &pb::Node) -> Option<&str> {
    match node.node.as_ref()? {
        N::ColumnRef(col_ref) => string_value(col_ref.fields.last()?),
        _ => None,
    }
}

/// `*` or `t.*`
pub(crate) fn is_star(node: &pb::Node) -> bool {
    match &node.node {
        Some(N::ColumnRef(col_ref)) => {
            matches!(col_ref.fields.last().and_then(|f| f.node.as_ref()), Some(N::AStar(_)))
        }
        _ => false,
    }
}

/// The CTEs of a `WITH` clause, none without one.
pub(crate) fn ctes(with: Option<&pb::WithClause>) -> impl Iterator<Item = &pb::CommonTableExpr> {
    with.into_iter().flat_map(|w| &w.ctes).filter_map(|cte| match &cte.node {
        Some(N::CommonTableExpr(cte)) => Some(&**cte),
        _ => None,
    })
}

/// Whether an operator name (`AExpr.name`) is `=`.
pub(crate) fn is_equality_op(name: &[pb::Node]) -> bool {
    name.iter().any(|n| string_value(n) == Some("="))
}

/// The value of a string literal, looking through casts:
/// `pg_get_constraintdef` writes every literal as `'x'::text` or
/// `'x'::some_enum`.
pub(crate) fn string_literal(node: &pb::Node) -> Option<String> {
    match &node.node {
        Some(N::AConst(c)) => match &c.val {
            Some(pb::a_const::Val::Sval(s)) => Some(s.sval.clone()),
            _ => None,
        },
        Some(N::TypeCast(tc)) => tc.arg.as_deref().and_then(string_literal),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Traversal
// ---------------------------------------------------------------------------

/// Call `visit` on every node of every statement, parents before children.
///
/// pg_query's own `nodes()` skips several clauses (RETURNING, ON CONFLICT,
/// LIMIT/OFFSET, FILTER, window definitions, array constructors, ...), so the
/// query-shaped part of the tree is walked here by hand. Node kinds not listed
/// fall back to `nodes()`, which is better than not looking at all.
/// Visit every node of every statement, at any depth.
pub(crate) fn walk_statements(parse_result: &pg_query::ParseResult, visit: &mut dyn FnMut(&N)) {
    for raw_stmt in &parse_result.protobuf.stmts {
        if let Some(inner) = raw_stmt.stmt.as_deref().and_then(|n| n.node.as_ref()) {
            visit(inner);
            walk_children(inner, visit);
        }
    }
}

/// Visit every descendant of `node`.
fn walk_children(node: &N, visit: &mut dyn FnMut(&N)) {
    let known = for_each_child(node, &mut |child| {
        visit(child);
        walk_children(child, visit);
    });
    if !known {
        // Whatever pg_query's generic traversal reaches.
        for (descendant, _, _, _) in node.nodes() {
            visit(&descendant.to_enum());
        }
    }
}

// The helpers below report *direct* children only; recursion is the
// caller's (see `walk_children`).

fn walk_opt(node: Option<&pb::Node>, visit: &mut dyn FnMut(&N)) {
    if let Some(inner) = node.and_then(|n| n.node.as_ref()) {
        visit(inner);
    }
}

fn walk_all(nodes: &[pb::Node], visit: &mut dyn FnMut(&N)) {
    for node in nodes {
        walk_opt(Some(node), visit);
    }
}

fn walk_with(with_clause: Option<&pb::WithClause>, visit: &mut dyn FnMut(&N)) {
    if let Some(with_clause) = with_clause {
        walk_all(&with_clause.ctes, visit);
    }
}

fn walk_window(window: &pb::WindowDef, visit: &mut dyn FnMut(&N)) {
    walk_all(&window.partition_clause, visit);
    walk_all(&window.order_clause, visit);
    walk_opt(window.start_offset.as_deref(), visit);
    walk_opt(window.end_offset.as_deref(), visit);
}

fn walk_select(select: &pb::SelectStmt, visit: &mut dyn FnMut(&N)) {
    walk_with(select.with_clause.as_ref(), visit);
    walk_all(&select.distinct_clause, visit);
    walk_all(&select.target_list, visit);
    walk_all(&select.from_clause, visit);
    walk_opt(select.where_clause.as_deref(), visit);
    walk_all(&select.group_clause, visit);
    walk_opt(select.having_clause.as_deref(), visit);
    walk_all(&select.window_clause, visit);
    walk_all(&select.values_lists, visit);
    walk_all(&select.sort_clause, visit);
    walk_opt(select.limit_offset.as_deref(), visit);
    walk_opt(select.limit_count.as_deref(), visit);
    // UNION / INTERSECT / EXCEPT arms
    for arm in [&select.larg, &select.rarg].into_iter().flatten() {
        walk_select(arm, visit);
    }
}

fn walk_on_conflict(on_conflict: &pb::OnConflictClause, visit: &mut dyn FnMut(&N)) {
    if let Some(infer) = &on_conflict.infer {
        walk_all(&infer.index_elems, visit);
        walk_opt(infer.where_clause.as_deref(), visit);
    }
    walk_all(&on_conflict.target_list, visit);
    walk_opt(on_conflict.where_clause.as_deref(), visit);
}

fn walk_json_value(value: Option<&pb::JsonValueExpr>, visit: &mut dyn FnMut(&N)) {
    if let Some(value) = value {
        walk_opt(value.raw_expr.as_deref(), visit);
    }
}

/// Call `visit` on each direct child of `node` (the arms of a set operation
/// count as part of their `SelectStmt`, so their children are reported too).
/// Returns `false`, having visited nothing, for a node kind whose children
/// are not enumerated here.
pub(crate) fn for_each_child(node: &N, visit: &mut dyn FnMut(&N)) -> bool {
    match node {
        // Leaves
        N::ColumnRef(_)
        | N::ParamRef(_)
        | N::AConst(_)
        | N::AStar(_)
        | N::String(_)
        | N::Integer(_)
        | N::Float(_)
        | N::Boolean(_)
        | N::BitString(_)
        | N::RangeVar(_)
        | N::TypeName(_)
        | N::ColumnDef(_)
        | N::SqlvalueFunction(_)
        | N::SetToDefault(_)
        | N::CurrentOfExpr(_)
        | N::LockingClause(_) => {}

        // Statements
        N::SelectStmt(select) => walk_select(select, visit),
        N::InsertStmt(insert) => {
            walk_with(insert.with_clause.as_ref(), visit);
            walk_opt(insert.select_stmt.as_deref(), visit);
            if let Some(on_conflict) = &insert.on_conflict_clause {
                walk_on_conflict(on_conflict, visit);
            }
            walk_all(&insert.returning_list, visit);
        }
        N::UpdateStmt(update) => {
            walk_with(update.with_clause.as_ref(), visit);
            walk_all(&update.target_list, visit);
            walk_all(&update.from_clause, visit);
            walk_opt(update.where_clause.as_deref(), visit);
            walk_all(&update.returning_list, visit);
        }
        N::DeleteStmt(delete) => {
            walk_with(delete.with_clause.as_ref(), visit);
            walk_all(&delete.using_clause, visit);
            walk_opt(delete.where_clause.as_deref(), visit);
            walk_all(&delete.returning_list, visit);
        }
        N::MergeStmt(merge) => {
            walk_with(merge.with_clause.as_ref(), visit);
            walk_opt(merge.source_relation.as_deref(), visit);
            walk_opt(merge.join_condition.as_deref(), visit);
            walk_all(&merge.merge_when_clauses, visit);
            walk_all(&merge.returning_list, visit);
        }
        N::MergeWhenClause(when) => {
            walk_opt(when.condition.as_deref(), visit);
            walk_all(&when.target_list, visit);
            walk_all(&when.values, visit);
        }
        // `CALL p(...)`: the call as written. (`funcexpr` is only filled in
        // by parse analysis; pg_query's generic traversal does not reach the
        // values of named arguments.)
        N::CallStmt(call) => {
            if let Some(func_call) = &call.funccall {
                visit(&N::FuncCall(func_call.clone()));
            }
        }
        N::WithClause(with_clause) => walk_all(&with_clause.ctes, visit),
        N::CommonTableExpr(cte) => walk_opt(cte.ctequery.as_deref(), visit),
        N::OnConflictClause(on_conflict) => walk_on_conflict(on_conflict, visit),

        // FROM items
        N::JoinExpr(join) => {
            walk_opt(join.larg.as_deref(), visit);
            walk_opt(join.rarg.as_deref(), visit);
            walk_opt(join.quals.as_deref(), visit);
        }
        N::RangeSubselect(range) => walk_opt(range.subquery.as_deref(), visit),
        N::RangeFunction(range) => walk_all(&range.functions, visit),
        N::RangeTableSample(sample) => {
            walk_opt(sample.relation.as_deref(), visit);
            walk_all(&sample.args, visit);
            walk_opt(sample.repeatable.as_deref(), visit);
        }

        // Expressions
        N::ResTarget(target) => {
            walk_all(&target.indirection, visit);
            walk_opt(target.val.as_deref(), visit);
        }
        N::AExpr(a_expr) => {
            walk_opt(a_expr.lexpr.as_deref(), visit);
            walk_opt(a_expr.rexpr.as_deref(), visit);
        }
        N::BoolExpr(bool_expr) => walk_all(&bool_expr.args, visit),
        N::FuncCall(func_call) => {
            walk_all(&func_call.args, visit);
            walk_all(&func_call.agg_order, visit);
            walk_opt(func_call.agg_filter.as_deref(), visit);
            if let Some(over) = &func_call.over {
                walk_window(over, visit);
            }
        }
        N::WindowDef(window) => walk_window(window, visit),
        N::NamedArgExpr(arg) => walk_opt(arg.arg.as_deref(), visit),
        N::NullTest(test) => walk_opt(test.arg.as_deref(), visit),
        N::BooleanTest(test) => walk_opt(test.arg.as_deref(), visit),
        N::CoalesceExpr(coalesce) => walk_all(&coalesce.args, visit),
        N::MinMaxExpr(min_max) => walk_all(&min_max.args, visit),
        N::CaseExpr(case_expr) => {
            walk_opt(case_expr.arg.as_deref(), visit);
            walk_all(&case_expr.args, visit);
            walk_opt(case_expr.defresult.as_deref(), visit);
        }
        N::CaseWhen(case_when) => {
            walk_opt(case_when.expr.as_deref(), visit);
            walk_opt(case_when.result.as_deref(), visit);
        }
        N::TypeCast(type_cast) => walk_opt(type_cast.arg.as_deref(), visit),
        N::CollateClause(collate) => walk_opt(collate.arg.as_deref(), visit),
        N::SubLink(sublink) => {
            walk_opt(sublink.testexpr.as_deref(), visit);
            walk_opt(sublink.subselect.as_deref(), visit);
        }
        N::AIndirection(indirection) => {
            walk_opt(indirection.arg.as_deref(), visit);
            walk_all(&indirection.indirection, visit);
        }
        N::AIndices(indices) => {
            walk_opt(indices.lidx.as_deref(), visit);
            walk_opt(indices.uidx.as_deref(), visit);
        }
        N::AArrayExpr(array) => walk_all(&array.elements, visit),
        N::RowExpr(row) => walk_all(&row.args, visit),
        N::List(list) => walk_all(&list.items, visit),
        N::SortBy(sort_by) => walk_opt(sort_by.node.as_deref(), visit),
        N::GroupingSet(set) => walk_all(&set.content, visit),
        N::GroupingFunc(func) => walk_all(&func.args, visit),
        N::MultiAssignRef(multi) => walk_opt(multi.source.as_deref(), visit),
        N::XmlExpr(xml) => {
            walk_all(&xml.named_args, visit);
            walk_all(&xml.args, visit);
        }
        N::XmlSerialize(xml) => walk_opt(xml.expr.as_deref(), visit),
        N::JsonObjectConstructor(json) => walk_all(&json.exprs, visit),
        N::JsonArrayConstructor(json) => walk_all(&json.exprs, visit),
        N::JsonKeyValue(pair) => {
            walk_opt(pair.key.as_deref(), visit);
            walk_json_value(pair.value.as_deref(), visit);
        }
        N::JsonValueExpr(value) => walk_json_value(Some(value), visit),

        _ => return false,
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expression of `SELECT <expr>`.
    fn expr(sql: &str) -> pb::Node {
        let parsed = pg_query::parse(&format!("SELECT {sql}")).unwrap();
        let Some(N::SelectStmt(select)) = first_stmt(&parsed.protobuf) else {
            panic!("expected SELECT");
        };
        let Some(N::ResTarget(target)) = &select.target_list[0].node else {
            panic!("expected a target");
        };
        (**target.val.as_ref().unwrap()).clone()
    }

    #[test]
    fn column_references_by_shape() {
        assert_eq!(column_ref(&expr("a")), Some((None, "a")));
        assert_eq!(column_ref(&expr("t.a")), Some((Some("t"), "a")));
        assert_eq!(column_ref(&expr("s.t.a")), None);
        assert_eq!(column_fields(&expr("s.t.a")), Some(vec!["s", "t", "a"]));
        assert_eq!(column_name(&expr("s.t.a")), Some("a"));

        // `*` is not a column, and neither is an expression of one.
        assert_eq!(column_ref(&expr("t.*")), None);
        assert_eq!(column_name(&expr("t.*")), None);
        assert_eq!(column_ref(&expr("a + 1")), None);
        assert!(is_star(&expr("*")) && is_star(&expr("t.*")) && !is_star(&expr("t.a")));
    }

    #[test]
    fn a_cast_is_looked_through_only_when_asked() {
        let cast = expr("(t.a)::text");
        assert_eq!(column_ref(&cast), None);
        assert_eq!(column_ref(strip_cast(&cast)), Some((Some("t"), "a")));
    }

    #[test]
    fn string_literal_sees_through_casts() {
        let Some(N::AExpr(a)) = expr("status = ('a'::character varying)::text").node else {
            panic!("expected AExpr");
        };
        assert!(is_equality_op(&a.name));
        assert_eq!(string_literal(a.rexpr.as_deref().unwrap()).as_deref(), Some("a"));
        assert_eq!(string_literal(a.lexpr.as_deref().unwrap()), None);
    }

    #[test]
    fn ctes_of_a_with_clause() {
        let parsed = pg_query::parse("WITH a AS (SELECT 1), b AS (SELECT 2) SELECT 1").unwrap();
        let Some(N::SelectStmt(select)) = first_stmt(&parsed.protobuf) else {
            panic!("expected SELECT");
        };
        let names: Vec<&str> = ctes(select.with_clause.as_ref()).map(|c| c.ctename.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        assert_eq!(ctes(None).count(), 0);
    }
}
