//! Extract atomic predicates from a WHERE clause expression tree.
//!
//! Returns a flat list of [`crate::parse_check_facts::Predicate`] values
//! representing the conjuncts that pgrpc currently knows how to reason about:
//! `col = string_literal`, and "this column is not NULL" for every column a
//! conjunct can only be true for when the column is not NULL
//! ([`null_rejected_columns`]). Anything we don't recognize is silently
//! dropped — callers treat the absence of a predicate as "no extra knowledge",
//! never as a false claim.
//!
//! The contract: every returned predicate is something that *must hold* for any
//! row in the result. AND-conjuncts compose naturally; OR-branches are ignored
//! entirely (we'd have to track per-arm refinements, and the safe default is to
//! drop the disjunction rather than over-claim).

use crate::ast::{self, is_equality_op, string_literal};
use crate::builtins::{builtin_function_rule, builtin_name, FnRule};
use crate::parse_check_facts::{Literal, Predicate};
use pg_query::protobuf::{AExpr, AExprKind, BoolExprType, FuncCall, NullTestType};
use pg_query::{Node, NodeEnum};

/// A predicate together with the table qualifier its column was written with
/// (`alias.col` → `Some("alias")`, bare `col` → `None`).
///
/// Deciding which table reference the predicate is about is the caller's job:
/// it knows what is in scope. A qualified column belongs to the relation with
/// that alias and no other; an unqualified one to whichever relation in scope
/// has a column of that name.
#[derive(Debug, Clone)]
pub struct ScopedPredicate {
    pub qualifier: Option<String>,
    pub predicate: Predicate,
}

/// Walk a WHERE expression tree and return the atomic predicates it AND-implies.
///
/// `is_builtin` says whether a call written with a built-in function's name
/// really is that function, and not a user function that shadows it: only the
/// caller knows the user functions.
pub fn extract_predicates(
    where_clause: &Node,
    is_builtin: &dyn Fn(&FuncCall) -> bool,
) -> Vec<ScopedPredicate> {
    let mut out = Vec::new();
    walk(where_clause, is_builtin, &mut out);
    out
}

fn walk(node: &Node, is_builtin: &dyn Fn(&FuncCall) -> bool, out: &mut Vec<ScopedPredicate>) {
    if let Some(NodeEnum::BoolExpr(b)) = &node.node {
        // OR / NOT branches don't yield definite facts. Drop and move on.
        if b.boolop() == BoolExprType::AndExpr {
            for arg in &b.args {
                walk(arg, is_builtin, out);
            }
        }
        return;
    }

    // `col = 'literal'` is kept as an equality: it also says the column is
    // not NULL, and it can match the antecedent of a CHECK-derived fact.
    if let Some(pred) = recognize_equality(node) {
        out.push(pred);
        return;
    }
    let mut columns = Vec::new();
    null_rejected_columns(node, is_builtin, &mut columns);
    for (column, qualifier) in columns {
        let duplicate = out.iter().any(|p| {
            p.qualifier == qualifier
                && matches!(&p.predicate, Predicate::IsNotNull { column: c } if *c == column)
        });
        if !duplicate {
            out.push(ScopedPredicate {
                qualifier,
                predicate: Predicate::IsNotNull { column },
            });
        }
    }
}

/// The columns that must be non-NULL for the conjunct `node` to be true:
///
/// * `expr IS NOT NULL`, and a comparison (`=`, `<`, `LIKE`, `IN (…)`,
///   `= ANY (…)`, `BETWEEN`, `@>`, …), which is NULL, so not true, when an
///   operand is NULL: the columns each operand is strict in
///   ([`strict_columns`]). For the list forms only the left operand counts.
/// * A bare boolean column (`WHERE is_default`).
///
/// `= ALL (…)` is left out: it is true for an empty array whatever the left
/// operand is.
fn null_rejected_columns(
    node: &Node,
    is_builtin: &dyn Fn(&FuncCall) -> bool,
    out: &mut Vec<(String, Option<String>)>,
) {
    match &node.node {
        Some(NodeEnum::NullTest(nt)) if nt.nulltesttype() == NullTestType::IsNotNull => {
            if let Some(arg) = nt.arg.as_deref() {
                strict_columns(arg, is_builtin, out);
            }
        }
        Some(NodeEnum::ColumnRef(_)) => out.extend(extract_column_ref(node)),
        Some(NodeEnum::AExpr(a)) => {
            let both = match a.kind() {
                AExprKind::AexprOp => {
                    if !is_strict_boolean_op(a) {
                        return;
                    }
                    true
                }
                AExprKind::AexprOpAny
                | AExprKind::AexprIn
                | AExprKind::AexprLike
                | AExprKind::AexprIlike
                | AExprKind::AexprBetween
                | AExprKind::AexprNotBetween
                | AExprKind::AexprBetweenSym
                | AExprKind::AexprNotBetweenSym => false,
                _ => return,
            };
            if let Some(lexpr) = a.lexpr.as_deref() {
                strict_columns(lexpr, is_builtin, out);
            }
            if let (true, Some(rexpr)) = (both, a.rexpr.as_deref()) {
                strict_columns(rexpr, is_builtin, out);
            }
        }
        _ => {}
    }
}

/// The single unqualified operator name of `a`; `OPERATOR(schema.op)` could
/// be anyone's operator.
fn operator_name(a: &AExpr) -> Option<&str> {
    match a.name.as_slice() {
        [name] => ast::string_value(name),
        _ => None,
    }
}

/// A binary operator that yields NULL when an operand is NULL: comparison,
/// pattern matching, containment and overlap.
fn is_strict_boolean_op(a: &AExpr) -> bool {
    a.lexpr.is_some()
        && matches!(
            operator_name(a),
            Some(
                "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=" | "~~" | "!~~" | "~~*" | "!~~*" | "~"
                    | "!~" | "~*" | "!~*" | "@>" | "<@" | "&&"
            )
        )
}

/// The columns `expr` is strict in: if one of them is NULL, so is `expr`.
/// Followed through casts, arithmetic, and built-in functions that return
/// NULL for a NULL argument. Anything else contributes nothing.
fn strict_columns(
    expr: &Node,
    is_builtin: &dyn Fn(&FuncCall) -> bool,
    out: &mut Vec<(String, Option<String>)>,
) {
    let expr = ast::strip_cast(expr);
    match &expr.node {
        Some(NodeEnum::ColumnRef(_)) => out.extend(extract_column_ref(expr)),
        Some(NodeEnum::AExpr(a))
            if a.kind() == AExprKind::AexprOp
                && matches!(operator_name(a), Some("+" | "-" | "*" | "/" | "%" | "^")) =>
        {
            for operand in [a.lexpr.as_deref(), a.rexpr.as_deref()].into_iter().flatten() {
                strict_columns(operand, is_builtin, out);
            }
        }
        // An aggregate or window call is not a function of this row.
        Some(NodeEnum::FuncCall(func)) if func.over.is_none() && is_builtin(func) => {
            let rule = builtin_name(&func.funcname).and_then(builtin_function_rule);
            let args = match rule {
                Some(FnRule::Strict) => &func.args[..],
                Some(FnRule::StrictPrefix(n)) => func.args.get(..n).unwrap_or_default(),
                _ => &[],
            };
            for arg in args {
                strict_columns(arg, is_builtin, out);
            }
        }
        _ => {}
    }
}

fn recognize_equality(node: &Node) -> Option<ScopedPredicate> {
    let a = match &node.node {
        Some(NodeEnum::AExpr(a)) => a,
        _ => return None,
    };
    if a.kind() != AExprKind::AexprOp || !is_equality_op(&a.name) {
        return None;
    }

    // The literal can be on either side: `col = 'x'` or `'x' = col`.
    let l = a.lexpr.as_deref()?;
    let r = a.rexpr.as_deref()?;

    build_predicate(l, r).or_else(|| build_predicate(r, l))
}

fn build_predicate(col_side: &Node, lit_side: &Node) -> Option<ScopedPredicate> {
    let (column, qualifier) = extract_column_ref(col_side)?;
    let lit = string_literal(lit_side)?;
    Some(ScopedPredicate {
        qualifier,
        predicate: Predicate::Eq {
            column,
            value: Literal::Text(lit),
        },
    })
}

/// Returns `(column_name, qualifier)`. Qualifier is the alias/table name if the
/// reference was `alias.col`; None for bare `col`. Strips TypeCast wrappers.
///
/// Longer references are rejected: `schema.table.col` and `alias.col.attr`
/// look alike here, and reading the latter as a column of a table named
/// `col` would be wrong.
fn extract_column_ref(node: &Node) -> Option<(String, Option<String>)> {
    let (qualifier, column) = ast::column_ref(ast::strip_cast(node))?;
    Some((column.to_string(), qualifier.map(str::to_string)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_where(sql: &str) -> Node {
        // Use a dummy SELECT to surface a where_clause Node.
        let parsed = pg_query::parse(sql).expect("parse");
        let stmt = parsed.protobuf.stmts.first().expect("stmt");
        let stmt_node = stmt.stmt.as_ref().expect("inner");
        let select = match stmt_node.node.as_ref().expect("node") {
            pg_query::protobuf::node::Node::SelectStmt(s) => s,
            _ => panic!("not a select"),
        };
        *select.where_clause.clone().expect("where").clone()
    }

    #[test]
    fn extracts_single_equality() {
        let w = parse_where("SELECT * FROM t WHERE product_type = 'paint'");
        let preds = extract_predicates(&w, &|_| true);
        assert_eq!(preds.len(), 1);
        assert_eq!(preds[0].qualifier, None);
        match &preds[0].predicate {
            Predicate::Eq { column, value } => {
                assert_eq!(column, "product_type");
                assert_eq!(value, &Literal::Text("paint".into()));
            }
            other => panic!("expected Eq predicate, got {:?}", other),
        }
    }

    #[test]
    fn handles_literal_on_left() {
        let w = parse_where("SELECT * FROM t WHERE 'paint' = product_type");
        let preds = extract_predicates(&w, &|_| true);
        assert_eq!(preds.len(), 1);
    }

    #[test]
    fn splits_and_conjuncts() {
        let w = parse_where("SELECT * FROM t WHERE a = 'x' AND b = 'y' AND c > 0");
        let preds = extract_predicates(&w, &|_| true);
        // Two equalities, and `c > 0` as "c is not NULL".
        assert_eq!(preds.len(), 3);
        assert!(matches!(&preds[2].predicate, Predicate::IsNotNull { column } if column == "c"));
    }

    #[test]
    fn drops_or_and_not_branches() {
        let w = parse_where("SELECT * FROM t WHERE a = 'x' OR a = 'y'");
        assert!(
            extract_predicates(&w, &|_| true).is_empty(),
            "OR must not yield definite facts"
        );
        let w = parse_where("SELECT * FROM t WHERE NOT (a = 'x')");
        assert!(extract_predicates(&w, &|_| true).is_empty());
        let w = parse_where("SELECT * FROM t WHERE b = 'y' AND (a = 'x' OR a IS NOT NULL)");
        assert_eq!(extract_predicates(&w, &|_| true).len(), 1);
    }

    #[test]
    fn reports_qualifier() {
        let w = parse_where(
            "SELECT * FROM t p JOIN u ON true \
             WHERE p.product_type = 'paint' AND u.x IS NOT NULL AND y IS NOT NULL",
        );
        let qualifiers: Vec<Option<String>> = extract_predicates(&w, &|_| true)
            .into_iter()
            .map(|p| p.qualifier)
            .collect();
        assert_eq!(
            qualifiers,
            vec![Some("p".to_string()), Some("u".to_string()), None]
        );
    }

    #[test]
    fn rejects_references_longer_than_alias_dot_column() {
        // `a.b.c` is either schema.table.column or alias.column.attribute.
        let w = parse_where("SELECT * FROM t WHERE a.b.c IS NOT NULL AND a.b.c = 'x'");
        assert!(extract_predicates(&w, &|_| true).is_empty());
    }

    #[test]
    fn handles_typecast_literals() {
        // pg_query usually leaves user input alone; this just verifies the cast peeler.
        let w = parse_where("SELECT * FROM t WHERE product_type = 'paint'::text");
        let preds = extract_predicates(&w, &|_| true);
        assert_eq!(preds.len(), 1);
        match &preds[0].predicate {
            Predicate::Eq { value, .. } => {
                assert_eq!(value, &Literal::Text("paint".into()));
            }
            other => panic!("expected Eq predicate, got {:?}", other),
        }
    }

    #[test]
    fn extracts_is_not_null() {
        let w = parse_where("SELECT * FROM t WHERE sync_src IS NOT NULL");
        let preds = extract_predicates(&w, &|_| true);
        assert_eq!(preds.len(), 1);
        match &preds[0].predicate {
            Predicate::IsNotNull { column } => assert_eq!(column, "sync_src"),
            other => panic!("expected IsNotNull predicate, got {:?}", other),
        }
    }

    #[test]
    fn drops_is_null_predicates() {
        // We don't currently emit "IS NULL" as a fact-antecedent shape — only
        // IS NOT NULL. Adding it would require modeling "column IS NULL" facts
        // (e.g., "given product_type = 'paint', mini_material IS NULL").
        let w = parse_where("SELECT * FROM t WHERE sync_src IS NULL");
        let preds = extract_predicates(&w, &|_| true);
        assert!(preds.is_empty());
    }

    fn not_null_columns(sql: &str) -> Vec<String> {
        extract_predicates(&parse_where(sql), &|_| true)
            .into_iter()
            .filter_map(|p| match p.predicate {
                Predicate::IsNotNull { column } => Some(match p.qualifier {
                    Some(q) => format!("{q}.{column}"),
                    None => column,
                }),
                Predicate::Eq { .. } => None,
            })
            .collect()
    }

    #[test]
    fn a_comparison_rejects_null_in_the_columns_its_operands_are_strict_in() {
        let cols = |w: &str| not_null_columns(&format!("SELECT * FROM t WHERE {w}"));
        assert_eq!(cols("a = $1"), ["a"]);
        assert_eq!(cols("t.a < u.b"), ["t.a", "u.b"]);
        assert_eq!(cols("lower(a) = any($1)"), ["a"]);
        assert_eq!(cols("a::text like 'x%' and b in (1, 2)"), ["a", "b"]);
        assert_eq!(cols("a + b * 2 between 1 and c"), ["a", "b"]);
        assert_eq!(cols("upper(trim(a)) is not null"), ["a"]);
        assert_eq!(cols("is_default"), ["is_default"]);
        assert_eq!(cols("tags @> array['x'] and a = a"), ["tags", "a"]);
        // The array of `= ANY` is not looked at; `= ALL` proves nothing.
        assert_eq!(cols("$1 = any(a)"), [] as [&str; 0]);
        assert_eq!(cols("a = all($1)"), [] as [&str; 0]);
    }

    #[test]
    fn expressions_that_absorb_null_reject_nothing() {
        let cols = |w: &str| not_null_columns(&format!("SELECT * FROM t WHERE {w}"));
        for w in [
            "coalesce(a, 0) = 1",
            "a is distinct from 1",
            "a is null",
            "concat(a, 'x') = 'x'",
            "a || b = 'x'",
            "not (a = 1)",
            "a = 1 or b = 1",
            "count(a) over () > 1",
            "(select a) = 1",
        ] {
            assert_eq!(cols(w), [] as [&str; 0], "{w}");
        }
        // A name that only looks like a strict built-in.
        let w = parse_where("SELECT * FROM t WHERE lower(a) = 'x'");
        assert!(extract_predicates(&w, &|_| false).is_empty());
    }

    #[test]
    fn mixes_eq_and_is_not_null_under_and() {
        let w = parse_where(
            "SELECT * FROM t WHERE product_type = 'paint' AND sync_src IS NOT NULL",
        );
        let preds = extract_predicates(&w, &|_| true);
        assert_eq!(preds.len(), 2);
    }
}
