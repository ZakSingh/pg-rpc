//! Helpers for reading CHECK constraints ([`crate::parse_check_facts`]).

use pg_query::protobuf::ConstrType;
use pg_query::{Node, NodeEnum};

/// Parse the text `pg_get_constraintdef` gives for a CHECK constraint
/// (`CHECK (expr)`) and return `expr`.
///
/// The text is not a statement on its own, so it is parsed as a column
/// constraint of a throwaway `CREATE TABLE`. `None` if it does not parse or
/// holds no CHECK constraint.
pub(crate) fn parse_check_expr(check_expression: &str) -> Option<Node> {
    let parsed =
        pg_query::parse(&format!("CREATE TABLE _t (_c TEXT {})", check_expression)).ok()?;
    let NodeEnum::CreateStmt(create) = crate::ast::first_stmt(&parsed.protobuf)? else {
        return None;
    };

    let check_expr = |node: &Node| match &node.node {
        Some(NodeEnum::Constraint(c)) if c.contype() == ConstrType::ConstrCheck => {
            c.raw_expr.as_deref().cloned()
        }
        _ => None,
    };

    create.table_elts.iter().find_map(|elt| match &elt.node {
        // The constraint hangs off the column definition...
        Some(NodeEnum::ColumnDef(col_def)) => col_def.constraints.iter().find_map(check_expr),
        // ...or, written differently, sits at table level.
        _ => check_expr(elt),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_check_expression_out_of_constraintdef_text() {
        let expr = parse_check_expr("CHECK ((status = 'a'::text))").unwrap();
        assert!(matches!(expr.node, Some(NodeEnum::AExpr(_))));

        assert!(parse_check_expr("CHECK (").is_none());
        assert!(parse_check_expr("NOT NULL").is_none());
    }
}
