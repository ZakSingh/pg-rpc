//! Whether a query only reads: the `READ_ONLY` constant of its generated
//! `Query` impl, which lets an application send it to a read replica.
//!
//! The claim behind `true` is that Postgres will run the statement in a
//! read-only transaction, which is what a hot standby gives it. So it has to
//! be right in one direction only: anything this cannot see through counts
//! as writing, and the query goes to the primary.
//!
//! A query is read-only when all of this holds:
//!
//! - it is a `SELECT` (or `VALUES`), with no `INSERT` / `UPDATE` / `DELETE` /
//!   `MERGE` in a `WITH` clause, no `SELECT ... INTO`, and no row lock
//!   (`FOR UPDATE`, `FOR SHARE`, ...), which a standby rejects;
//! - no function it calls is declared `VOLATILE`. Postgres does not let a
//!   `STABLE` or `IMMUTABLE` function modify the database, so the declaration
//!   is the contract; a function left at the default (`VOLATILE`) is taken to
//!   write, whatever its body does. A few volatile built-ins that only
//!   produce a value (`random()`, `clock_timestamp()`, ...) are let through;
//! - the same holds for the definition of every view it reads, at any depth.
//!
//! Not looked at: functions behind operators, casts and row-level-security
//! policies. Those are almost never volatile, let alone writing.

use crate::call_graph::{call_target, CallTarget};
use crate::codegen::OID;
use crate::fn_index::FunctionIndex;
use crate::pg_rel::PgRelKind;
use crate::query_introspector::walk_statements;
use crate::rel_index::RelIndex;
use pg_query::protobuf as pb;
use pg_query::protobuf::node::Node as N;
use std::collections::HashMap;
use std::sync::Mutex;

/// Built-in functions that are `VOLATILE` because their result changes from
/// call to call, not because they change anything. They run on a standby.
const VOLATILE_BUT_READ_ONLY: &[&str] = &[
    "random",
    "random_normal",
    "clock_timestamp",
    "timeofday",
    "gen_random_uuid",
    "uuidv4",
    "uuidv7",
];

pub struct ReadOnlyAnalyzer<'a> {
    rel_index: &'a RelIndex,
    fn_index: &'a FunctionIndex,
    /// Per view: why reading it is not read-only, `None` if it is. Queries
    /// are analyzed in parallel and mostly read the same views.
    views: Mutex<HashMap<OID, Option<String>>>,
}

impl<'a> ReadOnlyAnalyzer<'a> {
    pub fn new(rel_index: &'a RelIndex, fn_index: &'a FunctionIndex) -> Self {
        Self {
            rel_index,
            fn_index,
            views: Mutex::new(HashMap::new()),
        }
    }

    /// Why the statement cannot be called read-only, or `None` if it is.
    pub fn blocker(&self, parsed: &pg_query::ParseResult) -> Option<String> {
        let stmts = &parsed.protobuf.stmts;
        if stmts.is_empty() {
            return Some("it has no statement".to_string());
        }
        for raw in stmts {
            let node = raw.stmt.as_deref().and_then(|n| n.node.as_ref());
            if !matches!(node, Some(N::SelectStmt(_))) {
                return Some("it is not a SELECT".to_string());
            }
        }

        let mut blocker = None;
        walk_statements(parsed, &mut |node| {
            if blocker.is_none() {
                blocker = self.node_blocker(node);
            }
        });
        blocker
    }

    fn node_blocker(&self, node: &N) -> Option<String> {
        match node {
            N::InsertStmt(_) | N::UpdateStmt(_) | N::DeleteStmt(_) | N::MergeStmt(_) => {
                Some("it writes in a WITH clause".to_string())
            }
            N::SelectStmt(select) => select_blocker(select),
            N::FuncCall(call) => self.call_blocker(&call.funcname),
            N::RangeVar(range_var) => self.relation_blocker(range_var),
            _ => None,
        }
    }

    fn call_blocker(&self, funcname: &[pb::Node]) -> Option<String> {
        let Some(target) = call_target(funcname) else {
            return Some("it calls a function whose name could not be read".to_string());
        };
        match self.fn_index.volatile(&target) {
            None => Some(format!("it calls {}, which is not a known function", display(&target))),
            Some((_, false)) => None,
            Some(("pg_catalog", true)) if VOLATILE_BUT_READ_ONLY.contains(&target.name.as_str()) => {
                None
            }
            Some((schema, true)) => Some(format!(
                "it calls {}.{}, which is VOLATILE",
                schema, target.name
            )),
        }
    }

    /// A view is read by running its definition. Anything else (a table, a
    /// CTE, a relation that is not indexed) is just read.
    fn relation_blocker(&self, range_var: &pb::RangeVar) -> Option<String> {
        let rel = self.rel_index.resolve_range_var(range_var)?;
        let PgRelKind::View { definition } = &rel.kind else {
            return None;
        };
        if let Some(known) = self.views.lock().unwrap().get(&rel.oid) {
            return known.clone();
        }
        // The lock is not held while the definition is analyzed: that reads
        // the views it is built on.
        let blocker = match pg_query::parse(definition) {
            Ok(parsed) => self.blocker(&parsed),
            Err(e) => Some(format!("its definition did not parse ({e})")),
        }
        .map(|why| {
            format!("it reads the view {}.{}, and {}", rel.id.schema(), rel.id.name(), why)
        });
        self.views.lock().unwrap().insert(rel.oid, blocker.clone());
        blocker
    }
}

/// `INTO` and row locks, on the statement or on an arm of a set operation
/// (the arms are not visited as statements of their own).
fn select_blocker(select: &pb::SelectStmt) -> Option<String> {
    if !select.locking_clause.is_empty() {
        return Some("it locks rows (FOR UPDATE / FOR SHARE)".to_string());
    }
    if select.into_clause.is_some() {
        return Some("it is a SELECT INTO".to_string());
    }
    [&select.larg, &select.rarg]
        .into_iter()
        .flatten()
        .find_map(|arm| select_blocker(arm))
}

fn display(target: &CallTarget) -> String {
    match &target.schema {
        Some(schema) => format!("{}.{}", schema, target.name),
        None => target.name.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_id::PgId;
    use crate::pg_rel::PgRel;

    fn fn_index() -> FunctionIndex {
        FunctionIndex::from_fns([])
            .with_volatility("public", "lookup", false)
            .with_volatility("public", "record_view", true)
            .with_volatility("pg_catalog", "lower", false)
            .with_volatility("pg_catalog", "count", false)
            .with_volatility("pg_catalog", "random", true)
            .with_volatility("pg_catalog", "nextval", true)
    }

    fn rel(oid: OID, name: &str, kind: PgRelKind) -> PgRel {
        PgRel {
            oid,
            id: PgId::new(Some("public".into()), name.into()),
            kind,
            constraints: Vec::new(),
            columns: Vec::new(),
            column_types: Vec::new(),
        }
    }

    fn rel_index() -> RelIndex {
        let mut index = RelIndex::default();
        let view = |definition: &str| PgRelKind::View { definition: definition.to_string() };
        for rel in [
            rel(1, "account", PgRelKind::Table),
            rel(2, "plain_view", view("select id, lower(name) from account")),
            rel(3, "counting_view", view("select id, record_view(id) from account")),
            rel(4, "stacked_view", view("select * from counting_view")),
        ] {
            index.insert(rel.oid, rel);
        }
        index
    }

    fn blocker(sql: &str) -> Option<String> {
        let (rel_index, fn_index) = (rel_index(), fn_index());
        ReadOnlyAnalyzer::new(&rel_index, &fn_index).blocker(&pg_query::parse(sql).unwrap())
    }

    #[test]
    fn plain_reads_are_read_only() {
        for sql in [
            "select id from account where id = $1",
            "select count(*) from account a join account b using (id)",
            "with a as (select id from account) select * from a union all select 1",
            "values (1), (2)",
            "select lookup(id), lower(name) from account order by random()",
            "select * from plain_view",
            "select exists (select 1 from account where id = $1)",
        ] {
            assert_eq!(blocker(sql), None, "{sql}");
        }
    }

    #[test]
    fn statements_that_write_are_not() {
        for sql in [
            "insert into account (id) values ($1)",
            "update account set id = 1",
            "delete from account",
            "call record_view(1)",
            "with gone as (delete from account returning id) select * from gone",
            "select id into scratch from account",
        ] {
            assert!(blocker(sql).is_some(), "{sql}");
        }
    }

    #[test]
    fn row_locks_are_not_read_only() {
        assert!(blocker("select id from account for update").is_some());
        assert!(blocker("select id from account for share skip locked").is_some());
        assert!(blocker("select (select id from account limit 1 for update)").is_some());
    }

    #[test]
    fn a_volatile_call_anywhere_is_not_read_only() {
        for sql in [
            "select record_view($1)",
            "select * from record_view($1)",
            "select id from account where record_view(id) is not null",
            "select id from account order by id limit record_view(1)",
            "select nextval('account_id_seq')",
            "select count(*) filter (where record_view(id) > 0) from account",
        ] {
            let why = blocker(sql).unwrap_or_else(|| panic!("read-only: {sql}"));
            assert!(why.contains("VOLATILE"), "{sql}: {why}");
        }
    }

    #[test]
    fn an_unknown_function_is_not_read_only() {
        let why = blocker("select mystery(1)").unwrap();
        assert!(why.contains("mystery"), "{why}");
    }

    #[test]
    fn a_view_is_read_through_to_what_it_calls() {
        let why = blocker("select * from counting_view").unwrap();
        assert!(why.contains("public.counting_view") && why.contains("record_view"), "{why}");
        let why = blocker("select * from account join stacked_view using (id)").unwrap();
        assert!(why.contains("public.stacked_view") && why.contains("record_view"), "{why}");
    }
}
