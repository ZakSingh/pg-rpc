use crate::codegen::OID;
use crate::call_graph::CallTarget;
use crate::constraint_analysis::{trigger_event_for, Cmd, RelDep};
use crate::exceptions::PgException;
use crate::fn_index::FunctionIndex;
use itertools::Itertools;
use std::collections::BTreeSet;
use crate::rel_index::RelIndex;
use anyhow::Context;
use postgres::Client;
use std::collections::HashMap;
use ustr::Ustr;

/// Represents the event that triggers the function
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

/// Information about a trigger function
#[derive(Debug, Clone)]
pub struct TriggerFunction {
    pub name: String,
    pub schema: String,
    /// Exceptions that this trigger function can raise, including those of
    /// the functions it calls and of the triggers its DML fires.
    pub exceptions: Vec<PgException>,
    /// DML the trigger function performs, itself or through its callees and
    /// the triggers that DML fires.
    pub rel_deps: Vec<RelDep>,
    /// Functions called from the trigger body, by name as written.
    pub callees: BTreeSet<CallTarget>,
}

impl TriggerFunction {
    /// Add exceptions and DML that reach this function indirectly.
    fn absorb(&mut self, exceptions: Vec<PgException>, rel_deps: Vec<RelDep>) {
        if !exceptions.is_empty() {
            self.exceptions.extend(exceptions);
            self.exceptions = std::mem::take(&mut self.exceptions)
                .into_iter()
                .unique()
                .collect();
        }
        self.rel_deps.extend(rel_deps);
    }
}

/// Information about a trigger
#[derive(Debug, Clone)]
pub struct Trigger {
    pub oid: OID,
    /// The events that fire it. Whatever its timing (BEFORE / AFTER /
    /// INSTEAD OF) and level (ROW / STATEMENT), an error in the trigger fails
    /// the statement.
    pub events: Vec<TriggerEvent>,
    /// `UPDATE OF a, b`: for an UPDATE, the trigger fires only when the
    /// statement assigns one of these columns. `None` fires on any UPDATE.
    /// Does not restrict the trigger's other events.
    pub update_of: Option<Vec<Ustr>>,
    /// A `BEFORE … FOR EACH ROW` trigger: the row it returns is the one
    /// written, so it can change columns the statement did not.
    pub before_row: bool,
    pub function: TriggerFunction,
}

impl Trigger {
    /// Whether `cmd` on the trigger's table fires it.
    ///
    /// An `UPDATE OF` trigger fires only for an UPDATE whose `SET` list names
    /// one of its columns. Postgres decides this from the statement alone: a
    /// column changed by another trigger does not count, so this is exact.
    /// A `WHEN` condition is not looked at; such a trigger is assumed to fire.
    pub fn fires_for(&self, cmd: &Cmd) -> bool {
        if !self.events.contains(&trigger_event_for(cmd)) {
            return false;
        }
        match (cmd, &self.update_of) {
            (Cmd::Update { cols }, Some(update_of)) => cols.iter().any(|c| update_of.contains(c)),
            _ => true,
        }
    }
}

/// Index of triggers organized by table OID
/// `Default` is the empty index: nothing fires.
#[derive(Debug, Clone, Default)]
pub struct TriggerIndex {
    /// Maps table OID to list of triggers on that table
    triggers_by_table: HashMap<OID, Vec<Trigger>>,
}

impl TriggerIndex {
    /// Create a new trigger index by querying the database
    ///
    /// Covers relations in every user schema: a generated function may write
    /// to a table outside the codegen schemas (directly or via a helper), and
    /// the triggers on that table can still fail the call. Partitioned tables
    /// and views (`INSTEAD OF` triggers) are included.
    pub fn new(
        db: &mut Client,
        rel_index: &RelIndex,
        errors_config: Option<&crate::config::ErrorsConfig>,
        fn_index: &FunctionIndex,
    ) -> anyhow::Result<Self> {
        let trigger_sql = include_str!("./queries/trigger_introspection.sql");

        let mut triggers_by_table: HashMap<OID, Vec<Trigger>> = HashMap::new();

        let rows = db
            .query(trigger_sql, &[])
            .context("Trigger introspection query failed")?;

        for row in rows {
            // Postgres `oid` columns deserialize as `u32`, not `i32` —
            // postgres-rust rejects the i32 conversion for oid types.
            let table_oid: OID = row.try_get("table_oid")?;
            let trigger_oid: OID = row.try_get("trigger_oid")?;

            let trigger_name: String = row.try_get("trigger_name")?;
            let table_name = format!(
                "{}.{}",
                row.try_get::<_, String>("schema_name")?,
                row.try_get::<_, String>("table_name")?
            );
            let events = parse_events(
                &row.try_get::<_, Vec<String>>("events")?,
                &trigger_name,
                &table_name,
            );

            let update_of = row
                .try_get::<_, Option<Vec<String>>>("update_of")?
                .map(|cols| cols.iter().map(|c| Ustr::from(c)).collect());

            let function_name: String = row.try_get("function_name")?;
            let function_schema: String = row.try_get("function_schema")?;
            let function_definition: String = row.try_get("function_definition")?;
            let function_language: String = row.try_get("function_language")?;

            // Analyzed like any other function. One that cannot be analyzed
            // (or is not written in PL/pgSQL) still fires; a failure says so
            // instead of silently treating it as raising nothing.
            let (exceptions, rel_deps, callees) = crate::pg_fn::analyze_body(
                &function_schema,
                &function_name,
                &function_language,
                &function_definition,
                rel_index,
                errors_config,
            )
            .unwrap_or_else(|e| {
                log::warn!(
                    "Could not analyze trigger {trigger_name} on {table_name} \
                     (function {function_schema}.{function_name}): {e:#}. \
                     Errors it raises will be missing from generated error enums."
                );
                Default::default()
            });

            let trigger_function = TriggerFunction {
                name: function_name,
                schema: function_schema,
                exceptions,
                rel_deps,
                callees,
            };

            let trigger = Trigger {
                oid: trigger_oid,
                events,
                update_of,
                before_row: row.try_get("before_row")?,
                function: trigger_function,
            };

            triggers_by_table
                .entry(table_oid)
                .or_default()
                .push(trigger);
        }

        let mut index = Self { triggers_by_table };
        index.follow_calls(fn_index);
        index.follow_triggers();
        Ok(index)
    }

    /// Union each trigger function's callees' exceptions and DML into the
    /// trigger, so `perform core.validate(...)` inside a trigger body surfaces
    /// on every function that writes the triggered table. Callee data is
    /// already transitive after `FunctionIndex::follow_calls`.
    fn follow_calls(&mut self, fn_index: &FunctionIndex) {
        for trigger in self.triggers_by_table.values_mut().flatten() {
            let function = &mut trigger.function;
            let mut extra_exceptions = Vec::new();
            let mut extra_deps = Vec::new();
            for target in &function.callees {
                let Some(callee) = fn_index.resolve(target, Some(&function.schema)) else {
                    continue;
                };
                log::debug!(
                    "trigger function {}.{} calls {}.{}; folding its errors in",
                    function.schema,
                    function.name,
                    callee.schema,
                    callee.name
                );
                extra_exceptions.extend(callee.exceptions.iter().cloned());
                extra_deps.extend(callee.rel_deps.iter().cloned());
            }
            function.absorb(extra_exceptions, extra_deps);
        }
    }

    /// Union into each trigger function what the triggers fired by its own
    /// DML raise and write, to any depth: a trigger that writes table B makes
    /// B's triggers part of every statement that fires it. Runs after
    /// [`Self::follow_calls`], so DML done through callees counts.
    fn follow_triggers(&mut self) {
        let by_oid: HashMap<OID, &Trigger> = self
            .triggers_by_table
            .values()
            .flatten()
            .map(|t| (t.oid, t))
            .collect();
        let fired_by = |trigger: &Trigger| -> Vec<OID> {
            trigger
                .function
                .rel_deps
                .iter()
                .flat_map(|dep| self.get_triggers_for(dep.rel_oid, &dep.cmd))
                .map(|t| t.oid)
                .collect()
        };

        let mut additions: HashMap<OID, (Vec<PgException>, Vec<RelDep>)> = HashMap::new();
        for trigger in by_oid.values() {
            // Every trigger reachable from this one. `seen` starts with the
            // trigger itself, so one that re-fires itself terminates.
            let mut seen = BTreeSet::from([trigger.oid]);
            let mut pending = fired_by(trigger);
            let mut exceptions = Vec::new();
            let mut deps = Vec::new();
            while let Some(oid) = pending.pop() {
                if !seen.insert(oid) {
                    continue;
                }
                let nested = by_oid[&oid];
                exceptions.extend(nested.function.exceptions.iter().cloned());
                deps.extend(nested.function.rel_deps.iter().cloned());
                pending.extend(fired_by(nested));
            }
            additions.insert(trigger.oid, (exceptions, deps));
        }

        for trigger in self.triggers_by_table.values_mut().flatten() {
            if let Some((exceptions, deps)) = additions.remove(&trigger.oid) {
                trigger.function.absorb(exceptions, deps);
            }
        }
    }

    /// An index holding one trigger, on `table_oid`.
    #[cfg(test)]
    pub(crate) fn with_trigger(table_oid: OID, trigger: Trigger) -> Self {
        Self {
            triggers_by_table: HashMap::from([(table_oid, vec![trigger])]),
        }
    }

    /// DML performed by the triggers that `cmd` on a table fires.
    pub fn get_rel_deps_for(&self, table_oid: OID, cmd: &Cmd) -> Vec<RelDep> {
        self.get_triggers_for(table_oid, cmd)
            .into_iter()
            .flat_map(|trigger| trigger.function.rel_deps.iter().cloned())
            .collect()
    }

    /// Get all triggers for a specific table
    pub fn get_triggers_for_table(&self, table_oid: OID) -> &[Trigger] {
        self.triggers_by_table
            .get(&table_oid)
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// The triggers that `cmd` on a table fires ([`Trigger::fires_for`]).
    pub fn get_triggers_for(&self, table_oid: OID, cmd: &Cmd) -> Vec<&Trigger> {
        self.get_triggers_for_table(table_oid)
            .iter()
            .filter(|trigger| trigger.fires_for(cmd))
            .collect()
    }

    /// Every exception the triggers that `cmd` on a table fires can raise.
    pub fn get_exceptions_for(&self, table_oid: OID, cmd: &Cmd) -> Vec<PgException> {
        self.get_triggers_for(table_oid, cmd)
            .into_iter()
            .flat_map(|trigger| &trigger.function.exceptions)
            .cloned()
            .collect()
    }
}

/// Decode the event names the introspection query reports for a trigger.
/// A name this code does not know is logged, not silently dropped.
fn parse_events(events: &[String], trigger_name: &str, table_name: &str) -> Vec<TriggerEvent> {
    events
        .iter()
        .filter_map(|event| match event.as_str() {
            "INSERT" => Some(TriggerEvent::Insert),
            "UPDATE" => Some(TriggerEvent::Update),
            "DELETE" => Some(TriggerEvent::Delete),
            other => {
                log::warn!(
                    "Trigger {trigger_name} on {table_name}: ignoring unknown event '{other}'"
                );
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_update_of_trigger_fires_only_for_its_columns() {
        let update = |cols: &[&str]| Cmd::Update {
            cols: cols.iter().map(|c| Ustr::from(c)).collect(),
        };
        let trigger = |events: &[TriggerEvent], update_of: Option<&[&str]>| Trigger {
            oid: 1,
            events: events.to_vec(),
            update_of: update_of.map(|cols| cols.iter().map(|c| Ustr::from(c)).collect()),
            before_row: true,
            function: TriggerFunction {
                name: "f".into(),
                schema: "public".into(),
                exceptions: Vec::new(),
                rel_deps: Vec::new(),
                callees: BTreeSet::new(),
            },
        };
        let insert = Cmd::Insert { on_conflict: None };

        let any_update = trigger(&[TriggerEvent::Update], None);
        assert!(any_update.fires_for(&update(&["bio"])));
        assert!(!any_update.fires_for(&insert));

        let of_handle = trigger(&[TriggerEvent::Insert, TriggerEvent::Update], Some(&["handle", "slug"]));
        assert!(of_handle.fires_for(&update(&["bio", "slug"])));
        assert!(!of_handle.fires_for(&update(&["bio"])));
        // The column list is about UPDATE only.
        assert!(of_handle.fires_for(&insert));
        assert!(!of_handle.fires_for(&Cmd::Delete));
    }

    #[test]
    fn events_are_decoded_and_unknown_ones_skipped() {
        let events = parse_events(
            &["INSERT".to_string(), "TRUNCATE".to_string(), "DELETE".to_string()],
            "trg",
            "public.t",
        );
        assert_eq!(events, [TriggerEvent::Insert, TriggerEvent::Delete]);
    }
}
