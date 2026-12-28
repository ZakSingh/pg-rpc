//! What a run noticed that is worth telling its author but is not an error:
//! annotations, casts and query types that change nothing, functions that could be
//! declared `STABLE`. Each is logged as it is found (`RUST_LOG=pgrpc=warn`)
//! and counted here, for the summary [`crate::PgrpcBuilder::build`] prints
//! and returns.

use std::collections::BTreeSet;
use std::sync::Mutex;

/// The notes of one run. Queries are analyzed in parallel, so it is shared
/// by reference and locks inside.
#[derive(Debug, Default)]
pub struct Diagnostics {
    inner: Mutex<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    redundant_annotations: usize,
    redundant_casts: Vec<(String, String, String)>,
    redundant_query_types: Vec<(String, String)>,
    stable_hints: BTreeSet<String>,
    json_problems: usize,
}

impl Diagnostics {
    /// A `@pgrpc_not_null` that asserts what the analysis already proves.
    /// Such an annotation changes nothing today and would hide the day a
    /// schema change makes it wrong, so it is better deleted.
    pub(crate) fn redundant_not_null(&self, owner: &str, name: &str) {
        self.inner.lock().unwrap().redundant_annotations += 1;
        log::warn!("{owner}: @pgrpc_not_null on `{name}` is redundant, it is already inferred NOT NULL");
    }

    /// A `@pgrpc_nullable` naming a query parameter that is inferred nullable
    /// anyway.
    pub(crate) fn redundant_nullable(&self, owner: &str, name: &str) {
        self.inner.lock().unwrap().redundant_annotations += 1;
        log::warn!("{owner}: @pgrpc_nullable on `{name}` is redundant, it is already inferred nullable");
    }

    /// A query parameter whose casts (`places` of them, the first to
    /// `type_text`) change nothing: the parameter has that type without them.
    pub(crate) fn redundant_cast(&self, owner: &str, param: &str, type_text: &str, places: usize, at: &str) {
        self.inner.lock().unwrap().redundant_casts.push((
            owner.to_string(),
            param.to_string(),
            type_text.to_string(),
        ));
        let places = if places > 1 { format!(" (written {places} times)") } else { String::new() };
        log::warn!("{at}: {owner}: the cast `::{type_text}` on `{param}`{places} is redundant, the parameter has that type without it");
    }

    /// A query whose declared type (`:one`, `:opt`, `:many`, `:exec`) is the
    /// one inferred for it without the declaration. Left in place it would
    /// go on overruling the inference when the query changes.
    pub(crate) fn redundant_query_type(&self, query: &str, query_type: &str, at: &str) {
        self.inner
            .lock()
            .unwrap()
            .redundant_query_types
            .push((query.to_string(), query_type.to_string()));
        log::warn!("{at}: query {query}: `:{query_type}` is redundant, it is already inferred");
    }

    /// A function (`schema.function`) that keeps a query from being read-only
    /// only by being declared `VOLATILE`: nothing in its body, or in what it
    /// calls, writes. Reported once however many queries call it.
    pub(crate) fn stable_hint(&self, name: &str) {
        if self.inner.lock().unwrap().stable_hints.insert(name.to_string()) {
            log::warn!(
                "{name} is VOLATILE but looks like it only reads; declare it STABLE \
                 and the queries that call it can be READ_ONLY"
            );
        }
    }

    /// Something wrong with the JSON a query builds, which keeps it from
    /// getting a type: a key written twice.
    pub(crate) fn json_problem(&self, owner: &str, problem: &str) {
        self.inner.lock().unwrap().json_problems += 1;
        log::warn!("{owner}: {problem}");
    }

    /// How many problems were found in the JSON queries build.
    pub fn json_problems(&self) -> usize {
        self.inner.lock().unwrap().json_problems
    }

    /// How many redundant annotations were found.
    pub fn redundant_annotations(&self) -> usize {
        self.inner.lock().unwrap().redundant_annotations
    }

    /// The redundant parameter casts, as (owner, parameter, type):
    /// `("query get_user", ":id", "bigint")`.
    pub fn redundant_casts(&self) -> Vec<(String, String, String)> {
        self.inner.lock().unwrap().redundant_casts.clone()
    }

    /// The queries whose declared type is the inferred one, as (query, type):
    /// `("get_user", "opt")`, in name order.
    pub fn redundant_query_types(&self) -> Vec<(String, String)> {
        let mut found = self.inner.lock().unwrap().redundant_query_types.clone();
        found.sort();
        found
    }

    /// The functions that could be declared `STABLE`, in name order.
    pub fn stable_hints(&self) -> Vec<String> {
        self.inner.lock().unwrap().stable_hints.iter().cloned().collect()
    }

    /// One line per kind of note, for the end of a run.
    pub(crate) fn summary(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let mut notes = Vec::new();
        if inner.redundant_annotations > 0
            || !inner.redundant_casts.is_empty()
            || !inner.redundant_query_types.is_empty()
        {
            notes.push(format!(
                "pgrpc: {} @pgrpc annotation(s), {} parameter cast(s) and {} query type(s) are \
                 redundant (already inferred); run with RUST_LOG=pgrpc=warn to list them",
                inner.redundant_annotations,
                inner.redundant_casts.len(),
                inner.redundant_query_types.len()
            ));
        }
        if inner.json_problems > 0 {
            notes.push(format!(
                "pgrpc: {} JSON object(s) built by queries write a key twice and are left \
                 untyped; run with RUST_LOG=pgrpc=warn to list them",
                inner.json_problems
            ));
        }
        if !inner.stable_hints.is_empty() {
            notes.push(format!(
                "pgrpc: {} function(s) are VOLATILE but look like they only read, which keeps \
                 the queries calling them from being READ_ONLY; declare them STABLE: {}",
                inner.stable_hints.len(),
                inner.stable_hints.iter().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
        notes
    }
}
