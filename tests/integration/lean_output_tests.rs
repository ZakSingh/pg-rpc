//! What is left out of the generated code because nothing would use it, and
//! what the query functions share instead of each carrying a copy.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;

/// A type is generated when a query (or a task, or an error) uses it, and a
/// composite can be sent to Postgres only when a query takes it as a
/// parameter, directly or inside another type.
#[test]
fn types_are_generated_for_what_queries_use() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema lean;
            create type lean.part as (n int);
            create type lean.sent as (id int, parts lean.part[]);
            create type lean.returned as (id int, label text);
            create type lean.unused as (id int);
            create type lean.listed as (id int);
            create domain lean.listed_list as lean.listed[];
            create type lean.holder as (items lean.listed_list);
            create table lean.t (id int primary key, label text);
            create view lean.used_view as select id, label from lean.t;
            create view lean.column_view as select id, label from lean.t;
            create view lean.unused_view as select id, null::lean.unused as u from lean.t;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: count_parts :one
            select cardinality((:sent::lean.sent).parts);

            -- name: a_returned :one
            select row(1, 'x')::lean.returned;

            -- name: a_holder :one
            select null::lean.holder;

            -- name: used_views :many
            select v from lean.used_view v;

            -- name: column_views :many
            select id, label from lean.column_view;
        "});
        let project = generate_project(conn_string, |b| b.queries_config(queries));
        let code = read_pretty(project.path().join("src/generated/lean.rs"));

        // Taken as a parameter: written, with the type inside it.
        assert!(code.contains("impl postgres_types::ToSql for Sent"), "{code}");
        assert!(code.contains("impl postgres_types::ToSql for Part"), "{code}");
        // Only returned: read, not written.
        assert!(code.contains("impl<'a> postgres_types::FromSql<'a> for Returned"), "{code}");
        assert!(!code.contains("ToSql for Returned"), "{code}");
        // Only returned too, but inside a domain, whose derived `FromSql`
        // needs it of what the domain is over.
        assert!(code.contains("pub struct ListedList(pub Vec<super::lean::Listed>)"), "{code}");
        assert!(code.contains("impl postgres_types::ToSql for Listed"), "{code}");
        assert!(!code.contains("ToSql for Holder"), "{code}");
        assert!(code.contains("pub struct UsedView"), "{code}");
        assert!(!code.contains("ToSql for UsedView"), "{code}");
        // A view whose columns are selected is a row struct of the query.
        assert!(!code.contains("ColumnView"), "{code}");
        // Nothing uses these.
        assert!(!code.contains("UnusedView"), "{code}");
        assert!(!code.contains("Unused"), "{code}");

        run_binary(
            &project,
            conn_string,
            "lean_types",
            "use test_project::lean::{Part, Sent, Returned};",
            r#"
    let sent = Sent { id: Some(1), parts: Some(vec![Part { n: Some(1) }, Part { n: Some(2) }]) };
    assert_eq!(queries::CountParts { sent: &sent }.exec(&client).await.expect("count_parts"), Some(2));
    let returned: Returned = queries::AReturned.exec(&client).await.expect("a_returned");
    assert_eq!(returned.label.as_deref(), Some("x"));
    assert_eq!(queries::UsedViews.exec(&client).await.expect("used_views").len(), 0);
    assert_eq!(queries::ColumnViews.exec(&client).await.expect("column_views").len(), 0);
"#,
        );
    });
}

/// With tracing, a query's round trips to the database happen inside a span
/// named after it; the query function only says which.
#[test]
fn a_query_runs_in_its_span() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(client, "create table spanned (id int primary key);").expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: count_spanned :one
            select count(*) from spanned;

            -- name: add_spanned :exec
            insert into spanned (id) values (:id);

            -- name: spanned_ids :many
            select id from spanned order by id;
        "});
        let project =
            generate_project(conn_string, |b| b.queries_config(queries).enable_tracing(true));
        let generated = project.path().join("src/generated");

        let unit = read_pretty(generated.join("queries/count_spanned.rs"));
        assert!(unit.contains(r#"tracing::info_span!(target : "pgrpc", "queries.count_spanned")"#), "{unit}");
        assert!(!unit.contains("instrument"), "{unit}");
        let runtime = read_pretty(generated.join("runtime.rs"));
        assert_eq!(runtime.matches(".instrument(span)").count(), 3, "{runtime}");

        run_binary(
            &project,
            conn_string,
            "spans",
            indoc! {r#"
                use std::sync::{Arc, Mutex};
                use tracing::span::{Attributes, Id, Record};
                use tracing::{Event, Metadata, Subscriber};

                /// Records the name of every span, and which were entered.
                #[derive(Clone, Default)]
                struct Names {
                    created: Arc<Mutex<Vec<&'static str>>>,
                    targets: Arc<Mutex<Vec<&'static str>>>,
                    entered: Arc<Mutex<Vec<u64>>>,
                }

                impl Subscriber for Names {
                    fn enabled(&self, _: &Metadata<'_>) -> bool {
                        true
                    }
                    fn new_span(&self, span: &Attributes<'_>) -> Id {
                        let mut created = self.created.lock().unwrap();
                        created.push(span.metadata().name());
                        self.targets.lock().unwrap().push(span.metadata().target());
                        Id::from_u64(created.len() as u64)
                    }
                    fn record(&self, _: &Id, _: &Record<'_>) {}
                    fn record_follows_from(&self, _: &Id, _: &Id) {}
                    fn event(&self, _: &Event<'_>) {}
                    fn enter(&self, span: &Id) {
                        self.entered.lock().unwrap().push(span.into_u64());
                    }
                    fn exit(&self, _: &Id) {}
                }
            "#},
            r#"
    let names = Names::default();
    tracing::subscriber::set_global_default(names.clone()).expect("subscriber");

    queries::AddSpanned { id: 1 }.exec(&client).await.expect("add_spanned");
    assert_eq!(queries::CountSpanned.exec(&client).await.expect("count_spanned"), 1);
    assert_eq!(queries::SpannedIds.exec(&client).await.expect("spanned_ids"), vec![1]);

    let created = names.created.lock().unwrap().clone();
    let ours: Vec<&str> = created.iter().copied().filter(|name| name.starts_with("queries.")).collect();
    assert_eq!(ours, ["queries.add_spanned", "queries.count_spanned", "queries.spanned_ids"]);
    // Each was entered: the work happened inside it. And each has the one
    // target, not this crate's module path.
    let entered = names.entered.lock().unwrap().clone();
    let targets = names.targets.lock().unwrap().clone();
    for (index, name) in created.iter().enumerate() {
        if name.starts_with("queries.") {
            assert_eq!(targets[index], "pgrpc", "{name}");
            assert!(entered.contains(&(index as u64 + 1)), "{name} was never entered");
        }
    }
"#,
        );
    });
}
