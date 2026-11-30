//! Runtime behaviour of generated queries: a `:one` query that
//! matches nothing, DEFAULT substitution next to text that merely looks
//! like a parameter, and the `Query` trait every query implements.

use super::*;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;

#[test]
fn one_query_without_rows_and_default_rewriting() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema q;
            create table q.thing (
                id int primary key,
                label text not null default 'none',
                note text not null
            );
            insert into q.thing values (1, 'one', 'first');
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: thing_label :one
            select label from q.thing where id = :id;

            -- name: thing_row :one
            select id, label from q.thing where id = :id;

            -- name: thing_row_opt :opt
            select id, label from q.thing where id = :id;

            -- name: thing_labels :many
            select label from q.thing order by id;

            -- name: add_thing :one
            insert into q.thing (id, label, note) -- $2 is the label
            values (:id, :label, 'costs $2') /* not $1 */
            returning label;
        "});

        let project = generate_project(conn_string, |b| b.queries_config(queries));
        run_binary(
            &project,
            conn_string,
            "query_runtime",
            "use test_project::errors::PgRpcError;",
            r#"
    // Rows that exist decode as before.
    assert_eq!(queries::ThingLabel { id: 1 }.exec(&client).await.expect("label"), "one");
    let row = queries::ThingRow { id: 1 }.exec(&client).await.expect("row");
    assert_eq!((row.id, row.label.as_str()), (1, "one"));
    assert!(queries::ThingRowOpt { id: 9 }.exec(&client).await.expect("opt").is_none());
    assert_eq!(queries::ThingLabels.exec(&client).await.expect("many"), vec!["one".to_string()]);

    // A `:one` query with no row is an error the caller can match on.
    match (queries::ThingLabel { id: 9 }).exec(&client).await {
        Err(queries::ThingLabelError::Other(PgRpcError::NoRows { item })) => {
            assert_eq!(item, "thing_label");
        }
        other => panic!("expected NoRows for a scalar :one query, got {other:?}"),
    }
    match (queries::ThingRow { id: 9 }).exec(&client).await {
        Err(queries::ThingRowError::Other(PgRpcError::NoRows { item })) => {
            assert_eq!(item, "thing_row");
        }
        other => panic!("expected NoRows for a struct :one query, got {other:?}"),
    }
    let err = queries::ThingRow { id: 9 }.exec(&client).await.unwrap_err();
    assert!(err.as_db_error().is_none());
    assert_eq!(PgRpcError::from(err).to_string(), "thing_row: query returned no rows");

    // Omitting the label takes the column default; the `$2` inside the
    // string literal and the ones in comments are left alone.
    let label = queries::AddThing { id: 2, label: None }.exec(&client).await.expect("insert with default");
    assert_eq!(label, "none");
    let label = queries::AddThing { id: 3, label: Some("three") }.exec(&client).await.expect("insert with value");
    assert_eq!(label, "three");
    let notes: Vec<String> = client
        .query("select note from q.thing where id in (2, 3) order by id", &[])
        .await
        .expect("notes")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(notes, vec!["costs $2".to_string(), "costs $2".to_string()]);
"#,
        );
    });
}

/// Code that is generic over queries: it reads their name and whether they
/// only read, runs them, and unifies their errors.
#[test]
fn queries_are_values_behind_one_trait() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema q;
            create table q.thing (id int primary key, label text not null);
            insert into q.thing values (1, 'one');
            create table q.seen (thing_id int not null);

            create function q.label_of(p_id int) returns text stable
                language sql as $$ select label from q.thing where id = p_id $$;
            -- Left at the default, VOLATILE, and it does write.
            create function q.look_at(p_id int) returns text
                language plpgsql as $$
                begin
                    insert into q.seen values (p_id);
                    return (select label from q.thing where id = p_id);
                end $$;
            create view q.labelled as select id, q.label_of(id) as label from q.thing;
            create view q.watched as select id, q.look_at(id) as label from q.thing;
            create view q.rewatched as select * from q.watched;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: thing_label :one
            select label from q.thing where id = :id;

            -- name: thing_ids :many
            select id from q.thing order by random();

            -- name: stable_label :one
            select q.label_of(:id);

            -- name: labelled :many
            select id, label from q.labelled;

            -- name: add_thing :exec
            insert into q.thing (id, label) values (:id, :label);

            -- name: moved_things :many
            with moved as (delete from q.thing where id = :id returning id) select id from moved;

            -- name: locked_thing :opt
            select id from q.thing where id = :id for update;

            -- name: looked_at :one
            select q.look_at(:id);

            -- name: watched :many
            select id, label from q.watched;

            -- name: rewatched :many
            select id, label from q.rewatched;

            -- name: type :one
            select 'a struct named like a type the generated code uses'::text;
        "});

        let project = generate_project(conn_string, |b| b.queries_config(queries));
        run_binary(
            &project,
            conn_string,
            "query_trait",
            "use test_project::errors::PgRpcError;\nuse test_project::runtime::Query;",
            r#"
    /// What a wrapper that picks the connection would be written against.
    async fn run<Q: Query>(
        query: &Q,
        client: &deadpool_postgres::Client,
    ) -> Result<(Q::Output, &'static str, bool), PgRpcError> {
        let output = query.exec(client).await.map_err(Into::into)?;
        Ok((output, Q::NAME, Q::READ_ONLY))
    }
    fn assert_send<T: Send>(value: T) -> T {
        value
    }

    // A query is a value: built once, run as often as needed.
    let query = queries::ThingLabel { id: 1 };
    assert_eq!(query.exec(&client).await.expect("inherent exec"), "one");
    let (label, name, read_only) = assert_send(run(&query, &client)).await.expect("generic exec");
    assert_eq!((label.as_str(), name, read_only), ("one", "thing_label", true));

    // The error is the query's own, and converts to the shared one.
    match run(&queries::ThingLabel { id: 9 }, &client).await {
        Err(PgRpcError::NoRows { item }) => assert_eq!(item, "thing_label"),
        other => panic!("expected NoRows, got {other:?}"),
    }
    let own: Result<String, queries::ThingLabelError> =
        Query::exec(&queries::ThingLabel { id: 9 }, &client).await;
    assert!(own.is_err());

    // Reads: plain selects, a value-only volatile built-in, a STABLE
    // function, and a view over one.
    assert!(queries::ThingLabel::READ_ONLY);
    assert!(queries::ThingIds::READ_ONLY);
    assert!(queries::StableLabel::READ_ONLY);
    assert!(queries::Labelled::READ_ONLY);

    // Not reads: DML, DML in a CTE, a row lock, a VOLATILE function, and a
    // view that calls one, at any depth.
    assert!(!queries::AddThing::READ_ONLY);
    assert!(!queries::MovedThings::READ_ONLY);
    assert!(!queries::LockedThing::READ_ONLY);
    assert!(!queries::LookedAt::READ_ONLY);
    assert!(!queries::Watched::READ_ONLY);
    assert!(!queries::Rewatched::READ_ONLY);

    // A query's struct takes its name whatever that name is.
    assert!(!queries::Type.exec(&client).await.expect("type").is_empty());

    // What READ_ONLY promises: the statement runs in a read-only transaction.
    client.batch_execute("begin read only").await.expect("begin");
    let (ids, _, _) = run(&queries::ThingIds, &client).await.expect("read-only select");
    assert_eq!(ids, vec![1]);
    let (label, _, _) = run(&queries::StableLabel { id: 1 }, &client).await.expect("stable call");
    assert_eq!(label.as_deref(), Some("one"));
    assert_eq!(run(&queries::Labelled, &client).await.expect("view").0.len(), 1);
    client.batch_execute("rollback").await.expect("rollback");

    client.batch_execute("begin read only").await.expect("begin");
    assert!(run(&queries::LookedAt { id: 1 }, &client).await.is_err());
    client.batch_execute("rollback").await.expect("rollback");
"#,
        );
    });
}
