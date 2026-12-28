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
            -- VOLATILE by default, but they only read: reported, not trusted.
            create function q.peek(p_id int) returns text
                language plpgsql as $$
                begin
                    return lower(q.label_of(p_id));
                end $$;
            create function q.peek_deep(p_id int) returns text
                language sql as $$ select q.peek(p_id) $$;
            -- Not reported: calls a function that writes; runs dynamic SQL.
            create function q.peek_then_look(p_id int) returns text
                language sql as $$ select q.look_at(p_id) $$;
            create function q.peek_dynamic(p_id int) returns text
                language plpgsql as $$
                declare v text;
                begin
                    execute 'select label from q.thing where id = $1' into v using p_id;
                    return v;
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

            -- name: peeked :one
            select q.peek(:id);

            -- name: peeked_deep :one
            select q.peek_deep(:id);

            -- name: peeked_then_looked :one
            select q.peek_then_look(:id);

            -- name: peeked_dynamic :one
            select q.peek_dynamic(:id);

            -- name: watched :many
            select id, label from q.watched;

            -- name: rewatched :many
            select id, label from q.rewatched;

            -- name: type :one
            select 'a struct named like a type the generated code uses'::text;
        "});

        let (project, diagnostics) =
            crate::integration::compile_helpers::create_test_cargo_project_reporting(conn_string, |b| b.queries_config(queries));

        assert_eq!(diagnostics.stable_hints(), ["q.peek", "q.peek_deep"]);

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
    // A body that only reads is reported, not believed.
    assert!(!queries::Peeked::READ_ONLY);
    assert!(!queries::PeekedDeep::READ_ONLY);
    assert!(!queries::Rewatched::READ_ONLY);

    // A query's struct takes its name whatever that name is.
    assert!(!queries::Type.exec(&client).await.expect("type").is_empty());

    // Read-only queries run together as a tuple: one round trip, the
    // outputs in order, behind the same trait.
    let together = (queries::ThingLabel { id: 1 }, queries::ThingIds, queries::StableLabel { id: 1 });
    let (label, ids, stable) = assert_send(together.exec(&client)).await.expect("tuple exec");
    assert_eq!((label.as_str(), ids, stable.as_deref()), ("one", vec![1], Some("one")));
    let ((label, ids), name, read_only) = run(&(queries::ThingLabel { id: 1 }, queries::ThingIds), &client)
        .await
        .expect("generic tuple exec");
    assert_eq!((label.as_str(), ids, name, read_only), ("one", vec![1], "tuple", true));
    // The first error is the tuple's, as the shared error; the connection
    // is fit for use afterwards.
    match (queries::ThingIds, queries::ThingLabel { id: 9 }, queries::Labelled).exec(&client).await {
        Err(PgRpcError::NoRows { item }) => assert_eq!(item, "thing_label"),
        other => panic!("expected NoRows from the tuple, got {other:?}"),
    }
    assert_eq!(queries::ThingIds.exec(&client).await.expect("after a failed tuple"), vec![1]);
    // Eight is the most.
    let eight = (
        queries::ThingIds, queries::ThingIds, queries::ThingIds, queries::ThingIds,
        queries::ThingIds, queries::ThingIds, queries::ThingIds, queries::Labelled,
    );
    assert_eq!(eight.exec(&client).await.expect("eight").7.len(), 1);
    // `exec_unchecked` runs any queries together: here a read through a
    // function left VOLATILE, which `exec` would not compile with.
    {
        use test_project::runtime::Queries;
        let (ids, peeked) = assert_send((queries::ThingIds, queries::Peeked { id: 1 }).exec_unchecked(&client))
            .await
            .expect("unchecked tuple");
        assert_eq!((ids, peeked.as_deref()), (vec![1], Some("one")));
        // Writes too, and they are all applied in a transaction or not at all.
        client.batch_execute("begin").await.expect("begin");
        let failed = (
            queries::AddThing { id: 7, label: "seven" },
            queries::AddThing { id: 1, label: "taken" },
        )
            .exec_unchecked(&client)
            .await;
        assert!(failed.is_err(), "the second insert repeats a key");
        client.batch_execute("rollback").await.expect("rollback");
        assert_eq!(queries::ThingIds.exec(&client).await.expect("ids"), vec![1]);
    }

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

        // A tuple with a query that writes does not compile.
        let name = "tuple_with_a_write";
        crate::integration::compile_helpers::add_test_binary(
            project.path(),
            name,
            &crate::integration::run_helpers::binary_source(
                name,
                "use test_project::runtime::Query;",
                r#"
    let _ = (queries::ThingIds, queries::AddThing { id: 5, label: "five" }).exec(&client).await;
"#,
            ),
        );
        let output = crate::integration::compile_helpers::compile_and_run_with_args(project.path(), name, &[conn_string]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "a tuple with a write should not compile");
        assert!(stderr.contains("queries run together as a tuple must all be READ_ONLY (or use exec_unchecked)"), "{stderr}");

    });
}

/// A failed statement is classified once, in `errors`, and each query's enum
/// keeps the variants it lists. Also here, to share the compile: the label
/// helpers on enums, and which parameter casts are reported as redundant.
#[test]
fn errors_are_classified_once_and_narrowed_per_query() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema k;
            create type k.mood as enum ('happy', 'so-so', 'sad');
            create domain k.code as text check (value ~ '^[a-z]+$');
            -- Sorts first: a violation of the domain's CHECK is classified as this table's.
            create table k.first (id int primary key, code k.code);
            create table k.second (
                id int primary key,
                code k.code,
                qty int not null check (qty > 0),
                mood k.mood not null default 'happy'
            );
            create table k.log (id int primary key);
            create function k.fail() returns void language plpgsql as
                $$ begin raise exception 'no' using errcode = 'P0777'; end $$;
            create function k.check_fail() returns void language plpgsql as
                $$ begin raise exception 'no' using errcode = 'check_violation'; end $$;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: add_second :exec
            insert into k.second (id, code, qty) values (:id, :code::text, :qty);

            -- name: add_log :exec
            insert into k.log (id) values (:id);

            -- name: fail :exec
            select k.fail();

            -- name: check_fail :exec
            select k.check_fail();

            -- name: mood_of :opt
            select mood from k.second where id = :id;

            -- name: cast_plain :opt
            select qty from k.second where id = :id::int;

            -- name: cast_widens :one
            select :n::bigint + 1 as n;

            -- name: cast_pair :one
            select coalesce(:a::int, :b::int) as v;

            -- name: cast_domain :many
            select id from k.second where code = :code::k.code;

            -- name: cast_limit :many
            select id from k.second order by id limit :n::int;
        "});

        let (project, diagnostics) =
            crate::integration::compile_helpers::create_test_cargo_project_reporting(conn_string, |b| b.queries_config(queries));

        let reported = diagnostics.redundant_casts();
        let cast = |owner: &str, param: &str| {
            (format!("query {owner}"), param.to_string(), "int".to_string())
        };
        assert!(reported.contains(&cast("cast_plain", ":id")), "{reported:?}");
        // One of the two can go, not both.
        assert!(reported.contains(&cast("cast_pair", ":b")), "{reported:?}");
        assert_eq!(reported.len(), 2, "{reported:?}");

        run_binary(
            &project,
            conn_string,
            "error_classification",
            "use test_project::errors::{PgRpcError, SecondConstraint};\nuse test_project::k::Mood;",
            r#"
    let add = |id, code, qty| queries::AddSecond { id, code, qty };
    add(1, Some("abc"), 1).exec(&client).await.expect("insert");

    match add(1, Some("abc"), 1).exec(&client).await {
        Err(queries::AddSecondError::SecondConstraint(SecondConstraint::PrimaryKey, _)) => {}
        other => panic!("expected the primary key, got {other:?}"),
    }
    match add(2, Some("abc"), 0).exec(&client).await {
        Err(queries::AddSecondError::SecondConstraint(SecondConstraint::SecondQtyCheck, _)) => {}
        other => panic!("expected the qty check, got {other:?}"),
    }
    // The domain's CHECK does not say which table; it is this query's table's.
    match add(2, Some("ABC"), 1).exec(&client).await {
        Err(queries::AddSecondError::SecondConstraint(SecondConstraint::CodeCheck, _)) => {}
        other => panic!("expected the domain check, got {other:?}"),
    }
    // Back in `PgRpcError`, it is still the table's variant.
    let err = add(1, Some("abc"), 1).exec(&client).await.unwrap_err();
    assert!(matches!(
        PgRpcError::from(err),
        PgRpcError::SecondConstraint(SecondConstraint::PrimaryKey, _)
    ));

    queries::AddLog { id: 1 }.exec(&client).await.expect("log");
    assert!(matches!(
        queries::AddLog { id: 1 }.exec(&client).await,
        Err(queries::AddLogError::LogConstraint(..))
    ));

    assert!(matches!(queries::Fail.exec(&client).await, Err(queries::FailError::P0777(_))));
    // An explicit raise with a constraint class's SQLSTATE names no constraint.
    assert!(matches!(
        queries::CheckFail.exec(&client).await,
        Err(queries::CheckFailError::CheckViolation(_))
    ));

    assert_eq!(queries::MoodOf { id: 1 }.exec(&client).await.expect("mood"), Some(Mood::Happy));
    assert_eq!(Mood::ALL, &[Mood::Happy, Mood::SoSo, Mood::Sad]);
    assert_eq!(Mood::SoSo.as_str(), "so-so");
    assert_eq!(Mood::from_label("so-so"), Some(Mood::SoSo));
    assert_eq!(Mood::from_label("So-So"), None);
"#,
        );
    });
}

/// A declared `:type` that says what is inferred anyway is reported, like a
/// redundant annotation; one that overrules the inference is not.
#[test]
fn a_declared_query_type_that_is_inferred_anyway_is_reported() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            "create schema q; create table q.thing (id int primary key, label text not null);",
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: by_key :opt
            select label from q.thing where id = :id;

            -- name: all_of_them :many
            select id from q.thing;

            -- name: how_many :one
            select count(*) from q.thing;

            -- name: add :exec
            insert into q.thing (id, label) values (:id, :label);

            -- name: must_exist :one
            select label from q.thing where id = :id;

            -- name: at_most_one :opt
            select label from q.thing where label = :label limit 1;

            -- name: removed :execrows
            delete from q.thing where id = :id;

            -- name: undeclared
            select id from q.thing;
        "});

        let out = tempfile::TempDir::new().expect("temp dir");
        let diagnostics = pgrpc::PgrpcBuilder::new()
            .connection_string(conn_string)
            .output_path(out.path())
            .queries_config(queries)
            .build()
            .expect("generation");

        let redundant: Vec<(String, String)> = diagnostics.redundant_query_types();
        let redundant: Vec<(&str, &str)> =
            redundant.iter().map(|(query, kind)| (query.as_str(), kind.as_str())).collect();
        assert_eq!(
            redundant,
            [
                ("add", "exec"),
                ("all_of_them", "many"),
                ("at_most_one", "opt"),
                ("by_key", "opt"),
                ("how_many", "one"),
            ]
        );
    });
}
