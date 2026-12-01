//! The date/timestamp serde codecs are generated once, in the shared
//! `datetime_serde` module, and every schema module, `queries` and `tasks`
//! refer to that one definition.

use super::*;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};

#[test]
fn datetime_codecs_are_shared_across_schemas_and_queries() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema tb;
            create table tb.doc (id int primary key, day date not null, at timestamp);
            insert into tb.doc values (1, '2024-05-06', '2024-05-06 07:08:09');

            create function tb.docs() returns setof tb.doc
                language sql as $$ select * from tb.doc $$;
            "#,
        )
        .expect("schema");

        let (_dir, queries) = queries_config(
            "-- name: Docs :many\nselect id, day, at from tb.doc order by id;\n\n\
             -- name: doc_rows :many\nselect tb.docs();\n",
        );
        let project =
            generate_project(conn_string, |b| b.queries_config(queries));
        run_binary(
            &project,
            conn_string,
            "shared_datetime",
            "",
            r#"
    // Query rows and composite rows serialize their dates through the
    // shared codecs.
    let rows = queries::Docs.exec(&client).await.expect("docs");
    let json = serde_json::to_value(&rows[0]).expect("json");
    assert_eq!(json["day"], "2024-05-06");
    assert_eq!(json["at"], "2024-05-06T07:08:09.0");

    let docs = queries::DocRows.exec(&client).await.expect("docs");
    let json = serde_json::to_value(&docs[0]).expect("json");
    assert_eq!(json["day"], "2024-05-06");
    let back: tb::Doc = serde_json::from_value(json).expect("from json");
    assert_eq!(back.day, docs[0].day);
    assert_eq!(back.at, docs[0].at);
"#,
        );
    });
}

#[test]
fn schema_named_like_a_shared_module_is_rejected() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // A view gives the schema a type, and so a module, of its own.
        let schema = "datetime_serde";
        execute_sql(
            client,
            &format!("create schema {schema}; create view {schema}.v as select 1 as x;"),
        )
        .expect("schema");
        let out = tempfile::TempDir::new().expect("temp dir");
        let (_views_dir, views) = crate::integration::run_helpers::view_values(conn_string);
        let error = pgrpc::PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(views)
            .output_path(out.path())
            .build()
            .expect_err("a reserved module name");
        assert!(format!("{error:#}").contains("is reserved"), "{error:#}");
        execute_sql(client, &format!("drop schema {schema} cascade;")).expect("drop");
    });
}
