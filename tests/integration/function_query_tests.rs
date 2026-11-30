//! Functions are called through query files: the query takes the declared
//! types, the nullability and the errors of the function it calls, and can
//! take its parameters by name.

use super::*;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;

#[test]
fn a_query_calls_a_function_with_its_types_nullability_and_errors() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema shop;
            create domain shop.sku as text check (value ~ '^[A-Z]+-[0-9]+$');
            create table shop.item (sku shop.sku primary key, qty int not null);
            insert into shop.item values ('AB-1', 3);

            create function shop.restock(
                p_sku shop.sku, p_by int default 1, p_note text default null,
                out o_sku shop.sku, out o_qty int, out o_note text)
            language plpgsql as $$
            begin
                update shop.item set qty = qty + p_by where sku = p_sku
                returning qty into o_qty;
                if not found then
                    raise exception 'no such item' using errcode = 'no_data_found';
                end if;
                o_sku := p_sku;
                o_note := p_note;
            end $$;
            comment on function shop.restock is '@pgrpc_not_null(o_sku, o_qty)';

            create function shop.first_sku() returns shop.sku language plpgsql
            as $$ begin return (select min(sku::text) from shop.item); end $$;
            comment on function shop.first_sku is '@pgrpc_not_null';

            create function shop.skus() returns setof shop.item language sql
            as $$ select * from shop.item order by sku $$;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: restock :one
            select o_sku as sku, o_qty as qty, o_note as note
            from shop.restock(p_sku => :sku, p_by => coalesce(:by::int, 1), p_note => :note);

            -- name: first_sku :one
            select shop.first_sku();

            -- name: skus :many
            select shop.skus();

            -- name: find_skus :many
            select sku from shop.item where sku::text like :query order by sku;
        "});
        let query_file = queries.paths[0].clone();

        let project = generate_project(conn_string, |b| {
            b
                .queries_config(queries)
                .named_params([query_file])
        });

        // The schema module holds the schema's types, and nothing callable.
        let generated = project.path().join("src/generated");
        let schema = crate::integration::read_generated(generated.join("shop.rs")).unwrap();
        assert!(schema.contains("pub struct Sku"), "{schema}");
        assert!(!schema.contains("fn restock"), "{schema}");
        assert!(!schema.contains("RestockError"), "{schema}");

        let unit = std::fs::read_to_string(generated.join("queries/restock.rs")).unwrap();
        assert!(unit.contains("pub struct RestockParams<'a>"), "{unit}");
        assert!(unit.contains("args: RestockParams<'_>"), "{unit}");

        run_binary(
            &project,
            conn_string,
            "function_queries",
            "use test_project::shop::{Item, Sku};",
            r#"
    let sku = Sku("AB-1".to_string());

    // OUT columns: the declared (domain) type, NOT NULL where the function's
    // comment says so. An argument passed as None takes its fallback; `note`
    // is optional because `p_note` defaults to NULL.
    let row = queries::restock(&client, queries::RestockParams { sku: &sku, by: None, note: None })
        .await
        .expect("restock");
    let (got, qty, note): (Sku, i32, Option<String>) = (row.sku, row.qty, row.note);
    assert_eq!((got.0.as_str(), qty, note), ("AB-1", 4, None));

    let row = queries::restock(&client, queries::RestockParams { sku: &sku, by: Some(5), note: Some("more") })
        .await
        .expect("restock");
    assert_eq!((row.qty, row.note.as_deref()), (9, Some("more")));
    let row = queries::restock(&client, queries::RestockParams { sku: &sku, by: None, note: None })
        .await
        .expect("restock");
    assert_eq!(row.qty, 10);

    // What the function raises is in the query's error enum.
    let missing = Sku("ZZ-9".to_string());
    match queries::restock(&client, queries::RestockParams { sku: &missing, by: None, note: None }).await {
        Err(queries::RestockError::NoDataFound(_)) => {}
        other => panic!("expected NoDataFound, got {other:?}"),
    }

    // A returned value: the domain, and not an Option.
    let first: Sku = queries::first_sku(&client).await.expect("first_sku");
    assert_eq!(first.0, "AB-1");

    // A parameter may have the name of a local of the generated function.
    let found: Vec<Sku> = queries::find_skus(&client, queries::FindSkusParams { query: "AB%" }).await.expect("find_skus");
    assert_eq!(found.len(), 1);

    // A set of composites: one value per row.
    let items: Vec<Item> = queries::skus(&client).await.expect("skus");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].qty, 10);
"#,
        );
    });
}
