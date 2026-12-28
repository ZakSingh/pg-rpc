//! Parameters named `{group}__{field}`: a nested struct, or, when one
//! `unnest(...)` call reads the whole group, a slice of rows.

use super::*;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;

const SCHEMA: &str = r#"
    create schema g;
    create domain g.code as text check (value ~ '^[a-z]+$');
    create type g.kind as enum ('direct', 'paid');
    create table g.touch (
        visitor_id int not null,
        code g.code not null,
        kind g.kind not null,
        landing_url text not null,
        referrer_url text,
        clicks bigint,
        source text not null default 'web'
    );
    create table g.place (
        id int primary key,
        city text not null,
        zip text,
        tags text[] not null default '{}',
        weights int[] not null default '{}'
    );
"#;

#[test]
fn groups_of_parameters_are_structs_and_rows() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(client, SCHEMA).expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: record_touches :execrows
            insert into g.touch (visitor_id, code, kind, landing_url, referrer_url, clicks, source)
            select t.visitor_id, t.code, t.kind, t.landing_url, t.referrer_url, t.clicks, :source
            from unnest(:touches__visitor_id::int[], :touches__code::g.code[], :touches__kind::g.kind[],
                        :touches__landing_url::text[], :touches__referrer_url::text[],
                        :touches__clicks::bigint[])
                   as t(visitor_id, code, kind, landing_url, referrer_url, clicks);

            -- name: record_required_touches :execrows
            -- @pgrpc_not_null(touches__referrer_url, source)
            insert into g.touch (visitor_id, code, kind, landing_url, referrer_url, source)
            select t.visitor_id, 'x', 'direct', '/', t.referrer_url, coalesce(:source, 'web')
            from unnest(:touches__visitor_id::int[], :touches__referrer_url::text[])
                   as t(visitor_id, referrer_url);

            -- name: touches_and_places :one
            with touched as (
                insert into g.touch (visitor_id, code, kind, landing_url)
                select v, 'x', 'direct', u
                from unnest(:touches__visitor_id::int[], :touches__landing_url::text[]) as t(v, u)
                returning 1
            ), placed as (
                insert into g.place (id, city)
                select * from unnest(:places__id::int[], :places__city::text[])
                returning 1
            )
            select (select count(*) from touched) as touched,
                   (select count(*) from placed) as placed,
                   :label::text as label;

            -- name: visitors_of :many
            -- @pgrpc_nullable(only__visitor_id)
            select t.visitor_id from g.touch t
            where t.visitor_id in (select unnest(:only__visitor_id::int[]))
            order by 1;

            -- name: add_place :exec
            -- @pgrpc_nullable(address__zip)
            insert into g.place (id, city, zip) values (:id, :address__city, :address__zip);

            -- name: tag_place :exec
            update g.place set tags = :lists__tags::text[], weights = :lists__weights::int[]
            where id = :id;
        "});

        let project = generate_project(conn_string, |b| b.queries_config(queries));
        run_binary(
            &project,
            conn_string,
            "grouped_params",
            "use test_project::g::{Code, Kind};",
            r#"
    let code = |s: &str| serde_json::from_value::<Code>(serde_json::json!(s)).expect("code");
    let (ab, cd) = (code("ab"), code("cd"));

    // A row group: one struct per row. `referrer_url` and `clicks` are
    // optional because the columns they are written to are nullable.
    let touches = vec![
        queries::RecordTouchesTouches {
            visitor_id: 1,
            code: &ab,
            kind: Kind::Direct,
            landing_url: "/a",
            referrer_url: Some("https://example.com"),
            clicks: None,
        },
        queries::RecordTouchesTouches {
            visitor_id: 2,
            code: &cd,
            kind: Kind::Paid,
            landing_url: "/b",
            referrer_url: None,
            clicks: Some(7),
        },
    ];
    let inserted = queries::RecordTouches { touches: &touches, source: "beacon" }
        .exec(&client)
        .await
        .expect("record touches");
    assert_eq!(inserted, 2);

    let rows = client
        .query(
            "select visitor_id, code::text, kind::text, landing_url, referrer_url, clicks, source \
             from g.touch order by visitor_id",
            &[],
        )
        .await
        .expect("read back");
    let read = |i: usize| {
        let r = &rows[i];
        (
            r.get::<_, i32>(0),
            r.get::<_, String>(1),
            r.get::<_, String>(2),
            r.get::<_, String>(3),
            r.get::<_, Option<String>>(4),
            r.get::<_, Option<i64>>(5),
            r.get::<_, String>(6),
        )
    };
    assert_eq!(
        read(0),
        (1, "ab".into(), "direct".into(), "/a".into(), Some("https://example.com".into()), None, "beacon".into())
    );
    assert_eq!(read(1), (2, "cd".into(), "paid".into(), "/b".into(), None, Some(7), "beacon".into()));

    // No rows is no rows.
    let none = queries::RecordTouches { touches: &[], source: "beacon" }
        .exec(&client)
        .await
        .expect("no touches");
    assert_eq!(none, 0);

    // `@pgrpc_not_null` on parameters: a row field written to a nullable
    // column and a parameter with a fallback are both required.
    let required = queries::RecordRequiredTouches {
        touches: &[queries::RecordRequiredTouchesTouches { visitor_id: 8, referrer_url: "https://r.example" }],
        source: "ad",
    }
    .exec(&client)
    .await
    .expect("required touches");
    assert_eq!(required, 1);
    client.execute("delete from g.touch where visitor_id = 8", &[]).await.expect("tidy");

    // Two row groups and a plain parameter in one statement.
    let counts = queries::TouchesAndPlaces {
        touches: &[
            queries::TouchesAndPlacesTouches { visitor_id: 3, landing_url: "/c" },
            queries::TouchesAndPlacesTouches { visitor_id: 4, landing_url: "/d" },
            queries::TouchesAndPlacesTouches { visitor_id: 5, landing_url: "/e" },
        ],
        places: &[queries::TouchesAndPlacesPlaces { id: 1, city: "Leeds" }],
        label: "both",
    }
    .exec(&client)
    .await
    .expect("touches and places");
    assert_eq!((counts.touched, counts.placed, counts.label.as_deref()), (3, 1, Some("both")));

    // A group of one field, read by a one-argument unnest, and optional
    // because the annotation says so.
    let seen = queries::VisitorsOf {
        only: &[
            queries::VisitorsOfOnly { visitor_id: Some(2) },
            queries::VisitorsOfOnly { visitor_id: None },
            queries::VisitorsOfOnly { visitor_id: Some(5) },
            queries::VisitorsOfOnly { visitor_id: Some(9) },
        ],
    }
    .exec(&client)
    .await
    .expect("visitors");
    assert_eq!(seen, vec![2, 5]);

    // A group no unnest reads is a nested struct of ordinary parameters.
    queries::AddPlace {
        id: 2,
        address: queries::AddPlaceAddress { city: "York", zip: None },
    }
    .exec(&client)
    .await
    .expect("add place");
    queries::AddPlace {
        id: 3,
        address: queries::AddPlaceAddress { city: "Hull", zip: Some("HU1") },
    }
    .exec(&client)
    .await
    .expect("add place");

    // Arrays included: they are not rows unless unnest says so.
    let tags = vec!["a".to_string(), "b".to_string(), "c".to_string()];
    let weights = vec![1];
    queries::TagPlace {
        lists: queries::TagPlaceLists { tags: &tags, weights: &weights },
        id: 3,
    }
    .exec(&client)
    .await
    .expect("tag place");

    let places = client
        .query("select id, city, zip, tags, weights from g.place order by id", &[])
        .await
        .expect("places");
    assert_eq!(places.len(), 3);
    assert_eq!(places[1].get::<_, Option<String>>(2), None);
    assert_eq!(places[2].get::<_, Option<String>>(2).as_deref(), Some("HU1"));
    assert_eq!(places[2].get::<_, Vec<String>>(3), tags);
    assert_eq!(places[2].get::<_, Vec<i32>>(4), weights);
            "#,
        );
    });
}

/// The error generation ends in for one query file.
fn generation_error(conn_string: &str, queries: &str) -> String {
    let (_queries_dir, queries) = queries_config(queries);
    let out = tempfile::TempDir::new().expect("temp dir");
    let err = pgrpc::PgrpcBuilder::new()
        .connection_string(conn_string)
        .output_path(out.path())
        .queries_config(queries)
        .build()
        .expect_err("generation should fail");
    format!("{err:#}")
}

#[test]
fn clashing_parameter_and_group_names_are_errors() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(client, SCHEMA).expect("schema");

        let err = generation_error(
            conn_string,
            "-- name: clash :exec\nupdate g.place set city = :a__b::text, zip = :a_b::text;\n",
        );
        assert!(err.contains("`a__b` and `a_b` have the same name in Rust"), "{err}");

        let err = generation_error(
            conn_string,
            "-- name: clash :exec\nupdate g.place set city = :a__b::text, zip = :a::text;\n",
        );
        assert!(err.contains("`a` would be both a parameter and a group"), "{err}");

        // `@pgrpc_not_null` names a result column or a parameter, not both and not neither.
        let err = generation_error(
            conn_string,
            "-- name: q :exec\n-- @pgrpc_not_null(nothing)\nupdate g.place set zip = :zip;\n",
        );
        assert!(err.contains("`nothing`, which is not a parameter"), "{err}");
        let err = generation_error(
            conn_string,
            "-- name: q :many\n-- @pgrpc_not_null(nothing)\nselect zip from g.place where city = :city;\n",
        );
        assert!(err.contains("`nothing`, which is neither a result column nor a parameter"), "{err}");
        let err = generation_error(
            conn_string,
            "-- name: q :many\n-- @pgrpc_not_null(zip)\nselect zip from g.place where zip = :zip;\n",
        );
        assert!(err.contains("`zip`, which is both a result column and a parameter"), "{err}");

        let err = generation_error(
            conn_string,
            "-- name: clash :many\nselect id, city from g.place where city = :row__city;\n",
        );
        assert!(err.contains("`ClashRow`"), "{err}");
    });
}
