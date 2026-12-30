//! Base type mappings that have to agree with what `postgres-types` accepts,
//! types the generator cannot map at all, and the derives chosen for domains.

use super::*;
use crate::integration::compile_helpers::{assert_compilation_success, compile_project, read_pretty};
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;

/// `timestamp`, `oid` and `"char"` decode and encode with the Rust types the
/// generator picks for them, as function results, parameters and row fields.
#[test]
fn timestamp_oid_and_char_round_trip() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema tm;
            create table tm.event (
                id int primary key,
                at timestamp not null,
                ended_at timestamp,
                kind "char" not null,
                rel oid not null
            );
            insert into tm.event values (1, '2024-01-02 03:04:05.25', null, 'x', 42);
            create view tm.event_view as select * from tm.event;

            create function tm.echo_ts(p_at timestamp) returns timestamp
                language sql as $$ select p_at $$;
            create function tm.echo_oid(p_oid oid) returns oid
                language sql as $$ select p_oid $$;
            create function tm.echo_char(p_c "char") returns "char"
                language sql as $$ select p_c $$;
            create function tm.events() returns setof tm.event_view
                language sql as $$ select * from tm.event_view $$;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: echo_ts :one
            select tm.echo_ts(:at);

            -- name: echo_oid :one
            select tm.echo_oid(:oid);

            -- name: echo_char :one
            select tm.echo_char(:c);

            -- name: events :many
            select tm.events();
        "});

        let project = generate_project(conn_string, |b| {
            b
                .queries_config(queries)
        });
        run_binary(
            &project,
            conn_string,
            "type_mapping",
            "use time::macros::datetime;",
            r#"
    let at: time::PrimitiveDateTime = datetime!(2024-01-02 03:04:05.25);
    let echoed: Option<time::PrimitiveDateTime> = queries::EchoTs { at: &at }.exec(&client).await.expect("timestamp");
    assert_eq!(echoed, Some(at));

    let echoed: Option<u32> = queries::EchoOid { oid: 4_000_000_000 }.exec(&client).await.expect("oid");
    assert_eq!(echoed, Some(4_000_000_000));

    let echoed: Option<i8> = queries::EchoChar { c: b'q' as i8 }.exec(&client).await.expect("char");
    assert_eq!(echoed, Some(b'q' as i8));

    let events = queries::Events.exec(&client).await.expect("events");
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.at, at);
    assert_eq!(event.ended_at, None);
    assert_eq!(event.kind, b'x' as i8);
    assert_eq!(event.rel, 42);

    // Timestamps without a zone serialize as ISO 8601 without an offset.
    let json = serde_json::to_value(event).expect("serialize");
    assert_eq!(json["at"], "2024-01-02T03:04:05.25");
    assert_eq!(json["ended_at"], serde_json::Value::Null);
    let back: tm::EventView = serde_json::from_value(json).expect("deserialize");
    assert_eq!(back.at, at);
    let whole: tm::EventView = serde_json::from_value(serde_json::json!({
        "id": 1, "at": "2024-01-02T03:04:05", "kind": 120, "rel": 42
    })).expect("deserialize without fractional seconds");
    assert_eq!(whole.at, datetime!(2024-01-02 03:04:05));
"#,
        );
    });
}

/// Types with no Rust mapping (ranges, intervals, …) do not abort
/// generation: the queries (calls of functions among them) and columns that use them are left
/// out, and everything else still compiles and runs.
#[test]
fn unsupported_types_are_skipped() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema un;
            create domain un.span as interval;
            create type un.mixed as (id int, during tstzrange, label text);
            create table un.booking (
                id int primary key,
                during tstzrange,
                days int4multirange,
                took interval,
                price money,
                net cidr,
                mac macaddr,
                flags bit(4),
                doc xml,
                at_tz timetz,
                span un.span,
                spans interval[],
                label text not null
            );
            insert into un.booking (id, label, took) values (1, 'first', '1 hour');
            create view un.booking_view as select * from un.booking;

            create function un.bookings() returns setof un.booking_view
                language sql as $$ select * from un.booking_view $$;
            create function un.mixed(p_id int) returns un.mixed
                language sql as $$ select row(p_id, null, 'm')::un.mixed $$;
            create function un.label(p_id int) returns text
                language sql as $$ select label from un.booking where id = p_id $$;

            create function un.takes_range(p_r int4range) returns int
                language sql as $$ select 1 $$;
            create function un.returns_interval() returns interval
                language sql as $$ select interval '1 day' $$;
            create function un.returns_span() returns un.span
                language sql as $$ select interval '1 day' $$;
            create function un.returns_intervals() returns interval[]
                language sql as $$ select array[interval '1 day'] $$;
            create function un.out_money(out p_a int, out p_b money)
                language sql as $$ select 1, 2::money $$;
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: booking_label :one
            select label from un.booking where id = :id;

            -- name: booking_took :one
            select took from un.booking where id = :id;

            -- name: booking_by_range :many
            select id from un.booking where during && :during;

            -- name: bookings :many
            select un.bookings();

            -- name: mixed :one
            select un.mixed(:id);

            -- name: label :one
            select un.label(:id);

            -- name: takes_range :one
            select un.takes_range(:r);

            -- name: returns_interval :one
            select un.returns_interval();

            -- name: returns_span :one
            select un.returns_span();

            -- name: returns_intervals :one
            select un.returns_intervals();

            -- name: out_money :one
            select p_a, p_b from un.out_money();
        "});

        let project = generate_project(conn_string, |b| b.queries_config(queries));
        let un_rs = read_pretty(project.path().join("src/generated/un.rs"));
        let queries_rs = read_pretty(project.path().join("src/generated/queries.rs"));

        assert!(!un_rs.contains("struct Span"), "`struct Span` should be skipped:\n{un_rs}");
        for skipped in [
            "struct TakesRange",
            "struct ReturnsInterval",
            "struct ReturnsSpan",
            "struct ReturnsIntervals",
            "struct OutMoney",
            "struct BookingTook",
            "struct BookingByRange",
        ] {
            assert!(!queries_rs.contains(skipped), "`{skipped}` should be skipped:\n{queries_rs}");
        }
        for kept in ["struct BookingLabel", "struct Bookings", "struct Mixed", "struct Label"] {
            assert!(queries_rs.contains(kept), "`{kept}` should be generated:\n{queries_rs}");
        }
        assert!(!un_rs.contains("compile_error"), "nothing should fall through:\n{un_rs}");
        assert!(!queries_rs.contains("compile_error"), "nothing should fall through:\n{queries_rs}");
        assert!(!un_rs.contains("compile_error"), "nothing should fall through:\n{un_rs}");

        run_binary(
            &project,
            conn_string,
            "unsupported",
            "",
            r#"
    let rows = queries::Bookings.exec(&client).await.expect("view rows");
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].id, rows[0].label.as_str()), (1, "first"));

    let mixed = queries::Mixed { id: 5 }.exec(&client).await.expect("composite");
    assert_eq!((mixed.id, mixed.label.as_deref()), (Some(5), Some("m")));

    assert_eq!(queries::Label { id: 1 }.exec(&client).await.expect("label").as_deref(), Some("first"));
    assert_eq!(queries::BookingLabel { id: 1 }.exec(&client).await.expect("query"), "first");
"#,
        );
    });
}

/// A domain newtype only derives what its inner type can: `Vec<f64>` has no
/// `Eq`/`Hash`, and a composite has neither `PartialEq`.
#[test]
fn domain_derives_follow_the_inner_type() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema dd;
            create type dd.point as (x float8, y float8);
            create type dd.color as enum ('red', 'green');
            create domain dd.weights as float8[];
            create domain dd.ratio as float8;
            create domain dd.ratios as dd.ratio[];
            create domain dd.points as dd.point[];
            create domain dd.palette as dd.color[];
            create domain dd.tags as text[];
            create domain dd.doc as jsonb;
            create domain dd.started as time;

            create view dd.v as select
                null::dd.weights as a, null::dd.ratios as b, null::dd.points as c,
                null::dd.palette as d, null::dd.tags as e, null::dd.doc as f,
                null::dd.started as h;
            "#,
        )
        .expect("schema");

        let (_views_dir, views) = crate::integration::run_helpers::view_values(conn_string);
        let project = generate_project(conn_string, |b| b.queries_config(views));
        add_derive_checks(project.path());
        assert_compilation_success(compile_project(project.path()));
    });
}

/// Asserts, at compile time, the traits each domain is expected to have.
fn add_derive_checks(project_dir: &std::path::Path) {
    let lib_rs = project_dir.join("src/lib.rs");
    let mut lib = crate::integration::read_generated(&lib_rs).expect("read lib.rs");
    lib.push_str(indoc! {r#"

        fn eq_hash<T: Eq + std::hash::Hash>() {}
        fn partial_eq<T: PartialEq>() {}

        #[allow(dead_code)]
        fn derive_checks() {
            partial_eq::<generated::dd::Weights>();
            partial_eq::<generated::dd::Ratios>();
            eq_hash::<generated::dd::Palette>();
            eq_hash::<generated::dd::Tags>();
            eq_hash::<generated::dd::Doc>();
            eq_hash::<generated::dd::Started>();
        }
    "#});
    std::fs::write(&lib_rs, lib).expect("write lib.rs");
}

/// `[types]` maps a Postgres type to a Rust type of the user's own, which
/// also rescues types pgrpc has no mapping for.
#[test]
fn configured_type_mapping_is_used() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema tmap;
            create function tmap.echo_mac(p_mac macaddr) returns macaddr
                language sql as $$ select p_mac $$;
            create function tmap.echo_span(p_span interval) returns interval
                language sql as $$ select p_span $$;
            "#,
        )
        .expect("schema");

        let query_file = |queries_dir: &tempfile::TempDir| pgrpc::QueriesConfig {
            paths: vec![queries_dir.path().join("queries.sql").to_string_lossy().to_string()],
        };
        let (queries_dir, _) = queries_config(indoc! {"
            -- name: echo_mac :one
            select tmap.echo_mac(:mac);

            -- name: echo_span :one
            select tmap.echo_span(:span);
        "});

        let generate = |configure: fn(pgrpc::PgrpcBuilder) -> pgrpc::PgrpcBuilder| {
            let out = tempfile::TempDir::new().expect("temp dir");
            configure(
                pgrpc::PgrpcBuilder::new()
                    .connection_string(conn_string)
                    .queries_config(query_file(&queries_dir))
                    .output_path(out.path()),
            )
            .build()
            .expect("generation should succeed");
            crate::integration::compile_helpers::read_pretty(out.path().join("queries.rs"))
        };

        // Unmapped: both queries use unsupported types and are left out.
        let unmapped = generate(|b| b);
        assert!(!unmapped.contains("struct EchoMac"), "{unmapped}");
        assert!(!unmapped.contains("struct EchoSpan"), "{unmapped}");

        // Mapped by bare name and by schema-qualified name.
        let mapped = generate(|b| {
            b.type_mapping("macaddr", "crate::net::Mac")
                .type_mapping("pg_catalog.interval", "String")
        });
        assert!(mapped.contains("struct EchoMac"), "{mapped}");
        assert!(mapped.contains("crate::net::Mac"), "{mapped}");
        assert!(mapped.contains("struct EchoSpan"), "{mapped}");

        // A mapping that is not a Rust type fails generation.
        let out = tempfile::TempDir::new().expect("temp dir");
        let err = pgrpc::PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(query_file(&queries_dir))
            .type_mapping("macaddr", "not a type!")
            .output_path(out.path())
            .build()
            .expect_err("invalid mapping should fail");
        assert!(format!("{err:#}").contains("macaddr"), "{err:#}");
    });
}

/// A domain mapped to a type of the user's own, written the obvious way (a
/// newtype with the `postgres-types` derives): it is re-exported from its
/// schema's module, so a `crate::` path also works in a query target; it is
/// sent both where Postgres asks for the domain (an assignment) and where it
/// asks for the base type (a comparison); and the domain's CHECK is still in
/// the error analysis.
#[test]
fn a_mapped_domain_is_reexported_and_sent_in_every_position() {
    use crate::integration::compile_helpers::{
        create_test_cargo_project, regenerate_test_cargo_project,
    };
    use crate::integration::run_helpers::run_binary;

    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create domain public.slug as text constraint slug_lowercase check (value = lower(value));
            create type public.tagged as (slug public.slug, weight int);
            create table public.page (
                id    serial primary key,
                slug  public.slug not null unique,
                alias public.slug
            );
            "#,
        )
        .expect("schema");

        let project = create_test_cargo_project(conn_string);
        let sql = project.path().join("sql");
        std::fs::create_dir_all(sql.join("owned")).unwrap();
        std::fs::write(
            sql.join("main.sql"),
            indoc! {"
                -- name: create_page :one
                insert into public.page (slug, alias) values (:slug, :alias) returning id;

                -- name: page_slug :opt
                select slug from public.page where id = :id;

                -- name: page_by_slug :opt
                select id, slug, alias from public.page where slug = :slug;

                -- name: pages_by_alias :many
                select id from public.page where :alias::public.slug is null or alias = :alias order by id;

                -- name: echo_tagged :one
                select (:tagged::public.tagged).slug;
            "},
        )
        .unwrap();
        std::fs::write(
            sql.join("owned/owned.sql"),
            indoc! {"
                -- name: page_id_of :opt
                select id from public.page where slug = :slug;
            "},
        )
        .unwrap();
        regenerate_test_cargo_project(project.path(), conn_string, |builder| {
            builder
                .query_path(sql.join("**/*.sql").to_string_lossy())
                .query_target(
                    [sql.join("owned/*.sql").to_string_lossy()],
                    project.path().join("src/owned").to_string_lossy(),
                    "crate::generated",
                )
                .type_mapping("public.slug", "crate::slug::Slug")
        });

        let src = project.path().join("src");
        let unit = crate::integration::read_generated(src.join("generated/public/slug.rs")).unwrap();
        assert_eq!(unit.trim(), "pub use crate::slug::Slug;", "{unit}");
        // The user's path is written once; everything else names the re-export.
        for file in ["generated/queries/page_by_slug.rs", "owned/queries/page_id_of.rs", "generated/public/tagged.rs"] {
            let code = crate::integration::read_generated(src.join(file)).unwrap();
            assert!(code.contains("super::public::Slug"), "{file}:\n{code}");
            assert!(!code.contains("crate::slug"), "{file}:\n{code}");
        }
        let errors = crate::integration::read_generated(src.join("generated/errors.rs")).unwrap();
        assert!(errors.contains("SlugLowercase"), "the domain's CHECK is still analyzed");

        let mut lib_rs = std::fs::read_to_string(src.join("lib.rs")).unwrap();
        lib_rs.push_str(indoc! {r#"
            pub mod owned;
            pub mod slug {
                #[derive(
                    Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize,
                    postgres_types::ToSql, postgres_types::FromSql,
                )]
                #[postgres(name = "slug")]
                pub struct Slug(pub String);
            }
        "#});
        std::fs::write(src.join("lib.rs"), lib_rs).unwrap();

        run_binary(
            &project,
            conn_string,
            "mapped_domain",
            "use test_project::public::{Slug, Tagged};",
            r#"
    let home = Slug("home".to_string());
    // Assignment: Postgres asks for the domain.
    let id = queries::CreatePage { slug: &home, alias: None }.exec(&client).await.expect("insert");
    let about = Slug("about".to_string());
    let about_id = queries::CreatePage { slug: &about, alias: Some(&home) }.exec(&client).await.expect("insert");

    // A result column, which Postgres reports as the base type.
    assert_eq!(queries::PageSlug { id }.exec(&client).await.expect("read"), Some(home.clone()));

    // Comparison: Postgres asks for the base type.
    let row = queries::PageBySlug { slug: &about }.exec(&client).await.expect("compare").expect("row");
    assert_eq!((row.id, row.slug, row.alias), (about_id, about.clone(), Some(home.clone())));
    // ...from a query target too, and when the parameter is nullable.
    assert_eq!(owned::queries::PageIdOf { slug: &home }.exec(&client).await.expect("target"), Some(id));
    assert_eq!(queries::PagesByAlias { alias: Some(&home) }.exec(&client).await.expect("some"), vec![about_id]);
    assert_eq!(queries::PagesByAlias { alias: None }.exec(&client).await.expect("none"), vec![id, about_id]);

    // Inside a composite, where the field's type is the domain.
    let tagged = Tagged { slug: Some(home.clone()), weight: Some(1) };
    assert_eq!(queries::EchoTagged { tagged: &tagged }.exec(&client).await.expect("composite"), Some(home.clone()));

    // The CHECK is the database's to enforce, and is a typed error.
    let shouting = Slug("LOUD".to_string());
    let err = queries::CreatePage { slug: &shouting, alias: None }.exec(&client).await.expect_err("check");
    assert_eq!(err.as_db_error().and_then(|db| db.constraint()), Some("slug_lowercase"), "{err:?}");
"#,
        );
    });
}

/// A computed column keeps the domain its expression has. Postgres reports
/// the base type of every domain column, so the generator takes the domain
/// from the expression, and only where Postgres would give it.
#[test]
fn a_computed_column_keeps_its_domain() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create domain object_path as text check (value <> '');
            create table product (product_id int primary key);
            create table product_image (
                product_id    int references product,
                path          object_path not null,
                alt_path      object_path,
                display_order int
            );
            "#,
        )
        .expect("schema");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: computed :many
            select (select pi.path from product_image pi
                    where pi.product_id = p.product_id
                    order by pi.display_order limit 1) as sub,
                   d.through,
                   coalesce(d.alt_path, d.path) as both,
                   coalesce(d.alt_path, 'none') as literal,
                   case when d.display_order > 0 then d.path end as no_else,
                   case when d.display_order > 0 then d.path else d.alt_path end as with_else,
                   (select max(pi.path) from product_image pi) as biggest
            from product p
            join (select x.*, (select y.path from product_image y limit 1) as through
                  from product_image x) d using (product_id);
        "});
        let project = generate_project(conn_string, |b| b.queries_config(queries));
        let code = read_pretty(project.path().join("src/generated/queries/computed.rs"));

        // The domain, as `pg_typeof` says.
        for field in ["sub", "through", "with_else"] {
            let expected = format!("pub {field}: Option<super::public::ObjectPath>,");
            assert!(code.contains(&expected), "{field}:\n{code}");
        }
        assert!(code.contains("pub both: super::public::ObjectPath,"), "{code}");
        // The base type: an untyped literal (the NULL of a missing ELSE is
        // one) resolves the others under their domains, and `max` is a
        // function of the base type.
        assert!(code.contains("pub literal: String,"), "{code}");
        for field in ["no_else", "biggest"] {
            let expected = format!("pub {field}: Option<String>,");
            assert!(code.contains(&expected), "{field}:\n{code}");
        }

        for (expr, expected) in [
            ("(select pi.path from product_image pi limit 1)", "object_path"),
            ("coalesce(d.alt_path, d.path)", "object_path"),
            ("coalesce(d.alt_path, 'none')", "text"),
            ("case when true then d.path end", "text"),
            ("case when true then d.path else d.alt_path end", "object_path"),
            ("(select max(pi.path) from product_image pi)", "text"),
        ] {
            let sql = format!(
                "select pg_typeof({expr})::text from (select null::object_path as path, null::object_path as alt_path) d"
            );
            let actual: String = client.query_one(&sql, &[]).expect("pg_typeof").get(0);
            assert_eq!(actual, expected, "{expr}");
        }
    });
}
