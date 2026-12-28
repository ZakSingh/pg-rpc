//! JSON a query builds is decoded into generated types: the generated
//! source has the structs the query's constructors describe, and a compiled
//! binary reads real rows into them.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::{queries_config, run_binary};
use indoc::indoc;

const SCHEMA: &str = r#"
    create schema j;
    create type j.status as enum ('draft', 'live');
    create type j.money as (amount numeric, currency text);
    create domain j.sku as text;
    create table j.author (
        id int primary key,
        name text not null,
        bio text,
        joined timestamptz not null,
        born date
    );
    create table j.book (
        id bigint primary key,
        author_id int not null references j.author,
        title text not null,
        status j.status not null,
        price j.money,
        sku j.sku,
        rating float8,
        tags text[] not null default '{}',
        published_at timestamptz,
        meta jsonb
    );
    insert into j.author values
        (1, 'Ada', null, '2024-01-02 03:04:05.5+00', '1990-12-31'),
        (2, 'Bo', 'writes', '2024-06-01 00:00:00+00', null);
    insert into j.book values
        (10, 1, 'First', 'live', (12.50, 'USD'), 'SKU-1', 4.5, '{a,b}', '2024-02-03 04:05:06+00', '{"k": [1, 2]}'),
        (11, 1, 'Second', 'draft', null, null, null, '{}', null, null);

    create function j.author_card(p_id int) returns jsonb language sql stable as $$
        select jsonb_build_object('id', a.id, 'name', a.name, 'asked', p_id)
        from j.author a where a.id = p_id
    $$;

    create function j.author_summary(p_id int) returns jsonb language plpgsql stable as $$
    declare
        v_name text;
        v_books bigint;
        v_result jsonb;
    begin
        select a.name into strict v_name from j.author a where a.id = p_id;
        select count(*) into v_books from j.book b where b.author_id = p_id;
        v_result := jsonb_build_object('name', v_name, 'books', v_books);
        if v_books > 0 then
            return v_result || jsonb_build_object('prolific', v_books > 1);
        end if;
        return v_result;
    end $$;

    -- Values that are not written the way their columns suggest: a float
    -- that is not a number, a stored `null` in a NOT NULL column.
    alter table j.book add column extra jsonb not null default '{}';
    insert into j.author values (3, 'Cy', null, '2024-06-01 00:00:00+00', null);
    insert into j.book values
        (12, 3, 'Third', 'live', null, null, 'NaN', '{}', '2024-03-01 00:00:00+00', null, 'null');

    create function j.author_cards() returns setof jsonb language sql stable as $$
        select jsonb_build_object('id', a.id, 'name', a.name) from j.author a order by a.id
    $$;

    create function j.author_tags(p_id int) returns jsonb language plpgsql stable as $$
    declare
        v jsonb := '[]';
        r record;
    begin
        for r in select b.title from j.book b where b.author_id = p_id order by b.id loop
            v := v || jsonb_build_object('title', r.title, 'of', p_id + 0);
        end loop;
        return v;
    end $$;

    create view j.author_labels as
    select a.id,
           jsonb_build_object('label', a.name || '#' || a.id, 'next', abs(a.id) + 1) as info
    from j.author a;

    create view j.author_books as
    select a.id,
           coalesce(jsonb_agg(jsonb_build_object('title', b.title) order by b.id)
                      filter (where b.id is not null), '[]') as books
    from j.author a left join j.book b on b.author_id = a.id
    group by a.id;
"#;

const QUERIES: &str = indoc! {"
    -- name: author_with_books :one
    select a.id,
           jsonb_build_object('name', a.name, 'bio', a.bio, 'joined', a.joined, 'born', a.born) as profile,
           coalesce((
             select jsonb_agg(jsonb_build_object(
                      'id', b.id, 'title', b.title, 'status', b.status, 'price', b.price,
                      'sku', b.sku, 'rating', b.rating, 'tags', b.tags,
                      'published_at', b.published_at, 'meta', b.meta,
                      'double_length', length(b.title) * 2,
                      'shout', upper(b.title) || '!')
                    order by b.id)
             from j.book b where b.author_id = a.id), '[]') as books
    from j.author a
    where a.id = :id;

    -- name: book_titles :one
    select coalesce(jsonb_agg(b.title order by b.id), '[]'::jsonb)
    from j.book b where b.author_id = :author_id;

    -- name: stripped_books :many
    select jsonb_strip_nulls(jsonb_build_object('id', b.id, 'sku', b.sku, 'published_at', b.published_at)) as book
    from j.book b order by b.id;

    -- name: author_card :one
    select j.author_card(:id) as card;

    -- name: author_summary :one
    select j.author_summary(:id) as summary;

    -- name: books_from_view :one
    select v.books from j.author_books v where v.id = :id;

    -- name: author_rows :many
    select to_jsonb(a) as author from j.author a order by a.id;

    -- name: ids_by_title :one
    select jsonb_object_agg(b.title, b.id) as ids from j.book b;

    -- name: maybe_book :one
    select a.id,
           (select jsonb_build_object('title', b.title) from j.book b
             where b.author_id = a.id and b.id = :book_id) as book
    from j.author a where a.id = :id;

    -- name: author_pair :one
    select jsonb_build_array(a.id, a.name) as pair from j.author a where a.id = :id;

    -- name: stored_meta :one
    select b.meta from j.book b where b.id = :id;

    -- name: book_stats :one
    select jsonb_build_object(
             'ratings', jsonb_agg(b.rating order by b.id),
             'published', jsonb_agg(b.published_at order by b.id) filter (where b.published_at is not null),
             'skus', array_agg(b.sku order by b.id),
             'best', max(b.rating)) as stats
    from j.book b;

    -- name: price_totals :one
    select jsonb_build_object(
             'total', sum((b.price).amount),
             'amounts', jsonb_agg((b.price).amount order by b.id)) as totals
    from j.book b;

    -- name: ratings :one
    select coalesce(jsonb_agg(b.rating order by b.id), '[]') from j.book b;

    -- name: book_extras :many
    select jsonb_strip_nulls(jsonb_build_object('id', b.id, 'extra', b.extra)) as book,
           jsonb_build_object('extra', b.extra) ->> 'extra' as extra_text
    from j.book b order by b.id;

    -- name: author_cards :many
    select j.author_cards() as card;

    -- name: author_tags :one
    select j.author_tags(:id) as tags;

    -- name: author_label :one
    select v.info from j.author_labels v where v.id = :id;

    -- name: twice :one
    select jsonb_build_object('id', a.id, 'id', a.name) as oops from j.author a where a.id = :id;
"};

#[test]
fn json_built_by_queries_is_decoded_into_generated_types() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(client, SCHEMA).expect("schema");
        let (_queries_dir, queries) = queries_config(QUERIES);
        let (project, diagnostics) =
            crate::integration::compile_helpers::create_test_cargo_project_reporting(conn_string, |b| {
                b.queries_config(queries)
            });
        assert_eq!(diagnostics.json_problems(), 1, "the key written twice is reported");

        let generated = project.path().join("src/generated/queries");
        let source = |query: &str| read_pretty(generated.join(format!("{query}.rs")));

        // The object under each key, typed from the column it is built from.
        let books = source("author_with_books");
        for expected in [
            "pub struct AuthorWithBooksProfile {",
            "pub name: String,",
            "pub bio: Option<String>,",
            "pub joined: time::OffsetDateTime,",
            "pub born: Option<time::Date>,",
            "pub struct AuthorWithBooksBooks {",
            "pub id: i64,",
            "pub status: super::j::Status,",
            "pub price: Option<super::j::Money>,",
            "pub sku: Option<super::j::Sku>,",
            "pub rating: Option<f64>,",
            "pub tags: Vec<String>,",
            "pub published_at: Option<time::OffsetDateTime>,",
            "pub meta: serde_json::Value,",
            // Asked of Postgres: an operator's result.
            "pub double_length: i32,",
            "pub shout: String,",
            "pub profile: AuthorWithBooksProfile,",
            "pub books: Vec<AuthorWithBooksBooks>,",
        ] {
            assert!(books.contains(expected), "missing `{expected}` in:\n{books}");
        }

        // A single column is returned bare.
        assert!(source("book_titles").contains("Result<Vec<String>, BookTitlesError>"));
        // strip_nulls: a null field is a missing one.
        let stripped = source("stripped_books");
        assert!(stripped.contains("pub sku: Option<super::j::Sku>,"), "{stripped}");
        // Function results, from a SQL body and a PL/pgSQL one.
        let card = source("author_card");
        assert!(card.contains("pub asked: Option<i32>,"), "{card}");
        let summary = source("author_summary");
        assert!(summary.contains("pub name: String,"), "{summary}");
        assert!(summary.contains("pub books: i64,"), "{summary}");
        assert!(summary.contains("pub prolific: Option<bool>,"), "{summary}");
        // Floats and dates inside arrays are read by a codec; a FILTER
        // that proves the value there takes the `Option` off the element;
        // an array aggregated from a nullable column has null elements.
        let stats = source("book_stats");
        for expected in [
            "pub ratings: Option<Vec<Option<f64>>>,",
            "pub published: Option<Vec<time::OffsetDateTime>>,",
            "pub skus: Option<Vec<Option<super::j::Sku>>>,",
            "pub best: Option<f64>,",
        ] {
            assert!(stats.contains(expected), "missing `{expected}` in:\n{stats}");
        }
        assert!(source("ratings").contains("Result<Vec<Option<f64>>, RatingsError>"));
        let totals = source("price_totals");
        for expected in [
            "pub total: Option<rust_decimal::Decimal>,",
            "pub amounts: Option<Vec<Option<rust_decimal::Decimal>>>,",
        ] {
            assert!(totals.contains(expected), "missing `{expected}` in:\n{totals}");
        }
        // A stored value may be the JSON `null`: dropped by strip_nulls,
        // NULL as text.
        let extras = source("book_extras");
        assert!(extras.contains("pub extra_text: Option<String>,"), "{extras}");
        // A set-returning function, a variable grown in a loop, and a
        // view's scalars whose type Postgres was asked for.
        assert!(source("author_cards").contains("pub name: String,"));
        let tags = source("author_tags");
        assert!(tags.contains("Result<Vec<AuthorTagsTags>, AuthorTagsError>"), "{tags}");
        assert!(tags.contains("pub of: Option<i32>,"), "{tags}");
        let label = source("author_label");
        assert!(label.contains("pub label: String,"), "{label}");
        assert!(label.contains("pub next: i32,"), "{label}");
        // A view's column, a row, a map, a tuple.
        assert!(source("books_from_view").contains("Result<Vec<BooksFromViewBooks>"));
        assert!(source("author_rows").contains("pub joined: time::OffsetDateTime,"));
        assert!(source("ids_by_title").contains("std::collections::HashMap<String, i64>"));
        assert!(source("author_pair").contains("Result<(i32, String), AuthorPairError>"));
        // What the query does not build, or builds wrongly, stays a value.
        assert!(source("stored_meta").contains("Result<Option<serde_json::Value>, StoredMetaError>"));
        assert!(source("twice").contains("Result<serde_json::Value, TwiceError>"));

        run_binary(
            &project,
            conn_string,
            "json_shapes",
            "",
            r#"
    let row = queries::AuthorWithBooks { id: 1 }.exec(&client).await.expect("author 1");
    assert_eq!(row.profile.name, "Ada");
    assert_eq!(row.profile.bio, None);
    assert_eq!(row.profile.joined.unix_timestamp(), 1704164645);
    assert_eq!(row.profile.joined.millisecond(), 500);
    assert_eq!(row.profile.born.map(|d| d.to_string()), Some("1990-12-31".to_string()));
    assert_eq!(row.books.len(), 2);
    let first = &row.books[0];
    assert_eq!((first.id, first.title.as_str()), (10, "First"));
    assert_eq!(first.status, j::Status::Live);
    let price = first.price.as_ref().expect("price");
    // Equal as a number; JSON does not carry the scale Postgres stored.
    assert_eq!(price.amount, Some("12.50".parse().unwrap()));
    assert_eq!(price.currency.as_deref(), Some("USD"));
    assert_eq!(first.sku.as_ref().map(|s| s.as_inner().as_str()), Some("SKU-1"));
    assert_eq!(first.rating, Some(4.5));
    assert_eq!(first.tags, ["a", "b"]);
    assert_eq!(first.published_at.map(|t| t.unix_timestamp()), Some(1706933106));
    assert_eq!(first.meta["k"][1], 2);
    assert_eq!(first.double_length, 10);
    assert_eq!(first.shout, "FIRST!");
    let second = &row.books[1];
    assert_eq!(second.status, j::Status::Draft);
    assert!(second.price.is_none() && second.sku.is_none() && second.published_at.is_none());
    assert!(second.meta.is_null());
    assert!(second.tags.is_empty());

    // No books: the fallback literal.
    let row = queries::AuthorWithBooks { id: 2 }.exec(&client).await.expect("author 2");
    assert_eq!(row.profile.bio.as_deref(), Some("writes"));
    assert!(row.profile.born.is_none());
    assert!(row.books.is_empty());

    assert_eq!(queries::BookTitles { author_id: 1 }.exec(&client).await.expect("titles"), ["First", "Second"]);
    assert!(queries::BookTitles { author_id: 2 }.exec(&client).await.expect("titles").is_empty());

    let stripped = queries::StrippedBooks.exec(&client).await.expect("stripped");
    assert_eq!(stripped[0].sku.as_ref().map(|s| s.as_inner().as_str()), Some("SKU-1"));
    assert!(stripped[0].published_at.is_some());
    assert!(stripped[1].sku.is_none() && stripped[1].published_at.is_none());
    assert_eq!(stripped[1].id, 11);

    let card = queries::AuthorCard { id: 1 }.exec(&client).await.expect("card").expect("found");
    assert_eq!((card.id, card.name.as_str(), card.asked), (1, "Ada", Some(1)));
    assert!(queries::AuthorCard { id: 9 }.exec(&client).await.expect("card").is_none());

    // The body proves the result NOT NULL, so there is no `Option`.
    let summary = queries::AuthorSummary { id: 1 }.exec(&client).await.expect("summary");
    assert_eq!((summary.name.as_str(), summary.books, summary.prolific), ("Ada", 2, Some(true)));
    let summary = queries::AuthorSummary { id: 2 }.exec(&client).await.expect("summary");
    assert_eq!((summary.books, summary.prolific), (0, None));

    let books = queries::BooksFromView { id: 1 }.exec(&client).await.expect("view");
    // The title comes from the nullable side of the view's outer join, in
    // rows the aggregate's FILTER leaves out.
    assert_eq!(books.iter().map(|b| b.title.as_str()).collect::<Vec<_>>(), ["First", "Second"]);
    assert!(queries::BooksFromView { id: 2 }.exec(&client).await.expect("view").is_empty());

    let authors = queries::AuthorRows.exec(&client).await.expect("rows");
    assert_eq!(authors.len(), 3);
    assert_eq!((authors[1].id, authors[1].name.as_str(), authors[1].bio.as_deref()), (2, "Bo", Some("writes")));
    assert!(authors[1].born.is_none());

    let ids = queries::IdsByTitle.exec(&client).await.expect("map").expect("some");
    assert_eq!(ids.get("Second"), Some(&11));

    let found = queries::MaybeBook { id: 1, book_id: 10 }.exec(&client).await.expect("maybe");
    assert_eq!(found.book.map(|b| b.title), Some("First".to_string()));
    let missing = queries::MaybeBook { id: 1, book_id: 99 }.exec(&client).await.expect("maybe");
    assert!(missing.book.is_none());

    assert_eq!(queries::AuthorPair { id: 2 }.exec(&client).await.expect("pair"), (2, "Bo".to_string()));

    // A numeric is read from a number and written as one, where `Decimal`
    // alone would write a string.
    let totals = queries::PriceTotals.exec(&client).await.expect("totals");
    let twelve_fifty: rust_decimal::Decimal = "12.5".parse().unwrap();
    assert_eq!(totals.total, Some(twelve_fifty));
    let json = serde_json::to_value(&totals).expect("serialize totals");
    assert_eq!(json["total"], serde_json::json!(12.5));
    assert!(json["amounts"][0].is_number(), "{json}");
    assert!(json["amounts"][1].is_null(), "{json}");
    let again: queries::PriceTotalsTotals = serde_json::from_value(json).expect("read back");
    assert_eq!(again.total, Some(twelve_fifty));

    let stats = queries::BookStats.exec(&client).await.expect("stats");
    let ratings = stats.ratings.clone().expect("ratings");
    assert_eq!(ratings[..2], [Some(4.5), None]);
    assert!(ratings[2].expect("a rating").is_nan());
    assert!(stats.best.expect("best").is_nan());
    let published = stats.published.clone().expect("published");
    assert_eq!(published.iter().map(|t| t.unix_timestamp()).collect::<Vec<_>>(), [1706933106, 1709251200]);
    let skus = stats.skus.clone().expect("skus");
    assert_eq!(skus.len(), 3);
    assert_eq!(skus[0].as_ref().map(|s| s.as_inner().as_str()), Some("SKU-1"));
    assert!(skus[1].is_none() && skus[2].is_none());
    // What was read is written back the same.
    let json = serde_json::to_value(&stats).expect("serialize");
    assert_eq!(json["ratings"], serde_json::json!([4.5, null, "NaN"]));
    assert_eq!(json["best"], "NaN");
    assert_eq!(json["published"][0], "2024-02-03T04:05:06Z");

    let ratings = queries::Ratings.exec(&client).await.expect("ratings");
    assert_eq!(ratings.len(), 3);
    assert!(ratings[2].expect("a rating").is_nan());

    let extras = queries::BookExtras.exec(&client).await.expect("extras");
    assert_eq!(extras.len(), 3);
    assert_eq!(extras[0].extra_text.as_deref(), Some("{}"));
    assert!(extras[0].book.extra.is_object());
    // The stored `null`: no key, and NULL as text.
    assert_eq!(extras[2].book.id, 12);
    assert!(extras[2].book.extra.is_null());
    assert!(extras[2].extra_text.is_none());

    let cards = queries::AuthorCards.exec(&client).await.expect("cards");
    // A value of the set may be NULL, as far as the analysis knows.
    assert_eq!(
        cards.iter().map(|c| c.as_ref().map(|c| c.name.as_str())).collect::<Vec<_>>(),
        [Some("Ada"), Some("Bo"), Some("Cy")]
    );

    let tags = queries::AuthorTags { id: 1 }.exec(&client).await.expect("tags");
    assert_eq!(tags.len(), 2);
    assert_eq!(tags[1].of, Some(1));
    assert!(queries::AuthorTags { id: 2 }.exec(&client).await.expect("tags").is_empty());

    let label = queries::AuthorLabel { id: 3 }.exec(&client).await.expect("label");
    assert_eq!((label.label.as_str(), label.next), ("Cy#3", 4));

    // The generated types serialize back to what Postgres wrote.
    let row = queries::AuthorWithBooks { id: 1 }.exec(&client).await.expect("author 1");
    let json = serde_json::to_value(&row.books[0]).expect("serialize");
    assert_eq!(json["status"], "live");
    assert_eq!(json["published_at"], "2024-02-03T04:05:06Z");
"#,
        );
    });
}
