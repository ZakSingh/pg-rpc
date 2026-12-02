//! What a PL/pgSQL function's body proves about its result reaches the
//! queries that call it, with no `@pgrpc_not_null` on the function.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::queries_config;
use indoc::indoc;
use tempfile::TempDir;

fn generate_queries(conn_string: &str, queries: &str) -> (TempDir, String) {
    let (_queries_dir, config) = queries_config(queries);
    let out = TempDir::new().expect("Should create temp directory");
    pgrpc::PgrpcBuilder::new()
        .connection_string(conn_string)
        .queries_config(config)
        .output_path(out.path())
        .build()
        .expect("Should generate code");
    let content = read_pretty(out.path().join("queries.rs"));
    (out, content)
}

/// The text of `pub struct <name> { ... }` in `content`.
fn struct_def<'a>(content: &'a str, name: &str) -> &'a str {
    let start = content
        .find(&format!("pub struct {name} {{"))
        .unwrap_or_else(|| panic!("no struct {name} in:\n{content}"));
    let end = content[start..].find("\n}").expect("struct end") + start;
    &content[start..end]
}

#[test]
fn plpgsql_results_are_inferred_from_the_body() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema flow;

            create table flow.account (
                account_id serial primary key,
                email      text not null unique,
                nickname   text
            );

            -- INSERT ... RETURNING always has its row.
            create function flow.create_account(p_email text) returns int
            language plpgsql as $$
            declare
                v_id int;
            begin
                insert into flow.account (email) values (p_email)
                returning account_id into v_id;
                return v_id;
            end;
            $$;

            -- No row leaves NULL in the variable.
            create function flow.find_account(p_email text) returns int
            language plpgsql as $$
            declare
                v_id int;
            begin
                select account_id into v_id from flow.account where email = p_email;
                return v_id;
            end;
            $$;

            -- The check for a missing row raises: what is returned was found.
            -- The nickname may still be NULL in the row found.
            create function flow.get_account(p_id int, out o_email text, out o_nickname text, out o_others int)
            language plpgsql as $$
            declare
                v_account flow.account%rowtype;
            begin
                select * into v_account from flow.account where account_id = p_id;
                if not found then
                    raise exception 'no account %', p_id using errcode = 'P0002';
                end if;
                o_email := v_account.email;
                o_nickname := v_account.nickname;
                select count(*) into o_others from flow.account where account_id <> p_id;
            end;
            $$;

            -- A callee's result: proven for one, unknown for the other.
            create function flow.find_or_create(p_email text) returns int
            language plpgsql as $$
            declare
                v_id int := flow.find_account(p_email);
            begin
                if v_id is null then
                    v_id := flow.create_account(p_email);
                end if;
                return v_id;
            end;
            $$;

            create function flow.list_accounts() returns table (o_id int, o_nickname text, o_named boolean)
            language plpgsql as $$
            begin
                return query
                select a.account_id, a.nickname, a.nickname is not null from flow.account a;
            end;
            $$;
            "#,
        )
        .expect("Should create the schema");

        let (_out, content) = generate_queries(
            conn_string,
            indoc! {"
                -- name: create_account
                select flow.create_account(:email);

                -- name: find_account
                select flow.find_account(:email);

                -- name: find_or_create
                select flow.find_or_create(:email);

                -- name: get_account
                select o_email, o_nickname, o_others from flow.get_account(:id);

                -- name: list_accounts
                select o_id, o_nickname, o_named from flow.list_accounts();
            "},
        );

        assert!(
            content.contains("-> Result<i32, CreateAccountError>"),
            "INSERT ... RETURNING INTO proves the id:\n{content}"
        );
        assert!(
            content.contains("-> Result<Option<i32>, FindAccountError>"),
            "SELECT INTO may find no row:\n{content}"
        );
        assert!(
            content.contains("-> Result<i32, FindOrCreateError>"),
            "NULL from the first callee is replaced by the second's proven result:\n{content}"
        );

        let def = struct_def(&content, "GetAccountRow");
        assert!(def.contains("pub o_email: String"), "found row, NOT NULL column:\n{def}");
        assert!(def.contains("pub o_nickname: Option<String>"), "nullable column:\n{def}");
        assert!(def.contains("pub o_others: i64") || def.contains("pub o_others: i32"), "count(*):\n{def}");

        let def = struct_def(&content, "ListAccountsRow");
        assert!(def.contains("pub o_id: i32"), "primary key:\n{def}");
        assert!(def.contains("pub o_nickname: Option<String>"), "nullable column:\n{def}");
        assert!(def.contains("pub o_named: bool"), "IS NOT NULL is never NULL:\n{def}");
    });
}

/// An annotation the body already proves is reported, like any other
/// redundant `@pgrpc_not_null`.
#[test]
fn an_annotation_the_body_proves_is_redundant() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            create schema flow;
            create function flow.answer() returns int language plpgsql as $$
            begin
                return 42;
            end;
            $$;

            create function flow.echo(p int) returns int language plpgsql as $$
            begin
                return p;
            end;
            $$;
            "#,
        )
        .expect("Should create the schema");

        let (_queries_dir, config) = queries_config(indoc! {"
            -- name: answer
            select flow.answer();

            -- name: echo
            select flow.echo(:p);
        "});
        let out = TempDir::new().expect("Should create temp directory");
        let generate = || {
            pgrpc::PgrpcBuilder::new()
                .connection_string(conn_string)
                .queries_config(config.clone())
                .output_path(out.path())
                .build()
                .expect("Should generate code")
        };
        let before = generate().redundant_annotations();
        execute_sql(
            client,
            "comment on function flow.answer() is '@pgrpc_not_null';
             comment on function flow.echo(int) is '@pgrpc_not_null';",
        )
        .expect("Should annotate the functions");
        assert_eq!(
            generate().redundant_annotations(),
            before + 1,
            "only the annotation on `answer` is redundant"
        );
        let content = read_pretty(out.path().join("queries.rs"));
        assert!(content.contains("-> Result<i32, AnswerError>"), "{content}");
        assert!(content.contains("-> Result<i32, EchoError>"), "the annotation still counts:\n{content}");
    });
}
