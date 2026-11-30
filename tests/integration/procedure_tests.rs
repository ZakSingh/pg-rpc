//! Procedures are called through `call ...` queries.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::{generate_project, queries_config, run_binary};
use indoc::indoc;
use tempfile::TempDir;

/// Generate `queries` against `schema` and return the prettified queries module.
fn generate_queries(conn_string: &str, schema: &str, queries: &str) -> String {
    let (_queries_dir, config) = queries_config(queries);
    let out = TempDir::new().expect("Should create temp directory");
    pgrpc::PgrpcBuilder::new()
        .connection_string(conn_string)
        .schema(schema)
        .queries_config(config)
        .output_path(out.path())
        .build()
        .expect("Should generate code");
    read_pretty(out.path().join("queries.rs"))
}

#[test]
fn test_procedure_with_no_parameters() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.simple_procedure()
            LANGUAGE plpgsql AS $$
            BEGIN
                -- Just a simple procedure that does nothing
                RAISE NOTICE 'Simple procedure called';
            END;
            $$;
        "#,
        )
        .expect("Should create simple procedure");

        let content = generate_queries(
            conn_string,
            "public",
            indoc! {"
                -- name: simple_procedure :exec
                call public.simple_procedure();
            "},
        );
        println!("{content}");

        assert!(
            content.contains("call public.simple_procedure()"),
            "Should issue the CALL statement for the procedure:\n{content}"
        );
        assert!(
            content.contains("Result<(), SimpleProc"),
            "Should return unit type for void procedure:\n{content}"
        );
    });
}

#[test]
fn test_procedure_with_in_parameters() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.update_user_status(
                p_user_id INTEGER,
                p_status TEXT
            )
            LANGUAGE plpgsql AS $$
            BEGIN
                -- Simulate updating user status
                RAISE NOTICE 'Updating user % to status %', p_user_id, p_status;
            END;
            $$;
        "#,
        )
        .expect("Should create procedure with IN parameters");

        let content = generate_queries(
            conn_string,
            "public",
            indoc! {"
                -- name: update_user_status :exec
                call public.update_user_status(:user_id, :status);
            "},
        );
        println!("{content}");

        assert!(
            content.contains("pub async fn update_user_status"),
            "Should generate the update_user_status function:\n{content}"
        );
        assert!(
            content.contains("call public.update_user_status($1, $2)"),
            "Should issue the CALL statement for the procedure:\n{content}"
        );
        assert!(content.contains("user_id: i32"), "{content}");
        assert!(content.contains("status: &str"), "{content}");
    });
}

#[test]
fn test_procedure_with_single_inout_parameter() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Procedures before PG14 don't support pure OUT, hence INOUT.
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.get_next_id(
                INOUT p_next_id INTEGER DEFAULT NULL
            )
            LANGUAGE plpgsql AS $$
            BEGIN
                p_next_id := 42; -- Return a fixed value for testing
            END;
            $$;
        "#,
        )
        .expect("Should create procedure with INOUT parameter");

        let content = generate_queries(
            conn_string,
            "public",
            indoc! {"
                -- name: get_next_id :one
                call public.get_next_id();
            "},
        );
        println!("{content}");

        // The INOUT parameter is the result (nullable by default).
        assert!(
            content.contains("Result<Option<i32>, GetNextIdError>"),
            "Should return the INOUT parameter type directly (wrapped in Option as nullable):\n{content}"
        );
        assert!(
            content.contains("try_get(0)"),
            "Should extract single INOUT parameter from row:\n{content}"
        );
    });
}

#[test]
fn test_procedure_with_multiple_inout_parameters() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.get_user_info(
                IN p_user_id INTEGER,
                INOUT p_username TEXT DEFAULT NULL,
                INOUT p_email TEXT DEFAULT NULL,
                INOUT p_active BOOLEAN DEFAULT NULL
            )
            LANGUAGE plpgsql AS $$
            BEGIN
                p_username := 'testuser';
                p_email := 'test@example.com';
                p_active := true;
            END;
            $$;
        "#,
        )
        .expect("Should create procedure with multiple INOUT parameters");

        let content = generate_queries(
            conn_string,
            "public",
            indoc! {"
                -- name: get_user_info :one
                call public.get_user_info(:user_id);
            "},
        );
        println!("{content}");

        // A struct for the INOUT parameters, nullable by default. A `call`
        // cannot alias its columns, so the fields keep the parameter names.
        assert!(
            content.contains("struct GetUserInfoRow"),
            "Should generate struct for multiple INOUT parameters:\n{content}"
        );
        assert!(
            content.contains("pub p_username: Option<String>"),
            "Should have username field in struct:\n{content}"
        );
        assert!(
            content.contains("pub p_email: Option<String>"),
            "Should have email field in struct:\n{content}"
        );
        assert!(
            content.contains("pub p_active: Option<bool>"),
            "Should have active field in struct:\n{content}"
        );
        assert!(
            content.contains("Result<GetUserInfoRow, GetUserInfoError>"),
            "Should return the generated struct:\n{content}"
        );
    });
}

#[test]
fn test_procedure_with_inout_parameters() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.double_value(
                INOUT p_value INTEGER
            )
            LANGUAGE plpgsql AS $$
            BEGIN
                p_value := p_value * 2;
            END;
            $$;
        "#,
        )
        .expect("Should create procedure with INOUT parameter");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: double_value :one
            call public.double_value(:value);
        "});
        let project = generate_project(conn_string, |b| b.schema("public").queries_config(queries));
        let content = read_pretty(project.path().join("src/generated/queries.rs"));

        // The INOUT parameter is both input and output.
        assert!(
            content.contains("value: i32"),
            "Should have value as input parameter:\n{content}"
        );
        assert!(
            content.contains("Result<Option<i32>, DoubleValueError>"),
            "Should return the INOUT parameter:\n{content}"
        );

        // And the `call` hands the value back at run time.
        run_binary(
            &project,
            conn_string,
            "double_value",
            "",
            r#"
    let doubled: Option<i32> = queries::double_value(&client, 21).await.expect("double_value");
    assert_eq!(doubled, Some(42));
"#,
        );
    });
}

#[test]
fn test_procedure_error_handling() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE PROCEDURE public.validate_input(
                p_value INTEGER
            )
            LANGUAGE plpgsql AS $$
            BEGIN
                IF p_value < 0 THEN
                    RAISE EXCEPTION 'Value must be non-negative';
                END IF;

                IF p_value > 100 THEN
                    RAISE EXCEPTION 'Value too large' USING ERRCODE = '23514';
                END IF;
            END;
            $$;
        "#,
        )
        .expect("Should create procedure with error handling");

        let content = generate_queries(
            conn_string,
            "public",
            indoc! {"
                -- name: validate_input :exec
                call public.validate_input(:value);
            "},
        );
        println!("{content}");

        assert!(
            content.contains("enum ValidateInputError"),
            "Should generate error enum for procedure:\n{content}"
        );
        assert!(
            content.contains("P0001"),
            "Should detect default error code:\n{content}"
        );
        assert!(
            content.contains("23514") || content.contains("CheckViolation"),
            "Should detect specific error code:\n{content}"
        );
    });
}
