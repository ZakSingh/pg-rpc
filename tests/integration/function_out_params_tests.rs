//! What a function's OUT parameters / RETURNS TABLE columns give a query that
//! calls it.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::queries_config;
use indoc::indoc;
use tempfile::TempDir;

/// Generate `queries` against `schema`; returns the output directory and the
/// prettified queries module.
fn generate_queries(conn_string: &str, schema: &str, queries: &str) -> (TempDir, String) {
    let (_queries_dir, config) = queries_config(queries);
    let out = TempDir::new().expect("Should create temp directory");
    pgrpc::PgrpcBuilder::new()
        .connection_string(conn_string)
        .schema(schema)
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

/// Tests functions with OUT parameters and proper query syntax
#[test]
fn test_function_out_params_query_syntax() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test schema with functions having OUT parameters
        execute_sql(
            client,
            r#"
            CREATE SCHEMA func_out_test;
            SET search_path TO func_out_test;
            
            -- Function with single OUT parameter
            CREATE OR REPLACE FUNCTION get_current_time(OUT current_ts TIMESTAMP)
            LANGUAGE plpgsql
            AS $$
            BEGIN
                current_ts := NOW();
            END;
            $$;
            
            -- Function with multiple OUT parameters (should use SELECT * FROM)
            CREATE OR REPLACE FUNCTION get_server_info(
                OUT server_version TEXT,
                OUT server_time TIMESTAMP,
                OUT database_name TEXT
            )
            LANGUAGE plpgsql
            AS $$
            BEGIN
                server_version := version();
                server_time := NOW();
                database_name := current_database();
            END;
            $$;
            
            COMMENT ON FUNCTION get_server_info IS 
            'Get server information @pgrpc_not_null(server_version) @pgrpc_not_null(database_name)';
            
            -- Function with RETURNS TABLE (should use Row suffix)
            CREATE OR REPLACE FUNCTION list_numbers(p_limit INTEGER)
            RETURNS TABLE (
                num INTEGER,
                squared INTEGER
            )
            LANGUAGE plpgsql
            AS $$
            BEGIN
                FOR num IN 1..p_limit LOOP
                    squared := num * num;
                    RETURN NEXT;
                END LOOP;
            END;
            $$;
            
            COMMENT ON FUNCTION list_numbers IS '@pgrpc_not_null(num) @pgrpc_not_null(squared)';
        "#,
        )
        .expect("Should create test schema");

        let (_out, content) = generate_queries(
            conn_string,
            "func_out_test",
            indoc! {"
                -- name: get_current_time :one
                select func_out_test.get_current_time();

                -- name: get_server_info :one
                select server_version, server_time, database_name
                from func_out_test.get_server_info();

                -- name: list_numbers :many
                select num, squared from func_out_test.list_numbers(:limit);
            "},
        );

        // Test single OUT parameter function
        assert!(
            content.contains("pub async fn get_current_time"),
            "Should generate function for single OUT parameter"
        );
        assert!(
            content.contains("-> Result<Option<time::PrimitiveDateTime>,"),
            "Single OUT parameter should be nullable by default"
        );

        // Test multiple OUT parameters function
        assert!(
            content.contains("pub async fn get_server_info"),
            "Should generate function for multiple OUT parameters"
        );
        // (Wrappers named this `...Out`; a query's result struct is `...Row`.)
        assert!(
            content.contains("pub struct GetServerInfoRow"),
            "Should generate a Row struct for a function with OUT params:\n{content}"
        );

        // Check field types in the OUT struct
        assert!(
            content.contains("pub server_version: String") &&
            !content.contains("pub server_version: Option<String>"),
            "server_version should not be wrapped in Option due to @pgrpc_not_null"
        );
        assert!(
            content.contains("pub server_time: Option<time::PrimitiveDateTime>"),
            "server_time should be wrapped in Option (nullable by default)"
        );
        assert!(
            content.contains("pub database_name: String") &&
            !content.contains("pub database_name: Option<String>"),
            "database_name should not be wrapped in Option due to @pgrpc_not_null"
        );

        // Test RETURNS TABLE function
        assert!(
            content.contains("pub async fn list_numbers"),
            "Should generate function for RETURNS TABLE"
        );
        assert!(
            content.contains("pub struct ListNumbersRow"),
            "Should generate struct with Row suffix for RETURNS TABLE"
        );
        let list_numbers = struct_def(&content, "ListNumbersRow");
        assert!(
            list_numbers.contains("pub num: i32") && list_numbers.contains("pub squared: i32"),
            "TABLE columns should not be wrapped in Option due to @pgrpc_not_null:\n{list_numbers}"
        );

        assert!(
            content.contains("-> Result<Vec<ListNumbersRow>,"),
            "RETURNS TABLE should return Vec of Row structs"
        );
        assert!(
            content.contains("-> Result<GetServerInfoRow,"),
            "Function with multiple OUT params should return its Row struct"
        );

        println!("✅ Function OUT parameters and query syntax correctly implemented!");
    });
}

/// Test mixed scenarios with procedures and functions
#[test]
fn test_mixed_out_param_scenarios() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE SCHEMA mixed_test;
            SET search_path TO mixed_test;
            
            -- Procedure with INOUT parameters
            CREATE OR REPLACE PROCEDURE process_data(
                INOUT data1 TEXT DEFAULT NULL,
                INOUT data2 INTEGER DEFAULT NULL
            )
            LANGUAGE plpgsql
            AS $$
            BEGIN
                data1 := UPPER(COALESCE(data1, 'default'));
                data2 := COALESCE(data2, 0) + 100;
            END;
            $$;
            
            -- Function with OUT parameters (not RETURNS TABLE)
            CREATE OR REPLACE FUNCTION calculate_stats(
                IN numbers INTEGER[],
                OUT total INTEGER,
                OUT average NUMERIC,
                OUT count INTEGER
            )
            LANGUAGE plpgsql
            AS $$
            BEGIN
                total := (SELECT SUM(n) FROM UNNEST(numbers) n);
                count := array_length(numbers, 1);
                average := total::NUMERIC / count;
            END;
            $$;
            
            COMMENT ON FUNCTION calculate_stats IS '@pgrpc_not_null(total) @pgrpc_not_null(count)';
        "#,
        )
        .expect("Should create test schema");

        let (_out, content) = generate_queries(
            conn_string,
            "mixed_test",
            indoc! {"
                -- name: process_data :one
                -- @pgrpc_nullable(data1, data2)
                call mixed_test.process_data(:data1, :data2);

                -- name: calculate_stats :one
                select total, average, count from mixed_test.calculate_stats(:numbers);
            "},
        );

        // Test procedure with INOUT params
        assert!(
            content.contains("pub struct ProcessDataRow"),
            "Procedure with INOUT params should get a Row struct:\n{content}"
        );

        // Test function with OUT params
        assert!(
            content.contains("pub struct CalculateStatsRow"),
            "Function with OUT params should get a Row struct:\n{content}"
        );
        assert!(
            content.contains("pub total: i32"),
            "total should not be nullable due to annotation:\n{content}"
        );
        assert!(
            content.contains("pub average: Option<rust_decimal::Decimal>"),
            "average should be nullable by default"
        );
        assert!(
            content.contains("pub count: i32"),
            "count should not be nullable due to annotation"
        );

        println!("✅ Mixed OUT parameter scenarios correctly handled!");
    });
}

/// Test that o_ prefix is stripped from OUT parameter field names
#[test]
fn test_out_param_prefix_stripping() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            r#"
            CREATE SCHEMA prefix_test;
            SET search_path TO prefix_test;

            -- Function with o_ prefixed OUT parameters
            CREATE OR REPLACE FUNCTION get_user_data(
                IN p_user_id INTEGER,
                OUT o_name TEXT,
                OUT o_email TEXT,
                OUT o_created_at TIMESTAMP
            )
            LANGUAGE plpgsql
            AS $$
            BEGIN
                o_name := 'Test User';
                o_email := 'test@example.com';
                o_created_at := NOW();
            END;
            $$;

            COMMENT ON FUNCTION get_user_data IS '@pgrpc_not_null(o_name) @pgrpc_not_null(o_email)';
        "#,
        )
        .expect("Should create test schema");

        // The alias is where the `o_` prefix comes off; the annotation names
        // the OUT parameters and must follow them through the alias.
        let (_out, content) = generate_queries(
            conn_string,
            "prefix_test",
            indoc! {"
                -- name: get_user_data :one
                select o_name as name, o_email as email, o_created_at as created_at
                from prefix_test.get_user_data(:user_id);
            "},
        );

        // Verify the struct is generated
        assert!(
            content.contains("pub struct GetUserDataRow"),
            "Should generate Row struct:\n{content}"
        );

        // Verify o_ prefixes are stripped from field names
        assert!(
            content.contains("pub name: String"),
            "o_name should become 'name' field (o_ prefix stripped)"
        );
        assert!(
            content.contains("pub email: String"),
            "o_email should become 'email' field (o_ prefix stripped)"
        );
        assert!(
            content.contains("pub created_at: Option<time::PrimitiveDateTime>"),
            "o_created_at should become 'created_at' field (o_ prefix stripped)"
        );

        // Verify o_ prefixed names are NOT present
        assert!(
            !content.contains("pub o_name"),
            "Should NOT have o_name field (prefix should be stripped)"
        );
        assert!(
            !content.contains("pub o_email"),
            "Should NOT have o_email field (prefix should be stripped)"
        );
        assert!(
            !content.contains("pub o_created_at"),
            "Should NOT have o_created_at field (prefix should be stripped)"
        );

        // A query's row struct is written by the database and read by the
        // application: it serializes, and is never deserialized.
        assert!(
            content.contains("#[derive(Debug, Clone, serde::Serialize)]\npub struct GetUserDataRow"),
            "Row struct should have serde derives:\n{content}"
        );

        println!("✅ OUT parameter o_ prefix stripping works correctly!");
    });
}