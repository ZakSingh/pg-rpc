//! `LANGUAGE sql` functions called through queries: their errors and the
//! nullability inferred from their bodies reach the query.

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

#[test]
fn test_sql_language_function_parsing() {
    with_isolated_database_and_container(|client, _container, _conn_string| {
        // Create a test schema with both SQL and PL/pgSQL functions
        execute_sql(client, "CREATE SCHEMA test_sql").expect("Should create schema");

        // Create a test table
        execute_sql(
            client,
            r#"
            CREATE TABLE test_sql.users (
                id SERIAL PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL CHECK (name != '')
            )
        "#,
        )
        .expect("Should create table");

        // Create a SQL language function
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_sql.get_user_by_email(p_email TEXT)
            RETURNS TABLE(id INTEGER, name TEXT)
            LANGUAGE SQL AS $$
                SELECT id, name 
                FROM test_sql.users 
                WHERE email = p_email;
            $$;
        "#,
        )
        .expect("Should create SQL function");

        // Create another SQL function with UPDATE
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_sql.update_user_name(p_id INTEGER, p_name TEXT)
            RETURNS BOOLEAN
            LANGUAGE SQL AS $$
                UPDATE test_sql.users 
                SET name = p_name 
                WHERE id = p_id
                RETURNING true;
            $$;
        "#,
        )
        .expect("Should create SQL UPDATE function");

        // Create a PL/pgSQL function for comparison
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_sql.insert_user(p_email TEXT, p_name TEXT)
            RETURNS INTEGER
            LANGUAGE plpgsql AS $$
            DECLARE
                new_id INTEGER;
            BEGIN
                INSERT INTO test_sql.users (email, name)
                VALUES (p_email, p_name)
                RETURNING id INTO new_id;
                
                RETURN new_id;
            END;
            $$;
        "#,
        )
        .expect("Should create PL/pgSQL function");

        // One query per function: SQL functions are analyzed like PL/pgSQL ones.
        let (_out, generated) = generate_queries(
            _conn_string,
            "test_sql",
            indoc! {"
                -- name: get_user_by_email :many
                select id, name from test_sql.get_user_by_email(:email);

                -- name: update_user_name :one
                select test_sql.update_user_name(:id, :name);

                -- name: insert_user :one
                select test_sql.insert_user(:email, :name);
            "},
        );

        assert!(
            generated.contains("pub async fn get_user_by_email"),
            "Should contain SQL SELECT function:\n{generated}"
        );
        assert!(
            generated.contains("pub async fn update_user_name"),
            "Should contain SQL UPDATE function:\n{generated}"
        );
        assert!(
            generated.contains("pub async fn insert_user"),
            "Should contain PL/pgSQL function:\n{generated}"
        );

        // The functions that write the constrained table carry its constraints
        // in their error enums, the SQL one as much as the PL/pgSQL one.
        for variant in ["UpdateUserNameError::UsersConstraint", "InsertUserError::UsersConstraint"] {
            assert!(generated.contains(variant), "missing {variant} in:\n{generated}");
        }
    });
}

#[test]
fn test_sql_function_with_triggers() {
    with_isolated_database_and_container(|client, _container, _conn_string| {
        // Create schema and table
        execute_sql(client, "CREATE SCHEMA test_triggers").expect("Should create schema");
        execute_sql(
            client,
            r#"
            CREATE TABLE test_triggers.audit_log (
                id SERIAL PRIMARY KEY,
                table_name TEXT NOT NULL,
                action TEXT NOT NULL,
                user_id INTEGER,
                created_at TIMESTAMPTZ DEFAULT NOW()
            )
        "#,
        )
        .expect("Should create audit table");

        execute_sql(
            client,
            r#"
            CREATE TABLE test_triggers.users (
                id SERIAL PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL
            )
        "#,
        )
        .expect("Should create users table");

        // Create a trigger function
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_triggers.audit_changes()
            RETURNS TRIGGER
            LANGUAGE plpgsql AS $$
            BEGIN
                IF TG_OP = 'DELETE' THEN
                    RAISE EXCEPTION 'Deletion not allowed';
                END IF;
                
                INSERT INTO test_triggers.audit_log (table_name, action, user_id)
                VALUES (TG_TABLE_NAME, TG_OP, NEW.id);
                
                RETURN NEW;
            END;
            $$;
        "#,
        )
        .expect("Should create trigger function");

        // Create trigger
        execute_sql(
            client,
            r#"
            CREATE TRIGGER users_audit
            BEFORE INSERT OR UPDATE OR DELETE ON test_triggers.users
            FOR EACH ROW
            EXECUTE FUNCTION test_triggers.audit_changes();
        "#,
        )
        .expect("Should create trigger");

        // Create a SQL function that modifies the table with trigger
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_triggers.delete_user(p_id INTEGER)
            RETURNS BOOLEAN
            LANGUAGE SQL AS $$
                DELETE FROM test_triggers.users WHERE id = p_id RETURNING true;
            $$;
        "#,
        )
        .expect("Should create SQL delete function");

        let (_out, generated) = generate_queries(
            _conn_string,
            "test_triggers",
            indoc! {"
                -- name: delete_user :one
                select test_triggers.delete_user(:id);
            "},
        );
        println!("{generated}");

        assert!(
            generated.contains("pub async fn delete_user"),
            "Should contain SQL delete function:\n{generated}"
        );

        // The trigger's RAISE is among the errors of the query that calls the
        // SQL function that deletes from the table.
        assert!(
            generated.contains("pub enum DeleteUserError"),
            "SQL function with triggers should have error handling:\n{generated}"
        );
        assert!(
            generated.contains("DeleteUserError::RaiseException"),
            "the trigger's RAISE should be a variant:\n{generated}"
        );
    });
}

#[test]
fn test_sql_function_constraint_exceptions() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a test schema
        execute_sql(client, "CREATE SCHEMA test_constraints").expect("Should create schema");

        // Create tables with various constraints
        execute_sql(
            client,
            r#"
            CREATE TABLE test_constraints.users (
                id SERIAL PRIMARY KEY,
                email TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL CHECK (length(name) > 0),
                age INTEGER CHECK (age >= 18)
            )
        "#,
        )
        .expect("Should create users table");

        execute_sql(
            client,
            r#"
            CREATE TABLE test_constraints.posts (
                id SERIAL PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES test_constraints.users(id),
                title TEXT NOT NULL,
                content TEXT
            )
        "#,
        )
        .expect("Should create posts table");

        // Create SQL functions that could violate constraints

        // Function that could violate unique constraint
        execute_sql(client, r#"
            CREATE OR REPLACE FUNCTION test_constraints.create_user(p_email TEXT, p_name TEXT, p_age INTEGER)
            RETURNS INTEGER
            LANGUAGE SQL AS $$
                INSERT INTO test_constraints.users (email, name, age)
                VALUES (p_email, p_name, p_age)
                RETURNING id;
            $$;
        "#).expect("Should create insert function");

        // Function that could violate check constraint
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_constraints.update_user_age(p_id INTEGER, p_age INTEGER)
            RETURNS BOOLEAN
            LANGUAGE SQL AS $$
                UPDATE test_constraints.users 
                SET age = p_age
                WHERE id = p_id
                RETURNING true;
            $$;
        "#,
        )
        .expect("Should create update function");

        // Function that could violate foreign key constraint
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION test_constraints.delete_user(p_id INTEGER)
            RETURNS BOOLEAN
            LANGUAGE SQL AS $$
                DELETE FROM test_constraints.users 
                WHERE id = p_id
                RETURNING true;
            $$;
        "#,
        )
        .expect("Should create delete function");

        let (out, generated) = generate_queries(
            conn_string,
            "test_constraints",
            indoc! {"
                -- name: create_user :one
                select test_constraints.create_user(:email, :name, :age);

                -- name: update_user_age :one
                select test_constraints.update_user_age(:id, :age);

                -- name: delete_user :one
                select test_constraints.delete_user(:id);
            "},
        );
        let output_path = out.path();

        // Verify that error enums are generated for SQL functions
        assert!(
            generated.contains("pub enum CreateUserError"),
            "Should have error enum for create_user"
        );
        assert!(
            generated.contains("pub enum UpdateUserAgeError"),
            "Should have error enum for update_user_age"
        );
        assert!(
            generated.contains("pub enum DeleteUserError"),
            "Should have error enum for delete_user"
        );

        // Verify that constraint variants are included
        assert!(
            generated.contains("CreateUserError::UsersConstraint")
                && generated.contains("UpdateUserAgeError::UsersConstraint"),
            "Should have users constraint variants:\n{generated}"
        );

        // Read the errors module to check constraint handling
        let errors_content =
            read_pretty(output_path.join("errors.rs"));

        // Verify constraint enums are generated
        assert!(
            errors_content.contains("UsersEmailKey"),
            "Should have unique constraint variant"
        );
        assert!(
            errors_content.contains("UsersNameCheck"),
            "Should have name check constraint"
        );
        assert!(
            errors_content.contains("UsersAgeCheck"),
            "Should have age check constraint"
        );

        println!("SQL function constraint exception test completed successfully!");
    });
}

#[test]
fn test_sql_function_nullability_inference() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test schema with tables
        execute_sql(client, "CREATE SCHEMA nullability_test").expect("Should create schema");

        // Create tables with NOT NULL constraints
        execute_sql(
            client,
            r#"
            CREATE TABLE nullability_test.users (
                id SERIAL PRIMARY KEY,
                email TEXT NOT NULL,
                name TEXT,
                age INTEGER NOT NULL
            )
        "#,
        )
        .expect("Should create users table");

        execute_sql(
            client,
            r#"
            CREATE TABLE nullability_test.posts (
                id SERIAL PRIMARY KEY,
                user_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                content TEXT
            )
        "#,
        )
        .expect("Should create posts table");

        // SQL function returning columns with NOT NULL constraints
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION nullability_test.get_user_info(p_user_id INTEGER)
            RETURNS TABLE(user_id INTEGER, email TEXT, age INTEGER)
            LANGUAGE SQL AS $$
                SELECT id, email, age FROM nullability_test.users WHERE id = p_user_id;
            $$;
        "#,
        )
        .expect("Should create get_user_info function");

        // SQL function with LEFT JOIN (should make joined columns nullable)
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION nullability_test.get_user_with_posts(p_user_id INTEGER)
            RETURNS TABLE(user_email TEXT, post_title TEXT)
            LANGUAGE SQL AS $$
                SELECT u.email, p.title
                FROM nullability_test.users u
                LEFT JOIN nullability_test.posts p ON u.id = p.user_id
                WHERE u.id = p_user_id;
            $$;
        "#,
        )
        .expect("Should create get_user_with_posts function");

        // SQL function with INNER JOIN (columns retain NOT NULL status)
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION nullability_test.get_user_posts_inner(p_user_id INTEGER)
            RETURNS TABLE(user_email TEXT, post_title TEXT)
            LANGUAGE SQL AS $$
                SELECT u.email, p.title
                FROM nullability_test.users u
                INNER JOIN nullability_test.posts p ON u.id = p.user_id
                WHERE u.id = p_user_id;
            $$;
        "#,
        )
        .expect("Should create get_user_posts_inner function");

        // SQL function with nullable column
        execute_sql(
            client,
            r#"
            CREATE OR REPLACE FUNCTION nullability_test.get_user_name(p_user_id INTEGER)
            RETURNS TABLE(user_name TEXT)
            LANGUAGE SQL AS $$
                SELECT name FROM nullability_test.users WHERE id = p_user_id;
            $$;
        "#,
        )
        .expect("Should create get_user_name function");

        let (_out, content) = generate_queries(
            conn_string,
            "nullability_test",
            indoc! {"
                -- name: get_user_info :many
                select user_id, email, age from nullability_test.get_user_info(:user_id);

                -- name: get_user_with_posts :many
                select user_email, post_title from nullability_test.get_user_with_posts(:user_id);

                -- name: get_user_posts_inner :many
                select user_email, post_title from nullability_test.get_user_posts_inner(:user_id);

                -- name: get_user_name :many
                select user_name from nullability_test.get_user_name(:user_id);
            "},
        );

        // id is the PRIMARY KEY, email and age are NOT NULL.
        let def = struct_def(&content, "GetUserInfoRow");
        assert!(def.contains("pub user_id: i32"), "user_id should be i32 (NOT NULL):\n{def}");
        assert!(def.contains("pub email: String"), "email should be String (NOT NULL):\n{def}");
        assert!(def.contains("pub age: i32"), "age should be i32 (NOT NULL):\n{def}");

        // LEFT JOIN makes the joined column nullable.
        let def = struct_def(&content, "GetUserWithPostsRow");
        assert!(
            def.contains("pub user_email: String"),
            "user_email should be String (NOT NULL):\n{def}"
        );
        assert!(
            def.contains("pub post_title: Option<String>"),
            "post_title should be Option<String> (nullable due to LEFT JOIN):\n{def}"
        );

        // INNER JOIN preserves NOT NULL.
        let def = struct_def(&content, "GetUserPostsInnerRow");
        assert!(
            def.contains("pub user_email: String"),
            "user_email should be String (NOT NULL):\n{def}"
        );
        assert!(
            def.contains("pub post_title: String"),
            "post_title should be String (NOT NULL from INNER JOIN):\n{def}"
        );

        // A single column is the value itself; `name` is nullable in the table.
        assert!(
            content.contains("-> Result<Vec<Option<String>>, GetUserNameError>"),
            "user_name should be Option<String> (nullable column):\n{content}"
        );

        println!("SQL function nullability inference test completed successfully!");
    });
}
