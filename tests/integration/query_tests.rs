use super::*;
use crate::integration::compile_helpers::prettify;
use pgrpc::*;
use std::path::PathBuf;
use tempfile::TempDir;

/// Test parsing SQL files with :param syntax
#[test]
fn test_sql_parser_named_params() {
    let sql = r#"
-- name: GetUser :one
SELECT * FROM users WHERE id = :user_id LIMIT 1;

-- name: UpdateUser :exec
UPDATE users SET name = :name, email = :email WHERE id = :user_id;
"#;

    let parser = pgrpc::sql_parser::SqlParser::new();
    let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();

    assert_eq!(queries.len(), 2);

    // First query - GetUser
    let get_user = &queries[0];
    assert_eq!(get_user.name, "GetUser");
    assert_eq!(get_user.explicit_query_type, Some(pgrpc::sql_parser::QueryType::One));
    assert_eq!(get_user.parameters.len(), 1);

    if let pgrpc::sql_parser::ParameterSpec::Named { name, position, nullable } = &get_user.parameters[0] {
        assert_eq!(name, "user_id");
        assert_eq!(*position, 1);
        assert!(!(*nullable));
    } else {
        panic!("Expected named parameter");
    }

    // SQL should be transformed to use $1 instead of :user_id
    assert!(get_user.postgres_sql.contains("$1"));
    assert!(!get_user.postgres_sql.contains(":user_id"));

    // Second query - UpdateUser
    let update_user = &queries[1];
    assert_eq!(update_user.name, "UpdateUser");
    assert_eq!(update_user.explicit_query_type, Some(pgrpc::sql_parser::QueryType::Exec));
    assert_eq!(update_user.parameters.len(), 3);

    // Parameters should be in order: name, email, user_id
    let param_names: Vec<String> = update_user.parameters.iter().map(|p| {
        match p {
            pgrpc::sql_parser::ParameterSpec::Named { name, nullable, .. } => {
                assert!(!(*nullable));
                name.clone()
            },
            _ => panic!("Expected named parameter"),
        }
    }).collect();

    assert_eq!(param_names, vec!["name", "email", "user_id"]);
}

/// Test parsing with positional parameters
#[test]
fn test_sql_parser_positional_params() {
    let sql = r#"
-- name: GetUser :one
SELECT * FROM users WHERE id = $1 LIMIT 1;

-- name: UpdateUser :exec
UPDATE users SET name = $1, email = $2 WHERE id = $3;
"#;

    let parser = pgrpc::sql_parser::SqlParser::new();
    let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();

    assert_eq!(queries.len(), 2);

    let get_user = &queries[0];
    assert_eq!(get_user.parameters.len(), 1);

    let update_user = &queries[1];
    assert_eq!(update_user.parameters.len(), 3);
}

/// Test all query types
#[test]
fn test_sql_parser_query_types() {
    let sql = r#"
-- name: GetOne :one
SELECT * FROM users WHERE id = :id;

-- name: GetOpt :opt
SELECT * FROM users WHERE email = :email;

-- name: GetMany :many
SELECT * FROM users;

-- name: DoExec :exec
UPDATE users SET active = true;

-- name: DoExecRows :execrows
DELETE FROM users WHERE inactive = true;
"#;

    let parser = pgrpc::sql_parser::SqlParser::new();
    let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();

    assert_eq!(queries.len(), 5);
    assert_eq!(queries[0].explicit_query_type, Some(pgrpc::sql_parser::QueryType::One));
    assert_eq!(queries[1].explicit_query_type, Some(pgrpc::sql_parser::QueryType::Opt));
    assert_eq!(queries[2].explicit_query_type, Some(pgrpc::sql_parser::QueryType::Many));
    assert_eq!(queries[3].explicit_query_type, Some(pgrpc::sql_parser::QueryType::Exec));
    assert_eq!(queries[4].explicit_query_type, Some(pgrpc::sql_parser::QueryType::ExecRows));
}

/// Test query introspection with real database
#[test]
fn test_query_introspection() {
    with_isolated_database_and_container(|client, _container, _conn_string| {
        // Create a test table
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT NOT NULL,
                bio TEXT,
                is_active BOOLEAN NOT NULL DEFAULT true,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        // Create a simple query
        let sql = "-- name: GetUser :one\nSELECT id, username, email FROM users WHERE id = :user_id;";

        let parser = pgrpc::sql_parser::SqlParser::new();
        let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();
        assert_eq!(queries.len(), 1);

        let parsed = &queries[0];

        // Now introspect it
        let rel_index = pgrpc::rel_index::RelIndex::new(client).unwrap();

        let view_cache = pgrpc::view_nullability::ViewNullabilityCache::new();

        let domain_index = pgrpc::domain_index::DomainIndex::empty();
        let composite_index = pgrpc::composite_index::CompositeIndex::empty();
        let introspector = pgrpc::query_introspector::QueryIntrospector::new(
            &rel_index,
            &view_cache,
            None, // No trigger index for this test
            &domain_index,
            &composite_index,
            None, // No function index: calls are not followed in this test
            None, // No errors config
        );

        let introspected = introspector.introspect(client, parsed).unwrap();

        // Verify parameter types
        assert_eq!(introspected.params.len(), 1);
        assert_eq!(introspected.params[0].name, "user_id");

        // Verify return columns
        let return_cols = introspected.return_columns.as_ref().expect("Should have return columns");
        assert_eq!(return_cols.len(), 3);

        let col_names: Vec<String> = return_cols
            .iter()
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(col_names, vec!["id", "username", "email"]);

        // Verify nullability - id, username, email should all be NOT NULL
        assert!(!return_cols[0].nullable, "id should be NOT NULL");
        assert!(!return_cols[1].nullable, "username should be NOT NULL");
        assert!(!return_cols[2].nullable, "email should be NOT NULL");
    });
}

/// Test nullability analysis with LEFT JOIN
#[test]
fn test_query_nullability_with_join() {
    with_isolated_database_and_container(|client, _container, _conn_string| {
        // Create test tables
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE posts (
                id SERIAL PRIMARY KEY,
                user_id INT NOT NULL REFERENCES users(id),
                title TEXT NOT NULL,
                content TEXT
            )",
            &[],
        ).unwrap();

        // Query with LEFT JOIN - post columns should become nullable
        let sql = r#"
-- name: GetUserWithPosts :many
SELECT
    u.id as user_id,
    u.username,
    p.id as post_id,
    p.title,
    p.content
FROM users u
LEFT JOIN posts p ON u.id = p.user_id
WHERE u.id = :user_id;
"#;

        let parser = pgrpc::sql_parser::SqlParser::new();
        let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();
        assert_eq!(queries.len(), 1);

        let parsed = &queries[0];

        let rel_index = pgrpc::rel_index::RelIndex::new(client).unwrap();

        // Build view nullability cache (empty in this case)
        let view_cache = pgrpc::view_nullability::ViewNullabilityCache::new();

        let domain_index = pgrpc::domain_index::DomainIndex::empty();
        let composite_index = pgrpc::composite_index::CompositeIndex::empty();
        let introspector = pgrpc::query_introspector::QueryIntrospector::new(
            &rel_index,
            &view_cache,
            None, // No trigger index for this test
            &domain_index,
            &composite_index,
            None, // No function index: calls are not followed in this test
            None, // No errors config
        );

        let introspected = introspector.introspect(client, parsed).unwrap();

        let return_cols = introspected.return_columns.as_ref().expect("Should have return columns");
        assert_eq!(return_cols.len(), 5);

        // user_id and username from users table should be NOT NULL
        assert!(!return_cols[0].nullable, "user_id should be NOT NULL");
        assert!(!return_cols[1].nullable, "username should be NOT NULL");

        // post_id, title, content from posts table should be NULLABLE due to LEFT JOIN
        assert!(return_cols[2].nullable, "post_id should be NULLABLE (LEFT JOIN)");
        assert!(return_cols[3].nullable, "title should be NULLABLE (LEFT JOIN)");
        assert!(return_cols[4].nullable, "content should be NULLABLE (LEFT JOIN)");
    });
}

/// Test end-to-end code generation for queries
#[test]
fn test_query_code_generation() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        // Create temporary SQL file
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: GetUser :one
SELECT id, username, email FROM users WHERE id = :user_id;

-- name: FindUserByEmail :opt
SELECT id, username, email FROM users WHERE email = :email;

-- name: ListUsers :many
SELECT id, username, email FROM users ORDER BY username;

-- name: CreateUser :one
INSERT INTO users (username, email) VALUES (:username, :email) RETURNING id, username, email, created_at;

-- name: UpdateUser :exec
UPDATE users SET username = :username WHERE id = :user_id;

-- name: DeleteUser :execrows
DELETE FROM users WHERE id = :user_id;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        // Generate code
        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        // Add queries config
        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        // Read generated queries.rs file
        let queries_file = output_dir.join("queries.rs");
        assert!(queries_file.exists(), "queries.rs should be generated");

        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // Verify GetUser function - :one returns Result<T, Error> (not Option)
        assert!(generated_code.contains("pub async fn get_user"), "Should generate get_user function");
        assert!(generated_code.contains("user_id:"), "Should have user_id parameter");
        // Now uses typed error enum instead of tokio_postgres::Error
        assert!(generated_code.contains("Result<GetUserRow, GetUserError>"), "Should return Result<GetUserRow, GetUserError> for :one");
        assert!(generated_code.contains("struct GetUserRow"), "Should generate GetUserRow struct");
        assert!(generated_code.contains("pub enum GetUserError"), "Should generate GetUserError enum");
        assert!(generated_code.contains("PgRpcError::NoRows"), ":one should return a NoRows error when there is no row");

        // Verify FindUserByEmail function - :opt returns Result<Option<T>, Error>
        assert!(generated_code.contains("pub async fn find_user_by_email"), "Should generate find_user_by_email function");
        assert!(generated_code.contains("Result<Option<FindUserByEmailRow>, FindUserByEmailError>"), "Should return Result<Option<T>, FindUserByEmailError> for :opt");
        assert!(generated_code.contains("struct FindUserByEmailRow"), "Should generate FindUserByEmailRow struct");

        // Verify ListUsers function
        assert!(generated_code.contains("pub async fn list_users"), "Should generate list_users function");
        assert!(generated_code.contains("Result<Vec<ListUsersRow>, ListUsersError>"), "Should return Vec<ListUsersRow>");

        // Verify CreateUser function - :one returns Result<T, Error>
        assert!(generated_code.contains("pub async fn create_user"), "Should generate create_user function");
        assert!(generated_code.contains("username:"), "Should have username parameter");
        assert!(generated_code.contains("email:"), "Should have email parameter");
        assert!(generated_code.contains("Result<CreateUserRow, CreateUserError>"), "Should return Result<T, CreateUserError> for :one");

        // Verify UpdateUser function
        assert!(generated_code.contains("pub async fn update_user"), "Should generate update_user function");
        assert!(generated_code.contains("Result<(), UpdateUserError>"), "Should return Result<(), UpdateUserError> for exec");

        // Verify DeleteUser function
        assert!(generated_code.contains("pub async fn delete_user"), "Should generate delete_user function");
        assert!(generated_code.contains("Result<u64, DeleteUserError>"), "Should return Result<u64, DeleteUserError> for execrows");

        // Verify row structs have proper types
        assert!(generated_code.contains("pub id: i32"), "Should have i32 id field");
        assert!(generated_code.contains("pub username: String"), "Should have String username field");
        assert!(generated_code.contains("pub email: String"), "Should have String email field");

        // Verify prepared-statement caching: every generated query must funnel
        // through deadpool's per-connection StatementCache. Without this the hot
        // path re-prepares on every call (parse/bind/describe round-trip).
        assert!(
            generated_code.contains("prepare_typed_cached"),
            "Generated code should use prepare_typed_cached for builtin-typed params"
        );
        // Each of the six fn bodies must hand a &Statement to the query/execute call
        // rather than the raw SQL string.
        let stmt_uses = generated_code.matches("(&stmt,").count();
        assert!(
            stmt_uses >= 6,
            "Expected ≥6 uses of &stmt in query/execute calls, got {}",
            stmt_uses
        );
        // No call site should still be passing the raw `query` &str to the client.
        // (`prepare_typed_cached(query, ...)` is the only legitimate use of the bare
        // `query` identifier — check the patterns that would indicate a regression.)
        assert!(
            !generated_code.contains("query_opt(query,"),
            "Found query_opt(query, ...) — should be prepared and use &stmt"
        );
        assert!(
            !generated_code.contains(".query(query,"),
            "Found .query(query, ...) — should be prepared and use &stmt"
        );
        assert!(
            !generated_code.contains("execute(query,"),
            "Found execute(query, ...) — should be prepared and use &stmt"
        );
    });
}

/// Test that queries selecting from views inherit view nullability
#[test]
fn test_query_view_nullability_inheritance() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE posts (
                id SERIAL PRIMARY KEY,
                user_id INT NOT NULL REFERENCES users(id),
                title TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        // Create a view with LEFT JOIN
        client.execute(
            "CREATE VIEW user_posts AS
             SELECT u.id as user_id, u.username, p.id as post_id, p.title
             FROM users u
             LEFT JOIN posts p ON u.id = p.user_id",
            &[],
        ).unwrap();

        // Create temporary SQL file that selects from the view
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: GetUserPosts :many
SELECT user_id, username, post_id, title FROM user_posts WHERE user_id = :user_id;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        // Generate code with nullability inference enabled
        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true); // Enable nullability inference

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        // Read generated code
        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // Verify that columns from the LEFT JOIN are nullable
        // user_id and username should be NOT NULL
        assert!(generated_code.contains("pub user_id: i32"), "user_id should be i32 (not Option)");
        assert!(generated_code.contains("pub username: String"), "username should be String (not Option)");

        // post_id and title should be NULLABLE due to LEFT JOIN in the view
        assert!(generated_code.contains("pub post_id: Option<i32>"), "post_id should be Option<i32>");
        assert!(generated_code.contains("pub title: Option<String>"), "title should be Option<String>");
    });
}

/// Test queries with COALESCE (should make column NOT NULL)
#[test]
fn test_query_coalesce_nullability() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                bio TEXT
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // COALESCE should make bio NOT NULL
        let sql = r#"
-- name: GetUserWithBio :one
SELECT id, username, COALESCE(bio, 'No bio') as bio FROM users WHERE id = :user_id;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // bio should be String (not Option<String>) because of COALESCE
        assert!(generated_code.contains("pub bio: String"), "bio should be String due to COALESCE");
        assert!(!generated_code.contains("pub bio: Option<String>"), "bio should not be Option");
    });
}

/// Test multiple SQL files
#[test]
fn test_multiple_query_files() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (id SERIAL PRIMARY KEY, username TEXT NOT NULL)",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE posts (id SERIAL PRIMARY KEY, title TEXT NOT NULL)",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");

        // Create two SQL files
        let users_sql = temp_dir.path().join("users.sql");
        std::fs::write(&users_sql, "-- name: GetUser :one\nSELECT * FROM users WHERE id = :id;").unwrap();

        let posts_sql = temp_dir.path().join("posts.sql");
        std::fs::write(&posts_sql, "-- name: GetPost :one\nSELECT * FROM posts WHERE id = :id;").unwrap();

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![
                users_sql.to_string_lossy().to_string(),
                posts_sql.to_string_lossy().to_string(),
            ],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // Both queries should be generated
        assert!(generated_code.contains("pub async fn get_user"));
        assert!(generated_code.contains("pub async fn get_post"));
    });
}

#[test]
fn test_query_with_joins_and_type_casts() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables similar to the shipping query structure
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE posts (
                id SERIAL PRIMARY KEY,
                user_id INT NOT NULL REFERENCES users(id),
                title TEXT NOT NULL,
                content TEXT
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE comments (
                id SERIAL PRIMARY KEY,
                post_id INT NOT NULL REFERENCES posts(id),
                user_id INT NOT NULL REFERENCES users(id),
                comment_text TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        // Create temporary SQL file with a query similar to the shipping query
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Query with JOINs, type casts, and aliases - mimics the shipping query structure
        let sql = r#"
-- name: GetPostDetails :one
SELECT
    p.title::text AS post_title,
    u.username::text AS author_name,
    u.email::text AS author_email,
    c.comment_text::text AS latest_comment
FROM posts p
INNER JOIN users u ON u.id = p.user_id
LEFT JOIN comments c ON c.post_id = p.id
WHERE p.id = $1;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        // Generate code
        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        // Read generated queries.rs file
        let queries_file = output_dir.join("queries.rs");
        assert!(queries_file.exists(), "queries.rs should be generated");

        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE ===\n{}\n======================", generated_code);

        // Verify the struct is NOT empty
        assert!(generated_code.contains("struct GetPostDetailsRow"), "Should generate GetPostDetailsRow struct");

        // Check for struct fields - this is where the bug would manifest
        assert!(generated_code.contains("pub post_title:"), "Struct should have post_title field");
        assert!(generated_code.contains("pub author_name:"), "Struct should have author_name field");
        assert!(generated_code.contains("pub author_email:"), "Struct should have author_email field");
        assert!(generated_code.contains("pub latest_comment:"), "Struct should have latest_comment field");
    });
}

/// Test INSERT with SELECT and RETURNING clause generates correct struct
#[test]
fn test_insert_select_with_returning() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables similar to the chat/message scenario in the bug report
        client.execute(
            "CREATE TABLE chat (
                chat_id SERIAL PRIMARY KEY,
                chat_nanoid TEXT NOT NULL UNIQUE
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE chat_account (
                chat_id INT NOT NULL REFERENCES chat(chat_id),
                account_id INT NOT NULL,
                PRIMARY KEY (chat_id, account_id)
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE message (
                message_id SERIAL PRIMARY KEY,
                chat_id INT NOT NULL REFERENCES chat(chat_id),
                account_id INT NOT NULL,
                item_id INT,
                content TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        // Create temporary SQL file with INSERT...SELECT...RETURNING
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // This is the query pattern that was generating empty structs
        let sql = r#"
-- name: InsertMessage :one
INSERT INTO message (chat_id, account_id, content)
SELECT c.chat_id, :account_id, :content
FROM chat c
     JOIN chat_account ca USING (chat_id)
WHERE c.chat_nanoid = :chat_nanoid
  AND ca.account_id = :account_id
RETURNING message_id, account_id, item_id, content, created_at, updated_at;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        // Generate code
        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        // Read generated queries.rs file
        let queries_file = output_dir.join("queries.rs");
        assert!(queries_file.exists(), "queries.rs should be generated");

        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE ===\n{}\n======================", generated_code);

        // Verify the struct is NOT empty - this was the main bug
        assert!(generated_code.contains("struct InsertMessageRow"), "Should generate InsertMessageRow struct");

        // Verify all RETURNING columns are present with correct types
        assert!(generated_code.contains("pub message_id: i32"), "Should have message_id field");
        assert!(generated_code.contains("pub account_id: i32"), "Should have account_id field");
        assert!(generated_code.contains("pub item_id: Option<i32>"), "item_id should be Option<i32> (nullable)");
        assert!(generated_code.contains("pub content: String"), "Should have content field");

        // created_at and updated_at should be OffsetDateTime (not Option) because they're NOT NULL
        assert!(
            generated_code.contains("pub created_at: time::OffsetDateTime") ||
            generated_code.contains("pub created_at: chrono::DateTime"),
            "Should have created_at field with proper type"
        );
        assert!(
            generated_code.contains("pub updated_at: time::OffsetDateTime") ||
            generated_code.contains("pub updated_at: chrono::DateTime"),
            "Should have updated_at field with proper type"
        );
    });
}

/// Test UPDATE and DELETE with RETURNING clause generates correct struct
#[test]
fn test_update_delete_with_returning() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test table
        client.execute(
            "CREATE TABLE items (
                item_id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT,
                price NUMERIC(10,2) NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: UpdateItem :one
UPDATE items
SET name = :name, price = :price, updated_at = NOW()
WHERE item_id = :item_id
RETURNING item_id, name, description, price, updated_at;

-- name: DeleteItem :one
DELETE FROM items
WHERE item_id = :item_id
RETURNING item_id, name, description, price;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE ===\n{}\n======================", generated_code);

        // Verify UPDATE RETURNING struct
        assert!(generated_code.contains("struct UpdateItemRow"), "Should generate UpdateItemRow struct");
        assert!(generated_code.contains("pub item_id: i32"), "UpdateItemRow should have item_id");
        assert!(generated_code.contains("pub name: String"), "UpdateItemRow should have name");
        assert!(generated_code.contains("pub description: Option<String>"), "description should be Option<String>");
        assert!(generated_code.contains("pub price: rust_decimal::Decimal"), "UpdateItemRow should have price");

        // Verify DELETE RETURNING struct
        assert!(generated_code.contains("struct DeleteItemRow"), "Should generate DeleteItemRow struct");
    });
}

/// Test nullable parameter syntax and code generation
#[test]
fn test_nullable_parameters() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test table
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT,
                age INT
            )",
            &[],
        ).unwrap();

        // Insert test data
        client.execute(
            "INSERT INTO users (username, email, age) VALUES
             ('alice', 'alice@example.com', 30),
             ('bob', NULL, 25),
             ('charlie', 'charlie@example.com', NULL)",
            &[],
        ).unwrap();

        // Create temporary SQL file with nullable parameters
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: FindUsers :many
-- @pgrpc_nullable(email, age)
SELECT id, username, email, age
FROM users
WHERE (email = :email OR :email IS NULL)
  AND (age = :age OR :age IS NULL);
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        // Generate code
        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        // Read generated queries.rs file
        let queries_file = output_dir.join("queries.rs");
        assert!(queries_file.exists(), "queries.rs should be generated");

        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE ===\n{}\n======================", generated_code);

        // Verify nullable parameters use impl Into<Option<T>> pattern
        assert!(generated_code.contains("email: impl Into<Option<&str>>"), "email parameter should be impl Into<Option<&str>>");
        assert!(generated_code.contains("age: impl Into<Option<i32>>"), "age parameter should be impl Into<Option<i32>>");

        // Verify function signature
        assert!(generated_code.contains("pub async fn find_users"), "Should generate find_users function");
        assert!(generated_code.contains("Result<Vec<FindUsersRow>"), "Should return Vec<FindUsersRow>");

        // Verify row struct
        assert!(generated_code.contains("struct FindUsersRow"), "Should generate FindUsersRow struct");
        assert!(generated_code.contains("pub id: i32"), "Should have id field");
        assert!(generated_code.contains("pub username: String"), "Should have username field");
    });
}

/// Test CTE (WITH clause) queries are correctly detected and introspected
#[test]
fn test_cte_select_query() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE posts (
                id SERIAL PRIMARY KEY,
                user_id INT NOT NULL REFERENCES users(id),
                title TEXT NOT NULL,
                published BOOLEAN NOT NULL DEFAULT false
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // CTE with final SELECT - this was previously generating empty structs
        let sql = r#"
-- name: GetActiveUserPosts :many
WITH active_users AS (
    SELECT id, username FROM users WHERE id = :user_id
)
SELECT au.id as user_id, au.username, p.id as post_id, p.title
FROM active_users au
JOIN posts p ON p.user_id = au.id
WHERE p.published = true;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (CTE SELECT) ===\n{}\n======================", generated_code);

        // Verify the struct is NOT empty - this was the main bug
        assert!(generated_code.contains("struct GetActiveUserPostsRow"), "Should generate GetActiveUserPostsRow struct");

        // Verify all columns are present
        assert!(generated_code.contains("pub user_id:"), "Should have user_id field");
        assert!(generated_code.contains("pub username:"), "Should have username field");
        assert!(generated_code.contains("pub post_id:"), "Should have post_id field");
        assert!(generated_code.contains("pub title:"), "Should have title field");
    });
}

/// Test CTE with INSERT and RETURNING clause
#[test]
fn test_cte_insert_with_returning() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables similar to the original bug report
        client.execute(
            "CREATE TABLE accounts (
                account_id SERIAL PRIMARY KEY,
                name TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE account_connections (
                connection_id SERIAL PRIMARY KEY,
                account_id INT NOT NULL REFERENCES accounts(account_id),
                provider TEXT NOT NULL,
                external_id TEXT NOT NULL,
                connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // CTE with INSERT...RETURNING - the connect_shopify pattern from bug report
        let sql = r#"
-- name: ConnectProvider :one
WITH target_account AS (
    SELECT account_id FROM accounts WHERE account_id = :account_id
)
INSERT INTO account_connections (account_id, provider, external_id)
SELECT account_id, :provider, :external_id
FROM target_account
RETURNING account_id;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (CTE INSERT) ===\n{}\n======================", generated_code);

        // Single-column RETURNING should return scalar type directly, not a struct
        assert!(!generated_code.contains("struct ConnectProviderRow"), "Single-column query should not generate Row struct");
        assert!(generated_code.contains("Result<i32, ConnectProviderError>"), "Should return scalar i32 directly");
        assert!(generated_code.contains("row.try_get(0)"), "Should use try_get(0) for scalar extraction");
    });
}

/// Test recursive CTE
#[test]
fn test_recursive_cte() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a hierarchical table for recursive CTE
        client.execute(
            "CREATE TABLE categories (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                parent_id INT REFERENCES categories(id)
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Recursive CTE to get category hierarchy
        let sql = r#"
-- name: GetCategoryHierarchy :many
WITH RECURSIVE category_tree AS (
    SELECT id, name, parent_id, 1 as depth
    FROM categories
    WHERE id = :root_id

    UNION ALL

    SELECT c.id, c.name, c.parent_id, ct.depth + 1
    FROM categories c
    JOIN category_tree ct ON c.parent_id = ct.id
)
SELECT id, name, parent_id, depth FROM category_tree;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (RECURSIVE CTE) ===\n{}\n======================", generated_code);

        // Verify the struct is NOT empty
        assert!(generated_code.contains("struct GetCategoryHierarchyRow"), "Should generate GetCategoryHierarchyRow struct");

        // Verify all columns are present
        assert!(generated_code.contains("pub id:"), "Should have id field");
        assert!(generated_code.contains("pub name:"), "Should have name field");
        assert!(generated_code.contains("pub parent_id:"), "Should have parent_id field");
        assert!(generated_code.contains("pub depth:"), "Should have depth field");
    });
}

/// Test CTE with data-modifying statement (INSERT inside WITH)
/// This was previously failing with: "ERROR: views must not contain data-modifying statements in WITH"
#[test]
fn test_cte_with_data_modifying_statement() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables
        client
            .execute(
                "CREATE TABLE messages (
                message_id SERIAL PRIMARY KEY,
                account_id INT NOT NULL,
                content TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
                &[],
            )
            .unwrap();

        client
            .execute(
                "CREATE TABLE items (
                item_id SERIAL PRIMARY KEY,
                item_nanoid TEXT NOT NULL UNIQUE,
                title TEXT NOT NULL
            )",
                &[],
            )
            .unwrap();

        let temp_dir = TempDir::new().unwrap();
        let sql_file_path = temp_dir.path().join("test.sql");

        // CTE with INSERT...RETURNING followed by SELECT with JOIN
        // This pattern was previously failing because we tried to create a VIEW
        // which doesn't allow data-modifying CTEs
        let sql = r#"
-- name: InsertAndSelectMessage :one
WITH inserted AS (
    INSERT INTO messages (account_id, content)
    VALUES (:account_id, :content)
    RETURNING message_id, account_id, content, created_at
)
SELECT ins.message_id, ins.account_id, ins.content, ins.created_at,
       i.title as item_title
FROM inserted ins
LEFT JOIN items i ON i.item_nanoid = :item_nanoid;
"#;

        std::fs::write(&sql_file_path, sql).unwrap();

        let output_dir = temp_dir.path().join("generated");
        let builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .queries_config(pgrpc::QueriesConfig {
                paths: vec![sql_file_path.to_string_lossy().to_string()],
            });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).unwrap());

        println!(
            "=== GENERATED CODE (DATA-MODIFYING CTE) ===\n{}\n======================",
            generated_code
        );

        // Verify struct has all 5 columns
        assert!(
            generated_code.contains("struct InsertAndSelectMessageRow"),
            "Should generate InsertAndSelectMessageRow struct"
        );
        assert!(
            generated_code.contains("pub message_id:"),
            "Should have message_id field"
        );
        assert!(
            generated_code.contains("pub account_id:"),
            "Should have account_id field"
        );
        assert!(
            generated_code.contains("pub content:"),
            "Should have content field"
        );
        assert!(
            generated_code.contains("pub created_at:"),
            "Should have created_at field"
        );
        assert!(
            generated_code.contains("pub item_title:"),
            "Should have item_title field"
        );
    });
}

/// Test automatic cardinality inference for queries without explicit type annotation
#[test]
fn test_cardinality_inference_basic() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create test tables
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL,
                email TEXT NOT NULL UNIQUE,
                status TEXT
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Test various query patterns WITHOUT explicit type annotations
        let sql = r#"
-- name: UpdateUser
UPDATE users SET username = $1 WHERE id = $2;

-- name: CreateUser
INSERT INTO users (username, email) VALUES ($1, $2) RETURNING *;

-- name: GetFirstUser
SELECT * FROM users ORDER BY id LIMIT 1;

-- name: CountUsers
SELECT COUNT(*) as count FROM users;

-- name: GetUsersByStatus
SELECT * FROM users WHERE status = $1;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (INFERENCE) ===\n{}\n======================", generated_code);

        // UpdateUser - UPDATE without RETURNING should infer :exec
        assert!(generated_code.contains("pub async fn update_user"), "Should generate update_user function");
        assert!(generated_code.contains("Result<(), UpdateUserError>"), "UPDATE without RETURNING should return Result<()>");

        // CreateUser - INSERT with RETURNING should infer :one
        assert!(generated_code.contains("pub async fn create_user"), "Should generate create_user function");
        assert!(generated_code.contains("Result<CreateUserRow, CreateUserError>"), "INSERT RETURNING should return Result<T>");
        assert!(generated_code.contains("PgRpcError::NoRows"), ":one should return a NoRows error when there is no row");

        // GetFirstUser - SELECT with LIMIT 1 should infer :opt
        assert!(generated_code.contains("pub async fn get_first_user"), "Should generate get_first_user function");
        assert!(generated_code.contains("Result<Option<GetFirstUserRow>, GetFirstUserError>"), "LIMIT 1 should return Result<Option<T>>");

        // CountUsers - Aggregate without GROUP BY should infer :one, single-column returns scalar
        assert!(generated_code.contains("pub async fn count_users"), "Should generate count_users function");
        assert!(generated_code.contains("Result<i64, CountUsersError>"), "COUNT(*) single-column should return Result<i64> scalar");

        // GetUsersByStatus - Regular SELECT should infer :many
        assert!(generated_code.contains("pub async fn get_users_by_status"), "Should generate get_users_by_status function");
        assert!(generated_code.contains("Result<Vec<GetUsersByStatusRow>, GetUsersByStatusError>"), "Regular SELECT should return Result<Vec<T>>");
    });
}

/// Test that explicit type annotations override inference
#[test]
fn test_explicit_type_overrides_inference() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Explicit :many should override what would be inferred as :opt
        let sql = r#"
-- name: GetUserLimitOne :many
SELECT * FROM users LIMIT 1;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // Explicit :many should win over inferred :opt
        assert!(generated_code.contains("Result<Vec<GetUserLimitOneRow>, GetUserLimitOneError>"),
            "Explicit :many should return Vec even with LIMIT 1");
    });
}

/// Test cardinality inference for INSERT ON CONFLICT patterns
#[test]
fn test_cardinality_inference_upsert() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                email TEXT NOT NULL UNIQUE,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: UpsertUser
INSERT INTO users (email, username)
VALUES ($1, $2)
ON CONFLICT (email) DO UPDATE SET username = $2
RETURNING *;

-- name: InsertOrIgnore
INSERT INTO users (email, username)
VALUES ($1, $2)
ON CONFLICT (email) DO NOTHING
RETURNING *;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (UPSERT) ===\n{}\n======================", generated_code);

        // UpsertUser - ON CONFLICT DO UPDATE RETURNING should infer :one
        assert!(generated_code.contains("pub async fn upsert_user"), "Should generate upsert_user function");
        assert!(generated_code.contains("Result<UpsertUserRow, UpsertUserError>"),
            "ON CONFLICT DO UPDATE RETURNING should return Result<T> (one)");
        assert!(generated_code.contains("PgRpcError::NoRows"),
            "Upsert is :one, so no row is a NoRows error");

        // InsertOrIgnore - ON CONFLICT DO NOTHING RETURNING should infer :opt
        assert!(generated_code.contains("pub async fn insert_or_ignore"), "Should generate insert_or_ignore function");
        assert!(generated_code.contains("Result<Option<InsertOrIgnoreRow>, InsertOrIgnoreError>"),
            "ON CONFLICT DO NOTHING RETURNING should return Result<Option<T>> (opt)");
    });
}

/// Test cardinality inference with primary key lookup
#[test]
fn test_cardinality_inference_primary_key() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Query by primary key should infer :opt
        let sql = r#"
-- name: GetUserById
SELECT * FROM users WHERE id = $1;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (PK LOOKUP) ===\n{}\n======================", generated_code);

        // GetUserById - WHERE id = $1 (primary key) should infer :opt
        assert!(generated_code.contains("pub async fn get_user_by_id"), "Should generate get_user_by_id function");
        assert!(generated_code.contains("Result<Option<GetUserByIdRow>, GetUserByIdError>"),
            "Primary key lookup should return Result<Option<T>> (opt, may not exist)");
    });
}

/// Test cardinality inference for DELETE statements
#[test]
fn test_cardinality_inference_delete() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        let sql = r#"
-- name: DeleteUser
DELETE FROM users WHERE id = $1;

-- name: DeleteAndReturnUser
DELETE FROM users WHERE id = $1 RETURNING *;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // DeleteUser - DELETE without RETURNING should infer :exec
        assert!(generated_code.contains("pub async fn delete_user"), "Should generate delete_user function");
        assert!(generated_code.contains("Result<(), DeleteUserError>"),
            "DELETE without RETURNING should return Result<()>");

        // DeleteAndReturnUser - DELETE with RETURNING on PK should infer :opt
        assert!(generated_code.contains("pub async fn delete_and_return_user"), "Should generate delete_and_return_user function");
        assert!(generated_code.contains("Result<Option<DeleteAndReturnUserRow>, DeleteAndReturnUserError>"),
            "DELETE RETURNING with PK should return Result<Option<T>>");
    });
}

/// Test that parameters in COALESCE are inferred as nullable
#[test]
fn test_parameter_nullability_from_coalesce() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE articles (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                sort_order INT NOT NULL
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // The sort_order parameter wrapped in COALESCE should be nullable
        let sql = r#"
-- name: CreateArticle :one
INSERT INTO articles (title, sort_order)
VALUES ($1, COALESCE($2, (SELECT COALESCE(MAX(sort_order), 0) + 1 FROM articles)))
RETURNING id;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // param_2 (sort_order) should be impl Into<Option<i32>> because it's wrapped in COALESCE
        assert!(
            generated_code.contains("param_2: impl Into<Option<i32>>"),
            "sort_order param should be impl Into<Option<i32>> due to COALESCE, got:\n{}",
            generated_code
        );

        // title (param_1) should NOT be nullable
        assert!(
            generated_code.contains("param_1: &str") || generated_code.contains("title: &str"),
            "title param should not be Option"
        );
    });
}

/// Test that parameters in IS NULL / IS NOT NULL are inferred as nullable
#[test]
fn test_parameter_nullability_from_null_test() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        client.execute(
            "CREATE TABLE users (
                id SERIAL PRIMARY KEY,
                email TEXT
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // Parameter used in IS NULL check should be nullable
        // Note: We need to cast the parameter so PostgreSQL can infer its type
        let sql = r#"
-- name: FindUsers :many
SELECT * FROM users WHERE ($1::text IS NULL OR email = $1);
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        // param should be impl Into<Option<...>> because it's used in IS NULL check.
        // It is named after the column it is compared with (`email = $1`),
        // even though that is not the parameter's first appearance.
        assert!(
            generated_code.contains("email: impl Into<Option<"),
            "param used in IS NULL should be impl Into<Option<...>>, got:\n{}",
            generated_code
        );
    });
}

/// Test that INSERT parameters are nullable when target column allows NULL or has DEFAULT
#[test]
fn test_insert_parameter_nullability_from_column() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a test table with some nullable and some non-nullable columns
        // Mimics the parcel_template table from miniswap
        client.execute(
            "CREATE TYPE mass_unit AS ENUM ('kg', 'lb', 'oz', 'g')",
            &[],
        ).unwrap();

        client.execute(
            "CREATE TABLE parcel_template (
                id SERIAL PRIMARY KEY,
                account_id INT NOT NULL,
                name TEXT NOT NULL,
                length NUMERIC(10,2) NOT NULL,
                width NUMERIC(10,2) NOT NULL,
                height NUMERIC(10,2) NOT NULL,
                dimensions_unit TEXT NOT NULL,
                weight NUMERIC(10,2) NOT NULL DEFAULT 0,
                weight_unit mass_unit,
                weight_limit NUMERIC(10,2),
                weight_limit_unit mass_unit
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // INSERT with all columns - some target nullable columns, some with defaults
        let sql = r#"
-- name: CreateParcelTemplate :one
INSERT INTO parcel_template (
  account_id, name, length, width, height, dimensions_unit,
  weight, weight_unit, weight_limit, weight_limit_unit)
VALUES (:account_id, :name, :length, :width, :height, :dimensions_unit,
        :weight, :weight_unit, :weight_limit, :weight_limit_unit)
RETURNING *;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (INSERT PARAM NULLABILITY) ===\n{}\n======================", generated_code);

        // NOT NULL columns without DEFAULT should be non-optional parameters
        assert!(
            generated_code.contains("account_id: i32") || generated_code.contains("account_id: &i32"),
            "account_id should NOT be Option (NOT NULL, no default), got:\n{}",
            generated_code
        );
        assert!(
            generated_code.contains("name: &str"),
            "name should NOT be Option (NOT NULL, no default), got:\n{}",
            generated_code
        );

        // NOT NULL column WITH DEFAULT should be optional (can omit to use default)
        assert!(
            generated_code.contains("weight: impl Into<Option<"),
            "weight should be impl Into<Option<...>> (has DEFAULT), got:\n{}",
            generated_code
        );

        // Nullable columns should be optional parameters
        assert!(
            generated_code.contains("weight_unit: impl Into<Option<"),
            "weight_unit should be impl Into<Option<...>> (nullable column), got:\n{}",
            generated_code
        );
        assert!(
            generated_code.contains("weight_limit: impl Into<Option<"),
            "weight_limit should be impl Into<Option<...>> (nullable column), got:\n{}",
            generated_code
        );
        assert!(
            generated_code.contains("weight_limit_unit: impl Into<Option<"),
            "weight_limit_unit should be impl Into<Option<...>> (nullable column), got:\n{}",
            generated_code
        );
    });
}

/// Test that INSERT with NOT NULL DEFAULT columns uses DEFAULT keyword when None is passed
#[test]
fn test_insert_default_keyword_for_not_null_default_columns() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a test table with NOT NULL + DEFAULT columns
        client.execute(
            "CREATE TABLE test_defaults (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // INSERT with NOT NULL DEFAULT columns
        let sql = r#"
-- name: CreateTestDefault :one
INSERT INTO test_defaults (name, created_at, updated_at)
VALUES (:name, :created_at, :updated_at)
RETURNING *;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (DEFAULT KEYWORD) ===\n{}\n======================", generated_code);

        // name should NOT be optional (NOT NULL, no DEFAULT)
        assert!(
            generated_code.contains("name: &str"),
            "name should NOT be Option (NOT NULL, no default), got:\n{}",
            generated_code
        );

        // created_at and updated_at should be optional (NOT NULL with DEFAULT)
        assert!(
            generated_code.contains("created_at: impl Into<Option<"),
            "created_at should be impl Into<Option<...>> (has DEFAULT), got:\n{}",
            generated_code
        );
        assert!(
            generated_code.contains("updated_at: impl Into<Option<"),
            "updated_at should be impl Into<Option<...>> (has DEFAULT), got:\n{}",
            generated_code
        );

        // The generated code should use DEFAULT keyword when None is passed
        // This means we should see a match expression that handles Some/None cases
        assert!(
            generated_code.contains("DEFAULT"),
            "Generated code should include DEFAULT keyword for None cases, got:\n{}",
            generated_code
        );

        // Verify the match pattern for handling Some/None
        assert!(
            generated_code.contains("match") && generated_code.contains("Some(") && generated_code.contains("None"),
            "Generated code should have match expression for Some/None handling, got:\n{}",
            generated_code
        );
    });
}

#[test]
fn test_update_default_keyword_for_not_null_default_columns() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a test table with NOT NULL + DEFAULT columns
        client.execute(
            "CREATE TABLE test_updates (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                away_until TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // UPDATE with NOT NULL DEFAULT columns in SET clause
        let sql = r#"
-- name: UpdateTestRecord :one
UPDATE test_updates SET away_until = :away_until, updated_at = :updated_at WHERE id = :id
RETURNING *;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (UPDATE DEFAULT KEYWORD) ===\n{}\n======================", generated_code);

        // id should NOT be optional (it's in WHERE clause, not a SET value)
        assert!(
            generated_code.contains("id: i32"),
            "id should NOT be Option (WHERE clause parameter), got:\n{}",
            generated_code
        );

        // away_until and updated_at should be optional (NOT NULL with DEFAULT)
        assert!(
            generated_code.contains("away_until: impl Into<Option<"),
            "away_until should be impl Into<Option<...>> (has DEFAULT), got:\n{}",
            generated_code
        );
        assert!(
            generated_code.contains("updated_at: impl Into<Option<"),
            "updated_at should be impl Into<Option<...>> (has DEFAULT), got:\n{}",
            generated_code
        );

        // The generated code should use DEFAULT keyword when None is passed
        assert!(
            generated_code.contains("DEFAULT"),
            "Generated code should include DEFAULT keyword for None cases, got:\n{}",
            generated_code
        );

        // Verify the match pattern for handling Some/None
        assert!(
            generated_code.contains("match") && generated_code.contains("Some(") && generated_code.contains("None"),
            "Generated code should have match expression for Some/None handling, got:\n{}",
            generated_code
        );
    });
}

/// Test that INSERT inside CTE correctly handles DEFAULT keyword for NOT NULL DEFAULT columns
#[test]
fn test_cte_insert_default_keyword() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create a test table with NOT NULL + DEFAULT columns
        client.execute(
            "CREATE TABLE messages (
                id SERIAL PRIMARY KEY,
                account_id INT NOT NULL,
                content TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
            &[],
        ).unwrap();

        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let sql_file_path = temp_dir.path().join("test.sql");

        // CTE with INSERT that includes a NOT NULL DEFAULT column
        let sql = r#"
-- name: InsertMessageWithCte :one
WITH inserted AS (
    INSERT INTO messages (account_id, content, created_at)
    VALUES (:account_id, :content, :created_at)
    RETURNING *
)
SELECT * FROM inserted;
"#;

        std::fs::write(&sql_file_path, sql).expect("Failed to write SQL file");

        let output_dir = temp_dir.path().join("generated");

        let mut builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .schema("public")
            .output_path(&output_dir)
            .infer_view_nullability(true);

        builder = builder.queries_config(pgrpc::QueriesConfig {
            paths: vec![sql_file_path.to_string_lossy().to_string()],
        });

        builder.build().expect("Code generation should succeed");

        let queries_file = output_dir.join("queries.rs");
        let generated_code = prettify(&crate::integration::read_generated(&queries_file).expect("Should read queries.rs"));

        println!("=== GENERATED CODE (CTE INSERT DEFAULT) ===\n{}\n======================", generated_code);

        // account_id should NOT be optional (NOT NULL, no DEFAULT)
        assert!(
            generated_code.contains("account_id: i32"),
            "account_id should NOT be Option (NOT NULL, no default), got:\n{}",
            generated_code
        );

        // content should NOT be optional (NOT NULL, no DEFAULT)
        assert!(
            generated_code.contains("content: &str"),
            "content should NOT be Option (NOT NULL, no default), got:\n{}",
            generated_code
        );

        // created_at should be optional (NOT NULL with DEFAULT) - this is the key assertion
        // that proves the CTE INSERT handling works correctly
        assert!(
            generated_code.contains("created_at: impl Into<Option<"),
            "created_at should be impl Into<Option<...>> (has DEFAULT) even in CTE, got:\n{}",
            generated_code
        );

        // The generated code should use DEFAULT keyword when None is passed
        assert!(
            generated_code.contains("DEFAULT"),
            "Generated code should include DEFAULT keyword for None cases in CTE, got:\n{}",
            generated_code
        );
    });
}

/// End-to-end checks, against a real database, of query analysis that must
/// not over-claim: parameters are found by tokenizing (not by pattern-matching
/// the text), cardinality is only narrowed when provable, RETURNING columns
/// only inherit NOT NULL from the target's own columns.
#[test]
fn test_query_analysis_does_not_over_claim() {
    with_isolated_database_and_container(|client, _container, _conn_string| {
        client
            .batch_execute(
                "CREATE TABLE teams (
                    id SERIAL PRIMARY KEY,
                    name TEXT
                 );
                 CREATE TABLE users (
                    id SERIAL PRIMARY KEY,
                    team_id INT REFERENCES teams(id),
                    name TEXT NOT NULL,
                    tags TEXT[] NOT NULL DEFAULT '{}',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                 );",
            )
            .unwrap();

        let sql = r#"
-- name: FormatCreated
-- The colons in the format string are not parameters: :not_a_param
SELECT to_char(created_at, 'HH24:MI:SS') AS at, tags[1:2] AS first_tags
FROM users WHERE id = :id;

-- name: TwoUsers
SELECT id, name FROM users WHERE id = :a OR id = :b;

-- name: UserTags
SELECT unnest(tags) AS tag FROM users WHERE id = :id;

-- name: UsersWithTotal
SELECT id, count(*) OVER () AS total FROM users;

-- name: CountUsers
SELECT count(*)::int AS n FROM users WHERE team_id = :team_id;

-- name: UserExists
SELECT EXISTS(SELECT 1 FROM users WHERE id = :id) AS found;

-- name: RenameIfChanged
INSERT INTO users (id, name) VALUES (:id, :name)
ON CONFLICT (id) DO UPDATE SET name = excluded.name WHERE users.name <> excluded.name
RETURNING id;

-- name: RenameTeamMembers
UPDATE users SET name = :name FROM teams t
WHERE t.id = :team_id AND users.team_id = t.id
RETURNING users.id, t.name, upper(users.name) AS shout;
"#;

        let parser = pgrpc::sql_parser::SqlParser::new();
        let queries = parser.parse_content(sql, PathBuf::from("test.sql")).unwrap();

        let rel_index = pgrpc::rel_index::RelIndex::new(client).unwrap();
        let view_cache = pgrpc::view_nullability::ViewNullabilityCache::new();
        let domain_index = pgrpc::domain_index::DomainIndex::empty();
        let composite_index = pgrpc::composite_index::CompositeIndex::empty();
        let introspector = pgrpc::query_introspector::QueryIntrospector::new(
            &rel_index,
            &view_cache,
            None,
            &domain_index,
            &composite_index,
            None,
            None,
        );

        let mut introspect = |name: &str| {
            let parsed = queries
                .iter()
                .find(|q| q.name == name)
                .unwrap_or_else(|| panic!("no query {name}"));
            introspector
                .introspect(client, parsed)
                .unwrap_or_else(|e| panic!("{name}: {e:#}"))
        };
        use pgrpc::sql_parser::QueryType;

        // One parameter; the format string and the slice are left alone.
        let q = introspect("FormatCreated");
        assert_eq!(q.params.len(), 1);
        assert_eq!(q.params[0].name, "id");
        assert!(q.sql.contains("'HH24:MI:SS'") && q.sql.contains("tags[1:2]"));
        assert_eq!(q.query_type, QueryType::Opt);

        // `id = $1 OR id = $2` can return two rows.
        assert_eq!(introspect("TwoUsers").query_type, QueryType::Many);
        // A set-returning function multiplies the single matched row.
        assert_eq!(introspect("UserTags").query_type, QueryType::Many);
        // A window function is not an aggregate.
        assert_eq!(introspect("UsersWithTotal").query_type, QueryType::Many);
        // An aggregate under a cast still is.
        assert_eq!(introspect("CountUsers").query_type, QueryType::One);
        assert_eq!(introspect("UserExists").query_type, QueryType::One);
        // The conflicting row is only returned when the WHERE holds.
        assert_eq!(introspect("RenameIfChanged").query_type, QueryType::Opt);

        // UPDATE ... FROM: the key matched belongs to the other table.
        let q = introspect("RenameTeamMembers");
        assert_eq!(q.query_type, QueryType::Many);
        let columns = q.return_columns.as_ref().unwrap();
        let nullable: Vec<(&str, bool)> = columns
            .iter()
            .map(|c| (c.name.as_str(), c.nullable))
            .collect();
        assert_eq!(
            nullable,
            vec![
                ("id", false),   // users.id
                ("name", true),  // teams.name is nullable; users.name is not
                // RETURNING goes through the same expression rules as a
                // SELECT list: a strict function of a NOT NULL column.
                ("shout", false),
            ]
        );
    });
}
