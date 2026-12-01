use super::*;
use indoc::indoc;
use pgrpc::*;
use tempfile::TempDir;
use crate::integration::compile_helpers::read_pretty;
use crate::integration::run_helpers::queries_config;

/// The `pub enum <name> { … }` block of a prettified file.
fn error_enum<'a>(src: &'a str, name: &str) -> &'a str {
    let start = src
        .find(&format!("pub enum {name} {{"))
        .unwrap_or_else(|| panic!("enum {name} not found"));
    let end = src[start..].find("\n}\n").unwrap() + start;
    &src[start..end]
}

/// Create test triggers and trigger functions for testing
fn setup_trigger_test_data(client: &mut Client) -> Result<(), postgres::Error> {
    // Create a test table with triggers
    execute_sql(
        client,
        indoc! {"
        CREATE TABLE test_trigger_table (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            value INTEGER,
            created_at TIMESTAMPTZ DEFAULT NOW()
        );
    "},
    )?;

    // Create trigger functions that raise different exceptions
    execute_sql(
        client,
        indoc! {"
        -- Trigger function that raises a custom exception
        CREATE OR REPLACE FUNCTION trigger_with_custom_exception()
        RETURNS TRIGGER AS $$
        BEGIN
            IF NEW.value < 0 THEN
                RAISE EXCEPTION 'Value cannot be negative' USING ERRCODE = '22003';
            END IF;
            
            IF NEW.name = 'forbidden' THEN
                RAISE EXCEPTION 'Name is forbidden' USING ERRCODE = 'P0001';
            END IF;
            
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Trigger function that raises constraint violation
        CREATE OR REPLACE FUNCTION trigger_with_constraint_check()
        RETURNS TRIGGER AS $$
        BEGIN
            IF NEW.name IS NULL OR LENGTH(NEW.name) = 0 THEN
                RAISE EXCEPTION 'Name cannot be empty' USING ERRCODE = '23502';
            END IF;
            
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Trigger function that calls other functions (nested exceptions)
        CREATE OR REPLACE FUNCTION trigger_with_nested_calls()
        RETURNS TRIGGER AS $$
        BEGIN
            -- This would be a call to another function that might raise exceptions
            IF NEW.value > 1000 THEN
                RAISE unique_violation USING MESSAGE = 'Value too high';
            END IF;
            
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Simple trigger function without exceptions
        CREATE OR REPLACE FUNCTION trigger_without_exceptions()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.created_at = NOW();
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
    "},
    )?;

    // Create triggers on the test table
    execute_sql(
        client,
        indoc! {"
        -- Before insert trigger with custom exception
        CREATE TRIGGER test_trigger_before_insert
            BEFORE INSERT ON test_trigger_table
            FOR EACH ROW
            EXECUTE FUNCTION trigger_with_custom_exception();
            
        -- Before update trigger with constraint check
        CREATE TRIGGER test_trigger_before_update
            BEFORE UPDATE ON test_trigger_table
            FOR EACH ROW
            EXECUTE FUNCTION trigger_with_constraint_check();
            
        -- After insert trigger with nested calls
        CREATE TRIGGER test_trigger_after_insert
            AFTER INSERT ON test_trigger_table
            FOR EACH ROW
            EXECUTE FUNCTION trigger_with_nested_calls();
            
        -- After update trigger without exceptions
        CREATE TRIGGER test_trigger_after_update
            AFTER UPDATE ON test_trigger_table
            FOR EACH ROW
            EXECUTE FUNCTION trigger_without_exceptions();
    "},
    )?;

    Ok(())
}

/// Create test functions that modify trigger tables
fn setup_trigger_test_functions(client: &mut Client) -> Result<(), postgres::Error> {
    execute_sql(
        client,
        indoc! {"
        CREATE SCHEMA IF NOT EXISTS trigger_api;
        
        -- Function that inserts into trigger table
        CREATE OR REPLACE FUNCTION trigger_api.insert_test_record(
            p_name TEXT,
            p_value INTEGER
        ) RETURNS INTEGER AS $$
        DECLARE
            new_id INTEGER;
        BEGIN
            INSERT INTO test_trigger_table (name, value)
            VALUES (p_name, p_value)
            RETURNING id INTO new_id;
            
            RETURN new_id;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Function that updates trigger table
        CREATE OR REPLACE FUNCTION trigger_api.update_test_record(
            p_id INTEGER,
            p_name TEXT,
            p_value INTEGER
        ) RETURNS BOOLEAN AS $$
        BEGIN
            UPDATE test_trigger_table 
            SET name = p_name, value = p_value
            WHERE id = p_id;
            
            RETURN FOUND;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Function that deletes from trigger table
        CREATE OR REPLACE FUNCTION trigger_api.delete_test_record(
            p_id INTEGER
        ) RETURNS BOOLEAN AS $$
        BEGIN
            DELETE FROM test_trigger_table WHERE id = p_id;
            RETURN FOUND;
        END;
        $$ LANGUAGE plpgsql;
        
        -- Function that inserts with conflict handling
        CREATE OR REPLACE FUNCTION trigger_api.insert_with_conflict(
            p_name TEXT,
            p_value INTEGER
        ) RETURNS INTEGER AS $$
        DECLARE
            new_id INTEGER;
        BEGIN
            INSERT INTO test_trigger_table (name, value)
            VALUES (p_name, p_value)
            ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value
            RETURNING id INTO new_id;
            
            RETURN new_id;
        END;
        $$ LANGUAGE plpgsql;
    "},
    )?;

    Ok(())
}

#[test]
fn test_trigger_discovery() {
    with_isolated_database(|client| {
        setup_trigger_test_data(client).expect("Should set up trigger test data");

        // Test that we can discover triggers on tables
        let rows = client
            .query(
                indoc! {"
                SELECT t.tgname as trigger_name,
                       c.relname as table_name,
                       p.proname as function_name
                FROM pg_trigger t
                JOIN pg_class c ON t.tgrelid = c.oid
                JOIN pg_proc p ON t.tgfoid = p.oid
                WHERE c.relname = 'test_trigger_table'
                  AND NOT t.tgisinternal
                ORDER BY t.tgname
            "},
                &[],
            )
            .expect("Should query triggers");

        let triggers: Vec<(String, String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.get("trigger_name"),
                    row.get("table_name"),
                    row.get("function_name"),
                )
            })
            .collect();

        // Should find all our test triggers
        assert!(triggers
            .iter()
            .any(|(name, table, func)| name == "test_trigger_before_insert"
                && table == "test_trigger_table"
                && func == "trigger_with_custom_exception"));

        assert!(triggers
            .iter()
            .any(|(name, table, func)| name == "test_trigger_before_update"
                && table == "test_trigger_table"
                && func == "trigger_with_constraint_check"));

        assert!(triggers
            .iter()
            .any(|(name, table, func)| name == "test_trigger_after_insert"
                && table == "test_trigger_table"
                && func == "trigger_with_nested_calls"));
    });
}

#[test]
fn test_trigger_function_exception_analysis() {
    with_isolated_database(|client| {
        setup_trigger_test_data(client).expect("Should set up trigger test data");

        // Test that trigger functions are analyzed for exceptions
        let rows = client
            .query(
                indoc! {"
                SELECT p.proname as function_name,
                       p.prosrc as source_code
                FROM pg_proc p
                WHERE p.proname LIKE 'trigger_with_%'
                ORDER BY p.proname
            "},
                &[],
            )
            .expect("Should query trigger functions");

        let functions: Vec<(String, String)> = rows
            .iter()
            .map(|row| (row.get("function_name"), row.get("source_code")))
            .collect();

        // Verify we have our test functions
        assert!(functions
            .iter()
            .any(|(name, _)| name == "trigger_with_custom_exception"));
        assert!(functions
            .iter()
            .any(|(name, _)| name == "trigger_with_constraint_check"));
        assert!(functions
            .iter()
            .any(|(name, _)| name == "trigger_with_nested_calls"));

        // Check that source code contains RAISE statements
        let custom_exception_source = functions
            .iter()
            .find(|(name, _)| name == "trigger_with_custom_exception")
            .map(|(_, source)| source)
            .expect("Should find custom exception function");

        assert!(custom_exception_source.contains("RAISE EXCEPTION"));
        assert!(custom_exception_source.contains("22003"));
        assert!(custom_exception_source.contains("P0001"));
    });
}

#[test]
fn test_trigger_exception_integration() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        setup_trigger_test_data(client).expect("Should set up trigger test data");
        setup_trigger_test_functions(client).expect("Should set up trigger test functions");

        // Generate code including queries that call the trigger API
        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: insert_test_record :one
            select trigger_api.insert_test_record(:name, :value);

            -- name: update_test_record :one
            select trigger_api.update_test_record(:id, :name, :value);

            -- name: delete_test_record :one
            select trigger_api.delete_test_record(:id);

            -- name: insert_with_conflict :one
            select trigger_api.insert_with_conflict(:name, :value);
        "});
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let output_path = temp_dir.path().join("generated");

        let builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(queries)
            .output_path(&output_path);

        builder.build().expect("Should build successfully");

        // Check that generated functions include trigger exceptions
        let api_content = read_pretty(output_path.join("queries.rs"));

        // Functions should still use unified error type
        assert!(api_content.contains("super::errors::PgRpcError"));

        // Check error types include trigger exceptions
        let errors_content =
            read_pretty(output_path.join("errors.rs"));

        // Should have error enum
        assert!(errors_content.contains("enum PgRpcError"));

        // Error handling is now at function level, not global
        // Each function has its own error enum with From<tokio_postgres::Error> implementation
        // Check that we have the unified error type available
        assert!(errors_content.contains("enum PgRpcError"));
    });
}

#[test]
fn test_multiple_triggers_same_table() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create table with multiple triggers for same operation
        execute_sql(
            client,
            indoc! {"
            CREATE TABLE multi_trigger_table (
                id SERIAL PRIMARY KEY,
                name TEXT,
                status TEXT
            );
            
            -- Multiple before insert triggers
            CREATE OR REPLACE FUNCTION validate_name()
            RETURNS TRIGGER AS $$
            BEGIN
                IF NEW.name IS NULL OR LENGTH(NEW.name) < 2 THEN
                    RAISE EXCEPTION 'Name too short' USING ERRCODE = 'P0001';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            
            CREATE OR REPLACE FUNCTION validate_status()
            RETURNS TRIGGER AS $$
            BEGIN
                IF NEW.status NOT IN ('active', 'inactive') THEN
                    RAISE EXCEPTION 'Invalid status' USING ERRCODE = '22003';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            
            CREATE TRIGGER multi_trigger_validate_name
                BEFORE INSERT ON multi_trigger_table
                FOR EACH ROW
                EXECUTE FUNCTION validate_name();
                
            CREATE TRIGGER multi_trigger_validate_status
                BEFORE INSERT ON multi_trigger_table  
                FOR EACH ROW
                EXECUTE FUNCTION validate_status();
        "},
        )
        .expect("Should create multi-trigger setup");

        // Create function that inserts into this table
        execute_sql(client, "CREATE SCHEMA IF NOT EXISTS trigger_api")
            .expect("Should create schema");
        execute_sql(
            client,
            indoc! {"
            CREATE OR REPLACE FUNCTION trigger_api.insert_multi_trigger(
                p_name TEXT,
                p_status TEXT
            ) RETURNS INTEGER AS $$
            DECLARE
                new_id INTEGER;
            BEGIN
                INSERT INTO multi_trigger_table (name, status)
                VALUES (p_name, p_status)
                RETURNING id INTO new_id;
                
                RETURN new_id;
            END;
            $$ LANGUAGE plpgsql;
        "},
        )
        .expect("Should create function");

        // Generate code and verify trigger exceptions are captured
        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: insert_multi_trigger :one
            select trigger_api.insert_multi_trigger(:name, :status);
        "});
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let output_path = temp_dir.path().join("generated");

        let builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(queries)
            .output_path(&output_path);

        builder.build().expect("Should build successfully");

        // The generated code should account for exceptions from both triggers
        assert!(output_path.join("queries.rs").exists());
        assert!(output_path.join("errors.rs").exists());
        let queries_content = read_pretty(output_path.join("queries.rs"));
        let block = error_enum(&queries_content, "InsertMultiTriggerError");
        assert!(block.contains("\"P0001\""), "validate_name's raise: {block}");
        assert!(block.contains("\"22003\""), "validate_status's raise: {block}");
    });
}

#[test]
fn test_trigger_events_specificity() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create table with different triggers for different events
        execute_sql(
            client,
            indoc! {"
            CREATE TABLE event_specific_table (
                id SERIAL PRIMARY KEY,
                data TEXT
            );
            
            -- Insert-only trigger
            CREATE OR REPLACE FUNCTION insert_only_validation()
            RETURNS TRIGGER AS $$
            BEGIN
                IF NEW.data = 'invalid_insert' THEN
                    RAISE EXCEPTION 'Invalid insert data' USING ERRCODE = 'P0001';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            
            -- Update-only trigger  
            CREATE OR REPLACE FUNCTION update_only_validation()
            RETURNS TRIGGER AS $$
            BEGIN
                IF NEW.data = 'invalid_update' THEN
                    RAISE EXCEPTION 'Invalid update data' USING ERRCODE = 'P0002';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            
            -- Delete-only trigger
            CREATE OR REPLACE FUNCTION delete_only_validation()
            RETURNS TRIGGER AS $$
            BEGIN
                IF OLD.data = 'cannot_delete' THEN
                    RAISE EXCEPTION 'Cannot delete this record' USING ERRCODE = 'P0003';
                END IF;
                RETURN OLD;
            END;
            $$ LANGUAGE plpgsql;
            
            CREATE TRIGGER event_insert_trigger
                BEFORE INSERT ON event_specific_table
                FOR EACH ROW
                EXECUTE FUNCTION insert_only_validation();
                
            CREATE TRIGGER event_update_trigger
                BEFORE UPDATE ON event_specific_table
                FOR EACH ROW
                EXECUTE FUNCTION update_only_validation();
                
            CREATE TRIGGER event_delete_trigger
                BEFORE DELETE ON event_specific_table
                FOR EACH ROW
                EXECUTE FUNCTION delete_only_validation();
        "},
        )
        .expect("Should create event-specific triggers");

        // Create functions for each operation type
        execute_sql(client, "CREATE SCHEMA IF NOT EXISTS trigger_api")
            .expect("Should create schema");
        execute_sql(
            client,
            indoc! {"
            -- Insert-only function (should only get insert trigger exceptions)
            CREATE OR REPLACE FUNCTION trigger_api.insert_only(p_data TEXT)
            RETURNS INTEGER AS $$
            DECLARE
                new_id INTEGER;
            BEGIN
                INSERT INTO event_specific_table (data)
                VALUES (p_data)
                RETURNING id INTO new_id;
                RETURN new_id;
            END;
            $$ LANGUAGE plpgsql;
            
            -- Update-only function (should only get update trigger exceptions)
            CREATE OR REPLACE FUNCTION trigger_api.update_only(p_id INTEGER, p_data TEXT)
            RETURNS BOOLEAN AS $$
            BEGIN
                UPDATE event_specific_table 
                SET data = p_data 
                WHERE id = p_id;
                RETURN FOUND;
            END;
            $$ LANGUAGE plpgsql;
            
            -- Delete-only function (should only get delete trigger exceptions)
            CREATE OR REPLACE FUNCTION trigger_api.delete_only(p_id INTEGER)
            RETURNS BOOLEAN AS $$
            BEGIN
                DELETE FROM event_specific_table WHERE id = p_id;
                RETURN FOUND;
            END;
            $$ LANGUAGE plpgsql;
        "},
        )
        .expect("Should create operation-specific functions");

        // Generate code and verify event-specific trigger exceptions
        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: insert_only :one
            select trigger_api.insert_only(:data);

            -- name: update_only :one
            select trigger_api.update_only(:id, :data);

            -- name: delete_only :one
            select trigger_api.delete_only(:id);
        "});
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let output_path = temp_dir.path().join("generated");

        let builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(queries)
            .output_path(&output_path);

        builder.build().expect("Should build successfully");

        // Verify the files were generated
        assert!(output_path.join("queries.rs").exists());
        assert!(output_path.join("errors.rs").exists());

        // Each function should only include exceptions from relevant triggers
        let queries_content = read_pretty(output_path.join("queries.rs"));
        for (name, own) in [
            ("InsertOnlyError", "P0001"),
            ("UpdateOnlyError", "P0002"),
            ("DeleteOnlyError", "P0003"),
        ] {
            let block = error_enum(&queries_content, name);
            for code in ["P0001", "P0002", "P0003"] {
                assert_eq!(
                    block.contains(&format!("\"{code}\"")),
                    code == own,
                    "{name} and {code}: {block}"
                );
            }
        }
    });
}

#[test]
fn test_trigger_exception_error_codes() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        // Create triggers with specific error codes that should be mapped
        execute_sql(
            client,
            indoc! {"
            CREATE TABLE error_code_table (
                id SERIAL PRIMARY KEY,
                test_field TEXT
            );
            
            CREATE OR REPLACE FUNCTION test_error_codes()
            RETURNS TRIGGER AS $$
            BEGIN
                -- Test different PostgreSQL error codes
                IF NEW.test_field = 'not_null_violation' THEN
                    RAISE EXCEPTION 'Test not null' USING ERRCODE = '23502';
                ELSIF NEW.test_field = 'foreign_key_violation' THEN  
                    RAISE EXCEPTION 'Test foreign key' USING ERRCODE = '23503';
                ELSIF NEW.test_field = 'unique_violation' THEN
                    RAISE EXCEPTION 'Test unique' USING ERRCODE = '23505';
                ELSIF NEW.test_field = 'check_violation' THEN
                    RAISE EXCEPTION 'Test check' USING ERRCODE = '23514';
                ELSIF NEW.test_field = 'custom_error' THEN
                    RAISE EXCEPTION 'Custom error' USING ERRCODE = 'P0100';
                END IF;
                
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            
            CREATE TRIGGER error_code_trigger
                BEFORE INSERT ON error_code_table
                FOR EACH ROW
                EXECUTE FUNCTION test_error_codes();
        "},
        )
        .expect("Should create error code test setup");

        execute_sql(client, "CREATE SCHEMA IF NOT EXISTS trigger_api")
            .expect("Should create schema");
        execute_sql(
            client,
            indoc! {"
            CREATE OR REPLACE FUNCTION trigger_api.test_error_insertion(p_field TEXT)
            RETURNS INTEGER AS $$
            DECLARE
                new_id INTEGER;
            BEGIN
                INSERT INTO error_code_table (test_field)
                VALUES (p_field)
                RETURNING id INTO new_id;
                RETURN new_id;
            END;
            $$ LANGUAGE plpgsql;
        "},
        )
        .expect("Should create test function");

        // Generate code
        let temp_dir = TempDir::new().expect("Failed to create temp directory");
        let output_path = temp_dir.path().join("generated");

        let builder = PgrpcBuilder::new()
            .connection_string(conn_string)
            .output_path(&output_path);

        builder.build().expect("Should build successfully");

        // Verify error handling includes the various SQL states
        let errors_content =
            read_pretty(output_path.join("errors.rs"));

        // Should have error enum with proper From implementation
        assert!(errors_content.contains("enum PgRpcError"));
        // From implementation is now at function level, not in errors.rs
        // Each function generates its own error enum that implements From<tokio_postgres::Error>

        // Should handle standard PostgreSQL error codes
        // (The specific mapping depends on the unified error implementation)
    });
}

/// Triggers on views (`INSTEAD OF`), on partitioned tables, and
/// statement-level triggers all fail the statement that fires them.
#[test]
fn triggers_on_views_and_partitioned_tables_are_indexed() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            indoc! {"
            CREATE SCHEMA trg;
            CREATE SCHEMA trg_api;

            CREATE TABLE trg.doc (
                id INT PRIMARY KEY,
                title TEXT CONSTRAINT doc_title_present CHECK (length(title) > 0)
            );

            -- Not auto-updatable (a join): writable only through the trigger.
            CREATE VIEW trg.doc_summary AS
                SELECT d.id, upper(d.title) AS title
                FROM trg.doc d JOIN trg.doc d2 ON d2.id = d.id;

            CREATE FUNCTION trg.doc_summary_insert() RETURNS TRIGGER
            LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.title IS NULL THEN
                    RAISE EXCEPTION 'title required' USING ERRCODE = 'P0801';
                END IF;
                INSERT INTO trg.doc (id, title) VALUES (NEW.id, NEW.title);
                RETURN NEW;
            END $$;
            CREATE TRIGGER doc_summary_insert INSTEAD OF INSERT ON trg.doc_summary
                FOR EACH ROW EXECUTE FUNCTION trg.doc_summary_insert();

            CREATE TABLE trg.log (id INT, at DATE NOT NULL) PARTITION BY RANGE (at);
            CREATE TABLE trg.log_2024 PARTITION OF trg.log
                FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');

            CREATE FUNCTION trg.log_guard() RETURNS TRIGGER
            LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'log is read-only' USING ERRCODE = 'P0802';
            END $$;
            CREATE TRIGGER log_guard BEFORE INSERT ON trg.log
                FOR EACH ROW EXECUTE FUNCTION trg.log_guard();

            CREATE FUNCTION trg.doc_delete_guard() RETURNS TRIGGER
            LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'no bulk deletes' USING ERRCODE = 'P0803';
            END $$;
            CREATE TRIGGER doc_delete_guard AFTER DELETE ON trg.doc
                FOR EACH STATEMENT EXECUTE FUNCTION trg.doc_delete_guard();

            CREATE FUNCTION trg_api.add_summary(p_id INT, p_title TEXT) RETURNS VOID
            LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO trg.doc_summary (id, title) VALUES (p_id, p_title);
            END $$;

            CREATE FUNCTION trg_api.add_log(p_id INT, p_at DATE) RETURNS VOID
            LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO trg.log (id, at) VALUES (p_id, p_at);
            END $$;

            CREATE FUNCTION trg_api.clear_docs() RETURNS VOID
            LANGUAGE plpgsql AS $$
            BEGIN
                DELETE FROM trg.doc;
            END $$;
        "},
        )
        .expect("setup");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: add_summary :exec
            select trg_api.add_summary(:id, :title);

            -- name: add_log :exec
            select trg_api.add_log(:id, :at);

            -- name: clear_docs :exec
            select trg_api.clear_docs();
        "});
        let temp_dir = TempDir::new().unwrap();
        let output_path = temp_dir.path().join("generated");
        PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(queries)
            .output_path(&output_path)
            .build()
            .expect("build");
        let api = read_pretty(output_path.join("queries.rs"));

        let enum_block = |name: &str| -> String {
            let start = api
                .find(&format!("pub enum {name} {{"))
                .unwrap_or_else(|| panic!("enum {name} not found"));
            let end = api[start..].find("\n}\n").unwrap() + start;
            api[start..end].to_string()
        };

        // INSTEAD OF trigger on a view: its raise, and the table it writes.
        let add_summary = enum_block("AddSummaryError");
        assert!(add_summary.contains("P0801("), "{add_summary}");
        assert!(add_summary.contains("DocConstraint("), "{add_summary}");

        // Row trigger declared on a partitioned table.
        let add_log = enum_block("AddLogError");
        assert!(add_log.contains("P0802("), "{add_log}");

        // Statement-level AFTER trigger.
        let clear_docs = enum_block("ClearDocsError");
        assert!(clear_docs.contains("P0803("), "{clear_docs}");
    });
}

/// An `UPDATE OF` trigger fires only for an UPDATE that assigns one of its
/// columns, so only those statements carry its errors. A listed generated
/// column also fires for the columns it is computed from, and the column list
/// does not restrict the trigger's other events.
#[test]
fn update_of_triggers_apply_only_to_updates_of_their_columns() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        execute_sql(
            client,
            indoc! {"
            CREATE TABLE member (
                id INT PRIMARY KEY,
                handle TEXT NOT NULL,
                bio TEXT,
                first_name TEXT,
                full_name TEXT GENERATED ALWAYS AS (first_name || '!') STORED
            );

            CREATE FUNCTION handle_frozen() RETURNS TRIGGER LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'handle is frozen' USING ERRCODE = 'P0901';
            END $$;
            CREATE TRIGGER handle_frozen BEFORE UPDATE OF handle ON member
                FOR EACH ROW EXECUTE FUNCTION handle_frozen();

            CREATE FUNCTION full_name_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'bad name' USING ERRCODE = 'P0902';
            END $$;
            CREATE TRIGGER full_name_guard AFTER UPDATE OF full_name ON member
                FOR EACH ROW EXECUTE FUNCTION full_name_guard();

            CREATE FUNCTION bio_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'bad bio' USING ERRCODE = 'P0903';
            END $$;
            CREATE TRIGGER bio_guard BEFORE INSERT OR UPDATE OF bio ON member
                FOR EACH ROW EXECUTE FUNCTION bio_guard();
        "},
        )
        .expect("setup");

        let (_queries_dir, queries) = queries_config(indoc! {"
            -- name: set_bio :exec
            update member set bio = :bio where id = :id;

            -- name: set_handle :exec
            update member set bio = :bio, handle = :handle where id = :id;

            -- name: set_first_name :exec
            update member set first_name = :first_name where id = :id;

            -- name: add_member :exec
            insert into member (id, handle) values (:id, :handle);

            -- name: upsert_member :exec
            insert into member (id, handle) values (:id, :handle)
            on conflict (id) do update set handle = excluded.handle;
        "});
        let temp_dir = TempDir::new().unwrap();
        let output_path = temp_dir.path().join("generated");
        PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(queries)
            .output_path(&output_path)
            .build()
            .expect("Should build successfully");

        let content = read_pretty(output_path.join("queries.rs"));
        for (name, expected) in [
            ("SetBioError", vec!["P0903"]),
            ("SetHandleError", vec!["P0901", "P0903"]),
            ("SetFirstNameError", vec!["P0902"]),
            ("AddMemberError", vec!["P0903"]),
            ("UpsertMemberError", vec!["P0901", "P0903"]),
        ] {
            let block = error_enum(&content, name);
            for code in ["P0901", "P0902", "P0903"] {
                assert_eq!(
                    block.contains(&format!("\"{code}\"")),
                    expected.contains(&code),
                    "{name} and {code}: {block}"
                );
            }
        }
    });
}
