//! Error analysis follows calls into helper functions, including helpers in
//! schemas that are indexed for analysis but not generated.

use super::*;
use crate::integration::compile_helpers::read_pretty;
use indoc::indoc;
use pgrpc::*;
use tempfile::TempDir;

fn setup(client: &mut Client) -> Result<(), postgres::Error> {
    execute_sql(
        client,
        indoc! {"
        -- `helpers` is NOT in the codegen schema list.
        CREATE SCHEMA helpers;

        CREATE TABLE helpers.widget (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            qty INT CONSTRAINT widget_qty_positive CHECK (qty >= 0)
        );

        CREATE FUNCTION helpers.insert_widget(p_name TEXT, p_qty INT) RETURNS INT
        LANGUAGE plpgsql AS $$
        DECLARE v_id INT;
        BEGIN
            INSERT INTO helpers.widget (name, qty) VALUES (p_name, p_qty) RETURNING id INTO v_id;
            IF p_qty > 100 THEN
                RAISE EXCEPTION 'too many' USING ERRCODE = 'P0404';
            END IF;
            RETURN v_id;
        END $$;

        -- Called by no query: what it raises is nobody's to handle.
        CREATE FUNCTION helpers.never_called() RETURNS VOID
        LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'unused' USING ERRCODE = 'P0777'; END $$;

        -- SQL-language helper one level deeper.
        CREATE FUNCTION helpers.deep(p_name TEXT) RETURNS INT
        LANGUAGE sql AS $$ SELECT helpers.insert_widget(p_name, 1) $$;

        -- Generic raise helper: the ERRCODE is a parameter, so nothing static
        -- can be said about what it raises.
        CREATE FUNCTION helpers.dynamic_raise(p_code TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'dynamic' USING ERRCODE = p_code;
        END $$;

        -- A table referencing widget with RESTRICT: deleting a widget that
        -- is logged fails on widget_log's foreign key, reported on widget_log.
        CREATE TABLE helpers.widget_log (
            id SERIAL PRIMARY KEY,
            widget_id INT NOT NULL REFERENCES helpers.widget(id) ON DELETE RESTRICT,
            note TEXT
        );

        -- A trigger whose body calls a helper that raises.
        CREATE FUNCTION helpers.check_note(p_note TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            IF p_note = '' THEN
                RAISE EXCEPTION 'empty note' USING ERRCODE = 'P0405';
            END IF;
        END $$;

        CREATE FUNCTION helpers.widget_log_guard() RETURNS TRIGGER
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM helpers.check_note(NEW.note);
            RETURN NEW;
        END $$;

        CREATE TRIGGER widget_log_guard BEFORE INSERT ON helpers.widget_log
            FOR EACH ROW EXECUTE FUNCTION helpers.widget_log_guard();

        -- A trigger that writes another table, which has a raising trigger
        -- and a constraint of its own: both reach whoever writes widget_log.
        CREATE TABLE helpers.widget_audit (
            id SERIAL PRIMARY KEY,
            note TEXT CONSTRAINT widget_audit_note_short CHECK (length(note) < 100)
        );

        CREATE FUNCTION helpers.widget_audit_guard() RETURNS TRIGGER
        LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.note = 'forbidden' THEN
                RAISE EXCEPTION 'forbidden note' USING ERRCODE = 'P0406';
            END IF;
            RETURN NEW;
        END $$;

        CREATE TRIGGER widget_audit_guard BEFORE INSERT ON helpers.widget_audit
            FOR EACH ROW EXECUTE FUNCTION helpers.widget_audit_guard();

        CREATE FUNCTION helpers.widget_log_audit() RETURNS TRIGGER
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO helpers.widget_audit (note) VALUES (NEW.note);
            RETURN NEW;
        END $$;

        CREATE TRIGGER widget_log_audit AFTER INSERT ON helpers.widget_log
            FOR EACH ROW EXECUTE FUNCTION helpers.widget_log_audit();

        CREATE SCHEMA call_api;

        CREATE FUNCTION call_api.renumber_widget(p_id INT, p_new_id INT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE helpers.widget SET id = p_new_id WHERE id = p_id;
        END $$;

        CREATE FUNCTION call_api.rename_widget(p_id INT, p_name TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE helpers.widget SET name = p_name WHERE id = p_id;
        END $$;

        CREATE FUNCTION call_api.log_widget(p_widget_id INT, p_note TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO helpers.widget_log (widget_id, note) VALUES (p_widget_id, p_note);
        END $$;

        CREATE FUNCTION call_api.delete_widget(p_id INT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            DELETE FROM helpers.widget WHERE id = p_id;
        END $$;

        CREATE FUNCTION call_api.via_perform(p_name TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM helpers.insert_widget(p_name, 1);
        END $$;

        CREATE FUNCTION call_api.via_assign(p_name TEXT) RETURNS INT
        LANGUAGE plpgsql AS $$
        DECLARE v INT;
        BEGIN
            v := helpers.deep(p_name);
            RETURN v;
        END $$;

        CREATE FUNCTION call_api.via_dynamic(p_code TEXT) RETURNS VOID
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM helpers.dynamic_raise(p_code);
        END $$;

        CREATE FUNCTION call_api.untouched() RETURNS INT
        LANGUAGE sql AS $$ SELECT 1 $$;

        -- Mutual recursion must not hang the analysis.
        CREATE FUNCTION call_api.recursive_a(n INT) RETURNS INT
        LANGUAGE plpgsql AS $$
        BEGIN
            IF n > 0 THEN RETURN call_api.recursive_b(n - 1); END IF;
            RETURN 0;
        END $$;

        CREATE FUNCTION call_api.recursive_b(n INT) RETURNS INT
        LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM helpers.insert_widget('r', n);
            RETURN call_api.recursive_a(n);
        END $$;
    "},
    )
}

/// Pull the `enum <name> { … }` block out of a prettified file.
fn enum_block<'a>(src: &'a str, name: &str) -> &'a str {
    let start = src
        .find(&format!("pub enum {name} {{"))
        .unwrap_or_else(|| panic!("enum {name} not found"));
    let end = src[start..].find("\n}\n").unwrap() + start;
    &src[start..end]
}

#[test]
fn callee_errors_surface_on_callers() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        setup(client).expect("setup");

        // One query per `call_api` function, named after it: the function's
        // errors are those of the query that calls it.
        let temp_dir = TempDir::new().unwrap();
        let sql_path = temp_dir.path().join("queries.sql");
        std::fs::write(
            &sql_path,
            indoc! {"
                -- name: renumber_widget :exec
                select call_api.renumber_widget(:id, :new_id);

                -- name: rename_widget :exec
                select call_api.rename_widget(:id, :name);

                -- name: log_widget :exec
                select call_api.log_widget(:widget_id, :note);

                -- name: delete_widget :exec
                select call_api.delete_widget(:id);

                -- name: via_perform :exec
                select call_api.via_perform(:name);

                -- name: via_assign :one
                select call_api.via_assign(:name);

                -- name: via_dynamic :exec
                select call_api.via_dynamic(:code);

                -- name: untouched :one
                select call_api.untouched();

                -- name: recursive_a :one
                select call_api.recursive_a(:n);

                -- name: recursive_b :one
                select call_api.recursive_b(:n);
            "},
        )
        .unwrap();

        let output_path = temp_dir.path().join("generated");
        PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(pgrpc::QueriesConfig {
                paths: vec![sql_path.to_string_lossy().to_string()],
            })
            .output_path(&output_path)
            .build()
            .expect("build");

        // Analysis-only schema gets no file of its own.
        assert!(
            !output_path.join("helpers.rs").exists(),
            "helpers is not a codegen schema"
        );

        let api = read_pretty(output_path.join("queries.rs"));

        // One level: PERFORM helpers.insert_widget(...)
        let via_perform = enum_block(&api, "ViaPerformError");
        assert!(via_perform.contains("WidgetConstraint("), "{via_perform}");
        assert!(via_perform.contains("P0404("), "{via_perform}");

        // Two levels, through an assignment and a SQL-language helper.
        let via_assign = enum_block(&api, "ViaAssignError");
        assert!(via_assign.contains("WidgetConstraint("), "{via_assign}");
        assert!(via_assign.contains("P0404("), "{via_assign}");

        // The variant lists the callee's constraints.
        assert!(via_perform.contains("`widget_name_key`"), "unique constraint: {via_perform}");
        assert!(via_perform.contains("`widget_qty_positive`"), "check constraint: {via_perform}");

        // A helper that raises a parameterised ERRCODE adds nothing static.
        let via_dynamic = enum_block(&api, "ViaDynamicError");
        assert!(!via_dynamic.contains("PCode("), "{via_dynamic}");
        assert!(!via_dynamic.contains("P0001("), "{via_dynamic}");

        // Functions that call nothing are unchanged.
        let untouched = enum_block(&api, "UntouchedError");
        assert!(!untouched.contains("Constraint("), "{untouched}");

        // Recursion terminates and both sides see the helper's errors.
        for name in ["RecursiveAError", "RecursiveBError"] {
            let block = enum_block(&api, name);
            assert!(block.contains("WidgetConstraint("), "{name}: {block}");
            assert!(block.contains("P0404("), "{name}: {block}");
        }

        // A trigger on the written table calls a helper that raises: the
        // raise surfaces on the function that writes the table.
        let log_widget = enum_block(&api, "LogWidgetError");
        assert!(log_widget.contains("P0405("), "{log_widget}");

        // That table has a trigger that writes a second table: the second
        // table's own trigger and constraints surface on the writer too.
        assert!(log_widget.contains("P0406("), "{log_widget}");
        assert!(log_widget.contains("WidgetAuditConstraint("), "{log_widget}");

        // Changing a referenced key is blocked by the NO ACTION foreign key
        // on the referencing table; changing another column is not.
        let renumber_widget = enum_block(&api, "RenumberWidgetError");
        assert!(renumber_widget.contains("WidgetLogConstraint("), "{renumber_widget}");
        let rename_widget = enum_block(&api, "RenameWidgetError");
        assert!(!rename_widget.contains("WidgetLogConstraint("), "{rename_widget}");

        // DELETE is blocked by a RESTRICT foreign key on the referencing table,
        // and Postgres reports it on that table, so the variant is its enum.
        let delete_widget = enum_block(&api, "DeleteWidgetError");
        assert!(delete_widget.contains("WidgetLogConstraint("), "{delete_widget}");
        assert!(
            !delete_widget.contains("WidgetConstraint("),
            "a delete cannot violate the deleted table's own constraints: {delete_widget}"
        );
        assert!(delete_widget.contains("`widget_log_widget_id_fkey`"), "fk: {delete_widget}");

        // The constraint enum for the helper's table is still emitted into
        // errors.rs so the variants have something to refer to.
        let errors = read_pretty(output_path.join("errors.rs"));
        assert!(errors.contains("pub enum WidgetConstraint"), "{errors}");
        // `PgRpcError` names what a query can raise, not what every function
        // in the database can.
        assert!(errors.contains("P0404("), "{errors}");
        assert!(!errors.contains("P0777"), "{errors}");
    });
}

#[test]
fn query_files_follow_calls_too() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        setup(client).expect("setup");

        let temp_dir = TempDir::new().unwrap();
        let sql_path = temp_dir.path().join("queries.sql");
        std::fs::write(
            &sql_path,
            indoc! {"
                -- name: InsertViaHelper :one
                SELECT helpers.insert_widget(:name, :qty) AS id;

                -- name: InsertViaDeep :one
                SELECT id FROM helpers.deep(:name) AS t(id);

                -- name: RaiseDynamically :exec
                SELECT helpers.dynamic_raise(:code);

                -- name: PlainSelect :many
                SELECT id, name FROM helpers.widget;
            "},
        )
        .unwrap();

        let output_path = temp_dir.path().join("generated");
        PgrpcBuilder::new()
            .connection_string(conn_string)
            .queries_config(pgrpc::QueriesConfig {
                paths: vec![sql_path.to_string_lossy().to_string()],
            })
            .output_path(&output_path)
            .build()
            .expect("build");

        let queries = read_pretty(output_path.join("queries.rs"));

        for name in ["InsertViaHelperError", "InsertViaDeepError"] {
            let block = enum_block(&queries, name);
            assert!(block.contains("WidgetConstraint("), "{name}: {block}");
            assert!(block.contains("P0404("), "{name}: {block}");
        }
        assert!(queries.contains("`widget_name_key`"), "unique constraint");

        let dynamic = enum_block(&queries, "RaiseDynamicallyError");
        assert!(!dynamic.contains("PCode("), "{dynamic}");
        assert!(!dynamic.contains("P0001("), "{dynamic}");

        let plain = enum_block(&queries, "PlainSelectError");
        assert!(!plain.contains("Constraint("), "{plain}");
    });
}
