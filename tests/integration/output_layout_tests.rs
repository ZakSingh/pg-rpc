use super::*;
use crate::integration::compile_helpers::*;
use std::path::Path;

fn setup(client: &mut Client) {
    client
        .batch_execute(
            r#"
            CREATE TYPE public.gadget_kind AS ENUM ('small', 'large');
            CREATE TABLE public.gadget (
                id   int PRIMARY KEY,
                name text NOT NULL,
                kind public.gadget_kind NOT NULL
            );
            "#,
        )
        .unwrap();
}

const MAIN_QUERIES: &str = "\
-- name: gadget_name :opt
select name from public.gadget where id = :id;

-- name: rename_gadget
update public.gadget set name = :name where id = :id;
";

/// `gadget_kind` appears in no function and in no query of the main output.
const TARGET_QUERIES: &str = "\
-- name: gadget_kind_of :opt
select kind from public.gadget where id = :id;
";

/// A project whose main output holds `MAIN_QUERIES` and whose `src/owned`
/// holds `TARGET_QUERIES`, as a query target would in a downstream crate.
fn generate(project: &Path, conn_string: &str, main_queries: &str) {
    let sql = project.join("sql");
    std::fs::create_dir_all(sql.join("owned")).unwrap();
    std::fs::write(sql.join("main.sql"), main_queries).unwrap();
    std::fs::write(sql.join("owned/owned.sql"), TARGET_QUERIES).unwrap();
    regenerate_test_cargo_project(project, conn_string, |builder| {
        builder
            // Matches the target's file too: the target takes it.
            .query_path(sql.join("**/*.sql").to_string_lossy())
            .query_target(
                [sql.join("owned/*.sql").to_string_lossy()],
                project.join("src/owned").to_string_lossy(),
                "crate::generated",
            )
    });
}

#[test]
fn each_object_gets_a_file_and_removed_ones_lose_theirs() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        setup(client);
        let project = create_test_cargo_project(conn_string);
        generate(project.path(), conn_string, MAIN_QUERIES);
        let generated = project.path().join("src/generated");

        let module = std::fs::read_to_string(generated.join("queries.rs")).unwrap();
        assert!(module.contains("include!(\"queries/gadget_name.rs\");"), "{module}");
        assert!(module.contains("include!(\"queries/rename_gadget.rs\");"), "{module}");
        assert!(!module.contains("pub async fn"), "functions belong in the unit files: {module}");
        let unit = std::fs::read_to_string(generated.join("queries/gadget_name.rs")).unwrap();
        assert!(unit.contains("pub struct GadgetName"), "{unit}");
        assert!(!unit.contains("rename_gadget"), "{unit}");
        assert!(generated.join("public/gadget_kind.rs").exists());

        // An unrelated file in the unit directory is not pgrpc's to delete.
        std::fs::write(generated.join("queries/notes.txt"), "keep").unwrap();
        let before = std::fs::metadata(generated.join("queries/gadget_name.rs"))
            .unwrap()
            .modified()
            .unwrap();

        // A module left by an earlier run (a schema since dropped) goes, with
        // its units; a file that only sits next to the output stays.
        std::fs::create_dir(generated.join("gone")).unwrap();
        std::fs::write(generated.join("gone.rs"), "#![allow(dead_code)]\ninclude!(\"gone/thing.rs\");\n").unwrap();
        std::fs::write(generated.join("gone/thing.rs"), "pub struct Thing;\n").unwrap();
        std::fs::write(generated.join("mine.rs"), "pub struct Mine;\n").unwrap();

        let without_rename = MAIN_QUERIES.split("-- name: rename_gadget").next().unwrap();
        generate(project.path(), conn_string, without_rename);

        assert!(!generated.join("gone.rs").exists());
        assert!(!generated.join("gone").exists());
        assert!(generated.join("mine.rs").exists());

        assert!(!generated.join("queries/rename_gadget.rs").exists());
        assert!(generated.join("queries/notes.txt").exists());
        let module = std::fs::read_to_string(generated.join("queries.rs")).unwrap();
        assert!(!module.contains("rename_gadget"), "{module}");
        // The query that did not change was not rewritten.
        let after = std::fs::metadata(generated.join("queries/gadget_name.rs"))
            .unwrap()
            .modified()
            .unwrap();
        assert_eq!(before, after);
    });
}

#[test]
fn query_target_is_generated_apart_and_compiles_against_the_main_output() {
    with_isolated_database_and_container(|client, _container, conn_string| {
        setup(client);
        let project = create_test_cargo_project(conn_string);
        generate(project.path(), conn_string, MAIN_QUERIES);
        let src = project.path().join("src");

        let main = crate::integration::read_generated(src.join("generated/queries.rs")).unwrap();
        assert!(main.contains("pub struct GadgetName"), "{main}");
        assert!(!main.contains("gadget_kind_of"), "{main}");

        let target =
            crate::integration::read_generated(src.join("owned/queries.rs")).unwrap();
        assert!(target.contains("pub struct GadgetKindOf"), "{target}");
        assert!(!target.contains("pub struct GadgetName"), "{target}");

        let mod_file = std::fs::read_to_string(src.join("owned/mod.rs")).unwrap();
        assert!(mod_file.contains("use crate::generated::errors;"), "{mod_file}");
        assert!(mod_file.contains("use crate::generated::public;"), "{mod_file}");
        assert!(!mod_file.contains("generated::queries"), "{mod_file}");
        assert!(mod_file.contains("pub mod queries;"), "{mod_file}");

        // The enum only the target's query returns is in the main output.
        assert!(src.join("generated/public/gadget_kind.rs").exists());

        let mut lib_rs = std::fs::read_to_string(src.join("lib.rs")).unwrap();
        lib_rs.push_str("pub mod owned;\n");
        std::fs::write(src.join("lib.rs"), lib_rs).unwrap();
        assert_compilation_success(compile_project(project.path()));
    });
}
