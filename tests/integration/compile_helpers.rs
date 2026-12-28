use indoc::indoc;
use std::path::Path;
use std::process::{Command, Output};
use tempfile::TempDir;

/// Prettify raw `quote!` output so substring assertions can match the
/// human-readable form (e.g. `impl<'a>` instead of `impl < 'a >`).
///
/// Falls back to the original source on parse error, since some test inputs
/// deliberately exercise partial fragments that aren't standalone files.
pub fn prettify(source: &str) -> String {
    match syn::parse_file(source) {
        Ok(file) => prettyplease::unparse(&file),
        Err(_) => source.to_string(),
    }
}

/// Read a generated source file and return it prettified.
///
/// Panics if the file is missing, matching the `.expect("Should read ...")` pattern
/// the older tests use. Returns an empty string is *not* desired here; a missing
/// generated file always indicates a real test failure.
pub fn read_pretty(path: impl AsRef<Path>) -> String {
    let path = path.as_ref();
    let raw = crate::integration::read_generated(path)
        .unwrap_or_else(|e| panic!("Failed to read generated file {}: {}", path.display(), e));
    prettify(&raw)
}

/// Create a minimal Cargo project for testing generated code
pub fn create_test_cargo_project(conn_string: &str) -> TempDir {
    create_test_cargo_project_with(conn_string, |builder| builder)
}

/// Like [`create_test_cargo_project`], but the caller finishes configuring the
/// builder (schemas, errors config, queries, …).
pub fn create_test_cargo_project_with(
    conn_string: &str,
    configure: impl FnOnce(pgrpc::PgrpcBuilder) -> pgrpc::PgrpcBuilder,
) -> TempDir {
    create_test_cargo_project_reporting(conn_string, configure).0
}

/// Like [`create_test_cargo_project_with`], also returning what the run
/// reported.
pub fn create_test_cargo_project_reporting(
    conn_string: &str,
    configure: impl FnOnce(pgrpc::PgrpcBuilder) -> pgrpc::PgrpcBuilder,
) -> (TempDir, pgrpc::Diagnostics) {
    let temp_dir = TempDir::new().expect("Failed to create temp directory");
    let project_dir = temp_dir.path();

    // Create src directory
    let src_dir = project_dir.join("src");
    std::fs::create_dir(&src_dir).expect("Should create src directory");

    // Generate pgrpc code in a subdirectory
    let pgrpc_dir = src_dir.join("generated");
    std::fs::create_dir(&pgrpc_dir).expect("Should create generated directory");

    let builder = configure(
        pgrpc::PgrpcBuilder::new()
            .connection_string(conn_string)
            .output_path(&pgrpc_dir),
    );

    let diagnostics = builder.build().expect("Code generation should succeed");

    write_lib_rs(project_dir);

    // Create Cargo.toml with all required dependencies
    let cargo_toml_content = indoc! {r#"
        [package]
        name = "test-project"
        version = "0.1.0"
        edition = "2021"
        
        [dependencies]
        tokio-postgres = { version = "0.7", features = ["with-serde_json-1", "with-time-0_3"] }
        postgres-types = { version = "0.2", features = ["derive"] }
        serde = { version = "1.0", features = ["derive"] }
        serde_json = "1.0"
        time = { version = "0.3", features = ["serde", "macros", "formatting", "parsing"] }
        thiserror = "2"
        deadpool-postgres = "0.14"
        tokio = { version = "1.0", features = ["full"] }
        postgis-butmaintained = "0.12"
        rust_decimal = { version = "1", features = ["db-tokio-postgres"] }
        tracing = "0.1"
        uuid = { version = "1", features = ["serde", "v4"] }
        derive_more = { version = "2", features = ["full"] }
        
    "#};
    std::fs::write(project_dir.join("Cargo.toml"), cargo_toml_content)
        .expect("Should write Cargo.toml");

    (temp_dir, diagnostics)
}

/// Write `src/lib.rs` so that it re-exports every generated module.
fn write_lib_rs(project_dir: &Path) {
    let src_dir = project_dir.join("src");
    let pgrpc_dir = src_dir.join("generated");

    // Re-export only the schemas that actually got a file written. Hardcoding
    // `public` / `api` breaks tests whose schema list doesn't include both.
    let mut lib_rs = String::from("pub mod generated;\npub use generated::*;\n");
    if pgrpc_dir.join("errors.rs").exists() {
        lib_rs.push_str("pub use generated::errors::PgRpcError;\n");
    }
    let mut stems: Vec<String> = std::fs::read_dir(&pgrpc_dir)
        .expect("read generated dir")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.extension().and_then(|e| e.to_str()) == Some("rs"))
        .filter_map(|path| path.file_stem().and_then(|s| s.to_str()).map(String::from))
        .collect();
    stems.sort();
    for stem in stems {
        // `mod.rs` is the umbrella; `errors` is already handled above;
        // `composite` and `schema_cache` are shared helpers with generic
        // names (`read`, `write`, `clear`) that have no business in the
        // crate root.
        if matches!(stem.as_str(), "mod" | "errors" | "composite" | "schema_cache") {
            continue;
        }
        lib_rs.push_str(&format!(
            "#[allow(unused_imports)] pub use generated::{}::*;\n",
            stem
        ));
    }
    std::fs::write(src_dir.join("lib.rs"), lib_rs).expect("Should write lib.rs");
}

/// Run code generation again for a project made by
/// [`create_test_cargo_project_with`] (say, after writing query files into
/// it) and refresh `lib.rs` so newly generated modules are re-exported.
pub fn regenerate_test_cargo_project(
    project_dir: &Path,
    conn_string: &str,
    configure: impl FnOnce(pgrpc::PgrpcBuilder) -> pgrpc::PgrpcBuilder,
) {
    configure(
        pgrpc::PgrpcBuilder::new()
            .connection_string(conn_string)
            .output_path(project_dir.join("src/generated")),
    )
    .build()
    .expect("Code generation should succeed");
    write_lib_rs(project_dir);
}

/// Add a test binary to the project
pub fn add_test_binary(project_dir: &Path, test_name: &str, test_code: &str) {
    let src_dir = project_dir.join("src");
    let test_file = src_dir.join(format!("{}.rs", test_name));
    std::fs::write(&test_file, test_code).unwrap_or_else(|_| panic!("Should write {}.rs", test_name));

    // Update Cargo.toml to include the new binary
    let cargo_toml_path = project_dir.join("Cargo.toml");
    let mut cargo_content =
        crate::integration::read_generated(&cargo_toml_path).expect("Should read Cargo.toml");

    cargo_content.push_str(&format!(
        r#"
[[bin]]
name = "{}"
path = "src/{}.rs"
"#,
        test_name, test_name
    ));

    std::fs::write(cargo_toml_path, cargo_content).expect("Should update Cargo.toml");
}

/// Compile the test project
pub fn compile_project(project_dir: &Path) -> Output {
    Command::new("cargo")
        .arg("check")
        .current_dir(project_dir)
        .output()
        .expect("Should run cargo check")
}

/// Compile and run a specific binary in the test project
pub fn compile_and_run(project_dir: &Path, binary_name: &str) -> Output {
    compile_and_run_with_args(project_dir, binary_name, &[])
}

/// Compile and run a specific binary in the test project with arguments
pub fn compile_and_run_with_args(project_dir: &Path, binary_name: &str, args: &[&str]) -> Output {
    // First compile
    let compile_output = Command::new("cargo")
        .arg("build")
        .arg("--bin")
        .arg(binary_name)
        .current_dir(project_dir)
        .output()
        .expect("Should run cargo build");

    if !compile_output.status.success() {
        return compile_output;
    }

    // Then run with arguments
    let mut cmd = Command::new("cargo");
    cmd.arg("run").arg("--bin").arg(binary_name).arg("--");

    for arg in args {
        cmd.arg(arg);
    }

    cmd.current_dir(project_dir)
        .output()
        .expect("Should run binary")
}

/// Helper to print command output for debugging
pub fn print_output(output: &Output) {
    if !output.status.success() {
        eprintln!("Command failed with status: {:?}", output.status);
        eprintln!("STDOUT:\n{}", String::from_utf8_lossy(&output.stdout));
        eprintln!("STDERR:\n{}", String::from_utf8_lossy(&output.stderr));
    }
}

/// Assert that compilation succeeded
pub fn assert_compilation_success(output: Output) {
    if !output.status.success() {
        print_output(&output);
        panic!("Compilation failed");
    }
}

/// Assert that execution succeeded and optionally check output
pub fn assert_execution_success(output: Output, expected_output: Option<&str>) {
    if !output.status.success() {
        print_output(&output);
        panic!("Execution failed");
    }

    if let Some(expected) = expected_output {
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(expected),
            "Expected output '{}' not found in:\n{}",
            expected,
            stdout
        );
    }
}
