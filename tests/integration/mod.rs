use indoc::indoc;
use postgres::{Client, NoTls};
use std::process::Command;
use std::sync::{Mutex, Once};
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::{postgres as postgres_module, testcontainers::runners::SyncRunner};
use uuid::Uuid;

/// Docker label applied to every container started by this harness (which are also named
/// `pgrpc-test-<pid>` so they are recognisable in `docker ps`).
///
/// Used for two cleanup paths:
///   * Startup scrub — removes any containers left behind by a previous run that exited
///     abnormally (panic in `main`, SIGINT, OOM kill, etc.), i.e. whose pid is gone.
///   * `libc::atexit` hook — removes the container started by the current run, since
///     storing it in a `static` means its `Drop` never fires.
const HARNESS_LABEL: &str = "pgrpc-test-harness=1";

pub mod call_following_tests;
pub mod check_enum_tests;
pub mod check_predicate_nullability_tests;
pub mod codegen_tests;
pub mod compile_helpers;
pub mod complex_query_tests;
pub mod composite_fromsql_tests;
pub mod constraint_message_tests;
pub mod custom_error_tests;
pub mod error_tests;
pub mod field_select_nullability_tests;
pub mod function_out_params_tests;
pub mod miniswap_view_nullability_tests;
pub mod out_param_nullability_tests;
pub mod function_query_tests;
pub mod output_layout_tests;
pub mod postgis_tests;
pub mod procedure_tests;
pub mod query_tests;
pub mod schema_evolution_tests;
pub mod schema_tests;
pub mod single_field_group_tests;
pub mod sql_function_tests;
pub mod strict_domain_tests;
pub mod task_queue_tests;
pub mod trigger_tests;
pub mod array_of_composites_tests;
pub mod bulk_nullability_minimal_tests;
pub mod view_constraint_test;
pub mod view_nullability_tests;
pub mod view_query_nullability_test;
pub mod workflow_tests;
pub mod prepared_cache_bench;
pub mod constraint_scope_tests;
pub mod function_signature_tests;
pub mod group_field_dedupe_tests;
pub mod ident_sanitizer_tests;
pub mod query_runtime_tests;
pub mod run_helpers;
pub mod search_path_tests;
pub mod shared_modules_tests;
pub mod tsvector_roundtrip_tests;
pub mod type_mapping_tests;
pub mod view_optional_group_tests;

/// Global container instance that's shared across all tests
static INIT: Once = Once::new();
static CONTAINER: Mutex<Option<PostgresTestContainer>> = Mutex::new(None);

/// Wrapper around the testcontainer for easier management
pub struct PostgresTestContainer {
    _container: testcontainers_modules::testcontainers::Container<postgres_module::Postgres>,
    connection_string: String,
    host: String,
    port: u16,
}

impl PostgresTestContainer {
    fn new() -> Self {
        // testcontainers-modules' default tag is `11-alpine` (long EOL). Pin to 16
        // explicitly so the harness exercises a supported version that matches what
        // pgrpc users are likely running in production.
        let container = postgres_module::Postgres::default()
            .with_tag("16-alpine")
            .with_label("pgrpc-test-harness", "1")
            .with_container_name(format!("pgrpc-test-{}", std::process::id()))
            .start()
            .expect("Failed to start PostgreSQL container");

        let host = "127.0.0.1".to_string();
        let port = container
            .get_host_port_ipv4(5432)
            .expect("Failed to get container port");

        let connection_string = format!("postgres://postgres:postgres@{}:{}/postgres", host, port);

        Self {
            _container: container,
            connection_string,
            host,
            port,
        }
    }

    pub fn connection_string(&self) -> &str {
        &self.connection_string
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Create a new database connection to the default postgres database
    pub fn connect(&self) -> Result<Client, postgres::Error> {
        Client::connect(&self.connection_string, NoTls)
    }

    /// Create a new isolated database and return its name
    pub fn create_test_database(&self) -> Result<String, postgres::Error> {
        let db_name = format!("test_{}", Uuid::new_v4().to_string().replace('-', "_"));
        let mut admin_client = self.connect()?;
        admin_client.execute(&format!("CREATE DATABASE \"{}\"", db_name), &[])?;
        Ok(db_name)
    }

    /// Get connection string for a specific database
    pub fn database_connection_string(&self, db_name: &str) -> String {
        format!(
            "postgres://postgres:postgres@{}:{}/{}",
            self.host, self.port, db_name
        )
    }

    /// Connect to a specific database
    pub fn connect_to_database(&self, db_name: &str) -> Result<Client, postgres::Error> {
        let conn_string = self.database_connection_string(db_name);
        Client::connect(&conn_string, NoTls)
    }
}

/// Remove harness containers (named `pgrpc-test-<pid>`, tagged [`HARNESS_LABEL`]) together
/// with their anonymous data volumes (`-v`); without that flag each removed container
/// strands a volume.
///
/// Only containers selected by `should_remove(owner_pid)` are touched, so a test run in
/// another checkout keeps its database.
///
/// Idempotent and best-effort: failures (Docker not running, no matches, etc.) are
/// silently ignored. The caller never needs to care whether anything was actually removed.
fn scrub_labeled_containers(should_remove: impl Fn(u32) -> bool) {
    // One container name per line, or nothing.
    let list = match Command::new("docker")
        .args([
            "ps",
            "-a",
            "--filter",
            &format!("label={}", HARNESS_LABEL),
            "--format",
            "{{.Names}}",
        ])
        .output()
    {
        Ok(o) if o.status.success() => o.stdout,
        _ => return,
    };
    let names: Vec<&str> = std::str::from_utf8(&list)
        .unwrap_or("")
        .split_whitespace()
        .filter(|name| {
            name.strip_prefix("pgrpc-test-")
                .and_then(|pid| pid.parse::<u32>().ok())
                // A container we can't attribute to a process is treated as stale.
                .is_none_or(&should_remove)
        })
        .collect();
    if names.is_empty() {
        return;
    }
    let _ = Command::new("docker")
        .args(["rm", "-f", "-v"])
        .args(&names)
        .output();
}

/// True if a process with this pid exists (signal 0 probes without delivering).
fn process_is_alive(pid: u32) -> bool {
    // SAFETY: `kill` with signal 0 has no effect beyond the existence check.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

/// `atexit` callback. Runs on normal process termination (`main` returns, `exit()` is
/// called, all `#[test]`s finish). Will not run on SIGKILL or `std::process::abort` —
/// the startup scrub catches those cases on the next run.
extern "C" fn cleanup_on_exit() {
    let own_pid = std::process::id();
    scrub_labeled_containers(|pid| pid == own_pid);
}

/// Get the shared test container instance.
///
/// On first call, registers an `atexit` cleanup hook (so the container is removed when
/// the test binary exits normally — `static` storage means `Drop` never runs on its own)
/// and scrubs any containers left over from a prior abnormal exit.
pub fn get_test_container() -> &'static PostgresTestContainer {
    INIT.call_once(|| {
        // Sweep up anything left over from a previous run that didn't shut down cleanly.
        // Containers whose owning test process is still running belong to a concurrent
        // run and are left alone.
        scrub_labeled_containers(|pid| !process_is_alive(pid));

        // SAFETY: `libc::atexit` only requires the callback to be a valid `extern "C" fn`,
        // which it is. The callback runs without any Rust runtime invariants to preserve.
        unsafe {
            libc::atexit(cleanup_on_exit);
        }

        let container = PostgresTestContainer::new();
        let mut guard = CONTAINER.lock().unwrap();
        *guard = Some(container);
    });

    // Safety: After INIT.call_once(), we know the container is initialized
    unsafe {
        let guard = CONTAINER.lock().unwrap();
        std::mem::transmute(guard.as_ref().unwrap())
    }
}

/// Read a file as `std::fs::read_to_string` does, with every
/// `include!("...")` line replaced by the file it names. A generated module is
/// a module file plus one file per type, function or query; this gives tests
/// the module as one piece of source to make assertions about.
pub fn read_generated(path: impl AsRef<std::path::Path>) -> std::io::Result<String> {
    let path = path.as_ref();
    let source = std::fs::read_to_string(path)?;
    let dir = path.parent().unwrap_or(std::path::Path::new("."));
    let mut out = String::with_capacity(source.len());
    for line in source.lines() {
        let included = line
            .strip_prefix("include!(\"")
            .and_then(|rest| rest.strip_suffix("\");"));
        match included {
            Some(file) => out.push_str(&std::fs::read_to_string(dir.join(file))?),
            None => out.push_str(line),
        }
        out.push('\n');
    }
    Ok(out)
}

/// Execute SQL statements from a string
pub fn execute_sql(client: &mut Client, sql: &str) -> Result<(), postgres::Error> {
    // For complex SQL with dollar-quoted strings, execute as one block
    let trimmed = sql.trim();
    if !trimmed.is_empty() {
        client.batch_execute(trimmed)?;
    }
    Ok(())
}

/// Load and execute all schema files in order
pub fn setup_test_schema(client: &mut Client) -> Result<(), postgres::Error> {
    // Execute init script - create extension if not exists
    let init_sql =
        std::fs::read_to_string("schema/00_init.sql").expect("Failed to read init SQL file");
    execute_sql(client, &init_sql)?;

    // Create the role enum type manually to avoid conflicts
    let _ = execute_sql(client, "CREATE TYPE role AS ENUM ('admin', 'user')");

    // Execute table scripts - account.sql has table definitions
    let account_sql = std::fs::read_to_string("schema/01_tables/01_account.sql")
        .expect("Failed to read account SQL file");
    // Skip the first line (CREATE TYPE) as we already handled it
    let lines: Vec<&str> = account_sql.lines().collect();
    let table_sql = lines[1..].join("\n");
    execute_sql(client, &table_sql)?;

    // Create a proper post table for testing
    let post_table_sql = indoc! {"
        CREATE TABLE post (
            post_id SERIAL PRIMARY KEY,
            account_id INT NOT NULL REFERENCES account(account_id),
            title TEXT NOT NULL,
            content TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT post_title_length CHECK (length(title) > 0)
        );

        CREATE VIEW post_with_author AS (
            SELECT post.*, row(account.*)::account as author 
            FROM post
            LEFT JOIN account USING (account_id)
        );

        COMMENT ON COLUMN post_with_author.author IS '@pgrpc_not_null';
    "};
    execute_sql(client, post_table_sql)?;

    // Execute API scripts
    let api_sql =
        std::fs::read_to_string("schema/02_api/01_api.sql").expect("Failed to read API SQL file");
    execute_sql(client, &api_sql)?;

    Ok(())
}

/// Create a test database connection with isolated database
pub fn with_isolated_database<F, R>(test_fn: F) -> R
where
    F: FnOnce(&mut Client) -> R,
{
    let container = get_test_container();

    // Create a new isolated database for this test
    let db_name = container
        .create_test_database()
        .expect("Failed to create test database");

    // Connect to the isolated database
    let mut client = container
        .connect_to_database(&db_name)
        .expect("Failed to connect to test database");

    // Set up the schema in the fresh database
    setup_test_schema(&mut client).expect("Failed to setup test schema");

    // Run the test
    

    // Note: Database will be cleaned up when container shuts down
    // No explicit cleanup needed since each test gets its own database

    test_fn(&mut client)
}

/// Create a test database connection with isolated database and provide container access
pub fn with_isolated_database_and_container<F, R>(test_fn: F) -> R
where
    F: FnOnce(&mut Client, &PostgresTestContainer, &str) -> R,
{
    let container = get_test_container();

    // Create a new isolated database for this test
    let db_name = container
        .create_test_database()
        .expect("Failed to create test database");

    // Connect to the isolated database
    let mut client = container
        .connect_to_database(&db_name)
        .expect("Failed to connect to test database");

    // Set up the schema in the fresh database
    setup_test_schema(&mut client).expect("Failed to setup test schema");

    // Run the test with access to client, container, and connection string
    

    test_fn(
        &mut client,
        container,
        &container.database_connection_string(&db_name),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_container_setup() {
        let container = get_test_container();
        let mut client = container.connect().expect("Should connect to database");

        // Test basic connectivity
        let rows = client
            .query("SELECT 1 as test_value", &[])
            .expect("Should execute basic query");

        assert_eq!(rows.len(), 1);
        let test_value: i32 = rows[0].get("test_value");
        assert_eq!(test_value, 1);
    }

    #[test]
    fn test_schema_setup() {
        with_isolated_database(|client| {
            // Test that our schema setup worked
            let rows = client.query(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'", 
                &[]
            ).expect("Should query information_schema");

            let table_names: Vec<String> = rows
                .iter()
                .map(|row| row.get::<_, String>("table_name"))
                .collect();

            // Should have our test tables
            assert!(table_names.contains(&"account".to_string()));
            assert!(table_names.contains(&"login_details".to_string()));
            assert!(table_names.contains(&"post".to_string()));
        });
    }

    #[test]
    fn test_api_schema_setup() {
        with_isolated_database(|client| {
            // Test that API functions exist
            let rows = client.query(
                "SELECT routine_name FROM information_schema.routines WHERE routine_schema = 'api'",
                &[]
            ).expect("Should query routines");

            let function_names: Vec<String> = rows
                .iter()
                .map(|row| row.get::<_, String>("routine_name"))
                .collect();

            assert!(function_names.contains(&"get_account_by_email".to_string()));
        });
    }
}
