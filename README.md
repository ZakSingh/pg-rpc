# PgRPC

PgRPC generates type-safe Rust bindings for a PostgreSQL database: a Rust type for every
type, view and domain you use, and a Rust struct for every query in your SQL query
files: its fields are the query's parameters, and `exec` runs it. A query may be a single
call of a database function, and then it takes that function's errors, types and
nullability with it.

## Installation

pgrpc is a library: a small binary of your own (or a build script) configures a
`PgrpcBuilder` and runs it.

```toml
[dependencies]
pgrpc = { git = "https://github.com/ZakSingh/pg-rpc.git" }
```

## Usage

```rust
use pgrpc::PgrpcBuilder;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    PgrpcBuilder::new()
        .connection_string("postgres://postgres:postgres@localhost:5432/mydb")
        .query_path("sql/queries/**/*.sql")
        .type_mapping("ltree", "String")
        .exception("P0001", "Custom application error")
        .enable_task_queue("tasks")
        .output_path("src/generated")
        .build()?;
    Ok(())
}
```

This will create a module per schema for its types, and a `queries` module, with a file
for each type and query:
```
src/generated/
├── mod.rs
├── public.rs          # imports, then one include! per file below
├── public/
│   ├── account.rs
│   └── ...
├── queries.rs
├── queries/
│   ├── create_account.rs
│   └── ...
└── ...
```

Each directory belongs to pgrpc: a `.rs` file in one that the current run did not
produce (its type or query was removed or renamed) is deleted. Ignore or commit the
whole output directory, not just `*.rs` at its top level.

### Using Generated Code

```rust
mod generated;
use generated::queries;

// `-- name: account_by_email :opt` in a query file
let account = queries::AccountByEmail { email }.exec(&client).await?;
```

### Rebuild times

The generated code is usually the largest thing in the crate that holds it, and that
crate is upstream of everything that touches the database. Two things keep an edit from
recompiling more than it has to:

- **One file per object.** rustc's incremental cache is keyed on source positions. Were a
  module one file, editing a query would move every item after it and invalidate them
  all, in that crate and in each crate that calls them. With a file per type and query,
  an edit changes one file, and files whose content did not change are not
  rewritten.
- **[Query targets](#query-targets)** put a crate's queries in that crate, so editing one
  recompiles that crate instead of the shared one and all its dependents.
- **Nothing is generated for a database function by itself.** A function is called
  through a [query that calls it](#calling-functions), so the code for it exists only
  if something calls it, and lives in the crate that does.

## Configuration reference

Everything is set through `PgrpcBuilder`.

| Method | Default | Meaning |
|---|---|---|
| `connection_string` | `DATABASE_URL` env var | Database to introspect |
| `output_path` | required | Directory for the generated files |
| `query_path` | | Glob pattern of SQL query files; may be repeated (see [SQL Query Files](#sql-query-files)) |
| `query_target` | | Query files generated into another crate (see [Query targets](#query-targets)) |
| `type_mapping` | | Map a Postgres type name to a Rust type path: `("ltree", "String")` |
| `exception` | | Name a SQLSTATE: `("P0001", "Custom application error")` |
| `enable_task_queue` | off | Schema of the task payload types; `task_queue_table_schema`, `task_queue_table_name`, `task_queue_task_name_column` and `task_queue_payload_column` override the `mq.task` / `task_name` / `payload` defaults (see [Task Queue Integration](#task-queue-integration)) |
| `enable_errors` | off | Schema of the typed error payloads; `raise_function` overrides `core.raise_error` (see [Typed errors](#typed-errors)) |
| `enable_tracing` | `false` | Run each query inside a `tracing` span named `queries.name` (INFO, target `pgrpc` whichever crate the query is generated into), covering its round trips to the database. Arguments are never recorded. Requires `tracing = "0.1"` |

There is no list of schemas to generate. A type is generated when something uses it:
every type a query takes or returns (wherever it lives, and the types it is made of), and
the task and error payload types. Each schema that has such a type gets a module. A
view's row type is generated when a query returns it as a value (`select v from
some_view v`); a query that selects the view's columns gets a row struct of its own and
does not need it.

A composite type or view can be decoded from Postgres wherever it is generated, but it
implements `ToSql` only if a query takes it as a parameter, directly or inside another
type, or it is inside a domain (`create domain points as point[]`). Enums and domains
always implement both.

A schema whose module name collides with a module pgrpc generates itself (`errors`,
`runtime`, `nullable`, `composite`, `schema_cache`, `datetime_serde`, and `tasks` /
`queries` / `custom_errors` when those features are on) is rejected, as are two schemas
that map to the same module name. The errors and tasks schemas are the exception: their
payload types live in `custom_errors` and `tasks`. The generated modules refer to each
other as `super::<module>`, so keep them together in one directory.

A module file an earlier run generated and this one did not (a
schema that no longer has a type in use) is deleted, with its directory of units; files
pgrpc did not generate are left alone.

`build()` returns what the run noticed that is not an error: `redundant_annotations()`,
`redundant_casts()`, `redundant_query_types()` and `stable_hints()`. The same is summarized on stderr.

### Query targets

Every query matched by `query_path` is generated into the main output. In a workspace where
that lives in a shared `db` crate, editing any query recompiles `db` and then every crate
that depends on it. A query target generates a set of query files somewhere else
instead, normally inside the one crate that calls them:

```rust
PgrpcBuilder::new()
    .output_path("crates/db/src/generated")
    .query_path("crates/db/sql/queries/**/*.sql")   // shared queries, optional
    .query_target(
        ["crates/web/sql/**/*.sql"],
        "crates/web/src/generated",
        "db::generated",                            // the main output, as `web` names it
    )
```

```rust
// crates/web/src/lib.rs
mod generated;
pub use generated::queries;
```

The target directory gets a `mod.rs`, `queries.rs` and `queries/`. Its queries use the
types, errors and helpers of the main output through `types`; nothing is duplicated. A
type that only a target's query uses is still generated in the main output. Query names
are unique across the main output and all targets, and a file matched both by
`query_path` and by a target goes to the target.

The target's crate needs the dependencies the generated code is written against,
the same ones the main output's crate has: `tokio-postgres`, `postgres-types`,
`deadpool-postgres`, `thiserror`, and whichever of `serde`, `time`, `rust_decimal`, `uuid`
and `tracing` its queries use.

Paths are relative to the directory pgrpc runs in. One run writes the main output and
every target, so run it as a step of its own (a small binary calling
`PgrpcBuilder`) rather than from the build script of the crate holding the main output:
Cargo recompiles a crate whenever its build script re-runs, whether or not the script
changed any file, and that would bring back the rebuild the target avoids.

Unqualified table, view and function names in analyzed SQL are resolved along the
connection's `search_path`, as Postgres does. A function's own `SET search_path` clause is
not taken into account.

### Calling functions

pgrpc generates no Rust function for a database function. To call one, write a query
that calls it. The query exists only because something needs it, and a
[query target](#query-targets) puts it in the crate that calls it, so changing a
function's signature recompiles its callers and nothing else:

```sql
-- name: create_offer :one
select api.create_offer(
    p_account_id => :account_id,
    p_price      => :price,
    p_quantity   => coalesce(:quantity, 1),
    p_note       => :note
);
```

Such a query takes from the function:

- **Errors.** Everything the function can raise, and the constraints of the tables it
  writes, are in the query's error enum (see [Error analysis scope](#error-analysis-scope)).
- **Declared types.** A result column that is a call of a user function, or an `OUT` /
  `TABLE` column of one called in `FROM`, has the type the function declares, a domain
  included. (Statement metadata alone reports a domain's base type.)
- **Nullability.** The value a function returns is NOT NULL when its comment says so
  (`@pgrpc_not_null`) or its body proves it ([SQL](#sql-function-results),
  [PL/pgSQL](#plpgsql-function-results)), and its `OUT` / `TABLE` columns are
  as annotated or inferred. The rows of a set-returning function that returns a
  composite are rows. A `STRICT` function returns NULL for a NULL argument, so it is only
  NOT NULL when every argument provably is, which a query parameter is not. A `call`
  returns the procedure's `OUT` / `INOUT` parameters as declared and annotated, under
  their own names: a `call` has nowhere to alias them.

None of this applies to an overloaded function: the name does not say which signature
is meant, so its result has the reported type and is nullable.

How to write the call depends on what the function returns:

| The function | Query | Rust result |
|---|---|---|
| returns a value | `select f(...)` `:one` | the value |
| returns a set | `select f(...)` `:many` | `Vec` of the value or composite |
| has several `OUT` parameters, or `RETURNS TABLE` | `select o_a as a, o_b as b from f(...)` | `<Query>Row` (`Vec` of it for a set) |
| returns `void` | `select f(...)` `:exec` | `()` |
| is a procedure | `call p(...)` `:exec` | `()` |

Name the `OUT` columns rather than writing `select *`: the result type of the statement
then stays fixed when a column is added to the function (see
[Schema changes under a running client](#schema-changes-under-a-running-client)), and the
alias is where an `o_` prefix comes off.

**Arguments with defaults.** Leave an argument out of the query and the function's
default applies. To let the caller decide, pass a parameter. For an argument whose
default is NULL (`p_note text default null`), passing NULL is the same as leaving it
out, so a parameter passed straight to it, `p_note => :note`, is an `Option` without
being told. For any other default, write the fallback in the query,
`coalesce(:quantity, 1)`. The parameter takes the fallback's type, so cast it when
that is not the argument's: `coalesce(:quantity::bigint, 1)`.

The query's struct has one field per parameter, so the arguments are passed by name. A
nullable parameter is an `Option` field; every field is written out, `None` included.

```rust
let nanoid = queries::CreateOffer {
    account_id,
    price: &price,
    quantity: form.quantity,   // Option<i32>; None is the fallback
    note: None,
}
.exec(&client)
.await?;
```

### Annotations

Annotations go in `COMMENT ON ...` text (or in `--` comment lines above a query in a
query file):

| Annotation | Where | Effect |
|---|---|---|
| `@pgrpc_not_null` | view column, composite attribute, function returning a single value | This column / the return value is never NULL |
| `@pgrpc_not_null(a, b)` | view, composite type, function (`OUT` / `TABLE` params), query | The named columns are never NULL. In a query a name may also be a `:parameter`, which is then required |
| `@pgrpc_not_null(*)` | standalone composite type | Every attribute is never NULL |
| `@pgrpc_nullable` | composite attribute | Exception to the type's `@pgrpc_not_null(*)` |
| `@pgrpc_nullable(a, b)` | query; composite type | Query: make the named parameters `Option<T>`; for a field of a [row group](#parameter-groups), the field in each row. Type: exceptions to its `@pgrpc_not_null(*)` |
| `@pgrpc_message`, `@pgrpc_field(...)` | constraint, error payload type | User-facing message (see [User-facing constraint messages](#user-facing-constraint-messages)) |

The rule for the two forms: bare means "this object", a list names its children.

Annotations state facts about the database that pgrpc cannot see for itself.
Preferences about the generated Rust (`type_mapping`) are set on the builder instead.

Annotations are checked. Generation fails, listing every problem and where it
is, on a tag that is unknown (`@pgrpc_not_nul`), malformed, on an object where it
means nothing (bare `@pgrpc_not_null` on a set-returning function), or that names
something that does not exist (a column the type does not have, a parameter the
query does not take). This covers functions in every analyzed schema, not only
the ones bindings are generated for.

`@pgrpc_not_null` is trusted, not verified: a wrong annotation surfaces as a decode
error at runtime. pgrpc warns at generation time in the one case it can prove wrong, a
column that comes from the nullable side of an outer join.

It also warns when an annotation is redundant, that is, when the analysis already
proves the view column, function result or `OUT` column, or query column NOT NULL, or
already makes the query parameter an `Option`. A
redundant annotation changes nothing today and would hide a later schema change
that makes it wrong, so delete it. The run prints the number of redundant
annotations; `RUST_LOG=pgrpc=warn` lists each one.

### Dependencies of the generated code

The generated modules expect these crates in the consuming crate:

```toml
tokio-postgres = { version = "0.7", features = ["with-serde_json-1", "with-time-0_3"] }
postgres-types = { version = "0.2", features = ["derive"] }
deadpool-postgres = "0.14"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
time = { version = "0.3", features = ["serde", "macros", "formatting", "parsing"] }
rust_decimal = "1"
uuid = { version = "1", features = ["serde"] }
thiserror = "2"
derive_more = { version = "2", features = ["full"] }
# only if used by your schema:
# postgis-butmaintained = "0.12"   # geometry / geography
# pgvector = { version = "0.4", features = ["postgres"] }
# tracing = "0.1"                  # with enable_tracing(true)
```

### Type support

`timestamptz` maps to `time::OffsetDateTime`, `timestamp` to `time::PrimitiveDateTime`,
`date` to `time::Date`, `numeric` to `rust_decimal::Decimal`, `oid` to `u32`, `"char"` to
`i8`. Types with no binary codec in the dependencies above (ranges and multiranges,
`interval`, `money`, `cidr`, `macaddr`, `bit`, `xml`, `timetz`, `tsvector`, `tsquery`) are
not supported: functions and queries that use them are skipped, and columns of those
types are dropped from composites and views, each with a warning naming the object.

A composite type or view whose fields are all `Option` derives `Default`, so a value
can be written as the fields that matter:

```rust
ListItemsFilter { category: Some("books".into()), ..Default::default() }
```

A Postgres enum is a Rust enum with, besides the `postgres-types` and serde impls,
`as_str()` (the label in Postgres), `from_label(&str) -> Option<Self>` and `ALL` (every
value, in declaration order). `Display` and `FromStr` are left for you to define.

`type_mapping` replaces the Rust type for any Postgres type, by bare name or
`schema.name`, including the unsupported ones above:

```rust
.type_mapping("macaddr", "crate::net::Mac")
```

The Rust type must implement `FromSql`/`ToSql` for that Postgres type, plus `Clone`,
`Debug` and serde's traits.

A mapped type of your own schema (a domain, usually) is re-exported from its schema's
module under the name pgrpc would have generated, and everything else refers to it
there. So write the path as the crate that holds the main output names it; a `crate::`
path works, in [query targets](#query-targets) too, and code that uses the type does not
care which of the two wrote it:

```rust
.type_mapping("public.postcode", "crate::models::Postcode")
// generated/public/postcode.rs:  pub use crate::models::Postcode;
```

This is how a domain gets a Rust type that checks its values on the way in: write the
newtype yourself, with a private field and whatever constructors and `Deserialize` it
should have, and derive the rest.

```rust
#[derive(Debug, Clone, PartialEq, serde::Serialize, postgres_types::ToSql, postgres_types::FromSql)]
#[postgres(name = "postcode")]
pub struct Postcode(String);
```

The derives are enough. Postgres asks for a domain's base type wherever a parameter is
compared (`where postal_code = :p`) and for the domain where it is stored, and the
derived `ToSql` only accepts the domain; the generated code presents the base type to it
as the domain (`runtime::DomainParam`). pgrpc knows nothing else about a mapped type: a
composite or domain that contains one derives no `Eq`, `Hash` or `Ord`.

A mapped built-in (`macaddr`, anything in `pg_catalog`) has no module to live in, so its
path is written out wherever the type is used: give one that resolves in every crate that
holds generated code.

Functions with unnamed arguments get `arg1`, `arg2`, …; `VARIADIC` arguments are passed
as a slice.

## Task Queue Integration

PgRPC can generate type-safe Rust enums for PostgreSQL-based message queue systems. This feature allows you to define task types as PostgreSQL composite types and automatically generate corresponding Rust enums with serde support.

### Setup

1. **Create a dedicated schema for task types:**
```sql
CREATE SCHEMA tasks;
```

2. **Define task types as composite types:**
```sql
CREATE TYPE tasks.send_welcome_email AS (
    user_id INTEGER,
    email TEXT,
    template_name TEXT,
    send_at TIMESTAMPTZ
);

CREATE TYPE tasks.process_payment AS (
    payment_id UUID,
    amount DECIMAL(10,2),
    currency TEXT,
    retry_count INTEGER
);

CREATE TYPE tasks.resize_image AS (
    image_id BIGINT,
    target_width INTEGER,
    target_height INTEGER,
    quality INTEGER,
    format TEXT
);
```

3. **Enable the task queue on the builder:**
```rust
.enable_task_queue("tasks")   // schema containing the task composite types
```
The task table defaults to `mq.task`, with `task_name` and `payload` columns.

4. **Create your message queue table:**
```sql
CREATE TABLE mq.task (
    task_id SERIAL PRIMARY KEY,
    task_name TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);
```

### Generated Code

PgRPC will generate a `TaskPayload` enum in the `tasks.rs` module:

```rust
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "task_name", content = "payload")]
pub enum TaskPayload {
    #[serde(rename = "send_welcome_email")]
    SendWelcomeEmail {
        pub user_id: i32,
        pub email: String,
        pub template_name: String,
        pub send_at: time::OffsetDateTime,
    },
    
    #[serde(rename = "process_payment")]
    ProcessPayment {
        pub payment_id: uuid::Uuid,
        pub amount: rust_decimal::Decimal,
        pub currency: String,
        pub retry_count: i32,
    },
    
    #[serde(rename = "resize_image")]
    ResizeImage {
        pub image_id: i64,
        pub target_width: i32,
        pub target_height: i32,
        pub quality: i32,
        pub format: String,
    },
}

impl TaskPayload {
    pub fn task_name(&self) -> &'static str { /* ... */ }
    pub fn from_database_row(task_name: &str, payload: serde_json::Value) -> Result<Self, serde_json::Error> { /* ... */ }
    
    // Configuration helper methods
    pub const fn table_name() -> &'static str { /* "mq.task" */ }
    pub const fn task_name_column() -> &'static str { /* "task_name" */ }
    pub const fn payload_column() -> &'static str { /* "payload" */ }
}
```

### Usage Example

```rust
use pgrpc::tasks::TaskPayload;

// Create a task
let task = TaskPayload::SendWelcomeEmail {
    user_id: 123,
    email: "user@example.com".to_string(),
    template_name: "welcome".to_string(),
    send_at: time::OffsetDateTime::now_utc(),
};

// Serialize for database storage
let task_name = task.task_name();
let payload = serde_json::to_value(&task)?;

// Insert into queue (using generated helper methods)
let insert_sql = format!(
    "INSERT INTO {} ({}, {}) VALUES ($1, $2)",
    TaskPayload::table_name(),
    TaskPayload::task_name_column(),
    TaskPayload::payload_column()
);
client.execute(&insert_sql, &[&task_name, &payload]).await?;

// Process from queue
let select_sql = format!(
    "SELECT {}, {} FROM {} WHERE claimed_at IS NULL LIMIT 1",
    TaskPayload::task_name_column(),
    TaskPayload::payload_column(),
    TaskPayload::table_name()
);
let row = client.query_one(&select_sql, &[]).await?;

let task_name: String = row.get(TaskPayload::task_name_column());
let payload: serde_json::Value = row.get(TaskPayload::payload_column());
let task = TaskPayload::from_database_row(&task_name, payload)?;

match task {
    TaskPayload::SendWelcomeEmail { user_id, email, .. } => {
        // Handle welcome email task
    },
    TaskPayload::ProcessPayment { payment_id, amount, .. } => {
        // Handle payment processing task
    },
    TaskPayload::ResizeImage { image_id, target_width, .. } => {
        // Handle image resizing task
    },
}
```

### Alternative Table Configuration

You can customize the table location and column names as needed:

```rust
.enable_task_queue("task_types")           // schema for composite types
.task_queue_table_schema("queue")          // schema for the task table
.task_queue_table_name("jobs")             // custom table name
.task_queue_task_name_column("job_type")   // custom column name for task type
.task_queue_payload_column("data")         // custom column name for payload
```

This configuration works with:
```sql
CREATE TABLE queue.jobs (
    id SERIAL PRIMARY KEY,
    job_type TEXT NOT NULL,
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
```

The generated code will automatically use these configured names:
```rust
// Generated helper methods return your custom configuration
TaskPayload::table_name()          // Returns "queue.jobs"
TaskPayload::task_name_column()    // Returns "job_type"  
TaskPayload::payload_column()      // Returns "data"
```

### Benefits

- **Type Safety**: All task payloads are strongly typed with compile-time validation
- **Automatic Serialization**: Built-in serde support for JSON serialization/deserialization
- **PostgreSQL Integration**: Leverages PostgreSQL's type system for schema validation
- **Easy Evolution**: Add new task types by creating new composite types
- **Tagged Unions**: Serde's tagged union format for efficient JSON representation
- **Flexible Configuration**: Customize table and column names to match existing systems

## SQL Query Files

PgRPC generates type-safe Rust code directly from SQL query files, similar to [sqlc](https://sqlc.dev/) for Go. This allows you to write SQL queries in `.sql` files and automatically generate Rust code with proper nullability analysis.

### Setup

1. **Create SQL query files with annotations:**

```sql
-- queries/authors.sql

-- name: GetAuthor :one
SELECT * FROM authors WHERE id = :author_id LIMIT 1;

-- name: ListAuthors :many
SELECT * FROM authors ORDER BY name;

-- name: CreateAuthor :one
INSERT INTO authors (name, bio)
VALUES (:name, :bio)
RETURNING *;

-- name: UpdateAuthor :exec
UPDATE authors
SET name = :name, bio = :bio
WHERE id = :author_id;

-- name: DeleteAuthor :execrows
DELETE FROM authors WHERE id = :author_id;
```

2. **Point the builder at them:**

```rust
.query_path("queries/**/*.sql")  // glob pattern for SQL files
```

### Query Annotations

**Format:** `-- name: QueryName :type`

**Query Types:**
- `:one` - Returns `Result<T, Error>`; exactly one row is expected. No row is an error
  (`PgRpcError::NoRows`, reachable through the query error enum's `Other` variant), not a panic.
- `:opt` - Returns `Result<Option<T>, Error>` for zero-or-one row queries
- `:many` - Returns `Result<Vec<T>, Error>` for multiple row queries
- `:exec` - Returns `Result<(), Error>` for commands with no return value
- `:execrows` - Returns `Result<u64, Error>` for commands returning affected row count

The `:type` is optional. Without it the cardinality is inferred from the query, and
anything unproven is `:many`:

- A statement without a result is `:exec`: DML without `RETURNING`, `select f(...)` of a
  function that returns `void`, a `call` of a procedure without `OUT` parameters.
- An aggregate without `GROUP BY`, a single-row `INSERT ... RETURNING`, and
  `select ... from f(...)` of a function that does not return a set are `:one`. So are
  such sources combined with nothing that can drop the row: cross joins, and `LEFT JOIN`s
  to at most one row.
- A query is `:opt` when every table it reads is down to one row: a primary key or
  unique constraint of the table is pinned, by a parameter or literal, or by a column
  of a table that is itself down to one row (through `ON`, `USING` or `WHERE`). The
  condition of a `LEFT JOIN` counts for its right side only. A subquery or CTE that
  returns at most one row is one row, and a view is when the columns pinned on it are
  a key of what its definition reads. `GROUP BY` keys that all have one value make one
  group. `UPDATE` / `DELETE ... RETURNING` is `:opt` when the target's key is pinned,
  and `INSERT ... SELECT ... RETURNING` when the `SELECT` is.

The inference never claims fewer rows than the query can return (partial unique indexes,
`OR` between different key values, window functions, set-returning functions, `RIGHT`
and `FULL` joins all fall back to `:many`).

A declared `:type` overrules the inference, so one that says what is inferred anyway
does nothing but keep doing so after the query changes. Such a type is warned about,
like a redundant annotation: the run prints the count, `RUST_LOG=pgrpc=warn` lists each
with its file and line, and `build()` returns them as `redundant_query_types()`.
`:execrows` is never inferred, so never reported.

A query name may be defined only once across all query files; a duplicate is a generation
error listing every definition.

**Other annotations** (comment lines above the query):
- `-- @pgrpc_not_null(col1, col2)` - assert result columns NOT NULL where the analysis
  cannot prove it. Naming a column that is not in the result is an error. A warning is
  logged if the column provably comes from the nullable side of an outer join, or if
  the analysis already proves it NOT NULL (the annotation is redundant).
- `-- @pgrpc_not_null(param1)` - the same tag makes a `:parameter` required where it is
  inferred nullable: one written to a nullable column that the caller always has a value
  for, say. `DEFAULT` then never stands in for it. It works on a field of a
  [row group](#parameter-groups) too. A name that is both a result column and a
  parameter, or neither, is an error; so is naming a parameter in both tags. Redundant
  when the parameter is required anyway.
- `-- @pgrpc_nullable(param1, param2)` - make parameters `Option<T>`. Naming something
  that is not a `:parameter` of the query is an error. Not needed, and warned about as
  redundant, for a parameter that is already inferred nullable: one written to a
  nullable column, tested with `IS NULL`, given a fallback with `coalesce`, or passed
  straight to a function argument whose default is NULL. For a field of a
  [row group](#parameter-groups) it makes the field optional in each row.

### Parameter Syntax

**Named Parameters (Recommended):** Use `:param_name` for explicit parameter names:

```sql
-- name: GetUserByEmail :one
SELECT id, name, email FROM users WHERE email = :user_email;
```

Generates:
```rust
pub struct GetUserByEmail<'a> {
    pub user_email: &'a str,
}
// GetUserByEmail { user_email }.exec(&client) -> Result<GetUserByEmailRow, GetUserByEmailError>
```

**Parameter types.** A parameter compared with a column (`col = :p`, `col IN (:p, ...)`)
takes the column's declared type, so a parameter compared with a domain column is the
domain's Rust type rather than its base type. An explicit cast on the parameter wins over
that: `email = :p::text` makes it a plain string, and `:p::email` makes it the domain.

A cast that decides nothing is warned about, like a redundant annotation: pgrpc
prepares the query again without a parameter's casts, and when the statement, the
parameter types, the result columns and the cardinality all come out the same, the
parameter has that type anyway (`where id = :id::bigint` on a `bigint` column). A
parameter is reported only when every cast on it can go, and the parameters reported for
one query can all be cleaned up together. Casts to a domain (they apply its CHECK) and
casts with a type modifier (`numeric(10, 2)` rounds) are never reported. The run prints
the count; `RUST_LOG=pgrpc=warn` lists each with its file and line.

**Positional Parameters:** Use `$1, $2, ...` for PostgreSQL standard syntax:

```sql
-- name: UpdateUser :exec
UPDATE users SET name = $1 WHERE id = $2;
```

Parameter names will be inferred from context or use `param_1`, `param_2` as fallbacks.

Parameters are found by tokenizing the query, so a `:word` inside a string literal
(`to_char(ts, 'HH24:MI:SS')`), a comment, or an array slice (`arr[1:n]`) is left alone. To
use a parameter as a slice bound, parenthesize it: `arr[1:(:n)]`. Mixing named and
positional parameters so that they land on the same `$N` is an error.

### Parameter groups

Parameters named `{group}__{field}` (double underscore) go into a struct of their own,
as [result columns](#column-groups) do. The name is split at its first `__`.

```sql
-- name: add_place :exec
insert into place (id, city, zip) values (:id, :address__city, :address__zip);
```

```rust
pub struct AddPlace<'a> {
    pub id: i32,
    pub address: AddPlaceAddress<'a>,
}

pub struct AddPlaceAddress<'a> {
    pub city: &'a str,
    pub zip: Option<&'a str>,   // `zip` is a nullable column
}
```

Each field is the parameter it would be on its own, with the same types and the same
nullability rules. The struct is named after the query and the group.

**Row groups.** When every parameter of a group is an argument of one `unnest(...)`
call, the group is rows: the caller passes a slice of structs, one per row, where the
statement has one array per field.

```sql
-- name: record_touches :execrows
insert into touch (visitor_id, landing_url, referrer_url, source)
select t.visitor_id, t.landing_url, t.referrer_url, :source
from unnest(:touches__visitor_id::uuid[], :touches__landing_url::text[],
            :touches__referrer_url::text[])
       as t(visitor_id, landing_url, referrer_url);
```

```rust
pub struct RecordTouches<'a> {
    pub touches: &'a [RecordTouchesTouches<'a>],
    pub source: &'a str,
}

pub struct RecordTouchesTouches<'a> {
    pub visitor_id: &'a Uuid,
    pub landing_url: &'a str,
    pub referrer_url: Option<&'a str>,   // written to a nullable column
}

RecordTouches { touches: &touches, source: "beacon" }.exec(&client).await?;
```

The statement is sent as written. `exec` builds each array from the rows, so the arrays
are always as long as each other, which `unnest` does not check (it pads the shorter
ones with NULLs). A field has the type a parameter of the array's element type would
have. A statement can have several row groups, each read by its own `unnest`, next to
ordinary parameters, and a parameter of a row group may be used elsewhere in the
statement as well (`= any(:touches__visitor_id)`).

A field is `Option` in each row, and its array is sent with NULL elements, when

- the statement writes it only to columns that accept NULL: `INSERT ... SELECT` and
  `UPDATE ... SET` of the unnested column, through any CTEs, subqueries, renames and
  casts, or `INSERT ... SELECT * FROM unnest(...)` on its own;
- the statement expects it to be NULL: the unnested column is tested with `IS NULL` /
  `IS NOT NULL`, or given a fallback with `coalesce` or `nullif`; or
- `@pgrpc_nullable(touches__referrer_url)` says so, for what those rules do not see (a
  field passed through an expression, or to a function).

`@pgrpc_not_null(touches__referrer_url)` does the opposite: the field is required
whatever the statement does with it.

The array itself is never optional: no rows is an empty slice.

A group is rows only by that rule. One whose parameters are spread over two `unnest`
calls, or used some other way (`= any(:ids__a)` alone), is an ordinary nested struct,
whose fields may well be arrays. An array column you read (`tags text[]`) is still a
`Vec<T>`.

Two parameters, or a parameter and a group, that would have the same name in Rust
(`:a_b` and `:a__b`; `:a` and `:a__b`) are a generation error, as is a group whose
struct would be named like the query's row struct or error enum (`:row__id`).

### Nullability Analysis

**Key Feature:** PgRPC applies its powerful nullability analysis to query results, including:

- **Base Table Constraints:** NOT NULL constraints from table definitions
- **JOIN Analysis:** LEFT/RIGHT/FULL JOINs make columns nullable
- **View Analysis:** Queries referencing views inherit their nullability
- **Expression Analysis:** COALESCE, CASE, aggregate functions, etc.
- **WHERE Analysis:** a column is non-null in the rows a `WHERE` condition can only be
  true for when it is: `col IS NOT NULL`, and a comparison (`=`, `<`, `LIKE`, `IN`,
  `= ANY`, `BETWEEN`, `@>`, ...) of the column, also through casts, arithmetic and strict
  built-in functions (`lower(col) = any($1)`). Only conditions joined by `AND` count, and
  only for a table that is not on the nullable side of an outer join. `DELETE ...
  RETURNING` uses it too, and so does `UPDATE ... RETURNING` for the columns the statement
  does not assign and that are not generated columns, unless a `BEFORE` row trigger fires
  for it (the trigger may change the row)
- **UPDATE Assignments:** in `UPDATE ... SET col = expr ... RETURNING col`, `col` is
  non-null when `expr` cannot be null (`coalesce(col, now())`, a literal, a NOT NULL
  column), again unless a `BEFORE` row trigger fires for the statement
- **Composite Attribute Projections:** `(p.col).attr` is non-null when `col` is NOT NULL
  and the composite's attribute is proven non-null (see
  [Nullability and CHECK constraints](#nullability-and-check-constraints))

**Example:**

Given this view:
```sql
CREATE VIEW user_posts AS
SELECT
    u.id,
    u.name,      -- NOT NULL in users table
    p.title,     -- Can be NULL (LEFT JOIN + no constraint)
    p.created_at
FROM users u
LEFT JOIN posts p ON u.id = p.user_id;
```

Query:
```sql
-- name: GetUserPosts :many
SELECT id, name, title, created_at FROM user_posts;
```

Generated code with **accurate nullability**:
```rust
#[derive(Debug, Clone)]
pub struct GetUserPostsRow {
    pub id: i32,
    pub name: String,              // NOT NULL (analyzed from base table)
    pub title: Option<String>,     // Nullable (LEFT JOIN + no constraint)
    pub created_at: Option<time::OffsetDateTime>, // Nullable
}

pub struct GetUserPosts;
// GetUserPosts.exec(&client) -> Result<Vec<GetUserPostsRow>, GetUserPostsError>
```

### Generated Code

For each query, PgRPC generates:

1. **Row Struct** (for `:one`, `:opt` and `:many` queries returning more than one column):
   - Named after the query (e.g., `GetAuthorRow`)
   - Fields with proper nullability from analysis
   - `TryFrom<tokio_postgres::Row>` implementation

2. **Query struct** (see [Usage](#usage)):
   - Named after the query in PascalCase, one public field per parameter
   - `exec` accepts `&impl deadpool_postgres::GenericClient`
   - Appropriate return type based on query type
   - SQL included in doc comments

**Example Generated Code** (abridged) for `-- name: GetAuthor :opt`:

```rust
/// The query `GetAuthor`, run with `exec`.
pub struct GetAuthor {
    pub author_id: i32,
}
impl GetAuthor {
    pub async fn exec(
        &self,
        client: &impl deadpool_postgres::GenericClient,
    ) -> Result<Option<GetAuthorRow>, GetAuthorError> {
        // prepares (cached) and runs the statement, then decodes the row by column name
    }
}
```

Each query gets its own error enum (`GetAuthorError`) carrying the constraint and
SQLSTATE variants the statement can raise, plus `Other(PgRpcError)`.

A failed statement is classified once, by `PgRpcError`'s `From<tokio_postgres::Error>` in
the `errors` module, which knows every constraint, SQLSTATE and typed error of the
schema. A query's enum then keeps what it lists: a `PgRpcError` variant the query has
becomes the query's variant of the same name, and anything else stays inside `Other` as
the classified `PgRpcError` (`Other(PgRpcError::Database(..))` only for an error the
schema has no name for). Converting a query's error to `PgRpcError` gives the same
variant back.

### Column groups

Result columns named `{prefix}__{field}` (double underscore) are grouped into a nested
struct. This works for query rows and views:

```sql
select i.title,
       p.name as product__name,
       p.msrp as product__msrp
from item i
left join product p using (product_id)
```

```rust
pub struct ItemRow {
    pub title: String,
    pub product: Option<ItemRowProduct>,  // None when the LEFT JOIN finds no row
}

pub struct ItemRowProduct {
    pub name: String,            // NOT NULL on product
    pub msrp: Option<Decimal>,   // nullable on product
}
```

The group is `Option<Struct>` when its columns come from the nullable side of an outer
join; inside the struct, fields keep the nullability of their base table.

### JSON columns

A `json` / `jsonb` column is a `serde_json::Value`, unless the query builds the value
itself. Then its keys are written in the query and its values have SQL types, and the
column is decoded into generated types:

```sql
-- name: get_order :one
select o.order_id,
       coalesce((
         select jsonb_agg(jsonb_build_object(
                  'title', l.title,
                  'quantity', l.quantity,
                  'note', l.note,
                  'total', l.quantity * l.unit_price)
                order by l.position)
         from order_line l where l.order_id = o.order_id), '[]') as lines
from "order" o
where o.order_id = :order_id;
```

```rust
pub struct GetOrderLines {
    pub title: String,
    pub quantity: i32,
    pub note: Option<String>,        // nullable on order_line: `null` in the JSON
    pub total: rust_decimal::Decimal,
}

pub struct GetOrderRow {
    pub order_id: i64,
    pub lines: Vec<GetOrderLines>,   // not Option: the coalesce
}
```

Structs are named after the query and the column, then the key: an object under the key
`address` of `lines` is `GetOrderLinesAddress`. They derive `Serialize` and `Deserialize`.

What is followed:

| SQL | Rust |
|---|---|
| `jsonb_build_object('k', v, …)` with literal keys | a struct, one field per key |
| `jsonb_agg(v)`, `jsonb_agg_strict(v)` | `Vec<T>`; `Vec<Option<T>>` when `v` is nullable (for `_strict`, only when `v` can be the JSON `null`) |
| `… FILTER (WHERE p.id IS NOT NULL)` on an aggregate | what the filter proves holds for the values aggregated: over a `LEFT JOIN`, the columns of `p` are not `Option` because of the join |
| `array_agg(v)`, `ARRAY[a, b]`, `ARRAY(SELECT …)` put into JSON | `Vec<T>`; `Vec<Option<T>>` when an element is nullable |
| `jsonb_object_agg(k, v)` | `HashMap<String, T>` |
| `jsonb_build_array(a, b)` | `(A, B)`; `Vec<T>` when every element has one shape |
| `to_jsonb(v)`, `row_to_json(r)`, `array_to_json(a)` | the type of `v`; for a whole row (`to_jsonb(t)`), a struct of its columns |
| `jsonb_strip_nulls(j)` | nullable fields become keys that may be missing (still `Option`) |
| `coalesce(j, '[]')`, `CASE`, `UNION` | the shape of either side; a key only one side has is an `Option` |
| `j -> 'key'`, `a \|\| b`, `j - 'key'` on JSON the query builds | the field, the merged object (or the array with one more element), the object without the key |

The `json_` spellings are the same. Shapes are carried through CTEs, subqueries, views,
and functions that return `json` / `jsonb`: a `LANGUAGE sql` function's last statement
(the value returned, each value of a `SETOF`, or its `OUT` / `TABLE` columns), or every
`RETURN` of a PL/pgSQL one. A `jsonb` variable is followed through its assignments: it
starts as its default (`'{}'`, `'[]'`), and where two paths meet (`IF`, a loop that adds
to it with `||`) it has either path's shape.

A field has the Rust type its SQL type has everywhere else, when that type's serde impl
reads what Postgres writes for it in JSON: integers, `numeric`, `bool`, text, `uuid`,
enums, domains, composites and arrays of those. Floats (`"NaN"` and `"Infinity"` are
written as strings) and `timestamptz` / `timestamp` / `date` are read by a codec from the
generated `json_as` module, as fields and inside arrays alike. The type of a column, a
cast, a literal, a function result, or arithmetic on numbers of one type is read off the
query; for anything else (`l.quantity * l.unit_price` above) Postgres is asked, by
preparing the statement (a query, or a view's definition) with the expression wrapped as
`coalesce(expr, $n)` and reading the type it gives `$n`. A function's body cannot be
asked about, so there such a value is a `serde_json::Value`.

Whatever is not provably of one shape stays a `serde_json::Value`, at whatever depth it
occurs: a stored `jsonb` column, a parameter, a key that is computed, `jsonb_set` and the
other functions not in the table, and a type whose text form no serde impl reads
(`bytea`, `inet`, `time`, `interval`, geometry). A field is `Option` exactly when the value it is built from is nullable by the
[nullability analysis](#nullability-analysis); a `null` where the analysis is told
otherwise (`@pgrpc_not_null` on a composite attribute that is in fact NULL) is a
[decode error](#decode-errors), as it is for a column.

Two things to know:

- JSON has one number type. A `numeric` is read through the number `serde_json` parsed:
  exact up to about 15 significant digits, and without the scale (`12.50` reads as
  `12.5`). For exact reads enable `rust_decimal`'s `serde-with-arbitrary-precision`
  feature, which turns on `serde_json`'s `arbitrary_precision`. Serialized again, the
  field is a number as it was, not the string `Decimal` writes on its own. A `numeric` that is
  `NaN` or infinite, and a date or timestamp that is `infinity`, are written as strings
  no Rust value of the type holds, and fail to decode.
- An array column (`tags text[]`) is a `Vec<T>` here as it is everywhere else, so a NULL
  element in a stored array fails to decode. Arrays the query builds know their NULLs.
- A stored `jsonb` value can be the JSON `null` in a NOT NULL column. `->>` of such a
  field is nullable, and under `jsonb_strip_nulls` its key may be missing.
- A key written twice in one `jsonb_build_object` is reported (`RUST_LOG=pgrpc=warn`) and
  the object left a `serde_json::Value`: only one of the two values is ever read.

### Usage

Each query is a struct named after it (`get_author` and `GetAuthor` are both
`GetAuthor`), with one public field per parameter; a query without parameters is a unit
struct. `exec` runs it on anything that implements `deadpool_postgres::GenericClient`: a
pooled client, a transaction.

```rust
use crate::generated::queries;

// :opt
let author = queries::GetAuthor { author_id: 123 }.exec(&client).await?;
if let Some(author) = author {
    println!("Author: {}", author.name);
}

// :many
for author in queries::ListAuthors.exec(&client).await? {
    println!("{}: {}", author.id, author.name);
}

// :execrows
let deleted = queries::DeleteAuthor { author_id: 123 }.exec(&client).await?;
println!("Deleted {} rows", deleted);
```

Text, arrays and composites are borrowed (`name: &'a str`), and a nullable parameter is
an `Option`. `exec` borrows the struct, so a query can be run more than once. Rust does not
take a struct literal directly after `match`, `if` or `while`: bind the result first, or
parenthesize, `match (queries::GetAuthor { author_id }).exec(&client).await { .. }`.

### Queries as values

Every query struct also implements one trait, `runtime::Query`, for code that is generic
over queries: something that picks the connection, retries, or caches.

```rust
pub trait Query {
    type Output;                    // what `exec` returns on success
    type Error;                     // the query's own error enum; `Into<PgRpcError>`
    const NAME: &'static str;       // the name in the query file
    const READ_ONLY: bool;          // see below
    fn exec<C: GenericClient>(&self, client: &C)
        -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;
}
```

Calling a query does not need the trait in scope; the struct has an `exec` of its own.

**Several at once.** A tuple of up to eight queries is a query too. Its `exec` sends
every statement before it waits for the first answer, so a page that needs four reads
waits for the connection once, not four times (twice the first time a connection sees
them, while they are prepared):

```rust
use generated::runtime::Query;

let (item, seller, offers) = (
    queries::GetItem { item_id },
    queries::GetSeller { account_id },
    queries::ListOffers { item_id },
)
    .exec(&client)
    .await?;
```

The outputs come back in order. The error is the shared `PgRpcError`, the first one any
of the queries reports. The trait has to be in scope, as a tuple has no `exec` of its
own. The statements still run one after another on the server, on the one connection:
what is saved is the waiting in between.

Every query of the tuple must be `READ_ONLY` (below), and a tuple with one that is not
does not compile: the error names the tuple at the line that runs it. By the time one
statement has failed the others are already sent, so a write among them would be
applied while the call reported a failure.

`exec_unchecked`, of the `runtime::Queries` trait that tuples also implement, is the
same without that check. It is for reads the analysis cannot vouch for (one that calls a
`VOLATILE` function which only sets a session value) and for writes inside a
transaction, where a failure undoes them all:

```rust
use generated::runtime::Queries;

let (items, facets) = (queries::ListItems { .. }, queries::ListFacets { .. })
    .exec_unchecked(&client)
    .await?;
```

`READ_ONLY` says the statement runs in a read-only transaction, which is what a read
replica offers. With it, one function decides where every query goes:

```rust
use generated::runtime::Query;

async fn run<Q: Query>(pools: &Pools, query: &Q) -> Result<Q::Output, AppError>
where
    AppError: From<Q::Error>,
{
    let pool = if Q::READ_ONLY { &pools.replica } else { &pools.primary };
    let client = pool.get().await?;
    Ok(query.exec(&client).await?)
}
```

A query is `READ_ONLY` when all of this holds:

- it is a `SELECT` or `VALUES`, without `INSERT` / `UPDATE` / `DELETE` / `MERGE` in a
  `WITH` clause, without `INTO`, and without a row lock (`FOR UPDATE`, `FOR SHARE`),
  which a standby rejects;
- no function it calls is `VOLATILE`. Postgres does not let a `STABLE` or `IMMUTABLE`
  function modify the database, so the declaration is what counts and bodies are not
  read: a function left at the default, `VOLATILE`, makes its callers not read-only, so
  declare the functions that only read `STABLE`. A few volatile built-ins that merely
  produce a value (`random()`, `clock_timestamp()`, `gen_random_uuid()`) do not count;
- the same goes for the definition of every view it reads, at any depth.

A function left `VOLATILE` that only reads is the usual reason a plain read is not
`READ_ONLY`. pgrpc does not take a body's word for it, but it does look: when a query is
held back by a function whose body, and everything it calls, has no DML, dynamic SQL,
row lock or volatile call, the run names the function so that you can declare it
`STABLE` (Postgres then rejects a write in it, should the guess be wrong).

Anything the analysis cannot see through is `false`: a function it cannot find, a query
that does not parse. Functions behind operators, casts and row-level-security policies
are not looked at. A replica also lags the primary, which no analysis of the statement
knows about: a read that must see the caller's own write belongs on the primary whatever
its `READ_ONLY` says. Run with `RUST_LOG=pgrpc=debug` to see why a query is not read-only.

### Benefits

- **Type Safety:** Compile-time verification of query parameters and results
- **Nullability Analysis:** Superior to most SQL generators - analyzes JOINs, views, expressions
- **Named Parameters:** Clear, self-documenting parameter names with `:param`
- **View Composition:** Queries on views get correct nullability transitively
- **SQL First:** Write idiomatic SQL, not ORM abstractions
- **Documentation:** SQL queries included in generated doc comments

## Decode errors

When a row column cannot be read into its generated Rust type, the error names
the column rather than just its position:

```
GetUserRow: failed to decode column `created_at` (index 7): error deserializing column 7: …
```

It is `PgRpcError::Decode(DecodeError)` with `item`, `column`, `index` and a
boxed `source`, reachable through every generated error enum's `Other`
variant. The source is a `tokio_postgres::Error` when a value failed to
convert, and a plain message when a query row's column could not be located
by name (it is gone, or the result now has two columns of that name). The
usual cause is a database that differs from the one the code was generated
against.

## Schema changes under a running client

Code generated against one schema keeps working after the schema gains things,
so a migration that only adds can be applied while older processes are still
serving:

| Added to the schema | An older client |
|---|---|
| Enum label | Reads and writes the labels it knows. A value carrying the new label fails to decode, as a `DecodeError`. |
| Composite attribute | Reads ignore it. Writes send it as NULL. |
| `OUT` column added to a function a query selects from by column name | Never receives it. |
| Column added to a table or view behind a `*` in a query file | Ignored wherever it lands, once the statement is re-prepared (see the limits below). |
| Column added to a `RETURNS TABLE` result | Same. |
| Parameter with a default | Unaffected. |

Removing, renaming or retyping any of these still fails, loudly.

Two limits:

- **Composite writes on a connection opened before the change fail until the
  connection forgets the old type.** A connection caches each type's attribute
  list, so it encodes the composite the old way and Postgres rejects it
  (`42804`, "wrong number of columns"). Reads on the same connection are fine.
  Generated queries only see a `GenericClient`, which cannot drop that
  cache, so the generated `schema_cache` module does it from the pool:

  ```rust
  // On every pool:
  let pool = config
      .builder(tls)?
      .runtime(deadpool_postgres::Runtime::Tokio1)
      .pre_recycle(schema_cache::hook())
      .build()?;

  // When the application learns a migration committed:
  schema_cache::invalidate();
  ```

  Each connection then drops its type and statement caches at its next
  checkout. A connection that is checked out while the migration commits can
  still fail one write before it is returned.
- **Query files with a `*` fail on a connection that prepared them before the
  change**, with "cached plan must not change result type", until that
  connection's statement cache is dropped (`schema_cache` above does this).
  Once re-prepared they decode correctly wherever the new column landed: row
  structs find their columns by name. For the same reason a query whose
  result has two columns with one name is rejected at generation time. Naming
  the columns instead of using `*` avoids the failure altogether.

Sending NULL for an unknown attribute means an older client that reads a
composite, changes it and writes it back clears the new attribute.

## Error analysis scope

Every PL/pgSQL and SQL function in every user schema is introspected, so that the
error analysis of a query can see through the calls it makes:

```sql
create function core.reserve_stock(p_listing_id int, p_qty int) returns void
language plpgsql as $$
begin
  update listing set stock = stock - p_qty where listing_id = p_listing_id;
  if not found then
    raise exception 'no such listing' using errcode = 'M0404';
  end if;
end $$;

create function api.checkout(p_listing_id int, p_qty int) returns void
language plpgsql as $$
begin
  perform core.reserve_stock(p_listing_id, p_qty);
end $$;
```

The error enum of a query that calls `api.checkout` carries both a
`ListingConstraint` variant (for the `update` inside the helper) and the `M0404`
variant, exactly as if the statements were written in the query itself. Calls are followed
transitively and through SQL-language helpers; recursion is fine.

A call is followed when it is a static, direct call: `perform s.f(...)`,
`v := s.f(...)`, `select s.f(...) into ...`, `select * from s.f(...)`,
`call s.p(...)`, or a call nested inside one of those expressions. The callee is
resolved by name: a schema-qualified call directly, an unqualified call first in
the caller's schema and then along the connection's `search_path`. Dynamic SQL
(`execute`), overload selection by argument type, and functions from extensions
are not followed. When a function is overloaded, one overload is analyzed (fewest
arguments first) and a warning names the ones skipped.

An unqualified call in a query file resolves along the `search_path`.

Triggers are followed the same way: the triggers that fire for a function's
DML contribute their raises, the raises of the functions they call, and the
constraints of the tables they write. Those writes fire triggers of their own,
which are followed too, to any depth. A trigger declared `UPDATE OF a, b` counts
only for an `update` that assigns one of those columns (or, for a generated
column, one it is computed from); a trigger's `WHEN` condition is not looked at,
so such a trigger always counts. A `delete` contributes the `RESTRICT` and
`NO ACTION` foreign keys of the tables that reference the deleted one, under
those tables' enums, since that is where Postgres reports the violation. An
`update` that sets a referenced key column does the same for the foreign keys
whose `ON UPDATE` action is `RESTRICT` or `NO ACTION`.

The statement-level rules:

- `insert` contributes every constraint of the target table (omitted columns get
  defaults, which are checked too). `on conflict (cols)` removes the unique key
  it names; `do update` adds the constraints on the columns it sets.
- `update` and `delete` contribute the constraints on the columns written, and
  `merge` contributes whichever of the three its `when` clauses perform.
- `ON DELETE`/`ON UPDATE` `CASCADE`, `SET NULL` and `SET DEFAULT` are followed
  as writes to the referencing table, with that table's triggers and foreign
  keys, to any depth.
- Partial and expression unique indexes are included. A write to a partitioned
  table also counts as a write to its partitions, and a write through a
  single-table view reaches the base table.
- `select ... into strict` and `execute ... into strict` add
  `no_data_found`/`too_many_rows`; `assert` adds `P0004`.

Exception handlers are not modelled: an error a function catches still appears
on its enum.

What the rules decide is which *tables* a query's enum has a variant for; the
variant's doc comment lists the constraints the query was found to reach. The variant
itself carries the table's whole constraint enum, so a violation of any constraint of a
listed table arrives as that table's variant, reached or not. A domain's CHECK is
reported by Postgres without a table: it arrives as the variant of the first of the
query's tables that has a column of the domain.

Because the analysis over-approximates, a helper used by many functions makes
its callers' error enums larger. Errors raised from dynamic SQL (a `raise`
behind `execute`) are not seen; they arrive through the enum's `Other`
variant.

## User-facing constraint messages

A constraint violation is typed (`CreateSubmissionError::SubmissionConstraint(SubmissionConstraint::TitleLength, db)`)
but the Postgres message is not something to show a user. Put the message in
the constraint's comment:

```sql
comment on constraint title_length on submission is $$
  Printed on the certificate, where there is room for this much.

  @pgrpc_message Title must be 60 characters or fewer
$$;

-- A multi-column CHECK: form-level rather than tied to a field.
comment on constraint token_follows_grading on submission is $$
  @pgrpc_message A token can only be assigned once the piece is graded
  @pgrpc_field()
$$;

-- The form field is not named after the column.
comment on constraint promotion_code_key on promotion is $$
  @pgrpc_message That code isn't valid
  @pgrpc_field(promo_code)
$$;

-- Domain CHECKs work the same way.
comment on constraint postcode_format on domain postcode is '@pgrpc_message Not a valid postcode';
```

`@pgrpc_message` runs from the tag to the end of the line. The field defaults
to the constraint's single column; `@pgrpc_field(name)` overrides it and
`@pgrpc_field()` means none. The rest of the comment stays documentation, and
a constraint without the tag is untouched.

Every per-table constraint enum gets `name()` (the Postgres constraint name,
also what `Display` prints). The message is on the error: every generated error
enum, and a bare `DbError` destructured out of one, has `user_message()`,
whether or not the violation got a typed variant. It
looks the message up by the schema, table (or domain) and constraint names on
the `DbError`, or for a typed error by the `@pgrpc_message` on its payload
type (see below):

```rust
use db::errors::{PgRpcErrorExt, ConstraintMessage};

fn validation_from(err: &impl PgRpcErrorExt) -> Option<ValidationErrors> {
    let ConstraintMessage { message, field } = err.user_message()?;
    Some(match field {
        Some(f) => ValidationErrors::new().add_field_error(f, message),
        None => ValidationErrors::new().add_form_error(message),
    })
}
```

The underlying lookups, `constraint_message(schema, table, constraint)` and
`domain_constraint_message(schema, domain, constraint)`, are public in the
`errors` module; `schema` is an `Option` and `None` takes the first match. A
domain CHECK has no column to default to, so only an explicit `@pgrpc_field`
attaches a field there. Not-null violations have no comment target in
Postgres; they already report `column()`.

## Typed errors

A plain `RAISE ... USING ERRCODE = 'M0422'` surfaces as a variant carrying the
`DbError`, named after the `exception` given for the code if there is one,
otherwise the standard condition name (`UniqueViolation`, `NoDataFound`), and
otherwise the raw code (`M0422`). `select ... into strict` contributes
`NoDataFound` and `TooManyRows`. For errors that need structured data, put
composite types in an errors schema and enable it:

```rust
PgrpcBuilder::new()
    .enable_errors("errors")              // schema holding the payload types
    .raise_function("core.raise_error")   // the default
```

```sql
create type errors.insufficient_inventory as (item_id bigint, requested int, available int);

create procedure core.raise_error(p_error anyelement, p_sqlstate text default 'M0422')
language plpgsql as $$
begin
  raise exception using
    errcode = p_sqlstate,
    hint    = 'application/json',
    message = (jsonb_build_object('type', substring(pg_typeof(p_error)::text from '([^.]+)$'))
               || to_jsonb(p_error))::text;
end $$;

-- anywhere, including helpers and triggers:
call core.raise_error(row(p_item_id, p_qty, v_available)::errors.insufficient_inventory);
```

Every composite type in the schema becomes a payload struct in
`custom_errors.rs`. A function, trigger or query that raises one (directly or
through any function it calls) gets a variant holding both the deserialized
payload and the `DbError`:

```rust
match (queries::Reserve { item_id, qty }).exec(&client).await {
    Err(ReserveError::InsufficientInventory(payload, db)) => {
        // payload.available, db.column(), …
    }
    …
}
```

The variant is selected by the `application/json` hint and the `type` field
in the message, before any SQLSTATE matching, so a typed error raised with a
mapped code such as `M0422` is still the typed variant. A hand-written `RAISE`
that sets the hint and builds its message with a literal `'type', 'name'` pair
is recognised too.

Because a typed error's `message()` is JSON, a generic "show the message"
path should refuse them: `is_typed_error()` and `typed_error_name()` are on
`PgRpcErrorExt`. Better, tag the payload type and let `user_message()` cover
it with no Rust arm:

```sql
comment on type errors.insufficient_inventory is $$
  @pgrpc_message Not enough stock for that quantity
  @pgrpc_field(quantity)
$$;
```

## Justification

Currently it is common to write a 'repository layer' for applications that handles persistence with the database.

Traditionally the repository layer provides an abstraction over persistence so that the underlying store can be swapped
out in the future.

This often means that you're reduced to using the 'lowest common denominator' feature set of your database. Usually this
means CRUD and little else.

The motivation behind this library is to experiment with what a PL/PgSql 'repository layer' could look like. Anything
that interacts with the database can only do so through postgres functions and checked queries. This has numerous benefits, and also some
notable downsides. I think the trade-offs are highly worth it if you're a small team, and you have the ability and
tooling in place to perform database migrations easily and at will.

## Why not JSON?

One solution here is to return JSON. This has the benefit of not requiring you to write composite types and domains for
API responses. However, it comes with numerous downsides:

1. Lack of type safety. Composite and domain types add verbosity, but they also ensure you never return an invalid
   reponse back to the client. They also permit us to generate type definitions in Rust for function responses.
   (JSON that a query or function builds with the JSON constructors is typed, see [JSON columns](#json-columns);
   JSON that is stored is not.)
2. Lower performance. Encoding JSON is more expensive than aggregating arrays. Additionally, sending JSON over the wire
   is slower, as it means re-sending all of the column names, and can't take advantage of the binary protocol, so we
   have to parse the JSON on the receiver end.
3. Lossy. JSON only has one `number` type, so we lose information.

## Nullability and CHECK constraints

Columns marked NOT NULL in tables are non-null in the generated Rust code.

Composite types aren't so simple: Postgres doesn't allow NOT NULL on the attributes of
a composite type. An attribute is treated as non-null when either

- its comment carries `@pgrpc_not_null`, or the type's comment carries
  `@pgrpc_not_null(a, b, ...)` or `@pgrpc_not_null(*)`, or
- a domain over the composite has a CHECK constraint proving `(value).attr is not null`
  for every non-null value.

For the CHECK route, a conjunction proves each of its parts and a disjunction proves only
what *every* branch proves. A `value is null` branch is ignored, since it only covers a
NULL composite, which the column's own nullability already handles:

| CHECK constraint                                                   | Non-null attributes |
|--------------------------------------------------------------------|---------------------|
| `(value).a is not null and (value).b is not null`                  | `a`, `b`            |
| `value is null or (value).a is not null`                           | `a`                 |
| `value is null or ((value).a is not null and (value).b is not null)` | `a`, `b`          |
| `(value).a is not null or (value).b is not null`                   | none                |

The same evidence applies when a view or query projects a single attribute out of a
composite-typed column. Given `length distance not null`, where `distance` is a domain
over a composite whose `amount` is annotated or CHECK-proven, `(p.length).amount as
length_amount` generates `length_amount: Decimal` rather than `Option<Decimal>`. The
projection stays `Option` when the base column is nullable or on the outer side of a
join, when there is no evidence for the attribute, or when it is subscripted
(`(p.x).tags[1]`).

### SQL function results

For a `LANGUAGE sql` function the `OUT` columns, or the single returned value, are
inferred from the body's last statement, and a [query that calls the
function](#calling-functions) takes the result from there. A function that does not return a set yields
NULL when that statement returns no row, so its result is only inferred NOT NULL when
the statement provably returns exactly one row (an ungrouped aggregate, a `SELECT`
without `FROM`). `select name from t where id = p_id` stays `Option` however `name` is
declared. Nothing is inferred for a `STRICT` function that has a defaulted argument,
since a NULL default makes it return NULL without running.

### PL/pgSQL function results

A PL/pgSQL body is followed statement by statement, keeping track of which variables
cannot be NULL at each point. The result is NOT NULL when that holds at every way out
of the function: every `RETURN <expr>`, the `OUT` parameters at every `RETURN` and at
the end of the body, the columns of every `RETURN QUERY` and `RETURN NEXT`.

```sql
create function api.rename_author(p_id int, p_slug text) returns slug
language plpgsql as $$
declare
  v_slug text := lower(nullif(btrim(p_slug), ''));
begin
  if v_slug is null then
    raise exception 'A slug is required' using errcode = 'M0422';
  end if;
  update author set slug = v_slug::slug where author_id = p_id;
  return v_slug::slug;          -- Result<Slug, _>, not Option<Slug>
end;
$$;
```

What proves a value:

| In the body | Proves |
|---|---|
| `v := <expr>`, `DECLARE v t := <expr>` | `v`, when the expression is NOT NULL by the rules queries follow (`coalesce(x, 0)`, `count(*)`, `exists (...)`, a row constructor, a call of a function whose own result is NOT NULL) |
| `SELECT ... INTO v` that always returns a row (an ungrouped aggregate, no `FROM`) | `v`, when the column is NOT NULL |
| `INSERT ... RETURNING ... INTO v` (one `VALUES` row, no `ON CONFLICT DO NOTHING`) | `v`, when the column is NOT NULL |
| `SELECT ... INTO STRICT v`, or any `... INTO v` followed by `IF NOT FOUND THEN RAISE ...` | the same: a missing row raises instead of storing NULL |
| `IF v IS NULL THEN RAISE ...; END IF;` | `v` from there on; likewise inside `IF v IS NOT NULL THEN` |
| `SELECT * INTO r` / `FOR r IN SELECT ...` | each field of `r` whose column is NOT NULL, once `r` holds a row |
| `v := f(...)` where `f` returns a row | the fields `f`'s own body proves, besides those its composite type declares |
| a `STRICT` function | its arguments |

A fact survives an `IF` or `CASE` only if every branch that continues agrees on it; a
loop body is assumed to run any number of times, including none; an `EXCEPTION`
handler starts from what holds at every point of its block. Functions are analyzed
until nothing new is proven, so a function's result is known to the functions that
call it (recursion proves nothing).

Still `Option`, because nothing in the body rules NULL out:

- `SELECT ... INTO v` or `UPDATE ... RETURNING ... INTO v` that may match no row,
  with no `STRICT` and no check of `FOUND`. Write `INTO STRICT`.
- `RETURN (SELECT ... WHERE id = p_id)`: a scalar subquery is NULL when there is no row.
- Returning an argument of a function that is not `STRICT`.
- `EXECUTE`, and values fetched from cursors.

Add `@pgrpc_not_null` where you know better; an annotation the body already proves is
reported as redundant. A body is skipped altogether (nothing inferred) when it uses
`#variable_conflict`, a labelled `EXIT`/`CONTINUE`, or a nested block that declares a
name again. Procedures are not analyzed.

