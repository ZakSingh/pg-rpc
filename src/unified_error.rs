use crate::config::Config;
use crate::exceptions::PgException;
use crate::ident::{ident_tokens, sanitize_ident, sql_to_rs_ident, CaseType::Pascal};
use crate::pg_constraint::Constraint;
use crate::pg_id::PgId;
use crate::pg_rel::PgRelKind;
use crate::rel_index::RelIndex;
use heck::ToPascalCase;
use itertools::Itertools;
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

/// The name of a table's constraint enum, which is also the name of the
/// variant that carries it in `PgRpcError` and in each function's and query's
/// error enum: `{Table}Constraint`.
///
/// Tables of the same name in different schemas would get the same enum, so
/// when a name is shared every table sharing it is qualified with its
/// schema: `{Schema}{Table}Constraint`.
pub fn constraint_enum_ident(
    table_id: &PgId,
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
) -> TokenStream {
    let table = table_id.name().to_pascal_case();
    let shared = table_constraints
        .keys()
        .any(|other| other != table_id && other.name().to_pascal_case() == table);
    let name = if shared {
        format!("{}{}Constraint", table_id.schema().to_pascal_case(), table)
    } else {
        format!("{table}Constraint")
    };
    ident_tokens(&sanitize_ident(name, table_id.name(), Pascal))
}

/// The variant of a table's constraint enum for `constraint`: the constraint
/// name in Pascal case, `PrimaryKey`, or `{Column}NotNull`. `None` for
/// constraints that cannot be violated (defaults).
pub fn constraint_variant_ident(constraint: &Constraint) -> Option<TokenStream> {
    let pascal = |name: &str| {
        let ident = sanitize_ident(name.to_pascal_case(), name, Pascal);
        ident.strip_prefix("r#").unwrap_or(&ident).to_string()
    };
    let name = match constraint {
        Constraint::PrimaryKey(_) => "PrimaryKey".to_string(),
        Constraint::Unique(u) => pascal(&u.name),
        Constraint::Check(c) => pascal(&c.name),
        Constraint::ForeignKey(fk) => pascal(&fk.name),
        Constraint::NotNull(nn) => format!("{}NotNull", pascal(&nn.column)),
        Constraint::Domain(d) => pascal(&d.name),
        Constraint::Exclusion(x) => pascal(&x.name),
        Constraint::Default(_) => return None,
    };
    Some(ident_tokens(&name))
}

/// The SQLSTATE class a constraint violation is reported under, which decides
/// what identifies the constraint in the `DbError`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Violation {
    /// 23505, by (schema, table, constraint).
    Unique,
    /// 23514 on a table, by (schema, table, constraint).
    Check,
    /// 23514 on a domain, by (schema, datatype, constraint): Postgres
    /// reports the domain, not the table whose column has that type.
    DomainCheck,
    /// 23503, by (schema, table, constraint).
    ForeignKey,
    /// 23502, by (schema, table, column).
    NotNull,
    /// 23P01, by (schema, table, constraint).
    Exclusion,
}

/// The arms of `match db_error.code() { .. }` that turn a constraint
/// violation into `Some(PgRpcError::{Table}Constraint(variant, db_error))`,
/// for every constraint in `table_constraints`. They are part of the one
/// classification in the `errors` module (see [`generate_unified_error`]);
/// a violation of a constraint that is not known yields `None`.
///
/// A violation is matched on everything Postgres reports about it: the
/// schema and table (or domain) as well as the constraint name, since CHECK
/// and FOREIGN KEY names are only unique per table.
///
/// A constraint inherited by a partition or child table is reported with the
/// child's table name, which is not known here. So a constraint whose name
/// only one table uses is also matched by name alone, after the exact
/// matches.
pub fn constraint_violation_arms(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
) -> Vec<TokenStream> {
    // Per violation class: (constraint name, exact pattern, result).
    let mut found: BTreeMap<Violation, Vec<(String, TokenStream, TokenStream)>> = BTreeMap::new();
    // Two tables with a column of one domain share its CHECK; the violation
    // does not say which table, so the first one gets the arm (and a query
    // that writes another of them moves it to its own table's variant, see
    // `generate_error_enum`).
    let mut seen: BTreeSet<(Violation, String, String, String)> = BTreeSet::new();

    for (table_id, table) in table_constraints {
        let table_enum = constraint_enum_ident(table_id, table_constraints);
        for constraint in table {
            let Some(variant) = constraint_variant_ident(constraint) else {
                continue;
            };
            let (violation, schema, relation, name) = match constraint {
                Constraint::PrimaryKey(_) | Constraint::Unique(_) => (
                    Violation::Unique,
                    table_id.schema().to_string(),
                    table_id.name().to_string(),
                    constraint.name().to_string(),
                ),
                Constraint::Check(_) => (
                    Violation::Check,
                    table_id.schema().to_string(),
                    table_id.name().to_string(),
                    constraint.name().to_string(),
                ),
                Constraint::ForeignKey(_) => (
                    Violation::ForeignKey,
                    table_id.schema().to_string(),
                    table_id.name().to_string(),
                    constraint.name().to_string(),
                ),
                Constraint::Exclusion(_) => (
                    Violation::Exclusion,
                    table_id.schema().to_string(),
                    table_id.name().to_string(),
                    constraint.name().to_string(),
                ),
                Constraint::NotNull(nn) => (
                    Violation::NotNull,
                    table_id.schema().to_string(),
                    table_id.name().to_string(),
                    nn.column.to_string(),
                ),
                Constraint::Domain(d) => {
                    let (Some(domain), Some(schema)) = (&d.domain, &d.domain_schema) else {
                        continue;
                    };
                    (
                        Violation::DomainCheck,
                        schema.clone(),
                        domain.clone(),
                        d.name.to_string(),
                    )
                }
                Constraint::Default(_) => continue,
            };
            if !seen.insert((violation, schema.clone(), relation.clone(), name.clone())) {
                continue;
            }
            found.entry(violation).or_default().push((
                name.clone(),
                quote! { (Some(#schema), Some(#relation), Some(#name)) },
                // A function, not the error: built in each arm, the errors
                // would make the frame of this very large `match` as big as
                // all of them together in an unoptimized build.
                quote! {
                    Some(|db_error| PgRpcError::#table_enum(#table_enum::#variant, db_error))
                },
            ));
        }
    }

    let mut arms: BTreeMap<Violation, Vec<TokenStream>> = found
        .into_iter()
        .map(|(violation, entries)| {
            let exact = entries
                .iter()
                .map(|(_, pattern, result)| quote! { #pattern => #result });
            // Not-null violations name a column and domain CHECKs a type;
            // neither is reported differently for a child table.
            let by_name_alone = entries
                .iter()
                .filter(|(name, _, _)| {
                    !matches!(violation, Violation::NotNull | Violation::DomainCheck)
                        && entries.iter().filter(|(other, _, _)| other == name).count() == 1
                })
                .map(|(name, _, result)| quote! { (_, _, Some(#name)) => #result });
            (violation, exact.chain(by_name_alone).collect())
        })
        .collect();

    let fallback = quote! { None };
    let by_constraint = quote! { (db_error.schema(), db_error.table(), db_error.constraint()) };
    let mut take = |violation: Violation| arms.remove(&violation).unwrap_or_default();
    let mut result = Vec::new();

    let unique = take(Violation::Unique);
    if !unique.is_empty() {
        result.push(quote! {
            &tokio_postgres::error::SqlState::UNIQUE_VIOLATION => {
                match #by_constraint {
                    #(#unique,)*
                    _ => #fallback
                }
            },
        });
    }

    let check = take(Violation::Check);
    let domain_check = take(Violation::DomainCheck);
    if !check.is_empty() || !domain_check.is_empty() {
        let by_domain = if domain_check.is_empty() {
            fallback.clone()
        } else {
            quote! {
                match (db_error.schema(), db_error.datatype(), db_error.constraint()) {
                    #(#domain_check,)*
                    _ => #fallback
                }
            }
        };
        let body = if check.is_empty() {
            by_domain
        } else {
            quote! {
                match #by_constraint {
                    #(#check,)*
                    _ => #by_domain
                }
            }
        };
        result.push(quote! {
            &tokio_postgres::error::SqlState::CHECK_VIOLATION => {
                #body
            },
        });
    }

    let foreign_key = take(Violation::ForeignKey);
    if !foreign_key.is_empty() {
        result.push(quote! {
            &tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION => {
                match #by_constraint {
                    #(#foreign_key,)*
                    _ => #fallback
                }
            },
        });
    }

    let not_null = take(Violation::NotNull);
    if !not_null.is_empty() {
        result.push(quote! {
            &tokio_postgres::error::SqlState::NOT_NULL_VIOLATION => {
                match (db_error.schema(), db_error.table(), db_error.column()) {
                    #(#not_null,)*
                    _ => #fallback
                }
            },
        });
    }

    let exclusion = take(Violation::Exclusion);
    if !exclusion.is_empty() {
        result.push(quote! {
            &tokio_postgres::error::SqlState::EXCLUSION_VIOLATION => {
                match #by_constraint {
                    #(#exclusion,)*
                    _ => #fallback
                }
            },
        });
    }

    result
}

/// The error enum of one function or query, with its conversions: to and
/// from `PgRpcError`, from `tokio_postgres::Error` and `DecodeError`, and
/// `AsDbError`.
///
/// A failure is classified once, by `PgRpcError`'s own
/// `From<tokio_postgres::Error>` in the `errors` module. The enum here only
/// narrows that: a `PgRpcError` variant the item lists becomes the enum's
/// variant of the same name, anything else is `Other`. So the code per item
/// is one arm per variant rather than one per constraint.
///
/// `constraints` are the tables whose constraints the item can violate, each
/// a `{Table}Constraint` variant. `exceptions` are everything else it can
/// raise; they become variants in the order given. Two exceptions that map to
/// one variant name (the same exception listed twice, or two SQLSTATEs
/// configured with one description) share the variant, and every such
/// SQLSTATE is classified as it.
pub fn generate_error_enum(
    error_enum_name: &TokenStream,
    constraints: &BTreeMap<PgId, Vec<Constraint>>,
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
    exceptions: &[PgException],
    config: &Config,
) -> TokenStream {
    let mut error_variants = Vec::new();
    let mut to_pgrpc_arms = Vec::new();
    let mut from_pgrpc_arms = Vec::new();
    let mut as_db_error_arms = Vec::new();

    // A domain's CHECK is classified as the first table (of all tables) with
    // a column of that domain. For an item that does not write that table,
    // it belongs to the first of the item's own tables that has it.
    let owners = domain_check_owners(table_constraints);
    let mut moved = BTreeSet::new();
    for (table_id, table) in constraints {
        for constraint in table {
            let Constraint::Domain(d) = constraint else { continue };
            let (Some(domain), Some(schema)) = (&d.domain, &d.domain_schema) else { continue };
            let key = (schema.clone(), domain.clone(), d.name.to_string());
            let Some(owner) = owners.get(&key) else { continue };
            if !moved.insert(key) || owner == table_id || constraints.contains_key(owner) {
                continue;
            }
            let Some(variant) = constraint_variant_ident(constraint) else { continue };
            let from_enum = constraint_enum_ident(owner, table_constraints);
            let to_enum = constraint_enum_ident(table_id, table_constraints);
            from_pgrpc_arms.push(quote! {
                super::errors::PgRpcError::#from_enum(super::errors::#from_enum::#variant, db_error) => {
                    #error_enum_name::#to_enum(super::errors::#to_enum::#variant, db_error)
                }
            });
        }
    }

    for (table_id, reachable) in constraints {
        let table_name_str = table_id.name();
        let variant_name = constraint_enum_ident(table_id, table_constraints);

        // Which of the table's constraints the item was found to reach. Any
        // other constraint of the table is the same variant if it is ever
        // violated; this is what the analysis expects.
        let names: Vec<String> = reachable
            .iter()
            .filter(|constraint| constraint_variant_ident(constraint).is_some())
            .map(|constraint| match constraint {
                Constraint::NotNull(nn) => format!("`{}` not null", nn.column),
                Constraint::Domain(d) => format!("`{}`", d.name),
                other => format!("`{}`", other.name()),
            })
            .unique()
            .collect();
        let reaches = if names.is_empty() {
            quote! {}
        } else {
            let doc = format!(" Can violate {}.", names.join(", "));
            quote! { #[doc = #doc] }
        };

        error_variants.push(quote! {
            #reaches
            #[error("{} table constraint violation", #table_name_str)]
            #variant_name(super::errors::#variant_name, #[source] tokio_postgres::error::DbError)
        });
        to_pgrpc_arms.push(quote! {
            #error_enum_name::#variant_name(constraint, db_error) => {
                super::errors::PgRpcError::#variant_name(constraint, db_error)
            }
        });
        from_pgrpc_arms.push(quote! {
            super::errors::PgRpcError::#variant_name(constraint, db_error) => {
                #error_enum_name::#variant_name(constraint, db_error)
            }
        });
        as_db_error_arms.push(quote! {
            #error_enum_name::#variant_name(_, db_error) => Some(db_error)
        });
    }

    let mut handled_variants = BTreeSet::new();
    for exception in exceptions {
        let variant_name = exception.rs_name(config);
        let is_new = handled_variants.insert(variant_name.to_string());
        match exception {
            PgException::Explicit(sql_state) => {
                let code = sql_state.code();
                if is_new {
                    let message = match config.exceptions.get(code) {
                        Some(description) => quote! { #[error(#description)] },
                        None => quote! { #[error("SQL state {}", #code)] },
                    };
                    error_variants.push(quote! {
                        #message
                        #variant_name(#[source] tokio_postgres::error::DbError)
                    });
                    to_pgrpc_arms.push(quote! {
                        #error_enum_name::#variant_name(db_error) => {
                            super::errors::PgRpcError::#variant_name(db_error)
                        }
                    });
                    from_pgrpc_arms.push(quote! {
                        super::errors::PgRpcError::#variant_name(db_error) => {
                            #error_enum_name::#variant_name(db_error)
                        }
                    });
                    as_db_error_arms.push(quote! {
                        #error_enum_name::#variant_name(db_error) => Some(db_error)
                    });
                }
            }
            PgException::CustomError(error_name) => {
                if !is_new {
                    continue;
                }
                let error_name_str = error_name.as_str();
                error_variants.push(quote! {
                    #[error("{}", #error_name_str)]
                    #variant_name(super::custom_errors::#variant_name, #[source] tokio_postgres::error::DbError)
                });
                to_pgrpc_arms.push(quote! {
                    #error_enum_name::#variant_name(payload, db_error) => {
                        super::errors::PgRpcError::CustomError(
                            super::custom_errors::CustomError::#variant_name(payload),
                            db_error,
                        )
                    }
                });
                as_db_error_arms.push(quote! {
                    #error_enum_name::#variant_name(_, db_error) => Some(db_error)
                });
                from_pgrpc_arms.push(quote! {
                    super::errors::PgRpcError::CustomError(
                        super::custom_errors::CustomError::#variant_name(payload),
                        db_error,
                    ) => #error_enum_name::#variant_name(payload, db_error)
                });
            }
        }
    }

    // Catch-all for everything not detected.
    error_variants.push(quote! {
        #[error(transparent)]
        Other(super::errors::PgRpcError)
    });

    quote! {
        #[derive(Debug, thiserror::Error)]
        pub enum #error_enum_name {
            #(#error_variants),*
        }

        impl From<tokio_postgres::Error> for #error_enum_name {
            fn from(e: tokio_postgres::Error) -> Self {
                super::errors::PgRpcError::from(e).into()
            }
        }

        impl From<#error_enum_name> for super::errors::PgRpcError {
            fn from(err: #error_enum_name) -> Self {
                match err {
                    #error_enum_name::Other(e) => e,
                    #(#to_pgrpc_arms),*
                }
            }
        }

        impl From<super::errors::PgRpcError> for #error_enum_name {
            fn from(err: super::errors::PgRpcError) -> Self {
                match err {
                    #(#from_pgrpc_arms,)*
                    other => #error_enum_name::Other(other),
                }
            }
        }

        impl From<super::errors::DecodeError> for #error_enum_name {
            fn from(err: super::errors::DecodeError) -> Self {
                #error_enum_name::Other(super::errors::PgRpcError::Decode(err))
            }
        }

        impl super::errors::AsDbError for #error_enum_name {
            fn as_db_error(&self) -> Option<&tokio_postgres::error::DbError> {
                match self {
                    #(#as_db_error_arms,)*
                    #error_enum_name::Other(e) => e.as_db_error(),
                }
            }
        }
    }
}

/// The table a domain CHECK violation is classified as, keyed by (domain
/// schema, domain, constraint): the first table with a column of the domain,
/// as in [`constraint_violation_arms`].
fn domain_check_owners(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
) -> BTreeMap<(String, String, String), PgId> {
    let mut owners = BTreeMap::new();
    for (table_id, table) in table_constraints {
        for constraint in table {
            if let Constraint::Domain(d) = constraint {
                if let (Some(domain), Some(schema)) = (&d.domain, &d.domain_schema) {
                    owners
                        .entry((schema.clone(), domain.clone(), d.name.to_string()))
                        .or_insert_with(|| table_id.clone());
                }
            }
        }
    }
    owners
}

/// Collects all constraints from all tables and groups them by table
/// Only includes constraints that will generate enum variants (excludes Default constraints)
pub fn collect_table_constraints(rel_index: &RelIndex) -> BTreeMap<PgId, Vec<Constraint>> {
    let mut table_constraints: BTreeMap<PgId, Vec<Constraint>> = BTreeMap::new();

    for rel in rel_index.deref().values() {
        // Only process actual tables, not views
        if !matches!(rel.kind, PgRelKind::Table) {
            continue;
        }
        
        // Filter out constraints that won't generate enum variants
        let non_default_constraints: Vec<Constraint> = rel
            .constraints
            .iter()
            .filter(|constraint| !matches!(constraint, Constraint::Default(_)))
            .cloned()
            .collect();

        if !non_default_constraints.is_empty() {
            table_constraints.insert(rel.id, non_default_constraints);
        }
    }

    table_constraints
}

/// Generates constraint enums for each table, each with `name()` and a
/// `Display` that prints the Postgres constraint name. Messages are looked
/// up by name (see [`generate_constraint_message_lookup`]).
pub fn generate_constraint_enums(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
) -> Vec<TokenStream> {
    let mut enums = Vec::new();

    for (table_id, constraints) in table_constraints {
        let enum_name = constraint_enum_ident(table_id, table_constraints);

        let mut variants: Vec<(TokenStream, &Constraint)> = Vec::new();
        let mut seen_names = BTreeSet::new();

        for constraint in constraints {
            let Some(variant_name) = constraint_variant_ident(constraint) else {
                continue; // Default constraints cannot be violated
            };

            // Avoid duplicate variant names
            if seen_names.insert(variant_name.to_string()) {
                variants.push((variant_name, constraint));
            }
        }

        if variants.is_empty() {
            continue;
        }

        let variant_idents: Vec<&TokenStream> = variants.iter().map(|(v, _)| v).collect();
        let name_arms = variants.iter().map(|(v, c)| {
            let name = c.name();
            let name = name.as_str();
            quote! { #enum_name::#v => #name }
        });

        enums.push(quote! {
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
            pub enum #enum_name {
                #(#variant_idents),*
            }

            impl #enum_name {
                /// The Postgres constraint name, as reported by
                /// `DbError::constraint()`. Not-null variants, which have no
                /// constraint object, use `<column>_not_null`.
                pub fn name(&self) -> &'static str {
                    match self {
                        #(#name_arms),*
                    }
                }
            }

            impl std::fmt::Display for #enum_name {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str(self.name())
                }
            }
        });
    }

    enums
}

/// Generates `ConstraintMessage` and the name-keyed lookups
/// `constraint_message(table, constraint)` and
/// `domain_constraint_message(domain, constraint)` over every tagged
/// constraint, for errors that did not get a typed variant.
pub fn generate_constraint_message_lookup(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
) -> TokenStream {
    // (schema, table, constraint) -> (message, field)
    let mut table_entries: BTreeMap<(String, String, String), (String, Option<String>)> =
        BTreeMap::new();
    // (domain schema, domain, constraint) -> (message, explicit field)
    let mut domain_entries: BTreeMap<(String, String, String), (String, Option<String>)> =
        BTreeMap::new();

    for (table_id, constraints) in table_constraints {
        for constraint in constraints {
            let Some(message) = constraint.message() else { continue };
            match constraint {
                Constraint::Domain(d) => {
                    let (Some(domain), Some(schema)) = (&d.domain, &d.domain_schema) else {
                        continue;
                    };
                    // A domain has no column to default to: only an explicit
                    // `@pgrpc_field(name)` attaches a field.
                    let field = match crate::annotations::Annotations::of(constraint.comment()).field {
                        Some(Some(f)) => Some(f),
                        _ => None,
                    };
                    domain_entries
                        .entry((schema.clone(), domain.clone(), d.name.to_string()))
                        .or_insert((message, field));
                }
                _ => {
                    table_entries.insert(
                        (
                            table_id.schema().to_string(),
                            table_id.name().to_string(),
                            constraint.name().to_string(),
                        ),
                        (message, constraint.field()),
                    );
                }
            }
        }
    }

    // `(Some("schema") | None, "table", "constraint")`: an exact schema
    // matches, and a caller without a schema gets the first entry in
    // (schema, table, constraint) order.
    let arm = |(schema, name, constraint): &(String, String, String), (message, field): &(String, Option<String>)| {
        let field = match field {
            Some(f) => quote! { Some(#f) },
            None => quote! { None },
        };
        quote! {
            (Some(#schema) | None, #name, #constraint) => Some(ConstraintMessage { message: #message, field: #field })
        }
    };
    let table_arms = table_entries.iter().map(|(k, v)| arm(k, v));
    let domain_arms = domain_entries.iter().map(|(k, v)| arm(k, v));

    quote! {
        /// A user-facing message attached to a constraint (or a typed error's
        /// payload type) with `@pgrpc_message`, and the form field it belongs
        /// to (see `@pgrpc_field`).
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct ConstraintMessage {
            pub message: &'static str,
            /// `None` means the message is form-level rather than tied to a field.
            pub field: Option<&'static str>,
        }

        /// `(schema, table, constraint)` -> message, for every tagged table
        /// constraint, keyed by the bare names `DbError::schema()`,
        /// `DbError::table()` and `DbError::constraint()` report. With
        /// `schema = None` the first matching table wins.
        pub fn constraint_message(schema: Option<&str>, table: &str, constraint: &str) -> Option<ConstraintMessage> {
            match (schema, table, constraint) {
                #(#table_arms,)*
                _ => None,
            }
        }

        /// `(schema, domain, constraint)` -> message, for every tagged domain
        /// CHECK, keyed by `DbError::schema()`, `DbError::datatype()` and
        /// `DbError::constraint()`.
        pub fn domain_constraint_message(schema: Option<&str>, domain: &str, constraint: &str) -> Option<ConstraintMessage> {
            match (schema, domain, constraint) {
                #(#domain_arms,)*
                _ => None,
            }
        }
    }
}

/// Generates the unified PgRpcError enum (without wrapper)
pub fn generate_unified_error(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
    custom_exceptions: &BTreeSet<PgException>,
    config: &Config,
) -> TokenStream {
    let mut error_variants: Vec<TokenStream> = Vec::new();

    // Generate variants for each table's constraints
    for table_id in table_constraints.keys() {
        let table_name_str = table_id.name();
        let variant_name = constraint_enum_ident(table_id, table_constraints);

        error_variants.push(quote! {
            #[error("{} table constraint violation", #table_name_str)]
            #variant_name(#variant_name, #[source] tokio_postgres::error::DbError)
        });
    }

    // Add custom SQL state exceptions from config
    let mut config_variants = BTreeSet::new();
    for description in config.exceptions.values() {
        let variant_name = sql_to_rs_ident(description, Pascal);
        if config_variants.insert(variant_name.to_string()) {
            error_variants.push(quote! {
                #[error(#description)]
                #variant_name(#[source] tokio_postgres::error::DbError)
            });
        }
    }

    // Add any custom SQL state exceptions not already covered by config
    let mut additional_custom_variants = BTreeSet::new();
    for exception in custom_exceptions {
        if let PgException::Explicit(sql_state) = exception {
            let sql_code = sql_state.code();
            // Skip if already handled by config
            if !config.exceptions.contains_key(sql_code) {
                let variant_name = exception.rs_name(config);
                if additional_custom_variants.insert(variant_name.to_string()) {
                    error_variants.push(quote! {
                        #[error("SQL state {}", #sql_code)]
                        #variant_name(#[source] tokio_postgres::error::DbError)
                    });
                }
            }
        }
    }

    // Add custom error variant if errors config is present
    if config.errors.is_some() {
        error_variants.push(quote! {
            #[error("{0:?}")]
            CustomError(super::custom_errors::CustomError, #[source] tokio_postgres::error::DbError)
        });
    }

    // A row column that could not be decoded into the generated Rust type.
    error_variants.push(quote! {
        #[error(transparent)]
        Decode(DecodeError)
    });

    // A `:one` query that matched nothing.
    error_variants.push(quote! {
        /// A query declared `:one` returned no rows. `item` is the query's name.
        #[error("{item}: query returned no rows")]
        NoRows { item: &'static str }
    });

    // Add generic database error - using transparent to show underlying SQL error
    error_variants.push(quote! {
        #[error(transparent)]
        Database(tokio_postgres::Error)
    });

    let error_enum_def = quote! {
        #[derive(Debug, thiserror::Error)]
        pub enum PgRpcError {
            #(#error_variants,)*
        }
    };

    let as_db_error_impl = generate_as_db_error_impl(table_constraints, custom_exceptions, config);

    // SQLSTATE -> variant, for every code that has one. Codes sharing a
    // description share the variant.
    let mut sql_state_arms = Vec::new();
    for (code, description) in &config.exceptions {
        let variant_name = sql_to_rs_ident(description, Pascal);
        sql_state_arms.push(quote! { #code => PgRpcError::#variant_name });
    }
    let mut handled_codes = BTreeSet::new();
    for exception in custom_exceptions {
        if let PgException::Explicit(sql_state) = exception {
            let code = sql_state.code();
            if !config.exceptions.contains_key(code) && handled_codes.insert(code.to_string()) {
                let variant_name = exception.rs_name(config);
                sql_state_arms.push(quote! { #code => PgRpcError::#variant_name });
            }
        }
    }
    // Typed errors are identified by the JSON hint, not the SQLSTATE, so they
    // lead: a typed error raised with a mapped SQLSTATE is still the typed
    // error. Then constraints, then SQLSTATE codes (which also take an
    // explicit `raise ... using errcode = 'check_violation'`).
    let typed = if config.errors.is_some() {
        quote! {
            if db_error.hint() == Some("application/json") {
                let custom = serde_json::from_str::<serde_json::Value>(db_error.message())
                    .ok()
                    .and_then(|json| super::custom_errors::CustomError::from_json(&json));
                if let Some(custom) = custom {
                    return Some(PgRpcError::CustomError(custom, db_error.to_owned()));
                }
            }
        }
    } else {
        quote! {}
    };
    let constraint_arms = constraint_violation_arms(table_constraints);
    let classify = quote! {
        /// What a database error is, when it is one this schema names: a typed
        /// error, a constraint violation, or a named SQLSTATE.
        fn classify(db_error: &tokio_postgres::error::DbError) -> Option<PgRpcError> {
            #typed
            // Each arm names how to build the error rather than building it.
            let constraint: Option<fn(tokio_postgres::error::DbError) -> PgRpcError> =
                match db_error.code() {
                    #(#constraint_arms)*
                    _ => None,
                };
            let build: fn(tokio_postgres::error::DbError) -> PgRpcError = match constraint {
                Some(build) => build,
                None => match db_error.code().code() {
                    #(#sql_state_arms,)*
                    _ => return None,
                },
            };
            Some(build(db_error.to_owned()))
        }

        /// Classifies a failed statement. Every query's error enum goes
        /// through this, then keeps the variants it lists.
        impl From<tokio_postgres::Error> for PgRpcError {
            fn from(e: tokio_postgres::Error) -> Self {
                match e.as_db_error().and_then(classify) {
                    Some(err) => err,
                    None => PgRpcError::Database(e),
                }
            }
        }
    };

    quote! {
        #error_enum_def

        #classify

        #as_db_error_impl
    }
}

/// Implementation of AsDbError for PgRpcError
/// This allows all error types to use the helper methods via PgRpcErrorExt
pub fn generate_as_db_error_impl(
    table_constraints: &BTreeMap<PgId, Vec<Constraint>>,
    custom_exceptions: &BTreeSet<PgException>,
    config: &Config,
) -> TokenStream {
    // Collect all constraint variant arms
    let constraint_arms: Vec<TokenStream> = table_constraints
        .keys()
        .map(|table_id| {
            let variant_name = constraint_enum_ident(table_id, table_constraints);
            quote! { PgRpcError::#variant_name(_, db_error) => Some(db_error) }
        })
        .collect();

    // Collect all custom exception variant names for arms that return None
    let mut custom_variant_names = Vec::new();

    // Custom exceptions from config
    for description in config.exceptions.values() {
        let variant_name = sql_to_rs_ident(description, Pascal);
        custom_variant_names.push(variant_name);
    }

    // Additional custom exceptions not in config
    for exception in custom_exceptions {
        if let PgException::Explicit(sql_state) = exception {
            let code = sql_state.code();
            if !config.exceptions.contains_key(code) {
                let variant_name = exception.rs_name(config);
                custom_variant_names.push(variant_name);
            }
        }
    }

    let mut custom_arms: Vec<TokenStream> = custom_variant_names
        .iter()
        .map(|variant_name| {
            quote! { PgRpcError::#variant_name(db_error) => Some(db_error) }
        })
        .collect();
    if config.errors.is_some() {
        custom_arms.push(quote! { PgRpcError::CustomError(_, db_error) => Some(db_error) });
    }

    quote! {
        impl AsDbError for PgRpcError {
            fn as_db_error(&self) -> Option<&tokio_postgres::error::DbError> {
                match self {
                    #(#constraint_arms,)*
                    #(#custom_arms,)*
                    PgRpcError::Decode(e) => e.source.downcast_ref::<tokio_postgres::Error>().and_then(|e| e.as_db_error()),
                    PgRpcError::NoRows { .. } => None,
                    PgRpcError::Database(e) => e.as_db_error(),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_constraint::{CheckConstraint, Constraint, UniqueConstraint};
    use crate::pg_id::PgId;
    use crate::pg_rel::{PgRel, PgRelKind};
    use smallvec::SmallVec;
    use std::collections::{BTreeMap, BTreeSet};
    use ustr::ustr;

    #[test]
    fn test_constraint_enum_generation() {
        // Create test constraints
        let mut table_constraints = BTreeMap::new();

        let users_constraints = vec![
            Constraint::Unique(UniqueConstraint {
                comment: None,
                name: ustr("users_email_key"),
                columns: SmallVec::from([ustr("email")]),
                conditional: false,
            }),
            Constraint::Check(CheckConstraint {
                comment: None,
                name: ustr("users_age_check"),
                columns: SmallVec::from([ustr("age")]),
                check_expression: None,
            }),
        ];

        let users_id = PgId::new(Some(ustr("public")), ustr("users"));
        table_constraints.insert(users_id, users_constraints);

        // Generate constraint enums
        let enums = generate_constraint_enums(&table_constraints);

        // Should generate one enum
        assert_eq!(enums.len(), 1);

        // Check that the generated code contains the expected enum
        let code_str = enums[0].to_string();
        assert!(code_str.contains("enum UsersConstraint"));
        assert!(code_str.contains("UsersEmailKey"));
        assert!(code_str.contains("UsersAgeCheck"));
    }

    #[test]
    fn test_unified_error_generation() {
        // Create test data
        let mut table_constraints = BTreeMap::new();

        let users_constraints = vec![Constraint::Unique(UniqueConstraint {
            comment: None,
            name: ustr("users_email_key"),
            columns: SmallVec::from([ustr("email")]),
            conditional: false,
        })];

        let users_id = PgId::new(Some(ustr("public")), ustr("users"));
        table_constraints.insert(users_id, users_constraints);

        let custom_exceptions = BTreeSet::new();

        let mut config = Config::default();
        config
            .exceptions
            .insert("P0001".to_string(), "Custom application error".to_string());
        config
            .exceptions
            .insert("P0002".to_string(), "Invalid user input".to_string());

        // Generate unified error
        let error_code = generate_unified_error(&table_constraints, &custom_exceptions, &config);

        // Check that the generated code contains the expected error enum
        let code_str = error_code.to_string();
        assert!(code_str.contains("enum PgRpcError"));
        assert!(code_str.contains("UsersConstraint"));
        assert!(code_str.contains("Database"));
        // From<tokio_postgres::Error> is now implemented at function level, not globally
        assert!(code_str.contains("impl AsDbError for PgRpcError"));

        // Check that custom exception variants are generated
        assert!(code_str.contains("CustomApplicationError"));
        assert!(code_str.contains("InvalidUserInput"));

        // Check that helper methods are generated
    }

    #[test]
    fn test_collect_table_constraints() {
        let mut rel_index = RelIndex::default();

        // Create a test relation with constraints
        let users_rel = PgRel {
            oid: 1,
            id: PgId::new(Some(ustr("public")), ustr("users")),
            kind: PgRelKind::Table,
            constraints: vec![Constraint::Unique(UniqueConstraint {
                comment: None,
                name: ustr("users_email_key"),
                columns: SmallVec::from([ustr("email")]),
                conditional: false,
            })],
            columns: vec![ustr("id"), ustr("email"), ustr("name")],
            column_types: vec![],
        };

        rel_index.insert(1, users_rel);

        // Collect constraints
        let table_constraints = collect_table_constraints(&rel_index);

        assert_eq!(table_constraints.len(), 1);
        let users_id = PgId::new(Some(ustr("public")), ustr("users"));
        assert!(table_constraints.contains_key(&users_id));
        assert_eq!(table_constraints[&users_id].len(), 1);
    }

    fn check(name: &str) -> Constraint {
        Constraint::Check(CheckConstraint {
            comment: None,
            name: ustr(name),
            columns: SmallVec::from([ustr("qty")]),
            check_expression: None,
        })
    }

    #[test]
    fn tables_sharing_a_name_get_schema_qualified_enums() {
        let a_item = PgId::new(Some(ustr("a")), ustr("item"));
        let b_item = PgId::new(Some(ustr("b")), ustr("item"));
        let other = PgId::new(Some(ustr("a")), ustr("other"));
        let table_constraints = BTreeMap::from([
            (a_item, vec![check("positive")]),
            (b_item, vec![check("positive")]),
            (other, vec![check("1_positive")]),
        ]);

        let name = |id: &PgId| constraint_enum_ident(id, &table_constraints).to_string();
        assert_eq!(name(&a_item), "AItemConstraint");
        assert_eq!(name(&b_item), "BItemConstraint");
        // Unshared names are unchanged.
        assert_eq!(name(&other), "OtherConstraint");

        let enums: String = generate_constraint_enums(&table_constraints)
            .iter()
            .map(|e| e.to_string())
            .collect();
        assert!(enums.contains("enum AItemConstraint"));
        assert!(enums.contains("enum BItemConstraint"));
        // A constraint name starting with a digit is still an identifier.
        assert!(enums.contains("_1Positive"));
    }

    #[test]
    fn violations_match_on_schema_table_and_constraint() {
        let a_item = PgId::new(Some(ustr("a")), ustr("item"));
        let a_other = PgId::new(Some(ustr("a")), ustr("other"));
        let table_constraints = BTreeMap::from([
            (a_item, vec![check("positive"), check("only_item")]),
            (a_other, vec![check("positive")]),
        ]);

        let arms: String = constraint_violation_arms(&table_constraints)
        .iter()
        .map(|arm| arm.to_string())
        .collect();

        assert!(arms.contains("db_error . schema () , db_error . table () , db_error . constraint ()"));
        assert!(arms.contains(r#"(Some ("a") , Some ("item") , Some ("positive")) => Some (| db_error | PgRpcError :: ItemConstraint"#));
        assert!(arms.contains(r#"(Some ("a") , Some ("other") , Some ("positive")) => Some (| db_error | PgRpcError :: OtherConstraint"#));
        // Only an unambiguous name is also matched on its own (for
        // partitions, which report their own table name).
        assert!(arms.contains(r#"(_ , _ , Some ("only_item")) => Some (| db_error | PgRpcError :: ItemConstraint"#));
        assert!(!arms.contains(r#"(_ , _ , Some ("positive"))"#));
    }

    fn error_enum(exceptions: &[PgException], descriptions: &[(&str, &str)]) -> String {
        let config = Config {
            exceptions: descriptions
                .iter()
                .map(|(code, description)| (code.to_string(), description.to_string()))
                .collect(),
            ..Config::default()
        };
        generate_error_enum(
            &quote! { DoItError },
            &BTreeMap::new(),
            &BTreeMap::new(),
            exceptions,
            &config,
        )
        .to_string()
        .replace(' ', "")
    }

    fn explicit(code: &str) -> PgException {
        PgException::Explicit(crate::sql_state::SqlState::from_code(code))
    }

    #[test]
    fn error_enum_variants_follow_the_exception_list() {
        let code = error_enum(
            &[
                explicit("P0002"),
                PgException::CustomError("out_of_stock".to_string()),
                explicit("M0001"),
            ],
            &[],
        );
        let at = |needle: &str| code.find(needle).unwrap_or_else(|| panic!("{needle} in {code}"));
        assert!(at("NoDataFound(#[source]") < at("OutOfStock(super::custom_errors::OutOfStock"));
        assert!(at("OutOfStock(super::custom_errors::OutOfStock") < at("M0001(#[source]"));
        // The enum classifies nothing itself: it narrows a `PgRpcError`.
        assert!(!code.contains("db_error.code()"), "{code}");
        at("super::errors::PgRpcError::from(e).into()");
        at("super::errors::PgRpcError::NoDataFound(db_error)=>{DoItError::NoDataFound(db_error)}");
        at("super::custom_errors::CustomError::OutOfStock(payload),db_error,)=>DoItError::OutOfStock(payload,db_error)");
        at("other=>DoItError::Other(other)");
    }

    #[test]
    fn exceptions_sharing_a_variant_are_emitted_once() {
        let code = error_enum(
            &[
                explicit("P0001"),
                explicit("P0002"),
                explicit("P0001"),
                PgException::CustomError("denied".to_string()),
                PgException::CustomError("denied".to_string()),
            ],
            &[("P0001", "app error"), ("P0002", "app error")],
        );
        assert_eq!(code.matches("AppError(#[source]").count(), 1, "{code}");
        assert_eq!(code.matches("DoItError::AppError(db_error)=>Some(db_error)").count(), 1);
        // Once towards `PgRpcError`, once back.
        assert_eq!(code.matches("PgRpcError::AppError(db_error)").count(), 2);
        assert_eq!(code.matches("Denied(super::custom_errors::Denied").count(), 1);
        assert_eq!(code.matches("CustomError::Denied(payload)").count(), 2);
    }

    #[test]
    fn classification_is_generated_once_for_every_code() {
        let config = Config {
            exceptions: [("P0001", "app error"), ("M0001", "app error")]
                .iter()
                .map(|(code, description)| (code.to_string(), description.to_string()))
                .collect(),
            ..Config::default()
        };
        let exceptions = BTreeSet::from([explicit("P0002"), explicit("P0001")]);
        let a_item = PgId::new(Some(ustr("a")), ustr("item"));
        let table_constraints = BTreeMap::from([(a_item, vec![check("positive")])]);
        let code = generate_unified_error(&table_constraints, &exceptions, &config)
            .to_string()
            .replace(' ', "");
        assert!(code.contains("implFrom<tokio_postgres::Error>forPgRpcError"), "{code}");
        // Both codes sharing a description are classified as its variant.
        assert!(code.contains(r#""P0001"=>PgRpcError::AppError,"#), "{code}");
        assert!(code.contains(r#""M0001"=>PgRpcError::AppError,"#), "{code}");
        assert!(code.contains(r#""P0002"=>PgRpcError::NoDataFound,"#), "{code}");
        assert!(code.contains(r#"(Some("a"),Some("item"),Some("positive"))=>Some(|db_error|PgRpcError::ItemConstraint"#));
    }

    fn domain_check(name: &str, domain: &str) -> Constraint {
        Constraint::Domain(crate::pg_constraint::DomainConstraint {
            name: ustr(name),
            domain: Some(domain.to_string()),
            domain_schema: Some("public".to_string()),
            column: ustr("id"),
            comment: None,
        })
    }

    #[test]
    fn a_domain_check_moves_to_the_items_own_table() {
        let first = PgId::new(Some(ustr("a")), ustr("account"));
        let second = PgId::new(Some(ustr("a")), ustr("chat"));
        let table_constraints = BTreeMap::from([
            (first.clone(), vec![domain_check("valid_id", "id")]),
            (second.clone(), vec![domain_check("valid_id", "id")]),
        ]);
        let narrow = |tables: &[&PgId]| {
            let constraints: BTreeMap<PgId, Vec<Constraint>> = tables
                .iter()
                .map(|id| ((*id).clone(), table_constraints[*id].clone()))
                .collect();
            generate_error_enum(
                &quote! { DoItError },
                &constraints,
                &table_constraints,
                &[],
                &Config::default(),
            )
            .to_string()
            .replace(' ', "")
        };
        // Classified as `account`'s; an item that only writes `chat` gets it as `chat`'s.
        let moved = "PgRpcError::AccountConstraint(super::errors::AccountConstraint::ValidId,db_error)=>{DoItError::ChatConstraint(super::errors::ChatConstraint::ValidId,db_error)}";
        assert!(narrow(&[&second]).contains(moved));
        assert!(!narrow(&[&first]).contains(moved));
        assert!(!narrow(&[&first, &second]).contains(moved));
    }
}
