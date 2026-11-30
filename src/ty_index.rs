use crate::annotations::Annotations;
use crate::codegen::OID;
use crate::pg_type::{unsupported_type, PgType};
use crate::view_nullability::ViewNullabilityCache;
use anyhow::Context;
use postgres::Client;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::{Deref, DerefMut};

const TYPES_INTROSPECTION_QUERY: &str = include_str!("./queries/type_introspection.sql");

#[derive(Debug)]
pub struct TypeIndex {
    types: BTreeMap<OID, PgType>,
}

impl Deref for TypeIndex {
    type Target = BTreeMap<OID, PgType>;

    fn deref(&self) -> &Self::Target {
        &self.types
    }
}

impl DerefMut for TypeIndex {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.types
    }
}

impl TypeIndex {
    /// `type_overrides` is the `[types]` config: Postgres type name (bare, or
    /// `schema.name`) to the Rust type path to use for it.
    pub fn new(
        db: &mut Client,
        type_oids: &[OID],
        type_overrides: &HashMap<String, String>,
    ) -> anyhow::Result<Self> {
        for (pg_name, rust) in type_overrides {
            syn::parse_str::<syn::Type>(rust).map_err(|e| {
                anyhow::anyhow!("[types] {pg_name} = \"{rust}\": not a Rust type ({e})")
            })?;
        }

        let deduped: Vec<OID> = {
            let mut s = std::collections::BTreeSet::new();
            type_oids.iter().for_each(|o| { s.insert(*o); });
            s.into_iter().collect()
        };
        let types: BTreeMap<OID, PgType> = db
            .query(TYPES_INTROSPECTION_QUERY, &[&deduped])
            .context("Type introspection query failed")?
            .into_iter()
            .map(|row| {
                let oid: OID = row.try_get("oid")?;
                let name: String = row.try_get("typname")?;
                let schema: String = row.try_get("schema_name")?;
                let mapped = type_overrides
                    .get(&format!("{schema}.{name}"))
                    .or_else(|| type_overrides.get(&name));
                if let Some(rust) = mapped {
                    return Ok((
                        oid,
                        PgType::Mapped {
                            name,
                            rust: rust.clone(),
                        },
                    ));
                }
                Ok((oid, PgType::try_from(row)?))
            })
            .collect::<Result<_, postgres::Error>>()
            .context("Failed to read a row of the type introspection query")?;

        let mut index = Self { types };
        index.drop_unsupported();
        Ok(index)
    }

    /// Build an index from already-introspected types (tests).
    #[cfg(test)]
    pub fn from_types(types: BTreeMap<OID, PgType>) -> Self {
        let mut index = Self { types };
        index.drop_unsupported();
        index
    }

    /// Removes the attributes of composites (tables, views, composite types)
    /// whose type has no Rust mapping, and reports them along with the
    /// domains over such types, which are not emitted either.
    ///
    /// Composites are read and written attribute by attribute, by name, so
    /// one without the attribute still decodes, and encodes it as NULL.
    /// Functions and queries that use an unmapped type directly are skipped
    /// by codegen, which reports them itself.
    fn drop_unsupported(&mut self) {
        let mut dropped: Vec<(OID, BTreeSet<String>)> = Vec::new();
        for (oid, pg_type) in &self.types {
            match pg_type {
                PgType::Composite {
                    schema,
                    name,
                    fields,
                    ..
                } => {
                    let mut names = BTreeSet::new();
                    for field in fields {
                        if let Some(type_name) = unsupported_type(field.type_oid, &self.types) {
                            log::warn!(
                                "{}.{}: column `{}` is left out, its type `{}` has no Rust mapping",
                                schema, name, field.name, type_name
                            );
                            names.insert(field.name.clone());
                        }
                    }
                    if !names.is_empty() {
                        dropped.push((*oid, names));
                    }
                }
                PgType::Domain {
                    schema,
                    name,
                    type_oid,
                    ..
                } => {
                    if let Some(type_name) = unsupported_type(*type_oid, &self.types) {
                        log::warn!(
                            "Domain {}.{} is not generated: its base type `{}` has no Rust mapping",
                            schema, name, type_name
                        );
                    }
                }
                _ => {}
            }
        }

        for (oid, names) in dropped {
            if let Some(PgType::Composite { fields, .. }) = self.types.get_mut(&oid) {
                fields.retain(|field| !names.contains(&field.name));
            }
        }
    }

    /// Apply view nullability from a pre-built cache
    /// This is used when the cache has already been built separately (e.g., for sharing with queries)
    pub fn apply_view_nullability_from_cache(
        &mut self,
        nullability_cache: &ViewNullabilityCache,
    ) -> anyhow::Result<()> {
        log::info!("Applying view nullability from pre-built cache");

        // Find all view types
        for pg_type in self.types.values_mut() {
            let PgType::Composite {
                fields,
                relkind: Some(kind),
                name,
                schema,
                comment,
                ..
            } = pg_type
            else {
                continue;
            };
            // Only views and materialized views
            if kind != "v" && kind != "m" {
                continue;
            }

            let Some(nullability_map) = nullability_cache.get_by_name(schema, name) else {
                log::debug!("No cached nullability found for view {}.{}", schema, name);
                continue;
            };
            log::debug!(
                "Applying cached nullability for view {}.{}: {:?}",
                schema,
                name,
                nullability_map
            );

            // Type-level `@pgrpc_not_null(a, b)`
            let type_annotations = Annotations::of(comment.as_deref());

            // Update field nullability
            for field in fields.iter_mut() {
                // The column's own `@pgrpc_not_null`, or its name in the
                // view's list
                let annotated = type_annotations
                    .child_not_null(&field.name, &Annotations::of(field.comment.as_deref()));

                // Apply annotations or inferred nullability
                if annotated {
                    // Inference already proves it: the annotation is dead
                    // weight, and hides a later change that makes it wrong.
                    if nullability_map.get(&field.name).is_some_and(|cn| cn.is_not_null()) {
                        crate::annotations::warn_redundant(
                            &format!("view {}.{}", schema, name),
                            &field.name,
                        );
                    }
                    // Annotations take precedence over inference. An outer
                    // join is the one cause of NULL the analysis can prove, so
                    // an annotation that contradicts it is almost certainly a
                    // mistake that will fail at decode time.
                    if nullability_map
                        .get(&field.name)
                        .is_some_and(|cn| cn.nullable_due_to_join)
                    {
                        log::warn!(
                            "{}.{}: @pgrpc_not_null on a column that comes from the nullable side \
                             of an outer join; rows without a match will fail to decode",
                            name,
                            field.name
                        );
                    }
                    if field.nullable {
                        log::info!(
                            "Updating field {}.{} to NOT NULL due to annotation",
                            name,
                            field.name
                        );
                        field.nullable = false;
                    }
                } else if let Some(cn) = nullability_map.get(&field.name) {
                    // Use inferred nullability if no annotations
                    if cn.is_not_null() && field.nullable {
                        log::info!(
                            "Updating field {}.{} to NOT NULL based on cached inference",
                            name,
                            field.name
                        );
                        field.nullable = false;
                    } else {
                        // Preserve the overall nullable status
                        field.nullable = cn.is_nullable();
                    }
                    // Always propagate join-nullability info
                    field.nullable_due_to_join = cn.nullable_due_to_join;
                }
            }
        }

        Ok(())
    }
}
