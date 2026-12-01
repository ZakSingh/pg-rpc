//! Payload types: the standalone composites of a schema whose types describe
//! JSON payloads rather than rows. Task types ([`crate::task_index`]) and
//! typed errors ([`crate::error_type_index`]) are both that, and both get
//! one struct per type from [`payload_struct`].

use crate::codegen::OID;
use crate::db::{check_schema_composites, composite_type_oids, load_schema_composites, SchemaComposite};
use crate::ident::{sql_to_rs_ident, CaseType};
use crate::pg_type::{generate_datetime_serde_attr, PgType};
use postgres::Client;
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::BTreeMap;

/// The payload types of one schema, keyed (and therefore iterated, and
/// emitted) by name.
#[derive(Debug, Default)]
pub struct PayloadIndex {
    schema: String,
    types: BTreeMap<String, SchemaComposite>,
}

impl PayloadIndex {
    /// Introspect the payload types of `schema`, failing on a bad annotation.
    /// `message`: the types may carry `@pgrpc_message` / `@pgrpc_field`
    /// (error payloads).
    pub fn load(db: &mut Client, schema: &str, message: bool) -> anyhow::Result<Self> {
        let types = load_schema_composites(db, schema)?;
        check_schema_composites(&types, schema, message)?;
        Ok(Self::from_types(schema, types))
    }

    pub fn from_types(schema: &str, types: impl IntoIterator<Item = SchemaComposite>) -> Self {
        Self {
            schema: schema.to_string(),
            types: types.into_iter().map(|t| (t.name.clone(), t)).collect(),
        }
    }

    /// The schema the types live in.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }

    /// The types, in name order.
    pub fn values(&self) -> impl Iterator<Item = &SchemaComposite> {
        self.types.values()
    }

    /// The OIDs of the types and of every type their fields use.
    pub fn type_oids(&self) -> Vec<OID> {
        let types: Vec<SchemaComposite> = self.types.values().cloned().collect();
        composite_type_oids(&types)
    }
}

/// The struct a payload of type `payload` (in `schema`) deserializes into,
/// named `struct_name`: one field per attribute, under its Postgres name in
/// JSON.
///
/// A field is `Option` unless annotated `@pgrpc_not_null` (see
/// [`SchemaComposite::is_nullable`]), and then also defaults when absent.
/// Dates and timestamps get the codec for how Postgres writes them in JSON.
/// The field's comment becomes its doc comment.
pub fn payload_struct(
    payload: &SchemaComposite,
    schema: &str,
    struct_name: &proc_macro2::Ident,
    types: &BTreeMap<OID, PgType>,
) -> TokenStream {
    let fields = payload.fields.iter().map(|field| {
        let field_name = sql_to_rs_ident(&field.name, CaseType::Snake);
        let pg_name = &field.name;
        let nullable = payload.is_nullable(field);

        // A *reference* to the field's Rust type (`i32`, `String`,
        // `super::api::Thing`), not its definition.
        let (base_type, datetime_serde_attr) = match types.get(&field.type_oid) {
            Some(pg_type) => (
                pg_type.to_rust_ident(types),
                generate_datetime_serde_attr(pg_type, nullable),
            ),
            // Every field type is asked for (`PayloadIndex::type_oids`), so
            // this means type introspection skipped it. Guessing a Rust type
            // from the type's name would produce a payload that fails to
            // (de)serialize; `serde_json::Value` round-trips whatever JSON
            // the payload carries.
            None => {
                log::warn!(
                    "Payload type {}.{}: field `{}` has type {} which was not introspected; \
                     generating it as serde_json::Value",
                    schema,
                    payload.name,
                    field.name,
                    field.postgres_type
                );
                (quote! { serde_json::Value }, None)
            }
        };

        let (field_type, serde_attr) = if nullable {
            (quote! { Option<#base_type> }, quote! { #[serde(rename = #pg_name, default)] })
        } else {
            (base_type, quote! { #[serde(rename = #pg_name)] })
        };
        let doc = field.comment.as_ref().map(|comment| quote! { #[doc = #comment] });

        quote! {
            #doc
            #serde_attr
            #datetime_serde_attr
            pub #field_name: #field_type
        }
    });

    quote! {
        #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
        pub struct #struct_name {
            #(#fields),*
        }
    }
}
