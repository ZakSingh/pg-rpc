//! Rust types for the JSON a query builds (see [`crate::json_shape`]).
//!
//! A column whose shape is known is read through `postgres_types::Json<T>`,
//! where `T` is made of generated structs (one per object), `Vec`, `HashMap`
//! and, for the scalars, the Rust types their SQL types have everywhere
//! else. Those are deserialized with the serde impls they already carry, so
//! a scalar gets its type only when that impl reads what Postgres writes
//! for the type in JSON ([`scalar_type`]); any other is `serde_json::Value`.

use crate::codegen::OID;
use crate::ident::{sql_to_rs_string, unique_rs_idents, CaseType};
use crate::json_shape::{JsonNode, JsonShape};
use crate::pg_type::{field_serde_attrs, PgType};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::{BTreeMap, BTreeSet};

/// The Rust type for a JSON value, and the structs it is made of.
pub struct JsonType {
    /// The type of the value when it is there, without `Option`.
    pub ty: TokenStream,
    /// The struct definitions `ty` refers to.
    pub structs: Vec<TokenStream>,
    /// How `ty` is read when its own serde impl does not read what Postgres
    /// writes: a `json_as` codec (see [`Value::via`]).
    pub via: Option<TokenStream>,
}

/// Generate the type of the JSON value `node`. Its structs are named from
/// `name` (`GetOrderLines`, `GetOrderLinesAddress`, …); `taken` holds the
/// type names already used where they will live, and receives the new ones.
pub fn json_type(
    node: &JsonNode,
    name: &str,
    types: &BTreeMap<OID, PgType>,
    taken: &mut BTreeSet<String>,
) -> JsonType {
    let mut structs = Vec::new();
    let value = value_type(node, name, types, taken, &mut structs);
    JsonType { ty: value.ty, structs, via: value.via }
}

/// The type of one value and how a struct field holding it is declared.
struct Value {
    ty: TokenStream,
    /// `serde_json::Value`, which is its own "null" and "missing".
    opaque: bool,
    /// The SQL type, for a scalar that is read as itself: it may need a
    /// codec attribute on the field.
    scalar: Option<OID>,
    /// The `json_as` codec that reads the type, when a part of it is not
    /// written the way its serde impl reads: a float (`"NaN"` and
    /// `"Infinity"` are strings) or a date or time, anywhere inside arrays,
    /// maps and tuples. `None` when serde reads it as it is. A struct reads
    /// its own fields, so the codec stops there.
    via: Option<TokenStream>,
}

fn opaque() -> Value {
    Value { ty: quote! { serde_json::Value }, opaque: true, scalar: None, via: None }
}

/// The `json_as` codec for a scalar of `pg_type`, if it needs one.
fn leaf_via(pg_type: &PgType) -> Option<TokenStream> {
    match pg_type {
        PgType::Numeric => Some(quote! { json_as::Numeric }),
        PgType::Float32 | PgType::Float64 => Some(quote! { json_as::Float }),
        PgType::Timestamptz => Some(quote! { json_as::Timestamptz }),
        PgType::Timestamp => Some(quote! { json_as::Timestamp }),
        PgType::Date => Some(quote! { json_as::Date }),
        _ => None,
    }
}

fn value_type(
    node: &JsonNode,
    name: &str,
    types: &BTreeMap<OID, PgType>,
    taken: &mut BTreeSet<String>,
    structs: &mut Vec<TokenStream>,
) -> Value {
    match &node.shape {
        JsonShape::Any | JsonShape::Never | JsonShape::Unresolved { .. } => opaque(),
        JsonShape::Scalar(oid) => match types.get(oid) {
            // An array column of floats or of dates: a `Vec`, each element
            // read by its codec.
            Some(PgType::Array { element_type_oid, .. })
                if types.get(element_type_oid).and_then(leaf_via).is_some() =>
            {
                let element = types.get(element_type_oid).and_then(leaf_via);
                Value {
                    ty: types[oid].to_rust_ident(types),
                    opaque: false,
                    scalar: None,
                    via: element.map(|element| quote! { json_as::Seq<#element> }),
                }
            }
            Some(pg_type) if codec(pg_type, types, 0) != Codec::None => Value {
                ty: pg_type.to_rust_ident(types),
                opaque: matches!(pg_type, PgType::Json),
                scalar: Some(*oid),
                via: leaf_via(pg_type),
            },
            _ => opaque(),
        },
        JsonShape::Array(item) => {
            let (item, via) = element_type(item, name, types, taken, structs);
            Value {
                ty: quote! { Vec<#item> },
                opaque: false,
                scalar: None,
                via: via.map(|via| quote! { json_as::Seq<#via> }),
            }
        }
        JsonShape::Map(value) => {
            let (value, via) = element_type(value, name, types, taken, structs);
            Value {
                ty: quote! { std::collections::HashMap<String, #value> },
                opaque: false,
                scalar: None,
                via: via.map(|via| quote! { json_as::Map<#via> }),
            }
        }
        JsonShape::Tuple(items) => {
            let (items, vias): (Vec<TokenStream>, Vec<Option<TokenStream>>) = items
                .iter()
                .enumerate()
                .map(|(i, item)| element_type(item, &format!("{name}{}", i + 1), types, taken, structs))
                .unzip();
            // One codec per position, when any position needs one.
            let via = vias.iter().any(Option::is_some).then(|| {
                let vias = vias.into_iter().map(|via| via.unwrap_or_else(|| quote! { json_as::Same }));
                quote! { (#(#vias,)*) }
            });
            Value { ty: quote! { (#(#items,)*) }, opaque: false, scalar: None, via }
        }
        JsonShape::Object(fields) => {
            let struct_name = claim(name, taken);
            let idents = unique_rs_idents(fields.iter().map(|f| f.key.as_str()), CaseType::Snake);
            let members: Vec<TokenStream> = fields
                .iter()
                .zip(&idents)
                .map(|(field, ident)| {
                    let nested = format!(
                        "{struct_name}{}",
                        sql_to_rs_string(&field.key, CaseType::Pascal).trim_start_matches("r#")
                    );
                    let value = value_type(&field.value, &nested, types, taken, structs);
                    let absent = field.optional || field.value.nullable;
                    let key = field.key.as_str();
                    let ty = &value.ty;
                    if value.opaque {
                        // `Value` is null for a null and, with `default`,
                        // for a missing key.
                        let default = field.optional.then(|| quote! { , default });
                        return quote! {
                            #[serde(rename = #key #default)]
                            pub #ident: #ty
                        };
                    }
                    let scalar = value.scalar.and_then(|oid| types.get(&oid));
                    let attrs = field_serde_attrs(scalar, absent, Some(key));
                    // A date or time that is the field itself has its
                    // attribute already; anything else that needs reading
                    // some other way names its codec.
                    let dated = scalar.is_some_and(|t| codec(t, types, 0) == Codec::FieldAttribute);
                    let with = value.via.as_ref().filter(|_| !dated).map(|via| {
                        let via = if absent { quote! { json_as::Opt<#via> } } else { via.clone() };
                        let path = format!("json_as::As::<{}>", via.to_string().replace(' ', ""));
                        quote! { #[serde(with = #path)] }
                    });
                    let ty = if absent { quote! { Option<#ty> } } else { quote! { #ty } };
                    quote! {
                        #attrs
                        #with
                        pub #ident: #ty
                    }
                })
                .collect();
            let struct_ident = format_ident!("{}", struct_name);
            structs.push(quote! {
                #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
                pub struct #struct_ident {
                    #(#members),*
                }
            });
            Value { ty: quote! { #struct_ident }, opaque: false, scalar: None, via: None }
        }
    }
}

/// The type of a value inside an array, a map or a tuple, and the codec
/// that reads it if it needs one: both in an `Option` when the value can be
/// null.
fn element_type(
    node: &JsonNode,
    name: &str,
    types: &BTreeMap<OID, PgType>,
    taken: &mut BTreeSet<String>,
    structs: &mut Vec<TokenStream>,
) -> (TokenStream, Option<TokenStream>) {
    let value = value_type(node, name, types, taken, structs);
    let ty = value.ty;
    if node.nullable && !value.opaque {
        (quote! { Option<#ty> }, value.via.map(|via| quote! { json_as::Opt<#via> }))
    } else {
        (ty, value.via)
    }
}

/// `name`, or `name` with a number when a type is already called that.
fn claim(name: &str, taken: &mut BTreeSet<String>) -> String {
    let mut candidate = name.to_string();
    let mut n = 2;
    while !taken.insert(candidate.clone()) {
        candidate = format!("{name}{n}");
        n += 1;
    }
    candidate
}

/// How the Rust type of a SQL type reads the JSON Postgres writes for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Codec {
    /// Its serde impl reads it as it is.
    Own,
    /// It needs a `#[serde(with = …)]` on the field that holds it (the
    /// date and time types). Inside an array, a map or a tuple it is read
    /// by a codec instead (see [`Value::via`]).
    FieldAttribute,
    /// Nothing reads it: the type stays `serde_json::Value`.
    None,
}

/// Whether, and how, the Rust type generated for `pg_type` deserializes
/// from `to_jsonb` of a value of it.
///
/// Postgres writes numbers for the numeric types, `true` / `false`, an
/// object for a composite, an array for an array, and for everything else
/// the type's text form as a string. A type is read as itself when its
/// serde impl reads exactly that: integers and floats, text, `uuid`, enums
/// (by label), domains (a newtype over the base), composites (by attribute
/// name) and arrays of those. `numeric` is read into a `Decimal` through
/// the number serde_json parsed, as it is for a payload type. `bytea`
/// (`\x…` text), `inet`, `time`, geometry and the like have a Rust type
/// whose serde impl expects something else, and stay values.
fn codec(pg_type: &PgType, types: &BTreeMap<OID, PgType>, depth: usize) -> Codec {
    if depth > 16 {
        return Codec::None;
    }
    let part = |oid: &OID| types.get(oid).map_or(Codec::None, |t| codec(t, types, depth + 1));
    match pg_type {
        PgType::Bool
        | PgType::Int16
        | PgType::Int32
        | PgType::Int64
        | PgType::Oid
        | PgType::Float32
        | PgType::Float64
        | PgType::Numeric
        | PgType::Text
        | PgType::Uuid
        | PgType::Json
        | PgType::Enum { .. } => Codec::Own,
        PgType::Timestamptz | PgType::Timestamp | PgType::Date => Codec::FieldAttribute,
        // The user's type: its serde impl is theirs to match, as it must
        // for a payload or a composite that holds it.
        PgType::Mapped { .. } => Codec::Own,
        // A newtype around the base (for a composite, a struct like it),
        // and a `Vec` of the element: nowhere to put a field attribute.
        PgType::Domain { type_oid: part_oid, .. } | PgType::Array { element_type_oid: part_oid, .. } => {
            match part(part_oid) {
                Codec::Own => Codec::Own,
                _ => Codec::None,
            }
        }
        // A struct with a field per attribute, each with the attribute it
        // needs. A view with `prefix__` columns is generated with nested
        // structs, which is not how its row is written.
        PgType::Composite { fields, relkind, .. } => {
            let grouped = matches!(relkind.as_deref(), Some("v") | Some("m"))
                && fields.iter().any(|f| f.name.contains("__"));
            let readable = fields.iter().all(|f| part(&f.type_oid) != Codec::None);
            if grouped || !readable {
                Codec::None
            } else {
                Codec::Own
            }
        }
        _ => Codec::None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json_shape::JsonField;

    fn compact(tokens: &TokenStream) -> String {
        tokens.to_string().replace(' ', "")
    }

    fn types() -> BTreeMap<OID, PgType> {
        BTreeMap::from([
            (23, PgType::Int32),
            (25, PgType::Text),
            (17, PgType::Bytea),
            (1184, PgType::Timestamptz),
            (701, PgType::Float64),
            (3802, PgType::Json),
            (
                1009,
                PgType::Array { schema: "pg_catalog".into(), element_type_oid: 25 },
            ),
            (
                1185,
                PgType::Array {
                    schema: "pg_catalog".into(),
                    element_type_oid: 1184,
                },
            ),
        ])
    }

    fn scalar(oid: OID) -> JsonNode {
        JsonNode::of(JsonShape::Scalar(oid))
    }

    fn nullable(node: JsonNode) -> JsonNode {
        JsonNode { nullable: true, ..node }
    }

    fn field(key: &str, value: JsonNode) -> JsonField {
        JsonField { key: key.to_string(), value, optional: false }
    }

    fn generate(node: &JsonNode) -> (String, String) {
        let mut taken = BTreeSet::from(["GetRow".to_string()]);
        let generated = json_type(node, "GetItems", &types(), &mut taken);
        let structs: TokenStream = generated.structs.into_iter().collect();
        (compact(&generated.ty), compact(&structs))
    }

    #[test]
    fn an_object_is_a_struct_with_a_field_per_key() {
        let node = JsonNode::of(JsonShape::Array(Box::new(JsonNode::of(JsonShape::Object(vec![
            field("id", scalar(23)),
            field("display-name", nullable(scalar(25))),
            JsonField { optional: true, ..field("tags", scalar(1009)) },
            field("address", JsonNode::of(JsonShape::Object(vec![field("city", scalar(25))]))),
        ])))));
        let (ty, structs) = generate(&node);
        assert_eq!(ty, "Vec<GetItems>");
        assert!(structs.contains("pubstructGetItemsAddress{#[serde(rename=\"city\")]pubcity:String}"), "{structs}");
        assert!(structs.contains("#[serde(rename=\"id\")]pubid:i32"), "{structs}");
        assert!(
            structs.contains("#[serde(rename=\"display-name\",default)]pubdisplay_name:Option<String>"),
            "{structs}"
        );
        assert!(structs.contains("#[serde(rename=\"tags\",default)]pubtags:Option<Vec<String>>"), "{structs}");
        assert!(structs.contains("pubaddress:GetItemsAddress"), "{structs}");
    }

    #[test]
    fn a_scalar_no_serde_impl_reads_stays_a_value() {
        let node = JsonNode::of(JsonShape::Object(vec![
            field("raw", scalar(17)),
            field("unknown_type", scalar(999_999)),
            field("anything", JsonNode::any()),
            JsonField { optional: true, ..field("maybe", JsonNode::any()) },
        ]));
        let (_, structs) = generate(&node);
        assert!(structs.contains("pubraw:serde_json::Value"), "{structs}");
        assert!(structs.contains("pubunknown_type:serde_json::Value"), "{structs}");
        assert!(structs.contains("#[serde(rename=\"anything\")]pubanything:serde_json::Value"), "{structs}");
        assert!(structs.contains("#[serde(rename=\"maybe\",default)]pubmaybe:serde_json::Value"), "{structs}");
    }

    #[test]
    fn a_timestamp_is_read_as_a_field_and_not_as_an_element() {
        let node = JsonNode::of(JsonShape::Object(vec![
            field("at", scalar(1184)),
            field("maybe_at", nullable(scalar(1184))),
            field("times", JsonNode::of(JsonShape::Array(Box::new(scalar(1184))))),
            field("times_column", scalar(1185)),
        ]));
        let (_, structs) = generate(&node);
        assert!(
            structs.contains("#[serde(with=\"time::serde::rfc3339\")]pubat:time::OffsetDateTime"),
            "{structs}"
        );
        assert!(
            structs.contains("#[serde(with=\"time::serde::rfc3339::option\")]pubmaybe_at:Option<time::OffsetDateTime>"),
            "{structs}"
        );
        // Inside an array each element is read by its codec.
        assert!(
            structs.contains(
                "#[serde(with=\"json_as::As::<json_as::Seq<json_as::Timestamptz>>\")]pubtimes:Vec<time::OffsetDateTime>"
            ),
            "{structs}"
        );
        assert!(
            structs.contains(
                "#[serde(with=\"json_as::As::<json_as::Seq<json_as::Timestamptz>>\")]pubtimes_column:Vec<time::OffsetDateTime>"
            ),
            "{structs}"
        );
    }

    #[test]
    fn a_float_is_read_by_a_codec_wherever_it_is() {
        let node = JsonNode::of(JsonShape::Tuple(vec![
            JsonNode::of(JsonShape::Object(vec![
                field("rating", scalar(701)),
                field("maybe", nullable(scalar(701))),
                field("id", scalar(23)),
            ])),
            JsonNode::of(JsonShape::Array(Box::new(nullable(scalar(701))))),
            scalar(25),
        ]));
        let mut taken = BTreeSet::new();
        let generated = json_type(&node, "GetItems", &types(), &mut taken);
        let structs = compact(&generated.structs.iter().cloned().collect());
        assert!(structs.contains("#[serde(with=\"json_as::As::<json_as::Float>\")]pubrating:f64"), "{structs}");
        assert!(
            structs.contains(
                "#[serde(rename=\"maybe\",default)]#[serde(with=\"json_as::As::<json_as::Opt<json_as::Float>>\")]pubmaybe:Option<f64>"
            ),
            "{structs}"
        );
        assert!(structs.contains("#[serde(rename=\"id\")]pubid:i32"), "{structs}");
        // The struct reads its own fields; the array and the tuple around
        // it name the codec of theirs.
        assert_eq!(compact(&generated.ty), "(GetItems1,Vec<Option<f64>>,String,)");
        assert_eq!(
            generated.via.as_ref().map(compact).as_deref(),
            Some("(json_as::Same,json_as::Seq<json_as::Opt<json_as::Float>>,json_as::Same,)")
        );
    }

    #[test]
    fn containers_and_names() {
        let object = || JsonNode::of(JsonShape::Object(vec![field("id", scalar(23))]));
        let node = JsonNode::of(JsonShape::Tuple(vec![
            scalar(23),
            nullable(scalar(25)),
            JsonNode::of(JsonShape::Map(Box::new(nullable(object())))),
        ]));
        let (ty, structs) = generate(&node);
        assert_eq!(ty, "(i32,Option<String>,std::collections::HashMap<String,Option<GetItems3>>,)");
        assert!(structs.contains("pubstructGetItems3{"), "{structs}");

        // A name already used is not used again.
        let mut taken = BTreeSet::from(["GetRow".to_string()]);
        let generated = json_type(&object(), "GetRow", &types(), &mut taken);
        assert_eq!(compact(&generated.ty), "GetRow2");
    }
}
