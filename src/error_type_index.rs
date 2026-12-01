use crate::codegen::OID;
use crate::payload::{payload_struct, PayloadIndex};
use crate::pg_type::PgType;
use heck::ToPascalCase;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::BTreeMap;

/// One struct per error type, named after it.
pub fn generate_error_payload_structs(
    error_index: &PayloadIndex,
    types: &BTreeMap<OID, PgType>,
) -> TokenStream {
    error_index
        .values()
        .map(|error_type| {
            let struct_name = format_ident!("{}", error_type.name.to_pascal_case());
            payload_struct(error_type, error_index.schema(), &struct_name, types)
        })
        .collect()
}

/// `custom_error_message(type_name)`: the `@pgrpc_message` / `@pgrpc_field`
/// from a payload type's comment, keyed by the JSON `type` name the raise
/// helper emits. Lets `user_message()` cover typed errors with no Rust arm.
pub fn generate_custom_error_message_lookup(error_index: &PayloadIndex) -> TokenStream {
    let arms = error_index.values().filter_map(|error_type| {
        let annotations = crate::annotations::Annotations::of(error_type.comment.as_deref());
        let message = annotations.message?;
        let field = match annotations.field {
            Some(Some(f)) => quote! { Some(#f) },
            _ => quote! { None },
        };
        let type_name = error_type.name.as_str();
        Some(quote! {
            #type_name => Some(super::errors::ConstraintMessage { message: #message, field: #field })
        })
    });
    quote! {
        /// The user-facing message tagged on a typed error's payload type.
        pub fn custom_error_message(type_name: &str) -> Option<super::errors::ConstraintMessage> {
            match type_name {
                #(#arms,)*
                _ => None,
            }
        }
    }
}

/// Generate an enum of all error types for pattern matching
pub fn generate_error_type_enum(error_index: &PayloadIndex) -> TokenStream {
    if error_index.is_empty() {
        return quote! {};
    }

    let variants: Vec<TokenStream> = error_index
        .values()
        .map(|error_type| {
            let name = format_ident!("{}", error_type.name.to_pascal_case());
            quote! {
                #name(#name)
            }
        })
        .collect();

    let from_json_arms: Vec<TokenStream> = error_index
        .values()
        .map(|error_type| {
            let error_name_str = &error_type.name;
            let name = format_ident!("{}", error_type.name.to_pascal_case());

            quote! {
                #error_name_str => {
                    serde_json::from_value::<#name>(json.clone()).map(|payload| Some(CustomError::#name(payload)))
                }
            }
        })
        .collect();

    quote! {
        #[derive(Debug, Clone)]
        pub enum CustomError {
            #(#variants),*
        }

        impl CustomError {
            /// Try to parse a custom error from a JSON value.
            ///
            /// `None` both when the JSON is not a typed error and when it
            /// names a known type but its payload does not match the struct;
            /// use [`Self::try_from_json`] to tell those apart.
            pub fn from_json(json: &serde_json::Value) -> Option<Self> {
                Self::try_from_json(json).ok().flatten()
            }

            /// Parse a custom error from a JSON value.
            ///
            /// `Ok(None)` when the JSON has no `type`, or a `type` that is not
            /// one of the known error types. `Err` when the `type` is known
            /// but the payload does not deserialize into its struct: the
            /// database and the generated code disagree about the error's
            /// shape (e.g. the type changed since the code was generated).
            pub fn try_from_json(json: &serde_json::Value) -> Result<Option<Self>, serde_json::Error> {
                let Some(type_name) = json.get("type").and_then(|t| t.as_str()) else {
                    return Ok(None);
                };

                match type_name {
                    #(#from_json_arms),*
                    _ => Ok(None)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_support::{composite, field};

    const TEXT: OID = 25;
    const INT4: OID = 23;

    fn types() -> BTreeMap<OID, PgType> {
        BTreeMap::from([(TEXT, PgType::Text), (INT4, PgType::Int32)])
    }

    /// Token text with all whitespace removed, so assertions do not depend on
    /// how `quote` spaces tokens.
    fn squash(tokens: &TokenStream) -> String {
        tokens.to_string().split_whitespace().collect()
    }

    fn index() -> PayloadIndex {
        // Deliberately not in name order.
        PayloadIndex::from_types("errors", [
            composite(
                "zebra_error",
                3,
                Some("@pgrpc_not_null(stripes)"),
                vec![field("stripes", INT4, None), field("note", TEXT, None)],
            ),
            composite(
                "not_found",
                1,
                None,
                vec![
                    field("resource", TEXT, Some("What was missing @pgrpc_not_null")),
                    field("hint", TEXT, None),
                ],
            ),
            composite("empty_error", 2, None, vec![]),
            composite("mystery", 4, None, vec![field("blob", 999_999, None)]),
        ])
    }

    #[test]
    fn output_is_in_name_order() {
        let index = index();
        let structs = squash(&generate_error_payload_structs(&index, &types()));
        let enum_tokens = squash(&generate_error_type_enum(&index));

        let positions = |haystack: &str, needles: [&str; 4]| -> Vec<usize> {
            needles
                .iter()
                .map(|n| haystack.find(n).unwrap_or_else(|| panic!("{n} missing")))
                .collect()
        };
        let sorted = |p: Vec<usize>| p.windows(2).all(|w| w[0] < w[1]);

        assert!(sorted(positions(
            &structs,
            [
                "pubstructEmptyError",
                "pubstructMystery",
                "pubstructNotFound",
                "pubstructZebraError"
            ]
        )));
        assert!(sorted(positions(
            &enum_tokens,
            [
                "EmptyError(EmptyError)",
                "Mystery(Mystery)",
                "NotFound(NotFound)",
                "ZebraError(ZebraError)"
            ]
        )));
        assert!(sorted(positions(
            &enum_tokens,
            ["\"empty_error\"=>", "\"mystery\"=>", "\"not_found\"=>", "\"zebra_error\"=>"]
        )));
    }

    #[test]
    fn not_null_annotations_remove_the_option() {
        let structs = squash(&generate_error_payload_structs(&index(), &types()));

        // Field-level annotation.
        assert!(structs.contains(r#"#[serde(rename="resource")]pubresource:String"#), "{structs}");
        // Type-level `@pgrpc_not_null(stripes)`.
        assert!(structs.contains(r#"#[serde(rename="stripes")]pubstripes:i32"#), "{structs}");
        // Unannotated fields stay optional and default when absent.
        assert!(
            structs.contains(r#"#[serde(rename="hint",default)]pubhint:Option<String>"#),
            "{structs}"
        );
        assert!(
            structs.contains(r#"#[serde(rename="note",default)]pubnote:Option<String>"#),
            "{structs}"
        );
        // The field comment becomes a doc comment.
        assert!(structs.contains(r#"#[doc="Whatwasmissing@pgrpc_not_null"]"#), "{structs}");
    }

    #[test]
    fn zero_field_and_unknown_type_fields_still_generate() {
        let structs = squash(&generate_error_payload_structs(&index(), &types()));
        assert!(structs.contains("pubstructEmptyError{}"), "{structs}");
        assert!(structs.contains("pubblob:Option<serde_json::Value>"), "{structs}");
    }

    #[test]
    fn from_json_keeps_its_signature_and_try_from_json_surfaces_mismatches() {
        let tokens = squash(&generate_error_type_enum(&index()));
        assert!(
            tokens.contains("pubfnfrom_json(json:&serde_json::Value)->Option<Self>"),
            "{tokens}"
        );
        assert!(
            tokens.contains(
                "pubfntry_from_json(json:&serde_json::Value)->Result<Option<Self>,serde_json::Error>"
            ),
            "{tokens}"
        );
        // A known type whose payload fails to deserialize propagates the
        // serde error rather than being turned into "not a typed error".
        assert!(
            tokens.contains(
                "\"not_found\"=>{serde_json::from_value::<NotFound>(json.clone()).map(|payload|Some(CustomError::NotFound(payload)))}"
            ),
            "{tokens}"
        );
        assert!(tokens.contains("_=>Ok(None)"), "{tokens}");
    }

    #[test]
    fn empty_index_generates_no_enum() {
        assert!(generate_error_type_enum(&PayloadIndex::default()).is_empty());
    }

    #[test]
    fn message_lookup_is_in_name_order() {
        let index = PayloadIndex::from_types("errors", [
            composite("b_error", 2, Some("@pgrpc_message Second"), vec![]),
            composite("a_error", 1, Some("@pgrpc_field(email)\n@pgrpc_message First"), vec![]),
            composite("no_message", 3, None, vec![]),
        ]);
        let tokens = squash(&generate_custom_error_message_lookup(&index));
        let a = tokens.find("\"a_error\"=>").expect("a_error arm");
        let b = tokens.find("\"b_error\"=>").expect("b_error arm");
        assert!(a < b, "{tokens}");
        assert!(!tokens.contains("no_message"), "{tokens}");
    }
}
