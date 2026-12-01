use crate::codegen::OID;
use crate::config::TaskQueueConfig;
use crate::db::SchemaComposite;
use crate::ident::{sql_to_rs_string, CaseType};
use crate::payload::{payload_struct, PayloadIndex};
use crate::pg_type::PgType;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use std::collections::BTreeMap;

/// The task payload structs and the `TaskPayload` enum over them. Nothing
/// without task types.
pub fn generate_task_enum(
    task_index: &PayloadIndex,
    types: &BTreeMap<OID, PgType>,
    task_config: &TaskQueueConfig,
) -> TokenStream {
    if task_index.is_empty() {
        return TokenStream::new();
    }

    // First, generate all payload structs
    let payload_structs: Vec<TokenStream> = task_index
        .values()
        .map(|task_type| {
            payload_struct(task_type, task_index.schema(), &payload_struct_name(task_type), types)
        })
        .collect();

    // Then generate enum variants (which now reference the payload structs)
    let variants: Vec<TokenStream> = task_index
        .values()
        .map(generate_task_variant)
        .collect();

    let task_name_column = &task_config.task_name_column;
    let payload_column = &task_config.payload_column;

    // Generate match arms for from_database_row
    let from_arms: Vec<TokenStream> = task_index
        .values()
        .map(|task_type| {
            let task_name = &task_type.name;

            quote! {
                #task_name => {
                    let tagged_value = serde_json::json!({
                        #task_name_column: task_name,
                        #payload_column: payload
                    });
                    serde_json::from_value(tagged_value)
                }
            }
        })
        .collect();

    // Generate match arms for task_name method (now handling tuple variants)
    let name_arms: Vec<TokenStream> = task_index
        .values()
        .map(|task_type| {
            let task_name = &task_type.name;
            let variant_name = format_ident!("{}", sql_to_rs_string(task_name, CaseType::Pascal));

            quote! {
                TaskPayload::#variant_name(_) => #task_name
            }
        })
        .collect();
    let full_table_name = task_config.full_table_name();
    let task_schema = &task_config.schema;

    let enum_doc = format!(
        "Task payload enum generated from PostgreSQL composite types in the '{}' schema.\n\nThis enum is designed to work with a task queue table '{}' with the following structure:\n- {}: TEXT (task type identifier)\n- {}: JSONB (task payload data)\n\nTask types are defined as composite types in the '{}' schema and automatically\nconverted to strongly-typed Rust enum variants.",
        task_schema, full_table_name, task_name_column, payload_column, task_schema
    );

    let enum_code = quote! {
        // Generate all payload structs first
        #(#payload_structs)*

        #[doc = #enum_doc]
        #[non_exhaustive]
        #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
        #[serde(tag = #task_name_column, content = #payload_column)]
        pub enum TaskPayload {
            #(#variants),*
        }

        impl TaskPayload {
            /// Get the task type name for this payload
            pub fn task_name(&self) -> &'static str {
                match self {
                    #(#name_arms),*
                }
            }

            /// Deserialize a task payload from database row data
            pub fn from_database_row(task_name: &str, payload: serde_json::Value) -> Result<Self, serde_json::Error> {
                match task_name {
                    #(#from_arms),*,
                    _ => {
                        // Create a JSON object that will fail to deserialize into TaskPayload
                        let error_json = serde_json::json!({
                            #task_name_column: format!("__unknown_task_{}", task_name),
                            #payload_column: {}
                        });
                        serde_json::from_value(error_json)
                    }
                }
            }

            /// Get the configured task queue table name
            pub const fn table_name() -> &'static str {
                #full_table_name
            }

            /// Get the configured task name column
            pub const fn task_name_column() -> &'static str {
                #task_name_column
            }

            /// Get the configured payload column
            pub const fn payload_column() -> &'static str {
                #payload_column
            }
        }
    };

    enum_code
}

/// `{Task}Payload`
fn payload_struct_name(task_type: &SchemaComposite) -> proc_macro2::Ident {
    format_ident!("{}Payload", sql_to_rs_string(&task_type.name, CaseType::Pascal))
}

/// Generate a single task variant: a tuple variant wrapping the payload
/// struct (which exists, empty, even for a task with no fields).
fn generate_task_variant(task_type: &SchemaComposite) -> TokenStream {
    let variant_name = format_ident!("{}", sql_to_rs_string(&task_type.name, CaseType::Pascal));
    let payload_struct_name = payload_struct_name(task_type);
    let task_name = &task_type.name;

    quote! {
        #[serde(rename = #task_name)]
        #variant_name(#payload_struct_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_support::{composite, field};

    const TEXT: OID = 25;
    const INT4: OID = 23;
    const TIMESTAMPTZ: OID = 1184;
    const DATE: OID = 1082;

    fn types() -> BTreeMap<OID, PgType> {
        BTreeMap::from([
            (TEXT, PgType::Text),
            (INT4, PgType::Int32),
            (TIMESTAMPTZ, PgType::Timestamptz),
            (DATE, PgType::Date),
        ])
    }

    fn config() -> TaskQueueConfig {
        TaskQueueConfig::new("tasks")
    }

    /// Token text with all whitespace removed, so assertions do not depend on
    /// how `quote` spaces tokens.
    fn squash(tokens: &TokenStream) -> String {
        tokens.to_string().split_whitespace().collect()
    }

    fn payload_struct(task_type: &SchemaComposite) -> String {
        squash(&super::payload_struct(task_type, "tasks", &payload_struct_name(task_type), &types()))
    }

    #[test]
    fn payload_fields_are_optional_unless_annotated() {
        let task = composite(
            "create_authorization",
            1,
            Some("Creates the authorization. @pgrpc_not_null(payment_method_id, stripe_customer_id)"),
            vec![
                field("payment_method_id", TEXT, None),
                field("stripe_customer_id", TEXT, None),
                field("attempt", INT4, Some("@pgrpc_not_null")),
                field("optional_field", TEXT, None),
            ],
        );
        let generated = payload_struct(&task);

        assert!(generated.contains("pubstructCreateAuthorizationPayload{"), "{generated}");
        for expected in [
            r#"#[serde(rename="payment_method_id")]pubpayment_method_id:String"#,
            r#"#[serde(rename="stripe_customer_id")]pubstripe_customer_id:String"#,
            r#"#[serde(rename="attempt")]pubattempt:i32"#,
            r#"#[serde(rename="optional_field",default)]puboptional_field:Option<String>"#,
        ] {
            assert!(generated.contains(expected), "missing {expected} in {generated}");
        }
    }

    #[test]
    fn datetime_fields_get_serde_with_attributes() {
        let task = composite(
            "schedule",
            1,
            Some("@pgrpc_not_null(run_at, on_day)"),
            vec![
                field("run_at", TIMESTAMPTZ, None),
                field("maybe_at", TIMESTAMPTZ, None),
                field("on_day", DATE, None),
                field("maybe_day", DATE, None),
            ],
        );
        let generated = payload_struct(&task);

        for expected in [
            r#"#[serde(rename="run_at")]#[serde(with="time::serde::rfc3339")]pubrun_at:"#,
            r#"#[serde(rename="maybe_at",default)]#[serde(with="time::serde::rfc3339::option")]pubmaybe_at:Option<"#,
            r#"#[serde(rename="on_day")]#[serde(with="date_serde")]pubon_day:"#,
            r#"#[serde(rename="maybe_day",default)]#[serde(with="date_serde::option")]pubmaybe_day:Option<"#,
        ] {
            assert!(generated.contains(expected), "missing {expected} in {generated}");
        }
    }

    #[test]
    fn field_of_unintrospected_type_is_json_value_not_a_guess() {
        // `timestamp` used to be guessed as `OffsetDateTime` and anything
        // unrecognised as `String`; both fail on real payloads.
        let task = composite(
            "odd",
            1,
            None,
            vec![field("when_local", 999_998, None), field("thing", 999_999, Some("@pgrpc_not_null"))],
        );
        let generated = payload_struct(&task);
        assert!(
            generated.contains("pubwhen_local:Option<serde_json::Value>"),
            "{generated}"
        );
        assert!(generated.contains("pubthing:serde_json::Value"), "{generated}");
        assert!(!generated.contains("String") && !generated.contains("OffsetDateTime"));
    }

    #[test]
    fn task_without_fields_gets_an_empty_payload_struct_and_a_tuple_variant() {
        let task = composite("shipment_created", 1, None, vec![]);
        assert!(payload_struct(&task).contains("pubstructShipmentCreatedPayload{}"));
        assert_eq!(
            squash(&generate_task_variant(&task)),
            r#"#[serde(rename="shipment_created")]ShipmentCreated(ShipmentCreatedPayload)"#
        );
    }

    #[test]
    fn enum_covers_every_task_in_name_order() {
        let index = PayloadIndex::from_types("tasks", [
            composite("send_verification_code", 2, None, vec![field("email", TEXT, None)]),
            composite("cleanup_files", 1, None, vec![]),
        ]);
        let generated = squash(&generate_task_enum(&index, &types(), &config()));

        // Payload structs, variants, and both match-arm lists.
        for expected in [
            "pubstructCleanupFilesPayload{}",
            "pubstructSendVerificationCodePayload{",
            r#"#[serde(tag="task_name",content="payload")]pubenumTaskPayload{"#,
            r#"#[serde(rename="cleanup_files")]CleanupFiles(CleanupFilesPayload),#[serde(rename="send_verification_code")]SendVerificationCode(SendVerificationCodePayload)"#,
            r#"TaskPayload::CleanupFiles(_)=>"cleanup_files",TaskPayload::SendVerificationCode(_)=>"send_verification_code""#,
            r#""cleanup_files"=>{lettagged_value=serde_json::json!({"task_name":task_name,"payload":payload});"#,
            r#"pubconstfntable_name()->&'staticstr{"mq.task"}"#,
        ] {
            assert!(generated.contains(expected), "missing {expected} in {generated}");
        }
    }

    #[test]
    fn user_defined_field_types_are_named_through_their_schema_module() {
        let mut types = types();
        types.insert(
            5000,
            PgType::Enum {
                schema: "billing".to_string(),
                name: "currency".to_string(),
                variants: vec!["usd".to_string()],
                comment: None,
            },
        );
        let index = PayloadIndex::from_types(
            "tasks",
            [composite("charge", 1, None, vec![field("currency", 5000, None)])],
        );
        let generated = squash(&generate_task_enum(&index, &types, &config()));
        assert!(generated.contains("pubcurrency:Option<super::billing::Currency>"), "{generated}");
    }

    #[test]
    fn nothing_is_generated_without_tasks() {
        assert!(generate_task_enum(&PayloadIndex::default(), &types(), &config()).is_empty());
    }
}
