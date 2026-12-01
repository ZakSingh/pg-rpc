use crate::ident::sql_to_rs_ident;
use crate::ident::CaseType::Pascal;
use std::sync::LazyLock;
use proc_macro2::TokenStream;
use quote::ToTokens;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ops::Deref;

#[derive(Clone, Eq, Debug)]
pub struct SqlState(tokio_postgres::error::SqlState);

impl Default for SqlState {
    fn default() -> Self {
        Self(tokio_postgres::error::SqlState::RAISE_EXCEPTION)
    }
}

impl PartialEq for SqlState {
    fn eq(&self, other: &Self) -> bool {
        self.0.code() == other.0.code()
    }
}

impl Hash for SqlState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.code().hash(state); // Hashing only the string code
    }
}

impl PartialOrd for SqlState {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SqlState {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.code().cmp(other.0.code())
    }
}

impl Deref for SqlState {
    type Target = tokio_postgres::error::SqlState;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl SqlState {
    pub fn from_code(code: &str) -> Self {
        Self(tokio_postgres::error::SqlState::from_code(code))
    }

    /// The condition name (`unique_violation`, `no_data_found`) for a standard
    /// SQLSTATE; `None` for application-defined codes.
    pub fn symbolic_name(&self) -> Option<&'static str> {
        SQL_STATE_NAMES.get(self.0.code()).copied()
    }

    /// Rust identifier for this state: `UniqueViolation`, `NoDataFound`, or
    /// the raw code (`M0422`) when there is no standard name.
    pub fn rs_name(&self) -> TokenStream {
        sql_to_rs_ident(self.symbolic_name().unwrap_or(self.code()), Pascal)
    }
}

impl ToTokens for SqlState {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        tokens.extend(self.rs_name())
    }
}

/// Every condition in PostgreSQL's errcodes.txt as `(SQLSTATE, condition name)`,
/// ordered by code. A code with several names lists its primary name first
/// and its aliases after it. Both lookup directions are derived from this one
/// table, so they cannot drift apart.
///
/// Spans server versions: `72000 snapshot_too_old` (removed in 17) and
/// `25P04 transaction_timeout` (added in 17) are both present.
const SQL_STATES: &[(&str, &str)] = &[
    ("00000", "successful_completion"),
    ("01000", "warning"),
    ("01003", "warning_null_value_eliminated_in_set_function"),
    ("01004", "warning_string_data_right_truncation"),
    ("01006", "warning_privilege_not_revoked"),
    ("01007", "warning_privilege_not_granted"),
    ("01008", "warning_implicit_zero_bit_padding"),
    ("0100C", "warning_dynamic_result_sets_returned"),
    ("01P01", "warning_deprecated_feature"),
    ("02000", "no_data"),
    ("02001", "no_additional_dynamic_result_sets_returned"),
    ("03000", "sql_statement_not_yet_complete"),
    ("08000", "connection_exception"),
    ("08001", "sqlclient_unable_to_establish_sqlconnection"),
    ("08003", "connection_does_not_exist"),
    ("08004", "sqlserver_rejected_establishment_of_sqlconnection"),
    ("08006", "connection_failure"),
    ("08007", "transaction_resolution_unknown"),
    ("08P01", "protocol_violation"),
    ("09000", "triggered_action_exception"),
    ("0A000", "feature_not_supported"),
    ("0B000", "invalid_transaction_initiation"),
    ("0F000", "locator_exception"),
    ("0F001", "l_e_invalid_specification"),
    ("0L000", "invalid_grantor"),
    ("0LP01", "invalid_grant_operation"),
    ("0P000", "invalid_role_specification"),
    ("0Z000", "diagnostics_exception"),
    ("0Z002", "stacked_diagnostics_accessed_without_active_handler"),
    ("20000", "case_not_found"),
    ("21000", "cardinality_violation"),
    ("22000", "data_exception"),
    ("22001", "string_data_right_truncation"),
    ("22002", "null_value_no_indicator_parameter"),
    ("22003", "numeric_value_out_of_range"),
    ("22004", "null_value_not_allowed"),
    ("22005", "error_in_assignment"),
    ("22007", "invalid_datetime_format"),
    ("22008", "datetime_field_overflow"),
    ("22008", "datetime_value_out_of_range"),
    ("22009", "invalid_time_zone_displacement_value"),
    ("2200B", "escape_character_conflict"),
    ("2200C", "invalid_use_of_escape_character"),
    ("2200D", "invalid_escape_octet"),
    ("2200F", "zero_length_character_string"),
    ("2200G", "most_specific_type_mismatch"),
    ("2200H", "sequence_generator_limit_exceeded"),
    ("2200L", "not_an_xml_document"),
    ("2200M", "invalid_xml_document"),
    ("2200N", "invalid_xml_content"),
    ("2200S", "invalid_xml_comment"),
    ("2200T", "invalid_xml_processing_instruction"),
    ("22010", "invalid_indicator_parameter_value"),
    ("22011", "substring_error"),
    ("22012", "division_by_zero"),
    ("22013", "invalid_preceding_or_following_size"),
    ("22014", "invalid_argument_for_ntile"),
    ("22015", "interval_field_overflow"),
    ("22016", "invalid_argument_for_nth_value"),
    ("22018", "invalid_character_value_for_cast"),
    ("22019", "invalid_escape_character"),
    ("2201B", "invalid_regular_expression"),
    ("2201E", "invalid_argument_for_log"),
    ("2201F", "invalid_argument_for_power_function"),
    ("2201G", "invalid_argument_for_width_bucket_function"),
    ("2201W", "invalid_row_count_in_limit_clause"),
    ("2201X", "invalid_row_count_in_result_offset_clause"),
    ("22021", "character_not_in_repertoire"),
    ("22022", "indicator_overflow"),
    ("22023", "invalid_parameter_value"),
    ("22024", "unterminated_c_string"),
    ("22025", "invalid_escape_sequence"),
    ("22026", "string_data_length_mismatch"),
    ("22027", "trim_error"),
    ("2202E", "array_element_error"),
    ("2202E", "array_subscript_error"),
    ("2202G", "invalid_tablesample_repeat"),
    ("2202H", "invalid_tablesample_argument"),
    ("22030", "duplicate_json_object_key_value"),
    ("22031", "invalid_argument_for_sql_json_datetime_function"),
    ("22032", "invalid_json_text"),
    ("22033", "invalid_sql_json_subscript"),
    ("22034", "more_than_one_sql_json_item"),
    ("22035", "no_sql_json_item"),
    ("22036", "non_numeric_sql_json_item"),
    ("22037", "non_unique_keys_in_a_json_object"),
    ("22038", "singleton_sql_json_item_required"),
    ("22039", "sql_json_array_not_found"),
    ("2203A", "sql_json_member_not_found"),
    ("2203B", "sql_json_number_not_found"),
    ("2203C", "sql_json_object_not_found"),
    ("2203D", "too_many_json_array_elements"),
    ("2203E", "too_many_json_object_members"),
    ("2203F", "sql_json_scalar_required"),
    ("2203G", "sql_json_item_cannot_be_cast_to_target_type"),
    ("22P01", "floating_point_exception"),
    ("22P02", "invalid_text_representation"),
    ("22P03", "invalid_binary_representation"),
    ("22P04", "bad_copy_file_format"),
    ("22P05", "untranslatable_character"),
    ("22P06", "nonstandard_use_of_escape_character"),
    ("23000", "integrity_constraint_violation"),
    ("23001", "restrict_violation"),
    ("23502", "not_null_violation"),
    ("23503", "foreign_key_violation"),
    ("23505", "unique_violation"),
    ("23514", "check_violation"),
    ("23P01", "exclusion_violation"),
    ("24000", "invalid_cursor_state"),
    ("25000", "invalid_transaction_state"),
    ("25001", "active_sql_transaction"),
    ("25002", "branch_transaction_already_active"),
    ("25003", "inappropriate_access_mode_for_branch_transaction"),
    ("25004", "inappropriate_isolation_level_for_branch_transaction"),
    ("25005", "no_active_sql_transaction_for_branch_transaction"),
    ("25006", "read_only_sql_transaction"),
    ("25007", "schema_and_data_statement_mixing_not_supported"),
    ("25008", "held_cursor_requires_same_isolation_level"),
    ("25P01", "no_active_sql_transaction"),
    ("25P02", "in_failed_sql_transaction"),
    ("25P03", "idle_in_transaction_session_timeout"),
    ("25P04", "transaction_timeout"),
    ("26000", "invalid_sql_statement_name"),
    ("26000", "undefined_pstatement"),
    ("27000", "triggered_data_change_violation"),
    ("28000", "invalid_authorization_specification"),
    ("28P01", "invalid_password"),
    ("2B000", "dependent_privilege_descriptors_still_exist"),
    ("2BP01", "dependent_objects_still_exist"),
    ("2D000", "invalid_transaction_termination"),
    ("2F000", "sql_routine_exception"),
    ("2F002", "s_r_e_modifying_sql_data_not_permitted"),
    ("2F003", "s_r_e_prohibited_sql_statement_attempted"),
    ("2F004", "s_r_e_reading_sql_data_not_permitted"),
    ("2F005", "s_r_e_function_executed_no_return_statement"),
    ("34000", "invalid_cursor_name"),
    ("34000", "undefined_cursor"),
    ("38000", "external_routine_exception"),
    ("38001", "e_r_e_containing_sql_not_permitted"),
    ("38002", "e_r_e_modifying_sql_data_not_permitted"),
    ("38003", "e_r_e_prohibited_sql_statement_attempted"),
    ("38004", "e_r_e_reading_sql_data_not_permitted"),
    ("39000", "external_routine_invocation_exception"),
    ("39001", "e_r_i_e_invalid_sqlstate_returned"),
    ("39004", "e_r_i_e_null_value_not_allowed"),
    ("39P01", "e_r_i_e_trigger_protocol_violated"),
    ("39P02", "e_r_i_e_srf_protocol_violated"),
    ("39P03", "e_r_i_e_event_trigger_protocol_violated"),
    ("3B000", "savepoint_exception"),
    ("3B001", "s_e_invalid_specification"),
    ("3D000", "invalid_catalog_name"),
    ("3D000", "undefined_database"),
    ("3F000", "invalid_schema_name"),
    ("3F000", "undefined_schema"),
    ("40000", "transaction_rollback"),
    ("40001", "t_r_serialization_failure"),
    ("40002", "t_r_integrity_constraint_violation"),
    ("40003", "t_r_statement_completion_unknown"),
    ("40P01", "t_r_deadlock_detected"),
    ("42000", "syntax_error_or_access_rule_violation"),
    ("42501", "insufficient_privilege"),
    ("42601", "syntax_error"),
    ("42602", "invalid_name"),
    ("42611", "invalid_column_definition"),
    ("42622", "name_too_long"),
    ("42701", "duplicate_column"),
    ("42702", "ambiguous_column"),
    ("42703", "undefined_column"),
    ("42704", "undefined_object"),
    ("42710", "duplicate_object"),
    ("42712", "duplicate_alias"),
    ("42723", "duplicate_function"),
    ("42725", "ambiguous_function"),
    ("42803", "grouping_error"),
    ("42804", "datatype_mismatch"),
    ("42809", "wrong_object_type"),
    ("42830", "invalid_foreign_key"),
    ("42846", "cannot_coerce"),
    ("42883", "undefined_function"),
    ("428C9", "generated_always"),
    ("42939", "reserved_name"),
    ("42P01", "undefined_table"),
    ("42P02", "undefined_parameter"),
    ("42P03", "duplicate_cursor"),
    ("42P04", "duplicate_database"),
    ("42P05", "duplicate_pstatement"),
    ("42P06", "duplicate_schema"),
    ("42P07", "duplicate_table"),
    ("42P08", "ambiguous_parameter"),
    ("42P09", "ambiguous_alias"),
    ("42P10", "invalid_column_reference"),
    ("42P11", "invalid_cursor_definition"),
    ("42P12", "invalid_database_definition"),
    ("42P13", "invalid_function_definition"),
    ("42P14", "invalid_pstatement_definition"),
    ("42P15", "invalid_schema_definition"),
    ("42P16", "invalid_table_definition"),
    ("42P17", "invalid_object_definition"),
    ("42P18", "indeterminate_datatype"),
    ("42P19", "invalid_recursion"),
    ("42P20", "windowing_error"),
    ("42P21", "collation_mismatch"),
    ("42P22", "indeterminate_collation"),
    ("44000", "with_check_option_violation"),
    ("53000", "insufficient_resources"),
    ("53100", "disk_full"),
    ("53200", "out_of_memory"),
    ("53300", "too_many_connections"),
    ("53400", "configuration_limit_exceeded"),
    ("54000", "program_limit_exceeded"),
    ("54001", "statement_too_complex"),
    ("54011", "too_many_columns"),
    ("54023", "too_many_arguments"),
    ("55000", "object_not_in_prerequisite_state"),
    ("55006", "object_in_use"),
    ("55P02", "cant_change_runtime_param"),
    ("55P03", "lock_not_available"),
    ("55P04", "unsafe_new_enum_value_usage"),
    ("57000", "operator_intervention"),
    ("57014", "query_canceled"),
    ("57P01", "admin_shutdown"),
    ("57P02", "crash_shutdown"),
    ("57P03", "cannot_connect_now"),
    ("57P04", "database_dropped"),
    ("57P05", "idle_session_timeout"),
    ("58000", "system_error"),
    ("58030", "io_error"),
    ("58P01", "undefined_file"),
    ("58P02", "duplicate_file"),
    ("72000", "snapshot_too_old"),
    ("F0000", "config_file_error"),
    ("F0001", "lock_file_exists"),
    ("HV000", "fdw_error"),
    ("HV001", "fdw_out_of_memory"),
    ("HV002", "fdw_dynamic_parameter_value_needed"),
    ("HV004", "fdw_invalid_data_type"),
    ("HV005", "fdw_column_name_not_found"),
    ("HV006", "fdw_invalid_data_type_descriptors"),
    ("HV007", "fdw_invalid_column_name"),
    ("HV008", "fdw_invalid_column_number"),
    ("HV009", "fdw_invalid_use_of_null_pointer"),
    ("HV00A", "fdw_invalid_string_format"),
    ("HV00B", "fdw_invalid_handle"),
    ("HV00C", "fdw_invalid_option_index"),
    ("HV00D", "fdw_invalid_option_name"),
    ("HV00J", "fdw_option_name_not_found"),
    ("HV00K", "fdw_reply_handle"),
    ("HV00L", "fdw_unable_to_create_execution"),
    ("HV00M", "fdw_unable_to_create_reply"),
    ("HV00N", "fdw_unable_to_establish_connection"),
    ("HV00P", "fdw_no_schemas"),
    ("HV00Q", "fdw_schema_not_found"),
    ("HV00R", "fdw_table_not_found"),
    ("HV010", "fdw_function_sequence_error"),
    ("HV014", "fdw_too_many_handles"),
    ("HV021", "fdw_inconsistent_descriptor_information"),
    ("HV024", "fdw_invalid_attribute_value"),
    ("HV090", "fdw_invalid_string_length_or_buffer_length"),
    ("HV091", "fdw_invalid_descriptor_field_identifier"),
    ("P0000", "plpgsql_error"),
    ("P0001", "raise_exception"),
    ("P0002", "no_data_found"),
    ("P0003", "too_many_rows"),
    ("P0004", "assert_failure"),
    ("XX000", "internal_error"),
    ("XX001", "data_corrupted"),
    ("XX002", "index_corrupted"),
];

/// SQLSTATE -> condition name (the first name listed wins for the few codes
/// that have an alias).
pub static SQL_STATE_NAMES: LazyLock<HashMap<&'static str, &'static str>> = LazyLock::new(|| {
    let mut names = HashMap::with_capacity(SQL_STATES.len());
    for &(code, name) in SQL_STATES {
        names.entry(code).or_insert(name);
    }
    names
});

/// Condition name -> SQLSTATE, for every name including aliases.
pub static SYM_SQL_STATE_TO_CODE: LazyLock<HashMap<&'static str, &'static str>> =
    LazyLock::new(|| SQL_STATES.iter().map(|&(code, name)| (name, code)).collect());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_name_maps_back_to_its_code() {
        assert_eq!(
            SYM_SQL_STATE_TO_CODE.len(),
            SQL_STATES.len(),
            "duplicate condition name"
        );
        for &(code, name) in SQL_STATES {
            assert_eq!(SYM_SQL_STATE_TO_CODE[name], code);
            assert_eq!(code.len(), 5, "{code}");
            // The primary name of a code round-trips.
            let primary = SQL_STATE_NAMES[code];
            assert_eq!(SYM_SQL_STATE_TO_CODE[primary], code);
        }
    }

    #[test]
    fn aliases_resolve_and_primary_name_wins() {
        // Six codes have two names; the first listed is the one reported.
        for (alias, code, primary) in [
            ("array_subscript_error", "2202E", "array_element_error"),
            ("datetime_value_out_of_range", "22008", "datetime_field_overflow"),
            ("undefined_cursor", "34000", "invalid_cursor_name"),
            ("undefined_database", "3D000", "invalid_catalog_name"),
            ("undefined_pstatement", "26000", "invalid_sql_statement_name"),
            ("undefined_schema", "3F000", "invalid_schema_name"),
        ] {
            assert_eq!(SYM_SQL_STATE_TO_CODE[alias], code);
            assert_eq!(SQL_STATE_NAMES[code], primary);
        }
        assert_eq!(SQL_STATE_NAMES.len(), 261);
        assert_eq!(SYM_SQL_STATE_TO_CODE.len(), 267);
    }

    #[test]
    fn version_specific_conditions_are_both_present() {
        assert_eq!(SYM_SQL_STATE_TO_CODE["snapshot_too_old"], "72000");
        assert_eq!(SYM_SQL_STATE_TO_CODE["transaction_timeout"], "25P04");
        assert_eq!(
            SqlState::from_code("23505").symbolic_name(),
            Some("unique_violation")
        );
        assert_eq!(SqlState::from_code("M0422").symbolic_name(), None);
    }
}
