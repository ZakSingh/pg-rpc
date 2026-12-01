//! What is known about Postgres's built-in functions, in one place for the
//! analyzers that ask: which are aggregates, which return a set, which
//! return exactly one value, and when a result can be NULL.
//!
//! A call means the builtin when it is unqualified or qualified with
//! `pg_catalog` ([`builtin_name`]). A name in none of the tables is unknown,
//! and every analyzer treats unknown conservatively.

use crate::ast;
use pg_query::protobuf as pb;

/// The name of a function call, if the call can be taken to mean the builtin
/// of that name: unqualified, or qualified with `pg_catalog` (which is how
/// the parser spells SQL-syntax calls such as `EXTRACT(…)`). A call qualified
/// with any other schema is a user function that merely shares the name.
pub(crate) fn builtin_name(funcname: &[pb::Node]) -> Option<&str> {
    match funcname {
        [name] => ast::string_value(name),
        [schema, name] if ast::string_value(schema) == Some("pg_catalog") => ast::string_value(name),
        _ => None,
    }
}

/// A built-in aggregate. Called without `OVER`, and with no GROUP BY, it
/// makes its query return exactly one row.
pub(crate) fn is_aggregate(name: &str) -> bool {
    AGGREGATES.contains(&name)
}

/// A built-in set-returning function. In a target list it multiplies rows.
pub(crate) fn is_set_returning(name: &str) -> bool {
    SET_RETURNING.contains(&name)
}

/// A built-in function known to return exactly one value per call.
pub(crate) fn is_scalar(name: &str) -> bool {
    !is_aggregate(name) && (SCALARS.contains(&name) || builtin_function_rule(name).is_some())
}

/// A built-in known not to return a set: an aggregate or a scalar.
pub(crate) fn returns_no_set(name: &str) -> bool {
    is_aggregate(name) || is_scalar(name)
}

/// Built-in aggregates. A call to one of these without `OVER` collapses the
/// query to a single group.
const AGGREGATES: &[&str] = &[
    "count", "sum", "avg", "min", "max", "array_agg", "string_agg", "bool_and", "bool_or",
    "every", "bit_and", "bit_or", "bit_xor", "json_agg", "jsonb_agg", "json_agg_strict",
    "jsonb_agg_strict", "json_object_agg", "jsonb_object_agg", "json_object_agg_strict",
    "jsonb_object_agg_strict", "json_object_agg_unique", "jsonb_object_agg_unique", "xmlagg",
    "any_value", "range_agg", "range_intersect_agg", "stddev", "stddev_pop", "stddev_samp",
    "variance", "var_pop", "var_samp", "corr", "covar_pop", "covar_samp",
];

/// Built-in set-returning functions. In a target list these multiply rows.
const SET_RETURNING: &[&str] = &[
    "unnest", "generate_series", "generate_subscripts", "regexp_matches",
    "regexp_split_to_table", "string_to_table", "json_array_elements", "jsonb_array_elements",
    "json_array_elements_text", "jsonb_array_elements_text", "json_each", "jsonb_each",
    "json_each_text", "jsonb_each_text", "json_object_keys", "jsonb_object_keys",
    "json_populate_recordset", "jsonb_populate_recordset", "json_to_recordset",
    "jsonb_to_recordset", "jsonb_path_query", "ts_stat", "ts_parse", "ts_token_type",
    "ts_debug", "aclexplode", "xpath_table", "pg_listening_channels",
];

/// Built-in functions known to return exactly one value, besides those with a
/// nullability rule ([`builtin_function_rule`]).
const SCALARS: &[&str] = &[
    "now", "clock_timestamp", "statement_timestamp", "transaction_timestamp", "timeofday",
    "gen_random_uuid", "random", "version", "current_database", "current_schema",
    "current_setting", "set_config", "nextval", "currval", "setval", "lastval", "txid_current",
    "pg_advisory_lock", "pg_advisory_xact_lock", "pg_try_advisory_lock",
    "pg_try_advisory_xact_lock", "pg_advisory_unlock", "pg_notify", "lower", "upper", "length",
    "char_length", "concat", "concat_ws", "format", "md5", "abs", "round", "ceil", "floor",
    "trim", "btrim", "ltrim", "rtrim", "replace", "to_char", "to_date", "to_timestamp",
    "to_number", "date_trunc", "date_part", "age", "to_json", "to_jsonb", "row_to_json",
    "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array",
    "array_length", "cardinality", "array_append", "array_cat", "array_position",
    "pg_typeof", "nullif",
];

/// How a builtin function's result nullability follows from its arguments.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum FnRule {
    /// Never returns NULL, whatever the arguments.
    NeverNull,
    /// Returns NULL only if an argument is NULL.
    Strict,
    /// Returns NULL only if one of the first N arguments is NULL.
    StrictPrefix(usize),
    /// Can return NULL for non-NULL arguments.
    Nullable,
}

/// Nullability rule for the builtin scalar, aggregate and window functions we
/// know. Nothing in this table returns a set, which [`returns_no_set`] relies
/// on.
pub(crate) fn builtin_function_rule(name: &str) -> Option<FnRule> {
    use FnRule::*;
    Some(match name {
        // Aggregates that always return a value.
        "count" => NeverNull,

        // Window functions in the ranking/numbering family are NOT NULL
        // regardless of the PARTITION BY / ORDER BY contents. (`lag`/`lead`/
        // `first_value`/`last_value`/`nth_value` are not listed: they return
        // whatever the underlying expression yields, and NULL at the
        // partition edges.)
        "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" => NeverNull,
        // `ntile(NULL)` is NULL.
        "ntile" => Strict,

        // Aggregates that return NULL over empty (or all-NULL) input.
        "sum" | "avg" | "min" | "max" | "stddev" | "stddev_samp" | "stddev_pop" | "variance"
        | "var_samp" | "var_pop" | "bool_and" | "bool_or" | "every" | "array_agg"
        | "string_agg" | "json_agg" | "jsonb_agg" | "json_object_agg" | "jsonb_object_agg" => {
            Nullable
        }

        // Strict string functions: NULL in any arg → NULL out.
        "lower" | "upper" | "initcap" | "trim" | "ltrim" | "rtrim" | "btrim" | "substr"
        | "replace" | "translate" | "repeat" | "reverse" | "lpad" | "rpad" | "left" | "right"
        | "split_part" | "position" | "strpos" | "ascii" | "chr" | "md5" | "encode"
        | "decode" | "to_hex" | "quote_ident" | "quote_literal" | "quote_nullable"
        | "regexp_replace" | "regexp_split_to_array" | "starts_with" => Strict,

        // NULL when the pattern does not match. `substring` has a positional
        // form that is strict; see `is_function_nullable`.
        "regexp_match" | "substring" => Nullable,

        // Strict length/size functions.
        "length" | "char_length" | "character_length" | "bit_length" | "octet_length" => Strict,

        // `concat` skips NULL arguments and always returns a string (empty
        // when every arg is NULL).
        "concat" => NeverNull,
        // `concat_ws(sep, …)` is NULL for a NULL separator; `format(fmt, …)`
        // for a NULL format string. Their other arguments may be NULL.
        "concat_ws" | "format" => StrictPrefix(1),

        // Strict mathematical functions.
        "abs" | "ceil" | "ceiling" | "floor" | "round" | "trunc" | "sign" | "mod" | "power"
        | "sqrt" | "cbrt" | "exp" | "ln" | "log" | "log10" | "div" | "gcd" | "lcm" | "sin"
        | "cos" | "tan" | "asin" | "acos" | "atan" | "atan2" | "sinh" | "cosh" | "tanh"
        | "degrees" | "radians" => Strict,

        // Math constants / non-deterministic but never-NULL.
        "pi" | "random" => NeverNull,

        // Clock functions. (`CURRENT_TIMESTAMP` and friends are not function
        // calls in the parse tree; see the `SqlvalueFunction` arm.)
        "now" | "clock_timestamp" | "statement_timestamp" | "transaction_timestamp"
        | "timeofday" => NeverNull,

        // Strict date/time functions.
        "date_part" | "extract" | "date_trunc" | "age" | "to_char" | "to_date"
        | "to_timestamp" | "to_number" | "make_date" | "make_time" | "make_timestamp"
        | "make_timestamptz" | "make_interval" | "justify_days" | "justify_hours"
        | "justify_interval" | "isfinite" => Strict,

        // Array introspection functions return NULL for empty arrays or
        // out-of-bounds dimensions.
        "array_length" | "array_upper" | "array_lower" | "array_ndims" | "array_dims"
        | "array_position" => Nullable,

        // Array functions that return NULL only for NULL input.
        "cardinality" | "array_positions" | "array_remove" | "array_replace"
        | "array_append" | "array_prepend" | "array_cat" => Strict,

        // `array_to_string(array, delimiter [, null_string])` is NULL for a
        // NULL array or delimiter; `null_string` may be NULL.
        "array_to_string" => StrictPrefix(2),

        // JSON builders encode NULL arguments as JSON `null`.
        "json_build_object" | "jsonb_build_object" | "json_build_array"
        | "jsonb_build_array" => NeverNull,

        // Strict JSON functions.
        "json_object" | "jsonb_object" | "row_to_json" | "to_json" | "to_jsonb"
        | "array_to_json" | "jsonb_set" | "jsonb_insert" | "jsonb_strip_nulls"
        | "json_strip_nulls" | "jsonb_typeof" | "json_typeof" | "jsonb_array_length"
        | "json_array_length" | "jsonb_pretty" => Strict,

        // UUID generation: never NULL.
        "gen_random_uuid" | "uuid_generate_v1" | "uuid_generate_v1mc" | "uuid_generate_v4" => {
            NeverNull
        }

        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tables_do_not_contradict_each_other() {
        for name in SET_RETURNING {
            assert!(!is_aggregate(name), "{name} is listed as an aggregate and as set-returning");
            assert!(!SCALARS.contains(name), "{name} is listed as a scalar and as set-returning");
            assert!(
                builtin_function_rule(name).is_none(),
                "{name} returns a set but has a nullability rule"
            );
        }
        for name in AGGREGATES {
            assert!(!SCALARS.contains(name), "{name} is listed as an aggregate and as a scalar");
            assert!(!is_scalar(name) && returns_no_set(name));
        }
    }

    #[test]
    fn a_function_with_a_rule_is_a_scalar_unless_it_is_an_aggregate() {
        assert!(is_scalar("sqrt") && is_scalar("row_number") && is_scalar("nextval"));
        assert!(is_aggregate("count") && !is_scalar("count"));
        assert!(!returns_no_set("unnest") && !returns_no_set("no_such_function"));
    }

    #[test]
    fn only_unqualified_and_pg_catalog_calls_are_builtins() {
        let name = |sql: &str| {
            let parsed = pg_query::parse(&format!("SELECT {sql}")).unwrap();
            let mut found = None;
            ast::walk_statements(&parsed, &mut |node| {
                if let pb::node::Node::FuncCall(call) = node {
                    found = Some(builtin_name(&call.funcname).map(str::to_string));
                }
            });
            found.unwrap()
        };
        assert_eq!(name("lower(x)").as_deref(), Some("lower"));
        assert_eq!(name("pg_catalog.lower(x)").as_deref(), Some("lower"));
        assert_eq!(name("app.lower(x)"), None);
    }
}
