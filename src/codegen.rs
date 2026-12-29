use crate::annotations::{self, Site};
use crate::config::Config;
use crate::exceptions::PgException;
use crate::fn_index::FunctionIndex;
use crate::pg_type::{field_serde_attrs, unsupported_type, PgType};
use crate::rel_index::RelIndex;
use crate::ty_index::TypeIndex;
use crate::unified_error;
/// Postgres object ID
/// Uniquely identifies database objects
#[allow(clippy::upper_case_acronyms)] // spelled as Postgres spells it
pub type OID = u32;

/// Postgres schema identifier
pub type SchemaName = String;

use itertools::Itertools;
use proc_macro2::TokenStream;
use quote::quote;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

/// Module of the shared serde codecs for date and timestamp fields.
pub const DATETIME_SERDE_MODULE: &str = "datetime_serde";

/// `pub use` of the shared `date_serde` and `timestamp_serde` codecs, for a
/// generated module whose fields name them in `#[serde(with = "date_serde")]`.
/// They used to be defined in each such module, so this also keeps
/// `<module>::date_serde` resolving.
pub fn datetime_serde_reexport() -> TokenStream {
    // Unused in a module none of whose fields is a date or a timestamp.
    quote! {
        #[allow(unused_imports)]
        pub use super::datetime_serde::{date_serde, json_as, timestamp_serde};
    }
}

/// The `json_as` codecs: how a value inside JSON a query builds is read
/// when Postgres does not write it the way the value's own serde impl
/// reads. A float that is `NaN` or infinite is written as a string; a date
/// or a time has a format of its own, which a `#[serde(with)]` on a struct
/// field provides but nothing provides for an element of an array.
///
/// A codec is a type naming how to read another: `Seq<Opt<Float>>` reads a
/// `Vec<Option<f64>>`. A field uses one through
/// `#[serde(with = "json_as::As::<…>")]`, a column through `Via`.
const JSON_AS_MODULE: &str = r#"
pub mod json_as {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::marker::PhantomData;

    /// `Self` reads and writes a `T` as Postgres writes it in JSON.
    pub trait JsonAs<T> {
        fn serialize<S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error>;
        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error>;
    }

    /// For `#[serde(with = "json_as::As::<A>")]`.
    pub struct As<A>(PhantomData<A>);

    impl<A> As<A> {
        pub fn serialize<T, S>(value: &T, serializer: S) -> Result<S::Ok, S::Error>
        where
            A: JsonAs<T>,
            S: Serializer,
        {
            A::serialize(value, serializer)
        }

        pub fn deserialize<'de, T, D>(deserializer: D) -> Result<T, D::Error>
        where
            A: JsonAs<T>,
            D: Deserializer<'de>,
        {
            A::deserialize(deserializer)
        }
    }

    /// A `T` deserialized by the codec `A`.
    pub struct Via<A, T>(pub T, PhantomData<A>);

    impl<'de, A: JsonAs<T>, T> Deserialize<'de> for Via<A, T> {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            A::deserialize(deserializer).map(|value| Via(value, PhantomData))
        }
    }

    struct Ser<'a, A, T>(&'a T, PhantomData<A>);

    impl<A: JsonAs<T>, T> Serialize for Ser<'_, A, T> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            A::serialize(self.0, serializer)
        }
    }

    /// The value's own serde impl.
    pub struct Same;

    impl<T: Serialize + for<'de> Deserialize<'de>> JsonAs<T> for Same {
        fn serialize<S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
            value.serialize(serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
            T::deserialize(deserializer)
        }
    }

    /// `numeric`: a number. `Decimal`'s own serde impl reads one but writes
    /// a string, so a value that was read and is written again (into a page,
    /// a task payload, another query) would change type on the way. Written
    /// through `serde_json::Number`, which is exact with `serde_json`'s
    /// `arbitrary_precision` and goes through `f64` without it.
    pub struct Numeric;

    impl<T: Serialize + for<'de> Deserialize<'de> + std::fmt::Display> JsonAs<T> for Numeric {
        fn serialize<S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
            match value.to_string().parse::<serde_json::Number>() {
                Ok(number) => number.serialize(serializer),
                Err(_) => value.serialize(serializer),
            }
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
            T::deserialize(deserializer)
        }
    }

    /// `float4` / `float8`: a number, or one of the strings `"NaN"`,
    /// `"Infinity"` and `"-Infinity"`.
    pub struct Float;

    // Read through `serde_json::Value`, which knows a number however
    // `serde_json` is configured to carry one (`arbitrary_precision`).
    fn read_float<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        let not_a_float = |value: &serde_json::Value| serde::de::Error::custom(format!("{value} is not a float"));
        match serde_json::Value::deserialize(deserializer)? {
            serde_json::Value::Number(number) => {
                number.as_f64().ok_or_else(|| not_a_float(&serde_json::Value::Number(number.clone())))
            }
            serde_json::Value::String(text) => match text.as_str() {
                "NaN" => Ok(f64::NAN),
                "Infinity" => Ok(f64::INFINITY),
                "-Infinity" => Ok(f64::NEG_INFINITY),
                _ => Err(not_a_float(&serde_json::Value::String(text))),
            },
            other => Err(not_a_float(&other)),
        }
    }

    fn write_float<S: Serializer>(value: f64, serializer: S) -> Result<S::Ok, S::Error> {
        if value.is_nan() {
            serializer.serialize_str("NaN")
        } else if value == f64::INFINITY {
            serializer.serialize_str("Infinity")
        } else if value == f64::NEG_INFINITY {
            serializer.serialize_str("-Infinity")
        } else {
            serializer.serialize_f64(value)
        }
    }

    impl JsonAs<f64> for Float {
        fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
            write_float(*value, serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
            read_float(deserializer)
        }
    }

    impl JsonAs<f32> for Float {
        fn serialize<S: Serializer>(value: &f32, serializer: S) -> Result<S::Ok, S::Error> {
            if value.is_finite() {
                serializer.serialize_f32(*value)
            } else {
                write_float(f64::from(*value), serializer)
            }
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f32, D::Error> {
            read_float(deserializer).map(|value| value as f32)
        }
    }

    /// `timestamptz`, as RFC 3339.
    pub struct Timestamptz;

    impl JsonAs<time::OffsetDateTime> for Timestamptz {
        fn serialize<S: Serializer>(value: &time::OffsetDateTime, serializer: S) -> Result<S::Ok, S::Error> {
            time::serde::rfc3339::serialize(value, serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<time::OffsetDateTime, D::Error> {
            time::serde::rfc3339::deserialize(deserializer)
        }
    }

    /// `timestamp` without time zone.
    pub struct Timestamp;

    impl JsonAs<time::PrimitiveDateTime> for Timestamp {
        fn serialize<S: Serializer>(value: &time::PrimitiveDateTime, serializer: S) -> Result<S::Ok, S::Error> {
            super::timestamp_serde::serialize(value, serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<time::PrimitiveDateTime, D::Error> {
            super::timestamp_serde::deserialize(deserializer)
        }
    }

    /// `date`.
    pub struct Date;

    impl JsonAs<time::Date> for Date {
        fn serialize<S: Serializer>(value: &time::Date, serializer: S) -> Result<S::Ok, S::Error> {
            super::date_serde::serialize(value, serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<time::Date, D::Error> {
            super::date_serde::deserialize(deserializer)
        }
    }

    /// A value that can be `null`.
    pub struct Opt<A>(PhantomData<A>);

    impl<A: JsonAs<T>, T> JsonAs<Option<T>> for Opt<A> {
        fn serialize<S: Serializer>(value: &Option<T>, serializer: S) -> Result<S::Ok, S::Error> {
            value.as_ref().map(|value| Ser::<A, T>(value, PhantomData)).serialize(serializer)
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<T>, D::Error> {
            Ok(Option::<Via<A, T>>::deserialize(deserializer)?.map(|value| value.0))
        }
    }

    /// An array.
    pub struct Seq<A>(PhantomData<A>);

    impl<A: JsonAs<T>, T> JsonAs<Vec<T>> for Seq<A> {
        fn serialize<S: Serializer>(value: &Vec<T>, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_seq(value.iter().map(|value| Ser::<A, T>(value, PhantomData)))
        }

        fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<T>, D::Error> {
            Ok(Vec::<Via<A, T>>::deserialize(deserializer)?.into_iter().map(|value| value.0).collect())
        }
    }

    /// An object with any keys.
    pub struct Map<A>(PhantomData<A>);

    impl<A: JsonAs<T>, T> JsonAs<std::collections::HashMap<String, T>> for Map<A> {
        fn serialize<S: Serializer>(
            value: &std::collections::HashMap<String, T>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.collect_map(value.iter().map(|(key, value)| (key, Ser::<A, T>(value, PhantomData))))
        }

        fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<std::collections::HashMap<String, T>, D::Error> {
            Ok(std::collections::HashMap::<String, Via<A, T>>::deserialize(deserializer)?
                .into_iter()
                .map(|(key, value)| (key, value.0))
                .collect())
        }
    }

    /// An array of a fixed length: a codec per position.
    macro_rules! tuple_codec {
        ($(($codec:ident, $value:ident, $at:tt)),+) => {
            impl<$($codec, $value),+> JsonAs<($($value,)+)> for ($($codec,)+)
            where
                $($codec: JsonAs<$value>),+
            {
                fn serialize<S: Serializer>(value: &($($value,)+), serializer: S) -> Result<S::Ok, S::Error> {
                    ($(Ser::<$codec, $value>(&value.$at, PhantomData),)+).serialize(serializer)
                }

                fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<($($value,)+), D::Error> {
                    let value = <($(Via<$codec, $value>,)+)>::deserialize(deserializer)?;
                    Ok(($(value.$at.0,)+))
                }
            }
        };
    }

    tuple_codec!((A0, T0, 0));
    tuple_codec!((A0, T0, 0), (A1, T1, 1));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6), (A7, T7, 7));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6), (A7, T7, 7), (A8, T8, 8));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6), (A7, T7, 7), (A8, T8, 8), (A9, T9, 9));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6), (A7, T7, 7), (A8, T8, 8), (A9, T9, 9), (A10, T10, 10));
    tuple_codec!((A0, T0, 0), (A1, T1, 1), (A2, T2, 2), (A3, T3, 3), (A4, T4, 4), (A5, T5, 5), (A6, T6, 6), (A7, T7, 7), (A8, T8, 8), (A9, T9, 9), (A10, T10, 10), (A11, T11, 11));
}
"#;

/// `Query` for tuples of queries, appended to the `runtime` module.
const QUERY_TUPLES: &str = r#"
/// Several queries run as one, without the check that they only read:
/// what `(a, b, c).exec(&client)` does once it has made that check.
///
/// The statements are all sent before the first answer is waited for, so
/// the connection makes one round trip where running the queries in turn
/// makes one each. The outputs come back as a tuple in the same order; the
/// first error ends the wait, as the shared `PgRpcError`.
pub trait Queries {
    /// The queries' outputs, in order.
    type Output;

    /// Run the queries together, whether or not they are `READ_ONLY`.
    ///
    /// For reads that are not known to be (one that calls a `VOLATILE`
    /// function which only sets a session value, say), and for writes
    /// inside a transaction. By the time one statement has failed the
    /// others are already sent: outside a transaction a write among them
    /// is applied though the call reports another's error, where running
    /// them in turn would have stopped. Nor can one use what another
    /// returns.
    fn exec_unchecked<Client: GenericClient>(
        &self,
        client: &Client,
    ) -> impl std::future::Future<Output = Result<Self::Output, super::errors::PgRpcError>> + Send;
}

macro_rules! query_tuple {
    ($(($query:ident, $index:tt, $future:ident, $output:ident)),+) => {
        impl<$($query),+> Queries for ($($query,)+)
        where
            $($query: Query + Sync, $query::Output: Send,)+
        {
            type Output = ($($query::Output,)+);

            fn exec_unchecked<Client: GenericClient>(
                &self,
                client: &Client,
            ) -> impl std::future::Future<Output = Result<Self::Output, super::errors::PgRpcError>> + Send {
                async move {
                    use std::future::Future;
                    use std::task::Poll;
                    $(
                        let mut $future = std::pin::pin!(Query::exec(&self.$index, client));
                        let mut $output = None;
                    )+
                    // Polled in order, so the statements are sent in order.
                    std::future::poll_fn(|cx| -> Poll<Result<(), super::errors::PgRpcError>> {
                        $(
                            if $output.is_none() {
                                if let Poll::Ready(result) = $future.as_mut().poll(cx) {
                                    let result: Result<$query::Output, $query::Error> = result;
                                    match result {
                                        Ok(value) => $output = Some(value),
                                        Err(error) => return Poll::Ready(Err(error.into())),
                                    }
                                }
                            }
                        )+
                        if $($output.is_some())&&+ {
                            Poll::Ready(Ok(()))
                        } else {
                            Poll::Pending
                        }
                    })
                    .await?;
                    Ok(($($output.expect("every query has finished"),)+))
                }
            }
        }

        /// A tuple of read-only queries is a query: `(a, b, c).exec(&client)`
        /// runs them together (see [`Queries`]).
        ///
        /// Every query of the tuple has to be `READ_ONLY`, which is checked
        /// when the tuple is compiled, so that a failure can leave nothing
        /// half done. [`Queries::exec_unchecked`] runs any queries.
        impl<$($query),+> Query for ($($query,)+)
        where
            $($query: Query + Sync, $query::Output: Send,)+
        {
            type Output = ($($query::Output,)+);
            type Error = super::errors::PgRpcError;
            /// A tuple has no name of its own.
            const NAME: &'static str = "tuple";
            const READ_ONLY: bool = $($query::READ_ONLY)&&+;

            fn exec<Client: GenericClient>(
                &self,
                client: &Client,
            ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send {
                const {
                    assert!(
                        $($query::READ_ONLY)&&+,
                        "queries run together as a tuple must all be READ_ONLY (or use exec_unchecked)"
                    )
                };
                Queries::exec_unchecked(self, client)
            }
        }
    };
}

query_tuple!((A, 0, fa, a), (B, 1, fb, b));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c), (D, 3, fd, d));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c), (D, 3, fd, d), (E, 4, fe, e));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c), (D, 3, fd, d), (E, 4, fe, e), (F, 5, ff, f));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c), (D, 3, fd, d), (E, 4, fe, e), (F, 5, ff, f), (G, 6, fg, g));
query_tuple!((A, 0, fa, a), (B, 1, fb, b), (C, 2, fc, c), (D, 3, fd, d), (E, 4, fe, e), (F, 5, ff, f), (G, 6, fg, g), (H, 7, fh, h));
"#;

/// Codegen for the shared `datetime_serde` module: the `date_serde` and
/// `timestamp_serde` codecs for `time::Date` and `time::PrimitiveDateTime`.
fn generate_datetime_serde_module() -> TokenStream {
    let json_as: TokenStream = JSON_AS_MODULE.parse().expect("the json_as module is Rust");
    quote! {
        #json_as

        /// Custom serde module for time::Date using YYYY-MM-DD format
        pub mod date_serde {
            use serde::{self, Deserialize, Deserializer, Serializer};
            use time::Date;

            const FORMAT: &[time::format_description::FormatItem] = time::macros::format_description!("[year]-[month]-[day]");

            pub fn serialize<S>(date: &Date, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                let s = date.format(&FORMAT).map_err(serde::ser::Error::custom)?;
                serializer.serialize_str(&s)
            }

            pub fn deserialize<'de, D>(deserializer: D) -> Result<Date, D::Error>
            where
                D: Deserializer<'de>,
            {
                let s = String::deserialize(deserializer)?;
                Date::parse(&s, &FORMAT).map_err(serde::de::Error::custom)
            }

            pub mod option {
                use serde::{Deserialize, Deserializer, Serializer};
                use time::Date;

                const FORMAT: &[time::format_description::FormatItem] = time::macros::format_description!("[year]-[month]-[day]");

                pub fn serialize<S>(date: &Option<Date>, serializer: S) -> Result<S::Ok, S::Error>
                where
                    S: Serializer,
                {
                    match date {
                        Some(d) => {
                            let s = d.format(&FORMAT).map_err(serde::ser::Error::custom)?;
                            serializer.serialize_some(&s)
                        }
                        None => serializer.serialize_none(),
                    }
                }

                pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Date>, D::Error>
                where
                    D: Deserializer<'de>,
                {
                    let opt = Option::<String>::deserialize(deserializer)?;
                    opt.map(|s| Date::parse(&s, &FORMAT).map_err(serde::de::Error::custom)).transpose()
                }
            }
        }

        /// Custom serde module for time::PrimitiveDateTime (`timestamp`
        /// without time zone): ISO 8601 without an offset,
        /// `YYYY-MM-DDTHH:MM:SS.fff`. Fractional seconds are optional on input.
        pub mod timestamp_serde {
            use serde::{self, Deserialize, Deserializer, Serializer};
            use time::PrimitiveDateTime;

            const FORMAT: &[time::format_description::FormatItem] = time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]");
            const WHOLE_SECONDS: &[time::format_description::FormatItem] = time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]");

            fn parse<E: serde::de::Error>(s: &str) -> Result<PrimitiveDateTime, E> {
                PrimitiveDateTime::parse(s, &FORMAT)
                    .or_else(|_| PrimitiveDateTime::parse(s, &WHOLE_SECONDS))
                    .map_err(E::custom)
            }

            pub fn serialize<S>(value: &PrimitiveDateTime, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                let s = value.format(&FORMAT).map_err(serde::ser::Error::custom)?;
                serializer.serialize_str(&s)
            }

            pub fn deserialize<'de, D>(deserializer: D) -> Result<PrimitiveDateTime, D::Error>
            where
                D: Deserializer<'de>,
            {
                let s = String::deserialize(deserializer)?;
                parse(&s)
            }

            pub mod option {
                use serde::{Deserialize, Deserializer, Serializer};
                use time::PrimitiveDateTime;

                pub fn serialize<S>(value: &Option<PrimitiveDateTime>, serializer: S) -> Result<S::Ok, S::Error>
                where
                    S: Serializer,
                {
                    match value {
                        Some(v) => {
                            let s = v.format(&super::FORMAT).map_err(serde::ser::Error::custom)?;
                            serializer.serialize_some(&s)
                        }
                        None => serializer.serialize_none(),
                    }
                }

                pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<PrimitiveDateTime>, D::Error>
                where
                    D: Deserializer<'de>,
                {
                    let opt = Option::<String>::deserialize(deserializer)?;
                    opt.map(|s| super::parse(&s)).transpose()
                }
            }
        }
    }
}

/// `super::errors::DecodeError::at(item, column, index)`: the `map_err`
/// closure that attributes a `try_get` failure to one column.
pub(crate) fn decode_err(item: &str, column: &str, index: usize) -> TokenStream {
    quote! { super::errors::DecodeError::at(#item, #column, #index) }
}

/// One generated module, before it is written out.
///
/// The module file holds `header` (imports and anything shared) followed by
/// one `include!` per unit; each unit is a file of its own in a directory
/// named after the module. A unit is everything generated for one database
/// object: a type, a function with its error enum, a query.
///
/// The point of the split is rebuild time in the crate that compiles the
/// output. rustc's incremental cache is keyed on source positions, so in a
/// single file an edit to one query moves every item after it and invalidates
/// them all, along with whatever downstream crates instantiated from them.
/// With a file per unit, an edit stays in its own file.
#[derive(Default)]
pub struct Module {
    pub header: TokenStream,
    /// Keyed by file stem. Ordered, so the `include!` lines only change when
    /// a unit is added or removed.
    pub units: BTreeMap<String, TokenStream>,
}

impl Module {
    /// A module that is small or changes rarely enough to stay in one file.
    pub fn single(tokens: TokenStream) -> Self {
        Module { header: tokens, units: BTreeMap::new() }
    }

    /// Add the code for the object called `name`. Two objects whose names
    /// give the same file stem (a view and a function, overloads, names that
    /// differ only by case) share a unit.
    pub fn add_unit(&mut self, name: &str, tokens: TokenStream) {
        self.units.entry(unit_file_stem(name)).or_default().extend(tokens);
    }

    /// The module file and its unit files, as `(path relative to the output
    /// directory, source)`. The module file comes first.
    pub fn render(&self, module: &str) -> Vec<(String, String)> {
        let mut main = WARNING_IGNORES.to_string() + &format_tokens(&self.header);
        if !self.units.is_empty() {
            main.push('\n');
        }
        let mut files = Vec::with_capacity(self.units.len() + 1);
        for (stem, tokens) in &self.units {
            main.push_str(&format!("include!(\"{module}/{stem}.rs\");\n"));
            files.push((format!("{module}/{stem}.rs"), format_tokens(tokens)));
        }
        files.insert(0, (format!("{module}.rs"), main));
        files
    }
}

/// File stem for a unit: lowercase ASCII, so two units never differ only by
/// case (they would be one file on a case-insensitive filesystem).
fn unit_file_stem(name: &str) -> String {
    let mut stem: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' })
        .collect();
    // `<module>/mod.rs` next to `<module>.rs` is an ambiguous module file.
    if stem.is_empty() || stem == "mod" {
        stem.push('_');
    }
    stem
}

/// Format generated code one item per line group, so that an edit moves as
/// little as possible. Falls back to the raw token string if it does not
/// parse as a file.
fn format_tokens(tokens: &TokenStream) -> String {
    match syn::parse2::<syn::File>(tokens.clone()) {
        Ok(file) => prettyplease::unparse(&file),
        Err(_) => tokens.to_string(),
    }
}

/// Lint suppressions prepended to every generated module file.
/// How every generated module file begins, and has always begun: what
/// marks a file as pgrpc's own (see `remove_stale_modules`).
///
/// `dead_code` is the one lint generated code cannot avoid: nobody uses
/// every type, query and helper that is generated, and where the output is a
/// private module the compiler says so. Imports that may go unused carry
/// their own `#[allow]`.
pub const GENERATED_MODULE_PREFIX: &str = "#![allow(dead_code)]
";

const WARNING_IGNORES: &str = "#![allow(dead_code)]

";

/// Check every `@pgrpc_*` annotation the run has read: on all indexed
/// functions (so a stray tag on a helper is caught),
/// on the types being generated and their columns, and on constraints.
fn check_annotations(
    fn_index: &FunctionIndex,
    ty_index: &TypeIndex,
    rel_index: &RelIndex,
    config: &Config,
) -> anyhow::Result<()> {
    let mut problems: Vec<String> = Vec::new();

    for pg_fn in fn_index.values() {
        for problem in pg_fn.annotation_problems() {
            problems.push(format!("function {}.{}: {}", pg_fn.schema, pg_fn.name, problem));
        }
    }

    let errors_schema = config.errors.as_ref().map(|e| e.schema.as_str());
    for pg_type in ty_index.values() {
        match pg_type {
            PgType::Composite { schema, name, fields, comment, relkind, .. } => {
                let children: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
                if let Some(comment) = comment {
                    let site = Site::Type {
                        children: &children,
                        // A standalone composite type: nothing to infer from.
                        all: relkind.as_deref().is_none_or(|k| k == "c"),
                        message: errors_schema == Some(schema.as_str()),
                    };
                    for problem in annotations::check(comment, site) {
                        problems.push(format!("{schema}.{name}: {problem}"));
                    }
                }
                for field in fields {
                    if let Some(comment) = &field.comment {
                        for problem in annotations::check(comment, Site::Column) {
                            problems.push(format!("column {schema}.{name}.{}: {problem}", field.name));
                        }
                    }
                }
            }
            PgType::Domain { schema, name, comment: Some(comment), .. } => {
                for problem in annotations::check(comment, Site::Other("a domain")) {
                    problems.push(format!("domain {schema}.{name}: {problem}"));
                }
            }
            PgType::Enum { schema, name, comment: Some(comment), .. } => {
                for problem in annotations::check(comment, Site::Other("an enum")) {
                    problems.push(format!("enum {schema}.{name}: {problem}"));
                }
            }
            _ => {}
        }
    }

    for rel in rel_index.values() {
        for constraint in &rel.constraints {
            if let Some(comment) = constraint.comment() {
                for problem in annotations::check(comment, Site::Constraint) {
                    problems.push(format!(
                        "constraint {} on {}.{}: {}",
                        constraint.name(),
                        rel.id.schema(),
                        rel.id.name(),
                        problem
                    ));
                }
            }
        }
    }

    annotations::fail_on(problems)
}

/// The modules shared by all generated code, by module name.
type SharedModules = Vec<(&'static str, Module)>;

/// Generate the type modules, by schema, and the modules shared by all
/// generated code, by module name.
///
/// `table_constraints` are the constraints per table: the constraint enums,
/// and the arms that map a violation to them when a failed statement is
/// classified. `raised` is everything a query can raise, itself or through
/// the functions and triggers it reaches: what `PgRpcError` has variants for.
pub fn codegen_split(
    fn_index: &FunctionIndex,
    ty_index: &TypeIndex,
    rel_index: &RelIndex,
    table_constraints: &BTreeMap<crate::pg_id::PgId, Vec<crate::pg_constraint::Constraint>>,
    raised: &BTreeSet<PgException>,
    config: &Config,
) -> anyhow::Result<(BTreeMap<SchemaName, Module>, SharedModules)> {
    // An annotation that is unknown, malformed or on the wrong kind of
    // object fails the run, naming where it is.
    check_annotations(fn_index, ty_index, rel_index, config)?;

    let error_types_code = generate_unified_errors(table_constraints, raised, config);

    let mut schema_code: BTreeMap<SchemaName, Module> = BTreeMap::new();
    for (schema, units) in codegen_types(ty_index) {
        let module = schema_code.entry(schema).or_default();
        // Fields name the shared codecs in `#[serde(with = "date_serde")]`.
        module.header = datetime_serde_reexport();
        for (name, tokens) in units {
            module.add_unit(&name, tokens);
        }
    }

    let shared = shared_modules(error_types_code, config)
        .into_iter()
        .map(|(module, code)| (module, Module::single(code)))
        .collect();

    Ok((schema_code, shared))
}

/// The modules generated once and shared by every schema module, `queries`,
/// `tasks` and `custom_errors`, by module name.
fn shared_modules(
    error_types_code: TokenStream,
    config: &Config,
) -> Vec<(&'static str, TokenStream)> {
    vec![
        // The `Query` trait, and what prepares and runs a statement: every
        // query's `exec` goes through it, as `super::runtime::*`.
        ("runtime", generate_runtime_module(config)),
        // The unified error types.
        ("errors", error_types_code),
        // Null-probe helper. Used by the optional-group row decoder to
        // detect whether a LEFT JOIN'd group should be `None` without
        // committing to a concrete `FromSql` type for the sentinel column:
        // `super::nullable::NullProbe`.
        ("nullable", generate_nullable_module()),
        // By-name composite codec. Every generated `FromSql`/`ToSql` impl
        // for a composite type goes through it, as `super::composite::*`.
        ("composite", generate_composite_module()),
        // Cache invalidation for connections that outlive a schema change.
        ("schema_cache", generate_schema_cache_module()),
        // Serde codecs for date and timestamp fields, named by
        // `#[serde(with = ...)]` in every module that has such a field.
        (DATETIME_SERDE_MODULE, generate_datetime_serde_module()),
    ]
}

/// Codegen for the shared `runtime` module: the `Query` trait every query
/// struct implements, and what every query's `exec` does with the database,
/// so that it is compiled once per client type instead of once per query.
///
/// Each function prepares `sql` through the connection's statement cache and
/// runs it. `types` are the parameter types, or empty to let Postgres infer
/// them. With tracing, both round trips happen inside the caller's span; the
/// span is created by the query's `exec`, because a span's name is fixed
/// where the macro is written.
fn generate_runtime_module(config: &Config) -> TokenStream {
    let query_tuples: TokenStream = QUERY_TUPLES.parse().expect("the tuple impls are Rust");
    let (span_param, instrument, instrument_use) = if config.tracing {
        (
            quote! { span: tracing::Span, },
            quote! { .instrument(span) },
            quote! { use tracing::Instrument; },
        )
    } else {
        (quote! {}, quote! {}, quote! {})
    };

    quote! {
        use deadpool_postgres::GenericClient;
        use postgres_types::{ToSql, Type};
        use tokio_postgres::{Error, Row};
        #instrument_use

        /// A parameter whose Postgres type is a domain mapped to a Rust type
        /// of yours (`type_mapping`), where the statement asks for the
        /// domain's base type: Postgres does that wherever the parameter is
        /// compared rather than stored. A type that only accepts the domain,
        /// which is what `#[derive(ToSql)]` with `#[postgres(name = "...")]`
        /// gives, is handed the base type as the domain over it.
        pub struct DomainParam<'a, T> {
            pub value: &'a T,
            pub schema: &'static str,
            pub name: &'static str,
        }

        impl<T: std::fmt::Debug> std::fmt::Debug for DomainParam<'_, T> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.value.fmt(f)
            }
        }

        impl<T: ToSql> ToSql for DomainParam<'_, T> {
            fn to_sql(
                &self,
                ty: &Type,
                out: &mut postgres_types::private::BytesMut,
            ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
                if T::accepts(ty) {
                    return self.value.to_sql(ty, out);
                }
                let domain = Type::new(
                    self.name.to_string(),
                    0,
                    postgres_types::Kind::Domain(ty.clone()),
                    self.schema.to_string(),
                );
                if !T::accepts(&domain) {
                    return Err(Box::new(postgres_types::WrongType::new::<T>(ty.clone())));
                }
                self.value.to_sql(&domain, out)
            }

            fn accepts(_: &Type) -> bool {
                true
            }

            postgres_types::to_sql_checked!();
        }

        /// A query: its parameters, as a value that knows how to run.
        ///
        /// Every generated query struct implements this, next to an inherent
        /// `exec` that does the same, so calling a query needs no import.
        /// The trait is for code that is generic over queries: a wrapper
        /// that picks the connection, retries, or caches.
        pub trait Query {
            /// What the query returns: a row, an `Option` or `Vec` of them,
            /// `()` or a row count.
            type Output;
            /// The query's own error enum.
            type Error: std::error::Error + Into<super::errors::PgRpcError> + Send + Sync + 'static;
            /// The query's name in its SQL file.
            const NAME: &'static str;
            /// The query only reads, so it can run in a read-only
            /// transaction, on a read replica for one: it is a `SELECT`
            /// that takes no row locks and calls no `VOLATILE` function,
            /// directly or through a view. `false` when that is not known.
            const READ_ONLY: bool;

            /// Run the query on `client`.
            fn exec<C: GenericClient>(
                &self,
                client: &C,
            ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send;
        }

        #query_tuples

        /// Every row `sql` returns.
        pub async fn query<C: GenericClient>(
            client: &C,
            #span_param
            sql: &str,
            types: &[Type],
            params: &[&(dyn ToSql + Sync)],
        ) -> Result<Vec<Row>, Error> {
            async {
                let stmt = client.prepare_typed_cached(sql, types).await?;
                client.query(&stmt, params).await
            }
            #instrument
            .await
        }

        /// The row `sql` returns, if it returns one. More than one is an error.
        pub async fn query_opt<C: GenericClient>(
            client: &C,
            #span_param
            sql: &str,
            types: &[Type],
            params: &[&(dyn ToSql + Sync)],
        ) -> Result<Option<Row>, Error> {
            async {
                let stmt = client.prepare_typed_cached(sql, types).await?;
                client.query_opt(&stmt, params).await
            }
            #instrument
            .await
        }

        /// Run `sql`, for the number of rows it affected.
        pub async fn execute<C: GenericClient>(
            client: &C,
            #span_param
            sql: &str,
            types: &[Type],
            params: &[&(dyn ToSql + Sync)],
        ) -> Result<u64, Error> {
            async {
                let stmt = client.prepare_typed_cached(sql, types).await?;
                client.execute(&stmt, params).await
            }
            #instrument
            .await
        }
    }
}

/// Codegen for the shared `schema_cache` module.
///
/// A pooled connection remembers two things about the schema: tokio-postgres
/// caches each type's definition, and deadpool caches prepared statements,
/// which hold their own copy of the types they were prepared with. After a
/// migration both are stale. Reads cope (see the `composite` module), but a
/// composite is encoded from the cached attribute list, so writing one fails
/// until the connection forgets it.
///
/// Generated queries only get a `GenericClient`, which exposes neither
/// cache, so this is driven from the pool: the application calls
/// `invalidate()` when it learns the schema changed, and the `hook()` it
/// installed on each pool clears a connection's caches the next time that
/// connection is checked out.
fn generate_schema_cache_module() -> TokenStream {
    quote! {
        use std::sync::RwLock;
        use std::time::Instant;

        /// When the schema was last reported changed, process-wide.
        static INVALIDATED_AT: RwLock<Option<Instant>> = RwLock::new(None);

        /// Report that the database schema changed, for example on a
        /// migration tool's "apply committed" notification.
        ///
        /// Every pooled connection last checked out before this call drops
        /// its type and statement caches at its next checkout, on every pool
        /// in the process that has [`hook`] installed. A connection that is
        /// checked out right now keeps its caches until it is returned.
        pub fn invalidate() {
            *INVALIDATED_AT.write().unwrap() = Some(Instant::now());
        }

        /// Drop one connection's type and statement caches now.
        pub fn clear(client: &deadpool_postgres::ClientWrapper) {
            client.clear_type_cache();
            client.statement_cache.clear();
        }

        /// A `pre_recycle` hook that applies [`invalidate`] to the connection
        /// being checked out. Install it on every pool:
        ///
        /// ```ignore
        /// let pool = config
        ///     .builder(tls)?
        ///     .runtime(deadpool_postgres::Runtime::Tokio1)
        ///     .pre_recycle(schema_cache::hook())
        ///     .build()?;
        /// ```
        pub fn hook() -> deadpool_postgres::Hook {
            deadpool_postgres::Hook::sync_fn(|client, metrics| {
                // `recycled` is this connection's previous checkout; a
                // connection that has never been recycled dates from its
                // creation.
                let last_used = metrics.recycled.unwrap_or(metrics.created);
                let stale = INVALIDATED_AT
                    .read()
                    .unwrap()
                    .is_some_and(|at| last_used <= at);
                if stale {
                    clear(client);
                }
                Ok(())
            })
        }
    }
}

/// Codegen for the shared `composite` module: the by-name composite codec.
///
/// `postgres-derive` matches a Rust struct against the live catalog type
/// exactly, so appending an attribute to a composite makes every read and
/// write of it fail in clients generated before the change. This codec matches
/// attributes by name instead:
///
/// - `accepts` requires every attribute the client knows; extra ones are fine.
/// - `read` hands over the attributes the connection knows by name and skips
///   the rest. It also tolerates a value carrying more attributes than the
///   connection's cached type definition, which is what a connection opened
///   before the `ALTER TYPE` sees.
/// - `write` emits every catalog attribute in catalog order, sending NULL for
///   one the client was not generated with.
///
/// Removing, renaming or retyping an attribute still fails.
fn generate_composite_module() -> TokenStream {
    quote! {
        use postgres_types::private::BytesMut;
        use postgres_types::{Field, IsNull, Kind, Type};
        use std::error::Error;

        type BoxError = Box<dyn Error + Sync + Send>;

        /// The attributes of composite type `ty`, looking through a domain.
        pub fn fields(ty: &Type) -> Option<&[Field]> {
            let ty = match ty.kind() {
                Kind::Domain(inner) => inner,
                _ => ty,
            };
            match ty.kind() {
                Kind::Composite(fields) => Some(fields),
                _ => None,
            }
        }

        /// True if `ty` is a composite (or a domain over one) named one of
        /// `names` that has every attribute in `known` with an acceptable
        /// type. Attributes the client does not know are allowed.
        pub fn accepts(ty: &Type, names: &[&str], known: &[(&str, fn(&Type) -> bool)]) -> bool {
            if !names.contains(&ty.name()) {
                return false;
            }
            let Some(fields) = fields(ty) else {
                return false;
            };
            known.iter().all(|(name, accepts)| {
                fields
                    .iter()
                    .any(|f| f.name() == *name && accepts(f.type_()))
            })
        }

        fn read_i32(buf: &mut &[u8]) -> Result<i32, BoxError> {
            if buf.len() < 4 {
                return Err("invalid buffer size".into());
            }
            let (head, tail) = buf.split_at(4);
            *buf = tail;
            Ok(i32::from_be_bytes([head[0], head[1], head[2], head[3]]))
        }

        /// Decode a composite value, calling `visit` with each attribute and
        /// its raw value (`None` for NULL).
        ///
        /// A value may carry more attributes than `ty` lists: the connection
        /// caches a type's definition, so one opened before an attribute was
        /// appended still has the shorter list. The extra values are skipped.
        ///
        /// `visit` is a trait object so that this is compiled once, not once
        /// per composite type.
        pub fn read<'a>(
            ty: &Type,
            mut buf: &'a [u8],
            visit: &mut dyn FnMut(&Field, Option<&'a [u8]>) -> Result<(), BoxError>,
        ) -> Result<(), BoxError> {
            let fields = fields(ty).ok_or("not a composite type")?;
            let count = read_i32(&mut buf)?;
            if count < 0 || (count as usize) < fields.len() {
                return Err(format!(
                    "invalid field count for {}: {} vs {}",
                    ty.name(),
                    count,
                    fields.len()
                )
                .into());
            }
            for i in 0..count as usize {
                let oid = read_i32(&mut buf)? as u32;
                let len = read_i32(&mut buf)?;
                let raw = if len < 0 {
                    None
                } else {
                    let len = len as usize;
                    if len > buf.len() {
                        return Err("invalid buffer size".into());
                    }
                    let (head, tail) = buf.split_at(len);
                    buf = tail;
                    Some(head)
                };
                if let Some(field) = fields.get(i) {
                    if oid != field.type_().oid() {
                        return Err(format!(
                            "unexpected type for {}.{}: oid {} vs {}",
                            ty.name(),
                            field.name(),
                            oid,
                            field.type_().oid()
                        )
                        .into());
                    }
                    visit(field, raw)?;
                }
            }
            Ok(())
        }

        /// Encode a composite value. `visit` writes the attribute it is given
        /// and returns `Some`, or returns `None` for an attribute the client
        /// does not know, which is sent as NULL.
        pub fn write(
            ty: &Type,
            out: &mut BytesMut,
            visit: &mut dyn FnMut(&Field, &mut BytesMut) -> Option<Result<IsNull, BoxError>>,
        ) -> Result<IsNull, BoxError> {
            let fields = fields(ty).ok_or("not a composite type")?;
            out.extend_from_slice(&(fields.len() as i32).to_be_bytes());
            for field in fields {
                out.extend_from_slice(&field.type_().oid().to_be_bytes());
                let base = out.len();
                out.extend_from_slice(&[0; 4]);
                let is_null = match visit(field, out) {
                    Some(result) => result?,
                    None => IsNull::Yes,
                };
                let len = match is_null {
                    IsNull::Yes => {
                        out.truncate(base + 4);
                        -1
                    }
                    IsNull::No => i32::try_from(out.len() - base - 4)
                        .map_err(|_| "value too large to transmit")?,
                };
                out[base..base + 4].copy_from_slice(&len.to_be_bytes());
            }
            Ok(IsNull::No)
        }

        /// Error for an attribute the client needs that the value lacked.
        pub fn missing(ty: &str, field: &str) -> BoxError {
            format!("composite {} has no attribute {}", ty, field).into()
        }
    }
}

/// Codegen for the shared `nullable` module.
///
/// `NullProbe` implements `FromSql` for any Postgres type — its only job is to
/// answer "is this cell NULL?". `accepts` returns true unconditionally so
/// `try_get::<_, NullProbe>(i)` never trips tokio-postgres's type-compatibility
/// check, and the underlying `from_sql_nullable` machinery routes NULL cells to
/// `from_sql_null` and non-NULL cells to `from_sql`, so we just record which
/// branch fired.
fn generate_nullable_module() -> TokenStream {
    quote! {
        use postgres_types::{FromSql, Type};
        use std::error::Error;

        /// Cheap null-check probe. `try_get::<_, NullProbe>(i)?.is_null` is
        /// true iff the column at `i` is SQL NULL, regardless of its
        /// Postgres type.
        #[derive(Debug, Clone, Copy)]
        pub struct NullProbe {
            pub is_null: bool,
        }

        impl<'a> FromSql<'a> for NullProbe {
            fn from_sql(_ty: &Type, _raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
                Ok(NullProbe { is_null: false })
            }

            fn from_sql_null(_ty: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
                Ok(NullProbe { is_null: true })
            }

            fn accepts(_ty: &Type) -> bool {
                true
            }
        }
    }
}

/// Each schema's types, as (name, code).
type TypeUnits = BTreeMap<SchemaName, Vec<(String, TokenStream)>>;

/// The definition of every type in use, by schema.
fn codegen_types(type_index: &TypeIndex) -> TypeUnits {
    type_index
        .deref()
        .iter()
        // Only what a query, a task or an error uses.
        .filter(|(oid, _)| type_index.is_used(**oid))
        .map(|(oid, t)| {
            let tokens = t.to_rust(type_index, type_index.is_written(*oid));
            (t.schema(), (t.name().to_string(), tokens))
        })
        .filter(|(_, (_, tokens))| !tokens.is_empty())
        .into_group_map()
        .into_iter()
        .collect()
}

/// Generate the unified error types
fn generate_unified_errors(
    table_constraints: &BTreeMap<crate::pg_id::PgId, Vec<crate::pg_constraint::Constraint>>,
    raised: &BTreeSet<PgException>,
    config: &Config,
) -> TokenStream {
    // Generate constraint enums and the name-keyed message lookup
    let constraint_enums = unified_error::generate_constraint_enums(table_constraints);
    let constraint_lookup = unified_error::generate_constraint_message_lookup(table_constraints);
    // Typed-error messages live in custom_errors.rs, which only exists when
    // an errors schema is configured.
    let typed_message_lookup = if config.errors.is_some() {
        quote! { return super::custom_errors::custom_error_message(&type_name); }
    } else {
        quote! {
            let _ = type_name;
            return None;
        }
    };

    // Generate the unified error type
    let error_enum =
        unified_error::generate_unified_error(table_constraints, raised, config);

    quote! {
        /// Trait for types that can provide access to an underlying DbError
        pub trait AsDbError {
            /// Returns a reference to the underlying DbError if this error contains one
            fn as_db_error(&self) -> Option<&tokio_postgres::error::DbError>;
        }

        /// Extension trait for error types that provides helper methods for PostgreSQL errors
        pub trait PgRpcErrorExt: AsDbError {
            /// Returns the column name from the underlying PostgreSQL error, if available
            fn column(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.column())
            }

            /// Returns the constraint name from the underlying PostgreSQL error, if available
            fn constraint(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.constraint())
            }

            /// Returns the table name from the underlying PostgreSQL error, if available
            fn table(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.table())
            }

            /// Returns the error message from the underlying PostgreSQL error, if available
            fn message(&self) -> Option<&str> {
                self.as_db_error().map(|e| e.message())
            }

            /// Returns the SQL state code from the underlying PostgreSQL error, if available
            fn code(&self) -> Option<&tokio_postgres::error::SqlState> {
                self.as_db_error().map(|e| e.code())
            }

            /// Returns the schema name from the underlying PostgreSQL error, if available
            fn schema(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.schema())
            }

            /// Returns the data type name from the underlying PostgreSQL error, if available
            fn datatype(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.datatype())
            }

            /// Returns the detail from the underlying PostgreSQL error, if available
            fn detail(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.detail())
            }

            /// Returns the hint from the underlying PostgreSQL error, if available
            fn hint(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.hint())
            }

            /// Returns the position from the underlying PostgreSQL error, if available
            fn position(&self) -> Option<&tokio_postgres::error::ErrorPosition> {
                self.as_db_error().and_then(|e| e.position())
            }

            /// Returns the where clause from the underlying PostgreSQL error, if available
            fn where_(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.where_())
            }

            /// Returns the routine from the underlying PostgreSQL error, if available
            fn routine(&self) -> Option<&str> {
                self.as_db_error().and_then(|e| e.routine())
            }

            /// `true` when the underlying error is a typed payload raised
            /// through the raise helper (JSON-hinted). Its `message()` is a
            /// JSON document, not something to show a user.
            fn is_typed_error(&self) -> bool {
                self.as_db_error()
                    .is_some_and(|e| e.hint() == Some("application/json"))
            }

            /// The `type` name inside a typed error's JSON message
            /// (`new_item_image_required`), if this is one.
            fn typed_error_name(&self) -> Option<String> {
                let db = self.as_db_error()?;
                if db.hint() != Some("application/json") {
                    return None;
                }
                serde_json::from_str::<serde_json::Value>(db.message())
                    .ok()?
                    .get("type")?
                    .as_str()
                    .map(str::to_string)
            }

            /// The user-facing message for this error, if the schema carries
            /// one: the `@pgrpc_message` on the violated constraint (looked up
            /// by schema, table or domain, and constraint name), or the one on
            /// a typed error's payload type. Works for every generated error
            /// enum and for a bare `DbError`, including violations that
            /// surfaced as `Other(PgRpcError)` without a typed variant.
            fn user_message(&self) -> Option<ConstraintMessage> {
                let db = self.as_db_error()?;
                if let Some(type_name) = self.typed_error_name() {
                    #typed_message_lookup
                }
                let constraint = db.constraint()?;
                if let Some(table) = db.table() {
                    if let Some(found) = constraint_message(db.schema(), table, constraint) {
                        return Some(found);
                    }
                }
                if let Some(datatype) = db.datatype() {
                    return domain_constraint_message(db.schema(), datatype, constraint);
                }
                None
            }
        }

        /// Blanket implementation of PgRpcErrorExt for all types that implement AsDbError
        impl<T: AsDbError> PgRpcErrorExt for T {}

        /// A bare `DbError`, as destructured from any variant, has the same helpers.
        impl AsDbError for tokio_postgres::error::DbError {
            fn as_db_error(&self) -> Option<&tokio_postgres::error::DbError> {
                Some(self)
            }
        }

        impl AsDbError for tokio_postgres::Error {
            fn as_db_error(&self) -> Option<&tokio_postgres::error::DbError> {
                tokio_postgres::Error::as_db_error(self)
            }
        }

        /// A row column could not be decoded into its generated Rust type.
        ///
        /// Typically the database the code was generated from and the one it
        /// runs against disagree: a column was removed, renamed or retyped,
        /// or a result now has two columns with the same name.
        #[derive(Debug, thiserror::Error)]
        #[error("{item}: failed to decode column `{column}` (index {index}): {source}")]
        pub struct DecodeError {
            /// The generated function, query or row struct the column belongs to.
            pub item: &'static str,
            /// The SQL column name as it was at generation time.
            pub column: &'static str,
            /// Zero-based position in the row. For a column that could not
            /// be located, its position at generation time.
            pub index: usize,
            /// A `tokio_postgres::Error` when a value failed to convert; a
            /// plain message when the column could not be located.
            #[source]
            pub source: Box<dyn std::error::Error + Send + Sync>,
        }

        impl DecodeError {
            /// A `map_err` closure attributing a decode failure to one column.
            pub fn at(
                item: &'static str,
                column: &'static str,
                index: usize,
            ) -> impl FnOnce(tokio_postgres::Error) -> DecodeError {
                move |source| DecodeError { item, column, index, source: Box::new(source) }
            }
        }

        /// Where each of `names` sits in `row`, looked up by column name.
        ///
        /// Query row structs decode through this instead of fixed positions,
        /// so a column added to the result after the code was generated
        /// (through a `*` over a table or view that gained one) is ignored
        /// wherever it lands. A column that is missing, or that now appears
        /// more than once, is an error: guessing would read the wrong value.
        pub fn column_positions<const N: usize>(
            item: &'static str,
            names: &[&'static str; N],
            row: &tokio_postgres::Row,
        ) -> Result<[usize; N], DecodeError> {
            let columns = row.columns();
            let mut at = [0usize; N];
            for (i, name) in names.iter().enumerate() {
                let mut matches = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.name() == *name)
                    .map(|(position, _)| position);
                let located = match (matches.next(), matches.next()) {
                    (Some(position), None) => Ok(position),
                    (None, _) => Err("the result has no column of that name"),
                    (Some(_), Some(_)) => Err("the result has more than one column of that name"),
                };
                at[i] = located.map_err(|reason| DecodeError {
                    item,
                    column: name,
                    index: i,
                    source: reason.into(),
                })?;
            }
            Ok(at)
        }

        #constraint_lookup

        #(#constraint_enums)*

        #error_enum
    }
}

/// The most parameters of one query that may fall back to the column
/// DEFAULT. Each combination of given/omitted needs its own SQL text, so the
/// generated `exec` carries `2^n` of them.
const MAX_DEFAULT_PARAMS: usize = 8;

/// Given a set of param positions to replace with DEFAULT,
/// rewrite SQL and return the new SQL string.
/// Parameters are renumbered after DEFAULT replacements.
///
/// Only real parameter tokens are touched: a `$1` inside a string literal,
/// a quoted identifier or a comment is text, and stays as written.
fn rewrite_sql_for_defaults(
    sql: &str,
    total_params: usize,
    default_positions: &[usize], // 1-indexed positions to replace with DEFAULT
) -> anyhow::Result<String> {
    // Build mapping: old position -> new position (or None if DEFAULT)
    let mut new_positions: Vec<Option<usize>> = Vec::with_capacity(total_params);
    let mut next_pos = 1usize;

    for pos in 1..=total_params {
        if default_positions.contains(&pos) {
            new_positions.push(None);
        } else {
            new_positions.push(Some(next_pos));
            next_pos += 1;
        }
    }

    let scanned = pg_query::scan(sql)
        .map_err(|e| anyhow::anyhow!("could not tokenize query to rewrite its parameters: {e}"))?;
    let param_token = pg_query::protobuf::Token::Param as i32;

    let mut rewritten = String::with_capacity(sql.len());
    let mut copied_to = 0usize;
    for token in scanned.tokens.iter().filter(|t| t.token == param_token) {
        let (start, end) = (token.start as usize, token.end as usize);
        // `$` followed by the parameter number.
        let Some(param_num) = sql
            .get(start + 1..end)
            .and_then(|digits| digits.parse::<usize>().ok())
        else {
            continue;
        };
        // Keep unchanged if out of range
        let Some(new_position) = param_num.checked_sub(1).and_then(|i| new_positions.get(i))
        else {
            continue;
        };
        rewritten.push_str(&sql[copied_to..start]);
        match new_position {
            Some(new_pos) => rewritten.push_str(&format!("${new_pos}")),
            None => rewritten.push_str("DEFAULT"),
        }
        copied_to = end;
    }
    rewritten.push_str(&sql[copied_to..]);
    Ok(rewritten)
}

/// Build the `&[postgres_types::Type]` slice expression for `prepare_typed_cached`,
/// or `None` if any parameter has a user-defined OID that postgres-types can't resolve.
///
/// We use `Type::from_oid` at runtime so we don't have to hard-code the OID→const mapping
/// here — postgres-types already maintains that mapping for every builtin. If `from_oid`
/// returns `None` for any param (i.e. user-defined composite/domain/enum/array-of-those),
/// we bail out and the caller falls back to untyped `prepare_cached`.
fn build_prepared_types_slice(
    params: &[crate::query_introspector::QueryParam],
) -> Option<TokenStream> {
    // Use the resolved postgres type oid, not the domain-preserving inferred oid.
    // postgres-types' Type::from_oid only knows builtin OIDs, and the prepared statement
    // itself was created with the resolved types anyway.
    let oids: Vec<OID> = params.iter().map(|p| p.postgres_type_oid).collect();
    if oids
        .iter()
        .any(|&oid| postgres_types::Type::from_oid(oid).is_none())
    {
        return None;
    }
    let lits: Vec<TokenStream> = oids.iter().map(|oid| quote! { #oid }).collect();
    Some(quote! {
        &[#(postgres_types::Type::from_oid(#lits).unwrap()),*]
    })
}

/// Generate code for SQL query files: per query, a struct of its parameters
/// that runs it, by unit name.
pub fn codegen_queries(
    queries: &[&crate::query_introspector::IntrospectedQuery],
    type_index: &TypeIndex,
    table_constraints: &BTreeMap<crate::pg_id::PgId, Vec<crate::pg_constraint::Constraint>>,
    config: &Config,
) -> anyhow::Result<Vec<(String, TokenStream)>> {
    queries
        .iter()
        .map(|query| {
            let code = generate_query_code(query, type_index, table_constraints, config)?;
            Ok((query.name.clone(), code))
        })
        .collect()
}

/// Reports the types of a query's parameters and result columns that codegen
/// cannot do right by. Returns true if the query has to be left out: one of
/// them has no Rust mapping at all. A type that was simply not introspected
/// only gets a warning, and degrades to `serde_json::Value` (a column) or
/// `&dyn ToSql` (a parameter).
fn query_uses_unsupported_type(
    query: &crate::query_introspector::IntrospectedQuery,
    type_index: &TypeIndex,
) -> bool {
    let params = query.params.iter().map(|p| ("parameter", &p.name, p.type_oid));
    let columns = query
        .return_columns
        .iter()
        .flatten()
        .map(|c| ("column", &c.name, c.type_oid));

    let mut skip = false;
    for (kind, name, type_oid) in params.chain(columns) {
        if let Some(type_name) = unsupported_type(type_oid, type_index) {
            log::warn!(
                "Skipping query `{}` ({}:{}): {} `{}` has type `{}`, which has no Rust mapping",
                query.name, query.file_path, query.line_number, kind, name, type_name
            );
            skip = true;
        } else if type_index.get(&type_oid).is_none() {
            log::warn!(
                "Query `{}` ({}:{}): the type of {} `{}` (oid {}) is unknown; it is generated as {}",
                query.name,
                query.file_path,
                query.line_number,
                kind,
                name,
                type_oid,
                if kind == "column" { "serde_json::Value" } else { "&dyn ToSql" }
            );
        }
    }
    skip
}

/// `ty` with every reference in it given the lifetime `'a`, as a struct
/// field needs. Sets `borrows` if there was one.
fn with_lifetime(ty: TokenStream, borrows: &mut bool) -> TokenStream {
    use proc_macro2::{Group, TokenTree};
    ty.into_iter()
        .flat_map(|tree| match tree {
            TokenTree::Punct(punct) if punct.as_char() == '&' => {
                *borrows = true;
                quote! { &'a }
            }
            TokenTree::Group(group) => {
                let mut inner = Group::new(
                    group.delimiter(),
                    with_lifetime(group.stream(), borrows),
                );
                inner.set_span(group.span());
                TokenTree::Group(inner).into()
            }
            other => other.into(),
        })
        .collect()
}

/// Generate code for a single query
fn generate_query_code(
    query: &crate::query_introspector::IntrospectedQuery,
    type_index: &TypeIndex,
    table_constraints: &BTreeMap<crate::pg_id::PgId, Vec<crate::pg_constraint::Constraint>>,
    config: &Config,
) -> anyhow::Result<TokenStream> {
    use crate::ident::{sql_to_rs_ident, CaseType};
    use crate::sql_parser::QueryType;

    if query_uses_unsupported_type(query, type_index) {
        return Ok(TokenStream::new());
    }

    let struct_name = sql_to_rs_ident(&query.name, CaseType::Pascal);
    let sql = &query.sql;
    let item = query.name.as_str();

    // Generate error enum for this query
    let error_enum = generate_query_error_enum(query, table_constraints, config);
    let error_enum_name = query_error_enum_ident(query);

    // Identify default-eligible params: nullable params where the column is NOT NULL but has DEFAULT
    // These should emit DEFAULT instead of NULL when None is passed
    let default_eligible_params: Vec<(usize, &crate::query_introspector::QueryParam)> = query
        .params
        .iter()
        .enumerate()
        .filter(|(_, p)| p.nullable && p.has_default)
        .collect();

    // The statement is prepared and run by the shared `runtime` module, so
    // that code, and the span around it, is compiled once and not once per
    // query. Its arguments: the client, the span (with tracing), the SQL,
    // the parameter types and the parameters.
    //
    // The types are given when the SQL is static (no default-eligible
    // params) and every parameter is a builtin type, which saves a describe
    // round-trip on the first prepare. Otherwise the slice is empty and
    // Postgres infers them; the statement cache keys on the SQL, so each
    // default-arm variant is still cached on its own.
    let run = quote! { super::runtime };
    let prepared_types = match build_prepared_types_slice(&query.params) {
        Some(types) if default_eligible_params.is_empty() => types,
        _ => quote! { &[] },
    };
    // The span is named `queries.<query_name>`, at INFO like
    // `#[tracing::instrument]`'s. It covers the round trips to the database.
    // Its target is `pgrpc` whichever crate the query is generated into, so
    // that one filter finds every query's span.
    let span_arg = if config.tracing {
        let span_name = format!("queries.{}", query.name);
        quote! { tracing::info_span!(target: "pgrpc", #span_name), }
    } else {
        quote! {}
    };
    let run_args = quote! { client, #span_arg query, #prepared_types, params };

    // Generate return type and query execution code
    let (output_type, query_execution, row_struct) = match (&query.query_type, &query.return_columns) {
        (QueryType::One | QueryType::Opt | QueryType::Many, Some(columns)) => {
            // What one row is, how `row` is read, and how all `rows` are: a
            // single column is returned bare, several as a generated struct.
            // JSON columns of a known shape get types of their own.
            let (json_columns, json_structs) = json_column_types(query, columns, type_index);
            let json_structs = quote! { #(#json_structs)* };
            let (row_type, row_struct, decode_row, decode_rows) = if columns.len() == 1 {
                let decode = decode_err(&query.name, &columns[0].name, 0);
                let (scalar_type, get) = match &json_columns[0] {
                    Some(json) => (json.field_type(), json.get(&quote! { 0 })),
                    None => (get_column_type(&columns[0], type_index), quote! { row.try_get(0) }),
                };
                let decode_row = quote! {
                    #get.map_err(#decode).map_err(#error_enum_name::from)
                };
                let decode_rows = quote! {
                    rows.into_iter().map(|row| #decode_row).collect()
                };
                (scalar_type, json_structs, decode_row, decode_rows)
            } else {
                let struct_name = quote::format_ident!(
                    "{}Row",
                    crate::ident::sql_to_rs_string(&query.name, CaseType::Pascal)
                        .trim_start_matches("r#")
                );
                let row_struct = generate_row_struct(&struct_name, columns, &json_columns, type_index);
                (
                    quote! { #struct_name },
                    quote! {
                        #json_structs

                        #row_struct
                    },
                    quote! { #struct_name::try_from(row).map_err(#error_enum_name::from) },
                    quote! { #struct_name::decode_all(rows).map_err(#error_enum_name::from) },
                )
            };

            let (output_type, execution) = match query.query_type {
                QueryType::One => (
                    quote! { #row_type },
                    quote! {
                        let row = #run::query_opt(#run_args).await
                            .map_err(#error_enum_name::from)?
                            .ok_or(super::errors::PgRpcError::NoRows { item: #item })?;
                        #decode_row
                    },
                ),
                QueryType::Opt => (
                    quote! { Option<#row_type> },
                    quote! {
                        #run::query_opt(#run_args).await
                            .map_err(#error_enum_name::from)?
                            .map(|row| #decode_row)
                            .transpose()
                    },
                ),
                _ => (
                    quote! { Vec<#row_type> },
                    quote! {
                        let rows = #run::query(#run_args).await
                            .map_err(#error_enum_name::from)?;
                        #decode_rows
                    },
                ),
            };
            (output_type, execution, row_struct)
        }
        (QueryType::One | QueryType::Opt | QueryType::Many, None) => anyhow::bail!(
            "query `{}` ({}:{}) is declared to return rows but its statement returns none; \
             use :exec or :execrows",
            query.name,
            query.file_path,
            query.line_number
        ),
        (QueryType::Exec, _) => (
            quote! { () },
            quote! {
                #run::execute(#run_args).await.map_err(#error_enum_name::from)?;
                Ok(())
            },
            quote! {},
        ),
        (QueryType::ExecRows, _) => (
            quote! { u64 },
            quote! {
                #run::execute(#run_args).await.map_err(#error_enum_name::from)
            },
            quote! {},
        ),
    };

    let return_type = quote! { Result<#output_type, #error_enum_name> };

    if default_eligible_params.len() > MAX_DEFAULT_PARAMS {
        anyhow::bail!(
            "query `{}` ({}:{}) has {} optional parameters that fall back to a column DEFAULT ({}). \
             Each combination needs its own statement, {} in all; the limit is {} such parameters. \
             Split the query, or pass some of the values explicitly (e.g. `coalesce(:name, <default>)`).",
            query.name,
            query.file_path,
            query.line_number,
            default_eligible_params.len(),
            default_eligible_params.iter().map(|(_, p)| p.name.as_str()).join(", "),
            1u128 << default_eligible_params.len(),
            MAX_DEFAULT_PARAMS,
        );
    }

    // Generate query and params setup based on whether we have default-eligible params
    let query_and_params_setup = if default_eligible_params.is_empty() {
        // No default-eligible params - use simple approach
        let mut nullable_domain_bindings: Vec<TokenStream> = Vec::new();
        let param_refs: Vec<TokenStream> = query
            .params
            .iter()
            .map(|param| {
                generate_param_ref(param, type_index, &mut nullable_domain_bindings)
            })
            .collect();

        // `query` last: a parameter may be called that, and the references
        // to the parameters must be taken before the name means the SQL.
        quote! {
            #(#nullable_domain_bindings)*
            let params: &[&(dyn postgres_types::ToSql + Sync)] = &[#(#param_refs),*];
            let query = #sql;
        }
    } else {
        // Generate match arms for all 2^N combinations of default-eligible params
        let arms = generate_default_match_arms(query, &default_eligible_params, sql, type_index)
            .map_err(|e| e.context(format!("query `{}` ({}:{})", query.name, query.file_path, query.line_number)))?;
        quote! {
            #arms
            let params = params.as_slice();
        }
    };

    // The query is a struct with one field per parameter or group of
    // parameters, a unit struct when it has none. `exec` borrows it, so a
    // query can be run again, and unpacks it into the locals the body uses:
    // one per parameter, a reference to what is sent.
    let ParamLayout { fields, structs: param_structs, unpack, borrows } =
        param_layout(query, type_index)?;
    let (decl_lifetime, use_lifetime) = if borrows {
        (quote! { <'a> }, quote! { <'_> })
    } else {
        (quote! {}, quote! {})
    };
    let fields = if fields.is_empty() {
        quote! { ; }
    } else {
        quote! { { #(#fields),* } }
    };

    let doc_comment = format!(
        "The query `{}`, run with [`exec`](Self::exec).\n\n```sql\n{}\n```",
        query.name, sql
    );
    let read_only = query.read_only;

    Ok(quote! {
        #row_struct

        #error_enum

        #param_structs

        #[doc = #doc_comment]
        pub struct #struct_name #decl_lifetime #fields

        impl #struct_name #use_lifetime {
            /// Run the query on `client`.
            pub async fn exec(
                &self,
                client: &impl deadpool_postgres::GenericClient,
            ) -> #return_type {
                #unpack
                #query_and_params_setup

                #query_execution
            }
        }

        impl super::runtime::Query for #struct_name #use_lifetime {
            type Output = #output_type;
            type Error = #error_enum_name;
            const NAME: &'static str = #item;
            const READ_ONLY: bool = #read_only;

            fn exec<C: deadpool_postgres::GenericClient>(
                &self,
                client: &C,
            ) -> impl std::future::Future<Output = #return_type> + Send {
                Self::exec(self, client)
            }
        }
    })
}

/// How a query's parameters are laid out in its struct.
struct ParamLayout {
    /// The struct's fields: `pub name: Type`.
    fields: Vec<TokenStream>,
    /// The structs of its parameter groups.
    structs: TokenStream,
    /// Statements at the top of `exec` that bind one local per parameter,
    /// named as the parameter is (`sql_to_rs_ident` of its full name).
    unpack: TokenStream,
    /// Whether the struct needs the lifetime `'a`.
    borrows: bool,
}

/// Lays out a query's parameters. One named `{group}__{field}` goes into a
/// struct of its group, as result columns do:
///
/// - Most groups are a nested struct, `group: QueryGroup`, with a field per
///   parameter.
/// - A row group (see [`QueryParam::row_field`]) is `group: &[QueryGroup]`,
///   one struct per row. Postgres is still sent one array per field; `exec`
///   builds them from the rows, so they are as long as each other.
///
/// [`QueryParam::row_field`]: crate::query_introspector::QueryParam::row_field
fn param_layout(
    query: &crate::query_introspector::IntrospectedQuery,
    type_index: &TypeIndex,
) -> anyhow::Result<ParamLayout> {
    use crate::column_grouping::{group_by_double_underscore, GroupedField};
    use crate::ident::{sql_to_rs_ident, sql_to_rs_string, CaseType};
    use crate::query_introspector::{param_group, QueryParam};

    let at = || format!("query `{}` ({}:{})", query.name, query.file_path, query.line_number);

    // The locals are named after the whole parameter, and a Rust name keeps
    // less than a SQL one does (`a__b` and `a_b` are both `a_b`).
    let locals: Vec<String> = query
        .params
        .iter()
        .map(|param| sql_to_rs_string(&param.name, CaseType::Snake))
        .collect();
    for (i, local) in locals.iter().enumerate() {
        if let Some(earlier) = locals[..i].iter().position(|other| other == local) {
            anyhow::bail!(
                "{}: parameters `{}` and `{}` have the same name in Rust (`{}`); rename one",
                at(),
                query.params[earlier].name,
                query.params[i].name,
                local.trim_start_matches("r#"),
            );
        }
    }

    let query_struct = sql_to_rs_string(&query.name, CaseType::Pascal);
    let query_struct = query_struct.trim_start_matches("r#");

    // The grouping wants each item to carry its own name, with the group's
    // prefix taken off: (parameter, field name).
    let items: Vec<(&QueryParam, String)> = query
        .params
        .iter()
        .map(|param| {
            // Only a name with both halves is a group's (`param_group`).
            let name = match param_group(&param.name) {
                Some(_) => param.name.clone(),
                None => param.name.replace("__", "_"),
            };
            (param, name)
        })
        .collect();
    let grouped = group_by_double_underscore(
        items,
        |(_, name)| name.as_str(),
        |_| false,
        |(_, name), field| *name = field,
    );

    let mut layout = ParamLayout {
        fields: Vec::new(),
        structs: TokenStream::new(),
        unpack: TokenStream::new(),
        borrows: false,
    };
    // The top-level fields `Self` is unpacked into.
    let mut top: Vec<TokenStream> = Vec::new();
    // What the groups are then unpacked into.
    let mut unpack_groups: Vec<TokenStream> = Vec::new();
    let mut struct_names: Vec<String> = Vec::new();

    for member in grouped {
        match member {
            GroupedField::Plain((param, _)) => {
                let name = sql_to_rs_ident(&param.name, CaseType::Snake);
                let ty = with_lifetime(
                    get_param_type(param.type_oid, type_index, param.nullable),
                    &mut layout.borrows,
                );
                layout.fields.push(quote! { pub #name: #ty });
                top.push(name);
            }
            GroupedField::Group { group_name, fields, .. } => {
                let rows = fields.iter().all(|(param, _)| param.row_field.is_some());
                let group = sql_to_rs_ident(&group_name, CaseType::Snake);
                let struct_name = format!(
                    "{}{}",
                    query_struct,
                    sql_to_rs_string(&group_name, CaseType::Pascal).trim_start_matches("r#")
                );
                struct_names.push(struct_name.clone());
                let struct_ident = quote::format_ident!("{}", struct_name);

                // Field names are made distinct as a set, as a row struct's
                // are (`a_b` and `a__b` within one group).
                let field_idents = crate::ident::unique_rs_idents(
                    fields.iter().map(|(_, name)| name.as_str()),
                    CaseType::Snake,
                );
                let mut group_borrows = false;
                let mut field_defs: Vec<TokenStream> = Vec::new();
                for ((param, _), field) in fields.iter().zip(&field_idents) {
                    let ty = match param.row_field {
                        Some(row_field) => row_field_type(param, row_field.nullable, type_index)
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "{}: `{}` is a field of the row group `{}`, but its type is not an array",
                                    at(),
                                    param.name,
                                    group_name
                                )
                            })?,
                        None => get_param_type(param.type_oid, type_index, param.nullable),
                    };
                    let ty = with_lifetime(ty, &mut group_borrows);
                    field_defs.push(quote! { pub #field: #ty });
                }
                let lifetime = if group_borrows { quote! { <'a> } } else { quote! {} };
                layout.borrows |= group_borrows;

                let doc = if rows {
                    format!(
                        "One row of `{}`, a parameter of the query `{}`.",
                        group_name, query.name
                    )
                } else {
                    format!("The `{}` parameters of the query `{}`.", group_name, query.name)
                };
                layout.structs.extend(quote! {
                    #[doc = #doc]
                    #[derive(Debug, Clone)]
                    pub struct #struct_ident #lifetime { #(#field_defs),* }
                });

                let locals: Vec<TokenStream> = fields
                    .iter()
                    .map(|(param, _)| sql_to_rs_ident(&param.name, CaseType::Snake))
                    .collect();
                if rows {
                    layout.borrows = true;
                    layout.fields.push(quote! { pub #group: &'a [#struct_ident #lifetime] });
                    // One array per field, of references into the rows.
                    for (local, field) in locals.iter().zip(&field_idents) {
                        unpack_groups.push(quote! {
                            let #local: Vec<_> = #group.iter().map(|row| &row.#field).collect();
                        });
                    }
                } else {
                    layout.fields.push(quote! { pub #group: #struct_ident #lifetime });
                    unpack_groups.push(quote! {
                        let #struct_ident { #(#field_idents: #locals),* } = #group;
                    });
                }
                top.push(group);
            }
        }
    }

    // A group's struct sits next to the query's other types.
    let taken = [format!("{query_struct}Row"), format!("{query_struct}Error"), query_struct.to_string()];
    for (i, name) in struct_names.iter().enumerate() {
        if taken.contains(name) || struct_names[..i].contains(name) {
            anyhow::bail!(
                "{}: a parameter group would be the struct `{}`, a name that is already in use; \
                 rename the group",
                at(),
                name
            );
        }
    }

    // `exec` has the struct's fields and the parameters as locals at once.
    let top_names: Vec<String> = top.iter().map(|name| name.to_string()).collect();
    for (i, name) in top_names.iter().enumerate() {
        let grouped_local = query
            .params
            .iter()
            .zip(&locals)
            .any(|(param, local)| local == name && param_group(&param.name).is_some());
        if top_names[..i].contains(name) || grouped_local {
            anyhow::bail!(
                "{}: `{}` would be both a parameter and a group of parameters, or two of either; \
                 rename one",
                at(),
                name.trim_start_matches("r#"),
            );
        }
    }

    if !top.is_empty() {
        layout.unpack = quote! {
            let Self { #(#top),* } = self;
            #(#unpack_groups)*
        };
    }
    Ok(layout)
}

/// The type of a row group's field in one row: the element of the array
/// that is sent, as a parameter of that type would be written, in `Option`
/// if a row may have none. `None` if the parameter is not an array.
fn row_field_type(
    param: &crate::query_introspector::QueryParam,
    nullable: bool,
    type_index: &TypeIndex,
) -> Option<TokenStream> {
    let element = [param.type_oid, param.postgres_type_oid]
        .into_iter()
        .find_map(|oid| match type_index.get(&oid) {
            Some(PgType::Array { element_type_oid, .. }) => Some(*element_type_oid),
            _ => None,
        })?;
    Some(get_param_type(element, type_index, nullable))
}

/// `{QueryName}Error`, the query's error enum.
fn query_error_enum_ident(query: &crate::query_introspector::IntrospectedQuery) -> proc_macro2::Ident {
    use crate::ident::{sql_to_rs_string, CaseType};
    quote::format_ident!(
        "{}Error",
        sql_to_rs_string(&query.name, CaseType::Pascal).trim_start_matches("r#")
    )
}

/// Chain of `.as_inner()` calls that peels `depth` domain layers.
/// A method rather than `.0`: it auto-derefs through reference layers.
fn domain_unwrap_chain(depth: usize) -> TokenStream {
    (0..depth).map(|_| quote! { .as_inner() }).collect()
}

/// `value` (an expression of the parameter's Rust type) wrapped in
/// `runtime::DomainParam`, when `param` is a domain mapped to a type of the
/// user's and Postgres asks for something else, its base type: pgrpc cannot
/// peel a type it did not generate, so the wrapper presents the base type to
/// it as the domain. `None` when the value can be passed as it is.
fn mapped_domain_param(
    param: &crate::query_introspector::QueryParam,
    value: &TokenStream,
    type_index: &TypeIndex,
) -> Option<TokenStream> {
    if param.type_oid == param.postgres_type_oid {
        return None;
    }
    match type_index.get(&param.type_oid) {
        Some(PgType::Mapped { schema, name, domain: true, .. }) => Some(quote! {
            super::runtime::DomainParam { value: &#value, schema: #schema, name: #name }
        }),
        _ => None,
    }
}

/// The expression that passes `param` in a query's parameter list: a
/// reference to it, with domain layers peeled down to the type Postgres
/// expects. A nullable domain needs a binding for the peeled `Option`, which
/// is pushed to `nullable_domain_bindings`.
fn generate_param_ref(
    param: &crate::query_introspector::QueryParam,
    type_index: &TypeIndex,
    nullable_domain_bindings: &mut Vec<TokenStream>,
) -> TokenStream {
    use crate::ident::{sql_to_rs_ident, CaseType};

    let param_name = sql_to_rs_ident(&param.name, CaseType::Snake);

    // Compute how many domain layers to unwrap.
    // This handles nested domains (e.g., level3 → level2 → level1 → citext).
    let unwrap_depth = compute_domain_unwrap_depth(
        param.type_oid,
        param.postgres_type_oid,
        type_index,
    );
    if unwrap_depth == 0 {
        if let Some(wrapped) = mapped_domain_param(param, &quote! { #param_name }, type_index) {
            let binding = quote::format_ident!("{}_domain", heck::ToSnakeCase::to_snake_case(param.name.as_str()));
            nullable_domain_bindings.push(quote! { let #binding = #wrapped; });
            return quote! { &#binding };
        }
        // `Option<T>` implements ToSql too, so a reference always works.
        return quote! { &#param_name };
    }

    let unwrap_chain = domain_unwrap_chain(unwrap_depth);
    if param.nullable {
        // For nullable domain: create a let binding to unwrap, then reference it
        use heck::ToSnakeCase;
        let unwrapped_name_str = format!("{}_unwrapped", param.name.to_snake_case());
        let unwrapped_name = sql_to_rs_ident(&unwrapped_name_str, CaseType::Snake);

        nullable_domain_bindings.push(
            quote! { let #unwrapped_name = #param_name.as_ref().map(|v| v #unwrap_chain); }
        );
        quote! { &#unwrapped_name }
    } else {
        // For non-nullable domain: pass param.as_inner().as_inner()... (depth times)
        quote! { #param_name #unwrap_chain }
    }
}

/// Generate match arms for all 2^N combinations of default-eligible params
fn generate_default_match_arms(
    query: &crate::query_introspector::IntrospectedQuery,
    default_eligible_params: &[(usize, &crate::query_introspector::QueryParam)],
    sql: &str,
    type_index: &TypeIndex,
) -> anyhow::Result<TokenStream> {
    use crate::ident::{sql_to_rs_string, CaseType};

    let n = default_eligible_params.len();
    let total_combinations = 1usize << n; // 2^n, bounded by MAX_DEFAULT_PARAMS
    let as_dyn = quote! { as &(dyn postgres_types::ToSql + Sync) };

    // Get param names for match tuple
    let match_param_names: Vec<TokenStream> = default_eligible_params
        .iter()
        .map(|(_, p)| crate::ident::sql_to_rs_ident(&p.name, CaseType::Snake))
        .collect();

    let mut match_arms: Vec<TokenStream> = Vec::with_capacity(total_combinations);

    for combination in 0..total_combinations {
        // For this combination, determine which default-eligible params are Some (bit=1) vs None (bit=0)
        let mut default_positions: Vec<usize> = Vec::new();
        let mut pattern_parts: Vec<TokenStream> = Vec::with_capacity(n);
        let mut some_val_names: Vec<(usize, proc_macro2::Ident)> = Vec::new(); // (param_index, val_name)

        for (bit_index, (param_index, param)) in default_eligible_params.iter().enumerate() {
            let is_some = (combination >> bit_index) & 1 == 1;
            if is_some {
                // This param is Some - use a binding
                let val_name = quote::format_ident!(
                    "{}_val",
                    sql_to_rs_string(&param.name, CaseType::Snake).trim_start_matches("r#")
                );
                pattern_parts.push(quote! { Some(#val_name) });
                some_val_names.push((*param_index, val_name));
            } else {
                // This param is None - will use DEFAULT
                pattern_parts.push(quote! { None });
                default_positions.push(param.position);
            }
        }

        // Generate the rewritten SQL for this combination
        let rewritten_sql = rewrite_sql_for_defaults(sql, query.params.len(), &default_positions)?;

        // Generate params vec for this combination
        // Include all non-default-eligible params plus the Some values from default-eligible params
        let mut param_refs: Vec<TokenStream> = Vec::new();
        let mut nullable_domain_bindings: Vec<TokenStream> = Vec::new();

        for (param_index, param) in query.params.iter().enumerate() {
            // A default-eligible param that is Some here is bound in the
            // pattern; one that is None is DEFAULT in the SQL and not passed.
            if default_eligible_params.iter().any(|(idx, _)| *idx == param_index) {
                let Some((_, val_name)) = some_val_names.iter().find(|(idx, _)| *idx == param_index)
                else {
                    continue;
                };

                // Handle domain unwrapping for the Some value
                let unwrap_chain = domain_unwrap_chain(compute_domain_unwrap_depth(
                    param.type_oid,
                    param.postgres_type_oid,
                    type_index,
                ));
                match mapped_domain_param(param, &quote! { #val_name }, type_index) {
                    Some(wrapped) => param_refs.push(quote! { &#wrapped #as_dyn }),
                    None => param_refs.push(quote! { #val_name #unwrap_chain #as_dyn }),
                }
            } else {
                // Regular param (not default-eligible)
                let param_ref = generate_param_ref(param, type_index, &mut nullable_domain_bindings);
                param_refs.push(quote! { #param_ref #as_dyn });
            }
        }

        let pattern = if n == 1 {
            // Single param - don't use tuple
            let p = &pattern_parts[0];
            quote! { #p }
        } else {
            quote! { (#(#pattern_parts),*) }
        };

        match_arms.push(quote! {
            #pattern => {
                #(#nullable_domain_bindings)*
                (#rewritten_sql, vec![#(#param_refs),*])
            }
        });
    }

    let match_expr = if n == 1 {
        let name = &match_param_names[0];
        quote! { &#name }
    } else {
        quote! { (#(&#match_param_names),*) }
    };

    Ok(quote! {
        let (query, params): (&str, Vec<&(dyn postgres_types::ToSql + Sync)>) = match #match_expr {
            #(#match_arms),*
        };
    })
}

/// Generate error enum for a single query
fn generate_query_error_enum(
    query: &crate::query_introspector::IntrospectedQuery,
    table_constraints: &BTreeMap<crate::pg_id::PgId, Vec<crate::pg_constraint::Constraint>>,
    config: &Config,
) -> TokenStream {
    let error_enum_name = query_error_enum_ident(query);

    // SQLSTATEs first, then the typed
    // errors raised by functions the query calls.
    let (sql_states, typed): (Vec<PgException>, Vec<PgException>) = query
        .exceptions
        .iter()
        .cloned()
        .partition(|e| matches!(e, PgException::Explicit(_)));
    let exceptions = [sql_states, typed].concat();

    unified_error::generate_error_enum(
        &quote! { #error_enum_name },
        &query.table_dependencies,
        table_constraints,
        &exceptions,
        config,
    )
}

/// For each result column that is JSON of a known shape, how it is read
/// (`None` for every other column), and the structs those types are made
/// of. They are named after the query and the column: `GetOrderLines` for
/// column `lines` of `get_order`, `GetOrderLinesAddress` for an object
/// under its key `address`.
fn json_column_types(
    query: &crate::query_introspector::IntrospectedQuery,
    columns: &[crate::query_introspector::QueryColumn],
    type_index: &TypeIndex,
) -> (Vec<Option<crate::row_struct::JsonRead>>, Vec<TokenStream>) {
    use crate::ident::{sql_to_rs_string, CaseType};

    let pascal = |name: &str| {
        sql_to_rs_string(name, CaseType::Pascal).trim_start_matches("r#").to_string()
    };
    let query_name = pascal(&query.name);
    // The names the query's other types have: the query struct itself, its
    // row (and the row's groups, which start with its name) and its error.
    let row_name = format!("{query_name}Row");
    let mut taken: BTreeSet<String> =
        [query_name.clone(), row_name.clone(), format!("{query_name}Error")].into();

    let mut structs = Vec::new();
    let reads = columns
        .iter()
        .map(|column| {
            let json = column.json.as_ref()?;
            let mut name = format!("{query_name}{}", pascal(&column.name));
            if name.starts_with(&row_name) {
                name.push_str("Json");
            }
            let generated = crate::json_codegen::json_type(json, &name, type_index, &mut taken);
            structs.extend(generated.structs);
            Some(crate::row_struct::JsonRead {
                ty: generated.ty,
                nullable: column.nullable || json.nullable,
                via: generated.via,
            })
        })
        .collect();
    (reads, structs)
}

/// Generate a row struct for query results, decoded by column name.
///
/// Columns with double-underscore names (`prefix__field`) are automatically
/// grouped into nested structs.
fn generate_row_struct(
    struct_name: &proc_macro2::Ident,
    columns: &[crate::query_introspector::QueryColumn],
    json_columns: &[Option<crate::row_struct::JsonRead>],
    type_index: &TypeIndex,
) -> TokenStream {
    use crate::ident::{sql_to_rs_string, CaseType};
    use crate::row_struct::{grouped_layout, FieldParts, RowShape};

    let layout = grouped_layout(
        columns
            .iter()
            .map(|c| (c.name.as_str(), c.nullable_due_to_join)),
    );
    let shape = RowShape::build(
        quote! { #struct_name },
        &struct_name.to_string(),
        layout,
        |place| {
            let name = place.member.unwrap_or(&columns[place.index].name);
            sql_to_rs_string(name, CaseType::Snake)
        },
        |place, _| {
            let col = &columns[place.index];
            // A field keeps the column's name, less the group prefix. Inside
            // a group it has its natural nullability: on the base column or
            // because of the join.
            let name = place.member.unwrap_or(&col.name);
            let nullable = col.nullable || (place.member.is_some() && col.nullable_due_to_join);
            if let Some(json) = &json_columns[place.index] {
                let json = crate::row_struct::JsonRead {
                    ty: json.ty.clone(),
                    nullable: json.nullable || nullable,
                    via: json.via.clone(),
                };
                let attrs = field_serde_attrs(None, json.nullable, Some(name));
                let with = json.serde_with();
                return FieldParts {
                    column: col.name.clone(),
                    label: name.to_string(),
                    ty: json.field_type(),
                    attrs: quote! { #attrs #with },
                    json: Some(json),
                };
            }
            FieldParts {
                column: col.name.clone(),
                label: name.to_string(),
                ty: column_type(col.type_oid, nullable, type_index),
                attrs: field_serde_attrs(type_index.get(&col.type_oid), nullable, Some(name)),
                json: None,
            }
        },
    );

    let derives = quote! { #[derive(Debug, Clone, serde::Serialize)] };
    let structs = shape.emit_structs(&derives, &derives);
    let decoder = shape.emit_decoder();
    quote! {
        #structs

        #decoder
    }
}

/// Get Rust type for a parameter
fn get_param_type(
    type_oid: OID,
    type_index: &TypeIndex,
    nullable: bool,
) -> TokenStream {
    let base_type = match type_index.get(&type_oid) {
        Some(pg_type) => pg_type.to_rust_param(type_index),
        // Unknown type; `generate_query_code` has warned about it.
        None => quote! { &(dyn postgres_types::ToSql + Sync) },
    };

    if nullable {
        quote! { Option<#base_type> }
    } else {
        base_type
    }
}

/// Compute how many domain layers to unwrap to reach the target type.
/// Returns 0 if no unwrapping needed, or the number of `.as_inner()` calls required.
///
/// PostgreSQL's parameter type inference varies by context:
/// - Comparisons (WHERE slug = $1): PostgreSQL expects the base type (citext)
/// - Assignments (SET slug = $1): PostgreSQL expects the domain type (slug)
///
/// For nested domains like `level3` → `level2` → `level1` → `citext`:
/// - PostgreSQL may expect `citext` (the ultimate base)
/// - A single `.as_inner()` call only removes one layer
/// - This function computes how many `.as_inner()` calls are needed
fn compute_domain_unwrap_depth(
    from_oid: OID,
    to_oid: OID,
    type_index: &TypeIndex,
) -> usize {
    if from_oid == to_oid {
        return 0;
    }

    let mut current = from_oid;
    let mut depth = 0;

    while current != to_oid {
        match type_index.get(&current) {
            Some(PgType::Domain { type_oid: base_oid, .. }) => {
                // Skip composite domains (they have custom ToSql)
                if matches!(type_index.get(base_oid), Some(PgType::Composite { .. })) {
                    return 0;
                }
                current = *base_oid;
                depth += 1;
            }
            _ => {
                // Reached a non-domain type but haven't found target.
                // This means we've unwrapped as far as we can.
                break;
            }
        }
    }

    depth
}

/// Get Rust type for a column
fn get_column_type(
    column: &crate::query_introspector::QueryColumn,
    type_index: &TypeIndex,
) -> TokenStream {
    column_type(column.type_oid, column.nullable, type_index)
}

/// The Rust type of a result column of type `type_oid`.
fn column_type(type_oid: OID, nullable: bool, type_index: &TypeIndex) -> TokenStream {
    let base_type = match type_index.get(&type_oid) {
        Some(pg_type) => pg_type.to_rust_ident(type_index),
        // Unknown type; `generate_query_code` has warned about it.
        None => quote! { serde_json::Value },
    };

    if nullable {
        quote! { Option<#base_type> }
    } else {
        base_type
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_renders_one_file_per_unit() {
        let mut module = Module::single(quote! { use super::errors; });
        module.add_unit("zeta", quote! { pub struct Zeta; });
        module.add_unit("Alpha", quote! { pub struct Alpha; });
        // Same stem as `Alpha` once lowercased: one file.
        module.add_unit("alpha", quote! { pub fn alpha() {} });
        module.add_unit("mod", quote! { pub struct Mod; });

        let files = module.render("api");
        let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["api.rs", "api/alpha.rs", "api/mod_.rs", "api/zeta.rs"]);

        let main = &files[0].1;
        assert!(main.starts_with("#![allow(dead_code)]"), "{main}");
        assert!(main.contains("use super::errors;"), "{main}");
        assert!(
            main.ends_with(
                "include!(\"api/alpha.rs\");\ninclude!(\"api/mod_.rs\");\ninclude!(\"api/zeta.rs\");\n"
            ),
            "{main}"
        );
        assert_eq!(files[1].1, "pub struct Alpha;\npub fn alpha() {}\n");
    }

    #[test]
    fn module_without_units_is_one_file() {
        let files = Module::single(quote! { pub fn f() {} }).render("nullable");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0, "nullable.rs");
        assert!(!files[0].1.contains("include!"));
    }

    #[test]
    fn test_rewrite_sql_for_defaults_no_defaults() {
        let sql = "INSERT INTO t (a, b, c) VALUES ($1, $2, $3)";
        let result = rewrite_sql_for_defaults(sql, 3, &[]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b, c) VALUES ($1, $2, $3)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_single_default() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, $2)";
        // Replace $2 with DEFAULT
        let result = rewrite_sql_for_defaults(sql, 2, &[2]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b) VALUES ($1, DEFAULT)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_first_param() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, $2)";
        // Replace $1 with DEFAULT, $2 becomes $1
        let result = rewrite_sql_for_defaults(sql, 2, &[1]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b) VALUES (DEFAULT, $1)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_multiple_defaults() {
        let sql = "INSERT INTO t (a, b, c) VALUES ($1, $2, $3)";
        // Replace $2 and $3 with DEFAULT
        let result = rewrite_sql_for_defaults(sql, 3, &[2, 3]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b, c) VALUES ($1, DEFAULT, DEFAULT)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_middle_param() {
        let sql = "INSERT INTO t (a, b, c) VALUES ($1, $2, $3)";
        // Replace $2 with DEFAULT, $3 becomes $2
        let result = rewrite_sql_for_defaults(sql, 3, &[2]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b, c) VALUES ($1, DEFAULT, $2)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_all_params() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, $2)";
        // Replace all with DEFAULT
        let result = rewrite_sql_for_defaults(sql, 2, &[1, 2]).unwrap();
        assert_eq!(result, "INSERT INTO t (a, b) VALUES (DEFAULT, DEFAULT)");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_preserves_double_digit_params() {
        let sql = "SELECT * FROM t WHERE a = $1 AND b = $10 AND c = $11";
        // Replace $10 with DEFAULT, $11 becomes $10
        let result = rewrite_sql_for_defaults(sql, 11, &[10]).unwrap();
        assert_eq!(result, "SELECT * FROM t WHERE a = $1 AND b = DEFAULT AND c = $10");
    }

    #[test]
    fn test_rewrite_sql_for_defaults_leaves_literals_and_comments_alone() {
        let sql = "INSERT INTO t (a, b, c) -- $2 is the price\n\
                   VALUES ($1, $2, 'costs $2') /* not $1 */ RETURNING \"$1\", $tag$ $1 $tag$";
        let result = rewrite_sql_for_defaults(sql, 2, &[1]).unwrap();
        assert_eq!(
            result,
            "INSERT INTO t (a, b, c) -- $2 is the price\n\
             VALUES (DEFAULT, $1, 'costs $2') /* not $1 */ RETURNING \"$1\", $tag$ $1 $tag$"
        );
    }

    /// A query with `n` parameters that each fall back to a column DEFAULT.
    fn query_with_default_params(n: usize) -> crate::query_introspector::IntrospectedQuery {
        let placeholders: Vec<String> = (1..=n).map(|i| format!("${i}")).collect();
        crate::query_introspector::IntrospectedQuery {
            name: "insert_wide".to_string(),
            query_type: crate::sql_parser::QueryType::Exec,
            sql: format!("INSERT INTO t VALUES ({})", placeholders.join(", ")),
            params: (1..=n)
                .map(|i| crate::query_introspector::QueryParam {
                    name: format!("c{i}"),
                    type_oid: 23,
                    postgres_type_oid: 23,
                    position: i,
                    nullable: true,
                    has_default: true,
                    row_field: None,
                })
                .collect(),
            return_columns: None,
            file_path: "queries.sql".to_string(),
            line_number: 1,
            read_only: false,
            exceptions: vec![],
            table_dependencies: BTreeMap::new(),
        }
    }

    fn int_types() -> TypeIndex {
        TypeIndex::from_types(BTreeMap::from([(23, PgType::Int32)]))
    }

    #[test]
    fn default_params_up_to_the_cap_generate_every_combination() {
        let query = query_with_default_params(MAX_DEFAULT_PARAMS);
        let code = generate_query_code(&query, &int_types(), &BTreeMap::new(), &Config::default())
            .expect("the cap itself is allowed")
            .to_string();
        assert_eq!(
            code.matches("INSERT INTO t VALUES").count(),
            // One statement per combination, and the doc comment.
            (1 << MAX_DEFAULT_PARAMS) + 1
        );
    }

    #[test]
    fn too_many_default_params_is_an_error_not_an_explosion() {
        let query = query_with_default_params(MAX_DEFAULT_PARAMS + 1);
        let err = generate_query_code(&query, &int_types(), &BTreeMap::new(), &Config::default())
            .expect_err("more than the cap must fail");
        let message = format!("{err:#}");
        assert!(message.contains("insert_wide"), "{message}");
        assert!(message.contains("queries.sql:1"), "{message}");
        assert!(message.contains("9 optional parameters"), "{message}");
        assert!(message.contains("512"), "{message}");
    }
}
