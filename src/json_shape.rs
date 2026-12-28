//! The shape of a JSON value a query builds.
//!
//! `jsonb_build_object('id', t.id, 'tags', jsonb_agg(x.tag))` is not just
//! "some jsonb": its keys are written in the query and its values have SQL
//! types. [`JsonNode`] records that, so the column can be decoded into a
//! generated struct and not a `serde_json::Value`.
//!
//! The analysis ([`crate::view_nullability`]) is sound by degrading: any part
//! of a value it cannot describe is [`JsonShape::Any`], which is generated as
//! `serde_json::Value`. Nothing here guesses.

use crate::codegen::OID;

pub const JSON_OID: OID = 114;
pub const JSONB_OID: OID = 3802;

/// A JSON value: what it looks like, and whether it can be `null`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonNode {
    pub shape: JsonShape,
    /// The value can be JSON `null`. For a value inside a container that
    /// includes the SQL value it was built from being NULL, which the JSON
    /// constructors write as `null`.
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonShape {
    /// Any JSON value.
    Any,
    /// No value: what the elements of `[]` are. Joined with a shape it gives
    /// that shape.
    Never,
    /// A SQL value of this type, as `to_jsonb` writes it.
    Scalar(OID),
    /// A SQL value whose type the analysis could not tell: argument `arg` of
    /// the function call at byte `call` of the statement. Postgres is asked
    /// (see `QueryIntrospector::resolve_json_types`); without an answer it
    /// is [`JsonShape::Any`].
    Unresolved { call: i32, arg: usize },
    /// An object with exactly these keys, in the order written.
    Object(Vec<JsonField>),
    /// An array whose elements all have one shape.
    Array(Box<JsonNode>),
    /// An array of a fixed length, one shape per position.
    Tuple(Vec<JsonNode>),
    /// An object with any keys, whose values all have one shape.
    Map(Box<JsonNode>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonField {
    pub key: String,
    pub value: JsonNode,
    /// The key can be missing from the object.
    pub optional: bool,
}

/// Containers nested deeper than this are cut off as [`JsonShape::Any`]. No
/// query written by hand comes near it; a function that builds its result
/// from its own result would otherwise never stop growing.
const MAX_DEPTH: usize = 12;

impl JsonNode {
    pub fn of(shape: JsonShape) -> Self {
        JsonNode { shape, nullable: false }
    }

    pub fn any() -> Self {
        Self::of(JsonShape::Any)
    }

    /// The shape of a JSON literal, for the literals queries use as a
    /// fallback: `[]`, `{}` and `null`. Any other literal is any value.
    pub fn literal(text: &str) -> Self {
        match serde_json::from_str::<serde_json::Value>(text) {
            Ok(serde_json::Value::Array(items)) if items.is_empty() => {
                Self::of(JsonShape::Array(Box::new(Self::of(JsonShape::Never))))
            }
            Ok(serde_json::Value::Object(fields)) if fields.is_empty() => {
                Self::of(JsonShape::Object(Vec::new()))
            }
            Ok(serde_json::Value::Null) => JsonNode { shape: JsonShape::Never, nullable: true },
            _ => Self::any(),
        }
    }

    /// The shape of a value that is one of `self` and `other`: a `CASE`'s
    /// branches, `coalesce`'s arguments, the arms of a `UNION`.
    pub fn join(self, other: JsonNode) -> JsonNode {
        use JsonShape::*;
        let nullable = self.nullable || other.nullable;
        let shape = match (self.shape, other.shape) {
            (Never, shape) | (shape, Never) => shape,
            (Any, _) | (_, Any) => Any,
            (Scalar(a), Scalar(b)) if a == b => Scalar(a),
            (Unresolved { call, arg }, Unresolved { call: c, arg: a }) if call == c && arg == a => {
                Unresolved { call, arg }
            }
            (Object(left), Object(mut right)) => {
                // A key only one side has may be missing.
                let mut fields: Vec<JsonField> = Vec::with_capacity(left.len());
                for field in left {
                    match right.iter().position(|f| f.key == field.key) {
                        Some(at) => {
                            let other = right.remove(at);
                            fields.push(JsonField {
                                key: field.key,
                                value: field.value.join(other.value),
                                optional: field.optional || other.optional,
                            });
                        }
                        None => fields.push(JsonField { optional: true, ..field }),
                    }
                }
                fields.extend(right.into_iter().map(|f| JsonField { optional: true, ..f }));
                Object(fields)
            }
            (Array(a), Array(b)) => Array(Box::new(a.join(*b))),
            (Map(a), Map(b)) => Map(Box::new(a.join(*b))),
            (Tuple(a), Tuple(b)) if a.len() == b.len() => {
                Tuple(a.into_iter().zip(b).map(|(a, b)| a.join(b)).collect())
            }
            // A fixed-length array or one of any length: an array.
            (Tuple(items), Array(element)) | (Array(element), Tuple(items)) => {
                Array(Box::new(items.into_iter().fold(*element, JsonNode::join)))
            }
            _ => Any,
        };
        JsonNode { shape, nullable }
    }

    /// `jsonb_strip_nulls`: object fields that are `null` are left out, at
    /// every depth. A `null` that is not an object field (an array element,
    /// the value itself) stays.
    pub fn strip_nulls(self) -> JsonNode {
        use JsonShape::*;
        let shape = match self.shape {
            Object(fields) => Object(
                fields
                    .into_iter()
                    .map(|field| {
                        // A value of unknown shape can be `null` unasked.
                        let unknown = field.value.may_be_json_null();
                        let value = field.value.strip_nulls();
                        JsonField {
                            key: field.key,
                            optional: field.optional || value.nullable || unknown,
                            value: JsonNode { nullable: false, ..value },
                        }
                    })
                    .collect(),
            ),
            Array(element) => Array(Box::new(element.strip_nulls())),
            Tuple(items) => Tuple(items.into_iter().map(JsonNode::strip_nulls).collect()),
            // A map's values that are null are left out too; the key set was
            // unknown anyway.
            Map(value) => {
                let value = value.strip_nulls();
                Map(Box::new(JsonNode { nullable: false, ..value }))
            }
            other => other,
        };
        JsonNode { shape, nullable: self.nullable }
    }

    /// `self || other` for jsonb. Known for two objects (the right one's
    /// keys win), two arrays, and an array with an object (which is added to
    /// it); anything else, or a side that may be `null`, is any value.
    pub fn concat(self, other: JsonNode) -> JsonNode {
        use JsonShape::*;
        if self.nullable || other.nullable {
            return JsonNode::any();
        }
        JsonNode::of(match (self.shape, other.shape) {
            (Object(left), Object(right)) => {
                let mut fields = left;
                for field in right {
                    match fields.iter().position(|f| f.key == field.key) {
                        // Present on the right: the right value. Possibly
                        // missing there: either value.
                        Some(at) if field.optional => {
                            let old = fields.remove(at);
                            fields.insert(
                                at,
                                JsonField {
                                    key: field.key,
                                    value: old.value.join(field.value),
                                    optional: old.optional,
                                },
                            );
                        }
                        Some(at) => fields[at] = field,
                        None => fields.push(field),
                    }
                }
                Object(fields)
            }
            (Array(a), Array(b)) => Array(Box::new(a.join(*b))),
            (Tuple(mut a), Tuple(b)) => {
                a.extend(b);
                Tuple(a)
            }
            (Tuple(items), Array(element)) | (Array(element), Tuple(items)) => {
                Array(Box::new(items.into_iter().fold(*element, JsonNode::join)))
            }
            // An object next to an array becomes one more element of it.
            (Array(element), object @ Object(_)) | (object @ Object(_), Array(element)) => {
                Array(Box::new(element.join(JsonNode::of(object))))
            }
            (Tuple(mut items), object @ Object(_)) => {
                items.push(JsonNode::of(object));
                Tuple(items)
            }
            (object @ Object(_), Tuple(mut items)) => {
                items.insert(0, JsonNode::of(object));
                Tuple(items)
            }
            _ => Any,
        })
    }

    /// `self - 'key'` for jsonb: the object without that key.
    pub fn without_key(self, key: &str) -> JsonNode {
        match self.shape {
            JsonShape::Object(mut fields) if !self.nullable => {
                fields.retain(|f| f.key != key);
                JsonNode::of(JsonShape::Object(fields))
            }
            _ => JsonNode::any(),
        }
    }

    /// Field `key`, when this is an object with known keys. `Some(None)`: it
    /// is one, and has no such key.
    pub fn field(&self, key: &str) -> Option<Option<&JsonField>> {
        match &self.shape {
            JsonShape::Object(fields) => Some(fields.iter().find(|f| f.key == key)),
            _ => None,
        }
    }

    /// The value at `index`, when this is an array.
    pub fn element(&self, index: usize) -> Option<&JsonNode> {
        match &self.shape {
            JsonShape::Array(element) => Some(element),
            JsonShape::Tuple(items) => items.get(index),
            _ => None,
        }
    }

    /// Whether the value can be the JSON `null` without `nullable` saying
    /// so: it is JSON from somewhere else (a stored column that holds
    /// `null`), or a value whose type is still to be asked for and may turn
    /// out to be that. `nullable` only tracks the SQL NULLs a constructor
    /// writes as `null`.
    pub fn may_be_json_null(&self) -> bool {
        matches!(self.shape, JsonShape::Any | JsonShape::Unresolved { .. })
    }

    /// Whether this says more than "a JSON value": it is a container whose
    /// structure is known. Only then is a type generated for it.
    pub fn is_structured(&self) -> bool {
        matches!(
            self.shape,
            JsonShape::Object(_) | JsonShape::Array(_) | JsonShape::Tuple(_) | JsonShape::Map(_)
        )
    }

    fn for_each(&self, visit: &mut dyn FnMut(&JsonNode)) {
        visit(self);
        match &self.shape {
            JsonShape::Object(fields) => fields.iter().for_each(|f| f.value.for_each(visit)),
            JsonShape::Array(inner) | JsonShape::Map(inner) => inner.for_each(visit),
            JsonShape::Tuple(items) => items.iter().for_each(|i| i.for_each(visit)),
            _ => {}
        }
    }

    fn for_each_mut(&mut self, visit: &mut dyn FnMut(&mut JsonNode)) {
        visit(self);
        match &mut self.shape {
            JsonShape::Object(fields) => fields.iter_mut().for_each(|f| f.value.for_each_mut(visit)),
            JsonShape::Array(inner) | JsonShape::Map(inner) => inner.for_each_mut(visit),
            JsonShape::Tuple(items) => items.iter_mut().for_each(|i| i.for_each_mut(visit)),
            _ => {}
        }
    }

    /// The SQL types of every scalar in the value.
    pub fn type_oids(&self) -> Vec<OID> {
        let mut oids = Vec::new();
        self.for_each(&mut |node| {
            if let JsonShape::Scalar(oid) = node.shape {
                oids.push(oid);
            }
        });
        oids
    }

    /// The call arguments whose type is still to be asked for, as
    /// `(call, arg)`, each once.
    pub fn unresolved(&self) -> Vec<(i32, usize)> {
        let mut sites = Vec::new();
        self.for_each(&mut |node| {
            if let JsonShape::Unresolved { call, arg } = node.shape {
                if !sites.contains(&(call, arg)) {
                    sites.push((call, arg));
                }
            }
        });
        sites
    }

    /// Settle every unresolved scalar: the type `type_of` gives for its
    /// call argument, or any value. A json type is any value too: the
    /// argument was JSON of a shape the analysis did not follow.
    pub fn resolve(&mut self, type_of: &dyn Fn(i32, usize) -> Option<OID>) {
        self.for_each_mut(&mut |node| {
            if let JsonShape::Unresolved { call, arg } = node.shape {
                node.shape = match type_of(call, arg) {
                    Some(JSON_OID | JSONB_OID) | None => JsonShape::Any,
                    Some(oid) => JsonShape::Scalar(oid),
                };
            }
        });
    }

    /// The value as it can be handed to another statement: with nothing left
    /// to resolve (the call sites belong to this statement's text) and cut
    /// off at [`MAX_DEPTH`].
    pub fn closed(mut self) -> JsonNode {
        self.resolve(&|_, _| None);
        self.limit_depth(MAX_DEPTH);
        self
    }

    fn limit_depth(&mut self, depth: usize) {
        if depth == 0 {
            if self.is_structured() {
                self.shape = JsonShape::Any;
            }
            return;
        }
        match &mut self.shape {
            JsonShape::Object(fields) => {
                fields.iter_mut().for_each(|f| f.value.limit_depth(depth - 1))
            }
            JsonShape::Array(inner) | JsonShape::Map(inner) => inner.limit_depth(depth - 1),
            JsonShape::Tuple(items) => items.iter_mut().for_each(|i| i.limit_depth(depth - 1)),
            _ => {}
        }
    }
}

/// A compact rendering for logs and tests: `{id: #23, tags: [#25|null]}`,
/// with a scalar as the OID of its type, `key?` for a key that may be
/// missing and `|null` after a value that may be `null`.
impl std::fmt::Display for JsonNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.shape {
            JsonShape::Any => write!(f, "any")?,
            JsonShape::Never => write!(f, "never")?,
            JsonShape::Scalar(oid) => write!(f, "#{oid}")?,
            JsonShape::Unresolved { call, arg } => write!(f, "?{call}.{arg}")?,
            JsonShape::Object(fields) => {
                write!(f, "{{")?;
                for (i, field) in fields.iter().enumerate() {
                    let sep = if i > 0 { ", " } else { "" };
                    let optional = if field.optional { "?" } else { "" };
                    write!(f, "{sep}{}{optional}: {}", field.key, field.value)?;
                }
                write!(f, "}}")?;
            }
            JsonShape::Array(element) => write!(f, "[{element}]")?,
            JsonShape::Map(value) => write!(f, "{{*: {value}}}")?,
            JsonShape::Tuple(items) => {
                write!(f, "(")?;
                for (i, item) in items.iter().enumerate() {
                    let sep = if i > 0 { ", " } else { "" };
                    write!(f, "{sep}{item}")?;
                }
                write!(f, ")")?;
            }
        }
        if self.nullable {
            write!(f, "|null")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use JsonShape::*;

    fn field(key: &str, value: JsonNode) -> JsonField {
        JsonField { key: key.to_string(), value, optional: false }
    }

    fn object(fields: Vec<JsonField>) -> JsonNode {
        JsonNode::of(Object(fields))
    }

    fn nullable(node: JsonNode) -> JsonNode {
        JsonNode { nullable: true, ..node }
    }

    const INT4: OID = 23;
    const TEXT: OID = 25;

    #[test]
    fn an_empty_array_literal_takes_the_other_sides_elements() {
        let rows = JsonNode::of(Array(Box::new(object(vec![field("id", JsonNode::of(Scalar(INT4)))]))));
        assert_eq!(rows.clone().join(JsonNode::literal("[]")), rows);
        assert_eq!(JsonNode::literal("[]").join(rows.clone()), rows);
        assert_eq!(rows.join(JsonNode::literal("[1]")).shape, Any);
    }

    #[test]
    fn joined_objects_keep_every_key_and_mark_the_unshared_ones_optional() {
        let a = object(vec![field("id", JsonNode::of(Scalar(INT4))), field("a", JsonNode::of(Scalar(TEXT)))]);
        let b = object(vec![field("id", nullable(JsonNode::of(Scalar(INT4)))), field("b", JsonNode::of(Scalar(TEXT)))]);
        let Object(fields) = a.join(b).shape else { panic!() };
        let summary: Vec<(&str, bool, bool)> =
            fields.iter().map(|f| (f.key.as_str(), f.optional, f.value.nullable)).collect();
        assert_eq!(summary, [("id", false, true), ("a", true, false), ("b", true, false)]);

        // `coalesce(obj, '{}')`: every key may be missing.
        let obj = object(vec![field("id", JsonNode::of(Scalar(INT4)))]);
        let Object(fields) = obj.join(JsonNode::literal("{}")).shape else { panic!() };
        assert!(fields[0].optional);
    }

    #[test]
    fn values_of_different_types_join_to_any() {
        let joined = JsonNode::of(Scalar(INT4)).join(JsonNode::of(Scalar(TEXT)));
        assert_eq!(joined.shape, Any);
        let joined = object(vec![]).join(JsonNode::literal("[]"));
        assert_eq!(joined.shape, Any);
    }

    #[test]
    fn strip_nulls_turns_null_fields_into_missing_ones_at_every_depth() {
        let inner = object(vec![field("x", nullable(JsonNode::of(Scalar(INT4))))]);
        let value = object(vec![
            field("a", nullable(JsonNode::of(Scalar(TEXT)))),
            field("b", JsonNode::of(Scalar(TEXT))),
            field("rows", JsonNode::of(Array(Box::new(nullable(inner))))),
        ]);
        let Object(fields) = value.strip_nulls().shape else { panic!() };
        assert!(fields[0].optional && !fields[0].value.nullable);
        assert!(!fields[1].optional);
        // A null array element stays; the fields of the objects in it go.
        let Array(element) = &fields[2].value.shape else { panic!() };
        assert!(element.nullable);
        let Object(inner) = &element.shape else { panic!() };
        assert!(inner[0].optional && !inner[0].value.nullable);
    }

    #[test]
    fn concat_of_objects_lets_the_right_side_win() {
        let left = object(vec![field("a", JsonNode::of(Scalar(INT4))), field("b", JsonNode::of(Scalar(INT4)))]);
        let right = object(vec![field("b", JsonNode::of(Scalar(TEXT))), field("c", JsonNode::of(Scalar(TEXT)))]);
        let Object(fields) = left.clone().concat(right).shape else { panic!() };
        let summary: Vec<(&str, &JsonShape)> = fields.iter().map(|f| (f.key.as_str(), &f.value.shape)).collect();
        assert_eq!(summary, [("a", &Scalar(INT4)), ("b", &Scalar(TEXT)), ("c", &Scalar(TEXT))]);
        // `null || {…}` is an array.
        assert_eq!(nullable(left.clone()).concat(left).shape, Any);
    }

    #[test]
    fn unresolved_scalars_are_settled_or_become_any() {
        let mut value = object(vec![
            field("a", JsonNode::of(Unresolved { call: 7, arg: 1 })),
            field("b", JsonNode::of(Unresolved { call: 7, arg: 3 })),
            field("c", JsonNode::of(Unresolved { call: 7, arg: 5 })),
        ]);
        assert_eq!(value.unresolved(), [(7, 1), (7, 3), (7, 5)]);
        value.resolve(&|_, arg| match arg {
            1 => Some(INT4),
            3 => Some(JSONB_OID),
            _ => None,
        });
        let Object(fields) = &value.shape else { panic!() };
        assert_eq!(fields[0].value.shape, Scalar(INT4));
        assert_eq!(fields[1].value.shape, Any);
        assert_eq!(fields[2].value.shape, Any);
        assert_eq!(value.type_oids(), [INT4]);
    }

    #[test]
    fn a_value_nested_too_deep_is_cut_off() {
        let mut value = JsonNode::of(Scalar(INT4));
        for _ in 0..40 {
            value = JsonNode::of(Array(Box::new(value)));
        }
        let mut depth = 0;
        let mut at = &value.closed();
        while let Array(inner) = &at.shape {
            depth += 1;
            at = inner;
        }
        assert_eq!(depth, MAX_DEPTH);
        assert_eq!(at.shape, Any);
    }
}
