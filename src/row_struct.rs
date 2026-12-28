//! The one emitter for "a struct with a field per result column, plus the
//! code that reads it from a row".
//!
//! Query rows, composites and views all describe their struct as a
//! [`RowShape`] and get the struct definitions from
//! [`RowShape::emit_structs`]; a query row also gets its decoder from
//! [`RowShape::emit_decoder`]. Columns named `prefix__field` can be folded
//! into nested structs (see [`crate::column_grouping`]); a group whose columns
//! all come from the nullable side of an outer join is `Option<Struct>`.
//!
//! What differs between the callers is data, not code: the attributes on
//! each struct and field, and the name a decode error reports.

use crate::column_grouping::{group_by_double_underscore, GroupedField};
use crate::ident::{dedupe_idents, ident_tokens, sql_to_rs_string, CaseType};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

/// Where each result column goes: straight onto the row struct, or into a
/// group. Indices are positions in the column list the layout was built from.
#[derive(Debug)]
pub enum Slot {
    Plain(usize),
    Group {
        /// The shared prefix (`owner` of `owner__name`).
        name: String,
        optional: bool,
        /// Each member's index and its name without the prefix.
        members: Vec<(usize, String)>,
    },
}

/// One slot per column, no grouping.
pub fn flat_layout(column_count: usize) -> Vec<Slot> {
    (0..column_count).map(Slot::Plain).collect()
}

/// Folds `prefix__field` columns into groups. Each column is given as the
/// name to group on and whether it is nullable only because of an outer join.
pub fn grouped_layout<'a>(columns: impl IntoIterator<Item = (&'a str, bool)>) -> Vec<Slot> {
    let items: Vec<(usize, String, bool)> = columns
        .into_iter()
        .enumerate()
        .map(|(i, (name, join_nullable))| (i, name.to_string(), join_nullable))
        .collect();
    group_by_double_underscore(
        items,
        |(_, name, _)| name,
        |(_, _, join_nullable)| *join_nullable,
        |(_, name, _), stripped| *name = stripped,
    )
    .into_iter()
    .map(|slot| match slot {
        GroupedField::Plain((index, _, _)) => Slot::Plain(index),
        GroupedField::Group {
            group_name,
            fields,
            optional,
        } => Slot::Group {
            name: group_name,
            optional,
            members: fields.into_iter().map(|(index, name, _)| (index, name)).collect(),
        },
    })
    .collect()
}

/// A column as the callbacks of [`RowShape::build`] see it.
#[derive(Debug, Clone, Copy)]
pub struct Place<'a> {
    /// Position in the column list.
    pub index: usize,
    /// For a column inside a group, its name without the group prefix.
    pub member: Option<&'a str>,
}

/// What a caller says about one field once its Rust name is settled.
pub struct FieldParts {
    /// The column's name in the row, for decoders that look it up by name.
    pub column: String,
    /// The column name a decode error reports.
    pub label: String,
    /// The field's full Rust type, `Option` included.
    pub ty: TokenStream,
    /// Doc and serde attributes.
    pub attrs: TokenStream,
    /// Set for a json column that is decoded into a type of its own.
    pub json: Option<JsonRead>,
}

/// How a json / jsonb column with a known shape is read.
#[derive(Debug, Clone)]
pub struct JsonRead {
    /// The type the JSON deserializes into, without `Option`.
    pub ty: TokenStream,
    /// The column can be NULL, or the JSON `null`: either is `None`.
    pub nullable: bool,
    /// The `json_as` codec that reads `ty`, when serde alone does not (see
    /// [`crate::json_codegen::JsonType::via`]).
    pub via: Option<TokenStream>,
}

impl JsonRead {
    /// The field's type: `ty`, in an `Option` when it can be absent.
    pub fn field_type(&self) -> TokenStream {
        let ty = &self.ty;
        if self.nullable {
            quote! { Option<#ty> }
        } else {
            quote! { #ty }
        }
    }

    /// The `#[serde(with = …)]` of a struct field holding the column, when
    /// it is read through a codec.
    pub fn serde_with(&self) -> Option<TokenStream> {
        let via = self.via.as_ref()?;
        let via = if self.nullable { quote! { json_as::Opt<#via> } } else { via.clone() };
        let path = format!("json_as::As::<{}>", via.to_string().replace(' ', ""));
        Some(quote! { #[serde(with = #path)] })
    }

    /// The expression that reads the column at position `at` of `row`: a
    /// `Result` of the field's type.
    pub fn get(&self, at: &TokenStream) -> TokenStream {
        let ty = &self.ty;
        if let Some(via) = &self.via {
            return if self.nullable {
                quote! {
                    row.try_get::<usize, Option<postgres_types::Json<Option<json_as::Via<#via, #ty>>>>>(#at)
                        .map(|json| json.and_then(|json| json.0).map(|value| value.0))
                }
            } else {
                quote! {
                    row.try_get::<usize, postgres_types::Json<json_as::Via<#via, #ty>>>(#at)
                        .map(|json| (json.0).0)
                }
            };
        }
        if self.nullable {
            quote! {
                row.try_get::<usize, Option<postgres_types::Json<Option<#ty>>>>(#at)
                    .map(|json| json.and_then(|json| json.0))
            }
        } else {
            quote! {
                row.try_get::<usize, postgres_types::Json<#ty>>(#at).map(|json| json.0)
            }
        }
    }
}

#[derive(Debug)]
pub struct RowField {
    /// Position of the column in the result, as of generation time.
    pub index: usize,
    pub column: String,
    pub label: String,
    /// Field name, unique within its struct.
    pub ident: TokenStream,
    pub ty: TokenStream,
    pub attrs: TokenStream,
    pub json: Option<JsonRead>,
}

#[derive(Debug)]
pub struct RowGroup {
    /// Field name on the row struct.
    pub ident: TokenStream,
    /// Name of the nested struct.
    pub struct_name: proc_macro2::Ident,
    pub optional: bool,
    pub fields: Vec<RowField>,
}

#[derive(Debug)]
pub enum RowMember {
    Field(RowField),
    Group(RowGroup),
}

/// A row struct: its name and, in order, its fields and groups.
#[derive(Debug)]
pub struct RowShape {
    pub name: TokenStream,
    /// `name` as decode errors report it.
    item: String,
    pub members: Vec<RowMember>,
}

impl RowShape {
    /// Builds the shape for `layout`.
    ///
    /// `candidate` proposes a Rust name for a column; names are then made
    /// unique per struct (the row struct's fields and groups together, and
    /// the fields of each group), and `finish` supplies the rest of the field
    /// given the name it ended up with. Nested structs are named
    /// `{nested_prefix}{Group}`.
    pub fn build(
        name: TokenStream,
        nested_prefix: &str,
        layout: Vec<Slot>,
        candidate: impl Fn(Place) -> String,
        finish: impl Fn(Place, &TokenStream) -> FieldParts,
    ) -> Self {
        let field = |place: Place, ident: &str| {
            let ident = ident_tokens(ident);
            let parts = finish(place, &ident);
            RowField {
                index: place.index,
                column: parts.column,
                label: parts.label,
                ident,
                ty: parts.ty,
                attrs: parts.attrs,
                json: parts.json,
            }
        };

        let top_idents = dedupe_idents(
            layout
                .iter()
                .map(|slot| match slot {
                    Slot::Plain(index) => candidate(Place { index: *index, member: None }),
                    Slot::Group { name, .. } => sql_to_rs_string(name, CaseType::Snake),
                })
                .collect(),
        );
        let mut struct_names = dedupe_idents(
            layout
                .iter()
                .filter_map(|slot| match slot {
                    Slot::Group { name, .. } => Some(format!(
                        "{}{}",
                        nested_prefix,
                        sql_to_rs_string(name, CaseType::Pascal)
                    )),
                    Slot::Plain(_) => None,
                })
                .collect(),
        )
        .into_iter();

        let members = layout
            .iter()
            .zip(&top_idents)
            .map(|(slot, top_ident)| match slot {
                Slot::Plain(index) => {
                    RowMember::Field(field(Place { index: *index, member: None }, top_ident))
                }
                Slot::Group { optional, members, .. } => {
                    let places: Vec<Place> = members
                        .iter()
                        .map(|(index, name)| Place { index: *index, member: Some(name) })
                        .collect();
                    let idents = dedupe_idents(places.iter().map(|p| candidate(*p)).collect());
                    RowMember::Group(RowGroup {
                        ident: ident_tokens(top_ident),
                        struct_name: format_ident!(
                            "{}",
                            struct_names.next().expect("one name per group")
                        ),
                        optional: *optional,
                        fields: places
                            .iter()
                            .zip(&idents)
                            .map(|(place, ident)| field(*place, ident))
                            .collect(),
                    })
                }
            })
            .collect();

        RowShape {
            item: name.to_string(),
            name,
            members,
        }
    }

    /// Every column's field, in column order.
    pub fn columns(&self) -> Vec<&RowField> {
        let mut fields: Vec<&RowField> = self
            .members
            .iter()
            .flat_map(|member| match member {
                RowMember::Field(field) => std::slice::from_ref(field),
                RowMember::Group(group) => group.fields.as_slice(),
            })
            .collect();
        fields.sort_by_key(|f| f.index);
        fields
    }

    /// The nested group structs followed by the row struct. `attrs` go on the
    /// row struct and `group_attrs` on each nested one (docs, derives).
    pub fn emit_structs(&self, attrs: &TokenStream, group_attrs: &TokenStream) -> TokenStream {
        let field_def = |f: &RowField| {
            let RowField { ident, ty, attrs, .. } = f;
            quote! {
                #attrs
                pub #ident: #ty
            }
        };

        let nested = self.members.iter().filter_map(|member| match member {
            RowMember::Group(group) => {
                let struct_name = &group.struct_name;
                let fields = group.fields.iter().map(field_def);
                Some(quote! {
                    #group_attrs
                    pub struct #struct_name {
                        #(#fields),*
                    }
                })
            }
            RowMember::Field(_) => None,
        });

        let fields = self.members.iter().map(|member| match member {
            RowMember::Field(field) => field_def(field),
            RowMember::Group(RowGroup { ident, struct_name, optional: true, .. }) => {
                quote! { pub #ident: Option<#struct_name> }
            }
            RowMember::Group(RowGroup { ident, struct_name, .. }) => {
                quote! { pub #ident: #struct_name }
            }
        });

        let name = &self.name;
        quote! {
            #(#nested)*

            #attrs
            pub struct #name {
                #(#fields),*
            }
        }
    }

    /// The decoder of the row struct. Columns are found by name, resolved to
    /// positions once per result set: `COLUMNS`, `decode_all` and
    /// `decode(row, at)`, next to `TryFrom<Row>` for a single row.
    pub fn emit_decoder(&self) -> TokenStream {
        let assign = |f: &RowField| {
            let ident = &f.ident;
            let value = self.read(f);
            quote! { #ident: #value }
        };

        let mut assignments: Vec<TokenStream> = Vec::new();
        for member in &self.members {
            match member {
                RowMember::Field(f) => assignments.push(assign(f)),
                RowMember::Group(group) => {
                    let RowGroup { ident, struct_name, .. } = group;
                    let fields = group.fields.iter().map(assign);
                    let construct = quote! {
                        #struct_name {
                            #(#fields),*
                        }
                    };
                    if group.optional {
                        // Every member comes from the same outer-joined
                        // relation, so they are NULL together: probe the
                        // first and only read the rest when it is present.
                        // `NullProbe` accepts any Postgres type, where a
                        // typed sentinel would fail the type check for every
                        // column that is not of that type.
                        let is_null = self.probe(&group.fields[0]);
                        assignments.push(quote! {
                            #ident: if #is_null {
                                None
                            } else {
                                Some(#construct)
                            }
                        });
                    } else {
                        assignments.push(quote! { #ident: #construct });
                    }
                }
            }
        }

        let name = &self.name;
        let item = &self.item;

        // `decode(row, at)` reads column `i` of the generated list from
        // position `at[i]`.
        let columns = self.columns();
        let column_count = columns.len();
        let names = columns.iter().map(|f| f.column.as_str());
        quote! {
            impl #name {
                /// Result columns as they were at generation time.
                const COLUMNS: [&'static str; #column_count] = [#(#names),*];

                /// Decode a whole result set, locating the columns once.
                pub fn decode_all(
                    rows: Vec<tokio_postgres::Row>,
                ) -> Result<Vec<Self>, super::errors::DecodeError> {
                    let Some(first) = rows.first() else {
                        return Ok(Vec::new());
                    };
                    let at = super::errors::column_positions(#item, &Self::COLUMNS, first)?;
                    rows.iter().map(|row| Self::decode(row, &at)).collect()
                }

                fn decode(
                    row: &tokio_postgres::Row,
                    at: &[usize; #column_count],
                ) -> Result<Self, super::errors::DecodeError> {
                    Ok(Self {
                        #(#assignments),*
                    })
                }
            }

            impl TryFrom<tokio_postgres::Row> for #name {
                type Error = super::errors::DecodeError;

                fn try_from(row: tokio_postgres::Row) -> Result<Self, Self::Error> {
                    let at = super::errors::column_positions(#item, &Self::COLUMNS, &row)?;
                    Self::decode(&row, &at)
                }
            }
        }
    }

    /// `row.try_get(<position>)?`, a failure attributed to this struct and
    /// the column as a `DecodeError`.
    fn read(&self, f: &RowField) -> TokenStream {
        let (at, err) = self.locate(f);
        match &f.json {
            Some(json) => {
                let get = json.get(&at);
                quote! { #get.map_err(#err)? }
            }
            None => quote! { row.try_get(#at).map_err(#err)? },
        }
    }

    /// Whether the column is NULL, read without committing to its type.
    fn probe(&self, f: &RowField) -> TokenStream {
        let (at, err) = self.locate(f);
        quote! {
            row.try_get::<usize, super::nullable::NullProbe>(#at)
                .map_err(#err)?
                .is_null
        }
    }

    /// The `try_get` argument for a column and the `map_err` closure for it.
    fn locate(&self, f: &RowField) -> (TokenStream, TokenStream) {
        let RowField { index, label, .. } = f;
        let item = &self.item;
        let at = quote! { at[#index] };
        let err = quote! { super::errors::DecodeError::at(#item, #label, #at) };
        (at, err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(columns: &[(&str, bool)]) -> RowShape {
        RowShape::build(
            quote! { Row },
            "Row",
            grouped_layout(columns.iter().copied()),
            |place| sql_to_rs_string(place.member.unwrap_or(columns[place.index].0), CaseType::Snake),
            |place, _| FieldParts {
                column: columns[place.index].0.to_string(),
                label: columns[place.index].0.to_string(),
                ty: quote! { i32 },
                attrs: quote! {},
                json: None,
            },
        )
    }

    fn compact(tokens: TokenStream) -> String {
        tokens.to_string().replace(' ', "")
    }

    #[test]
    fn clashing_names_are_made_unique_at_every_level() {
        let shape = shape(&[
            ("owner", false),
            ("owner__id", false),
            ("owner__Id", false),
            ("Owner__x", false),
        ]);
        let structs = compact(shape.emit_structs(&quote! {}, &quote! {}));
        assert!(structs.contains("pubstructRowOwner{pubid:i32,pubid2:i32}"), "{structs}");
        assert!(structs.contains("pubstructRowOwner2{pubx:i32}"), "{structs}");
        assert!(
            structs.contains("pubstructRow{pubowner:i32,pubowner2:RowOwner,pubowner3:RowOwner2}"),
            "{structs}"
        );
    }

    #[test]
    fn optional_group_is_probed_before_it_is_read() {
        let shape = shape(&[("id", false), ("o__a", true), ("o__b", true)]);
        assert!(compact(shape.emit_structs(&quote! {}, &quote! {})).contains("pubo:Option<RowO>"));

        let resolved = compact(shape.emit_decoder());
        assert!(resolved.contains(r#"constCOLUMNS:[&'staticstr;3usize]=["id","o__a","o__b"];"#));
        assert!(resolved.contains("b:row.try_get(at[2usize])"));
        // The group is read only past the probe of its first column.
        assert!(resolved.contains("NullProbe>(at[1usize])"), "{resolved}");
        assert!(resolved.contains("else{Some(RowO{a:row.try_get(at[1usize])"), "{resolved}");
    }
}
