//! The record a fragment or a read declares: each field typed from the
//! call's row, and the check that every column of the row reaches the
//! record (`SPEC.md`, section 12).

use std::collections::BTreeMap;

use super::error::Cause;
use super::header::{
    FieldValue, Header, RecordDeclaration, RecordField, Returns, RustType, Source,
};
use super::model::{Field, Reading};
use super::spread::Registry;

/// A record's fields' names and types, as its code declares them.
pub(crate) type RecordShape = Vec<(String, String)>;

/// What resolving a record needs of the crate.
pub(crate) struct Crate<'a> {
    pub(crate) registry: &'a Registry,
    /// The fields of each of the crate's own fragments, by the registry's
    /// key of its path.
    pub(crate) fragment_fields: &'a BTreeMap<String, Vec<Field>>,
    /// The key of the path of each record the crate declares, by its name.
    pub(crate) homes: &'a BTreeMap<String, String>,
}

/// A record whose fields are typed.
#[derive(Clone, Debug)]
pub(crate) struct Resolved {
    pub(crate) name: String,
    /// What its function returns of the rows.
    pub(crate) rows: Rows,
    /// Its fields but the list, which, in a record with a list, make its
    /// head.
    pub(crate) fields: Vec<Typed>,
}

/// What a resolved record's function returns of the rows.
#[derive(Clone, Debug)]
pub(crate) enum Rows {
    /// A fragment's record: one for each row of the fragment.
    Each,
    /// A read's record for each row.
    Many,
    /// A read's record of at most one row, or, with a list, of the head of
    /// the first row and the list of every row.
    AtMostOne { list: Option<List> },
}

/// A record's list field, which holds a record of each row.
#[derive(Clone, Debug)]
pub(crate) struct List {
    pub(crate) name: String,
    /// Its place among the record's fields, as the header declares them.
    pub(crate) at: usize,
    /// The record of each row.
    pub(crate) item: Box<Resolved>,
}

impl Resolved {
    /// Its list field, when it has one.
    pub(crate) fn list(&self) -> Option<&List> {
        match &self.rows {
            Rows::AtMostOne { list } => list.as_ref(),
            Rows::Each | Rows::Many => None,
        }
    }

    /// Each record it declares: itself, and its list's record.
    pub(crate) fn declared(&self) -> Vec<&Resolved> {
        let mut records = vec![self];
        if let Some(list) = self.list() {
            records.push(&list.item);
        }
        records
    }

    /// Its fields' names and types as the code declares them, with the
    /// list's type, `ty` giving the path of each record it names.
    pub(crate) fn shape(&self, path: &dyn Fn(&str) -> String) -> RecordShape {
        let mut shape: RecordShape =
            self.fields.iter().map(|field| (field.name.clone(), field.ty.0.clone())).collect();
        if let Some(list) = self.list() {
            shape.insert(list.at, (list.name.clone(), format!("Vec<{}>", path(&list.item.name))));
        }
        shape
    }
}

/// A record's field with its type and how it takes its value.
#[derive(Clone, Debug)]
pub(crate) struct Typed {
    pub(crate) name: String,
    pub(crate) ty: RustType,
    pub(crate) value: Value,
}

/// How a field takes its value from the row.
#[derive(Clone, Debug)]
pub(crate) enum Value {
    /// The value, unchanged.
    Same(Access),
    /// The value of a column that can be NULL, in a field that holds none:
    /// NULL fails the read.
    NotNull(Access),
    /// An integer converted to the field's type, or to the type its `Option`
    /// holds.
    Checked { access: Access, target: RustType },
    /// The record of a spread's fragment, built by its fragment's
    /// `record`.
    Nested { access: Access, fragment: String, required: bool },
    /// What a function returns of the inputs.
    Shaped { function: String, inputs: Vec<Access>, fallible: bool },
}

impl Value {
    /// The values of the row it reads, in the order its code reads them.
    pub(crate) fn accesses(&self) -> Vec<&Access> {
        match self {
            Value::Same(access)
            | Value::NotNull(access)
            | Value::Checked { access, .. }
            | Value::Nested { access, .. } => vec![access],
            Value::Shaped { inputs, .. } => inputs.iter().collect(),
        }
    }
}

/// A value of the row: a column or spread, or a column of a spread.
#[derive(Clone, Debug)]
pub(crate) struct Access {
    /// The row's field.
    pub(crate) root: Field,
    /// The fragment's field, for a column of a spread.
    pub(crate) column: Option<Field>,
    /// The name the declaration writes for it.
    pub(crate) text: String,
    /// The value's type.
    pub(crate) ty: RustType,
    /// The value's place among the call's result columns, for an error.
    pub(crate) index: usize,
}

impl Access {
    /// Whether the root is a spread whose row can be missing.
    pub(crate) fn root_missing(&self) -> bool {
        matches!(self.root.reading, Reading::MissingSpread { .. })
    }

    /// Whether this and `other` read the same value, or one reads a part of
    /// the other, so that the first can't move it.
    pub(crate) fn overlaps(&self, other: &Access) -> bool {
        self.root.name == other.root.name
            && match (&self.column, &other.column) {
                (Some(one), Some(two)) => one.name == two.name,
                _ => true,
            }
    }
}

/// The record `header` declares, typed against the call's row `fields`.
pub(crate) fn resolve(
    header: &Header,
    declaration: &RecordDeclaration,
    fields: &[Field],
    krate: &Crate<'_>,
) -> Result<Resolved, Cause> {
    let resolver = Resolver { header, record: &declaration.name, row: fields, krate };
    let resolved =
        resolver.record(declaration.name.clone(), declaration.returns, &declaration.fields)?;
    // A complete fragment states facts that its record may leave out.
    if header.is_complete() {
        return Ok(resolved);
    }
    for field in fields {
        let name = field.name.as_text();
        let taken = declaration.fields.iter().any(|declared| takes(declared, &name));
        if !taken {
            return Err(Cause::UnconsumedColumn {
                concerns: header.name.clone(),
                record: declaration.name.clone(),
                column: name,
            });
        }
    }
    Ok(resolved)
}

/// Whether the declared field takes the row's field `name`, whole or a part
/// of it.
fn takes(field: &RecordField, name: &str) -> bool {
    let named = |source: &Source| source.root == name;
    match &field.value {
        FieldValue::Source(source) | FieldValue::Checked(source) => named(source),
        FieldValue::Shaped { inputs, .. } => inputs.iter().any(named),
        FieldValue::List { fields, .. } => fields.iter().any(|field| takes(field, name)),
    }
}

struct Resolver<'a> {
    header: &'a Header,
    record: &'a str,
    row: &'a [Field],
    krate: &'a Crate<'a>,
}

impl Resolver<'_> {
    fn record(
        &self,
        name: String,
        returns: Returns,
        declared: &[RecordField],
    ) -> Result<Resolved, Cause> {
        let has_list = declared.iter().any(|field| matches!(field.value, FieldValue::List { .. }));
        let mut fields = Vec::new();
        let mut list = None;
        for (at, field) in declared.iter().enumerate() {
            if let FieldValue::List { record, fields: item } = &field.value {
                let item =
                    Resolver { record, ..*self }.record(record.clone(), Returns::Each, item)?;
                list = Some(List { name: field.name.clone(), at, item: Box::new(item) });
                continue;
            }
            let typed = self.field(field)?;
            if has_list {
                self.check_head(field)?;
            }
            fields.push(typed);
        }
        let rows = match returns {
            Returns::Each => Rows::Each,
            Returns::Many => Rows::Many,
            Returns::AtMostOne => Rows::AtMostOne { list },
        };
        Ok(Resolved { name, rows, fields })
    }

    /// Whether a head field takes only spreads, which each row repeats.
    fn check_head(&self, field: &RecordField) -> Result<(), Cause> {
        let sources: Vec<&Source> = match &field.value {
            FieldValue::Source(source) | FieldValue::Checked(source) => vec![source],
            FieldValue::Shaped { inputs, .. } => inputs.iter().collect(),
            FieldValue::List { .. } => Vec::new(),
        };
        for source in sources {
            let root = self.row.iter().find(|row| row.name.as_text() == source.root);
            if root.is_some_and(|root| root.reading.fragment().is_none()) {
                return Err(Cause::HeadFromColumn {
                    concerns: self.header.name.clone(),
                    record: self.record.to_owned(),
                    field: field.name.clone(),
                    taken: source.text(),
                });
            }
        }
        Ok(())
    }

    fn field(&self, field: &RecordField) -> Result<Typed, Cause> {
        let wrong_type = |access: &Access, declared: &RustType, checked: bool| Cause::FieldType {
            concerns: self.header.name.clone(),
            record: self.record.to_owned(),
            field: field.name.clone(),
            declared: declared.0.clone(),
            taken: access.text.clone(),
            actual: access.ty.0.clone(),
            checked,
        };
        let (ty, value) = match &field.value {
            FieldValue::Source(source) => {
                let access = self.access(field, source)?;
                let fragment = access.root.reading.fragment().map(str::to_owned);
                match fragment.filter(|_| access.column.is_none()) {
                    Some(fragment) => self.nested(field, access, &fragment)?,
                    None => match &field.ty {
                        None => (access.ty.clone(), Value::Same(access)),
                        Some(declared) if *declared == access.ty => {
                            (declared.clone(), Value::Same(access))
                        }
                        Some(declared) if access.ty.option_inner().as_ref() == Some(declared) => {
                            (declared.clone(), Value::NotNull(access))
                        }
                        Some(declared) => return Err(wrong_type(&access, declared, false)),
                    },
                }
            }
            FieldValue::Checked(source) => {
                let access = self.access(field, source)?;
                let declared =
                    field.ty.clone().expect("the header requires a checked field's type");
                if declared.is_option() && !access.ty.is_option() {
                    return Err(wrong_type(&access, &declared, true));
                }
                let target = declared.option_inner().unwrap_or_else(|| declared.clone());
                (declared, Value::Checked { access, target })
            }
            FieldValue::Shaped { function, inputs, fallible } => {
                let inputs: Vec<Access> = inputs
                    .iter()
                    .map(|input| self.access(field, input))
                    .collect::<Result<_, _>>()?;
                let declared = field.ty.clone().expect("the header requires a shaped field's type");
                let value =
                    Value::Shaped { function: function.clone(), inputs, fallible: *fallible };
                (declared, value)
            }
            FieldValue::List { .. } => unreachable!("a list is resolved as a record"),
        };
        Ok(Typed { name: field.name.clone(), ty, value })
    }

    /// The field that nests the record of the spread `access`, whose
    /// fragment is `fragment`.
    fn nested(
        &self,
        field: &RecordField,
        access: Access,
        fragment: &str,
    ) -> Result<(RustType, Value), Cause> {
        let registry = self.krate.registry;
        let key = registry.key(fragment);
        let record = registry.record_of(&key).ok_or_else(|| Cause::NoNestedRecord {
            concerns: self.header.name.clone(),
            record: self.record.to_owned(),
            field: field.name.clone(),
            taken: access.text.clone(),
            fragment: key.clone(),
        })?;
        let path = registry.code_path(&record);
        let missing = access.root_missing();
        let inferred = RustType(if missing { format!("Option<{path}>") } else { path.clone() });
        let required = match &field.ty {
            None => false,
            Some(declared) if *declared == inferred => false,
            Some(declared) if missing && declared.0 == path => true,
            Some(declared) => {
                return Err(Cause::FieldType {
                    concerns: self.header.name.clone(),
                    record: self.record.to_owned(),
                    field: field.name.clone(),
                    declared: declared.0.clone(),
                    taken: access.text.clone(),
                    actual: inferred.0,
                    checked: false,
                })
            }
        };
        let ty = if required { RustType(path) } else { inferred };
        Ok((ty, Value::Nested { access, fragment: fragment.to_owned(), required }))
    }

    /// The value of the row that `source` names, for `field`.
    fn access(&self, field: &RecordField, source: &Source) -> Result<Access, Cause> {
        let root =
            self.row.iter().find(|row| row.name.as_text() == source.root).ok_or_else(|| {
                Cause::UnknownSource {
                    concerns: self.header.name.clone(),
                    record: self.record.to_owned(),
                    field: field.name.clone(),
                    taken: source.text(),
                }
            })?;
        let Some(column) = &source.column else {
            return Ok(Access {
                root: root.clone(),
                column: None,
                text: source.text(),
                ty: root.ty.clone(),
                index: root.column,
            });
        };
        let refuse = |why: String| Cause::SpreadColumn {
            concerns: self.header.name.clone(),
            record: self.record.to_owned(),
            field: field.name.clone(),
            taken: source.text(),
            why,
        };
        let Some(fragment) = root.reading.fragment() else {
            return Err(refuse(format!("{} is a column, not a spread", source.root)));
        };
        let key = self.krate.registry.key(fragment);
        let Some(fragment_fields) = self.krate.fragment_fields.get(&key) else {
            return Err(refuse(format!(
                "{key} is another crate's fragment, whose columns that crate reads: nest its record"
            )));
        };
        let inner = fragment_fields.iter().find(|inner| inner.name.as_text() == *column);
        let Some(inner) = inner else {
            return Err(refuse(format!("{key} has no field {column}")));
        };
        let ty = match (root.reading.clone(), inner.ty.is_option()) {
            (Reading::MissingSpread { .. }, false) => RustType(format!("Option<{}>", inner.ty.0)),
            _ => inner.ty.clone(),
        };
        Ok(Access {
            root: root.clone(),
            column: Some(inner.clone()),
            text: source.text(),
            ty,
            index: root.column + inner.column,
        })
    }
}

#[cfg(test)]
#[path = "record_tests.rs"]
mod tests;
