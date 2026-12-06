//! A statement's footprint as the compiler of sqlive-compose builds it, so
//! that sqlive reads no SQL when a live query first runs the statement
//! (SPEC.md section 4): the footprint, with what building it found in the schema
//! it was built against, which the open database's schema must match.

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;

use rusqlite::{Connection, Statement};
use serde::{Deserialize, Serialize};

use crate::footprint::{Footprint, Found};
use crate::read_report::ReadReport;
use crate::schema_objects::MainSchema;
use crate::select_syntax::{Definition, Functions};
use crate::table_places::Places;
use crate::unreported_columns::UnreportedColumns;

/// A read the compiler of sqlive-compose built: its SQL, its footprint as
/// the compiler encoded it (`CompiledFootprint::encode`), and `H`, the kind of
/// handle that runs it (`Writer` or `ReadOnly`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompiledStatement<H> {
    /// The statement.
    pub sql: &'static str,
    /// Its footprint, encoded.
    pub footprint: &'static str,
    handle: PhantomData<H>,
}

impl<H> CompiledStatement<H> {
    /// The read of `sql`, whose footprint `footprint` encodes.
    pub const fn new(sql: &'static str, footprint: &'static str) -> Self {
        Self { sql, footprint, handle: PhantomData }
    }
}

/// A statement's footprint, with what building it found in the schema.
#[derive(Serialize, Deserialize)]
pub struct CompiledFootprint {
    footprint: Footprint,
    schema: FootprintSchema,
}

/// What building a footprint found in the schema, which the footprint holds true of
/// any schema where it finds the same.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FootprintSchema {
    /// Each name the build looked up among the main schema's tables and
    /// views, lowercase, with the object it found, if any.
    objects: BTreeMap<String, Option<FoundObject>>,
    /// Each function name the build asked about, lowercase, with what the
    /// connection defines under it.
    functions: BTreeMap<String, Vec<Definition>>,
}

/// An object of the main schema that a name found.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FoundObject {
    /// Its name as the schema stores it.
    stored: String,
    /// Its kind, as an error names it (`MainSchema::definition`).
    kind: String,
    /// The SQL that made it, then each of its unique indexes: every other
    /// fact a footprint reads of the object follows from those.
    definition: Vec<String>,
}

/// Why sqlive can't analyze a statement, which so has no compiled footprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unanalyzable {
    /// The shape that stops sqlive, or the parser's message.
    pub why: String,
}

/// What a schema shows otherwise than the schema a compiled footprint was built
/// against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaDiffers {
    /// Each object and function that differs, as its kind and name, such as
    /// `table notes`.
    pub differ: Vec<String>,
}

impl fmt::Display for SchemaDiffers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "a compiled statement's footprint was built against a schema that differs from the \
             database's in {}",
            self.differ.join(", ")
        )
    }
}

impl std::error::Error for SchemaDiffers {}

/// A compiled footprint's text that this sqlive can't decode.
#[derive(Debug)]
pub struct UndecodableFootprint(String);

impl fmt::Display for UndecodableFootprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "sqlive can't decode a compiled footprint: {}", self.0)
    }
}

impl std::error::Error for UndecodableFootprint {}

impl CompiledFootprint {
    /// The footprint of `sql`, prepared on `connection` as `statement`, with what
    /// building it found in `schema`, the connection's; or why sqlive can't
    /// analyze the statement: its footprint would depend on every row of every
    /// table the statement reads, or count every column of the schema it was
    /// built against as read.
    pub(crate) fn build(
        connection: &Connection,
        schema: &MainSchema,
        sql: &str,
        statement: &Statement<'_>,
    ) -> rusqlite::Result<Result<Self, Unanalyzable>> {
        let (footprint, found) = Footprint::read(connection, schema, sql, statement, Places::Find)?;
        if let ReadReport::Whole { why } = ReadReport::of(&footprint) {
            return Ok(Err(Unanalyzable { why }));
        }
        if let UnreportedColumns::Unknown { why, .. } = &*footprint.unreported {
            return Ok(Err(Unanalyzable { why: why.clone() }));
        }
        let functions = Functions::read(connection)?;
        let schema = FootprintSchema::of(schema, &functions, &found);
        Ok(Ok(Self { footprint, schema }))
    }

    /// The footprint's text, which `decode` reads back.
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("a footprint holds only strings, numbers and lists")
    }

    /// The footprint `text` encodes.
    ///
    /// # Errors
    ///
    /// Fails when `text` is no footprint this sqlive's `encode` writes.
    pub fn decode(text: &str) -> Result<Self, UndecodableFootprint> {
        serde_json::from_str(text).map_err(|error| UndecodableFootprint(error.to_string()))
    }

    /// Whether the statement reads the table or view `name`, itself or
    /// through a view: building its footprint looked the name up and found an
    /// object.
    pub fn reads(&self, name: &str) -> bool {
        self.schema.objects.get(&name.to_ascii_lowercase()).is_some_and(Option::is_some)
    }

    /// What the footprint narrows.
    pub fn report(&self) -> ReadReport {
        ReadReport::of(&self.footprint)
    }

    /// Whether `schema`, `connection`'s, and the functions `connection`
    /// defines show each object and function as building the footprint found it;
    /// or else what they show otherwise.
    pub fn check(
        &self,
        connection: &Connection,
        schema: &MainSchema,
    ) -> rusqlite::Result<Result<(), SchemaDiffers>> {
        let functions = Functions::read(connection)?;
        let found = Found {
            objects: self.schema.objects.keys().cloned().collect(),
            functions: self.schema.functions.keys().cloned().collect(),
        };
        let now = FootprintSchema::of(schema, &functions, &found);
        let differ = self.schema.differences(&now);
        Ok(if differ.is_empty() { Ok(()) } else { Err(SchemaDiffers { differ }) })
    }

    /// The footprint, for a schema `check` found as the footprint's.
    pub fn into_footprint(self) -> Footprint {
        self.footprint
    }
}

impl FootprintSchema {
    /// What `schema` and `functions` show of the names `found` holds.
    fn of(schema: &MainSchema, functions: &Functions, found: &Found) -> Self {
        let objects = found
            .objects
            .iter()
            .map(|name| {
                let object = schema.definition(name).map(|(stored, kind, definition)| {
                    FoundObject { stored, kind: kind.to_owned(), definition }
                });
                (name.clone(), object)
            })
            .collect();
        let functions = found
            .functions
            .iter()
            .map(|name| (name.clone(), functions.definitions(name)))
            .collect();
        Self { objects, functions }
    }

    /// Each object and function `now` shows otherwise than this does, as
    /// its kind and name.
    fn differences(&self, now: &Self) -> Vec<String> {
        let mut differ = Vec::new();
        for (name, object) in &self.objects {
            let current = now.objects.get(name).and_then(Option::as_ref);
            if object.as_ref() != current {
                let kind = object.as_ref().or(current).map_or("object", |found| &found.kind);
                differ.push(format!("{kind} {name}"));
            }
        }
        for (name, definitions) in &self.functions {
            if now.functions.get(name) != Some(definitions) {
                differ.push(format!("function {name}"));
            }
        }
        differ
    }
}

/// A float in a footprint's text, as its bits: JSON's numbers hold no infinity.
pub(crate) mod float_bits {
    use serde::{Deserialize, Deserializer, Serializer};

    pub(crate) fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(value.to_bits())
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        Ok(f64::from_bits(u64::deserialize(deserializer)?))
    }
}

/// An ordering in a footprint's text, as -1, 0 or 1.
pub(crate) mod ordering {
    use serde::{de::Error as _, Deserialize, Deserializer, Serializer};
    use std::cmp::Ordering;

    pub(crate) fn serialize<S: Serializer>(
        ordering: &Ordering,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_i8(*ordering as i8)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Ordering, D::Error> {
        match i8::deserialize(deserializer)? {
            -1 => Ok(Ordering::Less),
            0 => Ok(Ordering::Equal),
            1 => Ok(Ordering::Greater),
            other => Err(D::Error::custom(format!("{other} is no ordering"))),
        }
    }
}

#[cfg(test)]
#[path = "compiled_footprint_tests.rs"]
mod tests;
