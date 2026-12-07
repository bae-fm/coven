//! A statement's footprint as the compiler of sqlive-compose builds it, so
//! that sqlive reads no SQL when a live query first runs the statement
//! (SPEC.md section 4). The footprint holds true of a database whose open
//! found its schema to be the one the compiler built it against
//! (`SchemaFingerprint`), so it carries no schema of its own. The program
//! ships each footprint compressed: its JSON text as one zstd frame.

use std::collections::BTreeSet;
use std::fmt;
use std::marker::PhantomData;

use rusqlite::{Connection, Statement};

use crate::footprint::Footprint;
use crate::read_report::ReadReport;
use crate::schema_objects::MainSchema;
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
    pub footprint: &'static [u8],
    handle: PhantomData<H>,
}

impl<H> CompiledStatement<H> {
    /// The read of `sql`, whose footprint `footprint` encodes.
    pub const fn new(sql: &'static str, footprint: &'static [u8]) -> Self {
        Self { sql, footprint, handle: PhantomData }
    }
}

/// A statement's footprint as the compiler built it, with the tables and
/// views the statement reads.
pub struct CompiledFootprint {
    footprint: Footprint,
    /// Each table and view whose name the statement looked up at any depth
    /// and found, lowercase.
    reads: BTreeSet<String>,
}

/// Why sqlive can't analyze a statement, which so has no compiled footprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unanalyzable {
    /// The shape that stops sqlive, or the parser's message.
    pub why: String,
}

/// The zstd level a footprint is compressed at. The compiler runs in an app's
/// build, again after each change of a crate, and zstd's higher levels take
/// several times as long for a few percent less.
const COMPRESSION_LEVEL: i32 = 9;

/// A compiled footprint's bytes that this sqlive can't decode.
#[derive(Debug)]
pub struct UndecodableFootprint(String);

impl fmt::Display for UndecodableFootprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "sqlive can't decode a compiled footprint: {}", self.0)
    }
}

impl std::error::Error for UndecodableFootprint {}

impl CompiledFootprint {
    /// The footprint of `sql`, prepared on `connection` as `statement`, against
    /// `schema`, the connection's; or why sqlive can't analyze the statement:
    /// its footprint would depend on every row of every table the statement
    /// reads, or count every column of the schema it was built against as
    /// read.
    pub(crate) fn build(
        connection: &Connection,
        schema: &MainSchema,
        sql: &str,
        statement: &Statement<'_>,
    ) -> rusqlite::Result<Result<Self, Unanalyzable>> {
        let (footprint, looked_up) =
            Footprint::read(connection, schema, sql, statement, Places::Find)?;
        if let ReadReport::Whole { why } = ReadReport::of(&footprint) {
            return Ok(Err(Unanalyzable { why }));
        }
        if let UnreportedColumns::Unknown { why, .. } = &*footprint.unreported {
            return Ok(Err(Unanalyzable { why: why.clone() }));
        }
        let reads = looked_up.into_iter().filter(|name| schema.holds(name)).collect();
        Ok(Ok(Self { footprint, reads }))
    }

    /// The footprint as the program ships it, which `decode` reads back: its
    /// JSON text, compressed as one zstd frame that ends with a checksum of
    /// the text.
    pub fn encode(&self) -> Vec<u8> {
        let text = serde_json::to_vec(&self.footprint)
            .expect("a footprint holds only strings, numbers and lists");
        compress(&text).expect("zstd compresses any bytes in memory")
    }

    /// The footprint `encoded` holds.
    ///
    /// # Errors
    ///
    /// Fails when `encoded` is no footprint this sqlive's `encode` writes:
    /// no whole zstd frame, a frame whose text doesn't match its checksum, or
    /// a text that is no footprint.
    pub fn decode(encoded: &[u8]) -> Result<Footprint, UndecodableFootprint> {
        let text =
            zstd::decode_all(encoded).map_err(|error| UndecodableFootprint(error.to_string()))?;
        serde_json::from_slice(&text).map_err(|error| UndecodableFootprint(error.to_string()))
    }

    /// Whether the statement reads the table or view `name`, itself or
    /// through a view: building its footprint looked the name up and found an
    /// object.
    pub fn reads(&self, name: &str) -> bool {
        self.reads.contains(&name.to_ascii_lowercase())
    }

    /// What the footprint narrows.
    pub fn report(&self) -> ReadReport {
        ReadReport::of(&self.footprint)
    }
}

/// `text` as one zstd frame with a checksum.
fn compress(text: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut compressor = zstd::bulk::Compressor::new(COMPRESSION_LEVEL)?;
    compressor.include_checksum(true)?;
    compressor.compress(text)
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
