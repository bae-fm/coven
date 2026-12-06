//! A schema's fingerprint: each object of its main schema, and each function
//! and collation of its connection, as an entry (SPEC.md section 4). An app's
//! build takes the fingerprint of the schema it compiled its statements
//! against, and a database's open compares its own schema with it, so a
//! compiled footprint holds true of every database whose open passed.

use std::collections::BTreeMap;
use std::fmt;

use rusqlite::Connection;
use sha2::{Digest, Sha256};

use crate::schema_objects::MainSchema;
use crate::select_syntax::Functions;

/// The kind of thing an entry names. Tables, views and indexes share one
/// namespace in SQLite and triggers have their own, so an entry is known by
/// its kind and its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum EntryKind {
    Table,
    Index,
    View,
    Trigger,
    Function,
    Collation,
}

impl EntryKind {
    /// The word an entry's text and an error name the kind by: for an object,
    /// the type `sqlite_schema` gives it.
    fn word(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Index => "index",
            Self::View => "view",
            Self::Trigger => "trigger",
            Self::Function => "function",
            Self::Collation => "collation",
        }
    }

    fn of_word(word: &str) -> Option<Self> {
        [Self::Table, Self::Index, Self::View, Self::Trigger, Self::Function, Self::Collation]
            .into_iter()
            .find(|kind| kind.word() == word)
    }
}

/// What an entry names: its kind and its name, ASCII lowercased as SQLite
/// compares names.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct EntryKey {
    kind: EntryKind,
    name: String,
}

impl fmt::Display for EntryKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} {}", self.kind.word(), self.name)
    }
}

/// What an entry says of the thing it names.
#[derive(Clone, Debug, PartialEq, Eq)]
enum EntryValue {
    /// A table, index, view or trigger: the table it belongs to, lowercase,
    /// and the digest of the SQL that made it (`digest`).
    Object { table: String, digest: String },
    /// A function: the definitions SQLite keeps under its name, each as
    /// text, sorted.
    Function(Vec<String>),
    /// A collation, which its name alone names: the order it gives is the
    /// app's, which its version records.
    Collation,
}

/// Each object of a main schema, and each function and collation of a
/// connection, as an entry. SQLite's own `sqlite_` objects and an object
/// with no SQL, as an index SQLite makes for a constraint, have none: the
/// table's SQL decides the latter.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaFingerprint {
    entries: BTreeMap<EntryKey, EntryValue>,
}

/// Why a text is no fingerprint that `SchemaFingerprint::encode` writes.
#[derive(Debug)]
pub enum UndecodableFingerprint {
    /// The text is no JSON array of arrays of strings.
    Json(serde_json::Error),
    /// An entry's fields, which fit no kind of entry.
    Shape {
        /// The entry's fields, its kind and name first.
        fields: Vec<String>,
    },
    /// An entry the text gives twice, by its kind and name.
    Twice {
        /// The entry, by its kind and name.
        entry: String,
    },
}

impl fmt::Display for UndecodableFingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(error) => error.fmt(formatter),
            Self::Shape { fields } => write!(formatter, "no entry has the fields {fields:?}"),
            Self::Twice { entry } => write!(formatter, "{entry} is in it twice"),
        }
    }
}

impl std::error::Error for UndecodableFingerprint {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            Self::Shape { .. } | Self::Twice { .. } => None,
        }
    }
}

/// Why the fingerprint texts an open was given make no one fingerprint.
#[derive(Debug)]
pub enum UnusableFingerprint {
    /// The text at `position`, counted from 1, is no fingerprint that this
    /// sqlive's `SchemaFingerprint::encode` writes.
    Undecodable {
        /// The text's position in the list, counted from 1.
        position: usize,
        /// What decoding it found.
        why: UndecodableFingerprint,
    },
    /// Two texts give the entry `entry`, such as `table notes`, otherwise.
    Disagree {
        /// The entry, by its kind and name.
        entry: String,
    },
}

impl fmt::Display for UnusableFingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Undecodable { position, why } => write!(
                formatter,
                "schema fingerprint text {position} is no fingerprint this sqlive writes: {why}"
            ),
            Self::Disagree { entry } => {
                write!(formatter, "two schema fingerprint texts give {entry} otherwise")
            }
        }
    }
}

impl std::error::Error for UnusableFingerprint {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Undecodable { why, .. } => Some(why),
            Self::Disagree { .. } => None,
        }
    }
}

/// What a database's schema shows otherwise than the schema the app's build
/// compiled its statements against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaDiffers {
    /// Each entry that differs, by its kind and name, and whether it is only
    /// in the database, only in the build, or in both and different, such as
    /// `trigger notes_touched only in the database`.
    pub differ: Vec<String>,
}

impl fmt::Display for SchemaDiffers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the database's schema differs from the one the app's build compiled against: {}",
            self.differ.join(", ")
        )
    }
}

impl std::error::Error for SchemaDiffers {}

impl SchemaFingerprint {
    /// What `connection` shows: each object of its main schema, each table of
    /// `host` (`MainSchema::of_host_tables`) as an ordinary table, and each
    /// function and collation registered on it.
    pub fn read(connection: &Connection, host: Option<&MainSchema>) -> rusqlite::Result<Self> {
        let mut fingerprint = Self::objects(connection, host)?;
        let functions = Functions::read(connection)?;
        for name in functions.names() {
            let mut definitions: Vec<String> =
                functions.definitions(name).iter().map(|definition| definition.text()).collect();
            definitions.sort();
            fingerprint.insert(EntryKind::Function, name, EntryValue::Function(definitions));
        }
        let collations = connection
            .prepare("SELECT name FROM pragma_collation_list")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for name in collations {
            fingerprint.insert(EntryKind::Collation, &name, EntryValue::Collation);
        }
        Ok(fingerprint)
    }

    /// The objects of `connection`'s main schema and the tables of `host`.
    fn objects(connection: &Connection, host: Option<&MainSchema>) -> rusqlite::Result<Self> {
        let mut fingerprint = Self::default();
        let made = connection
            .prepare("SELECT type,name,tbl_name,sql FROM main.sqlite_schema WHERE sql IS NOT NULL")?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (kind, name, table, sql) in made {
            if name.to_ascii_lowercase().starts_with("sqlite_") {
                continue;
            }
            let Some(kind) = EntryKind::of_word(&kind) else {
                unreachable!("sqlite_schema holds no type {kind}")
            };
            let value =
                EntryValue::Object { table: table.to_ascii_lowercase(), digest: digest(&sql)? };
            fingerprint.insert(kind, &name, value);
        }
        for (name, sql) in host.into_iter().flat_map(MainSchema::host_table_sql) {
            let value =
                EntryValue::Object { table: name.to_ascii_lowercase(), digest: digest(sql)? };
            fingerprint.insert(EntryKind::Table, name, value);
        }
        Ok(fingerprint)
    }

    fn insert(&mut self, kind: EntryKind, name: &str, value: EntryValue) {
        self.entries.insert(EntryKey { kind, name: name.to_ascii_lowercase() }, value);
    }

    /// The objects of `connection`'s main schema, with no function or
    /// collation.
    pub(crate) fn read_objects(connection: &Connection) -> rusqlite::Result<Self> {
        Self::objects(connection, None)
    }

    /// The fingerprint's entry for the function `name`, alone.
    pub(crate) fn function(&self, name: &str) -> Self {
        self.only(EntryKind::Function, name)
    }

    /// The fingerprint's entry for the collation `name`, alone.
    pub(crate) fn collation(&self, name: &str) -> Self {
        self.only(EntryKind::Collation, name)
    }

    fn only(&self, kind: EntryKind, name: &str) -> Self {
        let key = EntryKey { kind, name: name.to_ascii_lowercase() };
        let entries = self.entries.get_key_value(&key).map(|(k, v)| (k.clone(), v.clone()));
        Self { entries: entries.into_iter().collect() }
    }

    /// One piece for each SQL text of a setup, from `stages`: the objects read
    /// before the first text, then after each. A text's piece holds each
    /// object of the last stage whose last change was that text's, as the
    /// last stage shows it. An object a later text drops is in no piece.
    pub(crate) fn pieces_of_texts(stages: &[Self]) -> Vec<Self> {
        let mut pieces = vec![Self::default(); stages.len().saturating_sub(1)];
        let Some(last) = stages.last() else { return pieces };
        for (key, value) in &last.entries {
            let changed_by = (1..stages.len())
                .rev()
                .find(|&stage| stages[stage].entries.get(key) != stages[stage - 1].entries.get(key))
                .expect("the stage before the first text holds no object");
            pieces[changed_by - 1].entries.insert(key.clone(), value.clone());
        }
        pieces
    }

    /// The entries of this fingerprint that `earlier` lacks or gives
    /// otherwise.
    pub(crate) fn changed_since(&self, earlier: &Self) -> Self {
        let entries =
            self.entries.iter().filter(|(key, value)| earlier.entries.get(key) != Some(value));
        Self { entries: entries.map(|(key, value)| (key.clone(), value.clone())).collect() }
    }

    /// The fingerprint's text, which `decode` reads back.
    pub fn encode(&self) -> String {
        let entries: Vec<Vec<&str>> = self
            .entries
            .iter()
            .map(|(key, value)| {
                let mut fields = vec![key.kind.word(), key.name.as_str()];
                match value {
                    EntryValue::Object { table, digest } => fields.extend([table.as_str(), digest]),
                    EntryValue::Function(definitions) => {
                        fields.extend(definitions.iter().map(String::as_str));
                    }
                    EntryValue::Collation => {}
                }
                fields
            })
            .collect();
        serde_json::to_string(&entries).expect("a fingerprint holds only strings")
    }

    /// The fingerprint `text` encodes, or why it is none that `encode` writes.
    fn decode(text: &str) -> Result<Self, UndecodableFingerprint> {
        let entries: Vec<Vec<String>> =
            serde_json::from_str(text).map_err(UndecodableFingerprint::Json)?;
        let mut fingerprint = Self::default();
        for fields in entries {
            let shape = || UndecodableFingerprint::Shape { fields: fields.clone() };
            let [kind, name, rest @ ..] = &fields[..] else { return Err(shape()) };
            let kind = EntryKind::of_word(kind).ok_or_else(shape)?;
            let value = match (kind, rest) {
                (EntryKind::Function, definitions) if !definitions.is_empty() => {
                    EntryValue::Function(definitions.to_vec())
                }
                (EntryKind::Collation, []) => EntryValue::Collation,
                (
                    EntryKind::Table | EntryKind::Index | EntryKind::View | EntryKind::Trigger,
                    [table, digest],
                ) => EntryValue::Object { table: table.clone(), digest: digest.clone() },
                _ => return Err(shape()),
            };
            let key = EntryKey { kind, name: name.clone() };
            if fingerprint.entries.insert(key.clone(), value).is_some() {
                return Err(UndecodableFingerprint::Twice { entry: key.to_string() });
            }
        }
        Ok(fingerprint)
    }

    /// Add `other`'s entries to this fingerprint's, or name an entry the two
    /// give otherwise.
    pub fn merge(&mut self, other: &Self) -> Result<(), UnusableFingerprint> {
        for (key, value) in &other.entries {
            match self.entries.get(key) {
                Some(held) if held != value => {
                    return Err(UnusableFingerprint::Disagree { entry: key.to_string() });
                }
                Some(_) => {}
                None => {
                    self.entries.insert(key.clone(), value.clone());
                }
            }
        }
        Ok(())
    }

    /// The merge of the fingerprints `texts` encode: their entries' union.
    ///
    /// # Errors
    ///
    /// Fails when a text is no fingerprint that `encode` writes, or when two
    /// texts give an entry otherwise.
    pub fn merged(texts: &[&str]) -> Result<Self, UnusableFingerprint> {
        let mut merged = Self::default();
        for (index, text) in texts.iter().enumerate() {
            let fingerprint = Self::decode(text)
                .map_err(|why| UnusableFingerprint::Undecodable { position: index + 1, why })?;
            merged.merge(&fingerprint)?;
        }
        Ok(merged)
    }

    /// What `database`, the fingerprint of a database's schema (`read`), shows
    /// otherwise than this one, the build's, or `None` when it shows the same.
    /// An object or function that `host_object` says is the host's own, and
    /// that this fingerprint doesn't list, is left out: the host made it, and
    /// the app's build never ran the SQL that makes it.
    pub fn differences(
        &self,
        database: &Self,
        host_object: impl Fn(&str) -> bool,
    ) -> Option<SchemaDiffers> {
        let mut differ = Vec::new();
        for (key, value) in &self.entries {
            match database.entries.get(key) {
                None => differ.push(format!("{key} only in the build")),
                Some(held) if held != value => differ.push(format!("{key} differs")),
                Some(_) => {}
            }
        }
        for key in database.entries.keys() {
            let hosts = matches!(
                key.kind,
                EntryKind::Table
                    | EntryKind::Index
                    | EntryKind::View
                    | EntryKind::Trigger
                    | EntryKind::Function
            ) && host_object(&key.name);
            if !self.entries.contains_key(key) && !hosts {
                differ.push(format!("{key} only in the database"));
            }
        }
        (!differ.is_empty()).then_some(SchemaDiffers { differ })
    }
}

/// The SHA-256 digest, as lowercase hexadecimal, of `sql`'s tokens joined by
/// single spaces: a comment or a change of whitespace changes no digest.
fn digest(sql: &str) -> rusqlite::Result<String> {
    let tokens = crate::token_scan::scan(sql)?;
    let joined: Vec<&str> = tokens.iter().map(|(_, range)| &sql[range.clone()]).collect();
    Ok(hex::encode(Sha256::digest(joined.join(" ").as_bytes())))
}

#[cfg(test)]
#[path = "schema_fingerprint_tests.rs"]
mod tests;
