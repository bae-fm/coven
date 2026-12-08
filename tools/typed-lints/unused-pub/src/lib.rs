//! The unused-pub check's records and its report. rustc's dead-code lint
//! finds an item that nothing in its crate uses, unless other crates can
//! reach it: it takes a `pub` item for used, since another crate might use
//! it. The crates of a workspace are used only inside it, so a `pub` item
//! that no crate of the workspace uses is dead too. No compile sees every
//! use, since the uses of an item come from the crates compiled after it.
//! So each workspace crate's compile through the typed lints' driver writes
//! a record beside its metadata: the crate's `pub` items, and the
//! workspace's items its code uses. After the workspace's compiles, the
//! report reads every record of the build and names each `pub` item that
//! no record's code uses.
//!
//! The check can take the crates of several workspaces as one, as when a
//! workspace builds another's crates from a local checkout: each compile
//! then counts the uses of every one of those workspaces' items, and the
//! report reads every one of their records.
//!
//! A record names an item by a key that every compile that sees the item
//! gives it alike: what it is and its path from its crate's root, as
//! `function coven_foundation::clock::now` or `method
//! coven::Coven::open`. A re-export goes by the `use` item that makes it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// One compile's record.
#[derive(Serialize, Deserialize)]
pub struct Record {
    /// The crate's name, as Rust names it.
    #[serde(rename = "crate")]
    pub crate_name: String,
    /// The crate's items that other crates can reach. A compile of the
    /// crate's tests lists none: the crate's own compile lists them.
    pub items: Vec<Item>,
    /// The keys of the crate's items that other programs call, which count
    /// as used: a `#[no_mangle]` function, the binary's `main`, and those
    /// the policy's `entry_points` names.
    pub entry_points: BTreeSet<String>,
    /// The keys of the workspace's items the crate's production code uses.
    pub uses: BTreeSet<String>,
    /// The keys of the workspace's items the crate's test code uses.
    pub test_uses: BTreeSet<String>,
}

/// An item other crates can reach.
#[derive(Clone, Serialize, Deserialize)]
pub struct Item {
    /// How every record names the item.
    pub key: String,
    /// How the report names it.
    pub name: String,
    /// The file that declares it, relative to the root of the workspace that
    /// holds it. An item of a file that a build generated is in the file of
    /// the call that generated it (`declaring_call`).
    pub file: String,
    /// The line that declares it.
    pub line: usize,
    /// Whether the item is test support, which compiles only for tests, as
    /// a fake under a `test-utils` feature does.
    pub test_support: bool,
}

/// Why a record could not be read.
#[derive(Debug)]
pub enum RecordError {
    /// The file could not be read.
    Read(std::io::Error),
    /// The file holds no record.
    Parse(toml::de::Error),
}

impl fmt::Display for RecordError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RecordError::Read(error) => write!(formatter, "could not be read: {error}"),
            RecordError::Parse(error) => write!(formatter, "holds no record: {error}"),
        }
    }
}

/// The record file of the compile that wrote `file`, its metadata file or
/// another: the record is beside the metadata file,
/// `lib<crate>-<hash>.unused-pub.toml` beside `lib<crate>-<hash>.rmeta`,
/// whatever the compile's other files are named, as a procedural macro's
/// library and a build script's program (`build_script_build`, with no
/// `lib`) are.
pub fn record_file(file: &Path) -> PathBuf {
    let stem = file.file_stem().expect("a compile's file has a name").to_string_lossy();
    let stem = stem.strip_prefix("lib").unwrap_or(&stem);
    file.with_file_name(format!("lib{stem}.unused-pub.toml"))
}

/// The call, in a crate's source, that a build generated a file for: the
/// file below the crate's folder and the line.
#[derive(Deserialize)]
pub struct DeclaringCall {
    pub file: String,
    pub line: usize,
}

/// The call that the build generated the source file `file` for, which
/// sqlive-compose names in `<name>.call.json` beside the file it generates
/// for a call, `<name>.rs`; none for a file with no such file beside it.
pub fn declaring_call(file: &Path) -> Result<Option<DeclaringCall>, String> {
    if file.extension().is_none_or(|extension| extension != "rs") {
        return Ok(None);
    }
    let call_file = file.with_extension("call.json");
    let text = match std::fs::read_to_string(&call_file) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{}: {error}", call_file.display())),
    };
    serde_json::from_str(&text)
        .map(Some)
        .map_err(|error| format!("{} names no call: {error}", call_file.display()))
}

impl Record {
    /// The record as its file holds it.
    pub fn text(&self) -> String {
        toml::to_string(self).expect("a record has only text, numbers and lists")
    }

    /// Reads the record in `file`.
    pub fn read(file: &Path) -> Result<Record, RecordError> {
        let text = std::fs::read_to_string(file).map_err(RecordError::Read)?;
        toml::from_str(&text).map_err(RecordError::Parse)
    }
}

/// What the report says of an item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Verdict {
    /// No code of the workspace uses the item.
    Unused,
    /// Only test code uses the item, which is no test support.
    OnlyTests,
}

impl fmt::Display for Verdict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Verdict::Unused => "is used by no crate of the workspace",
            Verdict::OnlyTests => "is used only by tests",
        })
    }
}

/// An item the report names, in the crate that declares it.
pub struct Finding {
    pub crate_name: String,
    pub item: Item,
    pub verdict: Verdict,
}

/// Each item of `records` that no record's production code uses, by crate,
/// file and line: unused, or used only by tests. Test support counts as used
/// when tests use it. The same item in several records, as a crate built
/// for two targets lists it, is one item.
pub fn findings(records: &[Record]) -> Vec<Finding> {
    let mut items = BTreeMap::new();
    let mut used = BTreeSet::new();
    let mut test_used = BTreeSet::new();
    for record in records {
        for item in &record.items {
            items.entry(item.key.as_str()).or_insert((record.crate_name.as_str(), item));
        }
        used.extend(record.uses.iter().chain(&record.entry_points).map(String::as_str));
        test_used.extend(record.test_uses.iter().map(String::as_str));
    }
    let mut findings = items
        .into_iter()
        .filter(|(key, _)| !used.contains(key))
        .filter_map(|(key, (crate_name, item))| {
            let verdict = match (test_used.contains(key), item.test_support) {
                (false, _) => Verdict::Unused,
                (true, false) => Verdict::OnlyTests,
                (true, true) => return None,
            };
            Some(Finding { crate_name: crate_name.to_string(), item: item.clone(), verdict })
        })
        .collect::<Vec<_>>();
    findings.sort_by(|left, right| {
        (&left.crate_name, &left.item.file, left.item.line, &left.item.name).cmp(&(
            &right.crate_name,
            &right.item.file,
            right.item.line,
            &right.item.name,
        ))
    });
    findings
}
