//! The unused-pub check's report: `typed-lints-unused-pub <workspace
//! root>...` reads, on its standard input, the messages of a `cargo check
//! --message-format=json-diagnostic-rendered-ansi` of the whole workspace
//! through the typed lints' wrapper, as `tools/typed-lints/clippy.sh
//! --unused-pub` runs it. It writes each diagnostic's text to its standard
//! error, as cargo would, and once the build has finished, reads the record
//! beside each workspace crate's metadata that the build compiled or found
//! fresh, and prints each `pub` item no crate of the workspace uses, by
//! crate, file and line (the `unused-pub` crate).
//!
//! Several roots take the crates of each of those workspaces as one
//! workspace's. The input is then the messages of one build of each whole
//! workspace, one after the other, each with the roots in
//! `TYPED_LINTS_UNUSED_PUB_ROOTS`, as `clippy.sh --unused-pub --with <root>`
//! runs them: a build of an app that compiles coven's crates from a local
//! checkout compiles only the libraries the app uses, and coven's own build
//! records the uses of its tests and tools.
//!
//! A crate's record comes from whichever build recorded it. cargo runs the
//! typed lints' wrapper only on a build's workspace members, so the app's
//! build compiles coven's crates without it and writes them no records;
//! coven's own build records each of them. A crate that no build recorded
//! stops the report.
//!
//! It exits with 0 once it has printed the list, empty or not: the list
//! reports and fails nothing. It exits with 1 when a build failed or the
//! input holds fewer builds than roots, as when a build stopped before it
//! started, and 2 when a workspace crate's record is missing or unreadable,
//! as it is when the crate compiled without the typed lints' driver.

use std::collections::BTreeMap;
use std::io::{BufRead, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::Value;
use unused_pub::{Record, RecordError, Verdict, findings, record_file};

fn main() -> ExitCode {
    let arguments = std::env::args_os().skip(1).collect::<Vec<_>>();
    if arguments.is_empty() {
        eprintln!("usage: typed-lints-unused-pub <workspace root>... < <cargo's JSON messages>");
        return ExitCode::from(2);
    }
    let mut roots = Vec::new();
    for root in &arguments {
        match Path::new(root).canonicalize() {
            Ok(root) => roots.push(root),
            Err(error) => {
                eprintln!(
                    "typed lints: the workspace's root {}: {error}",
                    Path::new(root).display()
                );
                return ExitCode::from(2);
            }
        }
    }
    let mut compiles = Vec::new();
    // Whether each build finished, and every one succeeded.
    let mut builds = 0;
    let mut succeeded = true;
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("cargo writes its messages in UTF-8");
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            eprintln!("{line}");
            continue;
        };
        match message["reason"].as_str() {
            Some("compiler-message") => {
                if let Some(rendered) = message["message"]["rendered"].as_str() {
                    eprint!("{rendered}");
                }
            }
            Some("compiler-artifact") => match workspace_compile(&roots, &message) {
                Ok(compile) => compiles.extend(compile),
                Err(error) => {
                    eprintln!("typed lints: cargo's artifact message {error}");
                    return ExitCode::from(2);
                }
            },
            Some("build-finished") => {
                builds += 1;
                succeeded &= message["success"] == true;
            }
            _ => {}
        }
    }
    if builds < roots.len() || !succeeded {
        return ExitCode::FAILURE;
    }
    let read = match read_records(compiles) {
        Ok(read) => read,
        Err(error) => {
            eprintln!("typed lints: {error}");
            return ExitCode::from(2);
        }
    };
    let findings = findings(&read);
    let mut crate_name = None;
    for finding in &findings {
        if crate_name != Some(&finding.crate_name) {
            println!("{}:", finding.crate_name);
            crate_name = Some(&finding.crate_name);
        }
        println!(
            "  {}:{}: {} {}",
            finding.item.file, finding.item.line, finding.item.name, finding.verdict
        );
    }
    if findings.is_empty() {
        return ExitCode::SUCCESS;
    }
    let count = |verdict| findings.iter().filter(|finding| finding.verdict == verdict).count();
    println!(
        "unused pub items: {} used by no crate of the workspace, {} used only by tests",
        count(Verdict::Unused),
        count(Verdict::OnlyTests)
    );
    ExitCode::SUCCESS
}

/// A compile of a workspace crate that a build compiled or found fresh.
struct Compile {
    /// What the compile builds: the package's manifest, the target's kinds
    /// and name, and whether it is the target's tests. Two builds that
    /// compile one crate give the same unit.
    unit: (PathBuf, String, String, bool),
    /// The crate's name, as Rust names it.
    crate_name: String,
    /// The record file of the compile.
    record: PathBuf,
}

/// The records of `compiles`: for each unit, the record of each compile that
/// wrote one. A unit that no compile recorded, or a record that can't be
/// read, is an error.
fn read_records(compiles: Vec<Compile>) -> Result<Vec<Record>, String> {
    let mut units: BTreeMap<_, Vec<Compile>> = BTreeMap::new();
    for compile in compiles {
        units.entry(compile.unit.clone()).or_default().push(compile);
    }
    let mut read = Vec::new();
    for compiles in units.into_values() {
        let before = read.len();
        for compile in &compiles {
            match Record::read(&compile.record) {
                Ok(record) => read.push(record),
                Err(RecordError::Read(error)) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!(
                        "the unused-pub record of the crate {} ({}) {error}",
                        compile.crate_name,
                        compile.record.display()
                    ));
                }
            }
        }
        if read.len() == before {
            let compile = &compiles[0];
            return Err(format!(
                "no build recorded the crate {} ({} has no unused-pub record): lint the \
                 workspace with the typed lints' driver, as tools/typed-lints/clippy.sh does",
                compile.crate_name,
                compile.record.display()
            ));
        }
    }
    Ok(read)
}

/// The compile that the artifact message `message` names, when it is of the
/// crate of a workspace under one of `roots`, a build script's among them:
/// cargo compiles a workspace member's build script through the wrapper too,
/// and it uses the workspace's items as other code does. A message without
/// what cargo writes in every artifact message is an error.
fn workspace_compile(roots: &[PathBuf], message: &Value) -> Result<Option<Compile>, String> {
    let field = |value: &Value, what: &str| -> Result<String, String> {
        value.as_str().map(str::to_string).ok_or_else(|| format!("names no {what}: {message}"))
    };
    let manifest = PathBuf::from(field(&message["manifest_path"], "manifest")?);
    let manifest = manifest
        .canonicalize()
        .map_err(|error| format!("names the manifest {}: {error}", manifest.display()))?;
    if !roots.iter().any(|root| manifest.starts_with(root)) {
        return Ok(None);
    }
    let name = field(&message["target"]["name"], "target")?;
    let kinds = message["target"]["kind"]
        .as_array()
        .map(|kinds| kinds.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(","))
        .ok_or_else(|| format!("names no target's kinds: {message}"))?;
    let test = message["profile"]["test"]
        .as_bool()
        .ok_or_else(|| format!("names no profile: {message}"))?;
    let file = PathBuf::from(field(&message["filenames"][0], "file")?);
    Ok(Some(Compile {
        crate_name: name.replace('-', "_"),
        unit: (manifest, kinds, name, test),
        record: record_file(&file),
    }))
}
