//! The unused-pub check's report: `typed-lints-unused-pub <workspace root>`
//! reads, on its standard input, the messages of a `cargo check
//! --message-format=json-diagnostic-rendered-ansi` of the whole workspace
//! through the typed lints' wrapper, as `tools/typed-lints/clippy.sh
//! --unused-pub` runs it. It writes each diagnostic's text to its standard
//! error, as cargo would, and once the build has finished, reads the record
//! beside each workspace crate's metadata that the build compiled or found
//! fresh, and prints each `pub` item no crate of the workspace uses, by
//! crate, file and line (the `unused-pub` crate).
//!
//! It exits with 0 once it has printed the list, empty or not: the
//! workspaces still hold such items, and the list reports them without
//! failing the build. It exits with 1 when the build failed, and 2 when a
//! workspace crate's record is missing or unreadable, as it is when the
//! crate compiled without the typed lints' driver.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::Value;
use unused_pub::{Record, Verdict, findings, record_file};

fn main() -> ExitCode {
    let arguments = std::env::args_os().skip(1).collect::<Vec<_>>();
    let [root] = arguments.as_slice() else {
        eprintln!("usage: typed-lints-unused-pub <workspace root> < <cargo's JSON messages>");
        return ExitCode::from(2);
    };
    let root = match Path::new(root).canonicalize() {
        Ok(root) => root,
        Err(error) => {
            eprintln!("typed lints: the workspace's root {}: {error}", Path::new(root).display());
            return ExitCode::from(2);
        }
    };
    let mut records = Vec::new();
    let mut succeeded = false;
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
            Some("compiler-artifact") => match workspace_record(&root, &message) {
                Ok(record) => records.extend(record),
                Err(error) => {
                    eprintln!("typed lints: cargo's artifact message {error}");
                    return ExitCode::from(2);
                }
            },
            Some("build-finished") => succeeded = message["success"] == true,
            _ => {}
        }
    }
    if !succeeded {
        return ExitCode::FAILURE;
    }
    let mut read = Vec::new();
    for (crate_name, file) in records {
        match Record::read(&file) {
            Ok(record) => read.push(record),
            Err(error) => {
                eprintln!(
                    "typed lints: the unused-pub record of the crate {crate_name} ({}) {error}: \
                     lint the workspace with the typed lints' driver, as \
                     tools/typed-lints/clippy.sh does",
                    file.display()
                );
                return ExitCode::from(2);
            }
        }
    }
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

/// The crate's name and the record file of the compile that the artifact
/// message `message` names, when it is a workspace crate's and no build
/// script's: the record is beside the compile's metadata,
/// `lib<crate>-<hash>.rmeta`, whatever the files the compile wrote are
/// named, as a procedural macro's library is. A message without what cargo
/// writes in every artifact message is an error.
fn workspace_record(root: &Path, message: &Value) -> Result<Option<(String, PathBuf)>, String> {
    let field = |value: &Value, what: &str| -> Result<String, String> {
        value.as_str().map(str::to_string).ok_or_else(|| format!("names no {what}: {message}"))
    };
    let manifest = PathBuf::from(field(&message["manifest_path"], "manifest")?);
    let manifest = manifest
        .canonicalize()
        .map_err(|error| format!("names the manifest {}: {error}", manifest.display()))?;
    let kinds = message["target"]["kind"]
        .as_array()
        .ok_or_else(|| format!("names no target kind: {message}"))?;
    if !manifest.starts_with(root) || kinds.iter().any(|kind| kind == "custom-build") {
        return Ok(None);
    }
    let crate_name = field(&message["target"]["name"], "target")?.replace('-', "_");
    let file = PathBuf::from(field(&message["filenames"][0], "file")?);
    let stem = file
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| format!("names the file {}, which has no name", file.display()))?;
    let stem = stem.strip_prefix("lib").unwrap_or(stem);
    let metadata = file.with_file_name(format!("lib{stem}.rmeta"));
    Ok(Some((crate_name, record_file(&metadata))))
}
