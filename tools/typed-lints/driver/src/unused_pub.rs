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
//! workspace, in the order of the roots, each with the roots in
//! `TYPED_LINTS_UNUSED_PUB_ROOTS`, as `clippy.sh --unused-pub --with <root>`
//! runs them: a build of an app that compiles coven's crates from a local
//! checkout compiles only the libraries the app uses, and coven's own build
//! records the uses of its tests and tools. Each build records only its own
//! workspace's crates, since cargo runs the typed lints' wrapper only on a
//! build's workspace members, so the report reads a build's records of the
//! crates under that build's root alone: the app's build compiles coven's
//! crates without the wrapper, and coven's own build records them.
//!
//! It exits with 0 once it has printed the list, empty or not: the list
//! reports and fails nothing. It exits with 1 when a build failed or the
//! input holds another number of builds than roots, as when a build stopped
//! before it started, and 2 when a workspace crate's record is missing or
//! unreadable, as it is when the crate compiled without the typed lints'
//! driver.

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::Value;
use unused_pub::{Record, Verdict, findings, record_file};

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
    let mut records = Vec::new();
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
            Some("compiler-artifact") => match own_record(roots.get(builds), &message) {
                Ok(record) => records.extend(record),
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
    if builds != roots.len() || !succeeded {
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
/// message `message` names, when it is the crate of the workspace under
/// `root`, the root of the build the message is part of, a build script's
/// among them: cargo compiles a workspace member's build script through the
/// wrapper too, and it uses the workspace's items as other code does. None
/// for a message of a build past the last root. A message without what cargo
/// writes in every artifact message is an error.
fn own_record(
    root: Option<&PathBuf>,
    message: &Value,
) -> Result<Option<(String, PathBuf)>, String> {
    let Some(root) = root else { return Ok(None) };
    let field = |value: &Value, what: &str| -> Result<String, String> {
        value.as_str().map(str::to_string).ok_or_else(|| format!("names no {what}: {message}"))
    };
    let manifest = PathBuf::from(field(&message["manifest_path"], "manifest")?);
    // The manifest itself may be a link to a file elsewhere, as in Bazel's
    // sandbox: its folder says which workspace it is in.
    let folder = manifest
        .parent()
        .ok_or_else(|| format!("names a manifest in no folder: {message}"))?
        .canonicalize()
        .map_err(|error| format!("names the manifest {}: {error}", manifest.display()))?;
    if !folder.starts_with(root) {
        return Ok(None);
    }
    let crate_name = field(&message["target"]["name"], "target")?.replace('-', "_");
    let file = PathBuf::from(field(&message["filenames"][0], "file")?);
    Ok(Some((crate_name, record_file(&file))))
}
