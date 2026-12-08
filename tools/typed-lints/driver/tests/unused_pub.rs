//! The unused-pub check over the fixture workspace `fixtures/unused_pub/`:
//! each crate's compile through the driver, as cargo runs it, writes its
//! record, and the report, given cargo's messages of those compiles, names
//! each `pub` item of the earlier crate that no crate uses and each that
//! only tests use, and nothing else: no item another crate or a build
//! script uses, or its own crate uses, no test support that tests use, no
//! item the policy names as an entry point or that keeps its symbol's name,
//! and no field whose name a macro outside the workspace writes. A compile
//! whose record is missing stops the report.

mod support;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::OnceLock;

use support::{FIXTURES, Fixture, extern_library, out_dir};
use unused_pub::record_file;

/// The report, as cargo's messages run it.
const REPORT: &str = env!("CARGO_BIN_EXE_typed-lints-unused-pub");

const BASE: Fixture<'static> = Fixture {
    source: "unused_pub/base.rs",
    crate_name: "unused_pub_base",
    manifest_dir: "unused_pub",
};
/// A crate outside the workspace, whose macro the base calls.
const OUTSIDE: Fixture<'static> = Fixture {
    source: "unused_pub_outside.rs",
    crate_name: "unused_pub_outside",
    manifest_dir: ".",
};
/// A build script, which cargo compiles through the driver as it does the
/// workspace's crates.
const BUILD_SCRIPT: Fixture<'static> = Fixture {
    source: "unused_pub/build.rs",
    crate_name: "build_script_build",
    manifest_dir: "unused_pub",
};
const USER: Fixture<'static> = Fixture {
    source: "unused_pub/user.rs",
    crate_name: "unused_pub_user",
    manifest_dir: "unused_pub",
};

/// The fixture's crates, compiled once for every test of the file: the
/// base with its fakes' feature, the user, and the user's tests. Each is
/// its crate's name and the file its compile wrote, which the record is
/// beside.
fn compiled() -> &'static [(&'static str, PathBuf)] {
    static COMPILED: OnceLock<Vec<(&'static str, PathBuf)>> = OnceLock::new();
    COMPILED.get_or_init(|| {
        let out_dir = out_dir("unused_pub");
        OUTSIDE.compile(&out_dir, [] as [&str; 0]);
        let mut base_arguments = extern_library("unused_pub_outside", &out_dir);
        base_arguments.extend(["--cfg", "feature=\"test-utils\""].map(String::from));
        BASE.compile(&out_dir, base_arguments);
        let base = extern_library("unused_pub_base", &out_dir);
        USER.compile(&out_dir, &base);
        BUILD_SCRIPT.compile(&out_dir, &base);
        let mut tests = base;
        tests
            .extend(["--test", "-C", "extra-filename=-tests", "--emit=metadata"].map(String::from));
        USER.compile(&out_dir, tests);
        vec![
            ("unused_pub_base", out_dir.join("libunused_pub_base.rlib")),
            ("unused_pub_user", out_dir.join("libunused_pub_user.rlib")),
            ("unused_pub_user", out_dir.join("libunused_pub_user-tests.rmeta")),
            // cargo names a build script's program, beside its metadata.
            ("build-script-build", out_dir.join("build_script_build")),
        ]
    })
}

/// cargo's messages of a build that compiled `artifacts`, as
/// `--message-format=json` writes them, and finished.
fn messages(artifacts: &[(&str, PathBuf)]) -> String {
    let manifest = Path::new(FIXTURES).join("unused_pub/Cargo.toml");
    let mut lines = artifacts
        .iter()
        .map(|(name, file)| {
            serde_json::json!({
                "reason": "compiler-artifact",
                "manifest_path": manifest,
                "target": { "kind": [kind_of(name)], "name": name },
                "filenames": [file],
            })
            .to_string()
        })
        .collect::<Vec<_>>();
    lines.push(serde_json::json!({ "reason": "build-finished", "success": true }).to_string());
    lines.join("\n") + "\n"
}

/// The kind of target cargo's message names for the target `name`.
fn kind_of(name: &str) -> &'static str {
    if name == "build-script-build" { "custom-build" } else { "lib" }
}

/// Runs the report over the fixture's workspace with `messages` as input.
fn report(messages: &str) -> Output {
    let mut child = Command::new(REPORT)
        .arg(Path::new(FIXTURES).join("unused_pub"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the report runs");
    child
        .stdin
        .take()
        .expect("the report's input is a pipe")
        .write_all(messages.as_bytes())
        .expect("the report reads its input");
    child.wait_with_output().expect("the report ends")
}

#[test]
fn names_each_pub_item_no_crate_uses_and_each_only_tests_use() {
    let output = report(&messages(compiled()));
    let stdout = String::from_utf8(output.stdout).expect("the report writes UTF-8");
    let stderr = String::from_utf8(output.stderr).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(0), "{stdout}{stderr}");

    let mut found = stdout
        .lines()
        .filter_map(|line| {
            let (place, rest) = line.trim_start().split_once(": ")?;
            let (file, line) = place.rsplit_once(':')?;
            let verdict = if rest.ends_with("is used only by tests") {
                "tests only"
            } else if rest.ends_with("is used by no crate of the workspace") {
                "unused"
            } else {
                return None;
            };
            Some((file.to_string(), line.parse::<usize>().ok()?, verdict))
        })
        .collect::<Vec<_>>();
    found.sort();

    let mut expected = Vec::new();
    for source in ["base.rs", "user.rs"] {
        let text = std::fs::read_to_string(Path::new(FIXTURES).join("unused_pub").join(source))
            .expect("the fixture reads");
        for (number, line) in (1..).zip(text.lines()) {
            for verdict in ["unused", "tests only"] {
                if line.trim_end().ends_with(&format!("// {verdict}"))
                    || line.contains(&format!("/* {verdict} */"))
                {
                    expected.push((source.to_string(), number, verdict));
                }
            }
        }
    }
    expected.sort();
    assert_eq!(found, expected, "the items the report names, then the fixture's:\n{stdout}");
}

#[test]
fn stops_when_a_compiles_record_is_missing() {
    // The other crates' records, copied: the user's own is missing.
    let out_dir = out_dir("unused_pub_unrecorded");
    let artifacts = compiled()
        .iter()
        .map(|(name, file)| {
            let copy = out_dir.join(file.file_name().expect("a compile's file has a name"));
            if *name != "unused_pub_user" || file.extension() != Some("rlib".as_ref()) {
                std::fs::copy(record_file(file), record_file(&copy)).expect("the record copies");
            }
            (*name, copy)
        })
        .collect::<Vec<_>>();
    let output = report(&messages(&artifacts));
    let stderr = String::from_utf8(output.stderr).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("the unused-pub record of the crate unused_pub_user"),
        "the report stopped for another reason:\n{stderr}"
    );
}
