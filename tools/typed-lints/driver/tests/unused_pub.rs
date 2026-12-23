//! The unused-pub check over the fixture workspaces `fixtures/unused_pub/`
//! and `fixtures/unused_pub_other/`, which it takes as one: each crate's
//! compile through the driver, as cargo runs it, writes its record, and the
//! report, given cargo's messages of those compiles, names each `pub` item
//! that no crate of either uses and each that only tests use, and nothing
//! else: no item another crate, of either workspace, or a build script uses,
//! or its own crate uses, no test support that tests use, no item the policy
//! names as an entry point or that keeps its symbol's name, and no field
//! whose name a macro outside the workspaces writes. An item of a file that a
//! build generated for a call is named at the call. The report reads a
//! build's records of its own workspace's crates alone, as coven's build
//! records the coven crates that an app's build compiles without the driver.
//! A compile whose record is missing stops the report, and so does input
//! with no build of one of the workspaces.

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
/// A crate of the second workspace, which uses an item of the first.
const OTHER: Fixture<'static> = Fixture {
    source: "unused_pub_other/other.rs",
    crate_name: "unused_pub_other",
    manifest_dir: "unused_pub_other",
};

/// The roots of the workspaces the check takes as one.
fn roots() -> [PathBuf; 2] {
    ["unused_pub", "unused_pub_other"].map(|root| Path::new(FIXTURES).join(root))
}

/// The fixture's crates, compiled once for every test of the file, as a
/// run that takes both workspaces as one compiles them: the base with its
/// fakes' feature, the user, the user's tests, and the second workspace's
/// crate. Each is its crate's name and the file its compile wrote, which the
/// record is beside.
fn compiled() -> &'static [(&'static str, PathBuf)] {
    static COMPILED: OnceLock<Vec<(&'static str, PathBuf)>> = OnceLock::new();
    COMPILED.get_or_init(|| {
        let out_dir = out_dir("unused_pub");
        let roots = std::env::join_paths(roots()).expect("the roots join");
        let env = [("TYPED_LINTS_UNUSED_PUB_ROOTS", roots.as_os_str())];
        OUTSIDE.compile(&out_dir, [] as [&str; 0], &[]);
        let mut base_arguments = extern_library("unused_pub_outside", &out_dir);
        base_arguments.extend(["--cfg", "feature=\"test-utils\""].map(String::from));
        BASE.compile(&out_dir, base_arguments, &env);
        let base = extern_library("unused_pub_base", &out_dir);
        USER.compile(&out_dir, &base, &env);
        BUILD_SCRIPT.compile(&out_dir, &base, &env);
        OTHER.compile(&out_dir, &base, &env);
        let mut tests = base;
        tests
            .extend(["--test", "-C", "extra-filename=-tests", "--emit=metadata"].map(String::from));
        USER.compile(&out_dir, tests, &env);
        vec![
            ("unused_pub_base", out_dir.join("libunused_pub_base.rlib")),
            ("unused_pub_user", out_dir.join("libunused_pub_user.rlib")),
            ("unused_pub_user", out_dir.join("libunused_pub_user-tests.rmeta")),
            // cargo names a build script's program, beside its metadata.
            ("build-script-build", out_dir.join("build_script_build")),
            ("unused_pub_other", out_dir.join("libunused_pub_other.rlib")),
        ]
    })
}

/// cargo's messages of `builds`, each the artifacts of one build, one
/// build after the other in the order of the roots, as
/// `--message-format=json` writes them, each finished.
fn messages(builds: &[Vec<(&str, PathBuf)>]) -> String {
    let mut lines = Vec::new();
    for build in builds {
        for (name, file) in build {
            let manifest = Path::new(FIXTURES).join(workspace_of(name)).join("Cargo.toml");
            let message = serde_json::json!({
                "reason": "compiler-artifact",
                "manifest_path": manifest,
                "target": { "kind": [kind_of(name)], "name": name },
                "filenames": [file],
            });
            lines.push(message.to_string());
        }
        lines.push(serde_json::json!({ "reason": "build-finished", "success": true }).to_string());
    }
    lines.join("\n") + "\n"
}

/// The builds of the fixture's workspaces that compiled `artifacts`: one
/// build of each workspace that holds an artifact.
fn by_workspace<'a>(artifacts: &[(&'a str, PathBuf)]) -> Vec<Vec<(&'a str, PathBuf)>> {
    ["unused_pub", "unused_pub_other"]
        .into_iter()
        .map(|workspace| {
            artifacts
                .iter()
                .filter(|(name, _)| workspace_of(name) == workspace)
                .cloned()
                .collect::<Vec<_>>()
        })
        .filter(|build| !build.is_empty())
        .collect()
}

/// The fixture workspace whose build compiles the crate `name`.
fn workspace_of(name: &str) -> &'static str {
    if name == "unused_pub_other" { "unused_pub_other" } else { "unused_pub" }
}

/// The kind of target cargo's message names for the target `name`.
fn kind_of(name: &str) -> &'static str {
    if name == "build-script-build" { "custom-build" } else { "lib" }
}

/// Runs the report over the fixture's workspaces with `messages` as input.
fn report(messages: &str) -> Output {
    let mut child = Command::new(REPORT)
        .args(roots())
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
    let output = report(&messages(&by_workspace(compiled())));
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
    for (workspace, source) in
        [("unused_pub", "base.rs"), ("unused_pub", "user.rs"), ("unused_pub_other", "other.rs")]
    {
        let text = std::fs::read_to_string(Path::new(FIXTURES).join(workspace).join(source))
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
    let output = report(&messages(&by_workspace(&artifacts)));
    let stderr = String::from_utf8(output.stderr).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("the unused-pub record of the crate unused_pub_user"),
        "the report stopped for another reason:\n{stderr}"
    );
}

#[test]
fn stops_when_a_workspace_has_no_build() {
    // The second workspace's build stopped before it started, as cargo does
    // when it can't read the workspace: its messages hold no build.
    let first = compiled()
        .iter()
        .filter(|(name, _)| workspace_of(name) == "unused_pub")
        .cloned()
        .collect::<Vec<_>>();
    let output = report(&messages(&by_workspace(&first)));
    let stdout = String::from_utf8(output.stdout).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(1), "{stdout}");
    assert!(stdout.is_empty(), "the report printed a list:\n{stdout}");
}

#[test]
fn reads_a_build_s_records_of_its_own_workspace_alone() {
    // The second workspace's build compiles the base too, as an app's build
    // compiles coven's crates: outside its workspace, so with no record.
    let out_dir = out_dir("unused_pub_unwrapped");
    let base = out_dir.join("libunused_pub_base.rlib");
    std::fs::copy(&compiled()[0].1, &base).expect("the base copies");
    let mut builds = by_workspace(compiled());
    builds[1].insert(0, ("unused_pub_base", base));
    let output = report(&messages(&builds));
    let stdout = String::from_utf8(output.stdout).expect("the report writes UTF-8");
    let stderr = String::from_utf8(output.stderr).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(0), "{stdout}{stderr}");
    let recorded = report(&messages(&by_workspace(compiled())));
    assert_eq!(stdout, String::from_utf8(recorded.stdout).expect("the report writes UTF-8"));
}

#[test]
fn stops_when_a_message_names_a_manifest_in_no_folder() {
    let message = serde_json::json!({ "reason": "compiler-artifact", "manifest_path": "/" });
    let output = report(&format!("{message}\n"));
    let stderr = String::from_utf8(output.stderr).expect("the report writes UTF-8");
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("names a manifest in no folder"),
        "the report stopped for another reason:\n{stderr}"
    );
}
