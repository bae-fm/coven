//! The hand-out rules run by the driver, as cargo runs it, over the fixture
//! package `fixtures/dependencies/`: `clippy::owner_hands_out_dependency`,
//! `clippy::handle_not_from_its_owner`, `clippy::shared_state_outside_handle`
//! and `clippy::facet_keeps_more_than_its_owner` each find what the lines of their sources mark, and nothing else, in the
//! crate the fixture depends on as in the fixture; a value of the earlier
//! crate's type hands out what that type's methods hand out; and test code
//! answers to none of them.

mod findings;
mod support;

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use findings::{MarkedFindings, assert_findings_marked, marked_source};
use support::{FIXTURES, Fixture, extern_library, out_dir};

const BASE: Fixture<'static> = Fixture {
    source: "dependencies/base.rs",
    crate_name: "dependencies_base",
    manifest_dir: "dependencies",
};
const FIXTURE: Fixture<'static> = Fixture {
    source: "dependencies/src/lib.rs",
    crate_name: "dependencies",
    manifest_dir: "dependencies",
};

/// The folder of the rusqlite fixture library, compiled once for the file's
/// tests.
fn rusqlite() -> &'static Path {
    static COMPILED: OnceLock<PathBuf> = OnceLock::new();
    COMPILED.get_or_init(|| {
        let out_dir = out_dir("owner_hands_out_dependency_rusqlite");
        let rusqlite = Fixture { source: "rusqlite.rs", crate_name: "rusqlite", manifest_dir: "." };
        rusqlite.compile(&out_dir, ["--cap-lints=allow"], &[]);
        out_dir
    })
}

/// The diagnostics of the fixture's compile against the base compiled into
/// `out_dir`.
fn compile_fixture(out_dir: &Path) -> String {
    let arguments = extern_library("rusqlite", rusqlite())
        .into_iter()
        .chain(extern_library("dependencies_base", out_dir))
        .chain(["--cfg", "feature=\"test-utils\""].map(String::from));
    FIXTURE.compile(out_dir, arguments, &[])
}

#[test]
fn finds_what_owners_hand_out_and_nothing_else() {
    let out_dir = out_dir("owner_hands_out_dependency");
    let diagnostics = BASE.compile(&out_dir, extern_library("rusqlite", rusqlite()), &[]);
    BASE.assert_findings("clippy::owner_hands_out_dependency", &diagnostics);
    let diagnostics = compile_fixture(&out_dir);
    for (lint, marked) in [
        (
            "clippy::owner_hands_out_dependency",
            &[
                "dependencies/src/lib.rs",
                "dependencies/src/database.rs",
                "dependencies/src/facets.rs",
            ][..],
        ),
        ("clippy::handle_not_from_its_owner", &["dependencies/src/handles.rs"]),
        ("clippy::facet_keeps_more_than_its_owner", &["dependencies/src/facet_fields.rs"]),
        ("clippy::shared_state_outside_handle", &["dependencies/src/shared.rs"]),
    ] {
        assert_findings_marked(lint, &diagnostics, marked);
    }
}

/// A compiler wrapper that remaps the folder the compile runs in to `.`, as
/// `--remap-path-prefix=<folder>=.` does, leaves an earlier workspace crate's
/// files no path on disk in the later crate's compile: its types count as
/// the workspace's still, so a method that holds an owner through them hands
/// out the owner's handle.
#[test]
fn an_earlier_crate_whose_paths_are_remapped_to_its_compile_folder_is_the_workspaces() {
    let out_dir = out_dir("owner_hands_out_dependency_remapped");
    // The folder cargo runs the test and its compiles in is the package's;
    // Bazel runs them above it and names the fixtures from there.
    let folder = std::env::current_dir().expect("the test runs in a folder");
    let source = folder.join(FIXTURES).join(BASE.source);
    let base = Fixture { source: source.to_str().expect("a UTF-8 path"), ..BASE };
    let remap = format!("--remap-path-prefix={}=.", folder.display());
    let arguments = extern_library("rusqlite", rusqlite()).into_iter().chain([remap]);
    base.compile(&out_dir, arguments, &[]);
    let diagnostics = compile_fixture(&out_dir);
    assert_findings_marked(
        "clippy::handle_not_from_its_owner",
        &diagnostics,
        &["dependencies/src/handles.rs"],
    );
}

#[test]
fn a_union_named_as_a_facet_stops_the_compile() {
    let fixture = Fixture {
        source: "facet_union/src/lib.rs",
        crate_name: "facet_union",
        manifest_dir: "facet_union",
    };
    let out_dir = out_dir("owner_hands_out_dependency_facet_union");
    let output = fixture.run(&out_dir, [""; 0], &[]);
    let diagnostics = String::from_utf8(output.stderr).expect("rustc writes UTF-8");
    assert!(!output.status.success(), "the compile went on:\n{diagnostics}");
    assert!(diagnostics.contains("which is no struct or enum"), "{diagnostics}");
}

#[test]
fn a_module_file_rustc_writes_with_a_backslash_is_the_marked_fixture() {
    let marked = ["dependencies/src/lib.rs", "dependencies/src/database.rs"];
    let on_windows =
        "D:\\a\\coven\\tools\\typed-lints\\driver/tests/fixtures\\dependencies/src\\database.rs";
    assert_eq!(marked_source(on_windows, &marked), "dependencies/src/database.rs");
    let on_unix = "/work/driver/tests/fixtures/dependencies/src/lib.rs";
    assert_eq!(marked_source(on_unix, &marked), "dependencies/src/lib.rs");
    assert_eq!(marked_source("other.rs", &marked), "other.rs");
}
