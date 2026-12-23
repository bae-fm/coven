//! `clippy::method_takes_capability` run by the driver, as cargo runs it,
//! over the fixture crate `fixtures/owners/parameters.rs`, under the policy
//! of its folder: the lint finds each function of an impl, no constructor or
//! composition root, that takes a construction-only capability or a handle,
//! and nothing else; it finds nothing in test code; and the fixture's mark
//! holds.

mod findings;
mod support;

use findings::MarkedFindings;
use support::{FIXTURES, Fixture, extern_library, out_dir};

#[test]
fn finds_the_methods_that_take_a_capability_or_a_handle_and_nothing_else() {
    let out_dir = out_dir("method_takes_capability");
    let base =
        Fixture { source: "owners/base.rs", crate_name: "owners_base", manifest_dir: "owners" };
    base.compile(&out_dir, ["--cap-lints=allow"], &[]);
    let fixture = Fixture {
        source: "owners/parameters.rs",
        crate_name: "owners_parameters",
        manifest_dir: "owners",
    };
    let test_builds = ["--cfg", "feature=\"test-utils\""].map(String::from);
    let arguments = extern_library("owners_base", &out_dir).into_iter().chain(test_builds);
    let diagnostics = fixture.compile(&out_dir, arguments, &[]);
    fixture.assert_findings("clippy::method_takes_capability", &diagnostics);
}

/// Bazel's sandbox gives a compile a folder of links to the files it reads.
/// The crate and its workspace are that folder's, not those of the files the
/// links lead to.
#[cfg(unix)]
#[test]
fn a_workspace_of_links_to_files_elsewhere_holds_its_crates() {
    const FILES: [&str; 5] =
        ["Cargo.toml", "owner-construction-check.toml", "base.rs", "parameters.rs", "src/lib.rs"];
    let out_dir = out_dir("method_takes_capability_links");
    let linked = out_dir.join("owners");
    std::fs::remove_dir_all(&linked)
        .or_else(|error| match error.kind() {
            std::io::ErrorKind::NotFound => Ok(()),
            _ => Err(error),
        })
        .expect("the last run's links are removed");
    std::fs::create_dir_all(linked.join("src")).expect("the folder of links is made");
    let folder = std::env::current_dir().expect("the test runs in a folder");
    for file in FILES {
        let original = folder.join(FIXTURES).join("owners").join(file);
        std::os::unix::fs::symlink(original, linked.join(file)).expect("the link is made");
    }
    let linked = folder.join(linked);
    let path = |name: &str| linked.join(name).to_str().expect("a UTF-8 path").to_string();
    let (base, parameters) = (path("base.rs"), path("parameters.rs"));
    let manifest_dir = linked.to_str().expect("a UTF-8 path");
    let base = Fixture { source: &base, crate_name: "owners_base", manifest_dir };
    base.compile(&out_dir, ["--cap-lints=allow"], &[]);
    let fixture = Fixture { source: &parameters, crate_name: "owners_parameters", manifest_dir };
    let test_builds = ["--cfg", "feature=\"test-utils\""].map(String::from);
    let arguments = extern_library("owners_base", &out_dir).into_iter().chain(test_builds);
    let diagnostics = fixture.compile(&out_dir, arguments, &[]);
    fixture.assert_findings("clippy::method_takes_capability", &diagnostics);
}
