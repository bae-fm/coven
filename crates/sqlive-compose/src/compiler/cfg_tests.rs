use crate::compiler::crate_compile::tests::{compile_lib, messages, setup};
use crate::compiler::{compile_crate, CompileError, Input, Output, Views};
use std::collections::BTreeMap;

/// Compile the crate whose `src/lib.rs` is `lib` against a schema whose
/// builds set `desktop` as `desktop` says and decide no other `cfg` name.
fn compile_for_desktop(desktop: bool, lib: &str) -> Result<Output, Vec<CompileError>> {
    let reader = |path: &str| match path {
        "src/lib.rs" => Ok(lib.to_owned()),
        _ => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
    };
    compile_crate(Input {
        crate_name: "tracker".into(),
        macros_crate: "sqlive_compose".into(),
        source_reader: &reader,
        manifests: Vec::new(),
        setup: setup(),
        views: Views::InSchema,
        cfgs: BTreeMap::from([("desktop".to_owned(), desktop)]),
        test_features: Vec::new(),
    })
}

/// The names of the calls that a compile compiled, in their order.
fn compiled_names(output: &Output) -> Vec<String> {
    output.calls.iter().map(|call| call.path.rsplit("::").next().unwrap().to_owned()).collect()
}

/// A call under `#[cfg(desktop)]` or `#[cfg(not(desktop))]` is checked only
/// by the compile of a build that has it, so each may read a table the other
/// schema lacks. A call with no `cfg` is checked by both.
#[test]
fn a_call_is_compiled_only_for_the_builds_its_cfg_keeps_it_in() {
    let lib = r##"
#[cfg(desktop)]
sqlive_compose::read!(DesktopOnly, r#"SELECT w.id FROM watched AS w"#);
#[cfg(not(desktop))]
sqlive_compose::read!(PhoneOnly, r#"SELECT p.id FROM pocket AS p"#);
sqlive_compose::read!(Everywhere, r#"SELECT p.id FROM people AS p"#);
"##;
    assert_eq!(
        messages(compile_for_desktop(true, lib)),
        messages(compile_lib(
            "sqlive_compose::read!(DesktopOnly, \"SELECT w.id FROM watched AS w\");"
        ))
        .iter()
        .map(|message| message.replace("src/lib.rs:1:1", "src/lib.rs:3:1"))
        .collect::<Vec<_>>(),
    );
    let lib = lib.replace("watched AS w", "people AS w").replace("pocket AS p", "people AS p");
    assert_eq!(
        compiled_names(&compile_for_desktop(true, &lib).unwrap()),
        ["DesktopOnly", "Everywhere"]
    );
    assert_eq!(
        compiled_names(&compile_for_desktop(false, &lib).unwrap()),
        ["PhoneOnly", "Everywhere"]
    );
}

/// The `cfg` of each module around a call decides it as the call's own does,
/// whether the module is in its parent's file or states the `cfg` itself.
#[test]
fn the_cfg_of_a_module_around_a_call_decides_it_too() {
    let files = [
        (
            "src/lib.rs",
            "#[cfg(desktop)]\nmod watched;\n#[cfg(desktop)]\nmod inline { \
             sqlive_compose::read!(Inline, \"SELECT w.id FROM watched AS w\"); }\nmod stated;\n",
        ),
        ("src/watched.rs", "mod deep;\n"),
        ("src/watched/deep.rs", "sqlive_compose::read!(Deep, \"SELECT w.id FROM watched AS w\");"),
        (
            "src/stated.rs",
            "#![cfg(desktop)]\nsqlive_compose::read!(Stated, \"SELECT w.id FROM watched AS w\");",
        ),
    ];
    let files: BTreeMap<&str, &str> = files.into_iter().collect();
    let reader = |path: &str| {
        files
            .get(path)
            .map(|text| (*text).to_owned())
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))
    };
    let output = compile_crate(Input {
        crate_name: "tracker".into(),
        macros_crate: "sqlive_compose".into(),
        source_reader: &reader,
        manifests: Vec::new(),
        setup: setup(),
        views: Views::InSchema,
        cfgs: BTreeMap::from([("desktop".to_owned(), false)]),
        test_features: Vec::new(),
    })
    .unwrap();
    assert_eq!(compiled_names(&output), Vec::<String>::new());
    assert_eq!(output.read.len(), 4, "every module's file is read: {:?}", output.read);
}

/// A call is left out only where the names the schema's builds decide leave it
/// out whatever every other predicate is: `test`, a feature and the rest are
/// not the schema's to decide.
#[test]
fn a_predicate_the_schema_does_not_decide_leaves_no_call_out() {
    let lib = r##"
#[cfg(any(test, feature = "test-utils"))]
sqlive_compose::read!(Tests, r#"SELECT p.id FROM people AS p"#);
#[cfg(any(test, feature = "test-utils", desktop))]
sqlive_compose::read!(TestsAndDesktop, r#"SELECT p.id FROM people AS p"#);
#[cfg(all(desktop, any(test, feature = "test-utils")))]
sqlive_compose::read!(DesktopTests, r#"SELECT p.id FROM people AS p"#);
#[cfg(not(any(desktop, target_os = "ios")))]
sqlive_compose::read!(NeitherDesktopNorIos, r#"SELECT p.id FROM people AS p"#);
#[cfg(all(not(desktop), not(test)))]
sqlive_compose::read!(PhoneRelease, r#"SELECT p.id FROM people AS p"#);
"##;
    assert_eq!(
        compiled_names(&compile_for_desktop(false, lib).unwrap()),
        ["Tests", "TestsAndDesktop", "NeitherDesktopNorIos", "PhoneRelease"]
    );
    assert_eq!(
        compiled_names(&compile_for_desktop(true, lib).unwrap()),
        ["Tests", "TestsAndDesktop", "DesktopTests"]
    );
}
