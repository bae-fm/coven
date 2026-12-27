use sqlive_compose::compiler::{compile_crate, CompileError, Input, Views};

use super::compiler_setup;

/// Compile the crate whose `src/lib.rs` is `lib`, against coven's setup.
fn compile(lib: &str) -> Result<(), Vec<String>> {
    compile_with(&[], lib)
}

/// Compile the crate whose `src/lib.rs` is `lib`, against coven's setup with
/// the app's `host_tables`.
fn compile_with(host_tables: &[&str], lib: &str) -> Result<(), Vec<String>> {
    let reader = |path: &str| match path {
        "src/lib.rs" => Ok(lib.to_owned()),
        _ => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
    };
    let compiled = compile_crate(Input {
        crate_name: "photos".to_owned(),
        macros_crate: "sqlive_compose".to_owned(),
        source_reader: &reader,
        manifests: Vec::new(),
        setup: compiler_setup(host_tables),
        views: Views::InSchema,
        cfgs: std::collections::BTreeMap::new(),
        test_features: Vec::new(),
    });
    compiled.map(drop).map_err(|errors| errors.iter().map(CompileError::to_string).collect())
}

/// With coven's setup alone, a read of each object app SQL may read
/// compiles, with the functions coven's views call: every handle runs it.
#[test]
fn a_read_of_each_of_covens_objects_compiles() {
    let mut lib = String::new();
    for (number, name) in crate::READABLE.iter().enumerate() {
        lib.push_str(&format!(
            "sqlive_compose::read!(Rows{number} {{ total: i64 }}, \"SELECT count(*) AS total FROM {name}\");\n"
        ));
    }
    compile(&lib).unwrap_or_else(|errors| panic!("{errors:?} in\n{lib}"));
}

/// The app's host table, as `CovenBuilder::host_tables` declares it.
const PLAYING: &str = "CREATE TABLE now_playing (
    player TEXT NOT NULL PRIMARY KEY,
    track TEXT NOT NULL
) STRICT, WITHOUT ROWID";

/// A read of an app's host table, and a join of it with one of coven's
/// views, compiles against the columns its declaration gives it, and a read
/// of a column it lacks fails the build.
#[test]
fn the_compiler_checks_a_read_of_an_apps_host_table() {
    let read = "sqlive_compose::read!(Playing { track: String, paused: i64 }, \"
        SELECT p.track, u.paused FROM now_playing AS p, coven_upload_pause AS u
        WHERE p.player = 'main'\");";
    compile_with(&[PLAYING], read).unwrap();
    let missing =
        "sqlive_compose::read!(Volume { volume: i64 }, \"SELECT volume FROM now_playing\");";
    let errors = compile_with(&[PLAYING], missing).unwrap_err();
    assert!(errors.iter().any(|error| error.contains("volume")), "{errors:?}");
    let undeclared = compile(read).unwrap_err();
    assert!(undeclared.iter().any(|error| error.contains("now_playing")), "{undeclared:?}");
}
