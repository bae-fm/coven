use sqlive_compose::compiler::{compile_crate, CompileError, Input};

use super::compiler_setup;

/// Compile the crate whose `src/lib.rs` is `lib`, against coven's setup.
fn compile(lib: &str) -> Result<(), Vec<String>> {
    let reader = |path: &str| match path {
        "src/lib.rs" => Ok(lib.to_owned()),
        _ => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
    };
    let compiled = compile_crate(Input {
        crate_name: "photos".to_owned(),
        macros_crate: "sqlive_compose".to_owned(),
        source_reader: &reader,
        manifests: Vec::new(),
        setup: compiler_setup(),
    });
    compiled.map(drop).map_err(|errors| errors.iter().map(CompileError::to_string).collect())
}

/// With coven's setup alone, a read of each object app SQL may read
/// compiles, with the functions coven's views call: every handle runs it.
#[test]
fn a_read_of_each_of_covens_objects_compiles() {
    for name in crate::READABLE {
        let lib = format!(
            "sqlive_compose::read!(Rows {{ total: i64 }}, \"SELECT count(*) AS total FROM {name}\");"
        );
        compile(&lib).unwrap_or_else(|errors| panic!("{name}: {errors:?}"));
    }
}
