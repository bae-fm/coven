//! Compiles the app's `coven::fragment!`, `coven::read!` and `coven::write!`
//! calls against its schema and coven's objects that app SQL may read, and
//! writes the views of its fragments that read no input, which its migration
//! runs after its schema, and the fingerprint of that schema with those
//! views, which the app opens its store with (coven's spec, §4.2).

use sqlive_compose::compiler::{compile_crate, unread_sql_columns, Input, Views};
use std::path::PathBuf;
use std::{collections::BTreeMap, env, error::Error, fs};

fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let out = PathBuf::from(env::var("OUT_DIR")?);
    println!("cargo::rerun-if-changed=schema.sql");

    // coven's part, then the SQL of the app's migrations in the order the app
    // declares them.
    let mut setup = coven_schema::compiler_setup(&[]);
    setup.sql.push(include_str!("schema.sql").to_owned());

    let compiled = compile_crate(Input {
        crate_name: env::var("CARGO_PKG_NAME")?,
        macros_crate: "coven".to_owned(),
        source_reader: &|path| fs::read_to_string(root.join(path)),
        manifests: Vec::new(),
        setup,
        // The app runs this crate's view part in its schema.
        views: Views::InSchema,
        // The app has one schema, so no `cfg` leaves a call out of it.
        cfgs: BTreeMap::new(),
        // No feature of the app is for its tests alone.
        test_features: Vec::new(),
    });
    let output = match compiled {
        Ok(output) => output,
        Err(errors) => {
            for error in &errors {
                println!("cargo::error={error}");
            }
            return Ok(());
        }
    };

    let generated = out.join("sqlive_compose");
    fs::create_dir_all(&generated)?;
    for (name, text) in &output.files {
        fs::write(generated.join(name), text)?;
    }
    for path in &output.read {
        println!("cargo::rerun-if-changed={}", root.join(path).display());
    }
    for warning in &output.warnings {
        println!("cargo::warning={warning}");
    }
    // The app is a workspace of one crate, so its build is the step after
    // every crate's build that checks each column a fragment declares for SQL
    // alone against the statements of the whole workspace.
    for unread in unread_sql_columns(std::slice::from_ref(&output.manifest))? {
        println!("cargo::error={unread}");
    }
    // The app's test of what its reads cost runs each of them, and the one of
    // what its writes cost runs saves that run each of them.
    fs::write(out.join("reads.json"), serde_json::to_string(&output.reads)?)?;
    fs::write(out.join("writes.json"), serde_json::to_string(&output.writes)?)?;
    // The app's store holds the whole schema the setup made, and the views.
    fs::write(out.join("views.sql"), &output.view_part.sql)?;
    let mut fingerprint = output.fingerprint;
    fingerprint.merge(&output.view_part.piece)?;
    fs::write(out.join("schema_fingerprint.json"), fingerprint.encode())?;
    Ok(())
}
