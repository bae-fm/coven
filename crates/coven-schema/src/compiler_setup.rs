//! What sqlive-compose's compiler must know of coven, for the build script of
//! an app that compiles its statements (api.md E4).

use sqlive_compose::compiler::{Function, Setup};

/// coven's part of the setup the compiler runs: the SQL that makes each object
/// app SQL may read (`readable_objects_sql`) and, after it, the app's
/// `host_tables`, each one `CREATE TABLE` with a primary key, as the app's
/// `CovenBuilder::host_tables` declares them, made as ordinary empty tables;
/// and the SQL functions coven registers on a store's connection
/// (`SQL_FUNCTIONS`). Every open of the app's stores has the host tables
/// beside coven's objects, so they are one text, whose fingerprint piece
/// lists both. A build script adds its schema's own SQL after coven's, with
/// every function and collation the app registers, which the schema
/// fingerprint a store's open checks lists. coven registers no collation.
/// The compiler takes no list of views to read whole: sqlive decides that
/// from each view's SQL, as it does in a store.
pub fn compiler_setup(host_tables: &[&str]) -> Setup {
    let functions = crate::SQL_FUNCTIONS
        .iter()
        .map(|function| Function {
            name: function.name.to_owned(),
            arguments: function.arguments,
            deterministic: function.deterministic,
        })
        .collect();
    let mut sql = crate::readable_objects_sql();
    for declaration in host_tables {
        sql.push_str(declaration);
        sql.push_str(";\n");
    }
    Setup { sql: vec![sql], functions, collations: Vec::new() }
}

#[cfg(test)]
#[path = "compiler_setup_tests.rs"]
mod tests;
