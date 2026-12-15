use crate::test_support::{local_write, AppStore};
use coven_database_base::{DbError, RowIdentity, SyncedTable};

/// A reference already of the type its parent's key column keeps names the
/// parent as it is, so it isn't staged for SQLite to convert.
#[test]
fn a_reference_of_its_parents_type_is_not_staged() {
    let store = AppStore::open(
        vec![
            SyncedTable::new("parents", RowIdentity::SharedKey),
            SyncedTable::new("children", RowIdentity::SharedKey),
        ],
        "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY);
         CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,
             parent TEXT NOT NULL REFERENCES parents(id) ON DELETE CASCADE)",
    );
    local_write(&store, |files| {
        files.execute("INSERT INTO parents VALUES('p')", [])?;
        for i in 0..20 {
            files.execute("INSERT INTO children VALUES(?1,'p')", [format!("c{i}")])?;
        }
        Ok::<_, DbError>(())
    })
    .unwrap();
    let staged = store
        .on_writer(|writer, _| writer.profiled_statements())
        .iter()
        .filter(|s| s.sql.contains("_coven_affinity_"))
        .count();
    assert_eq!(staged, 0);
}
