//! An open checks the store's whole schema against the fingerprint of the
//! schema the app's build compiled its statements against (§4.2).

use crate::test_support::sync_functions;
use crate::test_support::{fingerprint, TestStore};
use crate::write::tests::NOTES;
use crate::DatabaseBuilder;
use coven_database_base::DbError;
use coven_database_transactions::Migration;

/// `store`'s builder with `notes()`, a migration for each text of `sql` and
/// sync's computations, whose functions coven's setup lists.
fn builder(store: &TestStore, sql: &[&'static str]) -> DatabaseBuilder {
    let migrations = sql.iter().zip(1..).map(|(sql, version)| {
        Migration::addition(version, ["one", "two", "three", "four"][version as usize - 1], sql)
    });
    store
        .builder(crate::write::tests::notes(), migrations.collect())
        .sync_functions(sync_functions())
}

/// Once the open checked the schema, the database refuses coven's own
/// statements that would change it, and still gathers the planner's
/// statistics.
#[tokio::test]
async fn the_main_schema_stays_as_the_open_checked_it() {
    let store = TestStore::new();
    let db =
        builder(&store, &[NOTES]).compiled_schema(&[fingerprint(&[NOTES])]).open().await.unwrap();
    let created = db.inspect_writer(|sql, _| sql.batch("CREATE TABLE late(id TEXT)"));
    match created.map_err(DbError::from) {
        Err(DbError::StatementForbidden { operation }) => {
            assert_eq!(operation, "changing the main schema once the open checked it")
        }
        other => panic!("expected the change refused, got {other:?}"),
    }
    let mut statistics = db.report_statistics_runs();
    db.write(|context| {
        for n in 0..1_000 {
            context.execute("INSERT INTO local_rows VALUES(?1)", [format!("row {n}")])?;
        }
        Ok(())
    })
    .await
    .unwrap();
    tokio::time::timeout(coven_foundation::clock::HANG_GUARD, statistics.recv())
        .await
        .expect("the statistics are gathered")
        .expect("the store stays open");
    db.close().await.unwrap();
}
