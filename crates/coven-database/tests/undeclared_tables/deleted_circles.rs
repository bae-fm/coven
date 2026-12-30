//! What a circle's deletion leaves of the tables, and what a migration that
//! syncs them again does with it.

use super::*;

/// The `a` of each row of `rows` that coven lists as lost to a circle's
/// deletion.
async fn lost_to_the_deletion(db: &StoreDatabase) -> Vec<sqlive::rusqlite::types::Value> {
    db.lost_values()
        .await
        .unwrap()
        .into_iter()
        .filter(|lost| lost.table == "rows")
        .filter(|lost| {
            matches!(&lost.replaced_by, Replacement::Rules(rules)
                if rules.iter().any(|rule| matches!(rule, RemovalRule::DeletedCircle { .. })))
        })
        .filter_map(|lost| match lost.lost {
            Lost::Row(cells) => cells.into_iter().find(|cell| cell.column == "a"),
            Lost::Cell(_) => None,
        })
        .map(|cell| cell.value)
        .collect()
}

/// A breaking migration that starts syncing the tables again leaves no record
/// of a row of the deleted circle present, takes out the circle's rows that the
/// app left in them, and keeps each as a lost value, with what the app had in
/// it.
async fn the_tables_sync_again_after_the_deletion(app: AfterDeletion) {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    delete_circle(&db, circle_id()).await.unwrap();
    // The rows of the circle that `rows` has when it syncs again.
    let left: &[i64] = match app {
        AfterDeletion::KeepsTheRows => &[1, 1],
        AfterDeletion::ChangesTheRows => {
            write(&db, format!("UPDATE rows SET a=5 WHERE audience='{}'", circle())).await;
            &[5, 5]
        }
        AfterDeletion::DeletesTheRows => {
            write(&db, format!("DELETE FROM rows WHERE audience='{}'", circle())).await;
            &[]
        }
        AfterDeletion::InsertsARow => {
            write(&db, row(4, circle(), "four", None)).await;
            &[1, 1, 1]
        }
    };
    db.close().await.unwrap();
    let db = open_syncing_again(&store).await;
    assert_eq!(app_rows(&db), store_only());
    let present = db.inspect_writer(|db, _| {
        db.query(
            "SELECT DISTINCT r.table_name||' '||r.audience FROM _coven_rows r WHERE r.table_name IN ('rows','pins') AND r.audience<>'store' AND NOT EXISTS(SELECT 1 FROM _coven_rows newer WHERE newer.table_name=r.table_name AND newer.key=r.key AND newer.audience=r.audience AND newer.generation>r.generation) AND instr('13579BDF',substr(hex(r.generation),16,1))>0",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    });
    assert_eq!(present, Vec::<String>::new());
    let left: Vec<_> = left.iter().map(|a| sqlive::rusqlite::types::Value::Integer(*a)).collect();
    assert_eq!(lost_to_the_deletion(&db).await, left);
    db.close().await.unwrap();
}

#[derive(Clone, Copy)]
enum AfterDeletion {
    KeepsTheRows,
    ChangesTheRows,
    DeletesTheRows,
    InsertsARow,
}

coven_foundation::test_cases! {
    tokio::test;
    the_tables_sync_again_after_the_deletion;
    with_the_rows_still_there(AfterDeletion::KeepsTheRows);
    with_the_rows_the_app_changed(AfterDeletion::ChangesTheRows);
    with_the_rows_the_app_deleted(AfterDeletion::DeletesTheRows);
    with_a_row_the_app_inserted(AfterDeletion::InsertsARow);
}

/// Open with a breaking migration that runs `statements` and syncs the tables
/// again, after their circle's deletion.
async fn sync_again_with(statements: &'static str) -> Result<Vec<String>, String> {
    let store = TestStore::new();
    let db = synced(&store).await;
    fill(&db).await;
    db.close().await.unwrap();
    let db = open_stopped(&store).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    let mut later = stopping();
    later.push(Migration::breaking(4, "sync again", statements, OldWrites::Drop, stopped()));
    let db = store.builder(all(), later).open().await.map_err(|error| format!("{error:?}"))?;
    let rows = app_rows(&db);
    db.close().await.unwrap();
    Ok(rows)
}

/// A statement may change a row that the circle's deletion left in the table,
/// which coven takes out afterwards.
#[tokio::test]
async fn a_migration_may_change_a_row_that_coven_takes_out() {
    assert_eq!(sync_again_with("UPDATE rows SET a=2").await, Ok(store_only()));
}

/// The same where the statements copy the table into a new one and rename that
/// back.
#[tokio::test]
async fn a_migration_may_copy_a_table_with_a_row_that_coven_takes_out() {
    let rows = sync_again_with(
        "CREATE TABLE copy(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,a INTEGER CHECK(a>=0),b TEXT,parent TEXT REFERENCES copy(id) ON DELETE CASCADE,UNIQUE(audience,b));
         INSERT INTO copy SELECT id,audience,a,b,parent FROM rows ORDER BY parent IS NOT NULL;
         DROP TABLE rows; ALTER TABLE copy RENAME TO rows; CREATE INDEX rows_parent ON rows(parent)",
    )
    .await;
    assert_eq!(rows, Ok(store_only()));
}

/// A row that the migration's own statements write into the deleted circle
/// fails the open.
async fn a_migration_that_writes_into_a_deleted_circle_fails(statements: &'static str) {
    let error = sync_again_with(statements).await.unwrap_err();
    assert!(error.contains("DeletedCircle"), "{error}");
}

coven_foundation::test_cases! {
    tokio::test;
    a_migration_that_writes_into_a_deleted_circle_fails;
    by_inserting_a_row("INSERT INTO rows(id,audience,a,b) VALUES('00000000-0000-4000-8000-000000000050','00000000-0000-0000-0000-000000000001',1,'new')");
    by_moving_a_row("UPDATE rows SET audience='00000000-0000-0000-0000-000000000001' WHERE b='one'");
}

/// The tables are still device-local when the circle is deleted: the migration
/// that starts syncing them takes the circle's rows out of them all the same,
/// also when the same run stops syncing them and starts again.
async fn the_tables_start_to_sync_after_a_deletion_while_local(run: Run) {
    let store = TestStore::new();
    let db = synced_with(&store, stopped()).await;
    fill(&db).await;
    delete_circle(&db, circle_id()).await.unwrap();
    db.close().await.unwrap();
    let mut later = migrations();
    later.push(Migration::breaking(3, "start syncing", "", OldWrites::Drop, stopped()));
    if let Run::StartsStopsAndStarts = run {
        later.push(Migration::breaking(4, "stop syncing", "", OldWrites::Drop, all()));
        later.push(Migration::breaking(5, "sync again", "", OldWrites::Drop, stopped()));
    }
    let db = store.builder(all(), later).open().await.unwrap();
    assert_eq!(app_rows(&db), store_only());
    assert_eq!(lost_to_the_deletion(&db).await.len(), 2);
    db.close().await.unwrap();
}

/// What the run that syncs the tables does.
#[derive(Clone, Copy)]
enum Run {
    Starts,
    StartsStopsAndStarts,
}

coven_foundation::test_cases! {
    tokio::test;
    the_tables_start_to_sync_after_a_deletion_while_local;
    in_a_run_that_starts_them(Run::Starts);
    in_a_run_that_starts_stops_and_starts_them(Run::StartsStopsAndStarts);
}
