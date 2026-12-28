use super::*;
use coven::growth::{failures, DeclaredRead, DeclaredWrite, Series, StoreRun};
use coven::{
    run_reads, run_writes, CompiledSchema, Coven, DbError, RowIdentity, StoreCreationError,
    SyncedTable,
};

/// A new store that `migration` makes, in a folder of its own, opened with
/// the fingerprint of the schema the build compiled against.
async fn store_of(
    root: &std::path::Path,
    migration: Migration,
) -> Result<CovenHandle, StoreCreationError> {
    Coven::in_memory(root.into())
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::IndependentUuid)])
        .migrations(vec![migration])
        .compiled_schema(&CompiledSchema::new(&[SCHEMA_FINGERPRINT]).unwrap())
        .create_store("Household", "Ana's phone", "Ana", |_| "Private".into(), &[], |_, _| Ok(()))
        .await
}

/// A new store with the app's schema, in a folder of its own.
async fn store(root: &std::path::Path) -> CovenHandle {
    store_of(root, migration()).await.unwrap()
}

/// The build's fingerprint lists the view of the app's fragment, so a store
/// whose migration runs the schema without the views fails to open.
#[tokio::test]
async fn a_store_without_the_fragments_view_is_refused_at_open() {
    let root = tempfile::tempdir().unwrap();
    let schema_alone = Migration::addition(1, "initial", SCHEMA);
    match store_of(root.path(), schema_alone).await {
        Err(StoreCreationError::Store(CovenError::Database(DbError::CompiledSchemaDiffers(
            differs,
        )))) => {
            assert_eq!(differs.differ, ["view example_notes__note only in the build"]);
        }
        Err(other) => panic!("expected the compiled schema to differ, got {other:?}"),
        Ok(_) => panic!("the store opens"),
    }
}

/// The titles of the notes a delivery lists, in its order.
fn titles(notes: &[ListedNote]) -> Vec<&str> {
    notes.iter().map(|note| note.title.as_str()).collect()
}

/// Compiled writes and reads run on coven's handle: a write counts the rows
/// it changes, a RETURNING write gives its rows, a live query of a compiled
/// read follows both, and a read of a view of coven's runs on the writer.
#[tokio::test]
async fn compiled_statements_run_on_a_store() {
    let root = tempfile::tempdir().unwrap();
    let handle = store(root.path()).await;
    let mut list = notes(&handle, NoteOrder::Title);
    assert!(titles(&list.next_inline().await.unwrap().unwrap()).is_empty());

    let id = UuidText(uuid::Uuid::now_v7());
    assert_eq!(add_note(&handle, id, "Groceries".into()).await.unwrap(), 1);
    let shown = list.next_inline().await.unwrap().unwrap();
    assert_eq!(titles(&shown), ["Groceries"]);
    assert_eq!(shown[0].id, id.0.to_string());

    assert_eq!(retitle(&handle, id, "Shopping".into()).await.unwrap(), ["Shopping"]);
    assert_eq!(titles(&list.next_inline().await.unwrap().unwrap()), ["Shopping"]);

    assert!(!sync_state(&handle).await.unwrap().is_empty());
    handle.close().await.unwrap();
}

/// The list's one read gives the notes in the order its choice names: by
/// title, or in the order they were added.
#[tokio::test]
async fn the_lists_choice_picks_the_column_it_sorts_by() {
    let root = tempfile::tempdir().unwrap();
    let handle = store(root.path()).await;
    for title in ["Shopping", "Errands"] {
        add_note(&handle, UuidText(uuid::Uuid::now_v7()), title.into()).await.unwrap();
    }
    let mut by_title = notes(&handle, NoteOrder::Title);
    assert_eq!(titles(&by_title.next_inline().await.unwrap().unwrap()), ["Errands", "Shopping"]);
    let mut added = notes(&handle, NoteOrder::Added);
    assert_eq!(titles(&added.next_inline().await.unwrap().unwrap()), ["Shopping", "Errands"]);
    handle.close().await.unwrap();
}

/// The most steps a read or a write of the app takes.
const MOST_STEPS: usize = 100_000;

/// Each read the build compiled runs on stores of 10, 100 and 1,000 notes, and
/// its steps grow no faster than the rows it returns.
#[tokio::test]
async fn no_reads_work_grows_faster_than_the_notes() {
    let reads: Vec<DeclaredRead> =
        serde_json::from_str(include_str!(concat!(env!("OUT_DIR"), "/reads.json"))).unwrap();
    assert!(reads.iter().any(|read| read.path == "example_notes::NoteList"), "{reads:#?}");
    let root = tempfile::tempdir().unwrap();
    let handle = store(root.path()).await;
    let mut stores = Vec::new();
    let mut added = 0;
    for size in [10, 100, 1_000] {
        add_notes(&handle, added..size).await;
        added = size;
        // No read of the app binds a value.
        let ran = run_reads(&handle, &reads, 10 * MOST_STEPS, |_, _| None).await.unwrap();
        stores.push(StoreRun { size, ran });
    }
    let series = Series { of: "notes".into(), reaches: 100_000, stores };
    let found: Vec<String> =
        failures(reads.iter().flat_map(DeclaredRead::statement_names), &[series], MOST_STEPS, &[])
            .iter()
            .map(ToString::to_string)
            .collect();
    assert!(found.is_empty(), "{found:#?}");
    handle.close().await.unwrap();
}

/// The app's saves of one note run each write the build compiled on stores of
/// 10, 100 and 1,000 notes, and no write takes more steps to change it among
/// more notes.
#[tokio::test]
async fn no_writes_work_grows_with_the_notes() {
    let writes: Vec<DeclaredWrite> =
        serde_json::from_str(include_str!(concat!(env!("OUT_DIR"), "/writes.json"))).unwrap();
    let paths: Vec<_> = writes.iter().map(|write| write.path.as_str()).collect();
    assert_eq!(paths, ["example_notes::AddNote", "example_notes::Retitle"]);
    let root = tempfile::tempdir().unwrap();
    let handle = store(root.path()).await;
    let mut stores = Vec::new();
    let mut added = 0;
    for size in [10, 100, 1_000] {
        add_notes(&handle, added..size).await;
        let saves = async {
            let id = UuidText(uuid::Uuid::now_v7());
            add_note(&handle, id, "Groceries".into()).await.unwrap();
            retitle(&handle, id, "Shopping".into()).await.unwrap();
        };
        let ran = run_writes(&handle, &writes, saves).await.unwrap();
        // The note that the saves added is in the next store too.
        added = size + 1;
        stores.push(StoreRun { size, ran });
    }
    let series = Series { of: "notes".into(), reaches: 100_000, stores };
    let found: Vec<String> =
        failures(writes.iter().map(DeclaredWrite::name), &[series], MOST_STEPS, &[])
            .iter()
            .map(ToString::to_string)
            .collect();
    assert!(found.is_empty(), "{found:#?}");
    handle.close().await.unwrap();
}

/// Add a note for each of `numbers` in one write.
async fn add_notes(handle: &CovenHandle, numbers: std::ops::Range<usize>) {
    handle
        .write(move |sql| {
            for number in numbers {
                let id = UuidText(uuid::Uuid::now_v7());
                sql.run(&AddNoteParams { id, title: format!("Note {number}") })?;
            }
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
}

/// The macro the build writes of the crate's records passes the list's record
/// with its fields' names and types, which a crate that mirrors the record
/// reads: a name or type that differs fails to compile.
macro_rules! mirror {
    ($record:path { $($field:ident: $ty:ty),* }) => {
        fn _mirrored(record: $record) {
            let $record { $($field),* } = record;
            $(let _: $ty = $field;)*
        }
    };
}

example_notes_records!(mirror);
