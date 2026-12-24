use crate::*;

/// Notes, a log a trigger keeps of each note, and an index over the app's
/// function `fold`, as a builder over `installation` configures them.
fn notes(installation: &Coven) -> CovenBuilder {
    installation
        .builder()
        .synced_tables(vec![SyncedTable::new("notes", RowIdentity::SharedKey)])
        .migrations(vec![Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL);
             CREATE INDEX notes_folded ON notes(fold(title));
             CREATE TABLE note_log(id TEXT NOT NULL PRIMARY KEY);
             CREATE TRIGGER note_logged AFTER INSERT ON notes BEGIN
                 INSERT INTO note_log VALUES (new.id);
             END;",
        )])
        .function("fold", 1, Determinism::Deterministic { version: 1 }, |arguments| {
            Ok(arguments.get::<String>(0)?.to_lowercase())
        })
}

fn creation() -> TestStoreCreation {
    TestStoreCreation {
        name: "Recipes".into(),
        device_name: "Test device".into(),
        person: "Ana".into(),
        circles: Vec::new(),
    }
}

/// A copy of `template` in `installation`, whose first write adds a note.
async fn copy(
    template: &TestStoreTemplate,
    installation: &Coven,
) -> Result<CovenHandle, TestStoreError> {
    template.copy(installation, notes, &creation(), |_| "Private".into(), first_note).await
}

fn first_note(write: &MemberWrite<'_>, _: &[CircleId]) -> CovenResult<()> {
    write.execute("INSERT INTO notes VALUES ('first','Première')", [])?;
    Ok(())
}

/// The notes `handle` reads whose folded title is `folded`, through the
/// index over `fold`, and every logged note.
async fn read(handle: &CovenHandle, folded: &'static str) -> (Vec<String>, Vec<String>) {
    handle
        .read(move |sql| {
            let notes = sql.query("SELECT id FROM notes WHERE fold(title)=?1", [folded], |r| {
                r.get::<_, String>(0)
            })?;
            let logged = sql.query("SELECT id FROM note_log ORDER BY id", [], |r| r.get(0))?;
            Ok::<_, CovenError>((notes, logged))
        })
        .await
        .unwrap()
}

/// Each copy is a store of its own installation, with the template's
/// schema, trigger and first write, and the app's function on every
/// connection: a write to one copy never reaches another.
#[tokio::test]
async fn each_copy_is_a_store_of_its_own() {
    static TEMPLATE: TestStoreTemplate = TestStoreTemplate::new();
    let (ana, ben) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (ana, ben) = (Coven::in_memory(ana.path().into()), Coven::in_memory(ben.path().into()));
    let (on_ana, on_ben) =
        (copy(&TEMPLATE, &ana).await.unwrap(), copy(&TEMPLATE, &ben).await.unwrap());
    on_ana
        .write(|sql| {
            sql.execute("INSERT INTO notes VALUES ('ana','École')", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    assert_eq!(
        read(&on_ana, "école").await,
        (vec!["ana".into()], vec!["ana".into(), "first".into()])
    );
    assert_eq!(read(&on_ben, "école").await, (vec![], vec!["first".into()]));
    assert_eq!(read(&on_ben, "première").await.0, ["first"]);
    on_ana.close().await.unwrap();
    on_ben.close().await.unwrap();
}

/// A closed copy is in its installation with its keys and not open: the test
/// opens it through a builder of its own.
#[tokio::test]
async fn a_closed_copy_opens_when_the_test_opens_it() {
    static TEMPLATE: TestStoreTemplate = TestStoreTemplate::new();
    let folder = tempfile::tempdir().unwrap();
    let installation = Coven::in_memory(folder.path().into());
    let directory = TEMPLATE
        .copy_closed(&installation, &notes, &creation(), |_| "Private".into(), first_note)
        .await
        .unwrap();
    let handle = notes(&installation).open(directory.id(), |_| ()).await.unwrap();
    assert_eq!(read(&handle, "première").await.0, ["first"]);
    handle.close().await.unwrap();
}

/// Every copy is the same store, so an installation holds one copy at most.
#[tokio::test]
async fn an_installation_takes_one_copy() {
    static TEMPLATE: TestStoreTemplate = TestStoreTemplate::new();
    let folder = tempfile::tempdir().unwrap();
    let installation = Coven::in_memory(folder.path().into());
    let handle = copy(&TEMPLATE, &installation).await.unwrap();
    let refused = copy(&TEMPLATE, &installation).await.unwrap_err();
    assert!(
        matches!(refused, TestStoreError::SecondCopy(store) if store == handle.store_id()),
        "{refused}"
    );
    handle.close().await.unwrap();
}

/// A copy asked for with other arguments than the template was made from
/// is refused.
#[tokio::test]
async fn a_copy_gives_the_templates_arguments() {
    static TEMPLATE: TestStoreTemplate = TestStoreTemplate::new();
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let handle = copy(&TEMPLATE, &Coven::in_memory(first.path().into())).await.unwrap();
    let asked = TestStoreCreation { device_name: "Another device".into(), ..creation() };
    let refused = TEMPLATE
        .copy(
            &Coven::in_memory(second.path().into()),
            notes,
            &asked,
            |_| "Private".into(),
            |_, _| Ok(()),
        )
        .await
        .unwrap_err();
    assert!(matches!(refused, TestStoreError::OtherCreation { .. }), "{refused}");
    handle.close().await.unwrap();
}
