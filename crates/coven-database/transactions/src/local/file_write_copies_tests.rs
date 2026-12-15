use crate::test_support::{local_write, AppStore};
use coven_database_base::{DbError, FileColumn, RowIdentity, SyncedTable};
use coven_foundation::id_source::{FileId, IdSource, SequentialIds};

/// A file this device has no record of gives no new file: the write fails
/// with `FileAbsent`, naming it.
#[test]
fn a_new_file_over_a_file_this_device_has_no_record_of_fails() {
    let store = AppStore::open(
        vec![SyncedTable::new("photos", RowIdentity::IndependentUuid)
            .audience_column("audience")
            .file_column(FileColumn::new("file"))],
        "CREATE TABLE photos(id TEXT NOT NULL PRIMARY KEY,file TEXT,audience TEXT NOT NULL);
         CREATE INDEX photos_file ON photos(file)",
    );
    let unknown = FileId(SequentialIds::new().new_id());
    let error = local_write(&store, |files| {
        let file = files.existing_file(unknown);
        files.execute(
            "INSERT INTO photos(id,file,audience) VALUES('00000000-0000-4000-8000-000000000002',?1,'store')",
            [file],
        )?;
        Ok::<_, DbError>(())
    })
    .unwrap_err();
    assert!(matches!(error, DbError::FileAbsent { file } if file == unknown));
}
