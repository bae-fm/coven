use crate::local::file_write::{StagedBytes, StagedFile};
use crate::test_support::{local_write, AppStore};
use coven_database_base::file_hashes::FileHasher;
use coven_database_base::user_file::UserFile;
use coven_database_base::{
    DbError, FileColumn, Namespace, Place, Provenance, RowIdentity, SyncedTable,
};
use coven_database_domains::files::file_queue::StagedSource;
use coven_foundation::id_source::FileId;

#[test]
fn a_bound_reference_to_a_users_file_fails_the_write() {
    let mut store = AppStore::open(
        vec![SyncedTable::new("originals", RowIdentity::SharedKey)
            .file_column(FileColumn::new("file").bound())],
        "CREATE TABLE originals(id TEXT NOT NULL PRIMARY KEY,file TEXT)",
    );
    store.schema.namespaces = vec![Namespace::new("originals", Provenance::UserProvided, 1 << 30)];
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("original");
    std::fs::write(&path, b"the person's bytes").unwrap();
    let modified_at = std::fs::metadata(&path).unwrap().modified().unwrap();
    for place in [Place::DeviceOnly, Place::Cloud] {
        let mut hasher = FileHasher::new();
        hasher.update(b"the person's bytes");
        let original = UserFile { path: path.clone(), size: 18, modified_at };
        let file = FileId(uuid::Uuid::from_u128(7));
        let staged = local_write(&store, |files| {
            files.files.staged.borrow_mut().push(StagedFile {
                id: file,
                namespace: "originals".into(),
                size: 18,
                hashes: hasher.finish(),
                bytes: StagedBytes::Here { source: StagedSource::Original(original), place },
            });
            files.execute("INSERT INTO originals(id,file) VALUES('1',?1)", [file])?;
            Ok::<_, DbError>(())
        });
        assert!(matches!(
            staged,
            Err(DbError::NamespaceKind { namespace, kind: Provenance::UserProvided })
                if namespace == "originals"
        ));
    }
    let written = store.on_writer(|writer, _| {
        writer.query_row("SELECT count(*) FROM _coven_writes", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    assert_eq!(written, 0);
}
