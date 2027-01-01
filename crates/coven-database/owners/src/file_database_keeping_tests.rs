use super::*;
use crate::test_support::files::open;
use crate::test_support::TestStore;
use coven_database_base::{Place, Provenance};
use coven_foundation::files::FileLease;
use coven_foundation::id_source::{IdSource, UuidIds};

/// The files over an original went after the setup gave its bytes a location,
/// and another file is over the same bytes before the setup's write. That file
/// gets a location whose object the setup makes, and not the first one.
#[tokio::test]
async fn bytes_whose_files_went_get_a_new_location() {
    let store = TestStore::new();
    let db = open(&store, Provenance::UserProvided).await;
    db.kept_storage().unwrap().create().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("song");
    std::fs::write(&path, b"song").unwrap();
    let prepared =
        coven_database_base::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
            .await
            .unwrap();
    db.staged_write::<_, _, _, _, DbError>(
        move |batch| Ok(batch.put_user_file("files", prepared, Place::DeviceOnly)),
        |sql, file| {
            sql.execute("INSERT INTO files(id,file) VALUES('7',?1)", [file])?;
            Ok(())
        },
    )
    .await
    .unwrap();
    let writing = BytesWriting::of(&db).await;
    db.call(move |inner| {
        let mut objects = Objects {
            locations: BTreeMap::new(),
            names: Vec::new(),
            reserved: inner.staging.clone(),
            _writing: writing,
        };
        let mut files = inner.locate(&mut objects)?;
        let bytes = files[0].0.clone();
        let first = objects.locations[&bytes].clone();
        files[0].1 = vec![FileId(UuidIds.new_id())];
        inner.make(&mut objects, &files)?;
        assert!(!objects.locations.contains_key(&bytes), "no object is at the first location");

        let files = inner.locate(&mut objects)?;
        inner.make(&mut objects, &files)?;
        let second = &objects.locations[&bytes];
        assert_ne!(*second, first);
        let object = second.path(inner.access.directory.id());
        assert!(inner.access.storage.path().join(object.as_str()).exists());
        Ok::<_, DbError>(())
    })
    .await
    .unwrap();
    db.close().await.unwrap();
}
