//! A device goes on syncing once its member leaves a circle, whatever that
//! circle's file records say (§17.2).
#![cfg(feature = "test-utils")]
use coven_crypto::MemberIdentity;
use coven_database::test_support::files::has_record;
use coven_database::{
    DatabaseBuilder, DbError, FileColumn, Migration, Namespace, Place, Provenance, RowIdentity,
    SyncedTable,
};
use coven_format::admin::StoreChange;
use coven_foundation::id_source::{CircleId, FileId, IdSource, MemberId};
use coven_sync::test_support::group::{Device, Group};

/// A device whose `photos` rows name their circle and a file each, and whose
/// `notes` rows are the store's.
async fn device(group: &Group, seed: u8) -> Device {
    let (temp, directory) = group.directory();
    let identity = MemberIdentity::new(
        MemberId(group.ids.new_id()),
        coven_format::test_utils::keys_from_seed(seed),
    );
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .pending_records::<coven_sync_base::PendingRecord>()
        .synced_tables(vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("photos", RowIdentity::IndependentUuid)
                .audience_column("audience")
                .file_column(FileColumn::new("file")),
        ])
        .namespaces(vec![Namespace::new("files", Provenance::AppProvided, 1 << 20)])
        .migrations(vec![Migration::addition(
            1,
            "photos",
            "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE photos(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,file TEXT);
             CREATE INDEX photos_file ON photos(file)",
        )])
        .open()
        .await
        .unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

const FIRST: &str = "00000000-0000-4000-8000-000000000001";
const SECOND: &str = "00000000-0000-4000-8000-000000000002";

/// Ana stages a photo that two rows of `circle` name.
async fn photo_of_two_rows(ana: &Device, circle: CircleId) -> FileId {
    ana.database()
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file("files", b"photo".to_vec(), Place::Cloud)),
            move |sql, file| {
                for id in [FIRST, SECOND] {
                    sql.execute(
                        "INSERT INTO photos(id,audience,file) VALUES(?1,?2,?3)",
                        coven_database::params![id, circle, file],
                    )?;
                }
                Ok(file)
            },
        )
        .await
        .unwrap()
}

async fn delete(device: &Device, id: &'static str) {
    device
        .database()
        .write(move |db| {
            db.execute("DELETE FROM photos WHERE id=?1", [id])?;
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
}

/// Two rows of Gifts name one photo. Ana and Ben each delete one, neither
/// seeing the other's delete. Both deletes land, and Ana removes Ben from Gifts
/// before his device reads hers. Ben's device then has a record of a file with no
/// reference that it may not delete, and goes on syncing. Ana's device
/// deletes the record.
#[tokio::test]
async fn a_removed_members_device_goes_on_syncing_past_a_file_with_no_reference() {
    let group = Group::new();
    let ana = device(&group, 1).await;
    let ben = device(&group, 2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let gifts = ana.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle: gifts, member: ben.identity.member() })
        .await
        .unwrap();
    let file = photo_of_two_rows(&ana, gifts).await;
    ana.files.retry_uploads_now().await.unwrap();
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert!(has_record(ben.database(), file));

    delete(&ben, SECOND).await;
    delete(&ana, FIRST).await;
    // Ben's delete lands before he reads his removal.
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync.keys().remove_circle_member(gifts, ben.identity.member()).await.unwrap();
    ben.sync.pass().await.unwrap();

    ana.database()
        .write(|db| {
            db.execute("INSERT INTO notes(id,title) VALUES('after','ana')", [])?;
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    // Ana's device has read Ben's delete, so this pass settles the file.
    ana.sync.pass().await.unwrap();
    assert!(!has_record(ana.database(), file));
    ben.sync.pass().await.unwrap();
    let shown = ben
        .database()
        .read(|db| {
            Ok::<_, DbError>(db.query("SELECT title FROM notes", [], |r| r.get::<_, String>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(shown, ["ana"]);
    assert!(has_record(ben.database(), file));
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}
