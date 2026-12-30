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

/// Ana's device and Ben's, with Gifts, which has two rows that name one photo.
/// Ana and Ben each delete one, neither seeing the other's delete, and neither
/// has sent it.
async fn two_deletes() -> (Group, Device, Device, CircleId, FileId) {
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
    (group, ana, ben, gifts, file)
}

/// The text of each row that `sql` selects on `device`.
async fn shown(device: &Device, sql: &'static str) -> Vec<String> {
    device
        .database()
        .read(move |db| Ok::<_, DbError>(db.query(sql, [], |r| r.get::<_, String>(0))?))
        .await
        .unwrap()
}

/// Ana writes to the store and runs `passes` passes, after which her device has
/// deleted the file's record. Ben's device has read her write, keeps its record,
/// which it may not delete, and shows neither row.
async fn both_go_on(ana: Device, ben: Device, file: FileId, passes: usize) {
    ana.database()
        .write(|db| {
            db.execute("INSERT INTO notes(id,title) VALUES('after','ana')", [])?;
            Ok::<_, DbError>(())
        })
        .await
        .unwrap();
    for _ in 0..passes {
        ana.sync.pass().await.unwrap();
    }
    assert!(!has_record(ana.database(), file));
    ben.sync.pass().await.unwrap();
    assert_eq!(shown(&ben, "SELECT title FROM notes").await, ["ana"]);
    assert_eq!(shown(&ben, "SELECT id FROM photos").await, Vec::<String>::new());
    assert!(has_record(ben.database(), file));
    for device in [ana, ben] {
        device.database().close().await.unwrap();
    }
}

/// Both deletes land, and Ana removes Ben from Gifts before his device reads
/// hers. Ben's device then has a record of a file with no reference that it may
/// not delete, and goes on syncing. Ana's device deletes the record.
#[tokio::test]
async fn a_removed_members_device_goes_on_syncing_past_a_file_with_no_reference() {
    let (_group, ana, ben, gifts, file) = two_deletes().await;
    // Ben's delete lands before he reads his removal.
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync.keys().remove_circle_member(gifts, ben.identity.member()).await.unwrap();
    ben.sync.pass().await.unwrap();
    // Ana's device has read Ben's delete, so one pass settles the file.
    both_go_on(ana, ben, file, 1).await;
}

/// The same when Ben's device reads his removal while his delete is still
/// queued: the delete lands after it, and the row stays deleted on his device.
#[tokio::test]
async fn a_delete_sent_after_the_removal_stays_on_the_removed_members_device() {
    let (_group, ana, ben, gifts, file) = two_deletes().await;
    ana.sync.pass().await.unwrap();
    ana.sync.keys().remove_circle_member(gifts, ben.identity.member()).await.unwrap();
    ben.sync.pass().await.unwrap();
    // Ana's first pass reads Ben's delete, and her second settles the file.
    both_go_on(ana, ben, file, 2).await;
}
