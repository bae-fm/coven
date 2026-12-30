//! Who may make a cloud file device-only (§17.3): the owner and admin rules
//! of the rows that reference it, and its circle.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;

#[path = "support/device_only.rs"]
mod device_only;
use device_only::{household, import, names, path, stage, tables, SCHEMA};

async fn member(device: &Device) -> MemberId {
    device.handle.members().await.unwrap().into_iter().find(|member| member.is_self).unwrap().id
}

/// The owner rule decides who may: a row of an `owner_only` table another
/// member created refuses the call, an admin included, and every row
/// referencing the file counts.
#[tokio::test]
async fn only_a_member_who_may_change_every_referencing_row_may() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let (anas, carols) = (member(ana).await, member(carol).await);
    let originals = tempfile::tempdir().unwrap();
    let ana_track = import(ana, "owned_tracks", "ana", originals.path(), vec![3; 500]).await;
    network.sync(0).await;
    let carol_originals = tempfile::tempdir().unwrap();
    let carol_track =
        import(carol, "owned_tracks", "carol", carol_originals.path(), vec![4; 500]).await;
    network.sync(1).await;
    network.sync(0).await;
    network.sync(1).await;
    let music = tempfile::tempdir().unwrap();
    let refused = |device: &Device, file: FileId| {
        let handle = device.handle.clone();
        let folder = music.path().to_owned();
        async move {
            handle
                .make_device_only(&folder, vec![(file, path("track.flac"))], &uncancelled(), |_| {})
                .await
        }
    };
    assert!(matches!(
        refused(carol, ana_track).await,
        Err(DeviceOnlyError::Database(DbError::NotOwner { table, owner, .. }))
            if table == "owned_tracks" && owner == anas
    ));
    // Ana is an admin, and gets no exception.
    assert!(matches!(
        refused(ana, carol_track).await,
        Err(DeviceOnlyError::Database(DbError::NotOwner { owner, .. })) if owner == carols
    ));
    assert!(names(music.path()).is_empty(), "nothing was downloaded");
    // Ana's row naming Carol's file too refuses Carol, until it goes.
    ana.handle
        .write(move |sql| {
            sql.execute("INSERT INTO owned_tracks(id,file) VALUES('also',?1)", [carol_track])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.sync(1).await;
    assert!(matches!(
        refused(carol, carol_track).await,
        Err(DeviceOnlyError::Database(DbError::NotOwner { owner, .. })) if owner == anas
    ));
    ana.handle
        .write(|sql| {
            sql.execute("DELETE FROM owned_tracks WHERE id='also'", [])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    network.sync(1).await;
    refused(carol, carol_track).await.unwrap();
    // Ana may make her own track device-only, wherever it was uploaded from.
    let anas_music = tempfile::tempdir().unwrap();
    ana.handle
        .make_device_only(
            anas_music.path(),
            vec![(ana_track, path("mine.flac"))],
            &uncancelled(),
            |_| {},
        )
        .await
        .unwrap();
    assert_eq!(std::fs::read(anas_music.path().join("mine.flac")).unwrap(), vec![3; 500]);
    network.close().await;
}

/// Version 2 renames the `owner_only` table and gives its old name to a new
/// `admin_only` table. Carol's write of version 1 reaches the store after the
/// raise and is kept as a lost value under the old name. A lost value is no
/// row, so neither table's rule is asked for it: Carol, who is no admin, may
/// make its file device-only.
#[tokio::test]
async fn a_lost_value_under_an_old_name_asks_no_permission_for_its_file() {
    let mut network = household().await;
    let originals = tempfile::tempdir().unwrap();
    let track = import(&network.devices[0], "tracks", "ana", originals.path(), vec![3; 500]).await;
    network.sync(0).await;
    network.sync(1).await;
    network.devices[1].stop_sync().await;
    network.devices[1]
        .handle
        .write(move |sql| {
            sql.execute("INSERT INTO owned_tracks(id,file) VALUES('late',?1)", [track])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    let mut renamed = tables();
    renamed.retain(|table| table.name != "owned_tracks");
    renamed.push(
        SyncedTable::new("kept_tracks", RowIdentity::SharedKey)
            .owner_only()
            .file_column(FileColumn::new("file")),
    );
    renamed.push(
        SyncedTable::new("owned_tracks", RowIdentity::SharedKey)
            .admin_only()
            .file_column(FileColumn::new("file")),
    );
    network.update_app(vec![
        Migration::addition(1, "tracks", SCHEMA),
        Migration::breaking(
            2,
            "kept",
            "ALTER TABLE owned_tracks RENAME TO kept_tracks;
             CREATE TABLE owned_tracks(id TEXT NOT NULL PRIMARY KEY, file TEXT NOT NULL)",
            OldWrites::Drop,
            tables(),
        ),
    ]);
    network.update_tables(renamed);
    network.update(0).await;
    for _ in 0..3 {
        network.sync(0).await;
    }
    network.update(1).await;
    network.quiet().await;
    let carol = &network.devices[1];
    let lost = carol.handle.lost_values().await.unwrap();
    assert!(
        matches!(lost.as_slice(), [value] if value.frozen && value.table == "owned_tracks"),
        "{lost:?}"
    );
    let music = tempfile::tempdir().unwrap();
    carol
        .handle
        .make_device_only(music.path(), vec![(track, path("track.flac"))], &uncancelled(), |_| {})
        .await
        .unwrap();
    assert_eq!(std::fs::read(music.path().join("track.flac")).unwrap(), vec![3; 500]);
    network.close().await;
}

/// The circle rule decides who may by what the member can see. A circle's
/// records reach only its members, so Carol, outside Gifts, has no record
/// of its track: it is `FileAbsent` to her, as a file she never received.
/// Once in Gifts she may. Removed from it, she keeps the records she had
/// (§15.8), and the call is refused with `NotInCircle`.
#[tokio::test]
async fn only_a_member_of_the_files_circle_may() {
    let network = household().await;
    let (ana, carol) = (&network.devices[0], &network.devices[1]);
    let gifts = circle(&ana.handle, "Gifts").await;
    network.sync(0).await;
    network.sync(1).await;
    let originals = tempfile::tempdir().unwrap();
    let mut tracks = Vec::new();
    for (row, name) in [(1, "one"), (2, "two")] {
        let audience = gifts.to_string();
        tracks.push(
            stage(ana, name, originals.path(), vec![row; 900], Place::Cloud, move |sql, file| {
                sql.execute(
                    "INSERT INTO gifts(id,file,audience) VALUES(?1,?2,?3)",
                    (format!("00000000-0000-7000-8000-00000000000{row}"), file, audience),
                )?;
                Ok(())
            })
            .await,
        );
    }
    wait_for_empty_queue(&ana.handle).await;
    network.sync(0).await;
    network.sync(1).await;
    let [one, two] = tracks[..] else { unreachable!() };
    let music = tempfile::tempdir().unwrap();
    let call = |file: FileId, name: &'static str| {
        let handle = carol.handle.clone();
        let folder = music.path().to_owned();
        async move {
            handle.make_device_only(&folder, vec![(file, path(name))], &uncancelled(), |_| {}).await
        }
    };
    assert!(matches!(
        call(one, "one.flac").await,
        Err(DeviceOnlyError::Database(DbError::FileAbsent { file })) if file == one
    ));
    let carols = member(carol).await;
    ana.handle.circles().add_member(gifts, &carols).await.unwrap();
    network.sync(0).await;
    network.sync(1).await;
    call(one, "one.flac").await.unwrap();
    assert_eq!(
        carol.handle.file_ref(one).await.unwrap().place(),
        FilePlace::DeviceOnly { device: carol.handle.device_id() }
    );
    ana.handle.circles().remove_member(gifts, &carols).await.unwrap();
    network.sync(0).await;
    network.sync(1).await;
    assert!(
        matches!(carol.handle.file_ref(two).await.unwrap().place(), FilePlace::Cloud { .. }),
        "Carol keeps the records she had"
    );
    assert!(matches!(
        call(two, "two.flac").await,
        Err(DeviceOnlyError::Database(DbError::NotInCircle(circle))) if circle == gifts
    ));
    assert_eq!(names(music.path()), ["one.flac"], "nothing more was downloaded");
    network.close().await;
}
