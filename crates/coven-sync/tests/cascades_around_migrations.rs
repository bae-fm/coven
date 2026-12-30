//! Foreign-key actions on another member's rows while devices run a breaking
//! migration that changes the foreign keys: an action that the author's app
//! made counts on every device, whether the current schema still has the key it
//! went through or not (§9.6, §18.6).
#![cfg(feature = "test-utils")]
use coven_database::test_support::{judging::receive, records, snapshots, store_row};
use coven_database::{
    Migration, OldWrites, Replacement, RowAuthorizationFailure, RowIdentity, SyncedTable, Writers,
};
use coven_format::snapshot::SnapshotRecord;
use coven_merge::Audience;
use coven_sync::test_support::app_updates::{
    self, convert, each_reads, edit, group_migration, group_tables, raise, read, send, settle,
    three_updated, update_app, Installs, Raises,
};
use coven_sync::test_support::group::{Device, Group};
use coven_sync_sequence::test_support::MadeStores;
use std::collections::BTreeMap;

/// What version 3 does with the reviews' foreign keys. In version 2 a review
/// names its artist and one of the artist's tracks: `artist` is a foreign key,
/// and `artist` and `track` together are another.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Third {
    /// Drops both keys and keeps the columns.
    DropsTheKeys,
    /// Drops both keys, and its converter leaves the columns out of a late old
    /// write.
    DropsTheKeysAndLeavesThemOut,
    /// Drops the key of `artist` alone.
    DropsTheArtistKey,
    /// Renames the tracks' table, the reviews' `track` and so the key.
    Renames,
}

const MUSIC: &str = "CREATE TABLE artists(id TEXT PRIMARY KEY NOT NULL);
 CREATE TABLE tracks(artist TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE ON UPDATE CASCADE,
   id TEXT NOT NULL, PRIMARY KEY(artist,id));
 CREATE TABLE reviews(id TEXT PRIMARY KEY NOT NULL,
   artist TEXT REFERENCES artists(id) ON DELETE CASCADE ON UPDATE CASCADE,
   track TEXT, body TEXT,
   FOREIGN KEY(artist,track) REFERENCES tracks(artist,id) ON DELETE CASCADE ON UPDATE CASCADE)";

/// `reviews` with neither foreign key.
const WITHOUT_KEYS: &str =
    "CREATE TABLE rebuilt(id TEXT PRIMARY KEY NOT NULL,artist TEXT,track TEXT,body TEXT);
     INSERT INTO rebuilt SELECT id,artist,track,body FROM reviews;
     DROP TABLE reviews;
     ALTER TABLE rebuilt RENAME TO reviews";

/// `reviews` without the foreign key of `artist` alone.
const WITHOUT_THE_ARTIST_KEY: &str =
    "CREATE TABLE rebuilt(id TEXT PRIMARY KEY NOT NULL,artist TEXT,track TEXT,body TEXT,
       FOREIGN KEY(artist,track) REFERENCES tracks(artist,id) ON DELETE CASCADE ON UPDATE CASCADE);
     INSERT INTO rebuilt SELECT id,artist,track,body FROM reviews;
     DROP TABLE reviews;
     ALTER TABLE rebuilt RENAME TO reviews";

const RENAMED: &str = "ALTER TABLE tracks RENAME TO songs;
     ALTER TABLE reviews RENAME COLUMN track TO song";

impl Third {
    fn tables(self, version: usize) -> Vec<SyncedTable> {
        let tracks = if version == 3 && self == Self::Renames { "songs" } else { "tracks" };
        let mut tables = group_tables();
        tables.extend([
            SyncedTable::new("artists", RowIdentity::SharedKey),
            SyncedTable::new(tracks, RowIdentity::SharedKey).key_columns(["artist", "id"]),
            SyncedTable::new("reviews", RowIdentity::SharedKey).owner_only(),
        ]);
        tables
    }

    fn migration(self) -> (&'static str, OldWrites) {
        match self {
            Self::DropsTheKeys => (WITHOUT_KEYS, convert(|_| ())),
            Self::DropsTheKeysAndLeavesThemOut => (
                WITHOUT_KEYS,
                convert(|row| {
                    if row.table == "reviews" {
                        row.columns.retain(|c| c.name != "artist" && c.name != "track");
                    }
                }),
            ),
            Self::DropsTheArtistKey => (WITHOUT_THE_ARTIST_KEY, convert(|_| ())),
            Self::Renames => (
                RENAMED,
                convert(|row| {
                    if row.table == "tracks" {
                        row.table = "songs".into();
                    }
                    row.rename_column("track", "song");
                }),
            ),
        }
    }

    /// The app at `version`.
    fn app(self, version: usize) -> app_updates::App {
        let (third, old_writes) = self.migration();
        let migrations = [
            group_migration(),
            Migration::addition(2, "music", MUSIC),
            Migration::breaking(3, "keys", third, old_writes, self.tables(2)),
        ];
        app_updates::App {
            tables: self.tables(version),
            migrations: migrations.into_iter().take(version).collect(),
            raises: Raises::ByTheTest,
            installs: Installs::Update,
            joining: None,
        }
    }
}

/// The devices of Ana, Ben and Carol, three members, on version 2. Carol
/// reviewed a track that Ana added, and each has read the review.
async fn reviewed(third: Third) -> (Group, [Device; 3]) {
    static REVIEWED: MadeStores = MadeStores::new();
    let group = Group::new();
    // Version 2 is the same whatever version 3 does.
    let devices = three_updated(
        &REVIEWED,
        &group,
        || third.app(2),
        async |[ana, ben, carol]| {
            edit(
            ana,
            "INSERT INTO artists VALUES('a'),('b');INSERT INTO tracks VALUES('a','t'),('b','t')",
        )
        .await;
            send(ana).await;
            carol.read_forward().await;
            edit(carol, "INSERT INTO reviews VALUES('r','a','t','good')").await;
            send(carol).await;
            for device in [ana, ben, carol] {
                device.sync.pass().await.unwrap();
            }
        },
    )
    .await;
    (group, devices)
}

const REVIEWS: &str = "SELECT id FROM reviews ORDER BY id";

/// The app that Ana's phone runs as it makes its edits, and what it had read of
/// Ben's raise.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Ana {
    /// Version 2, before it read the raise.
    Old,
    /// Version 3, which raises after the edits, before Ben's app updates.
    NewBeforeItsOwnRaise,
    /// Version 3, after it read Ben's raise.
    NewAfterTheRaise,
}

/// Ben's phone migrates and raises, unless Ana's does. Ana's phone makes
/// `edits`, each a write of its own, whose foreign-key actions reach Carol's
/// review. Carol's app makes the edit `meanwhile`, which lands first and which
/// Ana's hadn't read. Every device then has the reviews `left`.
async fn a_cascade_reaches_another_members_review(
    third: Third,
    app: Ana,
    edits: &[&str],
    meanwhile: Option<&str>,
    left: &[&str],
) {
    let (group, [ana, ben, carol]) = reviewed(third).await;
    if app == Ana::NewBeforeItsOwnRaise {
        let ana = update_app(&group, ana, third.app(3)).await;
        ana.sync.pass().await.unwrap();
        for statement in edits {
            edit(&ana, *statement).await;
        }
        settle(&[&ana]).await;
        let ben = update_app(&group, ben, third.app(3)).await;
        let carol = update_app(&group, carol, third.app(3)).await;
        settle(&[&ben, &carol, &ana]).await;
        each_reads(vec![ana, ben, carol], REVIEWS, left).await;
        return;
    }
    let ben = update_app(&group, ben, third.app(3)).await;
    let ana = match app {
        Ana::Old => ana,
        _ => update_app(&group, ana, third.app(3)).await,
    };
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let carol = update_app(&group, carol, third.app(3)).await;
    settle(&[&ben, &carol]).await;
    if app == Ana::NewAfterTheRaise {
        settle(&[&ana]).await;
    }
    if let Some(meanwhile) = meanwhile {
        edit(&carol, meanwhile).await;
        send(&carol).await;
    }
    for statement in edits {
        edit(&ana, *statement).await;
    }
    let ana = match app {
        Ana::Old => update_app(&group, ana, third.app(3)).await,
        _ => ana,
    };
    settle(&[&ana, &ben, &carol]).await;
    each_reads(vec![ana, ben, carol], REVIEWS, left).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_cascade_reaches_another_members_review;
    // Ana's new key for the track cascades into the review, and her delete goes
    // through the reference that the cascade wrote. Version 3 has neither key.
    a_late_cascade_goes_through_keys_that_a_migration_dropped(
        Third::DropsTheKeys,
        Ana::Old,
        &["UPDATE tracks SET id='u' WHERE artist='a'", "DELETE FROM tracks WHERE id='u'"],
        None,
        &[]
    );
    a_late_cascade_goes_through_columns_that_a_converter_leaves_out(
        Third::DropsTheKeysAndLeavesThemOut,
        Ana::Old,
        &["UPDATE tracks SET id='u' WHERE artist='a'", "DELETE FROM tracks WHERE id='u'"],
        None,
        &[]
    );
    a_late_delete_goes_through_a_key_that_a_migration_dropped(
        Third::DropsTheKeys,
        Ana::Old,
        &["DELETE FROM artists WHERE id='a'"],
        None,
        &[]
    );
    // The delete of the artist reaches the review through both keys.
    a_late_cascade_goes_through_both_keys_of_a_column(
        Third::DropsTheArtistKey,
        Ana::Old,
        &["DELETE FROM artists WHERE id='a'"],
        None,
        &[]
    );
    a_cascade_before_its_own_devices_raise_goes_through_the_key_that_stays(
        Third::DropsTheArtistKey,
        Ana::NewBeforeItsOwnRaise,
        &["DELETE FROM tracks WHERE artist='a'"],
        None,
        &[]
    );
    a_cascade_after_the_raise_goes_through_the_key_that_stays(
        Third::DropsTheArtistKey,
        Ana::NewAfterTheRaise,
        &["DELETE FROM tracks WHERE artist='a'"],
        None,
        &[]
    );
    // Carol moves the review to the other track, which Ana hadn't read as she
    // deleted the first.
    a_cascade_counts_over_a_reference_replaced_meanwhile(
        Third::DropsTheArtistKey,
        Ana::NewAfterTheRaise,
        &["DELETE FROM tracks WHERE artist='a'"],
        Some("UPDATE reviews SET artist='b' WHERE id='r'"),
        &[]
    );
    a_late_cascade_goes_through_a_renamed_key(
        Third::Renames,
        Ana::Old,
        &["DELETE FROM tracks WHERE artist='a'"],
        None,
        &[]
    );
}

/// Version 3 drops the reviews' keys. Ana's changed old app deletes the artist
/// whose track Carol reviewed, and says that it had read the raise, where the
/// review's references ended. Carol's device refuses the delete of her review
/// while it has the entries of those references, and after it `forgot` them.
async fn a_forged_old_cascade_through_dropped_keys_is_refused(forgot: bool) {
    let third = Third::DropsTheKeys;
    let (group, [ana, ben, carol]) = reviewed(third).await;
    let ben = update_app(&group, ben, third.app(3)).await;
    let carol = update_app(&group, carol, third.app(3)).await;
    settle(&[&ben, &carol]).await;
    let database = carol.database();
    let review = store_row("reviews", "r");
    let references = async || {
        let snapshot = snapshots::capture(database, snapshots::id(Audience::Store)).await;
        let past = snapshots::decode(&snapshot).1.into_iter().filter(|record| match record {
            SnapshotRecord::PastChange(past) => {
                past.change.row == review && past.reference.is_some()
            }
            _ => false,
        });
        past.count()
    };
    assert_ne!(references().await, 0);
    let mut read_through = database.applied_slot().await.unwrap();
    if forgot {
        let devices = [&ana, &ben, &carol];
        let mut writers = BTreeMap::new();
        for device in devices {
            edit(device, format!("INSERT INTO notes(id,title) VALUES('{}','n')", writers.len()))
                .await;
            let write = records(device.database()).pop().unwrap();
            writers.insert(write.header.position.device, None);
        }
        for device in devices {
            let mut write = records(device.database()).pop().unwrap();
            write.header.read_through = read_through;
            database.receive_among(write.into(), Writers::new(writers.clone())).await.unwrap();
        }
        read_through = database.applied_slot().await.unwrap();
        assert_eq!(references().await, 0);
    }
    edit(&ana, "DELETE FROM artists WHERE id='a'").await;
    let mut forged = records(ana.database()).pop().unwrap();
    forged.header.read_through = read_through;
    receive(database, &forged).await;
    let lost = database.lost_values().await.unwrap();
    let owner = carol.identity.member();
    assert!(
        lost.iter().any(|lost| lost.table == "reviews"
            && lost.replaced_by
                == Replacement::NotAuthorized {
                    write: forged.header.position,
                    reason: RowAuthorizationFailure::NotOwner { owner },
                }),
        "{lost:?}"
    );
    assert_eq!(read(database, "SELECT id FROM artists").await, ["b"]);
    each_reads(vec![carol], REVIEWS, &["r"]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_forged_old_cascade_through_dropped_keys_is_refused;
    a_forged_old_cascade_is_refused_while_the_references_have_entries(false);
    a_forged_old_cascade_is_refused_once_the_references_are_forgotten(true);
}
