//! A lost value that only an unsent write causes stays on its own device: no
//! snapshot the device writes contains it, and it goes once the write counts
//! again, whatever name its table had when the write was made (§6.2, §18.7).
#![cfg(feature = "test-utils")]
use coven_database::test_support::snapshots;
use coven_database::{
    DatabaseBuilder, DbError, FileColumn, LostValue, Migration, Namespace, OldWrites, Place,
    Provenance, RowIdentity, StoreDatabase, SyncedTable,
};
use coven_format::admin::{MemberRole, StoreChange};
use coven_format::loss::Loss;
use coven_format::snapshot::SnapshotRecord;
use coven_foundation::{
    files::{FileLease, StoreDirectories},
    task::HeardBugs,
};
use coven_merge::Audience;
use coven_sync::test_support::app_updates::{raise, settle};
use coven_sync::test_support::group::{Device, Group};
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};
use std::sync::Arc;

/// What the breaking migration to version 3 does.
#[derive(Clone, Copy, PartialEq)]
enum Breaking {
    /// Renames `notes`, and drops a late old write whole.
    RenameNotes,
    /// Renames `boards`, the admins' table.
    RenameBoards,
    /// Drops `drafts`.
    DropDrafts,
    /// Drops `drafts`, and gives its name to `notes`.
    NotesTakeDrafts,
    /// Gives `notes` and `drafts` each other's name.
    Swap,
    /// Renames `notes`, and gives its name to a local table with a row `x`.
    LocalTakesNotes,
    /// Gives `clips` and `scraps` each other's name, and with that of `clips`
    /// the admins' rule.
    SwapClips,
    /// Renames `clips`, which keeps the admins' rule, to `reels`.
    RenameClips,
}

impl Breaking {
    fn sql(self) -> &'static str {
        match self {
            Self::RenameNotes => "ALTER TABLE notes RENAME TO entries",
            Self::RenameBoards => "ALTER TABLE boards RENAME TO plans",
            Self::DropDrafts => "DROP TABLE drafts",
            Self::NotesTakeDrafts => "DROP TABLE drafts; ALTER TABLE notes RENAME TO drafts",
            Self::Swap => {
                "ALTER TABLE notes RENAME TO held; ALTER TABLE drafts RENAME TO notes;
                 ALTER TABLE held RENAME TO drafts"
            }
            Self::LocalTakesNotes => {
                "ALTER TABLE notes RENAME TO entries;
                 CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
                 INSERT INTO notes VALUES('x','local')"
            }
            Self::SwapClips => {
                "ALTER TABLE clips RENAME TO held; ALTER TABLE scraps RENAME TO clips;
                 ALTER TABLE held RENAME TO scraps"
            }
            Self::RenameClips => "ALTER TABLE clips RENAME TO reels",
        }
    }

    fn old_writes(self) -> OldWrites {
        match self {
            Self::RenameBoards => OldWrites::Convert(Arc::new(|row| {
                row.table = "plans".into();
                Ok(())
            })),
            Self::SwapClips => OldWrites::Convert(Arc::new(|row| {
                let other = match row.table.as_str() {
                    "clips" => "scraps",
                    "scraps" => "clips",
                    _ => return Ok(()),
                };
                row.table = other.into();
                Ok(())
            })),
            Self::RenameClips => OldWrites::Convert(Arc::new(|row| {
                if row.table == "clips" {
                    row.table = "reels".into();
                }
                Ok(())
            })),
            Self::RenameNotes
            | Self::DropDrafts
            | Self::NotesTakeDrafts
            | Self::Swap
            | Self::LocalTakesNotes => OldWrites::Drop,
        }
    }

    /// The synced tables once the migration has run.
    fn tables(self) -> Vec<SyncedTable> {
        let names: &[&str] = match self {
            Self::RenameNotes => &["entries", "pins", "boards", "drafts"],
            Self::RenameBoards => &["notes", "pins", "plans", "drafts"],
            Self::DropDrafts => &["notes", "pins", "boards"],
            Self::NotesTakeDrafts => &["drafts", "pins", "boards"],
            Self::Swap => &["notes", "pins", "boards", "drafts"],
            Self::LocalTakesNotes => &["entries", "pins", "boards", "drafts"],
            Self::SwapClips => {
                return tables(&["notes", "pins", "boards", "drafts"], FILES, "scraps")
            }
            Self::RenameClips => {
                return tables(&["notes", "pins", "boards", "drafts"], ["reels", "scraps"], "reels")
            }
        };
        tables(names, FILES, "clips")
    }
}

/// The tables of version 2 that have a file column.
const FILES: [&str; 2] = ["clips", "scraps"];

/// The synced tables `names`, then `files`, which have a file column. `boards`
/// or `plans` is the admins', and so is `admins`, one of `files`.
fn tables(names: &[&str], files: [&str; 2], admins: &str) -> Vec<SyncedTable> {
    names
        .iter()
        .chain(&files)
        .map(|&name| {
            let mut table = match name {
                "pins" => {
                    SyncedTable::new(name, RowIdentity::IndependentUuid).audience_column("audience")
                }
                _ => SyncedTable::new(name, RowIdentity::SharedKey),
            };
            if name == "boards" || name == "plans" || name == admins {
                table = table.admin_only();
            }
            if files.contains(&name) {
                table = table.file_column(FileColumn::new("file"));
            }
            table
        })
        .collect()
}

/// Open the installation in `temp` with the app of version 2, or with that of
/// version 3, whose migration is `breaking`.
async fn open(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
    breaking: Option<Breaking>,
) -> Device {
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let before = ["notes", "pins", "boards", "drafts"];
    let mut migrations = vec![
        Migration::addition(
            1,
            "notes",
            "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL);
             CREATE TABLE deeds(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
               title TEXT NOT NULL)",
        ),
        Migration::addition(
            2,
            "boards",
            "CREATE TABLE boards(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE drafts(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
             CREATE TABLE clips(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL,file TEXT,
               pinned TEXT);
             CREATE TABLE scraps(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL,file TEXT);
             ALTER TABLE notes ADD COLUMN color TEXT",
        ),
    ];
    let mut synced = tables(&before, FILES, "clips");
    if let Some(breaking) = breaking {
        // The last argument is what synced before the migration.
        migrations.push(Migration::breaking(
            3,
            "breaking",
            breaking.sql(),
            breaking.old_writes(),
            synced,
        ));
        synced = breaking.tables();
    }
    let database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .synced_tables(synced)
        .namespaces(vec![Namespace::new("photos", Provenance::UserProvided, 1 << 20)])
        .migrations(migrations)
        .open()
        .await
        .unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

/// Close `device` and open it again with the app whose migration is
/// `breaking`.
async fn update_app(group: &Group, device: Device, breaking: Option<Breaking>) -> Device {
    device.database().close().await.unwrap();
    open(group, device._temp, device.identity, breaking).await
}

/// Ana's and Ben's devices, both admins, in a new group. Each has read a row
/// `x` of `notes`, `boards` and `drafts`, titled 'first'.
async fn two() -> (Group, [Device; 2]) {
    static MADE: MadeStores = MadeStores::new();
    let group = Group::new();
    let (made, ()) = MADE
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = (group.device(1).await, group.device(2).await);
            group.create(&ana).await;
            group.admit(&ana, &ben).await;
            let ana = update_app(&group, ana, None).await;
            let ben = update_app(&group, ben, None).await;
            for table in ["notes", "boards", "drafts"] {
                edit(&ana, format!("INSERT INTO {table}(id,title) VALUES('x','first')")).await;
            }
            for device in [&ana, &ben] {
                device.sync.pass().await.unwrap();
            }
            group.made([&ana, &ben], ()).await
        })
        .await;
    let open_copy =
        async |copied: CopiedInstallation| open(&group, copied.temp, copied.identity, None).await;
    let [ana, ben] = made;
    let devices = [open_copy(ana).await, open_copy(ben).await];
    (group, devices)
}

/// Run `sql` as one write of `device`'s app.
async fn edit(device: &Device, sql: impl Into<String>) {
    let sql = sql.into();
    device
        .database()
        .write(move |db| {
            db.execute(&sql, [])?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Ana's app updates to `breaking` and raises the store.
async fn raised_by(group: &Group, ana: Device, breaking: Breaking) -> Device {
    let ana = update_app(group, ana, Some(breaking)).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    ana
}

/// Ana gives Ben the role `role`.
async fn ben_is(ana: &Device, ben: &Device, role: MemberRole) {
    ana.sync
        .operations()
        .administer(StoreChange::ChangeRole { member: ben.identity.member(), role })
        .await
        .unwrap();
}

async fn lost(device: &Device) -> Vec<LostValue> {
    device.database().lost_values().await.unwrap()
}

/// The records of the store's snapshot that `device` writes.
async fn snapshot(device: &Device) -> Vec<SnapshotRecord> {
    let id = snapshots::id(Audience::Store);
    snapshots::decode(&snapshots::capture(device.database(), id).await).1
}

/// The lost values in the store's snapshot that `device` writes.
async fn snapshot_losses(device: &Device) -> Vec<Loss> {
    snapshot(device)
        .await
        .into_iter()
        .filter_map(|record| match record {
            SnapshotRecord::Loss(loss) => Some(loss),
            _ => None,
        })
        .collect()
}

async fn titles(database: &StoreDatabase, table: &str) -> Vec<String> {
    let sql = format!("SELECT title FROM {table} ORDER BY id");
    database
        .read(move |db| -> Result<_, DbError> {
            Ok(db.query(&sql, [], |row| row.get::<_, String>(0))?)
        })
        .await
        .unwrap()
}

async fn close(devices: [Device; 2]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Ben edits and doesn't send, and his app renames the table. Ana's raise,
/// which drops old writes, lands first and excludes his edit.
async fn an_excluded_unsent_edit_of_a_renamed_table(breaking: Breaking) {
    let (group, [ana, ben]) = two().await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ana = raised_by(&group, ana, breaking).await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    ben.read_forward().await;
    assert_eq!(lost(&ben).await.len(), 1);
    assert_eq!(snapshot_losses(&ben).await, []);

    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(lost(device).await.len(), 1);
        assert_eq!(snapshot_losses(device).await.len(), 1);
    }
    if breaking == Breaking::LocalTakesNotes {
        assert_eq!(titles(ben.database(), "notes").await, ["local"]);
    }
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_excluded_unsent_edit_of_a_renamed_table;
    an_excluded_unsent_edit_of_a_renamed_table_stays_on_its_device(Breaking::RenameNotes);
    an_excluded_unsent_edit_stays_when_a_local_table_takes_the_name(Breaking::LocalTakesNotes);
}

/// Ana's and Ben's edits of one draft land, so one is a lost value. The migration
/// drops the drafts, over Ben's unsent edit of a board, which lands with `role`.
/// Both devices list the draft's lost value, and the board's when it is refused.
async fn a_lost_value_of_a_table_that_the_migration_drops(role: MemberRole, losses: usize) {
    let breaking = Breaking::DropDrafts;
    let (group, [ana, ben]) = two().await;
    edit(&ana, "UPDATE drafts SET title='ana'").await;
    edit(&ben, "UPDATE drafts SET title='ben'").await;
    for device in [&ana, &ben, &ana] {
        device.sync.pass().await.unwrap();
    }
    assert_eq!(lost(&ben).await.len(), 1);
    edit(&ben, "UPDATE boards SET title='ben'").await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    if role == MemberRole::Member {
        ben_is(&ana, &ben, role).await;
    }
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, Some(breaking)).await;
    settle(&[&ben, &ana]).await;
    assert_eq!(lost(&ben).await.len(), losses);
    assert_eq!(lost(&ana).await, lost(&ben).await);
    assert_eq!(snapshot_losses(&ana).await, snapshot_losses(&ben).await);
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_lost_value_of_a_table_that_the_migration_drops;
    a_dropped_tables_lost_value_stays_beside_an_edit_that_counts(MemberRole::Admin, 1);
    a_dropped_tables_lost_value_stays_after_a_rebuild(MemberRole::Member, 2);
}

/// The same edit, dismissed before it lands: the dismissal goes after it.
#[tokio::test]
async fn an_unsent_dismissal_of_an_unsent_lost_value_lands_after_it() {
    let breaking = Breaking::RenameNotes;
    let (group, [ana, ben]) = two().await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ana = raised_by(&group, ana, breaking).await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    ben.read_forward().await;
    let values = lost(&ben).await;
    ben.database().dismiss_lost_values(&values).await.unwrap();
    assert_eq!(lost(&ben).await, []);
    assert_eq!(snapshot_losses(&ben).await, []);

    // A slot reaches the edit through the row's new name, and the dismissal
    // through the old one, so both fold again.
    edit(&ana, "UPDATE entries SET color='red'").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    assert_eq!(lost(&ben).await, []);

    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(lost(device).await, []);
        assert_eq!(snapshot_losses(device).await, []);
    }
    close([ana, ben]).await;
}

/// Which Ben finds out first: that his app renames the admins' table, or that
/// he is no admin.
#[derive(Clone, Copy, PartialEq)]
enum First {
    Rename,
    Refusal,
}

/// Ben edits the admins' table and doesn't send. His edit is refused while he
/// is no admin, and his app renames the table. Whether the edit counts turns
/// after the migration read it, so his app shows what it showed until the store
/// is rebuilt. Once he is an admin again, the edit counts and leaves no lost
/// value.
async fn a_refused_unsent_edit_of_a_renamed_table_counts_again(first: First) {
    let breaking = Breaking::RenameBoards;
    let (group, [ana, ben]) = two().await;
    edit(&ben, "UPDATE boards SET title='ben'").await;
    let ben = match first {
        First::Rename => {
            let ben = update_app(&group, ben, Some(breaking)).await;
            ben_is(&ana, &ben, MemberRole::Member).await;
            ben.read_forward().await;
            ben
        }
        First::Refusal => {
            ben_is(&ana, &ben, MemberRole::Member).await;
            ben.read_forward().await;
            assert_eq!(lost(&ben).await.len(), 1);
            assert_eq!(snapshot_losses(&ben).await, []);
            update_app(&group, ben, Some(breaking)).await
        }
    };
    let (shown, losses) = match first {
        First::Rename => ("ben", 0),
        First::Refusal => ("first", 1),
    };
    assert_eq!(titles(ben.database(), "plans").await, [shown]);
    assert_eq!(lost(&ben).await.len(), losses);

    ben_is(&ana, &ben, MemberRole::Admin).await;
    ben.read_forward().await;
    assert_eq!(titles(ben.database(), "plans").await, [shown]);
    let ana = update_app(&group, ana, Some(breaking)).await;
    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(titles(device.database(), "plans").await, ["ben"]);
        assert_eq!(lost(device).await, []);
        assert_eq!(snapshot_losses(device).await, []);
    }
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_refused_unsent_edit_of_a_renamed_table_counts_again;
    an_edit_refused_after_its_table_is_renamed_counts_again(First::Rename);
    an_edit_refused_before_its_table_is_renamed_counts_again(First::Refusal);
}

/// Ben adds a row with a file to an admins' table and doesn't send. His row is
/// refused while he is no admin, and his app renames the table to `table`. No
/// table under the old name has such a row. Once the row counts, it alone names
/// the file: clearing its column deletes the file's record.
async fn a_counted_edit_leaves_no_file_reference_under_its_old_name(
    breaking: Breaking,
    table: &str,
) {
    let (group, [ana, ben]) = two().await;
    let originals = tempfile::tempdir().unwrap();
    let path = originals.path().join("photo");
    std::fs::write(&path, b"photo").unwrap();
    let prepared = coven_database::prepare_user_file(&path, &FileLease::for_test().await, |_| {})
        .await
        .unwrap();
    ben.database()
        .staged_write::<_, _, _, _, DbError>(
            move |batch| Ok(batch.put_user_file("photos", prepared, Place::DeviceOnly)),
            move |sql, file| {
                sql.execute("INSERT INTO clips(id,title,file) VALUES('y','ben',?1)", [file])?;
                Ok(())
            },
        )
        .await
        .unwrap();
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.read_forward().await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    ben_is(&ana, &ben, MemberRole::Admin).await;
    settle(&[&ben]).await;
    assert_eq!(titles(ben.database(), table).await, ["ben"]);
    assert_eq!(lost(&ben).await, []);

    edit(&ben, format!("UPDATE {table} SET file=NULL WHERE id='y'")).await;
    let files: i64 = ben
        .database()
        .read(|db| -> Result<_, DbError> {
            Ok(db.query_row("SELECT count(*) FROM coven_files", [], |row| row.get(0))?)
        })
        .await
        .unwrap();
    assert_eq!(files, 0);
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_counted_edit_leaves_no_file_reference_under_its_old_name;
    another_table_takes_the_name_of_a_counted_edits_table(Breaking::SwapClips, "scraps");
    no_table_takes_the_name_of_a_counted_edits_table(Breaking::RenameClips, "reels");
}

/// Another table takes the name of `drafts`, which Ben has edited without
/// sending, and Ana's raise excludes his edit. The row `x` of the table that
/// has the name now keeps its merge record and its lost value.
async fn a_table_that_takes_an_old_name_keeps_its_rows(breaking: Breaking) {
    let (group, [ana, ben]) = two().await;
    edit(&ana, "UPDATE notes SET title='ana'").await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    settle(&[&ana, &ben]).await;
    let shown = titles(ana.database(), "notes").await;
    assert_eq!(lost(&ben).await.len(), 1);

    edit(&ben, "UPDATE drafts SET title='queued'").await;
    let ana = raised_by(&group, ana, breaking).await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    ben.read_forward().await;
    let kept = |records: &[SnapshotRecord]| {
        let row = records.iter().any(|record| {
            matches!(record, SnapshotRecord::Merge(merged)
                if merged.state.row().table == "drafts" && merged.state.present())
        });
        let losses: Vec<_> = records
            .iter()
            .filter_map(|record| match record {
                SnapshotRecord::Loss(loss) => Some((loss.row.table.clone(), loss.frozen)),
                _ => None,
            })
            .collect();
        (row, losses)
    };
    let counted = (true, vec![("drafts".to_owned(), false)]);
    assert_eq!(lost(&ben).await.len(), 2);
    assert_eq!(kept(&snapshot(&ben).await), counted);
    assert_eq!(titles(ben.database(), "drafts").await, shown);

    // A slot reaches the row of that name and key beside the unsent edit. It
    // leaves the title, so the row keeps its lost one.
    edit(&ana, "UPDATE drafts SET color='red'").await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    assert_eq!(lost(&ben).await.len(), 2);
    assert_eq!(kept(&snapshot(&ben).await), counted);
    assert_eq!(titles(ben.database(), "drafts").await, shown);

    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(lost(device).await.len(), 2);
        assert_eq!(snapshot_losses(device).await.len(), 2);
        assert_eq!(titles(device.database(), "drafts").await, shown);
    }
    close([ana, ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_table_that_takes_an_old_name_keeps_its_rows;
    a_table_that_takes_a_dropped_tables_name_keeps_its_rows(Breaking::NotesTakeDrafts);
    two_tables_that_swap_names_keep_their_rows(Breaking::Swap);
}

/// Ana's raise drops the table that Ben has edited without sending. Once the
/// edit lands, each device keeps its lost value, and keeps it in its snapshots
/// while a dismissal of it waits to be sent.
#[tokio::test]
async fn an_excluded_unsent_edit_of_a_dropped_table_stays_on_its_device() {
    let breaking = Breaking::DropDrafts;
    let (group, [ana, ben]) = two().await;
    edit(&ben, "UPDATE drafts SET title='ben'").await;
    let ana = raised_by(&group, ana, breaking).await;
    let ben = update_app(&group, ben, Some(breaking)).await;
    ben.read_forward().await;
    assert_eq!(lost(&ben).await.len(), 1);
    assert_eq!(snapshot_losses(&ben).await, []);

    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(lost(device).await.len(), 1);
        assert_eq!(snapshot_losses(device).await.len(), 1);
    }
    let values = lost(&ben).await;
    ben.database().dismiss_lost_values(&values).await.unwrap();
    assert_eq!(lost(&ben).await, []);
    assert_eq!(snapshot_losses(&ben).await.len(), 1);
    settle(&[&ben, &ana]).await;
    for device in [&ana, &ben] {
        assert_eq!(snapshot_losses(device).await, []);
    }
    close([ana, ben]).await;
}
