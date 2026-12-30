//! Edits made while devices run a breaking migration and raise its audiences:
//! an edit that counts for one device counts on every device, in the newest
//! form, whichever device migrated first and whichever raise lands (§18.3,
//! §18.5, §18.6).
#![cfg(feature = "test-utils")]
use coven_database::test_support::snapshots;
use coven_database::{
    types, DatabaseBuilder, DbError, Migration, OldWrites, RowIdentity, StoreDatabase, SyncedTable,
};
use coven_format::snapshot::SnapshotRecord;
use coven_format::snapshot_rows::AuthoredRecord;
use coven_format::{admin::StoreChange, write::WriteHeader};
use coven_foundation::{files::StoreDirectories, id_source::CircleId, task::HeardBugs};
use coven_merge::Audience;
use coven_storage::{test_utils::Faults, ObjectPath, StorageError, StorageFailure};
use coven_sync::test_support::group::{refuse_snapshots, Device, Group};
use coven_sync_base::SyncError;
use coven_sync_sequence::test_support::{CopiedInstallation, MadeStores};
use std::sync::Arc;

/// What the breaking migration to version 3 does with the titles and colors
/// of notes and pins.
#[derive(Clone, Copy, PartialEq)]
enum Breaking {
    /// Sets the titles to upper case, as its converter does.
    Upper,
    /// Drops the `color` columns, which its converter takes out of a late old
    /// write.
    DropColor,
    /// Keeps the rows, and its converter leaves the color out of a late old
    /// write.
    LeaveLateColorsOut,
    /// Keeps the rows, and drops a late old write whole.
    DropOldWrites,
}

/// The app a device runs. Version 2 adds the colors, version 3 is the breaking
/// one, version 4 adds a table, and version 5, breaking too, ends each title
/// with a full stop.
#[derive(Clone, Copy)]
struct App {
    version: usize,
    breaking: Breaking,
    raises: Raises,
    installs: Installs,
}

/// What raises an audience that the app's migration changed.
#[derive(Clone, Copy, PartialEq)]
enum Raises {
    /// The test, with [`raise`], at the time it chooses.
    ByTheTest,
    /// The device's passes.
    InPasses,
}

/// What the app opens.
#[derive(Clone, Copy, PartialEq)]
enum Installs {
    /// An installation that is in the store.
    Update,
    /// A new installation, which loads the store next.
    Join,
}

impl App {
    fn old(breaking: Breaking) -> Self {
        Self { version: 2, breaking, raises: Raises::ByTheTest, installs: Installs::Update }
    }
    fn new(breaking: Breaking) -> Self {
        Self::old(breaking).at(3)
    }
    fn at(self, version: usize) -> Self {
        Self { version, ..self }
    }
    fn raising_in_passes(self) -> Self {
        Self { raises: Raises::InPasses, ..self }
    }

    fn tables() -> Vec<SyncedTable> {
        vec![
            SyncedTable::new("notes", RowIdentity::SharedKey),
            SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
        ]
    }

    /// The breaking migration to version 3, over the rows it finds and over a
    /// late old write.
    fn third(self) -> (&'static str, OldWrites) {
        let titles_in_upper_case = |row: &mut coven_database::RowChange| {
            for column in row.columns.iter_mut().filter(|column| column.name == "title") {
                if let types::Value::Text(title) = &mut column.value {
                    *title = title.to_uppercase();
                }
            }
        };
        let without_color = |row: &mut coven_database::RowChange| {
            row.columns.retain(|column| column.name != "color");
        };
        match self.breaking {
            Breaking::Upper => (
                "UPDATE notes SET title=upper(title); UPDATE pins SET title=upper(title)",
                convert(titles_in_upper_case),
            ),
            Breaking::DropColor => (
                "ALTER TABLE notes DROP COLUMN color; ALTER TABLE pins DROP COLUMN color",
                convert(without_color),
            ),
            Breaking::LeaveLateColorsOut => {
                ("CREATE INDEX titles ON notes(title)", convert(without_color))
            }
            Breaking::DropOldWrites => ("CREATE INDEX titles ON notes(title)", OldWrites::Drop),
        }
    }

    fn migrations(self) -> Vec<Migration> {
        let (third, old_writes) = self.third();
        [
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
                "color",
                "ALTER TABLE notes ADD COLUMN color TEXT; ALTER TABLE pins ADD COLUMN color TEXT",
            ),
            Migration::breaking(3, "breaking", third, old_writes, Self::tables()),
            Migration::addition(4, "tags", "CREATE TABLE tags(id TEXT PRIMARY KEY NOT NULL)"),
            Migration::breaking(
                5,
                "stops",
                "UPDATE notes SET title=title||'.'; UPDATE pins SET title=title||'.'",
                convert(|row| {
                    for column in row.columns.iter_mut().filter(|column| column.name == "title") {
                        if let types::Value::Text(title) = &mut column.value {
                            title.push('.');
                        }
                    }
                }),
                Self::tables(),
            ),
        ]
        .into_iter()
        .take(self.version)
        .collect()
    }
}

/// A converter that runs `change` on each row change of a late old write.
fn convert(change: impl Fn(&mut coven_database::RowChange) + Send + Sync + 'static) -> OldWrites {
    OldWrites::Convert(Arc::new(move |row| {
        change(row);
        Ok(())
    }))
}

/// Open the installation in `temp` with `app`.
async fn open(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
    app: App,
) -> Device {
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let mut database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .synced_tables(App::tables())
        .migrations(app.migrations());
    if app.raises == Raises::InPasses {
        database =
            database.migration_operation(coven_sync_retention::Retention::migration_operation);
    }
    if app.installs == Installs::Join {
        database = database.loading_store();
    }
    let database = database.open().await.unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

/// Close `device` and open it again with `app`.
async fn update_app(group: &Group, device: Device, app: App) -> Device {
    device.database().close().await.unwrap();
    open(group, device._temp, device.identity, app).await
}

/// The devices of Ana, Ben and Carol, each its own admin's, in a new group. Each has read
/// a note titled 'FIRST', and runs the app before the breaking migration. That
/// migration leaves the title as it is, so no migration's write sets it.
async fn three(breaking: Breaking) -> (Group, [Device; 3]) {
    static NOTED: MadeStores = MadeStores::new();
    let group = Group::new();
    let (made, ()) = NOTED
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let (ana, ben) = (group.device(1).await, group.device(2).await);
            let carol = group.device(3).await;
            group.create(&ana).await;
            group.admit(&ana, &ben).await;
            group.admit(&ana, &carol).await;
            // What the update does to the rows is the same for every breaking
            // migration.
            let app = App::old(Breaking::Upper);
            let ana = update_app(&group, ana, app).await;
            let ben = update_app(&group, ben, app).await;
            let carol = update_app(&group, carol, app).await;
            edit(&ana, "INSERT INTO notes(id,title) VALUES('note','FIRST')").await;
            for device in [&ana, &ben, &carol] {
                device.sync.pass().await.unwrap();
            }
            group.made([&ana, &ben, &carol], ()).await
        })
        .await;
    let [ana, ben, carol] = made;
    let app = App::old(breaking);
    let open_copy =
        async |copied: CopiedInstallation| open(&group, copied.temp, copied.identity, app).await;
    let devices = [open_copy(ana).await, open_copy(ben).await, open_copy(carol).await];
    (group, devices)
}

/// Run `sql` as one write of `device`'s app, and give the header of the write
/// that waits for it.
async fn edit(device: &Device, sql: impl Into<String>) -> WriteHeader {
    let sql = sql.into();
    device
        .database()
        .write(move |db| {
            for statement in sql.split(';') {
                db.execute(statement, [])?;
            }
            Ok(())
        })
        .await
        .unwrap();
    waiting(device).await.pop().unwrap()
}

/// The headers of the writes that `device` hasn't sent.
async fn waiting(device: &Device) -> Vec<WriteHeader> {
    let frames = device.database().waiting_snapshot_headers().await.unwrap();
    frames.into_iter().map(|frame| frame.header).collect()
}

/// Send each write that `device` can send.
async fn send(device: &Device) {
    device.sync.pass().await.unwrap();
    assert!(waiting(device).await.is_empty());
}

/// Raise each audience that `device` still has to raise and has sent the
/// migration's write for, unless its passes do. Another device's raise, which a
/// raise reads first, leaves less to raise.
async fn raise(device: &Device) {
    if !device.database().operations().await.unwrap().is_empty() {
        return;
    }
    for capture in device.database().raise_captures().await.unwrap() {
        let left = device.database().raise_captures().await.unwrap();
        let unsent = waiting(device).await;
        if left.iter().any(|left| left.audience == capture.audience)
            && unsent.iter().all(|header| header.position > capture.through)
        {
            let operations = device.sync.operations();
            operations.raise_schema(capture.audience, capture.version).await.unwrap();
        }
    }
}

/// Run passes and raises on `devices` until each has sent its writes and read
/// the others'.
async fn settle(devices: &[&Device]) {
    for _ in 0..4 {
        for device in devices {
            device.sync.pass().await.unwrap();
            raise(device).await;
        }
    }
    for device in devices {
        assert!(waiting(device).await.is_empty());
        let captures = device.database().raise_captures().await.unwrap();
        assert!(captures.is_empty(), "{captures:?}");
    }
}

/// The one column that `sql` reads, with NULL as "none".
async fn read(database: &StoreDatabase, sql: impl Into<String>) -> Vec<String> {
    let sql = sql.into();
    database
        .read(move |db| -> Result<_, DbError> {
            Ok(db.query(&sql, [], |row| row.get::<_, Option<String>>(0))?)
        })
        .await
        .unwrap()
        .into_iter()
        .map(|value| value.unwrap_or_else(|| "none".into()))
        .collect()
}

/// Check that each device reads `expected` with `sql`, and close them.
async fn each_reads(devices: Vec<Device>, sql: &str, expected: &[&str]) {
    let mut shown = Vec::new();
    for device in &devices {
        shown.push(read(device.database(), sql).await);
        device.database().close().await.unwrap();
    }
    assert_eq!(shown, vec![expected.to_vec(); devices.len()]);
}

const TITLES: &str = "SELECT title FROM notes ORDER BY id";
const COLORS: &str = "SELECT color FROM notes ORDER BY id";

/// When Carol, on the old app, sends the edit that she makes over Ana's.
#[derive(Clone, Copy, PartialEq)]
enum Sent {
    BeforeTheRaise,
    AfterTheRaise,
}

/// Ben's app migrates. Then Ana's old app sends the edit `first`, and Carol's
/// old app reads it and makes the edit `second` over it. Ben raises, and Ana
/// and Carol update.
async fn an_old_edit_over_an_old_edit(
    breaking: Breaking,
    first: &str,
    second: &str,
    sent: Sent,
    title: &str,
) {
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let ben = update_app(&group, ben, new).await;
    edit(&ana, first).await;
    send(&ana).await;
    carol.read_forward().await;
    edit(&carol, second).await;
    if sent == Sent::BeforeTheRaise {
        send(&carol).await;
    }
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    each_reads(vec![ana, ben, carol], TITLES, &[title]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_old_edit_over_an_old_edit;
    // The converter leaves nothing of Ana's edit, and Carol's, which names it,
    // still sets the title.
    an_edit_over_one_the_converter_empties_counts_when_it_lands_before_the_raise(
        Breaking::DropColor,
        "UPDATE notes SET color='red'",
        "UPDATE notes SET color='blue',title='carol'",
        Sent::BeforeTheRaise,
        "carol"
    );
    an_edit_over_one_the_converter_empties_counts_when_it_lands_after_the_raise(
        Breaking::DropColor,
        "UPDATE notes SET color='red'",
        "UPDATE notes SET color='blue',title='carol'",
        Sent::AfterTheRaise,
        "carol"
    );
    // Carol's own device shows her late title in the form the others show.
    an_authors_device_shows_a_late_old_edit_converted(
        Breaking::Upper,
        "UPDATE notes SET title='ana'",
        "UPDATE notes SET title='carol'",
        Sent::AfterTheRaise,
        "CAROL"
    );
}

/// Ben's converter leaves nothing of Ana's old edit, and Ana's and Carol's old
/// apps both send a write that read it before Ben raises. Carol's old app then
/// edits over it: her edit counts, so Ben's device still knows Ana's edit.
#[tokio::test]
async fn an_edit_the_converter_empties_stays_known_until_the_raise() {
    let breaking = Breaking::DropColor;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "UPDATE notes SET color='red'").await;
    send(&ana).await;
    carol.read_forward().await;
    for (device, id) in [(&ana, "ana"), (&carol, "carol")] {
        edit(device, format!("INSERT INTO notes(id,title) VALUES('{id}','past red')")).await;
        send(device).await;
    }
    ben.read_forward().await;
    edit(&carol, "UPDATE notes SET color='blue',title='carol' WHERE id='note'").await;
    send(&carol).await;
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    each_reads(vec![ana, ben, carol], TITLES, &["past red", "past red", "carol"]).await;
}

/// Ana and Ben both migrate before either raises. Ana's migration replaces her
/// own old title, and Ben, whose copy still shows it converted, edits over it.
/// Ana's raise lands first, and Ben's title counts.
#[tokio::test]
async fn an_edit_over_what_another_devices_migration_replaced_counts() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking);
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "UPDATE notes SET title='ana'").await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    edit(&ben, "UPDATE notes SET title='ben'").await;
    raise(&ana).await;
    settle(&[&ben, &ana]).await;
    each_reads(vec![ana, ben], TITLES, &["ben"]).await;
}

/// Ben has migrated, and his copy leaves out the color 'green' that Ana's old
/// app sends, so he still sees 'red' and writes 'blue' over it. Ana had read
/// 'green' before she migrated, and her raise lands. Ben's 'blue' counts.
async fn an_edit_over_what_an_own_copy_still_shows(breaking: Breaking) {
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking);
    edit(&ana, "UPDATE notes SET color='red'").await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new).await;
    edit(&ana, "UPDATE notes SET color='green'").await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    assert_eq!(read(ben.database(), COLORS).await, ["red"]);
    edit(&ben, "UPDATE notes SET color='blue'").await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    settle(&[&ben, &ana]).await;
    each_reads(vec![ana, ben], COLORS, &["blue"]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_edit_over_what_an_own_copy_still_shows;
    an_edit_made_where_the_migration_dropped_a_late_write_counts(Breaking::DropOldWrites);
    an_edit_made_where_the_converter_left_a_late_color_out_counts(Breaking::LeaveLateColorsOut);
}

/// Ben deletes the note and makes it again offline, and then his app migrates.
/// The migration's write replaces the title he made, and stays the title's
/// setter once his own delete and insert have landed: his later edit counts.
#[tokio::test]
async fn a_note_made_again_before_a_migration_takes_a_later_edit() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking);
    edit(&ben, "DELETE FROM notes").await;
    edit(&ben, "INSERT INTO notes(id,title) VALUES('note','again')").await;
    let ben = update_app(&group, ben, new).await;
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    edit(&ben, "UPDATE notes SET title='ben'").await;
    settle(&[&ben, &ana]).await;
    each_reads(vec![ana, ben], TITLES, &["ben"]).await;
}

/// Ben edits on the old app and doesn't send. His app updates to version 3 and
/// then to version 5 with the edit still in its queue, so both migrations read
/// it, and his title goes through both. Ana loads his raise.
#[tokio::test]
async fn a_queued_old_edit_goes_through_each_migration_that_read_it() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking);
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    let ben = update_app(&group, ben, new.at(5)).await;
    send(&ben).await;
    raise(&ben).await;
    let ana = update_app(&group, ana, new.at(5)).await;
    settle(&[&ana, &ben]).await;
    each_reads(vec![ana, ben], TITLES, &["BEN."]).await;
}

/// Ben edits on the old app and doesn't send. His app updates to version 3 and
/// then to version 4, which adds a table, and Ana's raise to version 3 lands.
#[tokio::test]
async fn a_queued_old_edit_counts_after_an_addition_and_another_devices_raise() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking).raising_in_passes();
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    let ben = update_app(&group, ben, new.at(4)).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana]).await;
    let ana = update_app(&group, ana, new.at(4)).await;
    settle(&[&ana, &ben]).await;
    each_reads(vec![ana, ben], TITLES, &["BEN"]).await;
}

/// The same with Ben's own raise: his app takes the raise's snapshot at version
/// 3, and the raise's entry lands once he runs version 4.
#[tokio::test]
async fn a_queued_old_edit_counts_after_an_addition_and_its_own_devices_raise() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, _]) = three(breaking).await;
    let new = App::new(breaking).raising_in_passes();
    edit(&ben, "UPDATE notes SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    // Ben sends, and raises his private circle, before he can raise the store.
    ben.storage.set_faults(refuse_snapshots(&group, &ben, &[Audience::Store])).await;
    send(&ben).await;
    let later = std::time::UNIX_EPOCH + std::time::Duration::from_secs(3600);
    group.clock.set(later);
    refuse_a_raises_entry(&group, &ben).await;
    // This pass resumes the store's raise, and returns the refusal of its entry.
    let refused = ben.sync.pass().await;
    assert!(
        matches!(
            refused,
            Err(SyncError::Storage(StorageError::Provider {
                failure: StorageFailure::ProviderUnavailable,
                ..
            }))
        ),
        "{refused:?}"
    );
    ben.storage.set_faults(Faults::none()).await;
    let history = ben.history().await;
    assert!(history.announcements.values().any(|announcement| {
        announcement.snapshot.audience == Audience::Store && announcement.breaking_version == 3
    }));
    assert!(history.state.reached(&Audience::Store) < 3);
    group.clock.set(later + std::time::Duration::from_secs(3600));
    let ben = update_app(&group, ben, new.at(4)).await;
    let ana = update_app(&group, ana, new.at(4)).await;
    settle(&[&ben, &ana]).await;
    each_reads(vec![ana, ben], TITLES, &["BEN"]).await;
}

/// The version of the store's snapshot that the floor names.
#[derive(Clone, Copy, PartialEq)]
enum Floor {
    /// The breaking one, which a raise brought the store to.
    PastTheRaise,
    /// The one before it, so that the returning device rebuilds the store.
    BelowTheDevice,
}

/// Ana's laptop edits on the old app and doesn't send, and its app migrates.
/// While it is away, her phone writes a floor above the slots that the laptop
/// has read. The laptop loads the floor's snapshots, which ends its own states,
/// and its edit goes out as a late one: its title counts, in the new form.
async fn a_queued_old_edit_counts_after_a_floor(floor: Floor) {
    let breaking = Breaking::Upper;
    let (group, [mut ana, mut ben, mut carol]) = three(breaking).await;
    let new = App::new(breaking);
    let laptop = newcomer(&group, &ana, App::old(breaking)).await;
    for device in [&ana, &ben, &carol] {
        device.sync.pass().await.unwrap();
    }
    edit(&laptop, "UPDATE notes SET title='laptop'").await;
    let laptop = update_app(&group, laptop, new).await;
    let applied = laptop.database().applied_slot().await.unwrap();
    if floor == Floor::PastTheRaise {
        ana = update_app(&group, ana, new).await;
        ben = update_app(&group, ben, new).await;
        carol = update_app(&group, carol, new).await;
        settle(&[&ana, &ben, &carol]).await;
    }
    edit(&ana, "UPDATE notes SET color='red'").await;
    settle(&[&ana, &ben, &carol]).await;
    for device in [&ana, &ben, &carol] {
        let circle = coven_sync::test_support::group::private_circle(device).await;
        device.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    let grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
    group.clock.set(std::time::UNIX_EPOCH + grace);
    ana.sync.pass().await.unwrap();
    assert!(ana.stored_floor().await.header.first.get() > applied + 1);

    laptop.read_forward().await;
    let waits = laptop.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waits.contains_key(&Audience::Store), floor == Floor::BelowTheDevice);
    settle(&[&laptop]).await;
    if floor == Floor::BelowTheDevice {
        ana = update_app(&group, ana, new).await;
        ben = update_app(&group, ben, new).await;
        carol = update_app(&group, carol, new).await;
    }
    settle(&[&ana, &ben, &carol, &laptop]).await;
    for device in [&ana, &laptop] {
        assert_eq!(read(device.database(), COLORS).await, ["red"]);
    }
    each_reads(vec![ana, ben, carol, laptop], TITLES, &["LAPTOP"]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_queued_old_edit_counts_after_a_floor;
    a_queued_old_edit_counts_after_a_floor_past_the_raise(Floor::PastTheRaise);
    a_queued_old_edit_counts_after_a_floor_below_its_devices_version(Floor::BelowTheDevice);
}

/// Let `device`'s next raise announce its snapshot in the next slot, and refuse
/// the entry it claims after that.
async fn refuse_a_raises_entry(group: &Group, device: &Device) {
    let entry = device.database().applied_slot().await.unwrap() + 2;
    let path = ObjectPath::slot(group.store, entry.try_into().unwrap());
    let failure = (StorageFailure::ProviderUnavailable, 503);
    device
        .storage
        .set_faults(Faults { create_failures: [(path, failure)].into(), ..Faults::none() })
        .await;
}

const PIN: &str = "00000000-0000-4000-8000-000000000001";

/// Ana makes a circle with a pin titled 'FIRST' in it, and adds `members`,
/// who read it.
async fn circle(ana: &Device, members: &[&Device]) -> CircleId {
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    edit(ana, format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','FIRST')"))
        .await;
    send(ana).await;
    for member in members {
        add(ana, member, garden).await;
        member.sync.pass().await.unwrap();
    }
    garden
}

/// Ana adds `member` to `garden`.
async fn add(ana: &Device, member: &Device, garden: CircleId) {
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember {
            circle: garden,
            member: member.identity.member(),
        })
        .await
        .unwrap();
}

const PINS: &str = "SELECT title FROM pins ORDER BY id";

/// Ben edits a note and a pin in one write on the old app and doesn't send it.
/// Ana's app, whose member isn't in the circle, raises the store alone. Ben's
/// app updates, and both parts of his write count, in the new form.
#[tokio::test]
async fn both_parts_of_a_queued_old_edit_count_when_another_device_raised_one() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let garden = circle(&ben, &[&carol]).await;
    edit(&ben, "UPDATE notes SET title='ben'; UPDATE pins SET title='ben'").await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    let ben = update_app(&group, ben, new).await;
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    let state = ben.database().store_state().await.unwrap();
    assert_eq!(state.schema[&Audience::Store].snapshot.device, ana.device_id());
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device_id());
    for device in [&ben, &carol] {
        assert_eq!(read(device.database(), PINS).await, ["BEN"]);
    }
    each_reads(vec![ana, ben, carol], TITLES, &["BEN"]).await;
}

/// Ben's old app edits a pin and doesn't send it. His app migrates, and Ana
/// deletes the circle before he raises it. His write lands and changes no row.
/// The devices go on editing the store, and each forgets an edit that another
/// replaced once every device has read past it.
#[tokio::test]
async fn a_circle_deleted_before_its_raise_stops_nothing() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking).raising_in_passes();
    let garden = circle(&ana, &[&ben]).await;
    edit(&ben, "UPDATE pins SET title='ben'").await;
    let ben = update_app(&group, ben, new).await;
    ana.sync.operations().administer(StoreChange::DeleteCircle { circle: garden }).await.unwrap();
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&ana, &ben, &carol]).await;
    let mut titles = Vec::new();
    for (device, title) in
        [(&ana, "ana"), (&ben, "ben"), (&carol, "carol"), (&ana, "again"), (&ben, "last")]
    {
        titles.push(edit(device, format!("UPDATE notes SET title='{title}'")).await.position);
        settle(&[&ana, &ben, &carol]).await;
    }
    for device in [&ana, &ben, &carol] {
        assert!(read(device.database(), PINS).await.is_empty());
        let kept = kept_writes(device).await;
        // Each device's last edit had read the slot where Ben's first edit
        // replaced Ana's. Only Ben's last one had read past Ana's second.
        assert!(!kept.contains(&titles[0]), "{kept:?}");
        assert!(kept.contains(&titles[3]), "{kept:?}");
    }
    each_reads(vec![ana, ben, carol], TITLES, &["last"]).await;
}

/// Ben's app runs a breaking migration and an addition in one update, and he
/// edits the title that his migration set. Ana's app runs the breaking one
/// alone, and her raise lands first. No history holds what Ben's migration set,
/// so each device drops his edit of it.
#[tokio::test]
async fn an_edit_over_an_unpublished_migration_is_lost_on_every_device() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, carol]) = three(breaking).await;
    edit(&ana, "UPDATE notes SET title='ana'").await;
    settle(&[&ana, &ben, &carol]).await;
    let ben = update_app(&group, ben, App::new(breaking).at(4)).await;
    let title = edit(&ben, "UPDATE notes SET title='ben'").await.position;
    let ana = update_app(&group, ana, App::new(breaking)).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    ben.sync.pass().await.unwrap();
    let ana = update_app(&group, ana, App::new(breaking).at(4)).await;
    let carol = update_app(&group, carol, App::new(breaking).at(4)).await;
    settle(&[&ben, &ana, &carol]).await;
    for device in [&ana, &ben, &carol] {
        let lost = device.database().lost_values().await.unwrap();
        let sources: Vec<_> = lost.iter().map(|lost| &lost.replaced_by).collect();
        assert!(
            matches!(
                sources[..],
                [coven_database::Replacement::DataDependency { write, .. }] if *write == title
            ),
            "{lost:?}"
        );
    }
    each_reads(vec![ana, ben, carol], TITLES, &["ANA"]).await;
}

/// Ben's app migrates while a circle has no rows. Ana's old app then adds a pin
/// there and sets its color, which his converter leaves nothing of. Her next
/// edit over the color counts once he has raised the circle.
#[tokio::test]
async fn an_edit_in_a_circle_that_was_empty_at_the_migration_counts() {
    let breaking = Breaking::DropColor;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    add(&ana, &ben, garden).await;
    ben.sync.pass().await.unwrap();
    let ben = update_app(&group, ben, new).await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','FIRST')");
    for sql in [pin.as_str(), "UPDATE pins SET color='red'"] {
        edit(&ana, sql).await;
        send(&ana).await;
        ben.read_forward().await;
    }
    edit(&ana, "UPDATE pins SET color='blue',title='ana'").await;
    send(&ana).await;
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    carol.database().close().await.unwrap();
    each_reads(vec![ana, ben], PINS, &["ana"]).await;
}

/// How a circle ends for Ben before his app updates.
#[derive(Clone, Copy)]
enum Gone {
    Deleted,
    AnaRemovedBen,
}

/// Ben's old app edits a note's and a pin's color in one write and doesn't send
/// it. The circle ends for him, and his app then drops the colors and sends the
/// write. Its edit of the note's title counts on each device.
async fn a_queued_old_edit_of_a_circle_that_ended_before_the_update_counts(gone: Gone) {
    let breaking = Breaking::DropColor;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let garden = circle(&ana, &[&ben]).await;
    let sql = "UPDATE notes SET title='ben',color='red'; UPDATE pins SET color='red'";
    edit(&ben, sql).await;
    match gone {
        Gone::Deleted => {
            let delete = StoreChange::DeleteCircle { circle: garden };
            ana.sync.operations().administer(delete).await.unwrap();
        }
        Gone::AnaRemovedBen => {
            ana.sync.keys().remove_circle_member(garden, ben.identity.member()).await.unwrap();
        }
    }
    ben.read_forward().await;
    let mut devices = Vec::new();
    for device in [ben, ana, carol] {
        devices.push(update_app(&group, device, App::new(breaking)).await);
    }
    settle(&devices.iter().collect::<Vec<_>>()).await;
    each_reads(devices, TITLES, &["ben"]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_queued_old_edit_of_a_circle_that_ended_before_the_update_counts;
    a_queued_old_edit_of_a_circle_deleted_before_the_update_counts(Gone::Deleted);
    a_queued_old_edit_of_a_circle_its_author_left_before_the_update_counts(Gone::AnaRemovedBen);
}

/// The writes that `device` keeps a record of in the store.
async fn kept_writes(device: &Device) -> std::collections::BTreeSet<coven_merge::WriteId> {
    let id = snapshots::id(Audience::Store);
    let (_, records) = snapshots::decode(&snapshots::capture(device.database(), id).await);
    let parts = records.into_iter().filter_map(|record| match record {
        SnapshotRecord::Authored(AuthoredRecord::Part(part)) => Some(part.header.position),
        _ => None,
    });
    parts.collect()
}

/// Ben, whose app is new, is added to a circle and waits to rebuild it. Before
/// his marker for the rebuild lands, Ana's old app sends a pin's color, which
/// the converter leaves nothing of, and Carol's old app reads it and edits the
/// color and the title over it. Ben's rebuild reads Ana's color, his raise
/// lands, and Carol's title counts.
#[tokio::test]
async fn an_edit_over_one_a_rebuilds_converter_empties_counts() {
    let breaking = Breaking::DropColor;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let garden = circle(&ana, &[&carol]).await;
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    let ben = update_app(&group, ben, new).await;
    add(&ana, &ben, garden).await;
    let next = ana.database().applied_slot().await.unwrap() + 1;
    let offline = (next..next + 4).map(|slot| {
        let path = ObjectPath::slot(group.store, slot.try_into().unwrap());
        (path, (StorageFailure::Network, 503))
    });
    ben.storage.set_faults(Faults { create_failures: offline.collect(), ..Faults::none() }).await;
    let sent = ben.sync.pass().await;
    assert!(sent.is_err(), "{sent:?}");
    ben.storage.set_faults(Faults::none()).await;
    let rebuilds = ben.database().rebuilds_waiting().await.unwrap();
    assert!(rebuilds.contains_key(&Audience::Circle(garden)));
    edit(&ana, "UPDATE pins SET color='red'").await;
    send(&ana).await;
    carol.read_forward().await;
    edit(&carol, "UPDATE pins SET color='blue',title='carol'").await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(3600));
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    each_reads(vec![ana, ben, carol], PINS, &["carol"]).await;
}

/// Ana's app migrates and takes the snapshot of her raise. Carol's old app then
/// sends a note's color, which the converter leaves out, and the raise lands.
/// Ben, who joins on the new app, starts from Ana's snapshot, whose rows show
/// the older color, and writes over it. His color counts on each device.
#[tokio::test]
async fn an_edit_of_a_device_that_joins_at_the_raise_counts() {
    let breaking = Breaking::LeaveLateColorsOut;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    edit(&ana, "UPDATE notes SET color='red'").await;
    send(&ana).await;
    for device in [&ben, &carol] {
        device.sync.pass().await.unwrap();
    }
    // Carol's write lands above Ana's marker, which her old app can't read.
    edit(&carol, "UPDATE notes SET color='green'").await;
    let ana = update_app(&group, ana, new).await;
    ana.sync.pass().await.unwrap();
    for capture in ana.database().raise_captures().await.unwrap() {
        if capture.audience != Audience::Store {
            ana.sync.operations().raise_schema(capture.audience, capture.version).await.unwrap();
        }
    }
    refuse_a_raises_entry(&group, &ana).await;
    let refused = ana.sync.operations().raise_schema(Audience::Store, 3).await;
    assert!(refused.is_err(), "{refused:?}");
    ana.storage.set_faults(Faults::none()).await;
    let carol = update_app(&group, carol, new).await;
    carol.sync.pass().await.unwrap();
    let operation = ana.database().operations().await.unwrap()[0].id;
    ana.retry_pending_operation(operation).await.unwrap();
    raise(&ana).await;
    ben.database().close().await.unwrap();
    let laptop = newcomer(&group, &ana, new).await;
    assert_eq!(read(laptop.database(), COLORS).await, ["red"]);
    edit(&laptop, "UPDATE notes SET color='blue'").await;
    settle(&[&laptop, &carol, &ana]).await;
    each_reads(vec![ana, carol, laptop], COLORS, &["blue"]).await;
}

/// A second device of `ana`'s member, which runs `app` and has loaded the store.
async fn newcomer(group: &Group, ana: &Device, app: App) -> Device {
    let (temp, _) = group.directory();
    let app = App { installs: Installs::Join, ..app };
    let laptop = open(group, temp, ana.identity.clone(), app).await;
    laptop
        .sync
        .operations()
        .administer(StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None })
        .await
        .unwrap();
    laptop.sync.pass().await.unwrap();
    laptop
}

/// Ben's old app prepares a circle, and its entry doesn't land until his app
/// has migrated, so the circle starts in his own state. Carol's old app sends a
/// pin's color, which his converter leaves nothing of, and then edits the color
/// and the title over it. Ben raises the circle, and her title counts.
#[tokio::test]
async fn an_edit_in_a_circle_prepared_before_the_update_counts() {
    let breaking = Breaking::DropColor;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let entry = ben.database().applied_slot().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, entry.try_into().unwrap());
    let failure = (StorageFailure::ProviderUnavailable, 503);
    ben.storage
        .set_faults(Faults { create_failures: [(path, failure)].into(), ..Faults::none() })
        .await;
    let refused = ben.invites().create_circle("Garden".into()).await;
    assert!(refused.is_err(), "{refused:?}");
    ben.storage.set_faults(Faults::none()).await;
    let ben = update_app(&group, ben, new).await;
    let operation = ben.database().operations().await.unwrap()[0].id;
    ben.retry_pending_operation(operation).await.unwrap();
    let state = ben.database().store_state().await.unwrap();
    let (garden, made) = state.circles.iter().find(|(_, circle)| circle.name == "Garden").unwrap();
    assert!(made.base < 3);
    add(&ben, &carol, *garden).await;
    carol.read_forward().await;
    let pin = format!("INSERT INTO pins(id,audience,title) VALUES('{PIN}','{garden}','FIRST')");
    for sql in [&pin, "UPDATE pins SET color='red'", "UPDATE pins SET color='blue',title='carol'"] {
        edit(&carol, sql).await;
        send(&carol).await;
        // Carol's old app can't read past Ben's marker, so he doesn't send yet.
        ben.read_forward().await;
    }
    ben.sync.pass().await.unwrap();
    raise(&ben).await;
    let ana = update_app(&group, ana, new).await;
    let carol = update_app(&group, carol, new).await;
    settle(&[&carol, &ana, &ben]).await;
    ana.database().close().await.unwrap();
    each_reads(vec![ben, carol], PINS, &["carol"]).await;
}

/// Ana raises the store to version 3 and then to version 5, and edits the
/// title before each. Carol stays away on the old app, and last edits the title
/// that she still sees. She updates to version 5, and her title counts, so
/// neither raise let go of what her edit names.
#[tokio::test]
async fn an_old_edit_counts_after_two_raises() {
    let breaking = Breaking::Upper;
    let (group, [ana, ben, carol]) = three(breaking).await;
    let new = App::new(breaking);
    let mut updated = ana;
    for (title, version) in [("ana", 3), ("again", 5)] {
        edit(&updated, format!("UPDATE notes SET title='{title}'")).await;
        send(&updated).await;
        updated = update_app(&group, updated, new.at(version)).await;
        updated.sync.pass().await.unwrap();
        raise(&updated).await;
    }
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(3600));
    edit(&carol, "UPDATE notes SET title='carol'").await;
    let ben = update_app(&group, ben, new.at(5)).await;
    let carol = update_app(&group, carol, new.at(5)).await;
    settle(&[&carol, &updated, &ben]).await;
    each_reads(vec![updated, ben, carol], TITLES, &["CAROL."]).await;
}
