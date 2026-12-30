//! Devices whose apps update to a newer schema while others run the older one
//! (§18.3).
use super::group::{Device, Group};
use coven_database::{
    operation_kind, DatabaseBuilder, DbError, Joining, JoiningWrite, Migration, Namespace,
    OldWrites, Provenance, RowIdentity, StoreDatabase, SyncedTable,
};
use coven_format::write::WriteHeader;
use coven_foundation::{files::StoreDirectories, task::HeardBugs};
use coven_sync_retention::Retention;
use coven_sync_sequence::test_support::MadeStores;
use std::{collections::BTreeSet, sync::Arc};

/// What raises an audience that the app's migration changed.
#[derive(Clone, Copy, PartialEq)]
pub enum Raises {
    /// The test, with [`raise`], at the time it chooses.
    ByTheTest,
    /// The device's passes.
    InPasses,
}

/// What the app opens.
#[derive(Clone, Copy, PartialEq)]
pub enum Installs {
    /// An installation that is in the store.
    Update,
    /// A new installation, which loads the store next.
    Join,
}

/// The tables that the devices of a new [`Group`] sync.
pub fn group_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::SharedKey),
        SyncedTable::new("pins", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}

/// The migration that the devices of a new [`Group`] ran.
pub fn group_migration() -> Migration {
    Migration::addition(
        1,
        "notes",
        "CREATE TABLE notes(id TEXT PRIMARY KEY NOT NULL,title TEXT NOT NULL);
         CREATE TABLE pins(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
           title TEXT NOT NULL);
         CREATE TABLE deeds(id TEXT PRIMARY KEY NOT NULL,audience TEXT NOT NULL,
           title TEXT NOT NULL)",
    )
}

/// An app's joining write (§13.2).
pub type JoiningFunction = fn(&JoiningWrite<'_>, &Joining) -> Result<(), DbError>;

/// The app that a device runs.
pub struct App {
    /// The tables that it syncs.
    pub tables: Vec<SyncedTable>,
    /// Its migrations.
    pub migrations: Vec<Migration>,
    /// What raises the audiences that they change.
    pub raises: Raises,
    /// What it opens.
    pub installs: Installs,
    /// The joining write it registers.
    pub joining: Option<JoiningFunction>,
}

/// A converter that runs `change` on each row change of a late old write.
pub fn convert(
    change: impl Fn(&mut coven_database::RowChange) + Send + Sync + 'static,
) -> OldWrites {
    OldWrites::Convert(Arc::new(move |row| {
        change(row);
        Ok(())
    }))
}

/// The namespace of the files that an app's tables reference.
pub const FILES: &str = "files";

/// Open the installation in `temp` with `app`.
pub async fn open(
    group: &Group,
    temp: tempfile::TempDir,
    identity: coven_crypto::MemberIdentity,
    app: impl Into<App>,
) -> Device {
    let app = app.into();
    let directory =
        StoreDirectories::new(temp.path().into(), HeardBugs::shared()).store_dir(&group.store);
    let mut database = DatabaseBuilder::new(directory, coven_database::test_utils::BUILD)
        .sync_functions(coven_sync_base::sync_functions())
        .pending_records::<coven_sync_base::PendingRecord>()
        .synced_tables(app.tables)
        .namespaces(vec![Namespace::new(FILES, Provenance::AppProvided, 1 << 20)])
        .migrations(app.migrations);
    if app.raises == Raises::InPasses {
        database = database.migration_operation(Retention::migration_operation);
    }
    if app.installs == Installs::Join {
        database = database.loading_store();
    }
    if let Some(joining) = app.joining {
        database = database.joining_write(joining);
    }
    let database = database.open().await.unwrap();
    group
        .attach(temp, identity, Some(group.ring.clone()), group.storage.for_device(), database)
        .await
}

/// Close `device` and open it again with `app`.
pub async fn update_app(group: &Group, device: Device, app: impl Into<App>) -> Device {
    device.database().close().await.unwrap();
    open(group, device._temp, device.identity, app).await
}

/// Run `sql` as one write of `device`'s app, and give the header of the write
/// that waits for it.
pub async fn edit(device: &Device, sql: impl Into<String>) -> WriteHeader {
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
pub async fn waiting(device: &Device) -> Vec<WriteHeader> {
    let frames = device.database().waiting_snapshot_headers().await.unwrap();
    frames.into_iter().map(|frame| frame.header).collect()
}

/// Send each write that `device` can send.
pub async fn send(device: &Device) {
    device.sync.pass().await.unwrap();
    assert!(waiting(device).await.is_empty());
}

/// Raise each audience that `device` still has to raise and has sent the
/// migration's write for, unless its passes do or the raise waits. Another
/// device's raise, which a raise reads first, leaves less to raise.
pub async fn raise(device: &Device) {
    let operations = device.database().operations().await.unwrap();
    if operations.iter().any(|operation| operation.kind == operation_kind::SCHEMA_RAISE) {
        return;
    }
    for capture in device.database().raise_captures().await.unwrap() {
        let left = device.database().raise_captures().await.unwrap();
        if device.database().raise_waits(capture.audience.clone()).await.unwrap() {
            continue;
        }
        let unsent = waiting(device).await;
        if left.iter().any(|left| left.audience == capture.audience)
            && unsent.iter().all(|header| header.position > capture.through)
        {
            let operations = device.sync.operations();
            operations.raise_schema(capture.audience, capture.version).await.unwrap();
        }
    }
}

/// Run passes and raises on `devices` until each has sent its writes, raised
/// what it had to, rebuilt what waited and read the others' slots.
pub async fn settle(devices: &[&Device]) {
    for _ in 0..8 {
        for device in devices {
            device.sync.pass().await.unwrap();
            raise(device).await;
        }
        if settled(devices).await {
            return;
        }
    }
    panic!("eight rounds of passes left something to send, rebuild, raise or read");
}

/// Whether no device has a write to send, a rebuild to run or an audience to raise,
/// and each has applied the same slots. A rebuild whose migration can't run is not
/// one to run.
async fn settled(devices: &[&Device]) -> bool {
    let mut slots = BTreeSet::new();
    for device in devices {
        let database = device.database();
        if !waiting(device).await.is_empty() || !database.raise_captures().await.unwrap().is_empty()
        {
            return false;
        }
        if database.rebuilds_waiting().await.unwrap().values().any(|wait| wait.failed.is_none()) {
            return false;
        }
        slots.insert(database.applied_slot().await.unwrap());
    }
    slots.len() == 1
}

/// The breaking versions that the store was raised to in the slots that `device`
/// has read.
pub async fn raises_of_the_store(device: &Device) -> Vec<u32> {
    let history = device.history().await;
    let raises = history.boundaries.iter().filter_map(|coverage| match &coverage.boundary {
        coven_database::Boundary::SchemaChange(raise)
            if raise.snapshot.audience == coven_merge::Audience::Store =>
        {
            Some(raise.number)
        }
        _ => None,
    });
    raises.collect()
}

/// `N` devices in `group`, a new one, each on `app`: Ana's, who creates the store,
/// then those of the admins she admits. They start as `made` keeps them: the first
/// call makes that state, and `begin` runs on its devices before they close.
pub async fn updated<const N: usize, A: Into<App>>(
    made: &MadeStores,
    group: &Group,
    app: impl Fn() -> A,
    begin: impl AsyncFnOnce([&Device; N]),
) -> [Device; N] {
    let app = &app;
    let (copied, ()) = made
        .copy_into::<N, _>(group, |storage| async move {
            let group = Group::on(storage);
            let mut devices = Vec::with_capacity(N);
            for number in 1..=N {
                let device = group.device(number.try_into().unwrap()).await;
                match devices.first() {
                    None => group.create(&device).await,
                    Some(ana) => group.admit(ana, &device).await,
                }
                devices.push(device);
            }
            let mut opened = Vec::with_capacity(N);
            for device in devices {
                opened.push(update_app(&group, device, app()).await);
            }
            let devices: [Device; N] = opened.try_into().ok().unwrap();
            begin(devices.each_ref()).await;
            group.made(devices.each_ref().map(|device| &**device), ()).await
        })
        .await;
    let mut devices = Vec::with_capacity(N);
    for copied in copied {
        devices.push(open(group, copied.temp, copied.identity, app()).await);
    }
    devices.try_into().ok().unwrap()
}

/// The one column that `sql` reads, with NULL as "none".
pub async fn read(database: &StoreDatabase, sql: impl Into<String>) -> Vec<String> {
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
pub async fn each_reads(devices: Vec<Device>, sql: &str, expected: &[&str]) {
    let mut shown = Vec::new();
    for device in &devices {
        shown.push(read(device.database(), sql).await);
        device.database().close().await.unwrap();
    }
    assert_eq!(shown, vec![expected.to_vec(); devices.len()]);
}
