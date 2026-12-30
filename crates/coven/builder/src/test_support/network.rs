//! A network of devices on one in-memory store and one held clock, as
//! multi-device tests run them.
use super::*;
use coven_foundation::clock::FixedClock;
use coven_foundation::clock::PollingClock;
use coven_foundation::id_source::SequentialIds;
use coven_storage::test_utils::MemoryStorage;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

mod made;

pub use made::{MadeNetwork, MadeOnEachProvider};

/// A device whose store is open: its installation and the store's handle.
pub struct Device {
    pub installation: DeviceInstallation,
    pub handle: CovenHandle,
}

impl std::ops::Deref for Device {
    type Target = DeviceInstallation;

    fn deref(&self) -> &DeviceInstallation {
        &self.installation
    }
}

impl Device {
    /// Stop sync, which returns once the active pass has finished, this
    /// connection's transfers have stopped and the provider's client is
    /// released (E5).
    /// Then no pass or upload runs until sync starts again.
    pub async fn stop_sync(&self) {
        self.connector.stop(&self.handle).await;
    }

    /// Close the store, as quitting the app does.
    pub async fn close(self) -> DeviceInstallation {
        self.handle.close().await.unwrap();
        self.installation
    }
}

/// What a device keeps whether its store is open or closed.
pub struct DeviceInstallation {
    pub app: Coven,
    pub store: StoreId,
    pub storage: Arc<MemoryStorage>,
    /// The device's connector over `storage`, across reopening.
    pub connector: Arc<Connector>,
}

/// Stop `handle`'s sync in a task of its own, for a test that lets the pass
/// or transfer stopping waits for go on meanwhile.
pub fn stopping(handle: &CovenHandle) -> tokio::task::JoinHandle<Result<(), SyncError>> {
    let handle = handle.clone();
    tokio::spawn(async move { handle.stop_sync().await })
}

/// A creating write, boxed.
type Creating = dyn FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send;

pub struct Network {
    root: tempfile::TempDir,
    pub clock: Arc<FixedClock>,
    /// Every device's clock: the fixed clock, its waits held from the
    /// start, so a backoff or cooldown ends only as the test moves the
    /// clock or asks for a pass.
    pub polling: Arc<PollingClock>,
    /// Where the test's own moves have put the clock: a second for each
    /// pass it asked for, and the waits it ended.
    moved_to: std::sync::Mutex<std::time::SystemTime>,
    ids: Arc<SequentialIds>,
    /// The synced tables and migrations every device opens with.
    schema: (Vec<SyncedTable>, Vec<Migration>),
    pub devices: Vec<Device>,
    sign_in: Option<SignIn>,
}
fn tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("parents", RowIdentity::SharedKey),
        SyncedTable::new("children", RowIdentity::SharedKey),
        SyncedTable::new("circle_notes", RowIdentity::IndependentUuid).audience_column("audience"),
    ]
}
pub fn migrations() -> Vec<Migration> {
    vec![Migration::addition(1, "records", "
        CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY, label TEXT NOT NULL UNIQUE, value INTEGER NOT NULL);
        CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY, parent TEXT NOT NULL REFERENCES parents(id) ON DELETE CASCADE, value INTEGER NOT NULL);
        CREATE TABLE circle_notes(id TEXT NOT NULL PRIMARY KEY, value INTEGER NOT NULL, audience TEXT NOT NULL);
    ")]
}

impl Network {
    /// A copy of the network of `count` settled devices, each a person of its
    /// own: the process makes the networks of one and two devices once, and a
    /// larger one joins the rest to its copy.
    pub async fn new(count: usize) -> Self {
        static ONE: MadeNetwork = MadeNetwork::new();
        static TWO: MadeNetwork = MadeNetwork::new();
        if count == 1 {
            return ONE.copy(|| async { (Self::settled(1).await, ()) }).await.0;
        }
        let (mut network, ()) = TWO.copy(|| async { (Self::settled(2).await, ()) }).await;
        if count > 2 {
            for device in 2..count {
                network.join_as(device, MemberRole::Member).await;
            }
            network.quiet().await;
        }
        network
    }

    /// A network of `count` settled devices that joined in this test.
    pub async fn settled(count: usize) -> Self {
        let mut network = Self::with_schema(CloudProvider::S3, tables(), migrations()).await;
        for device in 1..count {
            network.join_as(device, MemberRole::Member).await;
        }
        network.quiet().await;
        network
    }

    pub async fn with_schema(
        provider: CloudProvider,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
    ) -> Self {
        Self::started(provider, tables, migrations, None).await
    }

    /// A network whose first device made its store with `circles` and the
    /// creating write `creating` (§10.3).
    pub async fn with_creation<F>(
        provider: CloudProvider,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
        circles: &[&str],
        creating: F,
    ) -> Self
    where
        F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static,
    {
        let circles = circles.iter().map(|circle| (*circle).to_owned()).collect();
        Self::started(provider, tables, migrations, Some((circles, Box::new(creating)))).await
    }

    async fn started(
        provider: CloudProvider,
        tables: Vec<SyncedTable>,
        migrations: Vec<Migration>,
        creation: Option<(Vec<String>, Box<Creating>)>,
    ) -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)));
        let sign_in = match provider.signs_in_with_oauth() {
            true => Some(SignIn::new().await),
            false => None,
        };
        let mut network = Self::with_no_devices(clock.clone(), (tables, migrations), sign_in);
        let app = network.app(0);
        let directory = match creation {
            None => closed_store(&app).await,
            Some((circles, creating)) => {
                let circles: Vec<&str> = circles.iter().map(String::as_str).collect();
                let created = app
                    .builder()
                    .id_source(network.ids.clone())
                    .synced_tables(network.schema.0.clone())
                    .migrations(network.schema.1.clone())
                    .create_store(
                        "Household",
                        "Test device",
                        "Ana",
                        |_| "Private".into(),
                        &circles,
                        creating,
                    )
                    .await
                    .unwrap();
                let directory = app.store_dir(&created.store_id());
                created.close().await.unwrap();
                directory
            }
        };
        let storage = memory_storage(provider, clock);
        let connector = Connector::new(storage.clone());
        let mut builder = network.builder(&app, connector.clone());
        if let Some(access) = storage.config().oauth_access() {
            builder.authenticate(access).await.unwrap();
        }
        let handle = builder.open(directory.id(), |_| ()).await.unwrap();

        match provider {
            CloudProvider::S3 => handle
                .setup_s3_storage(
                    storage.config(),
                    "owner-key".into(),
                    SecretText::new("secret".into()),
                    |_| {},
                )
                .await
                .unwrap(),
            CloudProvider::CloudKit => {
                handle.setup_cloudkit_storage("container", |_| {}).await.unwrap()
            }
            _ => handle.setup_oauth_storage(storage.config(), |_| {}).await.unwrap(),
        };
        network.devices.push(Device {
            installation: DeviceInstallation { app, store: directory.id(), storage, connector },
            handle,
        });
        network.sync(0).await;
        network
    }

    /// A network no device has joined, on `clock`, every wait held.
    fn with_no_devices(
        clock: Arc<FixedClock>,
        schema: (Vec<SyncedTable>, Vec<Migration>),
        sign_in: Option<SignIn>,
    ) -> Self {
        let polling = Arc::new(PollingClock::new(clock.clone()));
        polling.hold_waits();
        Self {
            root: tempfile::tempdir().unwrap(),
            moved_to: std::sync::Mutex::new(clock.now()),
            clock,
            polling,
            ids: Arc::new(SequentialIds::new()),
            schema,
            devices: Vec::new(),
            sign_in,
        }
    }

    /// The new installation of device `index`.
    fn app(&self, index: usize) -> Coven {
        let folder = self.root.path().join(index.to_string());
        std::fs::create_dir(&folder).unwrap();
        Coven::in_memory(folder)
    }

    /// The builder of this network's app on the installation `app`, connecting
    /// through `connector`.
    fn builder(&self, app: &Coven, connector: Arc<Connector>) -> CovenBuilder {
        let builder = app
            .builder()
            .synced_tables(self.schema.0.clone())
            .namespaces(file_network::namespaces())
            .migrations(self.schema.1.clone())
            .clock(self.polling.clone())
            .id_source(self.ids.clone())
            .storage_connector(connector);
        match &self.sign_in {
            Some(sign_in) => sign_in.configure(builder),
            None => builder,
        }
    }

    /// Join device `index` as a new person with `role`, through an invite
    /// approved by device 0.
    pub async fn join_as(&mut self, index: usize, role: MemberRole) {
        let joined = self.try_join_as(index, role).await;
        assert!(joined.is_ok(), "{:?}", joined.err());
    }
    /// Join device `index` with new keys for `member`, through an invite from
    /// `add_device_for` approved by device 0.
    pub async fn join_for(&mut self, index: usize, member: MemberId) {
        let invite = device_invite(
            &self.devices[0].handle,
            member,
            self.s3_access(index),
            InviteLifetime::SevenDays,
        )
        .await;
        let joined = self.join_through(index, invite).await;
        assert!(joined.is_ok(), "{:?}", joined.err());
    }
    /// Join device `index` as `join_as` does, returning what the join returned:
    /// the device joins the network only when it opened.
    pub async fn try_join_as(
        &mut self,
        index: usize,
        role: MemberRole,
    ) -> Result<(), BootstrapError> {
        let invite =
            invite(&self.devices[0].handle, role, self.s3_access(index), InviteLifetime::SevenDays)
                .await;
        self.join_through(index, invite).await
    }
    fn s3_access(&self, index: usize) -> InviteAccess {
        InviteAccess::S3AccessKey {
            access_key_id: format!("member-{index}"),
            secret_access_key: SecretText::new("secret".into()),
        }
    }
    async fn join_through(&mut self, index: usize, invite: Invite) -> Result<(), BootstrapError> {
        let owner = &self.devices[0].handle;
        // Device 0's invite looks for the join's request and the join checks
        // for its approval, each backing off between looks, on held waits:
        // device 0 reads the request in the pass asked for once the join
        // waits, and a held check runs the check that finds the approval.
        let app = self.app(index);
        let storage = Arc::new(self.devices[0].storage.for_device());
        let connector = Connector::new(storage.clone());
        let control = JoinControl::new();
        let name = format!("Device {index}");
        let (waiting, mut waits) = tokio::sync::watch::channel(false);
        let joining = join_with_invite(
            self.builder(&app, connector.clone()),
            invite.shown_code(),
            carol_joins(invite.shown_code()),
            CIRCLE,
            &name,
            |status| {
                if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                    waiting.send_replace(true);
                }
            },
            &control,
        );
        // The ask outlasts the response, until the join returns.
        let mut often = None;
        let (handle, ()) = join_with_response(joining, async {
            waits.wait_for(|waiting| *waiting).await.unwrap();
            self.pass(0).await;
            let request = next_join_request(owner).await;
            approve(owner, &request).await;
            often = Some(control.check_often(Duration::ZERO));
        })
        .await;
        let handle = handle?.expect("an approved join opens");
        let store = decode_code_info(invite.shown_code()).unwrap().metadata().store_id;
        handle.start_sync().await.unwrap();
        let installation = DeviceInstallation { app, store, storage, connector };
        self.devices.push(Device { installation, handle });
        self.sync(index).await;
        Ok(())
    }
    /// Restore device `index` as another device of device `of`'s member, from
    /// the restore code device `of` shows. It reaches storage with the S3 key
    /// that member's devices use.
    pub async fn restore_from(&mut self, index: usize, of: usize) {
        let code = self.devices[of].handle.restore_code().await.unwrap();
        let store = self.devices[0].store;
        let app = self.app(index);
        let storage = Arc::new(self.devices[0].storage.for_device());
        let connector = Connector::new(storage.clone());
        let key = coven_storage::S3Credentials {
            access_key_id: match of {
                0 => "owner-key".into(),
                joined => format!("member-{joined}"),
            },
            secret_access_key: SecretText::new("secret".into()),
        };
        let (_, cancel) = tokio::sync::watch::channel(false);
        let builder = self.builder(&app, connector.clone());
        let name = format!("Device {index}");
        let handle = crate::restore_from_code(builder, &code, Some(key), &name, |_| {}, &cancel)
            .await
            .unwrap();
        handle.start_sync().await.unwrap();
        let installation = DeviceInstallation { app, store, storage, connector };
        self.devices.push(Device { installation, handle });
        self.sync(index).await;
    }
    pub async fn sync(&self, index: usize) {
        let handle = &self.devices[index].handle;
        self.pass(index).await;
        let pending = handle.pending().await.unwrap();
        assert!(
            pending
                .iter()
                .all(|record| !matches!(record.subject, PendingSubject::Operation { .. })),
            "{pending:?}"
        );
    }

    /// Request a pass and wait for the first one that begins after the
    /// request. A pass already running may have read state before it, so its
    /// status can't say whether it served the request; the retry's answer
    /// comes from the pass that took the request.
    pub async fn pass(&self, index: usize) {
        let handle = &self.devices[index].handle;
        self.move_clock(Duration::from_secs(1));
        let answer = handle.retry_now().await.unwrap();
        match coven_foundation::clock::within(answer).await {
            Some(RetryOutcome::Synced { .. }) => {}
            outcome => panic!("device {index}: {outcome:?}"),
        }
    }

    /// Move every device's clock on by `by`, as the test means that time to
    /// pass: the waits that end by then end.
    pub fn move_clock(&self, by: Duration) {
        *coven_foundation::locks::lock_unpoisoned(&self.moved_to) += by;
        self.clock.set(self.clock.now() + by);
    }

    /// Stop device `index` and forget its store keys. Then have device 0
    /// remove its member, and age the history until a floor, sealed with the
    /// store key that follows the removal, has passed the removal's slot,
    /// which retention deletes.
    pub async fn remove_past_a_floor(&self, index: usize) {
        let device = &self.devices[index];
        device.stop_sync().await;
        device.handle.forget_store_keys().await.unwrap();
        let members = device.handle.members().await.unwrap();
        let own = members.into_iter().find(|member| member.is_self).expect("the device's member");
        let admin = &self.devices[0].handle;
        let removal = admin.remove_member(&own.id).await.unwrap();
        self.write_a_floor_past(landed(admin, removal).await).await;
    }

    /// Age the history until device 0 has written a floor past `slot`, which
    /// retention deletes.
    pub async fn write_a_floor_past(&self, slot: Slot) {
        for _ in 0..3 {
            self.move_clock(Duration::from_secs(31 * 24 * 60 * 60));
            self.sync(0).await;
        }
        let path = ObjectPath::slot(self.devices[0].store, slot.into());
        assert!(
            self.devices[0].storage.status(&path).await.unwrap().is_none(),
            "retention moved the floor past the slot"
        );
    }

    /// End `wait`, a backoff or cooldown the code armed, by moving every
    /// device's clock to its end, as its passing would.
    pub fn end_wait(&self, wait: coven_database::RetryWait) {
        let left = wait.not_before.duration_since(self.clock.now()).unwrap_or_default();
        self.move_clock(left);
    }

    /// Every device's clock is where the test's own moves put it: no wait
    /// passed on its own.
    pub fn assert_moved_only_by_the_test(&self) {
        assert_eq!(self.clock.now(), *coven_foundation::locks::lock_unpoisoned(&self.moved_to));
    }

    /// Three rounds of a pass on every device, so each has read what the
    /// others sent.
    pub async fn quiet(&self) {
        for _ in 0..3 {
            for i in 0..self.devices.len() {
                self.sync(i).await;
            }
        }
    }
    /// Device `index`'s parents, children and circle notes.
    pub async fn rows(
        &self,
        index: usize,
    ) -> (Vec<(String, String, i64)>, Vec<(String, String, i64)>, Vec<(String, i64, String)>) {
        self.devices[index]
            .handle
            .read(|sql| {
                Ok::<_, CovenError>((
                    sql.query("SELECT id,label,value FROM parents ORDER BY id", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })?,
                    sql.query("SELECT id,parent,value FROM children ORDER BY id", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })?,
                    sql.query("SELECT id,value,audience FROM circle_notes ORDER BY id", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })?,
                ))
            })
            .await
            .unwrap()
    }
    /// Reopen every device with a breaking version 2, as an updated app
    /// does, and settle.
    pub async fn raise_schema(&mut self) {
        let mut changed = migrations();
        changed.push(Migration::breaking(
            2,
            "extra",
            "ALTER TABLE parents ADD COLUMN extra INTEGER NOT NULL DEFAULT 0",
            OldWrites::Drop,
            tables(),
        ));
        for index in 0..self.devices.len() {
            let device = &self.devices[index];
            device.handle.close().await.unwrap();
            let handle = self
                .reopen(device)
                .migrations(changed.clone())
                .open(device.store, |_| ())
                .await
                .unwrap();
            handle.start_sync().await.unwrap();
            self.devices[index].handle = handle;
        }
        self.quiet().await;
    }
    /// Every device holds device 0's rows, applied slot and schema, synced.
    pub async fn assert_converged(&self) {
        let expected = self.rows(0).await;
        let applied = self.devices[0].handle.applied_slot().await;
        let schema = self.devices[0].handle.store_state().await.schema;
        for (i, device) in self.devices.iter().enumerate() {
            assert_eq!(self.rows(i).await, expected, "device {i} rows");
            assert_eq!(device.handle.applied_slot().await, applied, "device {i} slot");
            assert_eq!(device.handle.store_state().await.schema, schema, "device {i} schema");
            let value = device.handle.test_sync_status().latest().await;
            assert_eq!(value.state, SyncState::Synced, "device {i}: {value:?}");
        }
    }
    /// Open later joins and reopens with `tables`, as an updated app that
    /// declares them differently does.
    pub fn update_tables(&mut self, tables: Vec<SyncedTable>) {
        self.schema.0 = tables;
    }
    /// Close device `index` and open it again with the app as it is now,
    /// its sync started.
    pub async fn update(&mut self, index: usize) {
        let device = &self.devices[index];
        device.handle.close().await.unwrap();
        let handle = self.reopen(device).open(device.store, |_| ()).await.unwrap();
        handle.start_sync().await.unwrap();
        self.devices[index].handle = handle;
    }
    /// Open later joins and reopens with `migrations`, as an updated app does.
    pub fn update_app(&mut self, migrations: Vec<Migration>) {
        self.schema.1 = migrations;
    }

    /// The builder of another installation of this network's app, reaching
    /// storage through `storage`.
    pub fn installation(&self, app: &Coven, storage: Arc<MemoryStorage>) -> CovenBuilder {
        self.builder(app, Connector::new(storage))
    }

    /// A builder for a device's directory, as the app would reopen it.
    pub fn reopen(&self, device: &DeviceInstallation) -> CovenBuilder {
        self.builder(&device.app, device.connector.clone())
    }
    pub async fn close(self) {
        for device in self.devices {
            device.handle.close().await.unwrap();
        }
    }
}

/// Carol, the member on device 1, after Ana replaced her keys with a pair
/// Carol prepared elsewhere. Her laptop applied the replacement and closed.
pub struct KeysReplaced {
    pub carol: DeviceInstallation,
    pub keys: ReplacedKeys,
}

/// Whose keys were replaced, and the restore codes from each side of it.
#[derive(Clone)]
pub struct ReplacedKeys {
    pub member: MemberId,
    /// Carol's restore code with the prepared pair, current in history.
    pub code: String,
    /// The code her laptop showed before, which history now refuses.
    pub stale: String,
}

/// What a process keeps of the [`KeysReplaced`] it made, beside its network.
struct MadeKeysReplaced {
    laptop: InstallationCopy,
    store: StoreId,
    keys: ReplacedKeys,
}

impl Network {
    /// A copy of the network of two settled devices once device 1's member
    /// keys were replaced and it closed, with what that left: the process
    /// makes it once.
    pub async fn with_keys_replaced() -> (Self, KeysReplaced) {
        static MADE: MadeNetwork<Arc<MadeKeysReplaced>> = MadeNetwork::new();
        let make = || async {
            let mut network = Self::new(2).await;
            let KeysReplaced { carol, keys } = network.replace_keys_elsewhere().await;
            let laptop = carol.app.copy().await.unwrap();
            let store = carol.store;
            (network, Arc::new(MadeKeysReplaced { laptop, store, keys }))
        };
        let (network, made) = MADE.copy(make).await;
        let app = network.app(1);
        app.add_copy(&made.laptop).unwrap();
        let storage = Arc::new(network.devices[0].storage.for_device());
        let connector = Connector::new(storage.clone());
        let replaced = KeysReplaced {
            carol: DeviceInstallation { app, store: made.store, storage, connector },
            keys: made.keys.clone(),
        };
        (network, replaced)
    }

    /// Replace device 1's member keys from device 0, the admin, and remove
    /// device 1 from the network once it has stopped on the replacement.
    async fn replace_keys_elsewhere(&mut self) -> KeysReplaced {
        let carol = self.devices.remove(1);
        let stale = carol.handle.restore_code().await.unwrap();
        let old = coven_sync::read_restore_code(&stale).unwrap();
        let prepared = MemberKeys::generate().unwrap();
        let replaced = self.devices[0]
            .handle
            .replace_member_keys_for(&old.member, prepared.public_keys())
            .await
            .unwrap();
        landed(&self.devices[0].handle, replaced).await;
        // The first pass that begins after the replacement landed reads it,
        // and stops Carol's laptop on it.
        self.clock.set(self.clock.now() + Duration::from_secs(1));
        let outcome = carol.handle.retry_now().await.unwrap().await;
        assert!(
            matches!(carol.handle.restore_code().await, Err(SyncError::MemberKeysReplaced { .. })),
            "the pass after the replacement ended {outcome:?}"
        );
        let carol = carol.close().await;
        let member = old.member;
        let code = coven_format::codes::RestoreCode { member_keys: prepared, ..old }
            .to_text()
            .unwrap()
            .to_string();
        KeysReplaced { carol, keys: ReplacedKeys { member, code, stale } }
    }
}
