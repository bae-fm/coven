//! How a device finds the Mac that keeps Household, at home and away (§20.2):
//! the addresses that it knows, those that the app finds, and what the store
//! shows and keeps of them.

use super::*;
use crate::served_computer::AWAY;
use coven_database::test_utils::{Followed, LiveSql};
use coven_foundation::clock::{within, Clock, FixedClock, SystemClock};
use coven_foundation::files::KeptStorage;
use futures_util::stream;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// An address of the Mac on Ana's home network, which no code has.
const HOME: &str = "192.168.1.30:4710";

/// Which kind of address carries the connection, as an app reads it.
const ROUTE: &str = "SELECT route FROM coven_sync_status";

impl Route {
    /// Only `addresses` lead to the Mac.
    fn leads_from(&self, addresses: &[&'static str]) {
        self.0.lock().unwrap().addresses = addresses.to_vec();
    }

    /// Wait until a dial after this call leads nowhere.
    fn loses_a_dial(&self) -> impl std::future::Future<Output = ()> {
        let mut lost = self.0.lock().unwrap().lost.subscribe();
        lost.mark_unchanged();
        async move { lost.changed().await.unwrap() }
    }
}

/// The app's search of the local network, and what the Mac announces there.
#[derive(Clone)]
struct Announced {
    address: watch::Sender<Option<ComputerAddress>>,
    searches: watch::Sender<usize>,
}

impl Announced {
    fn nothing() -> Self {
        Self { address: watch::channel(None).0, searches: watch::channel(0).0 }
    }

    fn at(address: &str) -> Self {
        let announced = Self::nothing();
        announced.announce(address);
        announced
    }

    fn announce(&self, address: &str) {
        self.address.send_replace(Some(address.parse().unwrap()));
    }

    /// Wait until the app has been asked to look.
    async fn searched(&self) {
        let mut searches = self.searches.subscribe();
        drop(within(searches.wait_for(|searches| *searches > 0)).await.unwrap().unwrap());
    }
}

impl ComputerFinder for Announced {
    fn look(&self, _computer: coven_crypto::ComputerKey) -> FoundAddresses {
        self.searches.send_modify(|searches| *searches += 1);
        Box::pin(stream::unfold(
            (self.address.subscribe(), false),
            |(mut heard, told)| async move {
                if told {
                    heard.changed().await.ok()?;
                }
                let address = heard.wait_for(Option::is_some).await.ok()?.clone()?;
                heard.mark_unchanged();
                Some((address, (heard, true)))
            },
        ))
    }
}

/// Wait until the store says that the address of the kind `route` carries the
/// connection to the Mac.
async fn routed(handle: &CovenHandle, route: &str) {
    let mut routes = Followed::<_, CovenError>::new(
        handle.subscribe(LiveSql::of(ROUTE, |row| row.get::<_, Option<String>>(0)).one()),
    );
    routes.wait_for(|shown| shown.as_deref() == Some(route)).await;
}

/// The route as the store shows it now.
async fn route(handle: &CovenHandle) -> Option<String> {
    handle
        .read(|sql| Ok::<_, CovenError>(sql.query_row(ROUTE, [], |row| row.get(0))?))
        .await
        .unwrap()
}

/// What makes the store on a device.
#[derive(Clone, Copy)]
enum Way {
    Restores,
    Joins,
    Pairs,
}

/// The Mac has moved to another address since it made the code, and no address
/// of the code leads anywhere. The app finds the Mac on its own network, and
/// the device gets the store, syncs, and learns the Mac's list.
async fn a_code_with_old_addresses_works_on_the_computers_network(way: Way) {
    let (_computer, mac, route) = serving().await;
    route.leads_from(&[HOME]);
    let announced = Announced::at(HOME);
    let builder = |app: &Coven| route.builder(app).computer_finder(Arc::new(announced.clone()));
    let device = match way {
        Way::Restores => Elsewhere::restored_with(&mac, builder).await,
        Way::Joins => Elsewhere::joined_with(&mac, builder).await,
        Way::Pairs => Elsewhere::paired_with(&mac, builder).await,
    };
    assert_syncs_both_ways(&mac, &device.handle).await;
    routed(&device.handle, "local").await;
    assert_eq!(known(&device.handle).await, known(&mac).await);
    device.close().await;
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_code_with_old_addresses_works_on_the_computers_network;
    a_restore_with_old_addresses_works_on_the_computers_network(Way::Restores);
    a_join_with_old_addresses_works_on_the_computers_network(Way::Joins);
    a_pairing_with_old_addresses_works_on_the_computers_network(Way::Pairs);
}

/// No address of the code answers and the app finds nothing. Ana cancels while
/// the restore waits, and it ends and leaves no store.
#[tokio::test]
async fn a_restore_that_waits_for_the_computer_can_be_cancelled() {
    let (_computer, mac, route) = serving().await;
    let code = mac.restore_code().await.unwrap();
    route.leads_from(&[]);
    let announced = Announced::nothing();
    let (app, _root) = installation();
    let builder = route
        .builder_at(&app, Arc::new(FixedClock::new(std::time::SystemTime::now())))
        .computer_finder(Arc::new(announced.clone()));
    let (cancel, cancelled) = watch::channel(false);
    let restoring = restore_from_code(builder, &code, None, "Ana’s phone", |_| {}, &cancelled);
    let (restored, ()) = tokio::join!(within(restoring), async {
        announced.searched().await;
        cancel.send_replace(true);
    });
    let restored = restored.expect("a cancel ends the restore").map(drop);
    assert!(matches!(restored, Err(BootstrapError::Cancelled)), "{restored:?}");
    assert!(app.stores().await.unwrap().is_empty());
    mac.close().await.unwrap();
}

/// Ana's phone is away. It comes home, where the Mac announces itself: the next
/// requests go to the local address. The Mac itself has no route.
#[tokio::test]
async fn the_store_shows_which_kind_of_address_carries_the_connection() {
    let (_computer, mac, road) = serving().await;
    let announced = Announced::nothing();
    let phone = Elsewhere::restored_with(&mac, |app| {
        road.builder(app).computer_finder(Arc::new(announced.clone()))
    })
    .await;
    routed(&phone.handle, "external").await;
    road.leads_from(&[HOME]);
    announced.announce(HOME);
    routed(&phone.handle, "local").await;
    passed(&phone.handle).await;
    assert_eq!(route(&mac).await, None);
    phone.close().await;
    mac.close().await.unwrap();
}

/// Wait until the join on `app` has recorded the list that the Mac has now.
/// The Mac tells it between two of the join's checks.
async fn hears_the_list(mac: &CovenHandle, app: &Coven, control: &JoinControl) {
    let _often = control.check_often(Duration::ZERO);
    let told = mac.storage_config().await.unwrap();
    let directory = app.store_dir(&mac.store_id());
    while Coven::storage_config(&directory).await.unwrap() != told {
        control.parked_from_now().await;
    }
}

/// The Mac gets another address while Ben waits to be let in. His phone hears
/// of it on the connection that it has, and his store connects to it.
#[tokio::test]
async fn a_join_keeps_the_list_that_it_heard_while_it_waited() {
    let (_computer, mac, road) = serving().await;
    let phone = Elsewhere::joined_after(
        &mac,
        |app| road.builder(app),
        async |app, control| {
            let local = vec![HOME.parse().unwrap()];
            mac.start_serving(ServingOptions { local, ..options() }).await.unwrap();
            hears_the_list(&mac, app, control).await;
            road.leads_from(&[HOME]);
        },
    )
    .await;
    assert_eq!(known(&phone.handle).await, known(&mac).await);
    phone.close().await;
    mac.close().await.unwrap();
}

/// Ben's phone waits to be let in when the Mac goes to another address, which
/// it tells. Ben closes the app. The phone goes on with the join at the address
/// that it heard, which his code doesn't have.
#[tokio::test]
async fn a_resumed_join_uses_the_list_that_it_heard_before() {
    let (computer, mac, road) = serving().await;
    let made = invites_ben(&mac).await;
    let (app, root) = installation();
    asks_and_closes_after(&road, &app, &made, async |app, control| {
        let local = vec![HOME.parse().unwrap()];
        mac.start_serving(ServingOptions { local, ..options() }).await.unwrap();
        hears_the_list(&mac, app, control).await;
    })
    .await;
    road.leads_from(&[HOME]);
    passed(&mac).await;
    approve(&mac, &next_join_request(&mac).await).await;
    let store = computer.directory.id();
    let resumed = road.builder(&app).resume_join(store, |_| {}, &JoinControl::new()).await;
    let handle = resumed.unwrap().expect("the approved join opens");
    let ben = Elsewhere::syncing(app, root, handle).await;
    assert_eq!(known(&ben.handle).await, known(&mac).await);
    ben.close().await;
    mac.close().await.unwrap();
}

/// The Mac stops serving while the phone waits to be let in, and comes back at
/// another address, where the app finds it. The wait goes on.
async fn a_wait_for_the_answer_outlasts_the_computers_absence(way: Way) {
    let (_computer, mac, road) = serving().await;
    let announced = Announced::nothing();
    // The phone's clock stands still, so it checks only when this test has it.
    let clock = Arc::new(FixedClock::new(std::time::SystemTime::now()));
    let builder = |app: &Coven| {
        road.builder_at(app, clock.clone()).computer_finder(Arc::new(announced.clone()))
    };
    let away = async |_: &Coven, control: &JoinControl| {
        control.parked_from_now().await;
        road.leads_from(&[]);
        mac.stop_serving().await.unwrap();
        let unanswered = road.loses_a_dial();
        let _often = control.check_often(Duration::ZERO);
        within(unanswered).await.unwrap();
        road.serve(&mac).await;
        road.leads_from(&[HOME]);
        announced.announce(HOME);
    };
    let device = match way {
        Way::Restores => unreachable!("a restore waits for nobody's answer"),
        Way::Joins => Elsewhere::joined_after(&mac, builder, away).await,
        Way::Pairs => Elsewhere::paired_after(&mac, builder, away).await,
    };
    assert_syncs_both_ways(&mac, &device.handle).await;
    device.close().await;
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_wait_for_the_answer_outlasts_the_computers_absence;
    a_joins_wait_outlasts_the_computers_absence(Way::Joins);
    a_pairings_wait_outlasts_the_computers_absence(Way::Pairs);
}

/// What replaces the location that the Mac itself records.
#[derive(Clone, Copy)]
enum Renewal {
    Resets,
    SetsUpAgain,
}

/// The Mac has served Household. Its record and its person's saved restore code
/// keep its addresses, though it doesn't serve yet.
async fn the_keeping_computer_keeps_its_list(renewal: Renewal) {
    let (computer, mac, _road) = serving().await;
    let (told, store) = (known(&mac).await, mac.store_id());
    let mac = match renewal {
        Renewal::Resets => {
            mac.close().await.unwrap();
            photo_storage::builder(&computer.app)
                .reset_device(store, "Again", |_| ())
                .await
                .unwrap()
        }
        Renewal::SetsUpAgain => {
            mac.setup_own_computer_storage(|_| {}).await.unwrap();
            mac
        }
    };
    assert_eq!(known(&mac).await, told);
    assert_eq!(saved_by(&computer.app, store).addresses, told);
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    the_keeping_computer_keeps_its_list;
    a_reset_keeps_the_keeping_computers_list(Renewal::Resets);
    a_reconnect_keeps_the_keeping_computers_list(Renewal::SetsUpAgain);
}

/// Ana restored her Mac from Monday's backup, and its list has an earlier number
/// than the one in her saved restore code, or the same with other addresses. No
/// device is connected. The Mac serves, and the code has its addresses.
async fn a_restored_computer_gives_the_saved_code_its_list(since: u64) {
    let (computer, mac, _road) = serving().await;
    let (monday, store) = (known(&mac).await, mac.store_id());
    let key = match mac.storage_config().await.unwrap() {
        Some(StorageConfig::OwnComputer { key, .. }) => key,
        location => panic!("a computer keeps the store: {location:?}"),
    };
    let person = computer.app.person_entries(store);
    let (entry, _) =
        coven_sync::read_saved_code(store, person.restore_code().unwrap().unwrap().as_bytes())
            .unwrap();
    let wednesday = AddressList::for_test(monday.number() + since, None, &[HOME]);
    let location = StorageConfig::OwnComputer { key, addresses: Some(wednesday.clone()) };
    let storage = coven_storage::RestoreStorage::location_only(location).encode().unwrap();
    let code = coven_format::codes::RestoreCode { storage, ..entry.code };
    let wednesdays =
        coven_format::codes::KeychainRestoreCode::encode(&entry.name, entry.named_at, &code)
            .unwrap();
    person.set_restore_code(&coven_crypto::SecretBytes::new(wednesdays.to_vec())).unwrap();
    assert_eq!(saved_by(&computer.app, store).addresses, wednesday);
    mac.start_serving(options()).await.unwrap();
    let told = known(&mac).await;
    assert_eq!(told.number(), wednesday.number() + 1);
    assert_eq!(told.external(), monday.external());
    assert_eq!(saved_by(&computer.app, store).addresses, told);
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_restored_computer_gives_the_saved_code_its_list;
    a_restored_computer_outnumbers_its_saved_code(4);
    a_restored_computer_replaces_a_saved_list_of_its_number(0);
}

/// Ana's phone has a list with a later number than the Mac's, as after the Mac
/// was restored from a backup. It connects, and the Mac goes above that number in
/// its own record, which its codes take the list from, and in its person's saved
/// restore code.
#[tokio::test]
async fn the_mac_records_the_number_that_a_device_has_it_take() {
    let (computer, mac, road) = serving().await;
    let phone = Elsewhere::restored(&mac, &road).await;
    let store = phone.handle.store_id();
    let Elsewhere { app, handle, _root } = phone;
    handle.close().await.unwrap();
    let Some(StorageConfig::OwnComputer { key, .. }) = mac.storage_config().await.unwrap() else {
        panic!("a computer keeps the store");
    };
    let wednesday = AddressList::for_test(known(&mac).await.number() + 4, Some(AWAY), &[]);
    let location = StorageConfig::OwnComputer { key, addresses: Some(wednesday.clone()) };
    coven_storage::record_config(&app.store_dir(&store), &location).unwrap();
    let handle = road.builder(&app).open(store, |_| ()).await.unwrap();
    let phone = Elsewhere::syncing(app, _root, handle).await;
    let told = known(&mac).await;
    assert_eq!((told.number(), told.name()), (wednesday.number() + 1, "Ana’s Mac"));
    assert_eq!(saved_by(&computer.app, store).addresses, told);
    assert_eq!(known(&phone.handle).await, told);
    phone.close().await;
    mac.close().await.unwrap();
}

/// The Mac's addresses change while Ana's phone is away and connected. The
/// phone records the list over that connection, and so does its saved restore
/// code.
#[tokio::test]
async fn a_changed_list_reaches_the_device_and_its_saved_code() {
    let (_computer, mac, road) = serving().await;
    let phone = Elsewhere::restored(&mac, &road).await;
    let local = vec![HOME.parse().unwrap()];
    mac.start_serving(ServingOptions { local, ..options() }).await.unwrap();
    passed(&phone.handle).await;
    let told = known(&mac).await;
    assert_eq!(told.local(), [HOME.parse().unwrap()]);
    assert_eq!(known(&phone.handle).await, told);
    assert_eq!(saved(&phone).addresses, told);
    phone.close().await;
    mac.close().await.unwrap();
}

/// The saved restore code of a device's person.
struct Saved {
    entry: coven_crypto::SecretBytes,
    addresses: AddressList,
}

fn saved(device: &Elsewhere) -> Saved {
    saved_by(&device.app, device.handle.store_id())
}

/// The code of `store` that the person of `app` has saved.
fn saved_by(app: &Coven, store: StoreId) -> Saved {
    let entry = app.person_entries(store).restore_code().unwrap().unwrap();
    let (_, location) = coven_sync::read_saved_code(store, entry.as_bytes()).unwrap();
    let StorageConfig::OwnComputer { addresses: Some(addresses), .. } = location else {
        panic!("a computer keeps the store: {location:?}");
    };
    Saved { entry, addresses }
}

/// The rewrite of the saved code failed in an earlier run, so the code has the
/// earlier list. The store's next opening rewrites it, with no connection.
#[tokio::test]
async fn an_opening_gives_the_saved_code_the_list_that_the_device_has() {
    let (_computer, mac, road) = serving().await;
    let phone = Elsewhere::restored(&mac, &road).await;
    let earlier = saved(&phone);
    let local = vec![HOME.parse().unwrap()];
    mac.start_serving(ServingOptions { local, ..options() }).await.unwrap();
    passed(&phone.handle).await;
    let store = phone.handle.store_id();
    let Elsewhere { app, handle, _root } = phone;
    handle.close().await.unwrap();
    app.person_entries(store).set_restore_code(&earlier.entry).unwrap();
    road.leads_from(&[]);
    let handle = road.builder(&app).open(store, |_| ()).await.unwrap();
    let phone = Elsewhere { app, handle, _root };
    let later = saved(&phone).addresses;
    assert!(later.replaces(&earlier.addresses));
    assert_eq!(later, known(&mac).await);
    phone.close().await;
    mac.close().await.unwrap();
}

/// Who says that the phone can reach the Mac again.
#[derive(Clone, Copy)]
enum Says {
    /// The app finds the Mac on the local network.
    Found,
    /// Ana plays a track, and the app says that she needs the Mac.
    Needed,
}

/// The Mac slept while the phone tried to reach it, so the phone waits, and its
/// clock stands still: that wait never ends by itself. The Mac wakes up.
async fn a_computer_that_comes_back_ends_the_wait(says: Says) {
    let (_computer, mac, road) = serving().await;
    let announced = Announced::nothing();
    let clock = Arc::new(FixedClock::new(std::time::SystemTime::now()));
    let phone = Elsewhere::restored_with(&mac, |app| {
        road.builder_at(app, clock.clone()).computer_finder(Arc::new(announced.clone()))
    })
    .await;
    road.leads_from(&[]);
    mac.stop_serving().await.unwrap();
    routed(&phone.handle, "none").await;
    phone.handle.sync_now();
    let unreached =
        |status: &SyncStatus| matches!(status.state, SyncState::ComputerNotReached { .. });
    within(phone.handle.test_sync_status().wait_for(unreached)).await.unwrap();
    road.serve(&mac).await;
    match says {
        Says::Found => {
            road.leads_from(&[HOME]);
            announced.announce(HOME);
        }
        Says::Needed => {
            road.leads_from(&[AWAY]);
            phone.handle.computer_needed();
        }
    }
    let synced = |status: &SyncStatus| status.state == SyncState::Synced;
    within(phone.handle.test_sync_status().wait_for(synced)).await.unwrap();
    phone.close().await;
    mac.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_computer_that_comes_back_ends_the_wait;
    a_computer_that_the_app_finds_ends_the_wait(Says::Found);
    a_computer_that_the_person_needs_ends_the_wait(Says::Needed);
}

/// A pass that finds nothing new leaves its connections to the next one, also in a
/// store that is old enough to have a floor, which each pass reads last. A phone
/// keeps at most 16 idle connections, so passes that closed one each would dial the
/// Mac again and again.
#[tokio::test]
async fn passes_that_find_the_same_floor_reuse_their_connections() {
    const PASSES: usize = 24;
    let (computer, road) = (kept_computer::Computer::kept().await, Route::default());
    let clock = Arc::new(FixedClock::new(SystemClock.now()));
    let builder = photo_storage::builder(&computer.app).clock(clock.clone());
    let mac = builder.open(computer.directory.id(), |_| ()).await.unwrap();
    mac.start_sync().await.unwrap();
    for _ in 0..3 {
        passed(&mac).await;
        clock.advance(Duration::from_secs(31 * 24 * 60 * 60));
    }
    passed(&mac).await;
    let folder = KeptStorage::reading(&computer.directory);
    let floor = ObjectPath::floor(computer.directory.id());
    assert!(folder.path().join(floor.as_str()).is_file(), "the store has a floor");
    road.serve(&mac).await;
    let phone = Elsewhere::restored(&mac, &road).await;
    passed(&phone.handle).await;
    let dials = || road.0.lock().unwrap().dialed;
    let before = dials();
    for _ in 0..PASSES {
        passed(&phone.handle).await;
    }
    assert!(dials() - before < PASSES - 16, "{} dials", dials() - before);
    phone.close().await;
    mac.close().await.unwrap();
}
