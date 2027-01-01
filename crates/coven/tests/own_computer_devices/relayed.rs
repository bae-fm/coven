//! How a device of Household uses the Mac through the relay, where no address of
//! the Mac answers it (§20.2), and what each side shows of the relay.

use super::*;
use crate::kept_computer::Computer;
use crate::served_computer::AWAY;
use coven_database::test_utils::{Followed, LiveSql};
use coven_foundation::clock::{within, Clock, ClockRef, FixedClock, SystemClock};
use coven_foundation::files::KeptStorage;
use std::sync::Arc;
use std::time::SystemTime;

/// What the store shows of the way to the Mac and of the relay.
const SHOWN: &str = "SELECT route,relay_serving,relay_limit,relay_until FROM coven_sync_status";

type Shown = (Option<String>, Option<String>, Option<String>, Option<i64>);

/// Ana's Mac with the relay on, a phone that vouches for it, and no address that
/// leads to it.
pub(super) struct Household {
    pub(super) computer: Computer,
    pub(super) mac: CovenHandle,
    pub(super) key: coven_crypto::ComputerKey,
    pub(super) relay: Arc<TestRelay>,
    pub(super) road: Route,
}

impl Household {
    async fn relayed() -> Self {
        Self::relayed_at(Arc::new(SystemClock)).await
    }

    /// The same, with the Mac's waits on `clock`.
    async fn relayed_at(clock: ClockRef) -> Self {
        Self::relayed_after(clock, async |_| {}).await
    }

    /// The same, where the store has `lived` before the Mac serves it.
    async fn relayed_after(clock: ClockRef, lived: impl AsyncFnOnce(&CovenHandle)) -> Self {
        let house = Self::unvouched(clock, lived).await;
        house.relay.vouch(&house.key, [1; 32], 4_000_000_000);
        house.road.0.lock().unwrap().addresses = Vec::new();
        shows(&house.mac, |shown| shown.1.as_deref() == Some("open")).await;
        house
    }

    /// Ana's Mac with the relay on, and no phone that vouches for it.
    pub(super) async fn unvouched(clock: ClockRef, lived: impl AsyncFnOnce(&CovenHandle)) -> Self {
        let (computer, relay, road) = (Computer::kept().await, TestRelay::new(), Route::default());
        let builder = kept_computer::builder(&computer.app).clock(clock).relay(relay.named());
        let mac = builder.open(computer.directory.id(), |_| ()).await.unwrap();
        mac.start_sync().await.unwrap();
        lived(&mac).await;
        let Some(StorageConfig::OwnComputer { key, .. }) = mac.storage_config().await.unwrap()
        else {
            panic!("a computer keeps the store");
        };
        road.serve_with(&mac, ServingOptions { relay: true, ..options() }).await;
        shows(&mac, |shown| shown.1.as_deref() == Some("no_vouch")).await;
        Self { computer, mac, key, relay, road }
    }

    /// What opens the store on a device whose app names the relay.
    pub(super) fn builder(&self, app: &Coven) -> CovenBuilder {
        self.road.builder(app).relay(self.relay.named())
    }

    pub(super) async fn close(self, device: Elsewhere) {
        device.close().await;
        self.mac.close().await.unwrap();
    }
}

/// Wait until the store shows what `expected` holds for.
async fn shows(handle: &CovenHandle, expected: impl Fn(&Shown) -> bool) {
    let query = LiveSql::of(SHOWN, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)));
    let mut shown = Followed::<_, CovenError>::new(handle.subscribe(query.one()));
    shown.wait_for(expected).await;
}

/// The device's connections take `route`, and the relay holds it back in
/// nothing.
pub(super) async fn routed(handle: &CovenHandle, route: &str) {
    shows(handle, |shown| *shown == (Some(route.into()), None, None, None)).await;
}

/// What makes the store on a device.
#[derive(Clone, Copy)]
enum Way {
    Restores,
    Joins,
    Pairs,
}

/// No address of the code leads anywhere. The device gets the store through the
/// relay, and syncs both ways over it.
async fn a_code_works_through_the_relay_alone(way: Way) {
    let house = Household::relayed().await;
    let (mac, builder) = (&house.mac, |app: &Coven| house.builder(app));
    let device = match way {
        Way::Restores => Elsewhere::restored_with(mac, builder).await,
        Way::Joins => Elsewhere::joined_with(mac, builder).await,
        Way::Pairs => Elsewhere::paired_with(mac, builder).await,
    };
    assert_syncs_both_ways(mac, &device.handle).await;
    routed(&device.handle, "relay").await;
    house.close(device).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_code_works_through_the_relay_alone;
    a_restore_works_through_the_relay_alone(Way::Restores);
    a_join_works_through_the_relay_alone(Way::Joins);
    a_pairing_works_through_the_relay_alone(Way::Pairs);
}

/// Ana looks at her Mac five minutes after the device asked. The Mac has kept the
/// stream of the device, which presented a code: the 30 seconds are for a stream
/// that presents nothing.
async fn an_approval_through_the_relay_may_take_its_time(way: Way) {
    let clock = Arc::new(FixedClock::new(SystemClock.now()));
    let house = Household::relayed_at(clock.clone()).await;
    let (mac, builder) = (&house.mac, |app: &Coven| house.builder(app));
    let later = async |_: &Coven, control: &JoinControl| {
        control.parked_from_now().await;
        let tries = house.relay.tries("/device/");
        for _ in 0..10 {
            let pings = house.relay.pings();
            clock.advance(Duration::from_secs(30));
            house.relay.until(|relay| relay.pings() > pings).await;
        }
        assert_eq!(house.relay.streams(&house.key), 1);
        assert_eq!(house.relay.tries("/device/"), tries);
    };
    let device = match way {
        Way::Restores => unreachable!("a restore waits for nobody's answer"),
        Way::Joins => Elsewhere::joined_after(mac, builder, later).await,
        Way::Pairs => Elsewhere::paired_after(mac, builder, later).await,
    };
    routed(&device.handle, "relay").await;
    house.close(device).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_approval_through_the_relay_may_take_its_time;
    a_join_approved_late_goes_on_through_the_relay(Way::Joins);
    a_pairing_approved_late_goes_on_through_the_relay(Way::Pairs);
}

/// The household's day of bytes is used up. Each side shows until when, and the
/// phone counts as one that doesn't reach the Mac. An address that answers
/// carries the work at once.
#[tokio::test]
async fn a_days_limit_shows_on_each_side_and_holds_no_address_back() {
    let house = Household::relayed().await;
    let phone = Elsewhere::restored_with(&house.mac, |app| house.builder(app)).await;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs();
    let tomorrow = now + 20 * 3600;
    house.relay.answer_devices(RelayAnswers::Closes(4012, tomorrow));
    house.relay.close_devices(&house.key, 4012, tomorrow);
    let until = Some(tomorrow as i64 * 1000);
    shows(&house.mac, |shown| *shown == (None, Some("over_limit".into()), None, until)).await;
    phone.handle.sync_now();
    let unreached =
        |status: &SyncStatus| matches!(status.state, SyncState::ComputerNotReached { .. });
    within(phone.handle.test_sync_status().wait_for(unreached)).await.unwrap();
    shows(&phone.handle, |shown| {
        *shown == (Some("none".into()), None, Some("day_bytes".into()), until)
    })
    .await;
    house.road.0.lock().unwrap().addresses = vec![AWAY];
    passed(&phone.handle).await;
    shows(&phone.handle, |shown| shown.0.as_deref() == Some("external")).await;
    house.close(phone).await;
}

/// A pass that finds nothing new leaves the phone's connection open, so the next
/// pass wakes the relay for no new one, and the route stays.
#[tokio::test]
async fn passes_with_nothing_new_use_one_connection() {
    quiet_passes_use_one_connection(Household::relayed().await).await;
}

/// The store is old enough to have a floor, which each pass reads last.
#[tokio::test]
async fn passes_that_find_the_same_floor_use_one_connection() {
    let clock = Arc::new(FixedClock::new(SystemClock.now()));
    let house = Household::relayed_after(clock.clone(), async |mac| {
        for _ in 0..3 {
            passed(mac).await;
            clock.advance(Duration::from_secs(31 * 24 * 60 * 60));
        }
        passed(mac).await;
    })
    .await;
    let folder = KeptStorage::reading(&house.computer.directory);
    let floor = ObjectPath::floor(house.computer.directory.id());
    assert!(folder.path().join(floor.as_str()).is_file(), "the store has a floor");
    quiet_passes_use_one_connection(house).await;
}

async fn quiet_passes_use_one_connection(house: Household) {
    let phone = Elsewhere::restored_with(&house.mac, |app| house.builder(app)).await;
    passed(&phone.handle).await;
    let tries = house.relay.tries("/device/");
    for _ in 0..3 {
        passed(&phone.handle).await;
        assert_eq!(house.relay.streams(&house.key), 1);
    }
    assert_eq!(house.relay.tries("/device/"), tries);
    house.close(phone).await;
}

/// The code has the mark, and the phone's app names no relay. The phone reads
/// the code, reaches the Mac at its address, and the relay hears nothing of it.
#[tokio::test]
async fn a_device_with_no_relay_ignores_the_mark_of_a_code() {
    let house = Household::relayed().await;
    house.road.0.lock().unwrap().addresses = vec![AWAY];
    let phone = Elsewhere::restored(&house.mac, &house.road).await;
    routed(&phone.handle, "external").await;
    assert!(known(&phone.handle).await.has_relay());
    assert_eq!(house.relay.tries("/device/"), 0);
    house.close(phone).await;
}

/// The app on the Mac names no relay, so the Mac shows the relay as off while it
/// serves the store.
#[tokio::test]
async fn a_computer_whose_app_names_no_relay_shows_it_as_off() {
    let (computer, road) = (Computer::kept().await, Route::default());
    let mac = kept_computer::builder(&computer.app);
    let mac = mac.open(computer.directory.id(), |_| ()).await.unwrap();
    shows(&mac, |shown| *shown == (None, None, None, None)).await;
    road.serve_with(&mac, options()).await;
    shows(&mac, |shown| *shown == (None, Some("off".into()), None, None)).await;
    mac.stop_serving().await.unwrap();
    shows(&mac, |shown| *shown == (None, None, None, None)).await;
    mac.close().await.unwrap();
}

/// Ana turns the relay off on her Mac. The phone hears so over the connection
/// that it has, and its saved code does. Later, where no address answers, the
/// relay hears nothing of the phone.
#[tokio::test]
async fn a_relay_turned_off_is_dialed_no_more() {
    let house = Household::relayed().await;
    house.road.0.lock().unwrap().addresses = vec![AWAY];
    let phone = Elsewhere::restored_with(&house.mac, |app| house.builder(app)).await;
    routed(&phone.handle, "external").await;
    let before = known(&phone.handle).await;
    house.mac.start_serving(options()).await.unwrap();
    passed(&phone.handle).await;
    let after = known(&phone.handle).await;
    assert!(before.has_relay() && !after.has_relay() && after.number() > before.number());
    shows(&house.mac, |shown| shown.1.as_deref() == Some("off")).await;
    house.road.0.lock().unwrap().addresses = Vec::new();
    house.mac.stop_serving().await.unwrap();
    let unreached =
        |status: &SyncStatus| matches!(status.state, SyncState::ComputerNotReached { .. });
    phone.handle.sync_now();
    within(phone.handle.test_sync_status().wait_for(unreached)).await.unwrap();
    assert_eq!(house.relay.tries("/device/"), 0);
    house.close(phone).await;
}
