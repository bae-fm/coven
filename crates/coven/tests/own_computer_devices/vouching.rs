//! Ana's phone vouches for her Mac at the relay by itself, and the Mac ends that
//! once the phone is out of the store (§20.2).

use super::relayed::{routed, Household};
use super::*;
use coven_database::test_utils::{Followed, LiveSql};
use coven_foundation::clock::{within, Clock, ClockRef, FixedClock, SystemClock};
use std::sync::Arc;

/// When the relay's vouches end in these tests, in seconds.
const END: u64 = 4_000_000_000;

/// A phone with a key of its own, whose app gives it to coven.
struct Vouching {
    house: Household,
    key: Arc<TestKey>,
}

/// Wait until the store shows `standing` for its phone's vouch, with its end.
async fn stands(handle: &CovenHandle, standing: RelayVouch, until: Option<u64>) {
    let sql = "SELECT relay_vouch,relay_vouch_until FROM coven_sync_status";
    let query = LiveSql::of(sql, |row| {
        Ok((row.get::<_, Option<RelayVouch>>(0)?, row.get::<_, Option<i64>>(1)?))
    });
    let mut shown = Followed::<_, CovenError>::new(handle.subscribe(query.one()));
    let until = until.map(|until| until as i64 * 1000);
    shown.wait_for(|shown| *shown == (Some(standing), until)).await;
}

impl Vouching {
    async fn new() -> Self {
        Self::at(Arc::new(SystemClock)).await
    }

    /// One whose Mac and phone read `clock`.
    async fn at(clock: ClockRef) -> Self {
        let house = Household::unvouched(clock, async |_| {}).await;
        Self { house, key: TestKey::new() }
    }

    /// Have time pass on `clock` until the phone's vouch has ended.
    async fn ends(&self, clock: &FixedClock) {
        while self.vouches() {
            let pings = self.house.relay.pings();
            clock.advance(Duration::from_secs(30));
            self.house.relay.until(|relay| relay.pings() > pings || !self.vouches()).await;
        }
    }

    fn builder(&self, app: &Coven) -> CovenBuilder {
        self.house.builder(app).vouching_key(self.key.clone())
    }

    /// The phone's id at the relay.
    fn phone(&self) -> PhoneId {
        match self.key.state() {
            VouchingKeyState::Enrolled(phone) => phone,
            state => panic!("the relay has the phone's key: {state:?}"),
        }
    }

    fn vouches(&self) -> bool {
        self.house.relay.vouch_of(&self.house.key, self.phone()).is_some()
    }

    /// No address of the Mac answers from now on. The store on the phone opens
    /// again, so that the relay is its one way.
    async fn away(&self, device: Elsewhere) -> Elsewhere {
        self.house.road.0.lock().unwrap().addresses = Vec::new();
        let Elsewhere { app, handle, _root } = device;
        let store = handle.store_id();
        handle.close().await.unwrap();
        let handle = self.builder(&app).open(store, |_| ()).await.unwrap();
        let device = Elsewhere::syncing(app, _root, handle).await;
        routed(&device.handle, "relay").await;
        device
    }

    /// A phone that vouched at home, and is away now.
    async fn phone_away(&self) -> Elsewhere {
        let phone = Elsewhere::restored_with(&self.house.mac, |app| self.builder(app)).await;
        stands(&phone.handle, RelayVouch::Valid, Some(END)).await;
        self.away(phone).await
    }
}

/// The phone vouches while it is at home, once. Away the relay carries its
/// connections, also after its store was closed.
#[tokio::test]
async fn a_phone_vouches_at_home_and_syncs_away() {
    let vouching = Vouching::new().await;
    let phone = vouching.phone_away().await;
    stands(&phone.handle, RelayVouch::Valid, Some(END)).await;
    assert_syncs_both_ways(&vouching.house.mac, &phone.handle).await;
    assert_eq!(vouching.house.relay.take_heard_of_phones(), [48, 49]);
    vouching.house.close(phone).await;
}

/// With one phone's vouch, another phone gets the store and vouches through the
/// relay alone.
#[tokio::test]
async fn a_second_phone_vouches_through_the_relay_alone() {
    let vouching = Vouching::new().await;
    let phone = vouching.phone_away().await;
    let key = TestKey::new();
    let builder = |app: &Coven| vouching.house.builder(app).vouching_key(key.clone());
    let tablet = Elsewhere::restored_with(&vouching.house.mac, builder).await;
    stands(&tablet.handle, RelayVouch::Valid, Some(END)).await;
    routed(&tablet.handle, "relay").await;
    tablet.close().await;
    vouching.house.close(phone).await;
}

/// The phone is out of the store while the relay is its one way. It hears so, and
/// then the relay hears that the Mac agrees to it no more.
async fn a_phone_that_is_cut_off_vouches_no_more(cut: CutOff) {
    let vouching = Vouching::new().await;
    let mac = &vouching.house.mac;
    let phone = match cut {
        CutOff::Member => {
            let ben = Elsewhere::joined_with(mac, |app| vouching.builder(app)).await;
            stands(&ben.handle, RelayVouch::Valid, Some(END)).await;
            vouching.away(ben).await
        }
        _ => vouching.phone_away().await,
    };
    match cut {
        CutOff::Device => {
            let (operation, _) = mac.remove_device(phone.handle.device_id()).await.unwrap();
            landed(mac, operation).await;
        }
        CutOff::Member => {
            let person = member(&phone.handle).await;
            let operation = mac.remove_member(&person).await.unwrap();
            landed(mac, operation).await;
        }
        CutOff::Keys => drop(mac.replace_member_keys().await.unwrap()),
        CutOff::Replaced => unreachable!("a replaced phone's vouch goes on"),
    }
    let mut status = phone.handle.test_sync_status();
    phone.handle.sync_now();
    within(status.wait_for(|status| says(cut, &status.state))).await.unwrap();
    vouching.house.relay.until(|_| !vouching.vouches()).await;
    vouching.house.close(phone).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_phone_that_is_cut_off_vouches_no_more;
    a_removed_phone_vouches_no_more(CutOff::Device);
    a_phone_of_a_removed_member_vouches_no_more(CutOff::Member);
    a_phone_with_the_members_earlier_keys_vouches_no_more(CutOff::Keys);
}

/// The phone resets itself through the relay, which its own vouch alone opens. The
/// new installation has another device id and the same key, so the vouch goes on.
/// Once Ana removes the new device too, it ends, at the latest once the Mac was at the
/// relay for ten minutes: the device that was reset hears no stop.
#[tokio::test]
async fn a_phone_that_resets_itself_keeps_its_vouch() {
    let clock = Arc::new(FixedClock::new(SystemClock.now()));
    let vouching = Vouching::at(clock.clone()).await;
    let Elsewhere { app, handle, _root } = vouching.phone_away().await;
    let (store, before, phone) = (handle.store_id(), handle.device_id(), vouching.phone());
    handle.close().await.unwrap();
    let handle = vouching.builder(&app).reset_device(store, "Ana’s phone", |_| ()).await.unwrap();
    assert_ne!(handle.device_id(), before);
    let device = Elsewhere::syncing(app, _root, handle).await;
    stands(&device.handle, RelayVouch::Valid, Some(END)).await;
    assert_eq!(vouching.phone(), phone);
    assert!(vouching.vouches());
    let mac = &vouching.house.mac;
    let (operation, _) = mac.remove_device(device.handle.device_id()).await.unwrap();
    landed(mac, operation).await;
    let mut status = device.handle.test_sync_status();
    device.handle.sync_now();
    within(status.wait_for(|status| says(CutOff::Device, &status.state))).await.unwrap();
    vouching.ends(&clock).await;
    vouching.house.close(device).await;
}

/// Ana deletes the store from her phone, whose one way is the relay on its own
/// vouch. The deletion ends, and then the vouch does, at the latest once the Mac
/// was at the relay for ten minutes: the phone asks for nothing more.
#[tokio::test]
async fn a_phone_deletes_its_store_through_its_own_vouch() {
    let clock = Arc::new(FixedClock::new(SystemClock.now()));
    let vouching = Vouching::at(clock.clone()).await;
    let phone = vouching.phone_away().await;
    phone.handle.delete_store(IfUnsent::Refuse, |_| ()).await.unwrap();
    passed(&vouching.house.mac).await;
    vouching.ends(&clock).await;
    vouching.house.mac.close().await.unwrap();
}
