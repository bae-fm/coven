//! The suites on a storage service that runs elsewhere, with its own supplier
//! (spec/coven.md Appendix E.14). Each test makes a store of its own there,
//! and deletes the store's objects when it passes. The floor's pointer stays
//! in the service, since no device may delete one.

use super::*;
use crate::providers::tests::{read_live_settings, sequence_live};
use coven_crypto::{PermitKeys, StoragePermit};
use coven_foundation::clock::{Clock, SystemClock};
use coven_foundation::id_source::IdSource;

/// A store of this run's own at the service, and its founder's two devices.
struct Live {
    address: ServiceAddress,
    store: StoreId,
    access: AccessKeys,
    ana: Arc<StorageConnection>,
    phone: Arc<StorageConnection>,
}

impl Live {
    /// The store, made with a permit for a gigabyte, with no slot yet.
    async fn made() -> Self {
        let (address, permits) = read_live_settings("COVEN_LIVE_SERVICE_ENV", |settings| {
            let address = settings.take("COVEN_LIVE_SERVICE_ADDRESS");
            let permits = settings.take("COVEN_LIVE_SERVICE_PERMIT_KEY");
            (ServiceAddress::new(address.as_str()), PermitKeys::parse(&permits))
        });
        let (address, permits) = (address.unwrap(), permits.expect("the permit key's digits"));
        let store = StoreId(UuidIds.new_id());
        let access = AccessKeys::generate().unwrap();
        let ana = Self::connect(&address, store, ANA, access.clone()).await;
        let phone =
            Self::connect(&address, store, ANAS_PHONE, AccessKeys::generate().unwrap()).await;
        let day = SystemClock.now().duration_since(UNIX_EPOCH).unwrap().as_secs() + DAY;
        let permit = StoragePermit::sign(&permits, store, 1, GB, day).to_string();
        ana.make_store(&permit).await.unwrap();
        Self { address, store, access, ana, phone }
    }

    async fn connect(
        address: &ServiceAddress,
        store: StoreId,
        device: DeviceId,
        access: AccessKeys,
    ) -> Arc<StorageConnection> {
        let introduced = Arc::new(Introduced::new(store, device));
        connect_as(address, Arc::new(SystemClock), access, introduced).await
    }

    /// The store with its first slot, and the phone registered in the second.
    async fn with_devices() -> Self {
        let live = Self::made().await;
        live.ana.create(&live.slot(1), b"the store").await.unwrap();
        let added = ObjectNote::Membership(MembershipChange::AddDevice { replaces: None });
        let unheard = ByteProgress::unread();
        live.phone.create_reporting(&live.slot(2), b"an entry", &added, &unheard).await.unwrap();
        live
    }

    fn slot(&self, number: u64) -> ObjectPath {
        ObjectPath::slot(self.store, NonZeroU64::new(number).unwrap())
    }

    fn file(&self, number: u128) -> ObjectPath {
        ObjectPath::file(self.store, ANA, ObjectId(Uuid::from_u128(number)))
    }

    fn suites(&self) -> Conformance {
        Conformance::new(self.ana.clone(), self.store).with_other_device(self.phone.clone())
    }

    /// What the store has, without the floor's pointer.
    async fn stored(&self) -> Vec<ObjectPath> {
        let listed = self.ana.list(&ObjectPrefix::all(self.store)).await.unwrap();
        listed.into_iter().map(|object| object.path).filter(|path| !path.is_replaceable()).collect()
    }

    /// Delete what the run stored.
    async fn end(self) {
        for path in self.stored().await {
            self.ana.delete(&path).await.unwrap();
        }
        assert_eq!(self.stored().await, []);
    }
}

#[tokio::test]
#[ignore = "COVEN_LIVE_SERVICE_ENV: a storage service whose permits this run can sign"]
async fn service_live_suites() {
    let live = Live::with_devices().await;
    live.suites().run().await.unwrap();
    live.end().await;

    let live = Live::made().await;
    let claimants = [live.ana.clone() as Arc<dyn Storage>, live.ana.clone(), live.ana.clone()];
    live.suites().creation_race(claimants).await.unwrap();
    live.end().await;

    let live = Live::with_devices().await;
    live.suites().conditional_floor_replace().await;
    live.end().await;
}

/// The races that each provider runs (`sequence-live.md`), between eight
/// connections of the store's first device.
#[tokio::test]
#[ignore = "COVEN_LIVE_SERVICE_ENV: a storage service whose permits this run can sign"]
async fn service_live_sequence() {
    let live = Live::made().await;
    let mut writers = Vec::new();
    for _ in 0..8 {
        let access = live.access.clone();
        let writer = Live::connect(&live.address, live.store, ANA, access).await;
        writers.push(writer as Arc<dyn Storage>);
    }
    let (first, second) = (writers[0].as_ref(), writers[1].as_ref());
    sequence_live::lost_replies(&SystemClock, first, second, live.store).await.unwrap();
    sequence_live::slots(&SystemClock, &writers, live.store).await.unwrap();
    sequence_live::floor(&SystemClock, &writers, live.store, sequence_live::AllRefused::Fails)
        .await
        .unwrap();
    live.end().await;
}

/// A large object goes to the supplier by links, goes on from the parts that
/// the supplier has, and comes back whole and in ranges. An upload that its
/// device aborts is gone.
#[tokio::test]
#[ignore = "COVEN_LIVE_SERVICE_ENV: a storage service whose permits this run can sign"]
async fn service_live_large_object() {
    let live = Live::with_devices().await;
    let bytes = patterned(2 * PART + 5);
    let (path, length) = (live.file(1), bytes.len() as u64);
    let mut upload = live.ana.begin_upload(&path, length).await.unwrap();
    live.ana.resume_upload(&mut upload).await.unwrap();
    let recorded = upload.encode().unwrap();
    live.ana.upload_part(&mut upload, &bytes[..PART]).await.unwrap();
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    live.ana.resume_upload(&mut upload).await.unwrap();
    assert_eq!(upload.confirmed_bytes(), PART as u64);
    live.ana.upload_part(&mut upload, &bytes[PART..2 * PART]).await.unwrap();
    live.ana.upload_part(&mut upload, &bytes[2 * PART..]).await.unwrap();
    live.ana.finish_upload(&mut upload).await.unwrap();
    assert_eq!(live.phone.status(&path).await.unwrap().unwrap().size, length);
    assert!(live.phone.read(&path).await.unwrap() == bytes, "the object's bytes changed");
    let (start, end) = (PART - 3, PART + 70_000);
    let range = ByteRange::new(start as u64, end as u64).unwrap();
    let read = live.phone.read_range(&path, range).await.unwrap();
    assert!(read == bytes[start..end], "the range's bytes changed");

    let mut left = live.ana.begin_upload(&live.file(2), length).await.unwrap();
    live.ana.resume_upload(&mut left).await.unwrap();
    live.ana.upload_part(&mut left, &bytes[..PART]).await.unwrap();
    live.ana.abort_upload(&left).await.unwrap();
    let ended = live.ana.resume_upload(&mut left).await.unwrap_err();
    assert_eq!(ended.failure(), StorageFailure::SessionExpired);
    live.end().await;
}

/// The service ends the uploads that a device left, first as the device asks
/// for its own and then as a slot removes the device, which hears why.
#[tokio::test]
#[ignore = "COVEN_LIVE_SERVICE_ENV: a storage service whose permits this run can sign"]
async fn service_live_ended_uploads() {
    let live = Live::with_devices().await;
    let file = |number| ObjectPath::file(live.store, ANAS_PHONE, ObjectId(Uuid::from_u128(number)));
    let length = 2 * PART as u64 + 5;
    let mut left = live.phone.begin_upload(&file(1), length).await.unwrap();
    live.phone.resume_upload(&mut left).await.unwrap();
    live.phone.end_device_uploads(live.store, ANAS_PHONE).await.unwrap();
    let ended = live.phone.resume_upload(&mut left).await.unwrap_err();
    assert_eq!(ended.failure(), StorageFailure::SessionExpired);

    // An upload under way counts as used, and its end gives the room back.
    let used = async || live.ana.storage_amount().await.unwrap().used;
    let before = used().await;
    let mut left = live.phone.begin_upload(&file(2), length).await.unwrap();
    live.phone.resume_upload(&mut left).await.unwrap();
    assert_eq!(used().await, before + length);
    let removed = MembershipChange::RemoveDevice { device: ANAS_PHONE };
    let (note, unheard) = (ObjectNote::Membership(removed), ByteProgress::unread());
    live.ana.create_reporting(&live.slot(3), b"an entry", &note, &unheard).await.unwrap();
    assert_eq!(used().await, before + b"an entry".len() as u64);
    let stop =
        KeeperStop { kind: KeeperStopKind::DeviceRemoved, slot: NonZeroU64::new(3).unwrap() };
    let refused = live.phone.resume_upload(&mut left).await.unwrap_err();
    assert_eq!(refused.failure(), StorageFailure::Stopped(stop));
    live.end().await;
}
