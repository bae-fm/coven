use super::*;
use crate::providers::{ProviderConnector, StorageConnector};
use crate::test_utils::{Conformance, ServiceFault, StorageServiceFake, UnrestrictedPublications};
use coven_crypto::{AccessKey, AccessStatement, CodeStatement, Keeper, MemberKeys};
use coven_foundation::clock::FixedClock;
use coven_foundation::id_source::{MemberId, ObjectId, UuidIds};
use coven_service::test_utils::SupplierFault;
use std::num::NonZeroU64;

#[cfg(not(any(target_os = "ios", target_os = "android")))]
#[path = "storage_service_live_tests.rs"]
mod live;

const STORE: StoreId = StoreId(Uuid::from_u128(0x5e));
const ANA: DeviceId = DeviceId(31);
const ANAS_PHONE: DeviceId = DeviceId(32);
const MEMBER: MemberId = MemberId(Uuid::from_u128(0xa));
const GB: u64 = 1_000_000_000;
const DAY: u64 = 24 * 60 * 60;
/// When the tests begin, in Unix seconds.
const NOW: u64 = 1_800_000_000;
/// The bytes of each part, but the last, of these tests' objects.
const PART: usize = 8 * 1024 * 1024;

/// A device that says who it is, and records a stop.
struct Introduced {
    store: StoreId,
    device: DeviceId,
    /// The seeds of its member's pairs, by which its next requests say who it
    /// is. Each but the last counts for one request.
    pairs: Mutex<Vec<u8>>,
    stop: Mutex<Option<KeeperStop>>,
}

#[async_trait::async_trait]
impl Introduction for Introduced {
    fn store(&self) -> StoreId {
        self.store
    }
    async fn statements(
        &self,
        keeper: Keeper<'_>,
        access: &AccessKey,
    ) -> Result<Vec<AccessStatement>, StorageError> {
        let keys = {
            let mut pairs = lock_unpoisoned(&self.pairs);
            MemberKeys::from_seed(if pairs.len() > 1 { pairs.remove(0) } else { pairs[0] })
        };
        Ok(vec![AccessStatement::sign(MEMBER, &keys, self.store, keeper, self.device, access)])
    }
    fn code(&self) -> Option<CodeStatement> {
        None
    }
    async fn stopped(&self, stop: KeeperStop) -> Result<(), StorageError> {
        *lock_unpoisoned(&self.stop) = Some(stop);
        Ok(())
    }
    async fn told(&self, _list: &AddressList) -> Result<(), StorageError> {
        unreachable!("a storage service tells no address list")
    }
}

impl Introduced {
    fn new(store: StoreId, device: DeviceId) -> Self {
        Self { store, device, pairs: Mutex::new(vec![1]), stop: Mutex::new(None) }
    }
}

/// A store at a service, and its founder's two devices.
struct Scene {
    service: StorageServiceFake,
    clock: Arc<FixedClock>,
    ana: Arc<StorageConnection>,
    phone: Arc<StorageConnection>,
    phone_said: Arc<Introduced>,
}

async fn connect(
    service: &StorageServiceFake,
    clock: &Arc<FixedClock>,
    device: DeviceId,
) -> (Arc<StorageConnection>, Arc<Introduced>) {
    let introduced = Arc::new(Introduced::new(STORE, device));
    let access = AccessKeys::generate().unwrap();
    let connected = connect_as(service.address(), clock.clone(), access, introduced.clone()).await;
    (connected, introduced)
}

/// A connection to the service at `address`, by which a device says what
/// `introduced` says.
async fn connect_as(
    address: &ServiceAddress,
    clock: ClockRef,
    access: AccessKeys,
    introduced: Arc<Introduced>,
) -> Arc<StorageConnection> {
    let device = introduced.device;
    ProviderConnector::new(clock, Arc::new(UuidIds))
        .connect(
            StorageConfig::StorageService { address: address.clone() },
            ProviderAuth::StorageService { access, introduction: introduced },
            device,
            Arc::new(UnrestrictedPublications),
            Arc::new(NoCooldown),
            Arc::new(TransferBudget::new(TransferLimits::default())),
        )
        .await
        .unwrap()
}

fn slot(number: u64) -> ObjectPath {
    ObjectPath::slot(STORE, NonZeroU64::new(number).unwrap())
}

fn file(number: u128) -> ObjectPath {
    ObjectPath::file(STORE, ANA, ObjectId(Uuid::from_u128(number)))
}

fn patterned(length: usize) -> Vec<u8> {
    (0..length).map(|at| (at % 251) as u8).collect()
}

impl Scene {
    /// The store, made with a permit for `amount` bytes and with no slot yet.
    async fn made(amount: u64) -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(NOW)));
        let service = StorageServiceFake::start(clock.clone(), Arc::new(UuidIds)).await;
        let (ana, _) = connect(&service, &clock, ANA).await;
        let (phone, phone_said) = connect(&service, &clock, ANAS_PHONE).await;
        ana.make_store(&service.permit(STORE, 1, amount, NOW + 365 * DAY)).await.unwrap();
        Self { service, clock, ana, phone, phone_said }
    }

    /// The store with its first slot, and the phone registered in the second.
    async fn with_amount(amount: u64) -> Self {
        let scene = Self::made(amount).await;
        scene.ana.create(&slot(1), b"the store").await.unwrap();
        let added = ObjectNote::Membership(MembershipChange::AddDevice { replaces: None });
        let unheard = ByteProgress::unread();
        scene.phone.create_reporting(&slot(2), b"an entry", &added, &unheard).await.unwrap();
        scene
    }

    fn suites(&self) -> Conformance {
        Conformance::new(self.ana.clone(), STORE).with_other_device(self.phone.clone())
    }
}

#[tokio::test]
async fn the_service_passes_the_object_suite() {
    let scene = Scene::with_amount(GB).await;
    scene.suites().run().await.unwrap();
    assert_eq!(scene.service.take_failures(STORE), Vec::<String>::new());
}

#[tokio::test]
async fn one_of_three_racing_creates_takes_a_slot() {
    let scene = Scene::made(GB).await;
    let claimants = [scene.ana.clone() as Arc<dyn Storage>, scene.ana.clone(), scene.ana.clone()];
    scene.suites().creation_race(claimants).await.unwrap();
}

#[tokio::test]
async fn one_of_two_writers_replaces_the_floor() {
    Scene::with_amount(GB).await.suites().conditional_floor_replace().await;
}

#[tokio::test]
async fn a_listing_has_the_time_at_which_each_object_came() {
    let scene = Scene::with_amount(GB).await;
    let at = coven_format::value::StorageTime::since_epoch(Duration::from_secs(NOW));
    let later = async { scene.clock.advance(Duration::from_secs(60)) };
    scene.suites().listing_times(at, later).await;
}

#[tokio::test]
async fn an_upload_that_ended_begins_again() {
    let scene = Scene::with_amount(GB).await;
    let expire = async {
        scene.clock.advance(Duration::from_secs(8 * DAY));
        scene.service.tidy(STORE);
    };
    scene.suites().expired_session(expire).await;
}

#[tokio::test]
async fn a_part_whose_answer_was_lost_is_not_sent_again() {
    let scene = Scene::with_amount(GB).await;
    let lose = async { scene.service.supplier().fail_next("part", SupplierFault::LosesAnswer) };
    scene.suites().lost_part_reply(PART, lose).await;
}

#[tokio::test]
async fn a_large_object_goes_by_signed_links_and_is_read_whole_and_in_ranges() {
    let scene = Scene::with_amount(GB).await;
    let bytes = patterned(2 * PART + 5);
    scene.ana.create(&file(1), &bytes).await.unwrap();
    assert_eq!(scene.service.supplier().version_sizes(), [bytes.len()]);
    assert_eq!(scene.phone.read(&file(1)).await.unwrap(), bytes);
    let (start, end) = (PART - 3, PART + 70_000);
    let range = ByteRange::new(start as u64, end as u64).unwrap();
    assert_eq!(scene.phone.read_range(&file(1), range).await.unwrap(), bytes[start..end]);
    let past = ByteRange::new(3, bytes.len() as u64 + 1).unwrap();
    let refused = scene.phone.read_range(&file(1), past).await.unwrap_err();
    assert_eq!(refused.failure(), StorageFailure::InvalidRange);
}

/// Ana removes her phone while it reads a large object. The phone gets what
/// the link that it has gives, and no other link.
#[tokio::test]
async fn a_removed_device_gets_no_more_of_a_read() {
    let scene = Scene::with_amount(GB).await;
    scene.ana.create(&file(1), &patterned(2 * PART)).await.unwrap();
    let mut reading = scene.phone.stream_object(&file(1), None).await.unwrap();
    let removed = ObjectNote::Membership(MembershipChange::RemoveDevice { device: ANAS_PHONE });
    let unheard = ByteProgress::unread();
    scene.ana.create_reporting(&slot(3), b"a removal", &removed, &unheard).await.unwrap();
    let (mut received, mut chunk) = (0, vec![0; 64 * 1024]);
    let error = loop {
        match reading.read(&mut chunk).await {
            Ok(read) => received += read,
            Err(error) => break error,
        }
    };
    assert_eq!(received, PART);
    assert!(matches!(error.failure(), StorageFailure::Stopped(_)), "{error:?}");
}

#[tokio::test]
async fn a_lost_answer_to_a_finish_settles_on_the_next() {
    let scene = Scene::with_amount(GB).await;
    let bytes = patterned(PART + 1);
    let mut upload = scene.ana.begin_upload(&file(1), bytes.len() as u64).await.unwrap();
    scene.ana.resume_upload(&mut upload).await.unwrap();
    scene.ana.upload_part(&mut upload, &bytes[..PART]).await.unwrap();
    scene.ana.upload_part(&mut upload, &bytes[PART..]).await.unwrap();
    let recorded = upload.encode().unwrap();
    scene.service.fail_next(ServiceFault::LosesAnswer);
    let lost = scene.ana.finish_upload(&mut upload).await.unwrap_err();
    assert_eq!((lost.failure(), lost.refused()), (StorageFailure::Network, false));
    let mut upload = UploadSession::decode(recorded.as_bytes()).unwrap();
    scene.ana.resume_upload(&mut upload).await.unwrap();
    assert!(upload.is_complete());
    assert_eq!(scene.ana.read(&file(1)).await.unwrap(), bytes);
}

#[tokio::test]
async fn a_lost_answer_to_a_begin_leaves_one_upload() {
    let scene = Scene::with_amount(GB).await;
    let mut upload = scene.ana.begin_upload(&file(1), PART as u64).await.unwrap();
    scene.service.fail_next(ServiceFault::LosesAnswer);
    scene.ana.resume_upload(&mut upload).await.unwrap_err();
    scene.ana.resume_upload(&mut upload).await.unwrap();
    assert_eq!(scene.service.supplier().upload_count(), 1);
    scene.ana.abort_upload(&upload).await.unwrap();
    scene.service.tidy(STORE);
    assert_eq!(scene.service.supplier().upload_count(), 0);
}

#[tokio::test]
async fn a_device_ends_what_it_left() {
    let scene = Scene::with_amount(GB).await;
    let mut upload = scene.ana.begin_upload(&file(1), PART as u64).await.unwrap();
    scene.ana.resume_upload(&mut upload).await.unwrap();
    scene.ana.end_device_uploads(STORE, ANA).await.unwrap();
    let ended = scene.ana.resume_upload(&mut upload).await.unwrap_err();
    assert_eq!(ended.failure(), StorageFailure::SessionExpired);
}

#[tokio::test]
async fn a_listing_follows_each_page() {
    let scene = Scene::with_amount(GB).await;
    for number in 0..3 {
        scene.ana.create(&file(number), b"one").await.unwrap();
    }
    let files = scene.phone.list(&ObjectPrefix::files(STORE)).await.unwrap();
    assert_eq!(files.len(), 3);
}

#[tokio::test]
async fn a_removed_device_hears_it_during_an_upload() {
    let scene = Scene::with_amount(GB).await;
    let path = ObjectPath::file(STORE, ANAS_PHONE, ObjectId(Uuid::from_u128(1)));
    let bytes = patterned(PART + 1);
    let mut upload = scene.phone.begin_upload(&path, bytes.len() as u64).await.unwrap();
    scene.phone.resume_upload(&mut upload).await.unwrap();
    scene.phone.upload_part(&mut upload, &bytes[..PART]).await.unwrap();
    let removed = ObjectNote::Membership(MembershipChange::RemoveDevice { device: ANAS_PHONE });
    let unheard = ByteProgress::unread();
    scene.ana.create_reporting(&slot(3), b"a removal", &removed, &unheard).await.unwrap();
    let error = scene.phone.upload_part(&mut upload, &bytes[PART..]).await.unwrap_err();
    let stop =
        KeeperStop { kind: KeeperStopKind::DeviceRemoved, slot: NonZeroU64::new(3).unwrap() };
    assert_eq!(error.failure(), StorageFailure::Stopped(stop));
    assert_eq!(*lock_unpoisoned(&scene.phone_said.stop), Some(stop));
}

#[tokio::test]
async fn a_wrong_clock_is_corrected_once() {
    let scene = Scene::with_amount(GB).await;
    let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(NOW - 3 * DAY)));
    let (late, _) = connect(&scene.service, &clock, ANA).await;
    let before = scene.service.requests();
    assert!(late.status(&slot(1)).await.unwrap().is_some());
    assert!(late.status(&slot(2)).await.unwrap().is_some());
    assert_eq!(scene.service.requests() - before, 3);
}

/// The clock is three days late, and two requests go out before the service
/// tells the time.
#[tokio::test]
async fn two_requests_together_correct_a_wrong_clock() {
    let scene = Scene::with_amount(GB).await;
    let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(NOW - 3 * DAY)));
    let (late, _) = connect(&scene.service, &clock, ANA).await;
    let before = scene.service.requests();
    let (first, second) = (slot(1), slot(2));
    let (first, second) = tokio::join!(late.status(&first), late.status(&second));
    assert!(first.unwrap().is_some() && second.unwrap().is_some());
    assert_eq!(scene.service.requests() - before, 4);
    assert!(late.status(&slot(1)).await.unwrap().is_some());
    assert_eq!(scene.service.requests() - before, 5);
}

/// Ana's device replaced her keys while a request of its own was under way,
/// which says who it is by the earlier pair. The device goes on with the pair
/// that it has now.
#[tokio::test]
async fn a_request_from_before_a_replacement_stops_nobody() {
    let scene = Scene::with_amount(GB).await;
    let signing = MemberKeys::from_seed(2).public_keys().signing;
    let replaces = MembershipChange::ReplaceMemberKeys { member: MEMBER, signing };
    let (replaces, unheard) = (ObjectNote::Membership(replaces), ByteProgress::unread());
    scene.ana.create_reporting(&slot(3), b"new keys", &replaces, &unheard).await.unwrap();
    let (ana, said) = connect(&scene.service, &scene.clock, ANA).await;
    *lock_unpoisoned(&said.pairs) = vec![1, 2];
    assert!(ana.status(&slot(3)).await.unwrap().is_some());
    assert_eq!(*lock_unpoisoned(&said.stop), None);
}

#[tokio::test]
async fn a_full_store_names_what_is_full_and_takes_slots() {
    let scene = Scene::with_amount(100_000).await;
    scene.ana.create(&file(1), &patterned(60_000)).await.unwrap();
    let full = scene.ana.create(&file(2), &patterned(60_000)).await.unwrap_err();
    let StorageFailure::StorageFull(StorageFull { limit, amount, used }) = full.failure() else {
        panic!("{full:?}")
    };
    assert_eq!((limit, amount), (StorageLimit::Amount, 100_000));
    assert!(full.refused() && !full.retryable());
    assert_eq!(scene.ana.storage_amount().await.unwrap().used, used);
    scene.ana.create(&slot(3), b"a write").await.unwrap();
    let later = scene.service.permit(STORE, 2, GB, NOW + 365 * DAY);
    scene.ana.present_permit(&later).await.unwrap();
    scene.ana.create(&file(2), &patterned(60_000)).await.unwrap();
}

#[tokio::test]
async fn past_the_download_limit_small_objects_go_on() {
    let scene = Scene::with_amount(GB).await;
    scene.ana.create(&file(1), &patterned(100_000)).await.unwrap();
    scene.ana.create(&file(2), b"a small file").await.unwrap();
    scene.service.use_up_downloads(STORE);
    let limited = scene.phone.read(&file(1)).await.unwrap_err();
    assert_eq!(limited.failure(), StorageFailure::RateLimited);
    assert_eq!(limited.retry_after(), None, "the other requests wait for nothing");
    let before = scene.service.requests();
    let range = ByteRange::new(0, 100_000).unwrap();
    let held = scene.phone.read_range(&file(1), range).await.unwrap_err();
    assert_eq!(held.failure(), StorageFailure::RateLimited);
    assert_eq!(scene.service.requests(), before, "the device asks for no large download");
    scene.phone.create(&slot(3), b"a write").await.unwrap();
    assert_eq!(scene.ana.read(&slot(3)).await.unwrap(), b"a write");
    assert_eq!(scene.phone.read(&file(2)).await.unwrap(), b"a small file");
    scene.clock.advance(Duration::from_secs(60 * 60));
    assert_eq!(scene.phone.read(&file(1)).await.unwrap().len(), 100_000);
}
