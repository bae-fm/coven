//! Which phones the computer agrees to, without a relay: a test says what the
//! relay says, and hears what the computer answers.

use super::*;
use crate::computer::{AddressList, CodeStanding, HistoryRead, ObjectChange, Standing};
use crate::test_utils::STORE_ID;
use crate::ObjectPath;
use coven_crypto::{AccessStatement, CodeStatement};
use coven_foundation::clock::{within, Clock, FixedClock};
use coven_foundation::files::{StoreDirAccess, StoreDirectories, StoreLock};
use coven_foundation::id_source::UuidIds;
use coven_foundation::locks::lock_unpoisoned;
use coven_foundation::task::HeardBugs;
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

pub(crate) const PHONE: DeviceId = DeviceId(1);
const TABLET: DeviceId = DeviceId(2);
const KEY: PhoneId = PhoneId([1; 32]);
const ANOTHER: PhoneId = PhoneId([2; 32]);
const THIRD: PhoneId = PhoneId([3; 32]);

/// A history whose devices a test lets in and stops.
struct Devices {
    inside: Mutex<BTreeSet<DeviceId>>,
    changes: watch::Sender<u64>,
}

impl Devices {
    fn stop(&self, device: DeviceId) {
        lock_unpoisoned(&self.inside).remove(&device);
        self.changes.send_modify(|changes| *changes += 1);
    }

    fn register(&self, device: DeviceId) {
        lock_unpoisoned(&self.inside).insert(device);
        self.changes.send_modify(|changes| *changes += 1);
    }
}

#[async_trait::async_trait]
impl ComputerAccess for Devices {
    fn is_in(&self, device: DeviceId) -> bool {
        lock_unpoisoned(&self.inside).contains(&device)
    }
    fn changes(&self) -> u64 {
        *self.changes.borrow()
    }
    async fn changed(&self, since: u64) {
        self.changes.subscribe().wait_for(|changes| *changes != since).await.unwrap();
    }
    fn standing(&self, _: &AccessStatement) -> Standing {
        unreachable!("no device connects")
    }
    fn code(&self, _: &CodeStatement) -> CodeStanding {
        unreachable!("no device connects")
    }
    fn allows(&self, _: DeviceId, _: ObjectChange, _: &ObjectPath) -> bool {
        unreachable!("no device connects")
    }
    fn ends_uploads(&self, _: DeviceId, _: DeviceId) -> bool {
        unreachable!("no device connects")
    }
    async fn read_forward(&self) -> Result<HistoryRead, StorageError> {
        unreachable!("no device connects")
    }
    async fn renumbered(&self, _: &AddressList) -> Result<(), StorageError> {
        unreachable!("no device connects")
    }
}

/// The computer's record of the phones, in a folder of the test's own.
pub(crate) struct Record {
    pub(crate) agreements: Arc<Agreements>,
    devices: Arc<Devices>,
    clock: Arc<FixedClock>,
    lock: StoreLock,
    temp: tempfile::TempDir,
}

impl Record {
    /// Of a store with a phone and a tablet.
    pub(crate) async fn new(clock: Arc<FixedClock>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let layout = StoreDirectories::new(temp.path().into(), HeardBugs::shared());
        let directory = layout.create_store_dir(STORE_ID, &UuidIds).unwrap();
        let lock = directory.lock_for_open().await.unwrap();
        lock.kept_storage().create().unwrap();
        let devices = Arc::new(Devices {
            inside: Mutex::new([PHONE, TABLET].into()),
            changes: watch::channel(0).0,
        });
        let agreements = Arc::new(Self::read(&lock, &devices, &clock));
        Self { agreements, devices, clock, lock, temp }
    }

    /// What a computer that starts reads.
    fn read(lock: &StoreLock, devices: &Arc<Devices>, clock: &Arc<FixedClock>) -> Agreements {
        let (folder, ids) = (lock.kept_storage(), Arc::new(UuidIds));
        Agreements::open(folder, ids, devices.clone(), clock.clone()).unwrap()
    }

    fn restart(&mut self) {
        self.agreements = Arc::new(Self::read(&self.lock, &self.devices, &self.clock));
    }

    fn file(&self) -> std::path::PathBuf {
        self.lock.kept_storage().path().join(NAME)
    }

    /// The phones as the file has them.
    fn saved(&self) -> serde_json::Value {
        let file = std::fs::read(self.file()).unwrap();
        let mut file: serde_json::Value = serde_json::from_slice(&file).unwrap();
        file["phones"].take()
    }

    fn connect(&self) -> Connection {
        let (says, heard) = mpsc::unbounded_channel();
        let (say, said) = mpsc::unbounded_channel();
        let keys = ComputerKeys::generate().unwrap();
        let (agreements, signs) = (self.agreements.clone(), keys.clone());
        let relay = "relay.example.com".parse().unwrap();
        tokio::spawn(async move {
            agreements.reaching(0, agreements.answer(0, &relay, &signs, heard, say)).await;
        });
        Connection { says, said, keys }
    }

    /// Once the computer waits for `seconds` from now, let `pass` of them go by.
    async fn waits(&self, seconds: u64, pass: u64) {
        let waited = async {
            let mut begun = 0;
            loop {
                let (last, end) = self.clock.sleep_begun_after(begun).await;
                if end == self.clock.elapsed() + Duration::from_secs(seconds) {
                    return;
                }
                begun = last;
            }
        };
        within(waited).await.expect("the computer waits");
        self.clock.advance(Duration::from_secs(pass));
    }
}

/// The relay's side of one connection.
struct Connection {
    says: mpsc::UnboundedSender<OfPhones>,
    said: mpsc::UnboundedReceiver<ToRelay>,
    keys: ComputerKeys,
}

impl Connection {
    fn lists(&self, phones: &[PhoneId]) {
        self.says.send(OfPhones::Vouch(phones.iter().copied().collect())).unwrap();
    }

    async fn hears(&mut self) -> ToRelay {
        within(self.said.recv()).await.expect("the computer answers").unwrap()
    }

    /// Whether the computer agrees to `phone`, which answers each message before
    /// too, so none of them led to another one.
    async fn agrees(&mut self, phone: PhoneId) -> bool {
        self.says.send(OfPhones::Asked(phone, [7; 32])).unwrap();
        match self.hears().await {
            ToRelay::Agree(of, [.., 7], signature) => {
                let signed = self.keys.relay_agreement("relay.example.com", &[7; 32], &phone.0);
                assert_eq!((of, &signature), (phone, signed.as_bytes()));
                true
            }
            ToRelay::Disagree(of, [.., 7]) => {
                assert_eq!(of, phone);
                false
            }
            other => panic!("the relay asked for no {other:?}"),
        }
    }
}

impl Agreements {
    /// Keep the id that `device` gives, and answer it, as the computer does.
    pub(crate) async fn give(
        &self,
        device: DeviceId,
        phone: PhoneId,
    ) -> Result<Option<bool>, StorageError> {
        self.keep(device, phone).await?;
        Ok(self.listed(&phone).await)
    }

    /// Wait until the computer has a phone's id.
    pub(crate) async fn until_given(&self) {
        let mut known = self.known.subscribe();
        let given = known.wait_for(|known| !known.phones.phones.is_empty());
        drop(within(given).await.expect("a phone gives its id").unwrap());
    }
}

fn clock() -> Arc<FixedClock> {
    Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1000)))
}

/// The computer agrees to a phone that a device in the store gave, also after a
/// restart, and to no other.
#[tokio::test]
async fn it_agrees_to_a_phone_of_a_device_that_is_in() {
    let mut record = Record::new(clock()).await;
    assert!(!record.connect().agrees(KEY).await);
    assert_eq!(record.agreements.give(PHONE, KEY).await.unwrap(), None);
    record.restart();
    let mut relay = record.connect();
    assert!(relay.agrees(KEY).await && !relay.agrees(ANOTHER).await);
    relay.lists(&[KEY]);
    assert!(relay.agrees(KEY).await);
    assert_eq!(record.agreements.give(PHONE, KEY).await.unwrap(), Some(true));
    assert_eq!(record.agreements.give(TABLET, ANOTHER).await.unwrap(), Some(false));
    record.devices.stop(PHONE);
    assert!(!relay.agrees(KEY).await && relay.agrees(ANOTHER).await);
}

/// A phone can hear of its vouch before the computer hears the relay's list. The
/// computer says that a vouch is over only once a list had it, and a later one hasn't
/// (`RelayAgreement.standing_vouch_not_denied`, `ended_vouch_denied`).
#[tokio::test]
async fn a_vouch_that_no_list_has_yet_is_not_over() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    let mut relay = record.connect();
    relay.lists(&[]);
    for (lists, answer) in
        [(None, None), (Some(&[][..]), None), (Some(&[KEY]), Some(true)), (Some(&[]), Some(false))]
    {
        match lists {
            None => assert!(relay.agrees(KEY).await),
            Some(phones) => relay.lists(phones),
        }
        // The answer to this one says that the computer took the list.
        assert!(!relay.agrees(ANOTHER).await);
        assert_eq!(record.agreements.give(PHONE, KEY).await.unwrap(), answer, "{lists:?}");
    }
    assert!(relay.agrees(KEY).await);
    drop(relay);
    within(
        record
            .agreements
            .known
            .subscribe()
            .wait_for(|known| matches!(known.said.heard, Heard::Away)),
    )
    .await
    .unwrap()
    .unwrap();
    let mut relay = record.connect();
    relay.lists(&[]);
    assert!(!relay.agrees(ANOTHER).await);
    assert_eq!(record.agreements.give(PHONE, KEY).await.unwrap(), Some(false));
}

/// A removed phone hears its stop first, and then the computer withdraws. Another
/// phone's id changes nothing of it.
#[tokio::test]
async fn a_withdrawal_follows_the_stop_that_the_phone_heard() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    assert!(relay.agrees(KEY).await);
    record.devices.stop(PHONE);
    record.agreements.give(TABLET, ANOTHER).await.unwrap();
    assert!(!relay.agrees(KEY).await, "nothing was withdrawn yet");
    record.agreements.told_stop([PHONE]);
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
    // It goes out once, until the relay answers.
    assert!(!relay.agrees(KEY).await);
    relay.lists(&[]);
    relay.says.send(OfPhones::Ended(KEY)).unwrap();
    assert!(relay.agrees(ANOTHER).await);
    // The next write of the file drops the id. The tablet's earlier one stays.
    assert_eq!(
        record.saved(),
        serde_json::json!({ KEY.to_string(): [1], ANOTHER.to_string(): [2] })
    );
    record.agreements.give(TABLET, THIRD).await.unwrap();
    let phones = serde_json::json!({ ANOTHER.to_string(): [2], THIRD.to_string(): [2] });
    assert_eq!(record.saved(), phones);
}

/// A device gives a new key, as when its phone lost the one before. The vouch by the
/// earlier key goes on, for the new one may have none yet.
#[tokio::test]
async fn an_earlier_key_of_a_device_that_is_in_keeps_its_vouch() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    record.agreements.give(PHONE, ANOTHER).await.unwrap();
    assert!(relay.agrees(KEY).await && relay.agrees(ANOTHER).await);
    record.devices.stop(PHONE);
    record.agreements.told_stop([PHONE]);
    relay.lists(&[KEY, ANOTHER]);
    let ended = [relay.hears().await, relay.hears().await];
    assert_eq!(ended, [ToRelay::EndAgreement(KEY), ToRelay::EndAgreement(ANOTHER)]);
}

/// A phone can give its key as more than one device of the store. Each of them hears
/// its stop before the computer withdraws.
#[tokio::test]
async fn each_device_of_a_key_hears_its_stop_first() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    record.devices.stop(PHONE);
    record.agreements.told_stop([PHONE]);
    record.agreements.give(TABLET, KEY).await.unwrap();
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    assert!(relay.agrees(KEY).await);
    record.devices.stop(TABLET);
    assert!(!relay.agrees(KEY).await, "nothing was withdrawn yet");
    record.agreements.told_stop([TABLET]);
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
}

/// A phone that is off doesn't hold its vouch for long. The time counts while the
/// computer is connected to the relay, and begins again with each connection.
#[tokio::test]
async fn a_phone_that_is_away_has_ten_minutes_of_the_relay() {
    let mut record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    record.devices.stop(PHONE);
    let relay = record.connect();
    relay.lists(&[KEY]);
    record.waits(600, 500).await;
    drop(relay);
    record.restart();
    record.clock.advance(Duration::from_secs(900));
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    assert!(!relay.agrees(KEY).await, "nothing was withdrawn yet");
    record.waits(600, 600).await;
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
}

/// The relay that failed to end an agreement is asked again after a second, and
/// then after two.
#[tokio::test]
async fn a_withdrawal_goes_out_again_after_the_relay_failed() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    record.devices.stop(PHONE);
    record.agreements.told_stop([PHONE]);
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    for seconds in [1, 2] {
        assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
        relay.says.send(OfPhones::NotEnded(KEY)).unwrap();
        record.waits(seconds, seconds).await;
    }
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
}

/// A phone that left and paired again vouches at once, and nothing ends that vouch
/// (`RelayAgreement.last_agreement_stands`).
#[tokio::test]
async fn a_phone_that_paired_again_vouches_while_the_withdrawal_is_on_its_way() {
    let record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    record.devices.stop(PHONE);
    record.agreements.told_stop([PHONE]);
    let mut relay = record.connect();
    relay.lists(&[KEY]);
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(KEY));
    record.devices.register(DeviceId(3));
    let pair_again = || record.agreements.give(DeviceId(3), KEY);
    pair_again().await.unwrap();
    assert!(relay.agrees(KEY).await);
    // This list is from before the withdrawal.
    relay.lists(&[KEY]);
    relay.lists(&[]);
    relay.says.send(OfPhones::Ended(KEY)).unwrap();
    assert!(!relay.agrees(ANOTHER).await);
    assert_eq!(pair_again().await.unwrap(), None);
    relay.lists(&[KEY]);
    assert!(!relay.agrees(ANOTHER).await);
    assert_eq!(pair_again().await.unwrap(), Some(true));
}

/// With a damaged file the computer begins with no phone. One that is in gives its
/// id again before its vouch is withdrawn, and one that is out doesn't.
#[tokio::test]
async fn a_damaged_file_keeps_the_vouch_of_a_phone_that_comes_back() {
    let mut record = Record::new(clock()).await;
    record.agreements.give(PHONE, KEY).await.unwrap();
    record.agreements.give(TABLET, ANOTHER).await.unwrap();
    std::fs::write(record.file(), b"{\"phones\":{\"1\":").unwrap();
    record.restart();
    record.devices.stop(TABLET);
    let mut relay = record.connect();
    relay.lists(&[KEY, ANOTHER]);
    assert!(!relay.agrees(KEY).await, "nothing was withdrawn yet");
    record.agreements.give(PHONE, KEY).await.unwrap();
    assert!(relay.agrees(KEY).await);
    record.waits(600, 600).await;
    assert_eq!(relay.hears().await, ToRelay::EndAgreement(ANOTHER));
    assert!(relay.agrees(KEY).await);
}

/// An id that can't be saved isn't kept: the phone hears that it failed, and the
/// computer doesn't agree to it.
#[tokio::test]
async fn an_id_that_is_not_saved_is_not_kept() {
    let record = Record::new(clock()).await;
    let folder = record.lock.kept_storage().path().to_owned();
    std::fs::remove_dir_all(&folder).unwrap();
    std::fs::write(&folder, b"in the way").unwrap();
    record.agreements.give(PHONE, KEY).await.unwrap_err();
    assert!(!record.connect().agrees(KEY).await);
    std::fs::remove_file(&folder).unwrap();
    record.lock.kept_storage().create().unwrap();
    record.agreements.give(PHONE, KEY).await.unwrap();
    assert!(record.connect().agrees(KEY).await);
    drop(record.temp);
}
