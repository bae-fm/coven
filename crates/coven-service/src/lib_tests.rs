//! A household at the service, for the tests: its library in memory, and its
//! devices.

use crate::protocol::{
    read_answer, signed_request, Message, ObjectNote, Progress, Reply, Request, Upload,
};
use crate::test_utils::{MemoryHost, Supplier};
use crate::{part_count, part_size, Library, MembershipChange, Region, ServiceSettings};
use coven_crypto::{
    AccessKeys, AccessStatement, CodeStatement, Keeper, MemberKeys, PermitKeys, StoragePermit,
};
use coven_format::path::ObjectPath;
use coven_foundation::clock::FixedClock;
use coven_foundation::id_source::{DeviceId, MemberId, ObjectId, SequentialIds, StoreId};
use futures_util::FutureExt;
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use uuid::Uuid;

pub(crate) const STORE: StoreId = StoreId(Uuid::from_u128(0x5d0c));
pub(crate) const ADDRESS: &str = "https://storage.example";
/// When the tests begin, in Unix seconds.
pub(crate) const NOW: u64 = 1_800_000_000;
/// The day's length in seconds.
pub(crate) const DAY: u64 = 24 * 60 * 60;
/// A thousand million bytes.
pub(crate) const GB: u64 = 1_000_000_000;

pub(crate) struct Household {
    pub(crate) library: Library<MemoryHost>,
    pub(crate) clock: Arc<FixedClock>,
    pub(crate) supplier: Arc<Supplier>,
    pub(crate) permits: PermitKeys,
    /// The founder's device.
    pub(crate) ana: Device,
}

/// A device with its member's pair.
#[derive(Clone)]
pub(crate) struct Device {
    pub(crate) member: MemberId,
    pub(crate) keys: MemberKeys,
    pub(crate) device: DeviceId,
    pub(crate) access: AccessKeys,
    /// The code by which it joins.
    pub(crate) code: Option<CodeStatement>,
}

impl Device {
    /// Device `device` of member `member`, whose pair `seed` makes.
    pub(crate) fn new(member: u128, seed: u8, device: u64) -> Self {
        Self {
            member: MemberId(Uuid::from_u128(member)),
            keys: MemberKeys::from_seed(seed),
            device: DeviceId(device),
            access: AccessKeys::generate().unwrap(),
            code: None,
        }
    }

    pub(crate) fn file(&self, number: u128) -> ObjectPath {
        ObjectPath::file(STORE, self.device, ObjectId(Uuid::from_u128(number)))
    }

    pub(crate) fn admission(&self, admin: bool) -> MembershipChange {
        MembershipChange::AdmitMember {
            member: self.member,
            signing: self.keys.public_keys().signing,
            admin,
            device: self.device,
        }
    }
}

pub(crate) fn slot(number: u64) -> ObjectPath {
    ObjectPath::slot(STORE, NonZeroU64::new(number).unwrap())
}

impl Household {
    /// The service with no library yet.
    pub(crate) fn unmade() -> Self {
        let clock = Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(NOW)));
        let supplier = Arc::new(Supplier::new("https://supplier.example".into(), clock.clone()));
        let host = MemoryHost::new(clock.clone(), Arc::new(SequentialIds::new()), supplier.clone());
        let permits = PermitKeys::generate().unwrap();
        let settings = ServiceSettings {
            address: ADDRESS.into(),
            permits: permits.public(),
            listing_page: 2,
            link_bytes: 8 * 1024 * 1024,
        };
        let library = Library::new(host, settings, STORE);
        Self { library, clock, supplier, permits, ana: Device::new(0xa, 1, 1) }
    }

    /// A library of `amount` bytes that Ana founded and whose first slot she
    /// created, open for a year.
    pub(crate) fn with_amount(amount: u64) -> Self {
        let household = Self::unmade();
        let permit = household.permit(1, amount, NOW + 365 * DAY);
        assert_eq!(household.ask(&household.ana, Request::Make { permit }), Reply::Done);
        household.create(&household.ana, slot(1), ObjectNote::Plain, b"the store");
        household
    }

    pub(crate) fn permit(&self, number: u64, amount: u64, ends_at: u64) -> String {
        StoragePermit::sign(&self.permits, STORE, number, amount, ends_at).to_string()
    }

    /// The body of a request of `who`.
    pub(crate) fn body(&self, who: &Device, request: Request, bytes: &[u8]) -> Vec<u8> {
        let keeper = Keeper::Service(ADDRESS);
        let access = who.access.public();
        let statement =
            AccessStatement::sign(who.member, &who.keys, STORE, keeper, who.device, &access);
        let time = self.library.now();
        let message =
            Message { time, statements: vec![statement], code: who.code.clone(), request };
        signed_request(&who.access, ADDRESS, STORE, &message, bytes).unwrap()
    }

    pub(crate) fn ask_with(
        &self,
        who: &Device,
        request: Request,
        bytes: &[u8],
    ) -> (Reply, Vec<u8>) {
        let body = self.body(who, request, bytes);
        let answer = self.library.answer(Region::Europe, &body).now_or_never().unwrap();
        let (reply, bytes) = read_answer(&answer).unwrap();
        (reply, bytes.to_vec())
    }

    pub(crate) fn ask(&self, who: &Device, request: Request) -> Reply {
        self.ask_with(who, request, b"").0
    }

    /// Create a small object, and answer the service's reply.
    pub(crate) fn try_create(
        &self,
        who: &Device,
        path: ObjectPath,
        note: ObjectNote,
        bytes: &[u8],
    ) -> Reply {
        self.ask_with(who, Request::Create { path, note }, bytes).0
    }

    pub(crate) fn create(&self, who: &Device, path: ObjectPath, note: ObjectNote, bytes: &[u8]) {
        let reply = self.try_create(who, path, note, bytes);
        assert!(matches!(reply, Reply::Created(_)), "{reply:?}");
    }

    /// Make a change of who belongs to the store, in slot `number`.
    pub(crate) fn change(&self, who: &Device, number: u64, change: MembershipChange) {
        self.create(who, slot(number), ObjectNote::Membership(change), b"an entry");
    }

    pub(crate) fn begin(&self, who: &Device, upload: &Upload) -> Reply {
        let upload = upload.clone();
        self.ask(who, Request::BeginUpload { upload, note: ObjectNote::Plain })
    }

    /// Send the part `number` of `bytes` by a link that the service signs.
    pub(crate) fn send_part(&self, who: &Device, upload: &Upload, number: u32, bytes: &[u8]) {
        let (size, start) = (part_size(upload.size), u64::from(number - 1));
        let start = (start * size) as usize;
        let part = &bytes[start..bytes.len().min(start + size as usize)];
        let sha256: [u8; 32] = Sha256::digest(part).into();
        let request = Request::SignPart { upload: upload.clone(), number, sha256 };
        let reply = self.ask(who, request);
        let Reply::SendPartTo { url } = reply else { panic!("{reply:?}") };
        let sent = self.supplier.answer("PUT", &url, &part_headers(part), part).unwrap();
        assert_eq!(sent.status, 200);
    }

    /// Send `bytes` in parts, all but the last step.
    pub(crate) fn send(&self, who: &Device, upload: &Upload, bytes: &[u8]) {
        assert_eq!(self.begin(who, upload), Reply::Done);
        for number in 1..=part_count(upload.size) {
            self.send_part(who, upload, number, bytes);
        }
        let all = Progress::Parts((1..=part_count(upload.size)).collect());
        let resumed = self.ask(who, Request::ResumeUpload(upload.clone()));
        assert_eq!(resumed, Reply::Resumed(all));
    }

    /// The bytes at `path`, read by the links that the service signs.
    pub(crate) fn read_at(&self, who: &Device, path: ObjectPath) -> Vec<u8> {
        let (mut bytes, mut range) = (Vec::new(), None);
        loop {
            let reply = self.ask(who, Request::Read { path: path.clone(), range });
            let Reply::ReadAt { object, url, range: (start, end) } = reply else {
                panic!("{reply:?}")
            };
            assert_eq!(start, bytes.len() as u64);
            let header = [("range".to_owned(), format!("bytes={start}-{}", end - 1))];
            bytes.extend(self.supplier.answer("GET", &url, &header, b"").unwrap().body);
            if end == object.size {
                return bytes;
            }
            range = Some((end, object.size));
        }
    }

    pub(crate) fn used(&self) -> u64 {
        match self.ask(&self.ana, Request::Amount) {
            Reply::Amount(amount) => amount.used,
            reply => panic!("{reply:?}"),
        }
    }

    pub(crate) fn tidy(&self) {
        self.library.tidy().now_or_never().unwrap().unwrap();
    }
}

/// The headers that a part's link signs.
pub(crate) fn part_headers(part: &[u8]) -> Vec<(String, String)> {
    use base64::Engine;
    let sum = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(part));
    vec![("content-length".into(), part.len().to_string()), ("x-amz-checksum-sha256".into(), sum)]
}

/// An upload of `size` bytes to `path`.
pub(crate) fn upload(path: ObjectPath, size: usize) -> Upload {
    Upload { path, id: Uuid::from_u128(0xfeed), size: size as u64 }
}
