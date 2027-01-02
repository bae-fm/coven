//! One library at the service: its entry point, and what each request begins
//! with.

use crate::amount::{Permitted, Used};
use crate::bucket::{Bucket, BucketError};
use crate::caller::{
    code_gives, device_may, within, Caller, CallerStanding, CodePlace, CodeState, MadeCode, Need,
};
use crate::host::{Host, RecordChange, Region};
use crate::meter::{Meter, Rate};
use crate::protocol::{
    answer_body, Failed, Message, PermitRefusal, RateLimit, Refusal, Reply, Request, SignedRequest,
    StorageAmount,
};
use crate::records::{self, LibraryRecord, ObjectRecord, Place, LIBRARY, METERS, ROSTER};
use crate::roster::Roster;
use coven_crypto::{AccessStatement, PermitKey, StoragePermit};
use coven_format::invite_end::InviteEnd;
use coven_format::path::ObjectPath;
use coven_foundation::id_source::StoreId;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::cell::RefCell;
use std::time::{Duration, UNIX_EPOCH};

/// How far, in seconds, a device's clock may be from the service's.
const CLOCK_TOLERANCE: u64 = 5 * 60;

/// The requests of one library: a household at work on several devices stays
/// far below it (§20.11).
const REQUESTS: Rate = Rate { most: 10_000, each_second: 5 };

/// How long a library that asked too much waits, in seconds, at least. A
/// shorter wait would have its devices ask again at each request that came
/// back.
const SHORTEST_WAIT: u64 = 60;

/// The longest wait that a library hears. Its next request then hears the rest.
const LONGEST_WAIT: u64 = 60 * 60;

/// The library's meters are recorded once it took this many requests since the
/// last time, or [`UNRECORDED_BYTES`]. A service that stops before it recorded
/// them forgets what was taken since.
const UNRECORDED_REQUESTS: u64 = 100;
const UNRECORDED_BYTES: u64 = 1_000_000_000;

/// What every library of a service has in common.
#[derive(Clone)]
pub struct ServiceSettings {
    /// The service's address as its libraries' locations have it, which each
    /// statement and each request signs.
    pub address: String,
    /// The key that checks the permits.
    pub permits: PermitKey,
    /// The most objects in one page of a listing.
    pub listing_page: usize,
    /// The most bytes that one link to read gives. A device that is removed
    /// during a read gets no further link.
    pub link_bytes: u64,
}

/// One library at the service.
pub struct Library<H> {
    pub(crate) host: H,
    pub(crate) settings: ServiceSettings,
    pub(crate) store: StoreId,
    meters: RefCell<Option<LiveMeters>>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Meters {
    requests: Meter,
    downloads: Meter,
}

/// The meters, with what was taken since they were recorded.
struct LiveMeters {
    meters: Meters,
    requests: u64,
    bytes: u64,
}

/// Why a request gets no more than this.
#[derive(Debug)]
pub(crate) enum Denied {
    Refused(Refusal),
    Failed(Failed),
}

impl From<Refusal> for Denied {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<Failed> for Denied {
    fn from(failed: Failed) -> Self {
        Self::Failed(failed)
    }
}

/// The library and its members as the records have them, and the changes that
/// one request makes.
pub(crate) struct State {
    pub(crate) library: LibraryRecord,
    pub(crate) roster: Roster,
    pub(crate) changes: Vec<RecordChange>,
}

impl State {
    pub(crate) fn put(&mut self, key: String, record: &impl Serialize) {
        self.changes.push(RecordChange::Put(key, json(record)));
    }

    pub(crate) fn remove(&mut self, key: String) {
        self.changes.push(RecordChange::Remove(key));
    }
}

/// An answer: a reply, and an object's bytes after it.
pub(crate) type Answer = (Reply, Vec<u8>);

fn json(record: &impl Serialize) -> Vec<u8> {
    serde_json::to_vec(record).expect("a record has no map with other keys than text")
}

impl<H: Host> Library<H> {
    /// The library of `store`, made or not, over the records of `host`.
    pub fn new(host: H, settings: ServiceSettings, store: StoreId) -> Self {
        Self { host, settings, store, meters: RefCell::new(None) }
    }

    /// The program that runs the library.
    pub fn host(&self) -> &H {
        &self.host
    }

    /// Answer the request with this body, which came from `region`. Returns the
    /// answer's body.
    pub async fn answer(&self, region: Region, body: &[u8]) -> Vec<u8> {
        let (reply, bytes) = match self.answered(region, body).await {
            Ok(answer) => answer,
            Err(Denied::Refused(refusal)) => (Reply::Refused(refusal), Vec::new()),
            Err(Denied::Failed(failed)) => (Reply::Failed(failed), Vec::new()),
        };
        answer_body(&reply, &bytes).expect("a reply has no map with other keys than text")
    }

    async fn answered(&self, region: Region, body: &[u8]) -> Result<Answer, Denied> {
        let malformed = |error| {
            self.host.failed("reading a request", &error);
            Denied::Refused(Refusal::Malformed)
        };
        let signed = SignedRequest::read(body).map_err(malformed)?;
        if let Err(error) = signed.verify(&self.settings.address, self.store) {
            self.host.failed("checking a request's signature", &error);
            return Err(Refusal::NotProven.into());
        }
        let (message, bytes) = signed.message().map_err(malformed)?;
        let now = self.now();
        if message.time.abs_diff(now) > CLOCK_TOLERANCE {
            return Err(Refusal::ClockSkew { now }.into());
        }
        if !within(&message.request, self.store) {
            return Err(Refusal::Malformed.into());
        }
        let caller = Caller::new(&message, signed.access(), self.store, &self.settings.address);
        let Message { request, .. } = message;
        let Some(need) = Need::of(&request, bytes.len()) else {
            return self.permitted(&caller, region, &request);
        };
        let state = self.state()?;
        self.known(&caller, &state)?;
        self.take(RateLimit::Requests, 1, &state.library)?;
        let author = self.judged(&caller, &need)?;
        match request {
            Request::Make { .. } | Request::Present { .. } => Err(Refusal::Malformed.into()),
            Request::Amount => self.amount(),
            Request::Create { path, note } => {
                self.create(&caller, author.as_ref(), path, note, bytes).await
            }
            Request::Replace { path, revision } => {
                self.replace(&caller, author.as_ref(), path, revision, bytes).await
            }
            Request::Status { path } => self.status(path),
            Request::Read { path, range } => self.read(path, range).await,
            Request::List { prefix, after } => self.list(&prefix, after.as_ref()),
            Request::Delete { path } => self.delete(&path),
            Request::DeviceUploads { device } => self.device_uploads(device),
            Request::EndUpload { device, id } => self.end_upload(device, id),
            Request::BeginUpload { upload, note } => {
                self.begin_upload(author_of(author)?.device, upload, note).await
            }
            Request::ResumeUpload(upload) => {
                self.resume_upload(author_of(author)?.device, &upload).await
            }
            Request::SignPart { upload, number, sha256 } => {
                self.sign_part(author_of(author)?.device, &upload, number, &sha256)
            }
            Request::FinishUpload(upload) => {
                self.finish_upload(&caller, author_of(author)?.device, &upload).await
            }
        }
    }

    /// The caller's statement, for a device that is in the store, and its code,
    /// for one that a member gave a code. Anyone else is refused.
    fn known<'a>(
        &self,
        caller: &'a Caller,
        state: &State,
    ) -> Result<(Option<AccessStatement>, Option<MadeCode<'a>>), Denied> {
        let made = caller.made(&state.roster, self.store, &self.settings.address);
        match caller.standing(&state.roster) {
            CallerStanding::Stopped(stop) => Err(Refusal::Stopped(stop).into()),
            CallerStanding::Inside(statement) => Ok((Some(statement), made)),
            CallerStanding::Unknown if made.is_some() => Ok((None, made)),
            CallerStanding::Unknown => Err(Refusal::NotAdmitted { ended: true }.into()),
        }
    }

    /// Whether the caller may do what `need` says. Returns the statement of a
    /// device that is in the store.
    pub(crate) fn judged(
        &self,
        caller: &Caller,
        need: &Need<'_>,
    ) -> Result<Option<AccessStatement>, Denied> {
        let state = self.state()?;
        let (author, made) = self.known(caller, &state)?;
        let roster = &state.roster;
        if author.as_ref().is_some_and(|author| device_may(roster, author.device, need)) {
            return Ok(author);
        }
        let Some(made) = made else { return Err(Refusal::NotAllowed.into()) };
        let code = self.code_state(made.code)?;
        if code_gives(self.store, &made, &code, need)? {
            return Ok(author);
        }
        Err(match author {
            Some(_) => Refusal::NotAllowed,
            None => {
                Refusal::NotAdmitted { ended: code.gone_marker || code.place == CodePlace::Marker }
            }
        }
        .into())
    }

    /// What is at the paths of `code`.
    fn code_state(&self, code: &coven_crypto::CodeStatement) -> Result<CodeState, Denied> {
        let own = ObjectPath::join_request(self.store, code.device, code.invite);
        let place = match self.object(&own)? {
            None => CodePlace::Empty,
            Some(ObjectRecord { place: Place::Supplier { .. }, .. }) => CodePlace::Request,
            // A sealed request or handover is no marker.
            Some(_) => match InviteEnd::decode(&self.content(&own)?) {
                Ok(_) => CodePlace::Marker,
                Err(_) => CodePlace::Request,
            },
        };
        let gone = self.object(&ObjectPath::device_gone(self.store, code.device))?;
        Ok(CodeState { place, gone_marker: gone.is_some(), expired: self.now() >= code.expires_at })
    }

    /// Answer a request that a permit allows.
    fn permitted(
        &self,
        caller: &Caller,
        region: Region,
        request: &Request,
    ) -> Result<Answer, Denied> {
        let (Request::Make { permit } | Request::Present { permit }) = request else {
            return Err(Refusal::Malformed.into());
        };
        let refused = |refusal| Denied::Refused(Refusal::Permit(refusal));
        let permit = match StoragePermit::parse(permit)
            .and_then(|permit| permit.verify(&self.settings.permits).map(|()| permit))
        {
            Ok(permit) => permit,
            Err(error) => {
                self.host.failed("checking a permit", &error);
                return Err(refused(PermitRefusal::NotSigned));
            }
        };
        if permit.store != self.store {
            return Err(refused(PermitRefusal::AnotherLibrary));
        }
        let StoragePermit { number, amount, ends_at, .. } = permit;
        let permitted = Permitted { number, amount, ends_at };
        let made = self.record::<LibraryRecord>(LIBRARY)?.is_some();
        let mut state = match (made, request) {
            (true, Request::Make { .. }) => {
                let state = self.state()?;
                match caller.standing(&state.roster) {
                    CallerStanding::Inside(_) => state,
                    CallerStanding::Stopped(stop) => return Err(Refusal::Stopped(stop).into()),
                    CallerStanding::Unknown => return Err(Refusal::LibraryExists.into()),
                }
            }
            (true, _) => self.state()?,
            (false, Request::Make { .. }) => {
                let founder = caller.founder().ok_or(Refusal::NotAdmitted { ended: true })?;
                // A region with no bucket takes no library.
                self.bucket(region)?;
                let roster = Roster::founded(founder.member, founder.signing, founder.device);
                let library = LibraryRecord { region, permitted, used: Used::NONE, last_slot: 0 };
                let mut state = State { library, roster, changes: Vec::new() };
                let roster = json(&state.roster);
                state.changes.push(RecordChange::Put(ROSTER.to_owned(), roster));
                state
            }
            (false, _) => return Err(Refusal::NoLibrary.into()),
        };
        // The permit that the library has can come again, as after a lost
        // answer. Another one needs a higher number.
        let last = state.library.permitted;
        if permitted != last && permitted.number <= last.number {
            return Err(refused(PermitRefusal::Replaced));
        }
        state.library.permitted = permitted;
        self.commit(state)?;
        Ok((Reply::Done, Vec::new()))
    }

    fn amount(&self) -> Result<Answer, Denied> {
        let LibraryRecord { permitted, used, .. } = self.state()?.library;
        let told = StorageAmount {
            amount: permitted.amount,
            ends_at: permitted.ends_at,
            used: used.total(),
        };
        Ok((Reply::Amount(told), Vec::new()))
    }

    /// Take `amount` of what `limit` counts, or answer how long the library
    /// waits.
    pub(crate) fn take(
        &self,
        limit: RateLimit,
        amount: u64,
        library: &LibraryRecord,
    ) -> Result<(), Denied> {
        let now = self.now();
        let mut live = self.meters.borrow_mut();
        if live.is_none() {
            let full = Meters { requests: Meter::full(now), downloads: Meter::full(now) };
            let meters = self.record(METERS)?.unwrap_or(full);
            *live = Some(LiveMeters { meters, requests: 0, bytes: 0 });
        }
        let live = live.as_mut().expect("the meters were read");
        let taken = match limit {
            RateLimit::Requests => {
                live.requests += amount;
                live.meters.requests.take(now, amount, REQUESTS)
            }
            RateLimit::Downloads => {
                live.bytes += amount;
                live.meters.downloads.take(now, amount, downloads(&library.permitted))
            }
        };
        if live.requests >= UNRECORDED_REQUESTS || live.bytes >= UNRECORDED_BYTES {
            let record = RecordChange::Put(METERS.to_owned(), json(&live.meters));
            self.kept("recording the meters", self.host.commit(vec![record]))?;
            (live.requests, live.bytes) = (0, 0);
        }
        taken.map_err(|wait| {
            let seconds = wait.clamp(SHORTEST_WAIT, LONGEST_WAIT) as u32;
            Failed::Limited { limit, seconds }.into()
        })
    }

    /// Take each download that the library has left.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn use_up_downloads(&self) {
        let library = self.state().expect("the library is made").library;
        let left = downloads(&library.permitted).most;
        self.take(RateLimit::Downloads, left, &library).expect("downloads are left");
    }

    /// Use up what the library may store of bound references' files once it is
    /// full or closed.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn use_up_bound_files(&self) {
        let mut state = self.state().expect("the library is made");
        state.library.used.use_up_bound(&state.library.permitted);
        self.commit(state).expect("records in memory");
    }

    /// The Unix second.
    pub(crate) fn now(&self) -> u64 {
        self.since_epoch().as_secs()
    }

    /// The Unix millisecond.
    pub(crate) fn now_ms(&self) -> u64 {
        self.since_epoch().as_millis() as u64
    }

    pub(crate) fn since_epoch(&self) -> Duration {
        self.host.now().duration_since(UNIX_EPOCH).expect("a server's clock is past 1970")
    }

    /// The library and its members, or that there is no such library.
    pub(crate) fn state(&self) -> Result<State, Denied> {
        let (library, roster) = (self.record(LIBRARY)?, self.record(ROSTER)?);
        let (library, roster) = library.zip(roster).ok_or(Refusal::NoLibrary)?;
        Ok(State { library, roster, changes: Vec::new() })
    }

    /// Make the changes of `state` together, with the library's own record.
    pub(crate) fn commit(&self, mut state: State) -> Result<(), Denied> {
        state.put(LIBRARY.to_owned(), &state.library.clone());
        let left = state.changes.iter().any(|change| {
            let (RecordChange::Put(key, _) | RecordChange::Remove(key)) = change;
            key.starts_with(records::LEFT)
        });
        self.kept("recording a change", self.host.commit(state.changes))?;
        if left {
            self.kept("asking for a time to tidy", self.wake())?;
        }
        Ok(())
    }

    pub(crate) fn object(&self, path: &ObjectPath) -> Result<Option<ObjectRecord>, Denied> {
        self.record(&records::object(path))
    }

    /// The bytes of an object that is here.
    pub(crate) fn content(&self, path: &ObjectPath) -> Result<Vec<u8>, Denied> {
        let bytes = self.kept("reading an object", self.host.read(&records::content(path)))?;
        bytes.ok_or_else(|| self.unavailable("reading an object", &MissingContent))
    }

    /// The record at `key`.
    pub(crate) fn record<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, Denied> {
        let Some(bytes) = self.kept("reading a record", self.host.read(key))? else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| self.unavailable("reading a record", &error))
    }

    pub(crate) fn bucket(&self, region: Region) -> Result<Bucket<'_, H>, Denied> {
        match self.host.bucket(region) {
            Some(settings) => Ok(Bucket::new(settings, &self.host)),
            None => Err(self.unavailable("finding a library's bucket", &NoBucket(region))),
        }
    }

    /// The result of the host, whose failure the device hears as the service's.
    pub(crate) fn kept<T>(&self, doing: &str, result: Result<T, H::Error>) -> Result<T, Denied> {
        result.map_err(|error| self.unavailable(doing, &error))
    }

    /// The supplier's result, whose failure the device hears as the service's.
    pub(crate) fn supplied<T>(
        &self,
        doing: &str,
        result: Result<T, BucketError<H::Error>>,
    ) -> Result<T, Denied> {
        result.map_err(|error| self.unavailable(doing, &error))
    }

    pub(crate) fn unavailable(&self, doing: &str, error: &dyn std::error::Error) -> Denied {
        self.host.failed(doing, error);
        Failed::Unavailable.into()
    }
}

/// The signed downloads of a library, which come back three times over in a
/// month: what Backblaze lets a bucket send for no charge (§20.11).
fn downloads(permitted: &Permitted) -> Rate {
    const MONTH: u64 = 30 * 24 * 60 * 60;
    const LEAST: u64 = 50_000_000_000;
    Rate {
        most: permitted.amount.saturating_add(LEAST),
        each_second: permitted.amount.saturating_mul(3).saturating_add(LEAST) / MONTH,
    }
}

/// A request in parts comes from a device that is in the store.
fn author_of(author: Option<AccessStatement>) -> Result<AccessStatement, Denied> {
    author.ok_or(Denied::Refused(Refusal::NotAllowed))
}

/// An object's record says that its bytes are here, and they aren't.
#[derive(Debug, thiserror::Error)]
#[error("the library has no bytes of an object that is there")]
struct MissingContent;

/// The service has no bucket for the region.
#[derive(Debug, thiserror::Error)]
#[error("the service has no bucket for {0:?}")]
struct NoBucket(Region);

#[cfg(test)]
#[path = "library_tests.rs"]
mod tests;
