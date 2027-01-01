//! Who a connection's peer is, and which requests it may make: judged by the
//! history that this computer has applied, and before a refusal by the
//! history read to its end.

use crate::computer::access::{CodeStanding, ComputerAccess, HistoryRead, ObjectChange, Standing};
use crate::computer::server::Served;
use crate::computer::wire::{Hello, Refusal, Request};
use crate::*;
use coven_crypto::{AccessKey, AccessStatement, CodeStatement};
use coven_foundation::id_source::{DeviceId, InviteId, StoreId};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

/// The largest join request that a code creates.
const REQUEST_LIMIT: u64 = 64 * 1024;

/// What a peer proved and said of itself.
#[derive(Clone)]
pub(super) struct Caller {
    /// The device's statements whose signatures hold for the access key that
    /// the connection proved.
    statements: Vec<AccessStatement>,
    /// The code by which it joins, as the peer sent it: `made` says whether it
    /// counts.
    code: Option<CodeStatement>,
}

/// What the applied history says of a caller.
pub(super) enum CallerStanding {
    /// In the store, as this device.
    Inside(DeviceId),
    /// Stopped for good.
    Stopped(ComputerStop),
    /// The history doesn't have it.
    Unknown,
}

/// Lets an object be published while its device is in the store: checked as
/// the object gets its name, however long its bytes took to arrive. A code's
/// request was judged as it arrived.
pub(super) struct WhileInside {
    pub(super) access: Arc<dyn ComputerAccess>,
    pub(super) caller: Caller,
    pub(super) change: ObjectChange,
}

impl PublicationGate for WhileInside {
    fn check(&self, path: &ObjectPath) -> Result<(), StorageError> {
        let access = self.access.as_ref();
        match self.caller.standing(access) {
            _ if self
                .caller
                .made(access)
                .is_some_and(|(code, _)| *path == own_path(path, code)) =>
            {
                Ok(())
            }
            CallerStanding::Inside(device) if access.allows(device, self.change, path) => Ok(()),
            _ => Err(StorageFailure::CatchUpRequired
                .with_source("the device left the store while its request arrived")),
        }
    }
}

/// The path of the request that `code` gives its holder, in the store of
/// `path`.
fn own_path(path: &ObjectPath, code: &CodeStatement) -> ObjectPath {
    ObjectPath::join_request(path.store(), code.device, code.invite)
}

/// What a request needs its caller to be allowed.
enum Need<'a> {
    Read(&'a ObjectPath),
    List,
    /// Create the object in one request of this many bytes.
    Create(&'a ObjectPath, u64),
    Change(ObjectChange, &'a ObjectPath),
    /// List or end the uploads that a device left.
    Uploads(DeviceId),
    /// Give the phone that vouches.
    Phone,
}

fn need(request: &Request) -> Need<'_> {
    match request {
        Request::Status { path } | Request::Read { path, .. } => Need::Read(path),
        Request::List { .. } => Need::List,
        Request::Create { path, length } => Need::Create(path, *length),
        Request::Replace { previous, .. } => Need::Change(ObjectChange::Replace, &previous.path),
        Request::Delete { path } => Need::Change(ObjectChange::Delete, path),
        Request::SendPart { upload, .. }
        | Request::ResumeUpload(upload)
        | Request::FinishUpload(upload) => Need::Change(ObjectChange::Create, &upload.path),
        Request::DeviceUploads { device } | Request::EndUpload { device, .. } => {
            Need::Uploads(*device)
        }
        Request::GivePhone { .. } => Need::Phone,
    }
}

/// Whether what a request names is in `store`: this computer serves no other.
pub(super) fn within(request: &Request, store: StoreId) -> bool {
    if let Request::List { prefix } = request {
        return prefix.store() == store;
    }
    match need(request) {
        Need::Read(path) | Need::Create(path, _) | Need::Change(_, path) => path.store() == store,
        Need::List | Need::Uploads(_) | Need::Phone => true,
    }
}

/// What is at a code's path.
#[derive(PartialEq, Eq)]
enum Place {
    Empty,
    /// A request, or the handover that answered it.
    Request,
    /// The marker of an ended invite or pairing.
    Marker,
}

impl Caller {
    /// Keep what `hello` says that holds for the access key the peer proved.
    pub(super) fn new(served: &Served, hello: Hello, access: &AccessKey) -> Self {
        let mut statements = hello.statements;
        statements.truncate(2);
        statements.retain(|statement| {
            let signed = statement.verify(served.store, &served.key, access);
            if let Err(error) = &signed {
                tracing::warn!(device = ?statement.device, %error, "a device's false statement");
            }
            signed.is_ok()
        });
        Self { statements, code: hello.code }
    }

    /// The devices that the peer's statements name.
    pub(super) fn devices(&self) -> impl Iterator<Item = DeviceId> + '_ {
        self.statements.iter().map(|statement| statement.device)
    }

    /// What the applied history says of the caller: in the store if one of
    /// its statements is, and otherwise what it says of the first.
    pub(super) fn standing(&self, access: &dyn ComputerAccess) -> CallerStanding {
        let mut first = None;
        for statement in &self.statements {
            let standing = match access.standing(statement) {
                Standing::Inside => return CallerStanding::Inside(statement.device),
                Standing::Stopped(stop) => CallerStanding::Stopped(stop),
                Standing::Unknown => CallerStanding::Unknown,
            };
            first.get_or_insert(standing);
        }
        first.unwrap_or(CallerStanding::Unknown)
    }

    /// The code by which the caller joins, and whether its maker is gone for
    /// good, while history knows who signed it. Another code counts for
    /// nothing.
    fn made(&self, access: &dyn ComputerAccess) -> Option<(&CodeStatement, bool)> {
        let code = self.code.as_ref()?;
        match access.code(code) {
            CodeStanding::Made => Some((code, false)),
            CodeStanding::MakerGone => Some((code, true)),
            CodeStanding::Unknown => None,
        }
    }

    /// Whether the caller may ask at all: a device in the store, or one that
    /// a code brings, whose requests are judged one at a time. Answers that
    /// code's maker and invite.
    pub(super) async fn met(
        &self,
        served: &Served,
    ) -> Result<Option<(DeviceId, InviteId)>, Refusal> {
        let access = served.access.as_ref();
        let mut standing = self.judged(served).await;
        if matches!(standing, CallerStanding::Unknown) && self.made(access).is_none() {
            // The pair, or the one that made the code, can be a moment old.
            standing = self.caught_up(served).await?;
        }
        match (standing, self.made(access)) {
            (CallerStanding::Inside(_), _) => Ok(None),
            (CallerStanding::Stopped(stop), _) => Err(Refusal::Stopped(stop)),
            (CallerStanding::Unknown, Some((code, _))) => Ok(Some((code.device, code.invite))),
            (CallerStanding::Unknown, None) => Err(Refusal::NotAdmitted { ended: true }),
        }
    }

    /// What the history that this computer has applied says of the caller. No
    /// later slot takes a stop back. Otherwise a slot that a device stored
    /// here is read first, in case an earlier reading failed. When this one
    /// fails too, the applied history still counts.
    async fn judged(&self, served: &Served) -> CallerStanding {
        let access = served.access.as_ref();
        match self.standing(access) {
            stopped @ CallerStanding::Stopped(_) => stopped,
            CallerStanding::Inside(_) | CallerStanding::Unknown => {
                served.read_stored().await;
                self.standing(access)
            }
        }
    }

    /// The caller's standing once this computer has read history to its end.
    /// A caller that it still doesn't know may be in a slot that it can't
    /// read, and then it can't tell.
    async fn caught_up(&self, served: &Served) -> Result<CallerStanding, Refusal> {
        let read = served.read_forward().await?;
        match (self.standing(served.access.as_ref()), read) {
            (CallerStanding::Unknown, HistoryRead::Halted) => Err(Refusal::Unavailable),
            (standing, _) => Ok(standing),
        }
    }

    /// Whether the caller may make `request`.
    pub(super) async fn permitted(
        &self,
        served: &Served,
        request: &Request,
    ) -> Result<(), Refusal> {
        let need = need(request);
        match self.judged(served).await {
            CallerStanding::Inside(device) => {
                if self.allows(served, device, &need).await? {
                    return Ok(());
                }
                self.judged_again(served, &need, Refusal::NotAllowed).await
            }
            CallerStanding::Stopped(stop) => Err(Refusal::Stopped(stop)),
            CallerStanding::Unknown => self.permitted_by_code(served, &need).await,
        }
    }

    /// Read history to its end, and answer `refusal` where it gives the
    /// caller no more than before.
    async fn judged_again(
        &self,
        served: &Served,
        need: &Need<'_>,
        refusal: Refusal,
    ) -> Result<(), Refusal> {
        match self.caught_up(served).await? {
            CallerStanding::Inside(device) if self.allows(served, device, need).await? => Ok(()),
            CallerStanding::Inside(_) => Err(Refusal::NotAllowed),
            CallerStanding::Stopped(stop) => Err(Refusal::Stopped(stop)),
            CallerStanding::Unknown => Err(refusal),
        }
    }

    /// Whether `device`, which is in the store, may do what `need` says. The
    /// code that brought it still gives it the code's own path.
    async fn allows(
        &self,
        served: &Served,
        device: DeviceId,
        need: &Need<'_>,
    ) -> Result<bool, Refusal> {
        let access = served.access.as_ref();
        let allowed = match need {
            Need::Read(_) | Need::List => true,
            Need::Uploads(uploader) => access.ends_uploads(device, *uploader),
            // A device is let in before it is registered (§14.2).
            Need::Phone => access.is_in(device),
            Need::Create(path, _) => access.allows(device, ObjectChange::Create, path),
            Need::Change(change, path) => access.allows(device, *change, path),
        };
        Ok(allowed || self.code_gives(served, need).await?)
    }

    /// Whether the caller's code gives it what `need` says. The code's expiry,
    /// by this computer's clock, and its maker's end stop a first request. One
    /// sent again finds its earlier copy, or what the maker put in its place.
    async fn code_gives(&self, served: &Served, need: &Need<'_>) -> Result<bool, Refusal> {
        let Some((code, maker_gone)) = self.made(served.access.as_ref()) else {
            return Ok(false);
        };
        if !code_allows(served, code, need).await? {
            return Ok(false);
        }
        let expired = || {
            let now = served.clock.now().duration_since(UNIX_EPOCH);
            now.is_ok_and(|now| now.as_secs() >= code.expires_at)
        };
        if matches!(need, Need::Create(..))
            && (maker_gone || expired())
            && place(served, code).await? == Place::Empty
        {
            return Err(Refusal::InviteEnded);
        }
        Ok(true)
    }

    /// Judge a request of a device that the history doesn't have, by its
    /// code.
    async fn permitted_by_code(&self, served: &Served, need: &Need<'_>) -> Result<(), Refusal> {
        if self.code_gives(served, need).await? {
            return Ok(());
        }
        // The place is read before history: an admission lands before its
        // invite ends, so a history read after the end has it.
        let ended = match self.made(served.access.as_ref()) {
            Some((code, _)) => {
                maker_gone(served, code).await? || place(served, code).await? == Place::Marker
            }
            None => true,
        };
        self.judged_again(served, need, Refusal::NotAdmitted { ended }).await
    }
}

/// Whether a code gives its holder what `need` says: its request's path, to
/// read and to create once, and to delete a request that arrived after its
/// maker was gone for good, and the maker's gone marker, to read (§13.2).
async fn code_allows(
    served: &Served,
    code: &CodeStatement,
    need: &Need<'_>,
) -> Result<bool, Refusal> {
    let own = ObjectPath::join_request(served.store, code.device, code.invite);
    Ok(match need {
        Need::Read(path) => {
            **path == own || **path == ObjectPath::device_gone(served.store, code.device)
        }
        Need::Create(path, length) => **path == own && *length <= REQUEST_LIMIT,
        Need::Change(ObjectChange::Delete, path) => {
            **path == own && maker_gone(served, code).await?
        }
        Need::Change(..) | Need::List | Need::Uploads(_) | Need::Phone => false,
    })
}

/// What is at the path of the code's request.
async fn place(served: &Served, code: &CodeStatement) -> Result<Place, Refusal> {
    let own = ObjectPath::join_request(served.store, code.device, code.invite);
    let read = async {
        let Some(object) = served.storage.status(&own).await? else {
            return Ok(Place::Empty);
        };
        if object.size > REQUEST_LIMIT {
            return Ok(Place::Request);
        }
        let read = served.storage.read_object(&own, None).await?;
        // A sealed request or handover is no marker.
        let marker = coven_format::invite_end::InviteEnd::decode(&read.bytes);
        Ok(if marker.is_ok() { Place::Marker } else { Place::Request })
    };
    match read.await {
        Ok(place) => Ok(place),
        // Deleted between the two reads.
        Err(error) if StorageError::failure(&error) == StorageFailure::NotFound => Ok(Place::Empty),
        Err(error) => unavailable(served, &error),
    }
}

/// Whether the gone marker of the device that made the code is in storage.
async fn maker_gone(served: &Served, code: &CodeStatement) -> Result<bool, Refusal> {
    let marker = ObjectPath::device_gone(served.store, code.device);
    match served.storage.status(&marker).await {
        Ok(found) => Ok(found.is_some()),
        Err(error) => unavailable(served, &error),
    }
}

/// The folder failed a read that judges a device, which says nothing of the
/// device.
fn unavailable<T>(served: &Served, error: &StorageError) -> Result<T, Refusal> {
    served.failed("read its folder to judge a device", error);
    Err(Refusal::Unavailable)
}
