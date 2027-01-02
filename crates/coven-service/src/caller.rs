//! Who asks, and which requests they may make.

use crate::access::{CodeStanding, KeeperStop, ObjectChange, Standing};
use crate::protocol::{Message, Refusal, Request, SMALL_OBJECT_LIMIT};
use crate::roster::Roster;
use coven_crypto::{AccessKey, AccessStatement, CodeStatement, Keeper};
use coven_format::path::ObjectPath;
use coven_foundation::id_source::{DeviceId, StoreId};

/// What a device proved and said of itself.
pub(crate) struct Caller {
    /// The statements whose signatures hold for the access key that signed the
    /// request.
    statements: Vec<AccessStatement>,
    code: Option<CodeStatement>,
}

/// What the service knows of who asks.
pub(crate) enum CallerStanding {
    /// In the store, by this statement.
    Inside(AccessStatement),
    /// Stopped for good.
    Stopped(KeeperStop),
    Unknown,
}

/// The code by which a device joins, signed by a member of the store.
pub(crate) struct MadeCode<'a> {
    pub(crate) code: &'a CodeStatement,
    pub(crate) maker_gone: bool,
}

/// What a request needs its caller to be allowed.
pub(crate) enum Need<'a> {
    Read(&'a ObjectPath),
    /// To list, and to know the library's amount.
    Look,
    Change(ObjectChange, &'a ObjectPath),
    /// Create the object in one request of this many bytes.
    Create(&'a ObjectPath, usize),
    /// List or end the uploads that a device left.
    Uploads(DeviceId),
}

impl<'a> Need<'a> {
    /// What `request` needs, with the `length` of the bytes after it. `None`
    /// for the two requests that a permit allows.
    pub(crate) fn of(request: &'a Request, length: usize) -> Option<Self> {
        Some(match request {
            Request::Make { .. } | Request::Present { .. } => return None,
            Request::Amount | Request::List { .. } => Self::Look,
            Request::Status { path } | Request::Read { path, .. } => Self::Read(path),
            Request::Create { path, .. } => Self::Create(path, length),
            Request::Replace { path, .. } => Self::Change(ObjectChange::Replace, path),
            Request::Delete { path } => Self::Change(ObjectChange::Delete, path),
            Request::BeginUpload { upload, .. }
            | Request::SignPart { upload, .. }
            | Request::ResumeUpload(upload)
            | Request::FinishUpload(upload) => Self::Change(ObjectChange::Create, &upload.path),
            Request::DeviceUploads { device } | Request::EndUpload { device, .. } => {
                Self::Uploads(*device)
            }
        })
    }
}

/// Whether what a request names is in `store`.
pub(crate) fn within(request: &Request, store: StoreId) -> bool {
    if let Request::List { prefix, after } = request {
        return prefix.store() == store
            && after.as_ref().is_none_or(|after| prefix.contains(after));
    }
    match Need::of(request, 0) {
        Some(Need::Read(path) | Need::Create(path, _) | Need::Change(_, path)) => {
            path.store() == store
        }
        Some(Need::Look | Need::Uploads(_)) | None => true,
    }
}

impl Caller {
    /// Keep what `message` says that holds for the access key that signed it.
    pub(crate) fn new(
        message: &Message,
        access: &AccessKey,
        store: StoreId,
        address: &str,
    ) -> Self {
        let holds = |statement: &&AccessStatement| {
            statement.verify(store, Keeper::Service(address), access).is_ok()
        };
        Self {
            statements: message.statements.iter().take(2).filter(holds).cloned().collect(),
            code: message.code.clone(),
        }
    }

    /// The device's first statement that holds, by which it founds a library.
    pub(crate) fn founder(&self) -> Option<&AccessStatement> {
        self.statements.first()
    }

    /// In the store if one of the statements is, and otherwise what the roster
    /// says of the first.
    pub(crate) fn standing(&self, roster: &Roster) -> CallerStanding {
        let mut first = None;
        for statement in &self.statements {
            let standing = match roster.standing(statement) {
                Standing::Inside => return CallerStanding::Inside(statement.clone()),
                Standing::Stopped(stop) => CallerStanding::Stopped(stop),
                Standing::Unknown => CallerStanding::Unknown,
            };
            first.get_or_insert(standing);
        }
        first.unwrap_or(CallerStanding::Unknown)
    }

    /// The code by which the caller joins, if a member of the store signed it.
    /// Another code counts for nothing.
    pub(crate) fn made(
        &self,
        roster: &Roster,
        store: StoreId,
        address: &str,
    ) -> Option<MadeCode<'_>> {
        let code = self.code.as_ref()?;
        match roster.code(code, store, address) {
            CodeStanding::Made => Some(MadeCode { code, maker_gone: false }),
            CodeStanding::MakerGone => Some(MadeCode { code, maker_gone: true }),
            CodeStanding::Unknown => None,
        }
    }
}

/// Whether the roster lets `device`, which is in the store, do what `need`
/// says.
pub(crate) fn device_may(roster: &Roster, device: DeviceId, need: &Need<'_>) -> bool {
    match need {
        Need::Read(_) | Need::Look => true,
        Need::Uploads(uploader) => roster.ends_uploads(device, *uploader),
        Need::Create(path, _) => roster.allows(device, ObjectChange::Create, path),
        Need::Change(change, path) => roster.allows(device, *change, path),
    }
}

/// What is at a code's path.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodePlace {
    Empty,
    /// A request, or the handover that answered it.
    Request,
    /// The marker of an ended invite or pairing.
    Marker,
}

/// The state of a code's own paths, as far as they judge its holder.
pub(crate) struct CodeState {
    pub(crate) place: CodePlace,
    /// The gone marker of the device that made the code is in storage.
    pub(crate) gone_marker: bool,
    pub(crate) expired: bool,
}

/// Whether a code gives its holder what `need` says: its request's path, to
/// read and to create once, and to delete a request that arrived after its
/// maker was gone for good, and the maker's gone marker, to read (§13.2). The
/// code's expiry and its maker's end stop a first request. One sent again finds
/// its earlier copy, or what the maker put in its place.
pub(crate) fn code_gives(
    store: StoreId,
    made: &MadeCode<'_>,
    state: &CodeState,
    need: &Need<'_>,
) -> Result<bool, Refusal> {
    let own = ObjectPath::join_request(store, made.code.device, made.code.invite);
    Ok(match need {
        Need::Read(path) => {
            **path == own || **path == ObjectPath::device_gone(store, made.code.device)
        }
        Need::Create(path, length) => {
            if **path != own || *length > SMALL_OBJECT_LIMIT {
                return Ok(false);
            }
            if (made.maker_gone || state.expired) && state.place == CodePlace::Empty {
                return Err(Refusal::InviteEnded);
            }
            true
        }
        Need::Change(ObjectChange::Delete, path) => **path == own && state.gone_marker,
        Need::Change(..) | Need::Look | Need::Uploads(_) => false,
    })
}
