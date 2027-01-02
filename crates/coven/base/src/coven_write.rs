//! The app's write: its SQL and coven's steps in one transaction (§4, E3).

use crate::*;
use coven_database::SqlContext;
use coven_format::admin::StoreChange;

/// One write's SQL and coven's steps, in one transaction (§4, E3). A step
/// runs where it is called: the write's later SQL sees what it changed, and
/// it commits or rolls back with the app's statements. A failed step fails
/// the write, even if the closure goes on and returns success. Returning an
/// error rolls back every statement and step.
///
/// An administrative change, making a circle, and approving a join
/// request, is checked against the state this device has applied and
/// journaled as an operation, with or without storage (§11.1). Its step
/// returns the operation's id, which `coven_operations` lists from the
/// write's commit until the app acknowledges its outcome, or `None` when the
/// applied state already has what it asks for. A change the applied
/// state refuses fails with `Rejected`. Once the write commits, a pass
/// catches up, validates the change again and claims its slot; a change the
/// caught-up state refuses is undone and ends `Rejected` (§11.2).
pub struct CovenWrite<'write> {
    sql: SqlContext<'write, 'write>,
    /// The store's operation steps, which run in this write.
    steps: &'write coven_sync::OperationSteps,
    files: &'write coven_sync::Files,
}

impl<'write> CovenWrite<'write> {
    /// An app write on `sql`, the writer's transaction, which journals operations
    /// through `steps` and stages files through `files`.
    #[doc(hidden)]
    pub fn new(
        sql: SqlContext<'write, 'write>,
        steps: &'write coven_sync::OperationSteps,
        files: &'write coven_sync::Files,
    ) -> Self {
        Self { sql, steps, files }
    }

    /// Puts files `CovenHandle::stage_files` staged into this write, and
    /// returns what its batch returned, such as their ids, for this write's
    /// rows to reference (§17.3). The write makes each file's record, in the
    /// audience of the rows that name it, and queues its upload for the
    /// cloud; on the computer that keeps the store the record is a stored
    /// file's, and nothing uploads (§20.3). Files another open store staged,
    /// or this one before it closed, fail with `PreparedElsewhere`, and files
    /// staged before this computer became the one that keeps the store with
    /// `StagedBeforeSetup`. A file no row names fails the write with
    /// `FileUnreferenced`.
    pub fn put_staged<T>(&self, staged: StagedFiles<T>) -> Result<T, DbError> {
        self.sql.put_staged(staged)
    }

    /// Stages a new file over an existing file's bytes, for a row in any
    /// audience, and returns its id for that row to reference. The write
    /// makes it in the audience of the rows that reference it, with
    /// `from`'s namespace, size, place and key; nothing is uploaded again. A
    /// file on this device only gives a new file on this device only, over
    /// the same original or coven's copy. The write fails with `FileAbsent`
    /// if this device has no record of `from`, and with `NotThisDevice` if
    /// `from` is on another device only. A stored `from` of a circle this
    /// device's member has left fails it with `NotInCircle`, and one of an
    /// audience being reloaded with `AudienceReloading` (§17.2).
    pub fn existing_file(&self, from: FileId) -> FileId {
        self.sql.existing_file(from)
    }

    /// Records a move of these files to the cloud (§17.3).
    pub fn move_to_cloud(&self, files: Vec<MoveFile>) -> Result<MoveId, DbError> {
        self.sql.move_to_cloud(files)
    }

    /// Cancels a move: every file stays on this device only (§17.3).
    pub fn cancel_move(&self, id: MoveId) -> Result<(), DbError> {
        self.sql.cancel_move(id)
    }

    /// Removes these files' copies from this device: every cache entry of
    /// their stored bytes, pinned or not, and the partial download a pin
    /// left (§17.8). Nothing else is evicted. A file this device has no
    /// record of, or one on one device only, has nothing to remove. A file
    /// kept here whose pin coven has not yet made has its pin request ended
    /// too: `coven_pin_requests` loses it, and coven never makes that pin
    /// (§17.8). The bytes go once the write has committed.
    pub fn unpin(&self, files: &[FileId]) -> Result<(), DbError> {
        self.sql.unpin(files)
    }

    /// Clears a declared namespace's cache: every unpinned file and chunk
    /// of it goes (§17.8). Pinned copies, the partial downloads pins left
    /// and other namespaces stay. The bytes go once the write has
    /// committed. An undeclared namespace fails with `UndeclaredNamespace`.
    pub fn clear_cache(&self, namespace: &str) -> Result<(), DbError> {
        self.sql.clear_cache(namespace)
    }

    /// Removes a stored file's cached copies, pinned or not, without
    /// changing storage or a local original (§17.8). A file this device has
    /// no record of, or one on one device only, has none. The bytes go once
    /// the write has committed.
    pub fn evict_file(&self, file: FileId) -> Result<(), DbError> {
        self.sql.evict_file(file)
    }

    /// Sets a declared namespace's cache budget and evicts its unpinned
    /// files and chunks, least recently read first, until they are within it
    /// (§17.8). Pinned bytes don't count toward the budget. An
    /// undeclared namespace fails with `UndeclaredNamespace`. The evicted
    /// bytes go once the write has committed.
    pub fn set_cache_budget(&self, namespace: &str, max_bytes: u64) -> Result<(), DbError> {
        self.sql.set_cache_budget(namespace, max_bytes)
    }

    /// Pauses trailing uploads, or resumes them (§17.9). A paused upload
    /// keeps its place, including a provider upload session in progress,
    /// and stops between confirmed parts; the setting persists. Bound
    /// uploads run on, since writes wait for them (§17.4).
    pub fn set_uploads_paused(&self, paused: bool) -> Result<(), DbError> {
        self.files.set_uploads_paused(&self.sql, paused)
    }

    /// Moves files only on unmetered networks, or on any (§17.9). While the
    /// network is metered, trailing uploads start no more and stop between
    /// confirmed parts, and a pin's download stops and waits; bound uploads,
    /// moves to this device and reads run on. The setting persists, on
    /// this device only. A retry asked after the write returns is never
    /// answered from the setting it replaced.
    pub fn set_unmetered_only(&self, unmetered_only: bool) -> Result<(), DbError> {
        self.files.set_unmetered_only(&self.sql, unmetered_only)
    }

    /// Dismisses lost values the app has dealt with (§8.4): the write's
    /// record carries the acknowledgements, and the removed rows' deletes
    /// with their cascades, after the app's own changes, so every device
    /// drops them from `_coven_lost`. A removed row is deleted for good and
    /// never comes back. A value no longer lost as it was is left alone.
    /// Setting a value and dismissing its loss in one write keeps the two
    /// together; a write that also changes a row its dismissals delete fails
    /// with `DismissedRowChanged`.
    pub fn dismiss_lost_values(&self, values: &[LostValue]) -> Result<(), DbError> {
        self.sql.dismiss_lost_values(values)
    }

    /// Asks for stored files to be kept whole on this device, regardless of
    /// the cache budget, which their bytes don't count toward, as the
    /// download `download`, a name the app gives (§17.8). coven downloads
    /// what each file lacks while sync is started and then pins them all in
    /// one write, so none is pinned before the rest. The download waits in
    /// `coven_download_phases` until then, across restarts, in the order
    /// asked. A file named twice fails the call with `RepeatedFile`, and on the
    /// computer that keeps the store each file does with `StoredHere`. A file on
    /// one device only when the download runs, this one included while it
    /// uploads, fails the download with `FileUnavailable(NotStored)`. Asking
    /// again under a name changes that download at its place: a pin or a move
    /// that waits or failed becomes this pin, and a queued one stays as it is.
    pub fn pin(&self, download: &str, files: &[FileId]) -> Result<(), DbError> {
        self.sql.ask_download(download, &DownloadWork::Pin(files.to_vec()))
    }

    /// Asks for stored files to come back to this device only, as the
    /// download `download`, a name the app gives (§17.3, §17.8). coven
    /// downloads each to the path the app names for it below `folder`, which
    /// the person picked, and then switches them all in one write, each copy
    /// becoming the original this device records. The download waits as
    /// `pin`'s does and goes on from the bytes its copies have; one that fails
    /// or is cancelled removes its copies, and the folders it made for them.
    /// A file that isn't stored when the download runs fails the download, and
    /// so does one whose audience the member isn't in, or that a row references
    /// that the member may not change. Asking again under a name changes that
    /// download at its place: a pin, or a move that waits or failed, becomes this
    /// move, and a queued move stays as it is.
    pub fn make_device_only(
        &self,
        download: &str,
        folder: &std::path::Path,
        files: Vec<(FileId, RelativePath)>,
    ) -> Result<(), DbError> {
        let work = DownloadWork::Move { folder: folder.to_owned(), files };
        self.sql.ask_download(download, &work)
    }

    /// Cancels the download `download`, and returns whether there was one
    /// (§17.8). The bytes it downloaded go, and for a move its copies and the
    /// folders it made.
    pub fn cancel_download(&self, download: &str) -> Result<bool, DbError> {
        self.sql.cancel_download(download)
    }

    /// Tries the download `download` again, when it failed or waits, from the
    /// bytes it has (§17.8). Returns whether it did either.
    pub fn retry_download(&self, download: &str) -> Result<bool, DbError> {
        self.files.retry_download(&self.sql, download)
    }

    /// Tries each download that failed again (§17.8).
    pub fn retry_failed_downloads(&self) -> Result<(), DbError> {
        self.files.retry_failed_downloads(&self.sql)
    }

    /// Pauses the downloads the app asked for, or resumes them (§17.8). The
    /// running one stops at once, keeping its bytes and its place; the setting
    /// persists. The files that a switch to the cloud asked this device to
    /// keep go on.
    pub fn set_downloads_paused(&self, paused: bool) -> Result<(), DbError> {
        self.sql.set_downloads_paused(paused)
    }

    /// Makes an operation's retry or undo due now, from its recorded
    /// progress (E6): its pending record and retry wait end in this write.
    /// It fails with `NotPending` for an operation that has finished or
    /// never existed, and with `Pending` and the record for one whose
    /// record never retries, or only after an update not installed yet. It
    /// can't bypass a provider cooldown. Once the write commits, a pass runs
    /// the operation as soon as storage is connected.
    pub fn retry_pending_operation(&self, operation: OperationId) -> Result<(), OperationError> {
        self.steps.retry_pending_operation(&self.sql, operation)
    }

    /// Renames the store, as an admin (§10, E9).
    pub fn rename_store(&self, name: &str) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::RenameStore { name: name.into() })
    }

    /// Changes a member's role, as an admin (§10, E9).
    pub fn set_member_role(
        &self,
        member: &MemberId,
        role: MemberRole,
    ) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::ChangeRole { member: *member, role })
    }

    /// Removes a member and all their devices, as an admin (§14.1, E9).
    /// Provider work appears in `coven_pending` (§14.2). An admin removing
    /// themselves leaves: once the removal applies, this device deletes
    /// their saved restore code and S3 key, and stops.
    pub fn remove_member(&self, member: &MemberId) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::RemoveMember { member: *member })
    }

    /// Removes a device: their own, or any as an admin (§14.1, E9). It also
    /// says how the device's member signs out of the provider and signs in
    /// again on the devices they keep, read from the recorded location: none
    /// on S3, where nothing at the provider changes (§14.2). A store with no
    /// recorded location fails with `NoStorage`.
    pub fn remove_device(
        &self,
        device: DeviceId,
    ) -> Result<(Option<OperationId>, Option<ProviderSignOut>), SyncError> {
        self.steps.remove_device(&self.sql, device)
    }

    /// Publishes a prepared public pair for another active member, as an
    /// admin, expecting the pair the applied state binds to them now (§10,
    /// §12.3, E9). Replacing this member's own pair fails with
    /// `Rejected(NotAllowed)`: that is `CovenHandle::replace_member_keys`.
    pub fn replace_member_keys_for(
        &self,
        member: &MemberId,
        keys: MemberPublicKeys,
    ) -> Result<Option<OperationId>, SyncError> {
        self.steps.replace_member_keys_for(&self.sql, *member, keys)
    }

    /// Makes a circle with this member as its first member, and returns its
    /// id with the operation's (§15.5, E12). Any active member of the store
    /// may make one. Its first key, the copy that hands it to this member
    /// and its introduction follow in a pass, so rows go into the circle
    /// once its slot applies. A name that isn't a valid name fails with
    /// `Format`.
    pub fn create_circle(&self, name: &str) -> Result<(CircleId, OperationId), SyncError> {
        self.steps.create_circle(&self.sql, name.into())
    }

    /// Renames a circle this member is in, without changing its key,
    /// members or rows (§15.5, E12).
    pub fn rename_circle(
        &self,
        circle: CircleId,
        name: &str,
    ) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::RenameCircle { circle, name: name.into() })
    }

    /// Deletes a circle this member is in: from its slot the deleted-circle
    /// rule hides the circle's rows (§15.9, E12).
    pub fn delete_circle(&self, circle: CircleId) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::DeleteCircle { circle })
    }

    /// Adds a store member to a circle this member is in, sealing every key
    /// the circle has had to them (§15.7, E12).
    pub fn add_circle_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError> {
        self.steps.administer(&self.sql, StoreChange::AddCircleMember { circle, member: *member })
    }

    /// Removes a member from a circle this member is in, replacing the
    /// circle's key in the same entry, with a copy of the new key for each
    /// member who stays (§15.8, E12). Removing oneself while others stay
    /// fails with `Rejected(NotAllowed)`.
    pub fn remove_circle_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError> {
        self.steps.remove_circle_member(&self.sql, circle, *member)
    }

    /// Makes an invite for a new person, as an admin, and returns its id,
    /// the member id it fixes and its operation (§13.2, E10). The new person
    /// gets a fresh member id and `role`. The write checks the invite against
    /// the state this device has applied and journals it, with or without
    /// storage; it is listed in `coven_invites` from the commit, without a
    /// code. Once the write commits, a pass checks it again against the
    /// history it catches up with, grants the storage access and fixes the
    /// code, which `coven_invites` then shows. A check that fails there, or a
    /// failed grant, is the invite's pending record under its operation in
    /// `coven_pending`; cancelling the invite ends it. It expires `lifetime`
    /// after it is made. Made by a device that isn't a registered admin it
    /// fails with `Rejected(NotAllowed)`; an empty name with `Format`; an
    /// App-folder Dropbox store with `DropboxAppFolderNotShareable`.
    pub fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError> {
        self.steps.create_invite(
            &self.sql,
            coven_sync::NewInvite::person(role, access, lifetime, inviter),
        )
    }

    /// Makes an invite that adds a device to `member`, an active member who
    /// lost every device, as an admin (§13.2, E10). It is an invite as
    /// `create_invite` makes it, listed, checked, granted and cancelled the
    /// same way, and returns the same: the id, the member id it fixes (the
    /// member's own) and its operation. Approving the request it receives
    /// binds the requester's new keys to the member's id, keeping its role,
    /// circles and devices. A member who isn't active fails with
    /// `Rejected(TargetGone)`, and this device's own member with
    /// `Rejected(NotAllowed)`; the other failures are `create_invite`'s.
    pub fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError> {
        self.steps.create_invite(
            &self.sql,
            coven_sync::NewInvite::member_keys(member, access, lifetime, inviter),
        )
    }

    /// Approves exactly this checked request (§13.2, E10), and returns the
    /// operation that binds its pair, which `coven_operations` lists from
    /// this write's commit until the app acknowledges its outcome. The write
    /// journals it, with or without storage, without checking it against the
    /// state this device has applied: one the caught-up history refuses,
    /// such as this admin's demotion, is the operation's outcome. Once it
    /// commits, a pass catches up and claims one admission: the entry adding
    /// the new member with the invite's role, or rebinding the existing
    /// member's pair, and registering the request's device, its prefix
    /// carrying the joiner's copies of every store key and the held circle
    /// keys. It waits, claiming nothing, while this device lacks a store key
    /// it must copy. Once begun, approval finishes. A rejection, met before
    /// anything is claimed, ends the invite as a decline does, and is the
    /// operation's outcome; it is not retried with a new entry. An admission
    /// too large for one slot is refused with `AdmissionTooLarge`. A request the invite no longer shows, and an invite
    /// whose lifetime has ended, fail with `InvitationChanged`.
    pub fn approve_join_request(&self, request: &JoinRequest) -> Result<OperationId, SyncError> {
        self.steps.approve_join_request(&self.sql, request)
    }

    /// Declines an open invite's checked request (§13.2, E10). The write
    /// ends the invite, which leaves `coven_invites` with it; once it
    /// commits, a pass deletes the request, so the requester's join ends as
    /// declined, and takes back the storage access the invite granted. On
    /// S3 the key stays pending until deleted and cleared under E9. A
    /// request the invite no longer shows, an invite whose approval has
    /// begun, and one whose lifetime has ended fail with
    /// `InvitationChanged`; an ended one leaves the list when coven writes
    /// its expiry.
    pub fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError> {
        self.steps.decline_join_request(&self.sql, request)
    }

    /// Cancels an invite before anyone joins with it (§13.2, E10). The
    /// write ends the invite, which leaves `coven_invites` with it; once it
    /// commits, a pass deletes a waiting request, so the requester's join
    /// ends as declined, and takes back the storage access the invite
    /// granted. On S3 the key stays pending until deleted and cleared under
    /// E9. An invite whose approval has begun, and one whose lifetime has
    /// ended, fail with `InvitationChanged`.
    pub fn cancel_invite(&self, invite: &InviteId) -> Result<(), SyncError> {
        self.steps.cancel_invite(&self.sql, *invite)
    }

    /// Starts a pairing to add another of this member's devices, and returns
    /// its id and codes (§13.2, E10). The write checks that this device is
    /// registered and its member active in the slots it has applied, fixes
    /// a fresh secret and an expiry 30 minutes from now, and journals the
    /// pairing, with or without storage; it shares and claims nothing. On S3
    /// `key`, the key this device connects with, goes in the QR code and not
    /// in the shared one; an S3 pairing without it fails with
    /// `InvalidConfiguration`. Made by a device that isn't registered, or
    /// whose member isn't active, it fails with `Rejected(NotAllowed)`.
    pub fn add_device(&self, key: Option<S3Credentials>) -> Result<AddDevice, SyncError> {
        self.steps.add_device(&self.sql, key)
    }

    /// Approves exactly this checked request (§13.2, E10): the write seals
    /// this member's current private pair to the request's sealing key and
    /// journals that handover, with or without storage, and claims no slot.
    /// Once it commits, a pass puts the handover in the request's place. A
    /// request the pairing no longer shows, and a pairing that has ended or
    /// expired, fail with `InvitationChanged`.
    pub fn approve_add_device(&self, request: &AddDeviceRequest) -> Result<(), SyncError> {
        self.steps.approve_add_device(&self.sql, request)
    }

    /// Declines exactly this checked request: the pairing ends as declined,
    /// and a pass puts its marker in the request's place. A request the
    /// pairing no longer shows, an approved pairing, and one that has ended
    /// or expired, fail with `InvitationChanged`.
    pub fn decline_add_device(&self, request: &AddDeviceRequest) -> Result<(), SyncError> {
        self.steps.decline_add_device(&self.sql, request)
    }

    /// The screen showing the pairing's code closed: ends the pairing at
    /// whatever stage it is, and forgets it. A pairing that has ended is only
    /// forgotten; one already forgotten changes nothing.
    pub fn end_add_device(&self, pairing: AddDeviceId) -> Result<(), SyncError> {
        self.steps.end_add_device(&self.sql, pairing)
    }

    /// Acknowledges a finished operation's outcome, in this write, so it
    /// leaves `coven_operations` (§11.4, E6). An app row that names the
    /// operation changes in the same write. One still running fails with
    /// `OperationRunning`; one not listed there with `OperationUnknown`.
    pub fn acknowledge_operation(&self, operation: OperationId) -> Result<(), DbError> {
        self.sql.acknowledge_operation(operation)
    }

    /// Execute one app statement with parameters.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> SqliteResult<usize> {
        self.sql.execute(sql, params)
    }

    /// Execute app statements within this write's transaction.
    pub fn execute_batch(&self, sql: &str) -> SqliteResult<()> {
        self.sql.execute_batch(sql)
    }

    /// Map one app row, including changes already made by this write.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> SqliteResult<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> SqliteResult<T>,
    {
        self.sql.query_row(sql, params, map)
    }

    /// Map all app rows produced by a query within this write.
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> SqliteResult<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> SqliteResult<T>,
    {
        self.sql.query(sql, params, map)
    }

    /// Map all rows of a compiled read within this write
    /// (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> SqliteResult<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> SqliteResult<T>,
    {
        self.sql.query_compiled(statement, params, map)
    }
}

impl SqlRead for CovenWrite<'_> {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> SqliteResult<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> SqliteResult<T>,
    {
        CovenWrite::query_row(self, sql, params, map)
    }

    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> SqliteResult<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> SqliteResult<T>,
    {
        CovenWrite::query(self, sql, params, map)
    }

    fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> SqliteResult<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> SqliteResult<T>,
    {
        CovenWrite::query_compiled(self, statement, params, map)
    }
}

impl SqlWrite for CovenWrite<'_> {
    fn execute<P: Params>(&self, sql: &str, params: P) -> SqliteResult<usize> {
        CovenWrite::execute(self, sql, params)
    }
}
