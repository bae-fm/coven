//! Uploaded-file deletion is derived from checked references in retained data.
use crate::retention_facet::snapshot_file_scan::{Listing, UploaderScan};
use crate::Retention;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_database::{DownloadedPartStream, FileEvidence, NewOperation, Slot};
use coven_format::{
    admin::SnapshotId, sealed_write::WriteObjectPrefix, sequence::SnapshotAnnouncement,
};
use coven_foundation::id_source::{DeviceId, ObjectId};
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::{
    object_input::ObjectInput, OperationKind, OperationRejection, PendingReason, PendingRecord,
    PendingSubject, SyncError,
};
use coven_sync_history::Session;
use coven_sync_objects::{
    history::History,
    slot_object::{self, SlotBody},
    snapshot_object::{self, SnapshotObject},
};
use coven_sync_operations::SequenceOperation;
use std::collections::BTreeSet;

impl Retention {
    /// The uploaders whose files this device deletes: its own, and each
    /// device gone for good it is responsible for (§17.10).
    fn file_uploaders(&self, session: &Session, member: &MemberIdentity) -> BTreeSet<DeviceId> {
        session
            .history()
            .state
            .devices
            .keys()
            .copied()
            .filter(|uploader| {
                session.history().deletes_for(self.device, member.member(), *uploader)
            })
            .collect()
    }

    /// The local snapshot capture still in progress, if any: its journal owns
    /// references no longer present in rows until publication or awaited undo.
    fn unfinished_capture(
        records: &[coven_database::OperationRecord],
    ) -> Result<Option<coven_database::OperationId>, SyncError> {
        for record in records.iter().filter(|record| record.kind == operation_kind::SEQUENCE) {
            let work: SequenceOperation = serde_json::from_slice(&record.data)?;
            if work.snapshot().is_some() {
                return Ok(Some(record.id));
            }
        }
        Ok(None)
    }

    /// The journal row owning file deletion, started when absent.
    async fn files_operation(
        &self,
        existing: Option<&coven_database::OperationRecord>,
    ) -> Result<coven_database::OperationId, SyncError> {
        Ok(match existing {
            Some(record) => record.id,
            None => {
                self.database
                    .start_operation(NewOperation {
                        kind: operation_kind::SEQUENCE_FILES.into(),
                        data: Vec::new(),
                        started_by: operation_kind::COVEN.into(),
                        pauses_writes: false,
                    })
                    .await?
            }
        })
    }

    /// A pass's file deletion: list each gone uploader's folder once at the
    /// entry that stopped it, then delete every unreferenced candidate. A
    /// failure is held by the operation, which retries under backoff (§17.10).
    pub async fn retain_files(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let uploaders = self.file_uploaders(session, member);
        let scans = self.uploader_scans(session.history(), &uploaders, Listing::AtStop).await?;
        let candidates = self.database.file_candidates(uploaders.clone()).await?;
        let records = self.database.operations().await?;
        let existing = records.iter().find(|record| record.kind == operation_kind::SEQUENCE_FILES);
        // A candidate still waiting for another device to read past it gives
        // a pass nothing to do, however long that device stays away.
        let seen = self.seen_by_all(session).await?;
        if scans.is_empty()
            && existing.is_none()
            && !candidates.iter().any(|file| file.protected || seen(file.since))
        {
            return Ok(());
        }
        if Self::unfinished_capture(&records)?.is_some() {
            return Ok(());
        }
        if let Some(record) = existing {
            if !self.history.operation_ready(record, ring).await? {
                return Ok(());
            }
        }
        let id = self.files_operation(existing).await?;
        let result = coven_database::in_commit_scope(
            self.waits.begin_attempt(id),
            self.delete_files(session, ring, member, uploaders, scans, id),
        )
        .await;
        match result {
            Ok(()) => {
                self.database.finish_operation(id).await?;
                self.waits.operation_advanced(id);
            }
            Err(error) => {
                self.history
                    .record_operation_error(
                        id,
                        OperationKind::RetainFiles,
                        coven_sync_history::OperationFailure::Held(error),
                        ring,
                    )
                    .await?
            }
        }
        Ok(())
    }

    /// The app's cleanup of the files of devices gone for good (§17.10): for
    /// every such device this device is responsible for, end the uploads it
    /// left and delete each snapshot body of its no announcement names
    /// (§16.6), list its file folder again, then delete every file found
    /// that nothing refers to and every other device has seen lose its last
    /// name; later passes delete the rest. It
    /// returns once that is done, or with the failure that stopped it, which
    /// the operation also records. A device gone for good later uploads only
    /// files that can never be referred to, so running this at any time is
    /// safe.
    pub async fn clean_up_gone_devices_files(&self) -> Result<(), SyncError> {
        let mut session = self.history.lock().await;
        let member = self.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        self.sequence.settle_open(&mut session, &mut ring, &member).await?;
        if !self.history.registered(&session) {
            return Err(SyncError::Rejected(OperationRejection::NotAllowed));
        }
        let uploaders = self.file_uploaders(&session, &member);
        let scans = self.uploader_scans(session.history(), &uploaders, Listing::Every).await?;
        let records = self.database.operations().await?;
        if let Some(capture) = Self::unfinished_capture(&records)? {
            return Err(SyncError::SnapshotPending(capture));
        }
        let existing = records.iter().find(|record| record.kind == operation_kind::SEQUENCE_FILES);
        let id = self.files_operation(existing).await?;
        let result = coven_database::in_commit_scope(self.waits.begin_attempt(id), async {
            // A gone device whose key still works may have started
            // uploads or stored snapshot bodies since this device last
            // cleared its storage. Its uploads end before its folders are
            // listed again, its files' among them (§16.6).
            for device in uploaders.iter().filter(|device| **device != self.device) {
                self.clear_gone_storage(&session, *device).await?;
            }
            self.delete_files(&session, &ring, &member, uploaders.clone(), scans, id).await
        })
        .await;
        match result {
            Ok(()) => {
                self.database.finish_operation(id).await?;
                self.waits.operation_advanced(id);
                Ok(())
            }
            Err(error) => {
                self.history
                    .record_operation_error(
                        id,
                        OperationKind::RetainFiles,
                        coven_sync_history::OperationFailure::Returned(&error),
                        &ring,
                    )
                    .await?;
                Err(error)
            }
        }
    }

    /// Whether every other device not gone for good has published a write
    /// that had read the shared state of each audience its member belonged to
    /// through `since`, or was added after it (§17.10): a device that migrated
    /// may still show a name that the shared state lost (§18.5), in an
    /// audience whose rows it has. A device sends its writes in the order it
    /// made them, so each one it made without reading that far is then
    /// published, and the retained slots or snapshots show what it names. A
    /// gone device's later writes don't count (§14.1), and this device's own
    /// unpublished writes protect what they name locally.
    async fn seen_by_all(&self, session: &Session) -> Result<impl Fn(Slot) -> bool, SyncError> {
        let history = session.history();
        let writers = history.writers().besides(self.device);
        let published = self.database.published_reads(writers.devices().collect()).await?;
        let through = writers.through(&history.read_by(&published));
        Ok(move |since: Slot| since.get() <= through)
    }

    /// List the given folders, then delete each candidate that every other
    /// device has seen lose its last name, that no retained slot or snapshot
    /// refers to and that nothing local protects.
    async fn delete_files(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
        uploaders: BTreeSet<DeviceId>,
        scans: Vec<UploaderScan>,
        id: coven_database::OperationId,
    ) -> Result<(), SyncError> {
        self.scan_uploaders(scans).await?;
        let candidates = self.database.file_candidates(uploaders).await?;
        let protected: Vec<_> = candidates
            .iter()
            .filter(|file| file.protected)
            .map(|file| (file.device, file.object))
            .collect();
        self.database.settle_file_candidates(protected, Vec::new()).await?;
        // A device's reads only advance, so what it has read now it has read
        // when the candidates are read again below.
        let seen = self.seen_by_all(session).await?;
        // The files this pass deletes unless a retained object names them.
        let deletable: BTreeSet<_> = candidates
            .iter()
            .filter(|file| !file.protected && seen(file.since))
            .map(|file| (file.device, file.object))
            .collect();
        if deletable.is_empty() {
            return Ok(());
        }
        let mut referenced = BTreeSet::new();
        let first = session.floor().map_or(coven_merge::Slot::FIRST, |floor| floor.header.first);
        for number in coven_merge::SlotRange::new(first, session.through()) {
            let path = self.history.path(number);
            let input = match ObjectInput::retained(&self.database, &path).await? {
                Some(input) => input,
                None => self.history.fetch(&path).await?.ok_or(StorageFailure::NotFound)?,
            };
            let evidence = self.slot_files(&input, session.history(), ring, member).await?;
            referenced.extend(self.complete_files(evidence, id, session.history(), member)?);
            input.release().await?;
        }
        for announcement in session.history().announcements.values() {
            if self.database.snapshot_absent(announcement.snapshot.clone()).await? {
                continue;
            }
            let evidence =
                self.snapshot_files(announcement, session.history(), ring, &deletable).await?;
            referenced.extend(self.complete_files(evidence, id, session.history(), member)?);
        }
        // Local protection is checked after the asynchronous reference reads.
        for file in self
            .database
            .file_candidates(candidates.iter().map(|file| file.device).collect())
            .await?
        {
            if file.protected
                || !seen(file.since)
                || referenced.contains(&(file.device, file.object))
            {
                continue;
            }
            self.storage
                .delete(&ObjectPath::file(self.history.store(), file.device, file.object))
                .await?;
            self.database
                .settle_file_candidates(Vec::new(), vec![(file.device, file.object)])
                .await?;
        }
        Ok(())
    }

    fn complete_files(
        &self,
        evidence: FileEvidence,
        id: coven_database::OperationId,
        history: &History,
        member: &MemberIdentity,
    ) -> Result<BTreeSet<(DeviceId, ObjectId)>, SyncError> {
        match evidence {
            FileEvidence::Complete(files) => Ok(files),
            FileEvidence::Unproven(parts) => {
                let (audience, key) = parts.into_iter().next().expect("unread parts name a key");
                let holders = Some(history.key_holders(&audience, key, member.member()));
                Err(SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Operation { id, kind: OperationKind::RetainFiles },
                    PendingReason::KeyUnavailable { audience, key, holders },
                ))))
            }
        }
    }

    /// The evidence kept with an object, unless a part it couldn't open now
    /// opens, so reading the same bytes again could name its files.
    fn reuse_files(
        recorded: Option<FileEvidence>,
        history: &History,
        ring: &StoreKeyring,
    ) -> Option<FileEvidence> {
        recorded.filter(|evidence| {
            !matches!(evidence, FileEvidence::Unproven(parts)
                if parts.iter().any(|(audience, key)| history.accepted(ring, audience, *key)))
        })
    }

    pub(crate) async fn slot_files(
        &self,
        input: &ObjectInput,
        history: &History,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<FileEvidence, SyncError> {
        if let Some(evidence) = Self::reuse_files(input.files().await?, history, ring) {
            return Ok(evidence);
        }
        input.receive(self.storage.as_ref()).await?;
        let received = slot_object::open(
            input.local_bytes().await?,
            &input.object().path,
            ring,
            history,
            |audience| {
                coven_sync_base::effects::belongs(&history.state, audience, &member.member())
            },
        )?;
        let mut files = BTreeSet::new();
        let mut unread = BTreeSet::new();
        if let (_, SlotBody::Writes { writes, .. }) = received.into_parts() {
            for write in writes {
                let prefix = WriteObjectPrefix::decode(&write.authorship.evidence.prefix)?;
                let skipped = write
                    .header
                    .parts
                    .iter()
                    .zip(&write.parts)
                    .zip(prefix.part_keys)
                    .filter_map(|((header, part), key)| {
                        matches!(part, DownloadedPartStream::Skipped)
                            .then_some((header.audience.clone(), key))
                    })
                    .collect();
                match self.database.write_file_references(write, skipped).await? {
                    FileEvidence::Complete(references) => files.extend(references),
                    FileEvidence::Unproven(parts) => unread.extend(parts),
                }
            }
        }
        let evidence = if unread.is_empty() {
            FileEvidence::Complete(files)
        } else {
            FileEvidence::Unproven(unread)
        };
        input.keep_files(evidence.clone()).await?;
        Ok(evidence)
    }

    /// The files an announced snapshot names, for a pass that deletes
    /// `deletable` unless something retained names them.
    pub(crate) async fn snapshot_files(
        &self,
        announcement: &SnapshotAnnouncement,
        history: &History,
        ring: &StoreKeyring,
        deletable: &BTreeSet<(DeviceId, ObjectId)>,
    ) -> Result<FileEvidence, SyncError> {
        let path = snapshot_object::path(self.history.store(), &announcement.snapshot)?;
        if let Some(input) = ObjectInput::retained(&self.database, &path).await? {
            if let Some(evidence) = Self::reuse_files(input.files().await?, history, ring) {
                return self.kept_snapshot_files(announcement, input, evidence, deletable).await;
            }
        }
        let object =
            match SnapshotObject::read_prefix(&self.database, self.storage.as_ref(), &path).await {
                Ok(object) => object,
                Err(error) => return self.absent_snapshot_files(announcement, error).await,
            };
        let prefix = object.prefix();
        let evidence = if !history.accepted(ring, &prefix.audience, prefix.key) {
            FileEvidence::Unproven(BTreeSet::from([(prefix.audience.clone(), prefix.key)]))
        } else {
            match object.file_names(self.storage.as_ref(), ring, history, announcement).await {
                Ok(names) => FileEvidence::Complete(names),
                Err(error) => {
                    // Recording an absence forgets the kept prefix, which it
                    // can't while `object` holds it.
                    drop(object);
                    return self.absent_snapshot_files(announcement, error).await;
                }
            }
        };
        object.keep_files(evidence.clone()).await?;
        object.release().await?;
        Ok(evidence)
    }

    /// What the `evidence` kept of an announced snapshot says of its files
    /// now. While it holds one of `deletable` back, it counts only while the
    /// body is in storage, so the device asks, downloading nothing: with a
    /// part unread, in each attempt, which the files operation's own wait
    /// paces; read whole, once the wait saved with it is over (§17.10).
    async fn kept_snapshot_files(
        &self,
        announcement: &SnapshotAnnouncement,
        input: ObjectInput,
        evidence: FileEvidence,
        deletable: &BTreeSet<(DeviceId, ObjectId)>,
    ) -> Result<FileEvidence, SyncError> {
        let path = input.object().path.clone();
        let previous_wait = match &evidence {
            FileEvidence::Complete(files) => {
                if files.is_disjoint(deletable) {
                    return Ok(evidence);
                }
                let wait = input.presence_wait().await?;
                if !self.waits.presence_due(&path, wait.as_ref()) {
                    return Ok(evidence);
                }
                Some(wait)
            }
            FileEvidence::Unproven(_) => None,
        };
        if self.storage.status(&path).await?.is_none() {
            // Recording an absence forgets the kept observation, which it
            // can't while `input` holds it.
            drop(input);
            return self.gone_snapshot_files(announcement).await;
        }
        if let Some(previous) = previous_wait {
            let wait = self.waits.next(previous.as_ref())?;
            input.keep_presence_wait(wait).await?;
            self.waits.arm_presence(&path, &wait);
        }
        Ok(evidence)
    }

    /// What a failed read of an announced snapshot says of its files. A read
    /// that found no body, of the prefix or past one this device kept, shows
    /// the snapshot is gone. Any other failure is returned.
    async fn absent_snapshot_files(
        &self,
        announcement: &SnapshotAnnouncement,
        error: SyncError,
    ) -> Result<FileEvidence, SyncError> {
        match error {
            SyncError::Storage(failed) if failed.failure() == StorageFailure::NotFound => {
                self.gone_snapshot_files(announcement).await
            }
            error => Err(error),
        }
    }

    /// Record that the body of `id` is gone, which forgets what was kept of
    /// it, the wait before asking about it again included.
    pub(crate) async fn record_gone_snapshot(&self, id: &SnapshotId) -> Result<(), SyncError> {
        self.database.record_absent_snapshot(id.clone(), BTreeSet::new()).await?;
        self.waits.forget_presence(&snapshot_object::path(self.history.store(), id)?);
        Ok(())
    }

    /// A snapshot whose body storage doesn't have names nothing: record its
    /// absence.
    async fn gone_snapshot_files(
        &self,
        announcement: &SnapshotAnnouncement,
    ) -> Result<FileEvidence, SyncError> {
        self.record_gone_snapshot(&announcement.snapshot).await?;
        Ok(FileEvidence::Complete(BTreeSet::new()))
    }
}

#[cfg(test)]
#[path = "sequence_files_tests.rs"]
mod tests;
