//! Uploaded-file deletion is derived from checked references in retained data.
use crate::snapshot_file_scan::{Listing, UploaderScan};
use crate::Retention;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::operation_kind;
use coven_database::{DownloadedPartStream, FileEvidence, NewOperation, Slot, UnprovenFiles};
use coven_format::{sealed_write::WriteObjectPrefix, sequence::SnapshotAnnouncement};
use coven_foundation::id_source::{DeviceId, ObjectId};
use coven_storage::{ObjectPath, StorageFailure};
use coven_sync_base::{
    object_input::ObjectInput, OperationKind, OperationRejection, PendingReason, PendingRecord,
    PendingSubject, RequiredUpdate, SyncError,
};
use coven_sync_history::Session;
use coven_sync_objects::{
    history::History,
    slot_object::{self, SlotBody},
    snapshot_authorship::SnapshotAuthorship,
    snapshot_object::{self, SnapshotObject},
};
use coven_sync_operations::SequenceOperation;
use std::{collections::BTreeSet, sync::Arc};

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
                session.history().deletes_for(self.history.device, member.member(), *uploader)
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
                self.history
                    .database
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
    pub(crate) async fn retain_files(
        &self,
        session: &Session,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let uploaders = self.file_uploaders(session, member);
        let scans = self.uploader_scans(&session.history(), &uploaders, Listing::AtStop).await?;
        let candidates = self.history.database.file_candidates(uploaders.clone()).await?;
        let records = self.history.database.operations().await?;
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
            self.history.waits.begin_attempt(id),
            self.delete_files(session, ring, member, uploaders, scans, id),
        )
        .await;
        match result {
            Ok(()) => {
                self.history.database.finish_operation(id).await?;
                self.history.waits.operation_advanced(id);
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
        let member = self.history.member.read()?.ok_or(StorageFailure::MemberKeysMissing)?;
        let mut ring = self.sequence.ring(&mut session, &member).await?;
        self.sequence.read_forward(&mut session, &mut ring, &member).await?;
        self.sequence.settle_open(&mut session, &mut ring, &member).await?;
        if !self.history.registered(&session) {
            return Err(SyncError::Rejected(OperationRejection::NotAllowed));
        }
        let uploaders = self.file_uploaders(&session, &member);
        let scans = self.uploader_scans(&session.history(), &uploaders, Listing::Every).await?;
        let records = self.history.database.operations().await?;
        if let Some(capture) = Self::unfinished_capture(&records)? {
            return Err(SyncError::SnapshotPending(capture));
        }
        let existing = records.iter().find(|record| record.kind == operation_kind::SEQUENCE_FILES);
        let id = self.files_operation(existing).await?;
        let result = coven_database::in_commit_scope(self.history.waits.begin_attempt(id), async {
            // A gone device whose key still works may have started
            // uploads or stored snapshot bodies since this device last
            // cleared its storage. Its uploads end before its folders are
            // listed again, its files' among them (§16.6).
            for device in uploaders.iter().filter(|device| **device != self.history.device) {
                self.clear_gone_storage(&session, *device).await?;
            }
            self.delete_files(&session, &ring, &member, uploaders.clone(), scans, id).await
        })
        .await;
        match result {
            Ok(()) => {
                self.history.database.finish_operation(id).await?;
                self.history.waits.operation_advanced(id);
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
    /// that read through `since`, or was added after it (§17.10). A device
    /// sends its writes in the order it made them, so each one it made
    /// without reading that far is then published, and the retained slots or
    /// snapshots show what it names. A gone device's later writes don't
    /// count (§14.1), and this device's own unpublished writes protect what
    /// they name locally.
    async fn seen_by_all(&self, session: &Session) -> Result<impl Fn(Slot) -> bool, SyncError> {
        let writers = session.history().writers(self.history.device);
        let reads = self.history.database.published_reads(writers.devices().collect()).await?;
        let through = writers.through(&reads);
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
        let candidates = self.history.database.file_candidates(uploaders).await?;
        let protected: Vec<_> = candidates
            .iter()
            .filter(|file| file.protected)
            .map(|file| (file.device, file.object))
            .collect();
        self.history.database.settle_file_candidates(protected, Vec::new()).await?;
        // A device's reads only advance, so what it has read now it has read
        // when the candidates are read again below.
        let seen = self.seen_by_all(session).await?;
        if !candidates.iter().any(|file| !file.protected && seen(file.since)) {
            return Ok(());
        }
        let mut referenced = BTreeSet::new();
        let first = session.floor().map_or(coven_merge::Slot::FIRST, |floor| floor.header.first);
        for number in coven_merge::SlotRange::new(first, session.through()) {
            let path = self.history.path(number);
            let input = match ObjectInput::retained(&self.history.database, &path).await? {
                Some(input) => input,
                None => self.history.fetch(&path).await?.ok_or(StorageFailure::NotFound)?,
            };
            let evidence = self.slot_files(&input, &session.history(), ring, member).await?;
            referenced.extend(self.complete_files(evidence, id, &session.history(), member)?);
            input.release().await?;
        }
        for announcement in session.history().announcements.values() {
            if self.history.database.snapshot_absent(announcement.snapshot.clone()).await? {
                continue;
            }
            let evidence = self.snapshot_files(announcement, &session.history(), ring).await?;
            referenced.extend(self.complete_files(evidence, id, &session.history(), member)?);
        }
        // Local protection is checked after the asynchronous reference reads.
        for file in self
            .history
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
            self.history
                .storage
                .delete(&ObjectPath::file(self.history.store(), file.device, file.object))
                .await?;
            self.history
                .database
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
            FileEvidence::Unproven(reason) => {
                let reason = match reason {
                    UnprovenFiles::Parts(parts) => {
                        let (audience, key) =
                            parts.into_iter().next().expect("unread parts name a key");
                        let holders = Some(history.key_holders(&audience, key, member.member()));
                        PendingReason::KeyUnavailable { audience, key, holders }
                    }
                    UnprovenFiles::Schema(version) => {
                        PendingReason::UpdateRequired(RequiredUpdate::AppSchema { version })
                    }
                };
                Err(SyncError::Pending(Box::new(PendingRecord::new(
                    PendingSubject::Operation { id, kind: OperationKind::RetainFiles },
                    reason,
                ))))
            }
        }
    }

    async fn reuse_files(
        &self,
        recorded: Option<FileEvidence>,
        history: &History,
        ring: &StoreKeyring,
    ) -> Result<Option<FileEvidence>, SyncError> {
        let Some(evidence) = recorded else {
            return Ok(None);
        };
        if let FileEvidence::Unproven(reason) = &evidence {
            if reason.changed(
                |audience, key| history.accepted(ring, audience, key),
                &self.history.database.write_schema_versions().await?,
            ) {
                return Ok(None);
            }
        }
        Ok(Some(evidence))
    }

    pub(crate) async fn slot_files(
        &self,
        input: &ObjectInput,
        history: &History,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<FileEvidence, SyncError> {
        if let Some(evidence) = self.reuse_files(input.files().await?, history, ring).await? {
            return Ok(evidence);
        }
        input.receive(self.history.storage.as_ref()).await?;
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
        let mut schema = None;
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
                match self.history.database.write_file_references(write, skipped).await? {
                    FileEvidence::Complete(references) => files.extend(references),
                    FileEvidence::Unproven(UnprovenFiles::Parts(parts)) => unread.extend(parts),
                    FileEvidence::Unproven(UnprovenFiles::Schema(version)) => {
                        schema = Some(version)
                    }
                }
            }
        }
        let evidence = match schema {
            Some(version) => FileEvidence::Unproven(UnprovenFiles::Schema(version)),
            None if !unread.is_empty() => FileEvidence::Unproven(UnprovenFiles::Parts(unread)),
            None => FileEvidence::Complete(files),
        };
        input.keep_files(evidence.clone()).await?;
        Ok(evidence)
    }

    pub(crate) async fn snapshot_files(
        &self,
        announcement: &SnapshotAnnouncement,
        history: &History,
        ring: &StoreKeyring,
    ) -> Result<FileEvidence, SyncError> {
        let path = snapshot_object::path(self.history.store(), &announcement.snapshot)?;
        let object = match SnapshotObject::read_prefix(
            &self.history.database,
            self.history.storage.as_ref(),
            &path,
        )
        .await
        {
            Ok(object) => object,
            Err(SyncError::Storage(error)) if error.failure() == StorageFailure::NotFound => {
                self.history
                    .database
                    .record_absent_snapshot(announcement.snapshot.clone(), BTreeSet::new())
                    .await?;
                return Ok(FileEvidence::Complete(BTreeSet::new()));
            }
            Err(error) => return Err(error),
        };
        if let Some(evidence) = self.reuse_files(object.files().await?, history, ring).await? {
            return Ok(evidence);
        }
        let prefix = object.prefix();
        let evidence = if !history.accepted(ring, &prefix.audience, prefix.key) {
            FileEvidence::Unproven(UnprovenFiles::Parts(BTreeSet::from([(
                prefix.audience.clone(),
                prefix.key,
            )])))
        } else if !self.history.database.write_schema_versions().await?.contains(&match prefix
            .purpose
        {
            coven_format::sequence::Purpose::Raise(version) => version,
            _ => self.history.database.schema_version().await?,
        }) {
            let coven_format::sequence::Purpose::Raise(version) = prefix.purpose else {
                unreachable!("current schema is supported");
            };
            FileEvidence::Unproven(UnprovenFiles::Schema(version))
        } else {
            object.check_announced(self.history.storage.as_ref(), announcement).await?;
            let staging = self
                .history
                .database
                .stage_snapshot(announcement.snapshot.clone(), object.prefix().clone())
                .await?;
            FileEvidence::Complete(
                self.snapshot_references(&object, announcement, history, ring, staging).await?,
            )
        };
        object.keep_files(evidence.clone()).await?;
        object.release().await?;
        Ok(evidence)
    }
}

impl Retention {
    /// The files a snapshot's rows and losses name, from its body read once
    /// into `staging` for the loader's checks. The check is the staging's
    /// last phase, and a failure before it removes what it staged (§16.2).
    async fn snapshot_references(
        &self,
        object: &SnapshotObject,
        announcement: &SnapshotAnnouncement,
        history: &History,
        ring: &StoreKeyring,
        mut staging: coven_database::SnapshotStaging,
    ) -> Result<BTreeSet<(DeviceId, ObjectId)>, SyncError> {
        let path = object.path();
        let read = async {
            let body = object
                .read_body(
                    self.history.storage.as_ref(),
                    ring,
                    announcement,
                    Some(&mut staging),
                    None,
                )
                .await?;
            staging
                .finish()
                .await
                .map_err(|error| coven_sync_base::write_object::database_failure(path, error))?;
            Ok(body)
        }
        .await;
        let body = match read {
            Ok(body) => body,
            Err(error) => {
                return Err(self.history.end_staged(error, staging, announcement, ring).await)
            }
        };
        let author = match object.authenticate(
            history,
            &announcement.snapshot,
            &body.digest,
            &announcement.digest,
        ) {
            Ok(author) => author,
            Err(error) => {
                return Err(match staging.discard().await {
                    Ok(()) => error,
                    Err(cleanup) => SyncError::cleanup(error, cleanup.into()),
                })
            }
        };
        let authorship = Arc::new(SnapshotAuthorship {
            store: self.history.store(),
            history: history.clone(),
            ring: ring.clone(),
        });
        match self
            .history
            .database
            .validate_snapshot(announcement.snapshot.clone(), staging, author, authorship)
            .await
        {
            Ok(files) => Ok(files),
            Err(error) => Err(self
                .history
                .judge_staged_body(error, &[(announcement.clone(), path.clone())], ring, |error| {
                    coven_sync_base::write_object::database_failure(path, error)
                })
                .await),
        }
    }
}

#[cfg(test)]
#[path = "sequence_files_tests.rs"]
mod tests;
