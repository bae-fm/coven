//! Journaled snapshot bytes, captured without holding the application writer.

use crate::Operations;
use coven_crypto::{DerivedKeys, MemberIdentity, StoreKeyring};
use coven_format::{
    admin::SnapshotId,
    sealed_snapshot::SnapshotObjectPrefix,
    sequence::{Purpose, SnapshotAnnouncement, SnapshotContent, SnapshotFile},
    snapshot::section,
};
use coven_foundation::files::StoreDirAccess;
use coven_foundation::{
    files::{FileArea, FileName},
    id_source::KeyId,
};
use coven_merge::Audience;
use coven_sync_base::SyncError;
use serde::{Deserialize, Serialize};

/// The snapshot a request asked for, as captured.
#[derive(Clone, Serialize, Deserialize)]
pub struct Capture {
    #[serde(with = "coven_sync_base::pending_encoding::snapshot_id")]
    pub(crate) id: SnapshotId,
    #[serde(with = "purpose")]
    pub(crate) purpose: Purpose,
    pub(crate) key: KeyId,
    pub(crate) name: String,
}

/// A captured snapshot file and what its upload has done.
#[derive(Clone, Serialize, Deserialize)]
pub struct SnapshotArtifact {
    pub(crate) capture: Capture,
    pub(crate) sealed: SealedFile,
    /// The newest breaking migration the file went through (§16.3).
    pub(crate) breaking_version: u32,
    /// The root of what a raise's signer attests in the file (§9.6).
    pub(crate) attests: Option<[u8; 32]>,
    pub(crate) session: Option<coven_storage::UploadSession>,
}

/// What a sealed snapshot file holds, for the announcement that names it.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct SealedFile {
    /// The slots it is of: those after `after` through `through`.
    pub(crate) after: u64,
    pub(crate) through: u64,
    /// How many rows it lists.
    pub(crate) rows: u64,
    pub(crate) size: u64,
    pub(crate) digest: [u8; 32],
}

impl SnapshotArtifact {
    /// The announcement of a snapshot of this file alone.
    pub(crate) fn announcement(&self) -> SnapshotAnnouncement {
        let SnapshotId { audience, device, number } = self.capture.id.clone();
        let SealedFile { after, through, rows, size, digest } = self.sealed;
        let key = self.capture.key;
        let file = SnapshotFile { device, number, after, through, key, size, rows, digest };
        SnapshotAnnouncement {
            audience,
            covers: through,
            breaking_version: self.breaking_version,
            content: match self.capture.purpose {
                Purpose::Ordinary => SnapshotContent::Ordinary(vec![file]),
                Purpose::Raise(version) => {
                    SnapshotContent::Raise { version, file, attests: self.attests }
                }
                Purpose::Reset => SnapshotContent::Reset(file),
            },
        }
    }
}

impl crate::journaled_operation::SequenceOperation {
    /// The snapshot body this operation owns: the one it is capturing,
    /// uploading, announcing, activating or finishing, or whose upload its
    /// undo deletes. Its journal still owns the references the capture
    /// holds (§17.10), and a listing of its folder leaves it (§16.8).
    pub fn snapshot(&self) -> Option<&SnapshotId> {
        use crate::journaled_operation::{OperationProgress, OperationStep};
        let (OperationProgress::Running(step) | OperationProgress::Undo { step, .. }) =
            &self.progress;
        match step {
            OperationStep::Capturing(capture) => Some(&capture.id),
            OperationStep::Uploading(artifact)
            | OperationStep::Announcing(artifact)
            | OperationStep::Activating { artifact, .. }
            | OperationStep::SnapshotApplied { artifact, .. } => Some(&artifact.capture.id),
            OperationStep::Preparing
            | OperationStep::Copy(_)
            | OperationStep::Claiming
            | OperationStep::Applied(_)
            | OperationStep::Satisfied => None,
        }
    }
}

pub(crate) mod purpose {
    use super::*;
    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Purpose,
        output: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Purpose::Ordinary => (0, None),
            Purpose::Raise(version) => (1, Some(*version)),
            Purpose::Reset => (2, None),
        }
        .serialize(output)
    }
    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        input: D,
    ) -> Result<Purpose, D::Error> {
        match <(u8, Option<u32>)>::deserialize(input)? {
            (0, None) => Ok(Purpose::Ordinary),
            (1, Some(version)) => Ok(Purpose::Raise(version)),
            (2, None) => Ok(Purpose::Reset),
            _ => Err(serde::de::Error::custom("invalid snapshot purpose")),
        }
    }
}

/// A capture artifact's file name: a recorded name that is not one is damage.
#[expect(
    clippy::map_err_ignore,
    reason = "a stored value that won't convert or decode is DamagedDatabase"
)]
fn artifact_name(name: &str) -> Result<FileName, SyncError> {
    Ok(FileName::new(name).map_err(|_| coven_database::DbError::DamagedDatabase)?)
}

impl Operations {
    /// The file of a capture's artifact.
    pub fn artifact_file(
        &self,
        name: &str,
    ) -> Result<coven_foundation::files::AtomicFile, SyncError> {
        Ok(self.directory.file(FileArea::AppProvided, &artifact_name(name)?))
    }

    /// Delete a capture's artifact, deleting its size's row first, so
    /// `coven_library_bytes` never counts bytes that are gone (§17.8,
    /// Appendix C.3).
    pub async fn remove_artifact(&self, name: &str) -> Result<(), SyncError> {
        let file = self.artifact_file(name)?;
        self.database.forget_capture(name.to_owned()).await?;
        file.remove()?;
        Ok(())
    }

    /// Create a capture's artifact for writing, holding the store until the
    /// writer ends.
    pub fn artifact_writer(
        &self,
        name: &str,
    ) -> Result<coven_foundation::files::FileWriter, SyncError> {
        Ok(self.directory.create_writer(FileArea::AppProvided, &artifact_name(name)?)?)
    }

    /// Take `capture`'s snapshot into its artifact. A raise takes its
    /// capture again from the state just applied, which a pass may have moved
    /// on since its operation prepared, and gets `None` once that capture
    /// moved to a later version, as an addition or a later breaking
    /// migration moves it (§16.3, §18.5).
    #[expect(
        clippy::map_err_ignore,
        reason = "a send fails only when the reader is gone, which BrokenPipe names"
    )]
    pub(crate) async fn capture_snapshot(
        &self,
        capture: &Capture,
        ring: &StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<SnapshotArtifact>, SyncError> {
        // Capturing precedes any provider request. A partial local file from
        // this journal step has no remote identity and can be replaced.
        self.remove_artifact(&capture.name).await?;
        if let Purpose::Raise(version) = capture.purpose {
            let audience = capture.id.audience.clone();
            if self.database.prepare_raise_capture(audience, version).await?.is_none() {
                return Ok(None);
            }
        }
        let writer = self.artifact_writer(&capture.name)?;
        let path = coven_sync_objects::snapshot_object::path(self.history.store(), &capture.id)?;
        let key = coven_sync_base::write_seal::derive(ring, &capture.id.audience, capture.key)?;
        // A raise's signer attests with the key its snapshot is sealed with.
        let hasher = key.authorship_hasher();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let (header_sender, header_receiver) = tokio::sync::oneshot::channel();
        let key_id = capture.key;
        let purpose = capture.purpose;
        let begin = move |header: &coven_format::snapshot::SnapshotHeader| {
            let prefix = SnapshotObjectPrefix {
                audience: header.id.audience.clone(),
                key: key_id,
                after: header.after,
                through: header.through,
                purpose,
            };
            header_sender
                .send((prefix, header.counts[section::LISTED]))
                .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
        };
        let emit = move |frame| {
            sender
                .blocking_send(frame)
                .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
        };
        let produce = async {
            match capture.purpose {
                Purpose::Raise(version) => {
                    let id = capture.id.clone();
                    self.database
                        .write_raise_snapshot(id, version, capture.key, hasher, begin, emit)
                        .await
                        .map(|written| (written.breaking_version, written.attests))
                }
                _ => self
                    .database
                    .write_snapshot(capture.id.clone(), begin, emit)
                    .await
                    .map(|breaking_version| (breaking_version, None)),
            }
        };
        let consume = seal_frames(writer, header_receiver, receiver, &path, key, member);
        let (produced, consumed) = tokio::join!(produce, consume);
        let (breaking_version, attests) = match produced {
            Err(coven_database::SnapshotWriteError::Database(error)) => return Err(error.into()),
            Err(coven_database::SnapshotWriteError::Format(error)) => return Err(error.into()),
            Err(coven_database::SnapshotWriteError::Output(error)) => {
                consumed?;
                return Err(SyncError::disk(error));
            }
            Ok(written) => written,
        };
        let sealed = consumed?;
        Ok(Some(SnapshotArtifact {
            capture: capture.clone(),
            sealed,
            breaking_version,
            attests,
            session: None,
        }))
    }
}

/// Seal the frames after the prefix that `header` sends with the number of rows
/// that the file lists.
#[expect(
    clippy::map_err_ignore,
    reason = "a header channel closed before its header leaves the snapshot truncated"
)]
async fn seal_frames(
    mut writer: coven_foundation::files::FileWriter,
    header: tokio::sync::oneshot::Receiver<(SnapshotObjectPrefix, u64)>,
    mut receiver: tokio::sync::mpsc::Receiver<Vec<u8>>,
    path: &coven_storage::ObjectPath,
    key: DerivedKeys,
    member: &MemberIdentity,
) -> Result<SealedFile, SyncError> {
    let (header, rows) = header.await.map_err(|_| coven_format::Error::Truncated)?;
    let prefix = header.encode()?;
    let signature = member.keys().sign_prefix(path.as_str(), &prefix);
    let (mut sealer, start) = coven_sync_base::sealed_stream::StreamSealer::start(
        path.clone(),
        prefix,
        Some(signature),
        key,
    );
    writer.append(&start).await?;
    let mut chunk = zeroize::Zeroizing::new(Vec::with_capacity(coven_format::chunks::CHUNK_SIZE));
    while let Some(frame) = receiver.recv().await {
        let mut remaining = frame.as_slice();
        while !remaining.is_empty() {
            let length = remaining.len().min(coven_format::chunks::CHUNK_SIZE - chunk.len());
            chunk.extend_from_slice(&remaining[..length]);
            remaining = &remaining[length..];
            if chunk.len() == coven_format::chunks::CHUNK_SIZE {
                let piece = sealer.chunk(&chunk)?;
                writer.append(&piece).await?;
                chunk.clear();
            }
        }
    }
    if !chunk.is_empty() {
        let piece = sealer.chunk(&chunk)?;
        writer.append(&piece).await?;
    }
    let (signature, digest, size) = sealer.finish(member);
    writer.append(signature.as_bytes()).await?;
    writer.finish().await?;
    let SnapshotObjectPrefix { after, through, .. } = header;
    Ok(SealedFile { after, through, rows, size, digest: *digest.as_bytes() })
}

/// A request for a snapshot of an audience.
#[derive(Clone, Serialize, Deserialize)]
pub struct SnapshotRequest {
    /// The audience to snapshot.
    #[serde(with = "coven_sync_base::pending_encoding::audience")]
    pub audience: Audience,
    /// Why the snapshot is taken.
    #[serde(with = "purpose")]
    pub purpose: Purpose,
}

#[cfg(test)]
#[path = "snapshot_capture_tests.rs"]
pub(crate) mod tests;
