//! What a device adds its next snapshot file to, and what it does with the file
//! once other devices announced while it uploaded (§16.2).

use crate::{
    operations_facet::snapshot_capture::{Capture, SealedFile, SnapshotArtifact},
    Operations,
};
use coven_crypto::StoreKeyring;
use coven_format::{
    next_file::EarlierSnapshot,
    sequence::{Purpose, SnapshotAnnouncement, SnapshotContent, SnapshotFile},
};
use coven_merge::Audience;
use coven_sync_base::SyncError;
use coven_sync_objects::history::History;
use serde::{Deserialize, Serialize};

/// What an operation does once it has deleted a file that it doesn't announce.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AfterGivingUp {
    /// Capture again.
    StartOver,
    /// End satisfied: a newer snapshot has the file's slots.
    End,
}

/// What an operation does with the file that it uploaded.
pub(crate) enum UploadedFile {
    /// Name it in the slot that it claims next.
    Announce,
    /// Delete it, then do this.
    GiveUp(AfterGivingUp),
}

/// Whether a device that seals its own file of `audience` with `own` may name
/// one sealed with `key` beside it. A new device finds one store key, which has
/// to open each file of the store's snapshot. The keys of a circle are in the
/// store's history, and the device that announces a file has to have its key, to
/// send it to the circle's members (§12.1, §16.4).
fn may_name(
    ring: &StoreKeyring,
    audience: &Audience,
    own: coven_foundation::id_source::KeyId,
    file: &SnapshotFile,
) -> bool {
    match audience {
        Audience::Store => file.key == own,
        Audience::Circle(_) => {
            coven_sync_base::write_seal::held(ring, audience, file.key).is_some()
        }
    }
}

impl SnapshotArtifact {
    /// This file, as an announcement names it.
    fn file(&self) -> SnapshotFile {
        let SealedFile { after, through, rows, size, digest } = self.sealed;
        let Capture { id, key, .. } = &self.capture;
        SnapshotFile {
            device: id.device,
            number: id.number,
            after,
            through,
            key: *key,
            size,
            rows,
            digest,
        }
    }

    /// The announcement that names this file: alone for a raise or a reset, and
    /// otherwise beside those files of the audience's newest usable snapshot
    /// that aren't inside it (`SnapshotChoice.choose_announced`).
    pub(crate) fn announcement(&self, history: &History) -> SnapshotAnnouncement {
        let audience = self.capture.id.audience.clone();
        let file = self.file();
        let through = file.through;
        let (covers, content) = match self.capture.purpose {
            Purpose::Ordinary => match history.newest_usable(&audience) {
                Some((_, newest)) => (
                    newest.covers.max(through),
                    SnapshotContent::Ordinary(coven_format::next_file::beside(
                        newest.files(),
                        file,
                    )),
                ),
                None => (through, SnapshotContent::Ordinary(vec![file])),
            },
            Purpose::Raise(version) => {
                (through, SnapshotContent::Raise { version, file, attests: self.attests })
            }
            Purpose::Reset => (through, SnapshotContent::Reset(file)),
        };
        SnapshotAnnouncement { audience, covers, breaking_version: self.breaking_version, content }
    }

    /// What becomes of this file, given what other devices announced since the
    /// capture.
    pub(crate) fn uploaded(
        &self,
        history: &History,
        ring: &StoreKeyring,
    ) -> Result<UploadedFile, SyncError> {
        let Capture { id, purpose, key, .. } = &self.capture;
        let announcement = self.announcement(history);
        let start_over = UploadedFile::GiveUp(AfterGivingUp::StartOver);
        if !history.preparation_current(&announcement) {
            return Ok(start_over);
        }
        if *purpose != Purpose::Ordinary {
            return Ok(UploadedFile::Announce);
        }
        // The state that a later raise or reset replaced.
        if history
            .last_boundary(&id.audience, u64::MAX)
            .is_some_and(|last| last.entry().get() > self.sealed.through)
        {
            return Ok(start_over);
        }
        // A store snapshot, its announcement's slot and a floor that names it
        // have one key (§16.4).
        let replaced = id.audience == Audience::Store && *key != history.metadata_key(ring)?;
        if replaced
            || !announcement.files().iter().all(|file| may_name(ring, &id.audience, *key, file))
        {
            return Ok(start_over);
        }
        let own = self.file();
        let covered = history.newest_usable(&id.audience).is_some_and(|(_, newest)| {
            newest.purpose() == Purpose::Ordinary
                && newest.files().iter().any(|file| own.inside(file))
        });
        Ok(if covered { UploadedFile::GiveUp(AfterGivingUp::End) } else { UploadedFile::Announce })
    }
}

impl Operations {
    /// The snapshot that `capture` adds its file to. Its file is whole when
    /// there is none: it is for a raise or a reset, the audience has no usable
    /// snapshot, or the whole file of the newest one is old or gone.
    pub(crate) async fn earlier_snapshot(
        &self,
        history: &History,
        ring: &StoreKeyring,
        capture: &Capture,
    ) -> Result<Option<EarlierSnapshot>, SyncError> {
        let audience = &capture.id.audience;
        if capture.purpose != Purpose::Ordinary {
            return Ok(None);
        }
        let Some((_, newest)) = history.newest_usable(audience) else { return Ok(None) };
        let mut earlier = EarlierSnapshot {
            covers: newest.covers,
            files: newest.files().to_vec(),
            barred: Default::default(),
        };
        let whole = newest.id(earlier.whole());
        let path = coven_sync_objects::snapshot_object::path(self.history.store(), &whole)?;
        // Storage is asked each time. An observation that this device saved
        // can't tell that the file is gone.
        let Some(stored) = self.storage.status(&path).await? else {
            tracing::warn!(
                ?path,
                ?audience,
                "storage lacks the whole file of the newest snapshot; the next file is whole"
            );
            return Ok(None);
        };
        if coven_sync_base::published_before(
            &stored,
            coven_sync_base::WHOLE_FILE_LIFE,
            &*self.clock,
        ) {
            return Ok(None);
        }
        for file in newest.files() {
            // A new device loads no snapshot that names a lost file. The file
            // check records each one that it finds missing (§17.10).
            if !may_name(ring, audience, capture.key, file)
                || self.database.snapshot_absent(newest.id(file)).await?
            {
                earlier.barred.insert((file.device, file.number));
            }
        }
        Ok(Some(earlier))
    }
}

#[cfg(test)]
#[path = "snapshot_announcing_tests.rs"]
mod tests;
