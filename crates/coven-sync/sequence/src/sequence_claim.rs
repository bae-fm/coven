//! Exact-byte claim publication and settlement, independent of its slot kind.

use crate::Sequence;
use coven_crypto::{MemberIdentity, StoreKeyring};
use coven_database::{
    ClaimAttempt, ClaimRead, ClaimSettlement, ClaimWork, PassMove, SlotMeter, StoreDatabase,
};
use coven_format::{
    sealed_slot::{SlotKind, SlotObjectPrefix},
    sealed_write::WriteObjectPrefix,
    sequence::SlotHeader,
};
use coven_merge::Audience;
use coven_storage::{ObjectNote, StorageFailure, UploadSession};
use coven_sync_base::{sealed_stream::SealedStream, stream_input::StreamInput, SyncError};
use coven_sync_files::recorded_upload::{self, UploadSource, Uploaded};
use coven_sync_history::{next_slot, Session};
use coven_sync_objects::{floor_object::FloorObject, slot_object};
use std::io::{Cursor, Read};

struct ClaimSource {
    database: StoreDatabase,
    /// What a storage service learns with the slot.
    note: ObjectNote,
    /// Counts this attempt's bytes for the running pass.
    meter: std::sync::Arc<SlotMeter>,
}
impl UploadSource for ClaimSource {
    type Error = SyncError;
    async fn read(&mut self, offset: u64, length: usize) -> Result<Vec<u8>, SyncError> {
        Ok(self.database.claim_range(offset, length).await?)
    }
    async fn save(&mut self, session: UploadSession) -> Result<(), SyncError> {
        Ok(self.database.save_claim_upload(serde_json::to_vec(&session)?).await?)
    }
    fn keep_going(&self) -> bool {
        true
    }
    fn note(&self) -> ObjectNote {
        self.note.clone()
    }
    fn hears(&self) -> Option<std::sync::Arc<dyn Fn(u64) + Send + Sync>> {
        let meter = self.meter.clone();
        Some(std::sync::Arc::new(move |sent| meter.reached(sent)))
    }
}

impl Sequence {
    /// Settlement precedes every new attempt. A landed operation keeps its
    /// journal until its owner commits the corresponding operation transition.
    pub async fn settle_open(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<Option<ClaimSettlement>, SyncError> {
        let Some(claim) = self.database.current_claim().await? else {
            return Ok(None);
        };
        let path = claim.attempts.last().expect("journal has an attempt");
        if claim.settlement == ClaimSettlement::DeviceIdInUse {
            return Err(self
                .history
                .stop_copy(coven_sync_base::DeviceIdEvidence::UnattemptedSlot {
                    slot: path.slot_number().expect("claim slot"),
                })
                .await);
        }
        self.remove_compacted_attempts(&claim, session.floor()).await?;
        if matches!(claim.settlement, ClaimSettlement::Landed | ClaimSettlement::NotLanded) {
            session.found_claim_taken(path.slot_number().expect("claim slot"));
        }
        if claim.settlement == ClaimSettlement::NotLanded {
            return Ok(Some(claim.settlement));
        }
        if claim.settlement == ClaimSettlement::Landed {
            self.apply_claim(session, ring, member).await?;
            return Ok(Some(ClaimSettlement::Landed));
        }
        let input = self.history.fetch(path).await?;
        if input.is_some() {
            session.found_claim_taken(path.slot_number().expect("claim slot"));
        }
        let (result, floor) = self
            .settle_attempt(session, ring, member, path, async move |session, ring| {
                let Some(input) = input else {
                    return Ok(self.database.settle_claim(ClaimRead::Kept(None)).await?);
                };
                let bytes = input.local_bytes().await?;
                let received =
                    slot_object::open(bytes.clone(), path, ring, session.history(), |audience| {
                        coven_sync_base::effects::belongs(
                            &session.history().state,
                            audience,
                            &member.member(),
                        )
                    })?;
                self.history.check_copy(&received, path).await?;
                Ok(self.database.settle_claim(ClaimRead::Kept(Some(Box::new(bytes)))).await?)
            })
            .await?;
        self.act_on_settlement(session, ring, member, &claim, floor, result).await?;
        Ok(Some(result))
    }

    async fn settle_compacted(
        &self,
        floor: &FloorObject,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<ClaimSettlement, SyncError> {
        let (_, snapshot) = self.history.floor_history(floor, ring, member).await?;
        let (last_claim, digest) =
            match snapshot.contents().claims().iter().find(|claim| claim.device == self.device) {
                Some(claim) => (claim.number, claim.digest),
                None => (0, None),
            };
        Ok(self
            .database
            .settle_claim(ClaimRead::Compacted {
                first: floor.header.first.get(),
                covers: snapshot.announcement().covers,
                last_claim,
                digest,
            })
            .await?)
    }

    /// Claim and send the next slot for the queue as it stands.
    pub async fn publish_current(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<ClaimSettlement, SyncError> {
        self.state.check()?;
        // Claiming moves data: the sync state shows the pass syncing (§19.1).
        self.state.moved(PassMove::Claimed);
        let claim = self.database.current_claim().await?.ok_or(coven_database::DbError::NoClaim)?;
        let path = claim.attempts.last().expect("claim has an attempt");
        let upload = self.database.claim_upload().await?;
        let recorded: Option<UploadSession> =
            upload.session.map(|bytes| serde_json::from_slice(&bytes)).transpose()?;
        // A resumed session starts where the provider confirmed it.
        let confirmed = recorded.as_ref().map_or(0, UploadSession::confirmed_bytes);
        let meter = self.database.pass_progress().sending(confirmed, upload.size);
        let publication = match recorded_upload::create(
            self.storage.as_ref(),
            path,
            upload.size,
            recorded,
            &mut ClaimSource {
                database: self.database.clone(),
                note: upload.membership.map_or(ObjectNote::Plain, ObjectNote::Membership),
                meter: std::sync::Arc::new(meter),
            },
        )
        .await?
        {
            Uploaded::Stored(object) => object,
            Uploaded::Occupied(_) => {
                session.found_claim_taken(path.slot_number().expect("claim slot"));
                return Ok(self.settle_open(session, ring, member).await?.expect("open journal"));
            }
            Uploaded::Paused => unreachable!("claims retain their initiation until settlement"),
        };
        session.found_claim_taken(path.slot_number().expect("claim slot"));
        let (result, floor) = self
            .settle_attempt(session, ring, member, path, async |_, _| {
                Ok(self.database.settle_claim(ClaimRead::Created).await?)
            })
            .await?;
        // The landed slot's bytes are the ones this attempt sent: keep them
        // for applying it, unless the floor compacted it.
        if result == ClaimSettlement::Landed
            && floor
                .as_ref()
                .is_none_or(|floor| floor.header.first <= path.slot_number().expect("claim slot"))
        {
            let object = match publication {
                Some(object) => object,
                None => self.storage.status(path).await?.ok_or(StorageFailure::NotFound)?,
            };
            coven_sync_base::object_input::ObjectInput::observe(&self.database, &object)
                .await?
                .keep_claim_bytes()
                .await?;
        }
        self.act_on_settlement(session, ring, member, &claim, floor, result).await
    }

    /// Settle the open claim's attempt at `path` against the floor storage
    /// holds now. A floor past its slot compacted it, and the floor's
    /// snapshot says whether it landed; otherwise, once the floor is
    /// authenticated, `settle` decides from what the slot showed.
    async fn settle_attempt(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        path: &coven_storage::ObjectPath,
        settle: impl AsyncFnOnce(&Session, &mut StoreKeyring) -> Result<ClaimSettlement, SyncError>,
    ) -> Result<(ClaimSettlement, Option<FloorObject>), SyncError> {
        let floor = self.history.read_floor(session.floor(), ring, member).await?;
        let compacted = floor
            .as_ref()
            .filter(|floor| floor.header.first > path.slot_number().expect("claim slot"));
        let result = match compacted {
            Some(floor) => {
                session.found_claim_taken(path.slot_number().expect("claim slot"));
                self.settle_compacted(floor, ring, member).await?
            }
            None => {
                if let Some(floor) = &floor {
                    self.history
                        .authenticate_floor_from(
                            floor,
                            session.history(),
                            session.through(),
                            ring,
                            member,
                        )
                        .await?;
                }
                settle(session, ring).await?
            }
        };
        Ok((result, floor))
    }

    /// Act on the settlement of `claim`'s last attempt: a slot
    /// claimed under this device's id by another installation stops this
    /// copy; attempts the floor compacted are deleted; a landed claim
    /// applies, after the floor's snapshots when the floor passed the
    /// applied prefix.
    async fn act_on_settlement(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        claim: &coven_database::Claim,
        floor: Option<FloorObject>,
        result: ClaimSettlement,
    ) -> Result<ClaimSettlement, SyncError> {
        let path = claim.attempts.last().expect("claim has an attempt");
        if result == ClaimSettlement::DeviceIdInUse {
            return Err(self
                .history
                .stop_copy(coven_sync_base::DeviceIdEvidence::UnattemptedSlot {
                    slot: path.slot_number().expect("claim slot"),
                })
                .await);
        }
        self.remove_compacted_attempts(claim, floor.as_ref()).await?;
        if result == ClaimSettlement::Landed {
            if let Some(floor) =
                floor.filter(|floor| floor.header.first.get() > session.through().saturating_add(1))
            {
                self.history.reload_floor(session, floor, ring, member, None).await?;
            }
            self.apply_claim(session, ring, member).await?;
        }
        Ok(result)
    }

    /// A delayed create can recreate a deleted name. Its attempt remains in
    /// the journal until this deletion succeeds, including across retries.
    async fn remove_compacted_attempts(
        &self,
        claim: &coven_database::Claim,
        floor: Option<&FloorObject>,
    ) -> Result<(), SyncError> {
        let Some(floor) = floor else {
            return Ok(());
        };
        for path in &claim.attempts {
            if path.slot_number().expect("claim slot") < floor.header.first {
                self.storage.delete(path).await?;
            }
        }
        Ok(())
    }

    async fn apply_claim(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
    ) -> Result<(), SyncError> {
        let claim = self.database.current_claim().await?.ok_or(coven_database::DbError::NoClaim)?;
        let path = claim.attempts.last().expect("claim has an attempt");
        let at = path.slot_number().expect("claim slot");
        if at.get() > session.through() {
            let input =
                match coven_sync_base::object_input::ObjectInput::retained(&self.database, path)
                    .await?
                {
                    Some(input) => input,
                    None => {
                        let object =
                            self.storage.status(path).await?.ok_or(StorageFailure::NotFound)?;
                        coven_sync_base::object_input::ObjectInput::observe(&self.database, &object)
                            .await?
                    }
                };
            input.keep_claim_bytes().await?;
            let received = slot_object::open(
                input.local_bytes().await?,
                path,
                ring,
                session.history(),
                |audience| {
                    coven_sync_base::effects::belongs(
                        &session.history().state,
                        audience,
                        &member.member(),
                    )
                },
            )?;
            let mut history = session.history().clone();
            let incoming = history.consume(received, member.member());
            history.acquire(ring, member)?;
            self.history.follow_person_entries(session.history(), &history, member)?;
            self.history.apply(session, incoming, history, ring, member).await?;
            input.release().await?;
        } else if let Some(input) =
            coven_sync_base::object_input::ObjectInput::retained(&self.database, path).await?
        {
            // Applied before it was claimed, as a store's creation is
            // (§10.3), or installed by a reload: the bytes kept for applying
            // are no longer needed.
            input.release().await?;
        }
        if matches!(claim.work, ClaimWork::Writes(_)) {
            self.database.finish_claim(None).await?;
        }
        Ok(())
    }

    #[expect(
        clippy::map_err_ignore,
        reason = "a send fails only when the reader is gone, which BrokenPipe names"
    )]
    /// Send the queue's writes through slot `through`.
    pub async fn send_writes(
        &self,
        session: &mut Session,
        ring: &mut StoreKeyring,
        member: &MemberIdentity,
        through: u64,
    ) -> Result<(), SyncError> {
        self.history.check_binding(session, member)?;
        if !session.history().state.devices.contains_key(&self.device) {
            return Ok(());
        }
        loop {
            let current = self.database.current_claim().await?;
            if let Some(claim) = &current {
                if !matches!(claim.work, ClaimWork::Writes(_)) {
                    return Ok(());
                }
                match claim.settlement {
                    ClaimSettlement::Unknown | ClaimSettlement::Retry => {
                        match self.publish_current(session, ring, member).await? {
                            ClaimSettlement::Landed => return Ok(()),
                            ClaimSettlement::NotLanded => {
                                self.read_forward(session, ring, member).await?;
                                continue;
                            }
                            _ => unreachable!(
                                "publication lands or loses after a successful request"
                            ),
                        }
                    }
                    ClaimSettlement::Landed => {
                        self.apply_claim(session, ring, member).await?;
                        return Ok(());
                    }
                    ClaimSettlement::DeviceIdInUse => {
                        return Err(self
                            .history
                            .stop_copy(coven_sync_base::DeviceIdEvidence::UnattemptedSlot {
                                slot: claim
                                    .attempts
                                    .last()
                                    .expect("attempt")
                                    .slot_number()
                                    .expect("slot"),
                            })
                            .await)
                    }
                    ClaimSettlement::NotLanded => (),
                }
            }
            let through = match &current {
                Some(claim) => match claim.work {
                    ClaimWork::Writes(through) => through,
                    _ => unreachable!("writes selected"),
                },
                None => through,
            };
            let held = ring.clone();
            let history = session.history().clone();
            let identity = member.member();
            let prepared = self
                .database
                .prepare_uploads::<SyncError, _>(through, move |header| {
                    Ok(WriteObjectPrefix {
                        format: coven_format::FormatVersion::CURRENT,
                        store_key: history.sending_key(&held, identity, &Audience::Store)?,
                        part_keys: header
                            .parts
                            .iter()
                            .map(|part| history.sending_key(&held, identity, &part.audience))
                            .collect::<Result<_, _>>()?,
                    })
                })
                .await?;
            if prepared.is_empty() {
                return Ok(());
            }
            let count = prepared.len() as u64;
            let at = next_slot(session.through())?;
            let path = self.history.path(at);
            let prefix = SlotObjectPrefix {
                format: coven_format::FormatVersion::CURRENT,
                key: session.history().sending_key(ring, member.member(), &Audience::Store)?,
                kind: SlotKind::Writes,
            };
            let key = coven_sync_base::write_seal::derive(ring, &Audience::Store, prefix.key)?;
            let (send, input) = StreamInput::channel();
            let producer_database = self.database.clone();
            let held = ring.clone();
            let author = member.clone();
            let store = self.history.store();
            let produce = async move {
                let output = send.clone();
                let result = producer_database
                    .read_uploads::<SyncError, _>(prepared, move |upload| {
                        let length = coven_format::sealed_write::sealed_length(
                            upload.plaintext.header_frame.len(),
                            &upload
                                .plaintext
                                .header
                                .parts
                                .iter()
                                .map(|part| part.plaintext_length)
                                .collect::<Vec<_>>(),
                        )?;
                        let mut emit = |bytes: &[u8]| {
                            output.blocking_send(Ok(bytes.to_vec())).map_err(|_| {
                                SyncError::disk(std::io::Error::from(
                                    std::io::ErrorKind::BrokenPipe,
                                ))
                            })
                        };
                        emit(&coven_format::writes_slot::encode_write_length(length))?;
                        coven_sync_base::write_seal::seal(store, upload, &held, &author, &mut emit)
                    })
                    .await;
                if let Err(error) = result {
                    // The reader stops only after its own failure or a
                    // cancel; the reading failure then goes to the log.
                    if let Err(tokio::sync::mpsc::error::SendError(Err(error))) =
                        send.send(Err(error)).await
                    {
                        tracing::warn!(
                            "reading writes to claim failed after the claim stopped: {error}"
                        );
                    }
                }
            };
            let author = member.clone();
            let device = self.device;
            let seal = move |number| -> Result<_, coven_database::DbError> {
                let header = SlotHeader {
                    device,
                    claim: number,
                    author: author.member(),
                    after: at.get() - 1,
                };
                let head = coven_format::writes_slot::encode_head(&header, &path, count)?;
                let input = Cursor::new(head).chain(input);
                Ok(ClaimAttempt {
                    membership: None,
                    path: path.clone(),
                    bytes: SealedStream::new(input, path, prefix.encode()?, None, key, author),
                })
            };
            let journal = async {
                if let Some(claim) = current {
                    self.database.retry_claim(seal(claim.number)?).await?;
                } else {
                    self.database.begin_claim(ClaimWork::Writes(through), seal).await?;
                }
                Ok::<_, SyncError>(())
            };
            let ((), journaled) = tokio::join!(produce, journal);
            journaled?;
            match self.publish_current(session, ring, member).await? {
                ClaimSettlement::Landed => return Ok(()),
                ClaimSettlement::NotLanded => self.read_forward(session, ring, member).await?,
                _ => unreachable!("successful publication is settled"),
            }
        }
    }
}

#[cfg(test)]
#[path = "sequence_claim_tests.rs"]
mod tests;
