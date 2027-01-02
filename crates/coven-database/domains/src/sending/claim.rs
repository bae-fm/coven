//! Durable identity and exact attempted bytes for one sequence claim (§5.1).

use coven_database_base::internal_schema::WRITE_DEVICE_SQL;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{counter, damaged};
use coven_database_base::{DbError, OperationId};
use coven_format::membership::MembershipChange;
use coven_format::path::ObjectPath;
use coven_foundation::id_source::DeviceId;
use sqlive::rusqlite::params;
use std::io::Read;

/// The original work carried by a claim. Every slot kind shares one counter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaimWork {
    /// The queued originals through this write number, inclusive.
    Writes(u64),
    /// An admin, key-copy or snapshot-announcement step of an operation.
    Operation(OperationId),
}

/// A create-once request, persisted before the provider is called.
pub struct ClaimAttempt<R> {
    /// The exact path bound by the sealed envelope.
    pub path: ObjectPath,
    /// What the slot's entry changes of who belongs to the store, which a
    /// storage service learns with the request (§20.11).
    pub membership: Option<MembershipChange>,
    /// The complete sealed bytes, reused for an uncertain request.
    pub bytes: R,
}

/// Settlement of the most recent attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimSettlement {
    /// No authoritative read has settled the request.
    Unknown,
    /// The slot is still absent above the floor; resend its exact bytes.
    Retry,
    /// Other bytes occupy the slot, or the floor snapshot excludes this claim.
    NotLanded,
    /// Exact bytes or the floor snapshot establish publication.
    Landed,
    /// Authenticated claim evidence belongs to another copy of this device id.
    DeviceIdInUse,
}

/// A claim retains every attempt, including attempts that lost contention.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    /// The installation that reserved this number.
    pub device: DeviceId,
    /// One monotonically increasing number across every slot kind.
    pub number: u64,
    /// The queue batch or journal operation which owns it.
    pub work: ClaimWork,
    /// Attempts in their durable order; only the last can be outstanding.
    pub attempts: Vec<ObjectPath>,
    /// What authoritative storage reads established about the last attempt.
    pub settlement: ClaimSettlement,
}

/// Authenticated observations supplied by the sync reader.
pub enum ClaimRead {
    /// The create succeeded and the subsequent authenticated floor still keeps
    /// the attempted slot. No reread of our own ciphertext is required.
    Created,
    /// A slot at or above the checked floor. Absence permits exact retry.
    Kept(Option<Box<dyn Read + Send>>),
    /// A snapshot whose coverage includes the attempted slot below the floor.
    Compacted {
        /// The floor's first kept slot.
        first: u64,
        /// The authenticated snapshot's coverage.
        covers: u64,
        /// This device's last included claim in that snapshot.
        last_claim: u64,
        /// Digest paired with that number; absent exactly when it is zero.
        digest: Option<[u8; 32]>,
    },
}

fn settlement(text: String) -> sqlive::rusqlite::Result<ClaimSettlement> {
    match text.as_str() {
        "unknown" => Ok(ClaimSettlement::Unknown),
        "retry" => Ok(ClaimSettlement::Retry),
        "not-landed" => Ok(ClaimSettlement::NotLanded),
        "landed" => Ok(ClaimSettlement::Landed),
        "device-id-in-use" => Ok(ClaimSettlement::DeviceIdInUse),
        _ => Err(damaged(4, sqlive::rusqlite::types::Type::Text)),
    }
}

fn metadata(db: &StoreSql) -> Result<Option<Claim>, DbError> {
    Ok(db.query("SELECT device,number,through,operation,settlement FROM _coven_claim_journal WHERE singleton=1", [], |r| {
        let work = match (r.get::<_,Option<Vec<u8>>>(2)?, r.get::<_,Option<i64>>(3)?) {
            (Some(n),None) => ClaimWork::Writes(counter(n)?),
            (None,Some(id)) => ClaimWork::Operation(OperationId(id)),
            _ => return Err(damaged(2, sqlive::rusqlite::types::Type::Blob)),
        };
        Ok(Claim { device:r.get::<_, DeviceId>(0)?, number:counter(r.get(1)?)?, work,
            attempts:Vec::new(), settlement:settlement(r.get(4)?)? })
    }).map(|mut rows| rows.pop())?)
}

/// The open claim, if there is one.
pub fn current(db: &StoreSql) -> Result<Option<Claim>, DbError> {
    metadata(db)?.map(|mut claim| {
        claim.attempts = db.query("SELECT path FROM _coven_claim_attempts WHERE device=?1 AND number=?2 ORDER BY attempt",
            params![claim.device,claim.number.to_be_bytes().as_slice()], |r| {
                let path:String=r.get(0)?;
                ObjectPath::parse(&path).map_err(|e|coven_database_base::write_encoding::decode_failure(0,sqlive::rusqlite::types::Type::Text,e))
            })?;
        Ok(claim)
    }).transpose()
}

/// The newest claim number of `device`.
pub fn reserved(db: &StoreSql, device: DeviceId) -> Result<u64, DbError> {
    let previous: Option<Vec<u8>> = db.query_row(
        "SELECT (SELECT number FROM _coven_claim_counters WHERE device=?1)",
        [device],
        |r| r.get(0),
    )?;
    Ok(previous.map(counter).transpose()?.unwrap_or(0))
}

/// Open claim `number` of `device` over `prepared`.
pub fn begin<R: Read>(
    db: &StoreSql,
    device: DeviceId,
    work: ClaimWork,
    number: u64,
    prepared: crate::sending::claim_preparation::PreparedClaim<R>,
) -> Result<Claim, DbError> {
    if metadata(db)?.is_some() {
        return Err(DbError::ClaimPending);
    }
    // Concurrent callers may have committed another claim while this one sealed.
    if reserved(db, device)?.checked_add(1) != Some(number) {
        return Err(DbError::ClaimPending);
    }
    let (through, operation) = match work {
        ClaimWork::Writes(through) => (Some(through.to_be_bytes().to_vec()), None),
        ClaimWork::Operation(operation) => (None, Some(operation.0)),
    };
    db.execute("INSERT INTO _coven_claim_counters(device,number) VALUES(?1,?2) ON CONFLICT(device) DO UPDATE SET number=excluded.number",
        params![device,number.to_be_bytes().as_slice()])?;
    db.execute("INSERT INTO _coven_claim_journal(device,number,through,operation,settlement,singleton) VALUES(?1,?2,?3,?4,'unknown',1)",
        params![device,number.to_be_bytes().as_slice(),through,operation])?;
    let path = prepared.attempt.path.clone();
    append(db, device, number, prepared)?;
    if let ClaimWork::Writes(through) = work {
        db.execute(
            "INSERT INTO _coven_upload_claims(device,number,claim)
             SELECT device,number,?1 FROM _coven_uploads WHERE device=?2 AND number<=?3
             ON CONFLICT(device,number) DO UPDATE SET claim=excluded.claim",
            params![number.to_be_bytes().as_slice(), device, through.to_be_bytes().as_slice()],
        )?;
    }
    Ok(Claim { device, number, work, attempts: vec![path], settlement: ClaimSettlement::Unknown })
}

/// Add `prepared` to claim `number` of `device` as a new attempt.
pub fn append(
    db: &StoreSql,
    device: DeviceId,
    number: u64,
    prepared: crate::sending::claim_preparation::PreparedClaim<impl Read>,
) -> Result<(), DbError> {
    let crate::sending::claim_preparation::PreparedClaim { mut attempt, digest, size } = prepared;
    let ordinal: i64 = db.query_row("SELECT coalesce(max(attempt),0)+1 FROM _coven_claim_attempts WHERE device=?1 AND number=?2",
        params![device,number.to_be_bytes()], |r|r.get(0))?;
    let membership = attempt
        .membership
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(DbError::StateEncoding)?;
    db.execute(
        "INSERT INTO _coven_claim_attempts(device,number,attempt,path,membership) VALUES(?1,?2,?3,?4,?5)",
        params![device, number.to_be_bytes(), ordinal, attempt.path.as_str(), membership],
    )?;
    for chunk in 0i64.. {
        let bytes = read_chunk(&mut attempt.bytes)?;
        if bytes.is_empty() {
            break;
        }
        db.execute("INSERT INTO _coven_claim_chunks(device,number,attempt,chunk,bytes) VALUES(?1,?2,?3,?4,?5)",
            params![device,number.to_be_bytes(),ordinal,chunk,bytes])?;
    }
    db.execute(
        "UPDATE _coven_claim_attempts SET digest=?4,size=?5 WHERE device=?1 AND number=?2 AND attempt=?3",
        params![
            device,
            number.to_be_bytes(),
            ordinal,
            digest.as_bytes(),
            size.to_be_bytes()
        ],
    )?;
    Ok(())
}

/// The next chunk of a claim's ciphertext stream: up to one chunk's bytes,
/// none at its end.
pub fn read_chunk(bytes: &mut dyn Read) -> Result<Vec<u8>, DbError> {
    let mut chunk = Vec::new();
    bytes
        .take(coven_format::chunks::CHUNK_SIZE as u64)
        .read_to_end(&mut chunk)
        .map_err(DbError::ClaimRead)?;
    Ok(chunk)
}

/// Bounded reads of the current attempt's durable ciphertext.
pub struct ClaimBytes<'a> {
    db: &'a StoreSql,
    device: DeviceId,
    number: u64,
    attempt: i64,
    chunk: i64,
    ended: bool,
}

impl Iterator for ClaimBytes<'_> {
    type Item = Result<Vec<u8>, DbError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        let bytes = self.db.query_row("SELECT (SELECT bytes FROM _coven_claim_chunks WHERE device=?1 AND number=?2 AND attempt=?3 AND chunk=?4)",
            params![self.device,self.number.to_be_bytes(),self.attempt,self.chunk], |r|r.get::<_,Option<Vec<u8>>>(0));
        match bytes {
            Ok(Some(bytes)) => {
                self.chunk += 1;
                Some(Ok(bytes))
            }
            Ok(None) => {
                self.ended = true;
                None
            }
            Err(error) => {
                self.ended = true;
                Some(Err(error.into()))
            }
        }
    }
}

/// Pass the last attempt's bytes to `consume`.
pub fn read_attempt<T, E: From<DbError>>(
    db: &StoreSql,
    consume: impl FnOnce(ClaimBytes<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    let attempt = db
        .query_row(
            "SELECT max(attempt) FROM _coven_claim_attempts WHERE device=?1 AND number=?2",
            params![claim.device, claim.number.to_be_bytes()],
            |r| r.get(0),
        )
        .map_err(DbError::from)?;
    consume(ClaimBytes {
        db,
        device: claim.device,
        number: claim.number,
        attempt,
        chunk: 0,
        ended: false,
    })
}

/// Whether `received` holds the last attempt's bytes.
pub fn equal(db: &StoreSql, mut received: Box<dyn Read + Send>) -> Result<bool, DbError> {
    read_attempt(db, |mut saved| {
        let mut equal = true;
        loop {
            let incoming = read_chunk(&mut received)?;
            let stored = saved.next().transpose()?;
            if incoming.is_empty() && stored.is_none() {
                return Ok(equal);
            }
            equal &= stored.as_deref() == Some(incoming.as_slice());
        }
    })
}

/// Replace the open claim's attempt with `attempt`.
pub fn retry(
    db: &StoreSql,
    attempt: crate::sending::claim_preparation::PreparedClaim<impl Read>,
) -> Result<(), DbError> {
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    if claim.settlement != ClaimSettlement::NotLanded {
        return Err(DbError::ClaimUnsettled);
    }
    append(db, claim.device, claim.number, attempt)?;
    db.execute("UPDATE _coven_claim_journal SET settlement='unknown' WHERE singleton=1", [])?;
    Ok(())
}

/// Settle the open claim from what `read` found in its slot.
pub fn settle(db: &StoreSql, read: ClaimRead) -> Result<ClaimSettlement, DbError> {
    let claim = current(db)?.ok_or(DbError::NoClaim)?;
    if matches!(
        claim.settlement,
        ClaimSettlement::Landed | ClaimSettlement::NotLanded | ClaimSettlement::DeviceIdInUse
    ) {
        return Ok(claim.settlement);
    }
    let attempt = claim.attempts.last().expect("a journal starts with its first attempt");
    let (result, name) = match read {
        ClaimRead::Created => (ClaimSettlement::Landed, "landed"),
        ClaimRead::Kept(Some(bytes)) => {
            if equal(db, bytes)? {
                (ClaimSettlement::Landed, "landed")
            } else {
                (ClaimSettlement::NotLanded, "not-landed")
            }
        }
        ClaimRead::Kept(None) => (ClaimSettlement::Retry, "retry"),
        ClaimRead::Compacted { first, covers, last_claim, digest } => {
            let slot = attempt.slot_number().ok_or(DbError::InvalidClaimCoverage)?;
            if first <= slot.get() || covers < first - 1 {
                return Err(DbError::InvalidClaimCoverage);
            }
            if last_claim < claim.number {
                (ClaimSettlement::NotLanded, "not-landed")
            } else if last_claim > claim.number {
                (ClaimSettlement::DeviceIdInUse, "device-id-in-use")
            } else {
                let attempted_digest: Vec<u8> = db.query_row(
                    "SELECT digest FROM _coven_claim_attempts WHERE device=?1 AND number=?2 ORDER BY attempt DESC LIMIT 1",
                    params![claim.device, claim.number.to_be_bytes()],
                    |r| r.get(0),
                )?;
                if digest.as_ref().map(|value| value.as_slice())
                    == Some(attempted_digest.as_slice())
                {
                    (ClaimSettlement::Landed, "landed")
                } else {
                    (ClaimSettlement::DeviceIdInUse, "device-id-in-use")
                }
            }
        }
    };
    db.execute("UPDATE _coven_claim_journal SET settlement=?1 WHERE singleton=1", [name])?;
    Ok(result)
}

/// The open claim that the applied slots record as landed, whatever its
/// settlement says, with the slot its last attempt claimed: this device's
/// last recorded claim has its number and that attempt's digest. An
/// unsettled claim of a slot applied since, or compacted under a loaded
/// floor, is one (§5.1). The claim's `attempts` are left empty.
pub fn landed_claim(db: &StoreSql) -> Result<Option<(Claim, coven_merge::Slot)>, DbError> {
    let Some(claim) = metadata(db)? else {
        return Ok(None);
    };
    let found = db.query(
        "SELECT a.path FROM _coven_claim_attempts AS a
         JOIN _coven_last_claims AS c ON c.device=a.device AND c.number=a.number
             AND c.digest=a.digest
         WHERE a.device=?1 AND a.number=?2
             AND a.attempt=(SELECT max(attempt) FROM _coven_claim_attempts
                 WHERE device=?1 AND number=?2)",
        params![claim.device, claim.number.to_be_bytes()],
        |r| r.get::<_, String>(0),
    )?;
    let Some(path) = found.into_iter().next() else {
        return Ok(None);
    };
    let path = ObjectPath::parse(&path).map_err(|e| {
        coven_database_base::write_encoding::decode_failure(
            0,
            sqlive::rusqlite::types::Type::Text,
            e,
        )
    })?;
    let slot = path.slot_number().ok_or(DbError::InvalidClaimCoverage)?;
    Ok(Some((claim, slot)))
}

/// The operation whose open claim landed, as [`landed_claim`] says, with its
/// slot.
pub fn landed_operation(
    db: &StoreSql,
) -> Result<Option<(OperationId, coven_merge::Slot)>, DbError> {
    Ok(match landed_claim(db)? {
        Some((Claim { work: ClaimWork::Operation(id), .. }, slot)) => Some((id, slot)),
        _ => None,
    })
}

/// The operation whose open claim may have landed as far as this device
/// knows: it read no slot that took the claim's place.
pub fn unread_operation(db: &StoreSql) -> Result<Option<OperationId>, DbError> {
    Ok(match metadata(db)? {
        Some(Claim {
            work: ClaimWork::Operation(id),
            settlement: ClaimSettlement::Unknown | ClaimSettlement::Retry | ClaimSettlement::Landed,
            ..
        }) => Some(id),
        _ => None,
    })
}

/// Whether the open claim is the operation `id`'s.
pub(crate) fn held_by(db: &StoreSql, id: OperationId) -> Result<bool, DbError> {
    Ok(metadata(db)?.is_some_and(|claim| claim.work == ClaimWork::Operation(id)))
}

/// End the open claim, settled or not, of an operation that ends without
/// it: this device has stopped for good, and no attempt of it can count.
pub fn drop_operation(db: &StoreSql, id: OperationId) -> Result<(), DbError> {
    if held_by(db, id)? {
        db.execute("DELETE FROM _coven_claim_journal WHERE singleton=1", [])?;
    }
    Ok(())
}

/// Finish only a settled attempt. The owning operation controls whether a lost
/// claim is abandoned or retried; a landed batch removes its original queue rows.
pub fn finish(db: &StoreSql) -> Result<(), DbError> {
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    let mut writes_landed = false;
    match claim.settlement {
        ClaimSettlement::Unknown | ClaimSettlement::Retry => return Err(DbError::ClaimUnsettled),
        ClaimSettlement::Landed if matches!(claim.work, ClaimWork::Writes(_)) => {
            // A write still queued has no slot in its entry.
            let unconsumed: bool = db.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM _coven_upload_claims u JOIN _coven_writes w ON {WRITE_DEVICE_SQL}=u.device AND w.number=u.number WHERE u.device=?1 AND u.claim=?2 AND w.slot IS NULL)"),
                params![claim.device, claim.number.to_be_bytes()],
                |r| r.get(0),
            )?;
            if unconsumed {
                return Err(DbError::ClaimUnsettled);
            }
            crate::merge::reset_bytes::landed(db, claim.device, claim.number)?;
            crate::sending::upload::forget_claimed(db, claim.device, claim.number)?;
            writes_landed = true;
        }
        _ => (),
    }
    db.execute("DELETE FROM _coven_claim_journal WHERE singleton=1", [])?;
    if writes_landed {
        db.give_back_free_pages()?;
    }
    Ok(())
}

/// Path evidence distinguishes contention from an unattempted use of this id.
#[cfg(any(test, feature = "test-utils"))]
pub fn attempted(db: &StoreSql, path: &ObjectPath) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_claim_attempts WHERE path=?1)",
        [path.as_str()],
        |r| r.get(0),
    )?)
}

/// Whether claim `number` attempted `path` with `digest`.
pub fn attempted_digest(
    db: &StoreSql,
    number: u64,
    path: &ObjectPath,
    digest: &[u8; 32],
) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_claim_attempts WHERE number=?1 AND path=?2 AND digest=?3)",
        params![number.to_be_bytes(), path.as_str(), digest], |r| r.get(0))?)
}

/// Durable transfer state for the current attempt's exact sealed bytes.
pub struct ClaimUpload {
    /// The complete ciphertext length.
    pub size: u64,
    /// Opaque provider session retained after each confirmed part.
    pub session: Option<Vec<u8>>,
    /// The attempt's change of who belongs to the store.
    pub membership: Option<MembershipChange>,
}

/// The upload session of the open claim.
pub fn upload(db: &StoreSql) -> Result<ClaimUpload, DbError> {
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    let (size, session, membership): (_, _, Option<String>) = db.query_row(
        "SELECT size,session,membership FROM _coven_claim_attempts
         WHERE device=?1 AND number=?2 ORDER BY attempt DESC LIMIT 1",
        params![claim.device, claim.number.to_be_bytes()],
        |row| Ok((counter(row.get(0)?)?, row.get(1)?, row.get(2)?)),
    )?;
    let membership = membership
        .map(|text| serde_json::from_str(&text))
        .transpose()
        .map_err(|_damaged| DbError::DamagedDatabase)?;
    Ok(ClaimUpload { size, session, membership })
}

/// Save `session` as the open claim's upload session.
pub fn save_upload(db: &StoreSql, session: Vec<u8>) -> Result<(), DbError> {
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    db.execute("UPDATE _coven_claim_attempts SET session=?3 WHERE device=?1 AND number=?2 AND attempt=(SELECT max(attempt) FROM _coven_claim_attempts WHERE device=?1 AND number=?2)",
        params![claim.device, claim.number.to_be_bytes(), session])?;
    Ok(())
}

/// The `length` bytes at `offset` of the last attempt.
pub fn range(db: &StoreSql, offset: u64, length: usize) -> Result<Vec<u8>, DbError> {
    if length == 0 {
        return Ok(Vec::new());
    }
    let claim = metadata(db)?.ok_or(DbError::NoClaim)?;
    let chunk_size = coven_format::chunks::CHUNK_SIZE as u64;
    let end = offset.checked_add(length as u64).ok_or(DbError::DamagedDatabase)?;
    let pieces = db.query("SELECT chunk,bytes FROM _coven_claim_chunks WHERE device=?1 AND number=?2 AND attempt=(SELECT max(attempt) FROM _coven_claim_attempts WHERE device=?1 AND number=?2) AND chunk>=?3 AND chunk<=?4 ORDER BY chunk",
        params![claim.device, claim.number.to_be_bytes(), (offset / chunk_size) as i64, ((end-1) / chunk_size) as i64],
        |row| Ok((row.get::<_,i64>(0)? as u64, row.get::<_,Vec<u8>>(1)?)))?;
    let mut bytes = Vec::with_capacity(length);
    for (index, piece) in pieces {
        let start = offset.saturating_sub(index * chunk_size) as usize;
        let last = (end - index * chunk_size).min(piece.len() as u64) as usize;
        bytes.extend_from_slice(piece.get(start..last).ok_or(DbError::DamagedDatabase)?);
    }
    if bytes.len() != length {
        return Err(DbError::DamagedDatabase);
    }
    Ok(bytes)
}

/// Fill the claims' tables, thousands of rows each but one journal entry,
/// from the rows of the plan audit's `fixture` table, inside its transaction
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_upload_claims SELECT device,n,counter(1) FROM fixture;
         INSERT INTO _coven_claim_counters SELECT n,n FROM fixture;
         INSERT INTO _coven_claim_journal SELECT device,n,NULL,i,'landed',1 FROM fixture WHERE i=1;
         INSERT INTO _coven_claim_attempts SELECT counter(1),counter(1),i,'store/seq/' || i,key,counter(32),NULL,NULL FROM fixture;
         INSERT INTO _coven_claim_chunks SELECT counter(1),counter(1),i,0,key FROM fixture;",
    )
    .unwrap();
}

/// Damage the claim journal as `damage` says, past the table's checks.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage_journal(db: &StoreSql, damage: JournalDamage) {
    let write = match damage {
        JournalDamage::Settlement => "UPDATE _coven_claim_journal SET settlement='lost'",
        JournalDamage::Through => "UPDATE _coven_claim_journal SET through=NULL",
    };
    db.batch(&format!(
        "PRAGMA ignore_check_constraints=ON; {write}; PRAGMA ignore_check_constraints=OFF;"
    ))
    .unwrap()
}

/// A value of the claim journal that no claim has.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Copy, Debug)]
pub enum JournalDamage {
    /// A settlement of no known kind.
    Settlement,
    /// No slot read through.
    Through,
}

#[cfg(test)]
#[path = "claim_tests.rs"]
mod tests;
