//! Incremental write parts supplied by synchronization.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::SnapshotError;
use coven_format::dismissal::WriteFrame;
use coven_format::write_stream::{visit_part, WriteHeaderFrame};
use std::io::Read;

/// A checked write header and its audience streams. The database commits only
/// after sync confirms authentication. Parts follow the header's order and count.
pub struct DownloadedWriteStream<R> {
    /// Authenticated identity, causality and plaintext stream boundaries.
    pub header: WriteHeaderFrame,
    /// Opened plaintext or an explicit unreadable audience, in header order.
    pub parts: Vec<DownloadedPartStream<R>>,
    /// The key that authenticated this original in its authored view.
    pub signer: coven_crypto::SigningKey,
    /// The signed header evidence and each opened part's keyed leaf hasher.
    pub authorship: WriteAuthorship,
}

/// A write's signed header and part roots, and the hashers that check each
/// opened part against its root (D9, D11). The database checks the roots;
/// sync checks the header signature with the rest of the object.
#[derive(Clone)]
pub struct WriteAuthorship {
    /// The cleartext prefix, sealed header, roots and header signature.
    pub evidence: coven_database_domains::HeaderEvidence,
    /// Each part's keyed leaf hasher, in header order, for the opened parts.
    pub hashers: Vec<Option<coven_crypto::AuthorshipHasher>>,
}

impl WriteAuthorship {
    /// The hasher of part `part`'s root.
    pub fn root(
        &self,
        part: usize,
    ) -> Result<coven_database_domains::history::authorship::PartRoot, coven_database_base::DbError>
    {
        let hasher = self.hashers.get(part).cloned().flatten().ok_or(
            coven_database_base::DbError::Invariant {
                what: "an opened part has its authorship hasher",
            },
        )?;
        let root = *self.evidence.roots.get(part).ok_or_else(|| {
            coven_database_base::snapshot_error::invalid("write evidence lacks a part's root")
        })?;
        Ok(coven_database_domains::history::authorship::PartRoot::new(hasher, root))
    }
}

/// Add `frame` to a part's root.
pub fn hash_frame(
    root: &mut coven_database_domains::history::authorship::PartRoot,
    frame: &WriteFrame,
) -> Result<(), coven_database_base::DbError> {
    match frame.record() {
        Some(record) => root.record(record),
        None => Ok(()),
    }
}

/// Whether sync could decrypt the corresponding part in the header.
pub enum DownloadedPartStream<R> {
    /// A complete plaintext part stream, starting at its first byte.
    Opened(R),
    /// The part is outside this installation's current audience.
    Skipped,
}

/// A downloaded write with its parts' inputs ready to read.
pub struct PreparedWrite<'a> {
    header: WriteHeaderFrame,
    parts: Vec<Option<PreparedPart<'a>>>,
    signer: coven_crypto::SigningKey,
    evidence: coven_database_domains::HeaderEvidence,
}
/// One part of a prepared write.
pub struct PreparedPart<'a> {
    records: coven_database_domains::staging::input_preparation::PreparedRecords<'a>,
    hashes: Vec<[u8; 32]>,
}
impl<R: Read> DownloadedWriteStream<R> {
    /// This write with each part's records from `inputs`.
    pub fn prepare<'a>(
        self,
        inputs: &coven_database_domains::staging::input_preparation::PreparedInputs<'a>,
    ) -> Result<PreparedWrite<'a>, coven_database_base::DbError> {
        if self.header.parts.len() != self.parts.len()
            || self.authorship.evidence.roots.len() != self.parts.len()
        {
            return Err(
                SnapshotError::Inconsistent("write stream count differs from its header").into()
            );
        }
        let mut parts = Vec::new();
        for (index, (header, stream)) in self.header.parts.iter().zip(self.parts).enumerate() {
            match stream {
                DownloadedPartStream::Skipped => parts.push(None),
                DownloadedPartStream::Opened(input) => {
                    let mut records = inputs.records();
                    let mut root = self.authorship.root(index)?;
                    read_part(input, header.clone(), |frame| {
                        hash_frame(&mut root, &frame)?;
                        records.push(coven_format::merge_fields::encode_write_frame(&frame)?)
                    })?;
                    parts.push(Some(PreparedPart { records, hashes: root.finish()? }));
                }
            }
        }
        Ok(PreparedWrite {
            header: self.header,
            parts,
            signer: self.signer,
            evidence: self.authorship.evidence,
        })
    }
}
impl PreparedWrite<'_> {
    /// The write's header frame.
    pub fn header(&self) -> &WriteHeaderFrame {
        &self.header
    }
    /// The key the write was signed with.
    pub fn signer(&self) -> &coven_crypto::SigningKey {
        &self.signer
    }
    /// The audiences of parts this installation could not open.
    pub fn unopened_audiences(&self) -> impl Iterator<Item = &coven_merge::Audience> {
        self.header
            .parts
            .iter()
            .zip(&self.parts)
            .filter(|(_, part)| part.is_none())
            .map(|(header, _)| &header.audience)
    }
}

/// Stage one prepared original into the store's connection, inside its
/// containing slot's transaction. The caller materializes the complete batch
/// only after all parts authenticate. Before the write merges, or is consumed
/// refused, `reach` puts back the kept rows it reaches beside the queue
/// (§6.2); a reload passes none, having put back every kept row first.
/// `replayed` is how a rebuild reads the write, which doesn't wait there for a
/// newer app (§18.3).
pub fn stage_selected(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    write: &PreparedWrite<'_>,
    slot: coven_merge::Slot,
    refused: bool,
    replayed: &crate::slots::interpretation::Replayed,
    selected: impl Fn(&coven_merge::Audience) -> bool,
    reach: Option<&mut crate::slots::queued_writes::Reach>,
) -> Result<(), coven_database_base::DbError> {
    let opened: Vec<_> = write
        .header
        .parts
        .iter()
        .zip(&write.parts)
        .filter(|(part, stream)| selected(&part.audience) && stream.is_some())
        .map(|(part, _)| part.audience.clone())
        .collect();
    // A write the cut-off consumes is never judged, so what it claims to
    // have read decides nothing (§14.1).
    if !refused {
        coven_database_domains::merge::write_commit::check_reads(database, &write.header.header)?;
        if replayed.ahead.is_none() {
            if let Some(wait) =
                coven_database_base::download::prerequisite(database, call, &write.header.header)?
            {
                return Err(coven_database_base::DbError::WriteWaiting(wait));
            }
        }
    }
    if !refused {
        coven_database_domains::merge::merge_store::MergeStore::from_staged(
            database,
            call,
            &schema.schema,
        )
        .apply(&coven_format::write::WriteRecord {
            header: write.header.header.clone(),
            parts: vec![],
        })?;
    }
    coven_database_domains::history::forget_entries::superseded(
        database,
        write.header.header.position,
    )?;
    let ordinal = coven_database_domains::merge::write_commit::retain_original(
        database,
        &write.header.header,
        Some(slot),
    )?;
    coven_database_domains::history::past_changes::landing(database, ordinal)?;
    let original_header = write.header.clone();
    let boundaries = crate::slots::write_boundary::WriteBoundary::judging(database)?;
    let mut dismissed = Vec::new();
    let device = call.local_device().ok_or(coven_database_base::DbError::Invariant {
        what: "a writer connection observes this device",
    })?;
    read_authenticated(
        database,
        schema,
        device,
        write,
        refused,
        &selected,
        |header, audience, frame| {
            if let WriteFrame::Dismissal(dismissal) = &frame {
                dismissed.push(dismissal.row.clone());
            }
            // A refused write changes nothing, but this device's queue may have
            // folded it: its records name the rows to put back.
            let ignored = refused
                || crate::slots::write_boundary::WriteBoundary::ignore(
                    &boundaries,
                    header,
                    audience,
                    Some(slot),
                );
            crate::slots::download_stage::frame(database, header, ignored, frame)
        },
    )?;
    if let Some(reach) = reach {
        crate::slots::queued_writes::put_back(
            database,
            call,
            schema,
            &original_header.header,
            reach,
            dismissed,
        )?;
    }
    if refused {
        if call.local_device() == Some(original_header.header.position.device) {
            coven_database_domains::history::own_states::judged_refused(
                database,
                original_header.header.position.number,
            )?;
        }
    } else {
        crate::slots::download_stage::stage(
            database,
            call,
            schema,
            &original_header.header,
            &opened,
            Some(slot),
            replayed,
            |audience| Ok(selected(audience)),
        )?;
    }
    coven_database_domains::staging::staged_rows::release(database, &original_header.header)
}

/// Hand the prepared records of each opened part that `selected` admits to
/// `consume`. Unless the write is `refused`, keep the parts' leaves that a
/// snapshot can need to open, their leaf hashes and the write's header
/// evidence (format D7.5), and keep its plaintext header. `device` is this one,
/// which keeps the header evidence of its own migration writes. A late write that
/// converts keeps its parts' leaves whole, which its converter's input is made
/// of.
pub fn read_authenticated(
    database: &StoreSql,
    schema: &coven_database_base::write_schema::WriteSchema,
    device: coven_foundation::id_source::DeviceId,
    write: &PreparedWrite<'_>,
    refused: bool,
    selected: impl Fn(&coven_merge::Audience) -> bool,
    mut consume: impl FnMut(
        &coven_format::write::WriteHeader,
        &coven_merge::Audience,
        WriteFrame,
    ) -> Result<(), coven_database_base::DbError>,
) -> Result<(), coven_database_base::DbError> {
    use coven_database_domains::history::authorship;
    let own = &write.header.header;
    let converts =
        coven_database_base::received_migration::converts(&schema.conversions, own.schema_version);
    let mut evidence = schema.has_owners() && authorship::made_own_state(database, device, own)?;
    for (header, part) in write.header.parts.iter().zip(&write.parts) {
        let Some(part) = part.as_ref().filter(|_| selected(&header.audience)) else {
            continue;
        };
        let mut kept = authorship::PartLeaves::default();
        let mut whole = Vec::new();
        part.records.each(|bytes| {
            let frame = WriteFrame::decode(&bytes)?;
            if let Some(record) = frame.record().filter(|_| !refused) {
                authorship::collect_leaves(
                    database,
                    &mut kept,
                    schema,
                    own.schema_version,
                    record,
                )?;
                if converts {
                    for leaf in coven_format::authorship::record_leaves(record) {
                        whole.push(leaf.encode()?);
                    }
                }
            }
            consume(own, &header.audience, frame)
        })?;
        if !authorship::retain_part(database, kept, schema, own, &header.audience)? {
            continue;
        }
        evidence = true;
        if converts {
            authorship::retain_converted(
                database,
                own.position,
                &header.audience,
                &part.hashes,
                whole,
            )?;
        } else {
            authorship::retain_leaves(database, own.position, &header.audience, &part.hashes)?;
        }
    }
    coven_database_base::write_headers::retain(database, &write.header)?;
    if evidence && !refused {
        authorship::retain_header(database, own, &write.evidence)?;
    }
    Ok(())
}

/// Decode and validate one part without collecting its row frames. Every
/// consumer checks the same chunk lengths, record counts, ordering and EOF.
pub fn read_part<R: Read, E: From<SnapshotError> + From<coven_format::Error>>(
    mut input: R,
    header: coven_format::write_stream::PartHeader,
    consume: impl FnMut(WriteFrame) -> Result<(), E>,
) -> Result<(), E> {
    visit_part(
        header,
        |chunk| input.read_exact(chunk).map_err(|error| SnapshotError::Read(error).into()),
        consume,
    )?;
    let mut trailing = [0];
    loop {
        match input.read(&mut trailing) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(coven_format::Error::TrailingBytes.into()),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(SnapshotError::Read(error).into()),
        }
    }
}
