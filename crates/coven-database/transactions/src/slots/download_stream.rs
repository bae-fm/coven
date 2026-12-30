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
/// `ahead` is the breaking version a rebuild's write above its database's
/// version needs: the write doesn't wait, and each of its changes is kept as a
/// frozen lost value (§18.3).
pub fn stage_selected(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    write: PreparedWrite<'_>,
    slot: coven_merge::Slot,
    refused: bool,
    ahead: Option<u32>,
    selected: impl Fn(&coven_merge::Audience) -> bool,
    reach: Option<&mut crate::slots::queued_writes::Reach>,
) -> Result<(), coven_database_base::DbError> {
    // A deleted circle's parts open nowhere, those this device queued before
    // the deletion among them.
    let unopened: Vec<_> =
        write.unopened_audiences().filter(|audience| selected(audience)).cloned().collect();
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
        if ahead.is_none() {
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
    coven_database_domains::merge::write_commit::retain_original(
        database,
        &write.header.header,
        Some(slot),
    )?;
    let original_header = write.header.clone();
    let form = coven_database_domains::history::write_sources::KeptForm::new(
        schema,
        original_header.header.schema_version,
    );
    let boundaries = crate::slots::write_boundary::WriteBoundary::judging(database)?;
    let mut dismissed = Vec::new();
    read_authenticated(database, schema, write, |header, audience, frame| {
        if !selected(audience) {
            return Ok(());
        }
        if let WriteFrame::Dismissal(dismissal) = &frame {
            dismissed.push(dismissal.row.clone());
        }
        if refused {
            if let Some(record) = frame.record() {
                coven_database_domains::history::write_sources::retain(
                    database, call, &form, header, record,
                )?;
                coven_database_domains::history::write_sources::admit(
                    database,
                    call,
                    header,
                    record.row(),
                    &coven_format::snapshot_rows::ChangeVerdict::Refused,
                )?;
            }
            return Ok(());
        }
        let ignored = crate::slots::write_boundary::WriteBoundary::ignore(
            &boundaries,
            header,
            audience,
            Some(slot),
        );
        crate::slots::download_stage::frame(database, call, &form, header, ignored, frame)
    })?;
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
    coven_database_domains::history::forget_records::none_current(
        database,
        original_header.header.position,
        &unopened,
        slot,
    )?;
    if refused {
        coven_database_domains::history::forget_records::none_current(
            database,
            original_header.header.position,
            &opened,
            slot,
        )?;
    } else {
        crate::slots::download_stage::stage(
            database,
            call,
            schema,
            &original_header.header,
            &opened,
            Some(slot),
            ahead,
            |audience| Ok(selected(audience)),
        )?;
    }
    coven_database_domains::staging::staged_rows::release(database, &original_header.header)
}

/// Retain a prepared write's authenticated source evidence in the store's
/// connection without changing rows or admission.
#[cfg(any(test, feature = "test-utils"))]
pub fn retain_sources(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::write_schema::WriteSchema,
    write: PreparedWrite<'_>,
) -> Result<(), coven_database_base::DbError> {
    coven_database_domains::staging::staged_rows::begin(db)?;
    let header = write.header.header.clone();
    let form = coven_database_domains::history::write_sources::KeptForm::new(
        schema,
        header.schema_version,
    );
    read_authenticated(db, schema, write, |header, _, frame| {
        if let Some(record) = frame.record() {
            coven_database_domains::history::write_sources::retain(
                db, call, &form, header, record,
            )?;
        }
        Ok(())
    })?;
    coven_database_domains::staging::staged_rows::release(db, &header)
}

/// Hand each opened part's prepared records to `consume`, then keep the
/// write's plaintext header, each part's leaf hashes and the header evidence
/// in the store's connection (format D7.5). A late write that converts keeps
/// its parts' leaves whole, which its converter's input is made of.
pub fn read_authenticated(
    database: &StoreSql,
    schema: &coven_database_base::write_schema::WriteSchema,
    write: PreparedWrite<'_>,
    mut consume: impl FnMut(
        &coven_format::write::WriteHeader,
        &coven_merge::Audience,
        WriteFrame,
    ) -> Result<(), coven_database_base::DbError>,
) -> Result<(), coven_database_base::DbError> {
    let position = write.header.header.position;
    let converts = coven_database_base::received_migration::converts(
        &schema.conversions,
        write.header.header.schema_version,
    );
    for (header, part) in write.header.parts.iter().zip(write.parts) {
        let Some(part) = part else {
            continue;
        };
        let mut leaves = Vec::new();
        part.records.each(|bytes| {
            let frame = WriteFrame::decode(&bytes)?;
            if converts {
                if let Some(record) = frame.record() {
                    for leaf in coven_format::authorship::record_leaves(record) {
                        leaves.push(leaf.encode()?);
                    }
                }
            }
            consume(&write.header.header, &header.audience, frame)
        })?;
        if converts {
            coven_database_domains::history::authorship::retain_converted(
                database,
                position,
                &header.audience,
                &part.hashes,
                leaves,
            )?;
        } else {
            coven_database_domains::history::authorship::retain_leaves(
                database,
                position,
                &header.audience,
                &part.hashes,
            )?;
        }
    }
    coven_database_base::write_headers::retain(database, &write.header)?;
    coven_database_domains::history::authorship::retain_header(database, position, &write.evidence)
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
