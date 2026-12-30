//! Who made the creations and cells a snapshot carries (§9.6, §16.1, D7,
//! D9, D11).
//!
//! For every owned row created, and every cell of a present owned row, the
//! snapshot shows who made it, its own signer's included, so that the signer
//! cannot invent it and any device that loads the snapshot can write the
//! next. It carries either the write's signed header with that leaf opened,
//! or an opening of what a raise's signer attested: of a row that got its
//! owners after it was written, or of what a migration write of the signer's
//! own did. A cell that a late write's converter made shows a value nobody
//! signed, so the snapshot opens the leaves of the change it converted, and a
//! loader converts them again. A migration write's changes have no leaves, so
//! nothing but an attestation proves them; the snapshot carries the write's
//! header beside it, which shows that it is a migration write.

use crate::history::authorship::{
    first, forget_openings, forget_part, hash_bytes, hash_list, header, kept_leaves, retain_header,
    retain_kinds, retain_opening, HeaderEvidence,
};
use crate::history::authorship_claims::{
    opening, proves, support, unproven, Claim, Claims, Made, Openings, Signed,
};
use coven_crypto::AuthorshipHasher;
use coven_database_base::received_migration;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, encoded};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::admin::SnapshotFileId;
use coven_format::authorship::{
    Attestation, AttestedLeaf, Evidence, Leaf, Multiproof, WriteEvidence,
};
use coven_format::merge_fields;
use coven_format::write::WriteDisposition;
use coven_format::write_stream::WriteHeaderFrame;
use coven_foundation::id_source::{DeviceId, KeyId};
use coven_merge::{Audience, RowId, WriteId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// What a loader needs from sync to authenticate a snapshot's evidence.
pub trait Authorship: Send + Sync {
    /// Open the evidence's sealed header with the store key its prefix names,
    /// and verify its header signature with the signing key of its device's
    /// member, current in the header's recorded prefix (D9).
    fn header(&self, evidence: &WriteEvidence) -> Result<WriteHeaderFrame, DbError>;

    /// The keyed leaf hasher of an audience's part sealed with this key (D11).
    fn hasher(&self, audience: &Audience, key: KeyId) -> Result<AuthorshipHasher, DbError>;

    /// What the announcement of the raise snapshot `snapshot` says its signer
    /// attested, if history holds such an announcement.
    fn raise(&self, snapshot: &SnapshotFileId) -> Result<Option<AttestingRaise>, DbError>;
}

/// What history holds of one raise snapshot's attestation (D7.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttestingRaise {
    /// The attestation's root, from the signed announcement.
    pub root: [u8; 32],
    /// The schema version the raise selects.
    pub version: u32,
    /// The version the audience had reached by the snapshot's coverage.
    pub after: u32,
    /// An applied raise entry names the snapshot.
    pub applied: bool,
}

/// Every owned row this device holds came from a whole received part or a
/// snapshot's opening of it, so its evidence is retained.
fn missing(write: WriteId) -> DbError {
    tracing::error!(?write, "a write that set an owned row lacks retained authorship evidence");
    DbError::Invariant { what: "a write that set an owned row keeps its evidence" }
}

/// What this device keeps of one applied raise's attestation, and which of
/// its openings the snapshot being written needs.
struct Held {
    snapshot: SnapshotFileId,
    version: u32,
    after: u32,
    key: KeyId,
    proof: Multiproof,
    hashes: Vec<[u8; 32]>,
    keep: Vec<bool>,
}

/// The openings this device keeps of `audience`'s attestations.
fn held(db: &StoreSql, audience: &Audience) -> Result<Vec<(Held, Vec<AttestedLeaf>)>, DbError> {
    let rows = db.query(
        "SELECT device,number,version,after,key,proof,hashes FROM _coven_attestations
         WHERE audience=?1 ORDER BY device,number,file,first",
        [audience],
        |r| {
            Ok((
                r.get(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, u32>(2)?,
                r.get::<_, u32>(3)?,
                r.get::<_, KeyId>(4)?,
                r.get::<_, Vec<u8>>(5)?,
                r.get::<_, Vec<u8>>(6)?,
            ))
        },
    )?;
    let mut all = Vec::with_capacity(rows.len());
    for (device, number, version, after, key, proof, hashes) in rows {
        let proof = decoded(merge_fields::decode_multiproof(&proof))?;
        let leaves = proof.attested()?;
        let snapshot =
            SnapshotFileId { device, number: counter(number)?, audience: audience.clone() };
        let hashes = hash_list(&hashes)?;
        let keep = vec![false; leaves.len()];
        all.push((Held { snapshot, version, after, key, proof, hashes, keep }, leaves));
    }
    Ok(all)
}

/// What of a raise says which claims its attestation proves (D7.5).
#[derive(Clone, Copy)]
struct Reach {
    /// The device that signed the raise.
    signer: DeviceId,
    /// The version the audience had reached before the raise.
    after: u32,
    /// The version the raise selects.
    version: u32,
}

impl Reach {
    /// The raise gave owners to a table that has them since `since`, so it
    /// proves each claim of the table.
    fn gave(self, since: u32) -> bool {
        self.after < since && since <= self.version
    }

    /// The table has had its owners, since `since`, from before the raise,
    /// and `write` is by the raise's signer: the raise proves a claim of it
    /// if it is a migration write.
    fn of_signer(self, since: u32, write: WriteId) -> bool {
        since <= self.after && write.device == self.signer
    }
}

impl Held {
    fn reach(&self) -> Reach {
        Reach { signer: self.snapshot.device, after: self.after, version: self.version }
    }
}

/// Whether the kept header of `write` says it is a migration write, read once
/// for each write into `read`. A write with no kept header is none: a claim of
/// it then finds no evidence.
fn is_migration(
    db: &StoreSql,
    read: &mut BTreeMap<WriteId, bool>,
    write: WriteId,
) -> Result<bool, DbError> {
    if let Some(migration) = read.get(&write) {
        return Ok(*migration);
    }
    let migration = header(db, write)?.is_some_and(|(_, _, migration)| migration);
    read.insert(write, migration);
    Ok(migration)
}

/// The signer's side of a raise: what its snapshot's attestation is keyed
/// with.
pub struct Attester {
    /// The version the audience had reached before the raise.
    pub after: u32,
    /// The audience key `hasher` was derived from.
    pub key: KeyId,
    /// The keyed leaf hasher of that key.
    pub hasher: AuthorshipHasher,
}

/// The evidence a snapshot carries, and what its announcement says of it.
pub struct SnapshotEvidence {
    /// Each write's evidence, then each attestation's openings.
    pub records: Vec<Evidence>,
    /// The root of what its signer attests in it, when it attests any claim.
    pub attests: Option<[u8; 32]>,
}

/// The evidence the snapshot `id` carries: for every owned row's creation and
/// every cell of a present owned row, an opening of what a raise's signer
/// attested, or else of the leaves its write signed. `attester` is given for a
/// raise's snapshot, whose signer attests the claims of the tables the raise
/// gives owners, and those of its own migration writes that no earlier raise
/// proves.
pub fn evidence(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    id: &SnapshotFileId,
    attester: Option<&Attester>,
) -> Result<SnapshotEvidence, DbError> {
    let audience = &id.audience;
    let mut claims = Vec::<(WriteId, u32, Claim)>::new();
    crate::history::snapshot_view::creations::<DbError>(db, audience, |creation| {
        if let Some(since) = schema.owned_since(&creation.row.table) {
            let claim = Claim::creation(creation.row, creation.write, &creation.creator);
            claims.push((creation.write, since, claim));
        }
        Ok(())
    })?;
    crate::history::snapshot_view::rows(db, call, schema, audience, |merged| {
        let state = merged.state;
        let row = state.row();
        if let Some(since) = schema.owned_since(&row.table).filter(|_| state.present()) {
            for (column, cell) in state.cells() {
                let made = Made::Cell {
                    column: column.clone(),
                    value: cell.value.clone(),
                    incarnation: state.generation(),
                };
                claims.push((cell.write, since, Claim { row: row.clone(), made }));
            }
        }
        Ok::<_, DbError>(())
    })?;
    let current = coven_database_base::transaction_constants::schema_version(db, call)?;
    let (mut kept, leaves): (Vec<_>, Vec<_>) = held(db, audience)?.into_iter().unzip();
    // The openings this device keeps, by the write and row each names.
    let mut openings = BTreeMap::<(WriteId, &[u8]), Vec<(usize, usize)>>::new();
    for (at, leaves) in leaves.iter().enumerate() {
        for (position, attested) in leaves.iter().enumerate() {
            openings
                .entry((attested.write, attested.leaf.row().key.as_slice()))
                .or_default()
                .push((at, position));
        }
    }
    let mut writes = BTreeMap::<WriteId, Claims>::new();
    let mut fresh = Vec::new();
    let mut migrations = BTreeMap::new();
    // The migration writes that an attested leaf counts for only as migration
    // writes: a loader learns that from their headers.
    let mut headers = BTreeSet::new();
    'claims: for (write, since, claim) in claims {
        if attester.is_some_and(|attester| since > attester.after) {
            fresh.push(AttestedLeaf { write, leaf: claim.leaf() });
            continue;
        }
        if let Some(candidates) = openings.get(&(write, claim.row.key.as_slice())) {
            for &(at, position) in candidates {
                let raise = &mut kept[at];
                let reach = raise.reach();
                let gave = reach.gave(since);
                if !(gave
                    || reach.of_signer(since, write) && is_migration(db, &mut migrations, write)?)
                {
                    continue;
                }
                let leaf = &leaves[at][position].leaf;
                if proves(db, &schema.schema, reach.version, current, leaf, &claim)? {
                    raise.keep[position] = true;
                    if !gave {
                        headers.insert(write);
                    }
                    continue 'claims;
                }
            }
        }
        if is_migration(db, &mut migrations, write)? {
            // Only a raise by the write's own device can attest the claim, and
            // no earlier one did.
            if attester.is_none() || write.device != id.device {
                return Err(unproven(write, &claim.row));
            }
            headers.insert(write);
            fresh.push(AttestedLeaf { write, leaf: claim.leaf() });
            continue;
        }
        writes.entry(write).or_default().add(claim);
    }
    // A migration write signs no leaves: its evidence is its header alone.
    let mut evidenced: BTreeMap<WriteId, Option<Claims>> =
        writes.into_iter().map(|(write, claims)| (write, Some(claims))).collect();
    evidenced.extend(headers.into_iter().map(|write| (write, None)));
    let mut records = Vec::new();
    for (write, claims) in evidenced {
        let (original, version, _) = header(db, write)?.ok_or_else(|| missing(write))?;
        let proofs = match claims {
            Some(claims) => {
                open(db, &Signed { schema, audience, version, current }, write, &claims)?
            }
            None => vec![Multiproof { leaves: 0, revealed: Vec::new(), hidden: Vec::new() }],
        };
        records.extend(proofs.into_iter().map(|proof| {
            Evidence::Write(WriteEvidence {
                write,
                prefix: original.prefix.clone(),
                header: original.header.clone(),
                roots: original.roots.clone(),
                signature: original.signature,
                proof,
            })
        }));
    }
    let mut attestations: Vec<_> = kept
        .into_iter()
        .filter(|raise| raise.keep.contains(&true))
        .map(|raise| Attestation {
            proof: raise.proof.retain_opened(&raise.hashes, &raise.keep),
            snapshot: raise.snapshot,
            key: raise.key,
        })
        .collect();
    let mut attests = None;
    if let Some(attester) = attester.filter(|_| !fresh.is_empty()) {
        let encoded = fresh.iter().map(AttestedLeaf::encode).collect::<Result<Vec<_>, _>>()?;
        let hashes: Vec<_> = encoded.iter().map(|leaf| attester.hasher.leaf(leaf)).collect();
        attests = Some(coven_format::authorship::root_of_hashes(&hashes));
        let proofs = Multiproof::split(&hashes, encoded.into_iter().map(Some).collect());
        attestations.extend(proofs.into_iter().map(|proof| Attestation {
            snapshot: id.clone(),
            key: attester.key,
            proof,
        }));
    }
    attestations.sort_by_key(|a| (a.snapshot.device, a.snapshot.number, a.proof.first()));
    records.extend(attestations.into_iter().map(Evidence::Attestation));
    Ok(SnapshotEvidence { records, attests })
}

/// Open the needed leaves of one part. A part kept as leaf hashes opens the
/// leaf of each claim from what it keeps of the leaf and the claimed value. A part kept as openings, one a
/// loaded snapshot proved or whose late write converts, prunes those.
fn open(
    db: &StoreSql,
    signed: &Signed<'_>,
    write: WriteId,
    claims: &Claims,
) -> Result<Vec<Multiproof>, DbError> {
    let &Signed { schema, audience, version, .. } = signed;
    let id = encoded(merge_fields::encode_write_id(&write))?;
    let hashes: Option<Vec<u8>> = db.query_row(
        "SELECT (SELECT hashes FROM _coven_part_leaves WHERE write_id=?1 AND audience=?2)",
        params![id, audience],
        |r| r.get(0),
    )?;
    let kept = db.query(
        "SELECT proof,hashes FROM _coven_part_proofs WHERE write_id=?1 AND audience=?2 ORDER BY file,first",
        params![id, audience],
        |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Vec<u8>>(1)?)),
    )?;
    // The rows of a converting write show its converter's values, and the
    // converter needs those it wrote, so its openings serve it.
    let converts = received_migration::converts(&schema.conversions, version);
    if let Some(hashes) = hashes.filter(|_| !converts || kept.is_empty()) {
        let hashes = hash_list(&hashes)?;
        let mut opened = Openings { total: hashes.len() as u64, ..Openings::default() };
        let mut bytes = vec![None; hashes.len()];
        for (row, at, leaf) in kept_leaves(db, &id, audience)? {
            let slot = usize::try_from(at).ok().and_then(|at| bytes.get_mut(at));
            let slot = slot.ok_or(DbError::DamagedDatabase)?;
            if let Some(leaf) = opening(db, signed, &row, &leaf, claims)? {
                *slot = Some(leaf.encode()?);
                opened.add(at, leaf);
            }
        }
        for claim in claims.0.values().flatten() {
            if support(db, signed, &opened, claim)?.is_none() {
                return Err(unproven(write, &claim.row));
            }
        }
        return Ok(Multiproof::split(&hashes, bytes));
    }
    if kept.is_empty() {
        return Err(missing(write));
    }
    let mut proofs = Vec::with_capacity(kept.len());
    let mut opened = Openings::default();
    for (proof, hashes) in kept {
        let proof = decoded(merge_fields::decode_multiproof(&proof))?;
        opened.add_proof(&proof, proof.opened()?);
        proofs.push((proof, hash_list(&hashes)?));
    }
    let mut needed = BTreeSet::new();
    for claim in claims.0.values().flatten() {
        let positions = support(db, signed, &opened, claim)?;
        needed.extend(positions.ok_or_else(|| unproven(write, &claim.row))?);
    }
    // Two files of a loaded snapshot can have opened one leaf: the first proof
    // that opens it keeps it.
    let mut kept: Vec<_> = proofs
        .into_iter()
        .map(|(proof, hashes)| {
            let keep: Vec<_> = proof.revealed.iter().map(|(at, _)| needed.remove(at)).collect();
            proof.retain_opened(&hashes, &keep)
        })
        .filter(|proof| !proof.revealed.is_empty())
        .collect();
    kept.sort_by_key(Multiproof::first);
    Ok(kept)
}

/// One evidence record of a loaded snapshot, checked against its signed root.
pub enum Authenticated {
    /// A write's header and openings.
    Write {
        /// The record.
        evidence: WriteEvidence,
        /// What its header and openings showed.
        verified: AuthenticatedWrite,
    },
    /// Openings of what a raise's signer attested.
    Raise {
        /// The record.
        attestation: Attestation,
        /// Its opened leaves.
        leaves: Vec<AttestedLeaf>,
        /// Their hashes, in the same order.
        hashes: Vec<[u8; 32]>,
        /// The version the raise selects.
        version: u32,
        /// The version the audience had reached before it.
        after: u32,
        /// An applied raise entry names its snapshot.
        applied: bool,
    },
}

/// What a write's evidence showed once authenticated.
pub struct AuthenticatedWrite {
    pub(crate) opened: WriteHeaderFrame,
    pub(crate) leaves: Vec<Leaf>,
    pub(crate) hashes: Vec<[u8; 32]>,
    pub(crate) part: bool,
}

/// Check one record of the snapshot `loading` against the store's history:
/// a write's header signature and its opening against that part's signed
/// root, or an attestation's opening against the root its raise announced.
/// An attestation counts once its raise applied, or in the raise's own
/// snapshot.
pub fn authenticate(
    authorship: &dyn Authorship,
    loading: &SnapshotFileId,
    evidence: Evidence,
) -> Result<Authenticated, DbError> {
    let invalid = coven_database_base::snapshot_error::invalid;
    let audience = &loading.audience;
    let evidence = match evidence {
        Evidence::Write(evidence) => evidence,
        Evidence::Attestation(attestation) => {
            let raise = authorship
                .raise(&attestation.snapshot)?
                .filter(|raise| raise.applied || attestation.snapshot == *loading)
                .ok_or_else(|| invalid("attestation names no applied raise"))?;
            let hasher = authorship.hasher(audience, attestation.key)?;
            let (root, hashes) = attestation.proof.root_with_leaf_hashes(&hasher)?;
            if root != raise.root {
                return Err(invalid("attestation differs from the root its raise announced"));
            }
            let leaves = attestation.proof.attested()?;
            return Ok(Authenticated::Raise {
                attestation,
                leaves,
                hashes,
                version: raise.version,
                after: raise.after,
                applied: raise.applied,
            });
        }
    };
    let opened = authorship.header(&evidence)?;
    if opened.header.position != evidence.write {
        return Err(invalid("write evidence names another write"));
    }
    let prefix = coven_format::sealed_write::WriteObjectPrefix::decode(&evidence.prefix)?;
    let part = opened.parts.iter().position(|part| part.audience == *audience);
    let (leaves, hashes) = match part {
        Some(index) => {
            let hasher = authorship.hasher(audience, prefix.part_keys[index])?;
            let (root, hashes) = evidence.proof.root_with_leaf_hashes(&hasher)?;
            if root != evidence.roots[index] {
                return Err(invalid("write evidence opening differs from its signed root"));
            }
            (evidence.proof.opened()?, hashes)
        }
        None if evidence.proof.leaves == 0 => (Vec::new(), Vec::new()),
        None => return Err(invalid("write evidence opens a part the write does not have")),
    };
    let verified = AuthenticatedWrite { opened, leaves, hashes, part: part.is_some() };
    Ok(Authenticated::Write { evidence, verified })
}

/// Forget what this device kept of `audience`'s attestations, before a loaded
/// snapshot supplies those its rows need.
pub fn clear_attestations(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_attestations WHERE audience=?1", [audience])?;
    db.execute("DELETE FROM _coven_attested_migrations WHERE audience=?1", [audience])?;
    Ok(())
}

/// Keep an attestation's openings for the snapshots this device writes later.
/// `file` is the place, among the files of the loaded snapshot, of the one that
/// has it.
fn retain_attestation(
    db: &StoreSql,
    file: u32,
    attestation: &Attestation,
    hashes: &[[u8; 32]],
    version: u32,
    after: u32,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_attestations(audience,device,number,file,first,version,after,key,proof,hashes)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(audience,device,number,file,first) DO UPDATE SET
         version=excluded.version,after=excluded.after,key=excluded.key,proof=excluded.proof,hashes=excluded.hashes",
        params![
            &attestation.snapshot.audience,
            attestation.snapshot.device,
            attestation.snapshot.number.to_be_bytes().as_slice(),
            file,
            first(&attestation.proof)?,
            version,
            after,
            attestation.key,
            encoded(merge_fields::encode_multiproof(&attestation.proof))?,
            hash_bytes(hashes)
        ],
    )?;
    Ok(())
}

/// Keep which of the migration writes whose headers this device keeps the
/// opened `leaves` of an attestation of `audience` name, so that their headers
/// stay (§16.7).
fn retain_named_migrations(
    db: &StoreSql,
    audience: &Audience,
    leaves: &[AttestedLeaf],
) -> Result<(), DbError> {
    for write in leaves.iter().map(|leaf| leaf.write).collect::<BTreeSet<_>>() {
        db.execute(
            "INSERT INTO _coven_attested_migrations(write_id,audience)
             SELECT write_id,?2 FROM _coven_write_evidence WHERE write_id=?1 AND migration=1
             ON CONFLICT DO NOTHING",
            params![encoded(merge_fields::encode_write_id(&write))?, audience],
        )?;
    }
    Ok(())
}

/// Retain already authenticated evidence of a snapshot of `audience`, for
/// snapshots this device writes later. `file` is the place of its file among the
/// snapshot's. `replaced` holds the writes whose kept
/// openings this load has already replaced. An attestation is kept once its
/// raise applied: a rebuild's own is for loading it alone, since the raise
/// that follows attests again.
pub fn load(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    file: u32,
    evidence: &Authenticated,
    replaced: &mut BTreeSet<WriteId>,
) -> Result<(), DbError> {
    let (evidence, verified) = match evidence {
        Authenticated::Write { evidence, verified } => (evidence, verified),
        Authenticated::Raise { attestation, leaves, hashes, version, after, applied } => {
            if *applied {
                retain_attestation(db, file, attestation, hashes, *version, *after)?;
                // A file's write evidence comes before its attestations.
                retain_named_migrations(db, audience, leaves)?;
            }
            return Ok(());
        }
    };
    coven_database_base::write_headers::retain(db, &verified.opened)?;
    retain_header(
        db,
        &verified.opened.header,
        &HeaderEvidence {
            prefix: evidence.prefix.clone(),
            header: evidence.header.clone(),
            roots: evidence.roots.clone(),
            signature: evidence.signature,
        },
    )?;
    if verified.part {
        if replaced.insert(evidence.write) {
            forget_openings(db, evidence.write, audience)?;
        }
        retain_opening(db, evidence.write, audience, file, &evidence.proof, &verified.hashes)?;
        retain_loaded(db, call, schema, audience, evidence, verified)?;
    }
    Ok(())
}

/// Forget the openings that a load of several files kept of each of `writes`
/// that no loaded row needs, and those writes' header evidence (§16.7): an
/// older file proves the records that it has of a row, and the load took the
/// row from a later one. Runs once the evidence of the snapshot's files is kept,
/// since a later file can need another leaf of the same write.
pub fn forget_unneeded(
    db: &StoreSql,
    audience: &Audience,
    writes: &BTreeSet<WriteId>,
) -> Result<(), DbError> {
    for write in writes {
        forget_part(db, &encoded(merge_fields::encode_write_id(write))?, audience)?;
    }
    Ok(())
}

/// Keep what the opened leaves of a loaded snapshot's `evidence` are, of the
/// changes that the loaded rows show or list as creations.
fn retain_loaded(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    evidence: &WriteEvidence,
    verified: &AuthenticatedWrite,
) -> Result<(), DbError> {
    let header = &verified.opened.header;
    let stored = coven_database_base::write_metadata::stored_write(db, evidence.write)?;
    let mut decided = BTreeMap::<&RowId, (bool, bool)>::new();
    let mut kept = Vec::new();
    for ((at, _), leaf) in evidence.proof.revealed.iter().zip(&verified.leaves) {
        let row = leaf.row();
        let (holds, listed) = match decided.get(row) {
            Some(decided) => *decided,
            None => {
                let holds = match &stored {
                    Some(stored) => {
                        crate::history::past_changes::standing::holds(db, call, stored, row)?
                    }
                    None => false,
                };
                let listed = crate::store::ownership::lists(db, call, header, row)?;
                decided.insert(row, (holds, listed));
                (holds, listed)
            }
        };
        if if matches!(leaf, Leaf::Creation { .. }) { listed } else { holds } {
            kept.push((*at, leaf.clone()));
        }
    }
    let authored = schema.retained_before(header.schema_version).unwrap_or(&schema.schema);
    let write = encoded(merge_fields::encode_write_id(&evidence.write))?;
    retain_kinds(db, &write, audience, authored, kept)
}

/// The authenticated evidence of one file of a snapshot.
pub struct FileEvidence {
    /// The schema version its device wrote it at.
    pub version: u32,
    /// Its records.
    pub records: Vec<Authenticated>,
}

/// Find a claim that a loaded snapshot of `audience` makes of an owned row's
/// creation, or of one of its present cells, without evidence among that of
/// its `files` (§9.6, §16.2). `file_of` gives the place among them of the one
/// that the row is from. Returns the place of the file that is to be refused,
/// with the refusal. A table has owners only from the version that gave them.
pub fn check(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    files: &[FileEvidence],
    file_of: impl Fn(&RowId) -> Result<usize, DbError>,
) -> Result<Option<(usize, DbError)>, DbError> {
    let current = coven_database_base::transaction_constants::schema_version(db, call)?;
    let refused = || {
        coven_database_base::snapshot_error::invalid(
            "snapshot claims an owned row's authorship without evidence of it",
        )
    };
    // A leaf's position follows from the size its proof claims for the tree,
    // and the root does not fix that size.
    let resized = || {
        coven_database_base::snapshot_error::invalid(
            "snapshot's records of one tree claim different sizes of it",
        )
    };
    let mut writes = BTreeMap::<WriteId, (&AuthenticatedWrite, Openings)>::new();
    let mut raises = BTreeMap::<(DeviceId, u64), u64>::new();
    let mut attested = BTreeMap::<(WriteId, &[u8]), Vec<(&Leaf, Reach)>>::new();
    let records = files.iter().enumerate();
    for (at, record) in records.flat_map(|(at, file)| file.records.iter().map(move |r| (at, r))) {
        match record {
            Authenticated::Write { evidence, verified } => {
                let (_, opened) = writes.entry(evidence.write).or_insert_with(|| {
                    let opened = Openings { total: evidence.proof.leaves, ..Openings::default() };
                    (verified, opened)
                });
                if opened.total != evidence.proof.leaves {
                    return Ok(Some((at, resized())));
                }
                opened.add_proof(&evidence.proof, verified.leaves.clone());
            }
            Authenticated::Raise { attestation, leaves, version, after, .. } => {
                let raise = (attestation.snapshot.device, attestation.snapshot.number);
                let size = *raises.entry(raise).or_insert(attestation.proof.leaves);
                if size != attestation.proof.leaves {
                    return Ok(Some((at, resized())));
                }
                let signer = attestation.snapshot.device;
                let reach = Reach { signer, after: *after, version: *version };
                for leaf in leaves {
                    attested
                        .entry((leaf.write, leaf.leaf.row().key.as_slice()))
                        .or_default()
                        .push((&leaf.leaf, reach));
                }
            }
        }
    }
    let proven = |write: WriteId, since: u32, claim: &Claim| -> Result<bool, DbError> {
        let key = claim.row.key.as_slice();
        let written = writes.get(&write);
        // The write's signed header says whether it is a migration write.
        let migration = written.is_some_and(|(verified, _)| {
            verified.opened.header.disposition == WriteDisposition::Migration
        });
        for &(leaf, reach) in attested.get(&(write, key)).into_iter().flatten() {
            if (reach.gave(since) || migration && reach.of_signer(since, write))
                && proves(db, &schema.schema, reach.version, current, leaf, claim)?
            {
                return Ok(true);
            }
        }
        // A migration write signs nothing that proves a claim of it.
        let Some((verified, opened)) = written.filter(|_| !migration) else {
            return Ok(false);
        };
        let version = verified.opened.header.schema_version;
        let signed = Signed { schema, audience, version, current };
        Ok(support(db, &signed, opened, claim)?.is_some())
    };
    // A failure to prove a claim is about the file that its row is from too.
    let refusal = |proven: Result<bool, DbError>| match proven {
        Ok(true) => None,
        Ok(false) => Some(refused()),
        Err(error) => Some(error),
    };
    let mut unproven = None;
    crate::store::ownership::visit::<DbError>(db, audience, |row, creation| {
        let Some(since) = schema.owned_since(&row.table).filter(|_| unproven.is_none()) else {
            return Ok(());
        };
        let at = file_of(&row)?;
        let claim = Claim::creation(row, creation.write, &creation.creator);
        if since <= files[at].version {
            unproven = refusal(proven(creation.write, since, &claim)).map(|error| (at, error));
        }
        Ok(())
    })?;
    if unproven.is_some() {
        return Ok(unproven);
    }
    // The loaded rows are still the snapshot's staged values.
    let loaded = BTreeSet::from([audience.clone()]);
    let store =
        crate::merge::merge_store::MergeStore::from_snapshot(db, call, &schema.schema, &loaded);
    for declaration in &schema.declarations {
        let Some(since) = schema.owned_since(&declaration.name) else {
            continue;
        };
        let rows = db.query(
            "SELECT DISTINCT table_name,key,audience FROM _coven_rows WHERE audience=?1 AND table_name=?2",
            params![audience, declaration.name],
            coven_database_base::row_queries::read_identity,
        )?;
        for row in rows {
            let state = store.row_without_losses(&row)?.state;
            if !state.present() {
                continue;
            }
            let at = file_of(&row)?;
            if files[at].version < since {
                continue;
            }
            for (column, cell) in state.cells() {
                let made = Made::Cell {
                    column: column.clone(),
                    value: cell.value.clone(),
                    incarnation: state.generation(),
                };
                let proven = proven(cell.write, since, &Claim { row: row.clone(), made });
                if let Some(error) = refusal(proven) {
                    return Ok(Some((at, error)));
                }
            }
        }
    }
    Ok(None)
}
