//! Who made the creations and cells a snapshot carries (§9.6, §16.1, D7,
//! D9, D11).
//!
//! For every owned row created, and every cell of a present owned row, the
//! snapshot shows who made it, its own signer's included, so that the signer
//! cannot invent it and any device that loads the snapshot can write the
//! next. It carries either the write's signed header with that leaf opened,
//! or, for a row that got its owners after it was written, an opening of what
//! the signer of the raise that declared them attested. A cell that a late
//! write's converter made shows a value nobody signed, so the snapshot opens
//! the leaves of the change it converted, and a loader converts them again. A
//! migration write's changes have no leaves; its authenticated header shows it
//! is one.
//!
//! A device that received a part whole keeps the hashes of its leaves, and
//! what each leaf is that a snapshot can need: a listed creation, or a cell of
//! a change that still holds something of its row (`past_changes`). With the
//! row's value it can open such a leaf again without the audience key.

use coven_crypto::AuthorshipHasher;
use coven_database_base::received_migration;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::{integer, unsigned, StoreSql};
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{counter, decoded, encoded};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::admin::SnapshotId;
use coven_format::authorship::{
    Attestation, AttestedLeaf, CellKind, Evidence, KeptLeaf, Leaf, Multiproof, WriteEvidence,
};
use coven_format::merge_fields;
use coven_format::write::{PartRecord, RowChange, WriteDisposition, WriteHeader, WritePart};
use coven_format::write_sources::ChangeId;
use coven_format::write_stream::WriteHeaderFrame;
use coven_foundation::id_source::{DeviceId, KeyId};
use coven_merge::{Audience, Change, ColumnValue, Operation, RowId, WriteId};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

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
    fn raise(&self, snapshot: &SnapshotId) -> Result<Option<AttestingRaise>, DbError>;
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

/// A write's signed header and every part root, retained from receipt or a
/// loaded snapshot (D9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeaderEvidence {
    /// The exact cleartext `kind | version | prefix` bytes.
    pub prefix: Vec<u8>,
    /// The sealed header chunk exactly as stored, with its length field.
    pub header: Vec<u8>,
    /// Every part's root, in header order.
    pub roots: Vec<[u8; 32]>,
    /// The header signature.
    pub signature: [u8; coven_crypto::SIGNATURE_LEN],
}

/// A list of 32-byte hashes as coven's tables store it: the hashes end to
/// end.
pub fn hash_bytes(hashes: &[[u8; 32]]) -> Vec<u8> {
    hashes.iter().flatten().copied().collect()
}

/// The hashes a stored list holds. One whose length isn't whole hashes is
/// `DamagedDatabase` (§19.3).
pub fn hash_list(bytes: &[u8]) -> Result<Vec<[u8; 32]>, DbError> {
    let (hashes, rest) = bytes.as_chunks::<32>();
    if !rest.is_empty() {
        return Err(DbError::DamagedDatabase);
    }
    Ok(hashes.to_vec())
}

/// Keep what `evidence` shows of the write that `header` heads.
pub fn retain_header(
    db: &StoreSql,
    header: &WriteHeader,
    evidence: &HeaderEvidence,
) -> Result<(), DbError> {
    let roots = hash_bytes(&evidence.roots);
    db.execute(
        "INSERT INTO _coven_write_evidence(write_id,prefix,header,roots,signature,schema_version,migration) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(write_id) DO NOTHING",
        params![
            encoded(merge_fields::encode_write_id(&header.position))?,
            evidence.prefix,
            evidence.header,
            roots,
            evidence.signature.as_slice(),
            header.schema_version,
            header.disposition == WriteDisposition::Migration
        ],
    )?;
    Ok(())
}

/// A write's stored header evidence, its schema version, and whether it is a
/// migration write. Roots that aren't whole hashes, or a
/// signature of the wrong width, are `DamagedDatabase` (§19.3).
pub fn header(
    db: &StoreSql,
    write: WriteId,
) -> Result<Option<(HeaderEvidence, u32, bool)>, DbError> {
    let damaged = |column| {
        coven_database_base::write_encoding::decode_failure(
            column,
            sqlive::rusqlite::types::Type::Blob,
            DbError::DamagedDatabase,
        )
    };
    Ok(db
        .query(
            "SELECT prefix,header,roots,signature,schema_version,migration FROM _coven_write_evidence WHERE write_id=?1",
            [encoded(merge_fields::encode_write_id(&write))?],
            |r| {
                let roots: Vec<u8> = r.get(2)?;
                let signature: Vec<u8> = r.get(3)?;
                let evidence = HeaderEvidence {
                    prefix: r.get(0)?,
                    header: r.get(1)?,
                    roots: hash_list(&roots).map_err(|_damaged| damaged(2))?,
                    signature: signature.try_into().map_err(|_wrong_width| damaged(3))?,
                };
                Ok((evidence, r.get(4)?, r.get(5)?))
            },
        )?
        .pop())
}

/// Keep a received part's leaf hashes, so its leaves can be opened later.
pub fn retain_leaves(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    hashes: &[[u8; 32]],
) -> Result<(), DbError> {
    let hashes = hash_bytes(hashes);
    db.execute(
        "INSERT INTO _coven_part_leaves(write_id,audience,hashes) VALUES(?1,?2,?3) ON CONFLICT(write_id,audience) DO NOTHING",
        params![
            encoded(merge_fields::encode_write_id(&write))?,
            audience,
            hashes
        ],
    )?;
    Ok(())
}

/// Keep every leaf of a received part whose late write converts, since the
/// values its rows show are the converter's and only the signed leaves give it
/// its input again. `hashes` are the part's leaf hashes, `leaves` their bytes.
pub fn retain_converted(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    hashes: &[[u8; 32]],
    leaves: Vec<Vec<u8>>,
) -> Result<(), DbError> {
    forget_openings(db, write, audience)?;
    let proofs = Multiproof::split(hashes, leaves.into_iter().map(Some).collect());
    for proof in proofs.iter().filter(|proof| !proof.revealed.is_empty()) {
        let opened: Vec<_> = proof.revealed.iter().map(|(at, _)| hashes[*at as usize]).collect();
        retain_opening(db, write, audience, proof, &opened)?;
    }
    Ok(())
}

/// Keep one opening of `write`'s part in `audience`, with the hashes of the
/// leaves it opens.
fn retain_opening(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    proof: &Multiproof,
    hashes: &[[u8; 32]],
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_part_proofs(write_id,audience,first,proof,hashes) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(write_id,audience,first) DO UPDATE SET proof=excluded.proof,hashes=excluded.hashes",
        params![
            encoded(merge_fields::encode_write_id(&write))?,
            audience,
            first(proof)?,
            encoded(merge_fields::encode_multiproof(proof))?,
            hash_bytes(hashes)
        ],
    )?;
    Ok(())
}

/// The position of a kept proof's first opened leaf, which orders the proofs
/// of one tree.
fn first(proof: &Multiproof) -> Result<i64, DbError> {
    let first = proof.revealed.first().map_or(0, |(at, _)| *at);
    i64::try_from(first).map_err(|_too_large| DbError::DamagedDatabase)
}

fn forget_openings(db: &StoreSql, write: WriteId, audience: &Audience) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_part_proofs WHERE write_id=?1 AND audience=?2",
        params![encoded(merge_fields::encode_write_id(&write))?, audience],
    )?;
    Ok(())
}

/// Keep what each leaf in `leaves` of `write`'s part in `audience` is, by its
/// position in the part's tree. `authored` is the schema that the write was
/// made with, which says which cells were references.
fn retain_kinds(
    db: &StoreSql,
    write: &[u8],
    audience: &Audience,
    authored: &Schema,
    leaves: impl IntoIterator<Item = (u64, Leaf)>,
) -> Result<(), DbError> {
    for (at, leaf) in leaves {
        let (row, kept) = match leaf {
            // A snapshot lists a row's first creation alone.
            Leaf::Creation { row, generation: 0, creator } => (row, KeptLeaf::Creation(creator)),
            Leaf::Cell { row, generation, kind, column, value } => {
                let reference = authored
                    .tables
                    .get(&row.table.to_ascii_lowercase())
                    .is_some_and(|table| table.foreign_keys_of(&column).next().is_some());
                let reference = reference.then_some(value);
                (row, KeptLeaf::Cell { generation, kind, column, reference })
            }
            Leaf::Creation { .. } | Leaf::Deletion { .. } | Leaf::Step { .. } => continue,
        };
        db.execute(
            "INSERT INTO _coven_kept_leaves(write_id,audience,table_name,key,position,creation,leaf) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
            params![
                write,
                audience,
                row.table,
                row.key,
                integer("leaf position", at)?,
                matches!(kept, KeptLeaf::Creation(_)),
                encoded(merge_fields::encode_kept_leaf(&kept))?
            ],
        )?;
    }
    Ok(())
}

/// Whether a snapshot can need `leaf`: it lists a row's first creation alone,
/// and the cells of its row.
fn can_be_kept(leaf: &Leaf) -> bool {
    matches!(leaf, Leaf::Creation { generation: 0, .. } | Leaf::Cell { .. })
}

/// The leaves of a part as it is received, which a snapshot can need, of the
/// rows of tables with owners.
#[derive(Default)]
pub struct PartLeaves {
    /// How many leaves came so far.
    count: u64,
    kept: Vec<(u64, Leaf)>,
}

/// Add one record's leaves to `part`, in stream order. `schema` is the database's
/// and `version` the write's.
pub fn collect_leaves(
    db: &StoreSql,
    part: &mut PartLeaves,
    schema: &WriteSchema,
    version: u32,
    record: PartRecord<'_>,
) -> Result<(), DbError> {
    let leaves = coven_format::authorship::record_leaves(record);
    let current = *schema.versions.end();
    let table = &record.row().table;
    let table = coven_database_base::source_names::table(db, version, table, current)?;
    let owned = table.is_some_and(|table| crate::store::ownership::owner_table(schema, &table));
    for leaf in leaves {
        if owned && can_be_kept(&leaf) {
            part.kept.push((part.count, leaf));
        }
        part.count += 1;
    }
    Ok(())
}

/// Keep the leaves of `part` until each row's change is decided ([`settle`]).
/// Returns whether there were any.
pub fn retain_part(
    db: &StoreSql,
    part: PartLeaves,
    schema: &WriteSchema,
    header: &WriteHeader,
    audience: &Audience,
) -> Result<bool, DbError> {
    if part.kept.is_empty() {
        return Ok(false);
    }
    let version = header.schema_version;
    let authored = schema.retained_before(version).unwrap_or(&schema.schema);
    let write = encoded(merge_fields::encode_write_id(&header.position))?;
    retain_kinds(db, &write, audience, authored, part.kept)?;
    Ok(true)
}

/// Whether this device keeps any leaf of `write`'s part in `audience`.
pub fn keeps_leaves(db: &StoreSql, write: WriteId, audience: &Audience) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_kept_leaves WHERE write_id=?1 AND audience=?2)",
        params![encoded(merge_fields::encode_write_id(&write))?, audience],
        |r| r.get(0),
    )?)
}

/// The change of `row`, named as its write named it, is decided. Its cells'
/// leaves stay while it `holds` something of the row, and its creation's
/// leaf, when the row's listed creation is this write's, as long as the
/// listing (`listed`).
pub fn settle(
    db: &StoreSql,
    write: WriteId,
    row: &RowId,
    holds: bool,
    listed: bool,
) -> Result<(), DbError> {
    let id = encoded(merge_fields::encode_write_id(&write))?;
    let mut released = 0;
    for creation in [(!listed).then_some(true), (!holds).then_some(false)].into_iter().flatten() {
        released += db.execute(
            "DELETE FROM _coven_kept_leaves WHERE write_id=?1 AND audience=?2 AND table_name=?3 AND key=?4 AND creation=?5",
            params![id, &row.audience, row.table, row.key, creation],
        )?;
    }
    if released == 0 {
        return Ok(());
    }
    forget_part(db, &id, &row.audience)
}

/// The leaf hashes and openings of the part of `write` in `audience` go once
/// no leaf of it is kept, and then the write's header evidence once no part
/// has either. A migration write has no leaves, so its evidence stays: to tell
/// that no row of a table with owners names it any more would take a read of
/// each such row.
fn forget_part(db: &StoreSql, write: &[u8], audience: &Audience) -> Result<(), DbError> {
    let mut gone = 0;
    for table in ["_coven_part_leaves", "_coven_part_proofs"] {
        gone += db.execute(
            &format!(
                "DELETE FROM {table} WHERE write_id=?1 AND audience=?2
                 AND NOT EXISTS(SELECT 1 FROM _coven_kept_leaves WHERE write_id=?1 AND audience=?2)"
            ),
            params![write, audience],
        )?;
    }
    if gone > 0 {
        db.execute(
            "DELETE FROM _coven_write_evidence WHERE write_id=?1 AND migration=0
             AND NOT EXISTS(SELECT 1 FROM _coven_part_leaves WHERE write_id=?1)
             AND NOT EXISTS(SELECT 1 FROM _coven_part_proofs WHERE write_id=?1)",
            [write],
        )?;
    }
    Ok(())
}

/// A migration from version `from` dropped `table`: no snapshot has a row of
/// it, so the leaves of its rows go.
pub fn forget_table(db: &StoreSql, from: u32, table: &str) -> Result<(), DbError> {
    for version in
        db.query("SELECT DISTINCT schema_version FROM _coven_write_evidence", [], |r| {
            r.get::<_, u32>(0)
        })?
    {
        let Some(authored) = coven_database_base::source_names::table(db, from, table, version)?
        else {
            continue;
        };
        let parts: BTreeSet<(Vec<u8>, Audience)> = db
            .query(
                "DELETE FROM _coven_kept_leaves WHERE table_name=?1 AND (SELECT schema_version FROM _coven_write_evidence e WHERE e.write_id=_coven_kept_leaves.write_id)=?2 RETURNING write_id,audience",
                params![authored, version],
                |r| Ok((r.get(0)?, coven_database_base::write_encoding::audience(r, 1)?)),
            )?
            .into_iter()
            .collect();
        for (write, audience) in parts {
            forget_part(db, &write, &audience)?;
        }
    }
    Ok(())
}

/// One thing a snapshot says a write did to an owned row.
#[derive(Clone, Debug)]
struct Claim {
    row: RowId,
    made: Made,
}

#[derive(Clone, Debug)]
enum Made {
    /// The row's selected creation, with the creation it copies.
    Creation(Option<ChangeId>),
    /// A present cell's value.
    Cell { column: String, value: ColumnValue<coven_format::value::Value>, incarnation: u64 },
}

impl Claim {
    fn creation(row: RowId, write: WriteId, creator: &ChangeId) -> Self {
        let copied = (creator.write != write).then(|| creator.clone());
        Self { row, made: Made::Creation(copied) }
    }

    /// The claim as the leaf a raise's signer attests it with.
    fn leaf(&self) -> Leaf {
        match &self.made {
            Made::Creation(creator) => {
                Leaf::Creation { row: self.row.clone(), generation: 0, creator: creator.clone() }
            }
            Made::Cell { column, value, incarnation } => Leaf::Cell {
                row: self.row.clone(),
                generation: *incarnation,
                kind: CellKind::Update,
                column: column.clone(),
                value: value.clone(),
            },
        }
    }
}

/// The claims to prove of one write, by row key.
#[derive(Default)]
struct Claims(BTreeMap<Vec<u8>, Vec<Claim>>);

impl Claims {
    fn add(&mut self, claim: Claim) {
        self.0.entry(claim.row.key.clone()).or_default().push(claim);
    }

    fn of_row(&self, key: &[u8]) -> &[Claim] {
        self.0.get(key).map_or(&[], Vec::as_slice)
    }
}

/// The leaves opened of one write's part, by their positions in its tree.
#[derive(Default)]
struct Openings {
    /// How many leaves the part has.
    total: u64,
    leaves: BTreeMap<u64, Leaf>,
    /// The positions of each row key's creation and cell leaves.
    values: BTreeMap<Vec<u8>, BTreeSet<u64>>,
}

impl Openings {
    fn add(&mut self, at: u64, leaf: Leaf) {
        if matches!(leaf, Leaf::Creation { .. } | Leaf::Cell { .. }) {
            self.values.entry(leaf.row().key.clone()).or_default().insert(at);
        }
        self.leaves.insert(at, leaf);
    }

    fn add_proof(&mut self, proof: &Multiproof, leaves: Vec<Leaf>) {
        self.total = proof.leaves;
        for ((at, _), leaf) in proof.revealed.iter().zip(leaves) {
            self.add(*at, leaf);
        }
    }

    /// The changes to rows of key `key` whose creation and cell leaves are all
    /// open: each a run of one row's value leaves at one generation, with the
    /// leaf on each side of it open too, so that no leaf of the change is
    /// hidden.
    fn whole_changes(&self, key: &[u8]) -> Vec<(u64, u64)> {
        let change = |at: u64| match &self.leaves[&at] {
            Leaf::Creation { row, generation, .. } => (row.clone(), *generation),
            Leaf::Cell { row, generation, .. } => (row.clone(), *generation),
            other => (other.row().clone(), u64::MAX),
        };
        let mut runs = Vec::<(u64, u64)>::new();
        for &at in self.values.get(key).into_iter().flatten() {
            match runs.last_mut() {
                Some((start, end)) if *end + 1 == at && change(*start) == change(at) => *end = at,
                _ => runs.push((at, at)),
            }
        }
        runs.retain(|&(start, end)| {
            (start == 0 || self.leaves.contains_key(&(start - 1)))
                && (end + 1 == self.total || self.leaves.contains_key(&(end + 1)))
        });
        runs
    }
}

/// The schema versions a late write at `version` converts to on its way to
/// `current`: each breaking migration after it, up to the first that drops
/// old writes.
fn conversions(schema: &WriteSchema, version: u32, current: u32) -> Vec<u32> {
    if version >= current {
        return Vec::new();
    }
    schema
        .conversions
        .range((Bound::Excluded(version), Bound::Included(current)))
        .map(|(step, _)| *step)
        .take_while(|step| received_migration::available(&schema.conversions, version, *step))
        .collect()
}

/// The creation and cell leaves that the change whose leaves are `leaves`,
/// written at schema `from`, has once converted to `to`, as a receiver
/// converts a late write (§18.6).
fn converted(
    schema: &WriteSchema,
    from: u32,
    to: u32,
    audience: &Audience,
    leaves: impl Iterator<Item = Leaf>,
) -> Result<Vec<Leaf>, DbError> {
    let mut identity = None;
    let mut columns = BTreeMap::new();
    let (mut insert, mut creator) = (false, None);
    for leaf in leaves {
        match leaf {
            Leaf::Creation { row, generation, creator: copied } => {
                identity = Some((row, generation));
                (insert, creator) = (true, copied);
            }
            Leaf::Cell { row, generation, kind, column, value } => {
                identity = Some((row, generation));
                insert |= kind == CellKind::Insert;
                columns.insert(column, value);
            }
            _ => {}
        }
    }
    let Some((row, generation)) = identity else {
        return Ok(Vec::new());
    };
    let operation = if insert { Operation::Insert(columns) } else { Operation::Update(columns) };
    let change = RowChange {
        row,
        change: Change { generation, operation },
        old: BTreeMap::new(),
        sources: Default::default(),
        creator,
        execution: Default::default(),
    };
    let mut part = WritePart {
        audience: audience.clone(),
        rows: vec![change],
        executions: Vec::new(),
        dismissals: Vec::new(),
    };
    received_migration::convert(&schema.conversions, from, to, &mut part)?;
    Ok(part
        .rows
        .iter()
        .flat_map(|row| coven_format::authorship::record_leaves(PartRecord::Change(row)))
        .collect())
}

/// How one write's part is checked: under its own schema version, towards the
/// database's.
struct Signed<'a> {
    schema: &'a WriteSchema,
    audience: &'a Audience,
    version: u32,
    current: u32,
}

/// The positions of the opened leaves that prove `claim`: the leaf that names
/// its value, or else a whole change that the app's converters make it from,
/// up to any breaking step they reach. Which raise judged the write, and so
/// where its receivers stopped, is not recorded with the claim.
fn support(
    db: &StoreSql,
    signed: &Signed<'_>,
    opened: &Openings,
    claim: &Claim,
) -> Result<Option<Vec<u64>>, DbError> {
    let &Signed { schema, audience, version, current } = signed;
    for &at in opened.values.get(&claim.row.key).into_iter().flatten() {
        if proves(db, &schema.schema, version, current, &opened.leaves[&at], claim)? {
            return Ok(Some(vec![at]));
        }
    }
    let targets = conversions(schema, version, current);
    if targets.is_empty() {
        return Ok(None);
    }
    // A converter's failure counts only when nothing else proves the claim:
    // no device need have run the failing step on this change, and another
    // table's row of the same key is another change.
    let mut failed = None;
    for (start, end) in opened.whole_changes(&claim.row.key) {
        for &to in &targets {
            let change = (start..=end).map(|at| opened.leaves[&at].clone());
            let leaves = match converted(schema, version, to, audience, change) {
                Ok(leaves) => leaves,
                // Each later step runs this one too.
                Err(error) => {
                    failed.get_or_insert(error);
                    break;
                }
            };
            for leaf in leaves {
                if proves(db, &schema.schema, to, current, &leaf, claim)? {
                    let around = start.saturating_sub(1)..=end + 1;
                    return Ok(Some(around.filter(|at| opened.leaves.contains_key(at)).collect()));
                }
            }
        }
    }
    failed.map_or(Ok(None), Err)
}

/// A claim this device cannot prove from what it keeps: a snapshot with it
/// would load nowhere, so none is written.
fn unproven(write: WriteId, row: &RowId) -> DbError {
    tracing::error!(?write, ?row, "a claim of an owned row has no retained leaf that proves it");
    DbError::Invariant { what: "a snapshot proves each claim of its owned rows" }
}

/// Every owned row this device holds came from a whole received part or a
/// snapshot's opening of it, so its evidence is retained.
fn missing(write: WriteId) -> DbError {
    tracing::error!(?write, "a write that set an owned row lacks retained authorship evidence");
    DbError::Invariant { what: "a write that set an owned row keeps its evidence" }
}

/// Whether a leaf names this row, read through the write's schema version.
fn same_row(
    db: &StoreSql,
    version: u32,
    current: u32,
    leaf: &RowId,
    row: &RowId,
) -> Result<bool, DbError> {
    Ok(leaf.key == row.key
        && leaf.audience == row.audience
        && coven_database_base::source_names::table(db, version, &leaf.table, current)?.as_deref()
            == Some(row.table.as_str()))
}

/// Whether a leaf proves a claim. The leaves name rows and columns as they
/// were written, before any later rename.
fn proves(
    db: &StoreSql,
    schema: &Schema,
    version: u32,
    current: u32,
    leaf: &Leaf,
    claim: &Claim,
) -> Result<bool, DbError> {
    match (leaf, &claim.made) {
        (Leaf::Creation { row, generation: 0, creator }, Made::Creation(claimed)) => {
            Ok(creator == claimed && same_row(db, version, current, row, &claim.row)?)
        }
        (
            Leaf::Cell { row, generation, kind, column, value },
            Made::Cell { column: name, value: claimed, incarnation },
        ) => {
            let set = match kind {
                CellKind::Insert => generation + 1,
                CellKind::Update => *generation,
            };
            if *incarnation != set || !same_row(db, version, current, row, &claim.row)? {
                return Ok(false);
            }
            let renamed = coven_database_base::source_names::value(
                db,
                schema,
                version,
                current,
                &row.table,
                &claim.row.table,
                column.clone(),
                value.clone(),
            )?;
            Ok(renamed.is_some_and(|(column, value)| column == *name && value == *claimed))
        }
        _ => Ok(false),
    }
}

/// What this device keeps of one applied raise's attestation, and which of
/// its openings the snapshot being written needs.
struct Held {
    snapshot: SnapshotId,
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
         WHERE audience=?1 ORDER BY device,number,first",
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
        let snapshot = SnapshotId { device, number: counter(number)?, audience: audience.clone() };
        let hashes = hash_list(&hashes)?;
        let keep = vec![false; leaves.len()];
        all.push((Held { snapshot, version, after, key, proof, hashes, keep }, leaves));
    }
    Ok(all)
}

/// Whether a raise of `after` to `version` gave owners to a table that has
/// them since `since`.
fn gave(since: u32, after: u32, version: u32) -> bool {
    after < since && since <= version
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
/// gives owners.
pub fn evidence(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    id: &SnapshotId,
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
    'claims: for (write, since, claim) in claims {
        if attester.is_some_and(|attester| since > attester.after) {
            fresh.push(AttestedLeaf { write, leaf: claim.leaf() });
            continue;
        }
        if let Some(candidates) = openings.get(&(write, claim.row.key.as_slice())) {
            for &(at, position) in candidates {
                let raise = &mut kept[at];
                if gave(since, raise.after, raise.version)
                    && proves(
                        db,
                        &schema.schema,
                        raise.version,
                        current,
                        &leaves[at][position].leaf,
                        &claim,
                    )?
                {
                    raise.keep[position] = true;
                    continue 'claims;
                }
            }
        }
        writes.entry(write).or_default().add(claim);
    }
    let mut records = Vec::new();
    for (write, claims) in writes {
        let (original, version, migration) = header(db, write)?.ok_or_else(|| missing(write))?;
        let proofs = if migration {
            vec![Multiproof { leaves: 0, revealed: Vec::new(), hidden: Vec::new() }]
        } else {
            open(db, &Signed { schema, audience, version, current }, write, &claims)?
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
    // Stable: one raise's records stay in the order of their leaves.
    attestations.sort_by_key(|a| (a.snapshot.device, a.snapshot.number));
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
        "SELECT proof,hashes FROM _coven_part_proofs WHERE write_id=?1 AND audience=?2 ORDER BY first",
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
    Ok(proofs
        .into_iter()
        .map(|(proof, hashes)| {
            let keep: Vec<_> = proof.revealed.iter().map(|(at, _)| needed.contains(at)).collect();
            proof.retain_opened(&hashes, &keep)
        })
        .filter(|proof| !proof.revealed.is_empty())
        .collect())
}

/// What this device keeps of the leaves of the part of the write `write` in
/// `audience`: each one's row, position in the part's tree, and kind.
fn kept_leaves(
    db: &StoreSql,
    write: &[u8],
    audience: &Audience,
) -> Result<Vec<(RowId, u64, KeptLeaf)>, DbError> {
    db.query(
        "SELECT table_name,key,position,leaf FROM _coven_kept_leaves WHERE write_id=?1 AND audience=?2 ORDER BY table_name,key,position",
        params![write, audience],
        |r| {
            let row = RowId { table: r.get(0)?, key: r.get(1)?, audience: audience.clone() };
            let leaf = decoded(merge_fields::decode_kept_leaf(&r.get::<_, Vec<u8>>(3)?))?;
            Ok((row, r.get(2)?, leaf))
        },
    )?
    .into_iter()
    .map(|(row, at, leaf)| Ok((row, unsigned(at)?, leaf)))
    .collect()
}

/// The opening of one kept leaf of `row`, if it proves a claim. A cell's value
/// is the claimed one.
fn opening(
    db: &StoreSql,
    signed: &Signed<'_>,
    row: &RowId,
    leaf: &KeptLeaf,
    claims: &Claims,
) -> Result<Option<Leaf>, DbError> {
    let &Signed { schema, version, current, .. } = signed;
    for claim in claims.of_row(&row.key) {
        let candidate = match &claim.made {
            Made::Creation(_) => leaf.open(row, None),
            Made::Cell { value, .. } => leaf.open(row, Some(value)),
        };
        if let Some(candidate) = candidate {
            if proves(db, &schema.schema, version, current, &candidate, claim)? {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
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
    loading: &SnapshotId,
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

/// Every leaf of `audience` is forgotten, as a load replaces its rows: the
/// leaf hashes and openings go, and the header evidence of each write no part
/// of which keeps either. The loaded snapshot supplies those its rows need. A
/// migration write has neither, and its evidence stays (`forget_part`).
pub fn forget_audience(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_kept_leaves WHERE audience=?1", [audience])?;
    db.execute("DELETE FROM _coven_part_leaves WHERE audience=?1", [audience])?;
    db.execute("DELETE FROM _coven_part_proofs WHERE audience=?1", [audience])?;
    db.execute(
        "DELETE FROM _coven_write_evidence WHERE migration=0
         AND NOT EXISTS(SELECT 1 FROM _coven_part_leaves l WHERE l.write_id=_coven_write_evidence.write_id)
         AND NOT EXISTS(SELECT 1 FROM _coven_part_proofs p WHERE p.write_id=_coven_write_evidence.write_id)",
        [],
    )?;
    Ok(())
}

/// Forget what this device kept of `audience`'s attestations, before a loaded
/// snapshot supplies those its rows need.
pub fn clear_attestations(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_attestations WHERE audience=?1", [audience])?;
    Ok(())
}

/// Keep an attestation's openings for the snapshots this device writes later.
fn retain_attestation(
    db: &StoreSql,
    attestation: &Attestation,
    hashes: &[[u8; 32]],
    version: u32,
    after: u32,
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_attestations(audience,device,number,first,version,after,key,proof,hashes)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(audience,device,number,first) DO UPDATE SET
         version=excluded.version,after=excluded.after,key=excluded.key,proof=excluded.proof,hashes=excluded.hashes",
        params![
            &attestation.snapshot.audience,
            attestation.snapshot.device,
            attestation.snapshot.number.to_be_bytes().as_slice(),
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

/// Retain already authenticated evidence of a snapshot of `audience`, for
/// snapshots this device writes later. `replaced` holds the writes whose kept
/// openings this load has already replaced. An attestation is kept once its
/// raise applied: a rebuild's own is for loading it alone, since the raise
/// that follows attests again.
pub fn load(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    evidence: &Authenticated,
    replaced: &mut BTreeSet<WriteId>,
) -> Result<(), DbError> {
    let (evidence, verified) = match evidence {
        Authenticated::Write { evidence, verified } => (evidence, verified),
        Authenticated::Raise { attestation, hashes, version, after, applied, .. } => {
            if *applied {
                retain_attestation(db, attestation, hashes, *version, *after)?;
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
        retain_opening(db, evidence.write, audience, &evidence.proof, &verified.hashes)?;
        retain_loaded(db, call, schema, audience, evidence, verified)?;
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
                    Some(stored) => crate::history::past_changes::holds(db, call, stored, row)?,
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

/// Refuse a loaded snapshot of `audience`, written at schema
/// `snapshot_version`, that claims an owned row's creation or one of its
/// present cells without evidence among `evidence` (§9.6, §16.2). A table
/// has owners only from the version that gave them.
pub fn check(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    audience: &Audience,
    snapshot_version: u32,
    evidence: &[Authenticated],
) -> Result<(), DbError> {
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
    // The version from which the table's claims need evidence here.
    let needs = |table: &str| schema.owned_since(table).filter(|since| *since <= snapshot_version);
    let mut writes = BTreeMap::<WriteId, (&AuthenticatedWrite, Openings)>::new();
    let mut raises = BTreeMap::<(DeviceId, u64), u64>::new();
    let mut attested = BTreeMap::<(WriteId, &[u8]), Vec<(&Leaf, u32, u32)>>::new();
    for record in evidence {
        match record {
            Authenticated::Write { evidence, verified } => {
                let (_, opened) = writes.entry(evidence.write).or_insert_with(|| {
                    let opened = Openings { total: evidence.proof.leaves, ..Openings::default() };
                    (verified, opened)
                });
                if opened.total != evidence.proof.leaves {
                    return Err(resized());
                }
                opened.add_proof(&evidence.proof, verified.leaves.clone());
            }
            Authenticated::Raise { attestation, leaves, version, after, .. } => {
                let raise = (attestation.snapshot.device, attestation.snapshot.number);
                let size = *raises.entry(raise).or_insert(attestation.proof.leaves);
                if size != attestation.proof.leaves {
                    return Err(resized());
                }
                for leaf in leaves {
                    attested
                        .entry((leaf.write, leaf.leaf.row().key.as_slice()))
                        .or_default()
                        .push((&leaf.leaf, *version, *after));
                }
            }
        }
    }
    let prove = |write: WriteId, since: u32, claim: &Claim| -> Result<(), DbError> {
        let key = claim.row.key.as_slice();
        for &(leaf, version, after) in attested.get(&(write, key)).into_iter().flatten() {
            if gave(since, after, version)
                && proves(db, &schema.schema, version, current, leaf, claim)?
            {
                return Ok(());
            }
        }
        let (verified, opened) = writes.get(&write).ok_or_else(refused)?;
        if verified.opened.header.disposition == WriteDisposition::Migration {
            return Ok(());
        }
        let version = verified.opened.header.schema_version;
        match support(db, &Signed { schema, audience, version, current }, opened, claim)? {
            Some(_) => Ok(()),
            None => Err(refused()),
        }
    };
    crate::store::ownership::visit::<DbError>(db, audience, |row, creation| {
        match needs(&row.table) {
            Some(since) => {
                let claim = Claim::creation(row, creation.write, &creation.creator);
                prove(creation.write, since, &claim)
            }
            None => Ok(()),
        }
    })?;
    // The loaded rows are still the snapshot's staged values.
    let loaded = BTreeSet::from([audience.clone()]);
    let store =
        crate::merge::merge_store::MergeStore::from_snapshot(db, call, &schema.schema, &loaded);
    for declaration in &schema.declarations {
        let Some(since) = needs(&declaration.name) else {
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
            for (column, cell) in state.cells() {
                let made = Made::Cell {
                    column: column.clone(),
                    value: cell.value.clone(),
                    incarnation: state.generation(),
                };
                prove(cell.write, since, &Claim { row: row.clone(), made })?;
            }
        }
    }
    Ok(())
}

/// Hash and check a received part's leaves against its signed root, keeping
/// the hashes for later openings.
pub struct PartRoot {
    hasher: AuthorshipHasher,
    root: [u8; 32],
    hashes: Vec<[u8; 32]>,
}

impl PartRoot {
    /// A part whose root is `root`, hashed by `hasher`.
    pub fn new(hasher: AuthorshipHasher, root: [u8; 32]) -> Self {
        Self { hasher, root, hashes: Vec::new() }
    }

    /// Add one record's leaves, in stream order.
    pub fn record(&mut self, record: coven_format::write::PartRecord<'_>) -> Result<(), DbError> {
        for leaf in coven_format::authorship::record_leaves(record) {
            self.hashes.push(self.hasher.leaf(&leaf.encode()?));
        }
        Ok(())
    }

    /// Refuse a part whose leaves do not reproduce its signed root.
    pub fn finish(self) -> Result<Vec<[u8; 32]>, DbError> {
        if coven_format::authorship::root_of_hashes(&self.hashes) != self.root {
            return Err(coven_database_base::snapshot_error::invalid(
                "write part differs from its signed authorship root",
            ));
        }
        Ok(self.hashes)
    }
}

/// The full scans these statements' plans may contain, each with its reason,
/// as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, relation) {
        ("authorship.rs", "_coven_kept_leaves" | "_coven_part_leaves" | "_coven_part_proofs")
            if template.ends_with("WHERE audience=?1") =>
        {
            Some("a load replaces every part of its audience once")
        }
        ("authorship.rs", "_coven_write_evidence")
            if template.starts_with("DELETE FROM _coven_write_evidence") =>
        {
            Some("a load looks once at the header evidence of every write whose part it replaced")
        }
        ("authorship.rs", "_coven_write_evidence" | "_coven_kept_leaves")
            if template.contains("DISTINCT schema_version") || template.contains("RETURNING") =>
        {
            Some("a migration that drops a table looks once at every kept leaf")
        }
        _ => None,
    }
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_attestations SELECT audience,device,n,0,2,1,zeroblob(16),x'00',zeroblob(32) FROM fixture;
         INSERT INTO _coven_write_evidence SELECT CAST(device || n AS BLOB),x'00',x'00',x'',zeroblob(64),1,0 FROM fixture;
         INSERT INTO _coven_kept_leaves SELECT CAST(device || n AS BLOB),audience,tab,key,i,i%2,x'00' FROM fixture;
         INSERT INTO _coven_part_leaves SELECT CAST(device || n AS BLOB),audience,zeroblob(32) FROM fixture;
         INSERT INTO _coven_part_proofs SELECT CAST(device || n AS BLOB),audience,0,x'00',zeroblob(32) FROM fixture;",
    )
    .unwrap();
}

#[cfg(test)]
#[path = "authorship_tests.rs"]
mod tests;
