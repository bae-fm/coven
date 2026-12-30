//! What this device keeps of the writes that made owned rows, so that the
//! snapshots it writes can prove them (§9.6, D7.5).
//!
//! A device that received a part whole keeps the hashes of its leaves, and
//! what each leaf is that a snapshot can need: a listed creation, or a cell of
//! a change that still holds something of its row (`past_changes`). With the
//! row's value it can open such a leaf again without the audience key. A device
//! that loaded the write from a snapshot keeps the snapshot's openings.

use coven_crypto::AuthorshipHasher;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::{integer, unsigned, StoreSql};
use coven_database_base::write_encoding::{decoded, encoded};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::authorship::{KeptLeaf, Leaf, Multiproof};
use coven_format::merge_fields;
use coven_format::write::{PartRecord, WriteDisposition, WriteHeader};
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, RowId, WriteId};
use sqlive::rusqlite::params;
use std::collections::BTreeSet;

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
        retain_opening(db, write, audience, 0, proof, &opened)?;
    }
    Ok(())
}

/// Keep one opening of `write`'s part in `audience`, with the hashes of the
/// leaves it opens. `file` is the place, among the files of a loaded snapshot,
/// of the one that has it.
pub(crate) fn retain_opening(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
    file: u32,
    proof: &Multiproof,
    hashes: &[[u8; 32]],
) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_part_proofs(write_id,audience,file,first,proof,hashes) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(write_id,audience,file,first) DO UPDATE SET proof=excluded.proof,hashes=excluded.hashes",
        params![
            encoded(merge_fields::encode_write_id(&write))?,
            audience,
            file,
            first(proof)?,
            encoded(merge_fields::encode_multiproof(proof))?,
            hash_bytes(hashes)
        ],
    )?;
    Ok(())
}

/// The position of a kept proof's first opened leaf, which orders the proofs
/// of one tree.
pub(crate) fn first(proof: &Multiproof) -> Result<i64, DbError> {
    let first = proof.revealed.first().map_or(0, |(at, _)| *at);
    i64::try_from(first).map_err(|_too_large| DbError::DamagedDatabase)
}

pub(crate) fn forget_openings(
    db: &StoreSql,
    write: WriteId,
    audience: &Audience,
) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_part_proofs WHERE write_id=?1 AND audience=?2",
        params![encoded(merge_fields::encode_write_id(&write))?, audience],
    )?;
    Ok(())
}

/// Keep what each leaf in `leaves` of `write`'s part in `audience` is, by its
/// position in the part's tree. `authored` is the schema that the write was
/// made with, which says which cells were references.
pub(crate) fn retain_kinds(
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
/// has either. A migration write's header goes by its own rule
/// ([`forget_migration_headers`]).
pub(crate) fn forget_part(db: &StoreSql, write: &[u8], audience: &Audience) -> Result<(), DbError> {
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

/// What this device keeps of the leaves of the part of the write `write` in
/// `audience`: each one's row, position in the part's tree, and kind.
pub(crate) fn kept_leaves(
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

/// Every leaf of `audience` is forgotten, as a load replaces its rows: the
/// leaf hashes and openings go, and the header evidence of each write no part
/// of which keeps either. The loaded snapshot supplies those its rows need. A
/// migration write has neither, and its header stays until the load has
/// installed every audience ([`forget_migration_headers`]).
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

/// Whether this device, `device`, keeps the signed header of the write that
/// `header` heads for the claims of it, as the write arrives: a migration write
/// of its own that made an own state it still has. A migration write of another
/// device arrives with no row changes, and the snapshot of its raise brings its
/// header (§16.7).
pub fn made_own_state(
    db: &StoreSql,
    device: DeviceId,
    header: &WriteHeader,
) -> Result<bool, DbError> {
    Ok(header.disposition == WriteDisposition::Migration
        && device == header.position.device
        && crate::history::own_states::made_by(db, header.position.number)?)
}

/// Forget each migration write's header that nothing keeps (§16.7): no
/// attestation that this device, `device`, keeps names the write, and it is no
/// write of this device that made an own state it still has, whose raise's
/// snapshot has yet to carry the header. A load calls it once it has installed
/// every audience.
pub fn forget_migration_headers(db: &StoreSql, device: DeviceId) -> Result<(), DbError> {
    db.execute(
        "DELETE FROM _coven_write_evidence WHERE migration=1
         AND NOT EXISTS(SELECT 1 FROM _coven_attested_migrations a WHERE a.write_id=_coven_write_evidence.write_id)
         AND NOT (substr(_coven_write_evidence.write_id,1,8)=?1 AND EXISTS(
             SELECT 1 FROM _coven_own_states o WHERE o.marker<=substr(_coven_write_evidence.write_id,9,8)))",
        params![device],
    )?;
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
    match (file, template, relation) {
        (
            "authorship.rs",
            _,
            "_coven_kept_leaves" | "_coven_part_leaves" | "_coven_part_proofs",
        ) if template.ends_with("WHERE audience=?1") => {
            Some("a load replaces every part of its audience once")
        }
        ("authorship.rs", _, "_coven_write_evidence")
            if template.starts_with("DELETE FROM _coven_write_evidence") =>
        {
            Some("a load looks once at the header evidence of every write whose part it replaced")
        }
        ("authorship.rs", _, "o") => {
            Some("the table has one row for each audience in this device's own state")
        }
        ("snapshot_evidence.rs", _, "_coven_attested_migrations")
            if template.ends_with("WHERE audience=?1") =>
        {
            Some("a load replaces every attestation of its audience once")
        }
        ("authorship.rs", _, "_coven_write_evidence" | "_coven_kept_leaves")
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
        "INSERT INTO _coven_attestations SELECT audience,device,n,0,0,2,1,zeroblob(16),x'00',zeroblob(32) FROM fixture;
         INSERT INTO _coven_write_evidence SELECT CAST(device || n AS BLOB),x'00',x'00',x'',zeroblob(64),1,0 FROM fixture;
         INSERT INTO _coven_attested_migrations SELECT CAST(device || n AS BLOB),audience FROM fixture;
         INSERT INTO _coven_kept_leaves SELECT CAST(device || n AS BLOB),audience,tab,key,i,i%2,x'00' FROM fixture;
         INSERT INTO _coven_part_leaves SELECT CAST(device || n AS BLOB),audience,zeroblob(32) FROM fixture;
         INSERT INTO _coven_part_proofs SELECT CAST(device || n AS BLOB),audience,0,0,x'00',zeroblob(32) FROM fixture;",
    )
    .unwrap();
}

#[cfg(test)]
#[path = "authorship_tests.rs"]
mod tests;
