//! What a write had read of an audience's shared state (coven.md §18.5).
//!
//! A device that migrated reads on in its own state of each audience nobody
//! has raised yet. There a change another device's state replaced may still
//! show, so a write made in it had read the shared state only as far as the
//! migration had. Each device works that out from the raises and the
//! migration writes that landed, which every device has alike.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_encoding::{audience, counter};
use coven_database_base::DbError;
use coven_format::snapshot_rows::MigrationWrite;
use coven_format::write::{WriteDisposition, WriteHeader};
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, WriteId};
use sqlive::rusqlite::params;
use std::collections::BTreeMap;

/// A device's migration write, as it tells what the device's later writes had
/// read.
struct Migrated {
    read_through: u64,
    /// The newest breaking version its app had.
    breaking: u32,
}

/// What a device's last published write had read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedRead {
    /// The slot that the write claims to have read through.
    pub read_through: u64,
    /// The slot through which it had read each audience's shared state, for
    /// the store and each circle not deleted, whether or not its author
    /// belonged to it.
    pub shared: BTreeMap<Audience, u64>,
}

/// The raises and migration writes this device knows of.
pub struct SharedReads {
    migrations: BTreeMap<DeviceId, Vec<Migrated>>,
    /// The versions each audience has had, by the slot from which on.
    versions: BTreeMap<Audience, Vec<(u64, u32)>>,
    /// The circles somebody can still write in.
    circles: Vec<Audience>,
}

impl SharedReads {
    /// Read them.
    pub fn read(db: &StoreSql) -> Result<Self, DbError> {
        let mut migrations = BTreeMap::<DeviceId, Vec<Migrated>>::new();
        for (device, migrated) in db.query(
            "SELECT m.device,m.read_through,
               coalesce((SELECT max(version) FROM _coven_conversion_schemas c WHERE c.version<=m.schema_version),0)
             FROM _coven_migration_writes m ORDER BY m.device,m.number",
            [],
            |r| Ok((r.get(0)?, Migrated { read_through: counter(r.get(1)?)?, breaking: r.get(2)? })),
        )? {
            migrations.entry(device).or_default().push(migrated);
        }
        let mut versions = BTreeMap::<Audience, Vec<(u64, u32)>>::new();
        let mut circles = Vec::new();
        if !migrations.is_empty() {
            let deleted = crate::store::store_state_tables::deleted_circles(db)?;
            for (circle, base) in db.query("SELECT circle,base FROM _coven_circles", [], |r| {
                Ok((crate::store::store_state_tables::circle(r, 0)?, r.get(1)?))
            })? {
                versions.entry(Audience::Circle(circle)).or_default().push((0, base));
                if !deleted.contains_key(&circle) {
                    circles.push(Audience::Circle(circle));
                }
            }
            for (raised, slot, version) in db.query(
                "SELECT audience,slot,version FROM _coven_boundaries WHERE kind='schema'",
                [],
                |r| Ok((audience(r, 0)?, counter(r.get(1)?)?, r.get(2)?)),
            )? {
                versions.entry(raised).or_default().push((slot, version));
            }
        }
        Ok(Self { migrations, versions, circles })
    }

    /// The slot through which `write`, whose header claims `read_through`, had
    /// read `audience`'s shared state: its header's, or that of its device's
    /// first migration above the version the audience had then
    /// (`Facts.sharedRead`, proofs/queue/CovenQueue/AudienceState.lean). A
    /// migration later than the write had read no less than the write, so it
    /// changes nothing.
    pub fn through(&self, audience: &Audience, write: WriteId, read_through: u64) -> u64 {
        let Some(migrations) = self.migrations.get(&write.device) else {
            return read_through;
        };
        let reached = self
            .versions
            .get(audience)
            .into_iter()
            .flatten()
            .filter(|(slot, _)| *slot <= read_through)
            .map(|(_, version)| *version)
            .max()
            // The store's version before any raise (§18.3).
            .unwrap_or(0);
        migrations
            .iter()
            .find(|migrated| migrated.breaking > reached)
            .map_or(read_through, |migrated| migrated.read_through.min(read_through))
    }

    /// What `write` had read of the store and of each circle not deleted.
    pub fn published(&self, write: WriteId, read_through: u64) -> PublishedRead {
        let shared = self
            .circles
            .iter()
            .chain([&Audience::Store])
            .map(|audience| (audience.clone(), self.through(audience, write, read_through)))
            .collect();
        PublishedRead { read_through, shared }
    }
}

/// Keep what the write `header` heads tells of its device's later writes, if
/// it is a migration write: as this device queues it, or as it lands.
pub fn note(db: &StoreSql, header: &WriteHeader) -> Result<(), DbError> {
    if header.disposition != WriteDisposition::Migration {
        return Ok(());
    }
    keep(
        db,
        &MigrationWrite {
            write: header.position,
            read_through: header.read_through,
            schema_version: header.schema_version,
        },
    )
}

/// Keep a migration write that a loaded store snapshot lists.
pub fn keep(db: &StoreSql, migration: &MigrationWrite) -> Result<(), DbError> {
    let read = migration.read_through.to_be_bytes();
    let number = migration.write.number.to_be_bytes();
    let known: Option<(Vec<u8>, u32)> = db
        .query(
            "SELECT read_through,schema_version FROM _coven_migration_writes WHERE device=?1 AND number=?2",
            params![migration.write.device, number.as_slice()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
        .pop();
    if let Some(known) = known {
        if known != (read.to_vec(), migration.schema_version) {
            return Err(coven_database_base::snapshot_error::invalid("migration write changed"));
        }
        return Ok(());
    }
    db.execute(
        "INSERT INTO _coven_migration_writes(device,number,read_through,schema_version) VALUES(?1,?2,?3,?4)",
        params![migration.write.device, number.as_slice(), read.as_slice(), migration.schema_version],
    )?;
    Ok(())
}

/// Whether `write` is a migration write.
pub fn migration_write(db: &StoreSql, write: WriteId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_migration_writes WHERE device=?1 AND number=?2)",
        params![write.device, write.number.to_be_bytes().as_slice()],
        |r| r.get(0),
    )?)
}

/// The migration writes of `device` numbered from `from` on, oldest first: each
/// one's number, the slot its header had read through, and the newest breaking
/// version its app had.
pub fn markers(
    db: &StoreSql,
    device: DeviceId,
    from: u64,
) -> Result<Vec<(u64, u64, u32)>, DbError> {
    Ok(db.query(
        "SELECT m.number,m.read_through,
           coalesce((SELECT max(version) FROM _coven_conversion_schemas c WHERE c.version<=m.schema_version),0)
         FROM _coven_migration_writes m WHERE m.device=?1 AND m.number>=?2 ORDER BY m.number",
        params![device, from.to_be_bytes().as_slice()],
        |r| Ok((counter(r.get(0)?)?, counter(r.get(1)?)?, r.get(2)?)),
    )?)
}

/// The migration writes that landed, in snapshot order (format.md D7.8).
pub fn landed(db: &StoreSql) -> Result<Vec<MigrationWrite>, DbError> {
    let mut landed = Vec::new();
    for migration in db.query(
        "SELECT device,number,read_through,schema_version FROM _coven_migration_writes ORDER BY device,number",
        [],
        |r| {
            Ok(MigrationWrite {
                write: WriteId { device: r.get(0)?, number: counter(r.get(1)?)? },
                read_through: counter(r.get(2)?)?,
                schema_version: r.get(3)?,
            })
        },
    )? {
        if coven_database_base::write_metadata::landed(db, migration.write)? {
            landed.push(migration);
        }
    }
    Ok(landed)
}

/// The full scans these statements' plans may contain, each with its reason,
/// as the plan audit asks (`internal_schema_scan_reasons.rs`).
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        ("shared_reads.rs", _, "m" | "_coven_migration_writes") => {
            Some("a device writes one migration write for each breaking update, and each counts")
        }
        ("shared_reads.rs", _, "_coven_circles") => {
            Some("what a write had read is worked out for every audience at once")
        }
        ("shared_reads.rs", _, "_coven_boundaries") if template.contains("kind='schema'") => {
            Some("the store keeps one raise for each breaking version of an audience")
        }
        _ => None,
    }
}
