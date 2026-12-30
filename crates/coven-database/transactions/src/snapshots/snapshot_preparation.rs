//! The staged files of one audience's snapshot, read for the load that
//! installs them (§16.2, §16.5): each file's write evidence authenticated, and
//! each row's records left in the one file they are taken from. The staged
//! tables are read back without decoding a file again.
use coven_database_base::snapshot_error::{invalid, SnapshotError};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::DbError;
use coven_database_domains::history::snapshot_evidence::{Authenticated, Authorship};
use coven_database_domains::history::snapshot_metadata::SnapshotMetadata;
use coven_database_domains::staging::snapshot_layout::{staged_table_name, SnapshotLayout};
use coven_format::snapshot::{section, SnapshotHeader, SnapshotRecord};
use coven_merge::Audience;
use sqlive::rusqlite::params;
use std::collections::VecDeque;

/// What a load knows of a staged file that is ready to install. Its evidence
/// is authenticated, in staged order; its other records stay on the input
/// connection.
pub struct StagedFile {
    staging: i64,
    header: SnapshotHeader,
    evidence: VecDeque<Authenticated>,
    /// The first record staging found failing the loader's checks, and its
    /// section.
    refusal: Option<(usize, DbError)>,
}

/// Authenticate each staged write evidence of the staging `staging`, whose
/// stream carried `header`, once the snapshot's history is known (D7.5),
/// on the input transaction `db` has open. Staging checked every record but
/// this one, and found `refusal`.
pub fn prepare(
    db: &StoreSql,
    staging: i64,
    header: SnapshotHeader,
    refusal: Option<(usize, DbError)>,
    authorship: &dyn Authorship,
) -> Result<StagedFile, DbError> {
    let oracle = SnapshotMetadata::staged(db, staging);
    let mut evidence = VecDeque::new();
    db.for_each(
        &format!(
            "SELECT record FROM {} WHERE section=?1 ORDER BY position",
            staged_table_name(staging, "records")
        ),
        [section::EVIDENCE as i64],
        |row| {
            let record = SnapshotRecord::decode_checked(&row.get::<_, Vec<u8>>(0)?, &oracle)
                .map_err(MetadataFailure::snapshot)?;
            let SnapshotRecord::Evidence(original) = record else {
                return Err(invalid("staged evidence is another record"));
            };
            evidence.push_back(coven_database_domains::history::snapshot_evidence::authenticate(
                authorship, &header.id, original,
            )?);
            Ok::<_, DbError>(())
        },
    )?;
    Ok(StagedFile { staging, header, evidence, refusal })
}

impl StagedFile {
    /// The header its stream carried.
    pub fn header(&self) -> &SnapshotHeader {
        &self.header
    }

    /// The failure `error` of this file's body.
    pub fn refused(&self, error: DbError) -> DbError {
        SnapshotError::Body {
            snapshot: self.header.id.clone(),
            error: Box::new(error),
            staged: None,
        }
        .into()
    }

    /// One of the staging's tables.
    fn table(&self, name: &str) -> String {
        staged_table_name(self.staging, name)
    }
}

/// One file of a snapshot, read on the input connection for one step of the
/// load (`PreparedSnapshot::each_file`).
pub struct PreparedFile<'a> {
    db: &'a StoreSql,
    file: &'a mut StagedFile,
}

impl PreparedFile<'_> {
    /// The staging its records are in.
    pub fn staging(&self) -> i64 {
        self.file.staging
    }

    /// The header its stream carried.
    pub fn header(&self) -> &SnapshotHeader {
        &self.file.header
    }

    /// Refuse the body for the first record staging found failing the
    /// loader's checks, once installing reaches that record's section, in
    /// the order the checks that need the writer would have met it.
    pub fn refuse(&mut self, section: usize) -> Result<(), DbError> {
        match self.file.refusal.take() {
            Some((at, refusal)) if at == section => Err(refusal),
            other => {
                self.file.refusal = other;
                Ok(())
            }
        }
    }

    /// Visit each row `sql` selects from the staged tables, on the input
    /// connection.
    pub fn each<P: sqlive::rusqlite::Params>(
        &self,
        sql: &str,
        params: P,
        visit: impl FnMut(&sqlive::rusqlite::Row<'_>) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        self.db.for_each(sql, params, visit)
    }

    /// One of the staging's tables.
    pub fn table(&self, name: &str) -> String {
        self.file.table(name)
    }

    /// Read back each staged loss in order, decoding it with `oracle`.
    pub fn losses(
        &self,
        oracle: &SnapshotMetadata<'_>,
        mut consume: impl FnMut(coven_format::loss::Loss) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        self.db.for_each(
            &format!(
                "SELECT record FROM {} ORDER BY table_name,key,position",
                self.table("losses")
            ),
            [],
            |row| match SnapshotRecord::decode_checked(&row.get::<_, Vec<u8>>(0)?, oracle)
                .map_err(MetadataFailure::snapshot)?
            {
                SnapshotRecord::Loss(loss) => consume(loss),
                _ => Err(invalid("staged losses hold another record")),
            },
        )
    }

    /// Read back each staged frame of the history sections in order, decoding
    /// it with `oracle`. Evidence comes authenticated.
    pub fn history(
        &mut self,
        oracle: &SnapshotMetadata<'_>,
        mut consume: impl FnMut(SnapshotRecord<Authenticated>) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        let records = self.table("records");
        let evidence = &mut self.file.evidence;
        self.db.for_each(
            &format!("SELECT section,record FROM {records} ORDER BY section,position"),
            [],
            |row| {
                if row.get::<_, i64>(0)? == section::EVIDENCE as i64 {
                    let prepared = evidence
                        .pop_front()
                        .ok_or_else(|| invalid("staged evidence was not prepared"))?;
                    return consume(SnapshotRecord::Evidence(prepared));
                }
                let record = SnapshotRecord::decode_checked(&row.get::<_, Vec<u8>>(1)?, oracle)
                    .map_err(MetadataFailure::snapshot)?;
                consume(
                    record.try_map_evidence(|_| {
                        Err(invalid("staged evidence is in another section"))
                    })?,
                )
            },
        )
    }
}

/// The staged files that a load reads, by their places in its reload, on the
/// input connection's transaction.
pub struct PreparedFiles<'a> {
    db: &'a StoreSql,
    files: Vec<Option<StagedFile>>,
}

impl<'a> PreparedFiles<'a> {
    /// The files that a reload names by their places in `files`.
    pub fn new(db: &'a StoreSql, files: Vec<StagedFile>) -> Self {
        Self { db, files: files.into_iter().map(Some).collect() }
    }

    /// The snapshot of `audience` that the files at `places`, in the
    /// announcement's order, are together. A load reads each file once.
    pub fn snapshot(
        &mut self,
        audience: Audience,
        places: impl Iterator<Item = usize>,
        layout: &SnapshotLayout,
    ) -> Result<PreparedSnapshot<'a>, DbError> {
        let files = places
            .map(|place| {
                self.files
                    .get_mut(place)
                    .and_then(Option::take)
                    .ok_or(DbError::Invariant { what: "a load reads each staging once" })
            })
            .collect::<Result<_, _>>()?;
        PreparedSnapshot::new(self.db, audience, files, layout)
    }
}

/// The staged files that are together one audience's snapshot.
///
/// A row's records are all in the file that lists it and reaches furthest: a
/// file lists each row that its slots could have changed, so no later file has
/// news of the row (`SnapshotFiles.load_is_state`). The records that other
/// files have of the row are deleted from their stagings, which costs in step
/// with the rows of the newer files and not with those of the whole one.
pub struct PreparedSnapshot<'a> {
    db: &'a StoreSql,
    audience: Audience,
    /// The file that reaches furthest comes first. Of those that reach equally
    /// far, the one that the announcement names first does.
    files: Vec<StagedFile>,
}

impl<'a> PreparedSnapshot<'a> {
    fn new(
        db: &'a StoreSql,
        audience: Audience,
        mut files: Vec<StagedFile>,
        layout: &SnapshotLayout,
    ) -> Result<Self, DbError> {
        if let Some(file) = files.iter().find(|file| file.header.id.audience != audience) {
            return Err(file.refused(invalid("snapshot file is of another audience")));
        }
        files.sort_by_key(|file| std::cmp::Reverse(file.header.through));
        let Some(furthest) = files.first() else {
            return Err(DbError::Invariant { what: "a stored snapshot has a file" });
        };
        // Every slot from the first one is in a file, going back from the
        // furthest: the next file reaches the lowest slot covered so far.
        let mut from = furthest.header.after;
        for file in &files {
            if file.header.through < from {
                break;
            }
            from = from.min(file.header.after);
        }
        if from != 0 {
            return Err(furthest.refused(invalid("snapshot's files leave out a slot")));
        }
        for (at, older) in files.iter().enumerate().skip(1) {
            for newer in &files[..at] {
                leave_to(db, older, newer, layout)?;
            }
        }
        Ok(Self { db, audience, files })
    }

    /// The audience whose snapshot it is.
    pub fn audience(&self) -> &Audience {
        &self.audience
    }

    /// Its files, the furthest first.
    pub fn files(&self) -> &[StagedFile] {
        &self.files
    }

    /// The last slot it covers.
    pub fn through(&self) -> u64 {
        self.files[0].header.through
    }

    /// Run `step` on each file, the furthest first. A failure names its file.
    pub fn each_file(
        &mut self,
        mut step: impl FnMut(&mut PreparedFile<'_>) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        for file in &mut self.files {
            step(&mut PreparedFile { db: self.db, file: &mut *file })
                .map_err(|error| file.refused(error))?;
        }
        Ok(())
    }

    /// The failure `error` of the records its files have together, which no
    /// one of them shows alone. It names the file that reaches furthest.
    pub fn refused(&self, error: DbError) -> DbError {
        self.files[0].refused(error)
    }

    /// The place among its files of the one that the records of the row `key`
    /// of the table named `table` are from.
    pub fn file_of(&self, table: &str, key: &[u8]) -> Result<usize, DbError> {
        // One file has the records of each row.
        for (at, file) in self.files.iter().enumerate().skip(1) {
            let listed = self.db.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE table_name=?1 AND key=?2)",
                    file.table("listed")
                ),
                params![table, key],
                |r| r.get(0),
            )?;
            if listed {
                return Ok(at);
            }
        }
        Ok(0)
    }
}

/// Delete `older`'s staged records of each row that `newer` lists.
fn leave_to(
    db: &StoreSql,
    older: &StagedFile,
    newer: &StagedFile,
    layout: &SnapshotLayout,
) -> Result<(), DbError> {
    let listed = newer.table("listed");
    for table in &layout.tables {
        db.execute(
            &format!(
                "DELETE FROM {} WHERE {} IN (SELECT key FROM {listed} WHERE table_name=?1)",
                table.staged(older.staging),
                table.column("key")
            ),
            [&table.table],
        )?;
    }
    for name in ["generations", "losses", "past", "creations", "listed"] {
        db.execute(
            &format!(
                "DELETE FROM {} WHERE (table_name,key) IN (SELECT table_name,key FROM {listed})",
                older.table(name)
            ),
            [],
        )?;
    }
    Ok(())
}
