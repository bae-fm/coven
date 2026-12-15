//! A staged snapshot's write evidence authenticated before installation, and
//! its staged tables read back without decoding the snapshot again.
use coven_database_base::snapshot_error::invalid;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::write_metadata::MetadataFailure;
use coven_database_base::DbError;
use coven_database_domains::history::authorship::Authorship;
use coven_database_domains::history::snapshot_metadata::SnapshotMetadata;
use coven_format::snapshot::{SnapshotHeader, SnapshotRecord};
use std::collections::VecDeque;

/// What a snapshot keeps of the writes its rows name.
pub struct PreparedEvidence {
    pub(crate) original: coven_format::authorship::WriteEvidence,
    pub(crate) verified: coven_database_domains::history::authorship::AuthenticatedEvidence,
}

/// A staged snapshot ready to install. Its evidence is authenticated, in
/// staged order; its other records stay on the input connection.
pub struct PreparedSnapshot<'a> {
    db: &'a StoreSql,
    staging: i64,
    header: SnapshotHeader,
    evidence: VecDeque<PreparedEvidence>,
    /// The first record staging found failing the loader's checks, and its
    /// section.
    refusal: Option<(usize, DbError)>,
}

/// Authenticate each staged write evidence of the staging `staging`, whose
/// stream carried `header`, once the snapshot's history is known (D7.5),
/// on the input transaction `db` has open. Staging checked every record but
/// this one, and found `refusal`.
pub fn prepare<'a>(
    db: &'a StoreSql,
    staging: i64,
    header: SnapshotHeader,
    refusal: Option<(usize, DbError)>,
    authorship: &dyn Authorship,
) -> Result<PreparedSnapshot<'a>, DbError> {
    let oracle = SnapshotMetadata::staged(db, staging);
    let mut evidence = VecDeque::new();
    db.for_each(
        &format!(
            "SELECT record FROM {} WHERE evidence=1 ORDER BY rowid",
            coven_database_domains::staging::snapshot_layout::staged_table_name(staging, "records")
        ),
        [],
        |row| {
            let record = SnapshotRecord::decode_checked(&row.get::<_, Vec<u8>>(0)?, &oracle)
                .map_err(MetadataFailure::snapshot)?;
            let SnapshotRecord::Evidence(original) = record else {
                return Err(invalid("staged evidence is another record"));
            };
            let verified = coven_database_domains::history::authorship::authenticate(
                authorship,
                &header.id.audience,
                &original,
            )?;
            evidence.push_back(PreparedEvidence { original, verified });
            Ok::<_, DbError>(())
        },
    )?;
    Ok(PreparedSnapshot { db, staging, header, evidence, refusal })
}

impl PreparedSnapshot<'_> {
    /// The staging its records are in.
    pub fn staging(&self) -> i64 {
        self.staging
    }

    /// The header its stream carried.
    pub fn header(&self) -> &SnapshotHeader {
        &self.header
    }

    /// Refuse the body for the first record staging found failing the
    /// loader's checks, once installing reaches that record's section, in
    /// the order the checks that need the writer would have met it.
    pub fn refuse(&mut self, section: usize) -> Result<(), DbError> {
        match self.refusal.take() {
            Some((at, refusal)) if at == section => Err(refusal),
            other => {
                self.refusal = other;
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
        coven_database_domains::staging::snapshot_layout::staged_table_name(self.staging, name)
    }

    /// Read back each staged frame of `sections` in order, decoding it with
    /// `oracle`. Evidence comes authenticated.
    pub fn frames(
        &mut self,
        sections: std::ops::RangeInclusive<usize>,
        oracle: &SnapshotMetadata<'_>,
        mut consume: impl FnMut(SnapshotRecord<PreparedEvidence>) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        let evidence = &mut self.evidence;
        self.db.for_each(
            &format!(
                "SELECT evidence,record FROM {} WHERE section BETWEEN ?1 AND ?2 ORDER BY rowid",
                coven_database_domains::staging::snapshot_layout::staged_table_name(
                    self.staging,
                    "records"
                )
            ),
            [*sections.start() as i64, *sections.end() as i64],
            |row| {
                if row.get::<_, bool>(0)? {
                    let prepared = evidence
                        .pop_front()
                        .ok_or_else(|| invalid("staged evidence was not prepared"))?;
                    return consume(SnapshotRecord::Evidence(prepared));
                }
                let record = SnapshotRecord::decode_checked(&row.get::<_, Vec<u8>>(1)?, oracle)
                    .map_err(MetadataFailure::snapshot)?;
                consume(record.try_map_evidence(|_| Err(invalid("staged evidence is unmarked")))?)
            },
        )
    }
}
