//! Moves of this device's files to the cloud (§17.3): the files one write
//! stages for the cloud, or the files the app moves. Each upload belongs to
//! one move. No file of a move switches to the cloud until every one of its
//! uploads is stored; then one write switches them all. A move that fails
//! or is cancelled switches none. Each moving or failed move lists its
//! files, for the app to see in `coven_moves`.

use crate::sqlite::StoreSql;
use crate::DbError;
use coven_foundation::id_source::FileId;

/// One move's identity on this device, never reused (§17.3, E3).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct MoveId(pub i64);

/// A move id bound and read as an SQL integer, as `coven_uploads.move`
/// and `coven_pending.move` hold it for the app's `cancel_move` (E4).
impl sqlive::rusqlite::ToSql for MoveId {
    fn to_sql(&self) -> sqlive::rusqlite::Result<sqlive::rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.0.into())
    }
}

impl sqlive::rusqlite::types::FromSql for MoveId {
    fn column_result(
        value: sqlive::rusqlite::types::ValueRef<'_>,
    ) -> sqlive::rusqlite::types::FromSqlResult<Self> {
        i64::column_result(value).map(Self)
    }
}

/// Where a move stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveState {
    /// Its uploads are queued; none of its files has switched.
    Moving,
    /// A user's original changed before its upload: none of its files
    /// switched or waits for an upload, and its record says which original
    /// and its list which files, until the app cancels it.
    Failed,
    /// The app cancelled it: none of its files switched, and it lists none.
    Cancelled,
    /// Its files switched to the cloud together, and it lists none.
    Finished,
}

impl MoveState {
    /// The state as `_coven_moves.state` holds it.
    pub fn text(self) -> &'static str {
        match self {
            Self::Moving => "moving",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Finished => "finished",
        }
    }
}

/// Record a new move, moving.
pub fn create(db: &StoreSql) -> Result<MoveId, DbError> {
    Ok(db.query_row("INSERT INTO _coven_moves(state) VALUES('moving') RETURNING id", [], |r| {
        r.get(0)
    })?)
}

/// The move's state, or `None` for a move this device never made.
pub fn state(db: &StoreSql, id: MoveId) -> Result<Option<MoveState>, DbError> {
    db.query("SELECT state FROM _coven_moves WHERE id=?1", [id], |r| r.get::<_, String>(0))?
        .pop()
        .map(|state| match state.as_str() {
            "moving" => Ok(MoveState::Moving),
            "failed" => Ok(MoveState::Failed),
            "cancelled" => Ok(MoveState::Cancelled),
            "finished" => Ok(MoveState::Finished),
            _ => Err(DbError::DamagedDatabase),
        })
        .transpose()
}

/// Whether the move is a bound file's (§17.4): its upload holds a write
/// until the file is stored, so the app can't cancel it.
pub fn bound(db: &StoreSql, id: MoveId) -> Result<bool, DbError> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_file_uploads WHERE move=?1 AND holds IS NOT NULL)",
        [id],
        |r| r.get(0),
    )?)
}

/// The move an upload belongs to.
pub fn of_upload(db: &StoreSql, upload: i64) -> Result<MoveId, DbError> {
    db.query_row("SELECT move FROM _coven_file_uploads WHERE id=?1", [upload], |r| r.get(0))
        .map_err(|error| match error {
            sqlive::Error::Sqlite(sqlive::rusqlite::Error::QueryReturnedNoRows) => {
                DbError::Invariant { what: "a queued upload belongs to a move" }
            }
            error => DbError::from(error),
        })
}

/// The move that lists `file`, moving or failed, if any: a file is in at
/// most one move (§17.3).
pub fn of_file(db: &StoreSql, file: FileId) -> Result<Option<MoveId>, DbError> {
    Ok(db.query("SELECT move FROM _coven_move_files WHERE file=?1", [file], |r| r.get(0))?.pop())
}

/// List each file as one of its move's, as the uploads of the moves come to
/// store them (§17.3), as one statement for each chunk.
pub fn list_all(db: &StoreSql, files: &[(MoveId, FileId)]) -> Result<(), DbError> {
    let rows: Vec<_> = files
        .iter()
        .map(|(id, file)| {
            Ok(vec![crate::insert_rows::value(id)?, crate::insert_rows::value(file)?])
        })
        .collect::<Result<_, DbError>>()?;
    crate::insert_rows::insert_rows(
        db,
        2,
        &rows,
        |values| format!("INSERT INTO _coven_move_files(move,file) VALUES{values}"),
        |_| Ok(()),
    )?;
    Ok(())
}

/// The new file `to` over `from`'s bytes, now waiting for the upload `from`
/// waits for, joins that upload's move (§17.2, §17.3).
pub fn join(db: &StoreSql, from: FileId, to: FileId) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_move_files(move,file)
         SELECT u.move,?2 FROM _coven_upload_files AS l
         JOIN _coven_file_uploads AS u ON u.id=l.upload WHERE l.file=?1",
        sqlive::rusqlite::params![from, to],
    )?;
    Ok(())
}

/// `file`'s record is gone from this device: no move lists it.
pub fn forget(db: &StoreSql, file: FileId) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_move_files WHERE file=?1", [file])?;
    Ok(())
}

/// Move `id` now stands at `state`. A switch or a cancel ends its list with
/// it; a failure keeps the list, for the app to cancel (§17.3).
pub fn set(db: &StoreSql, id: MoveId, state: MoveState) -> Result<(), DbError> {
    match state {
        MoveState::Cancelled | MoveState::Finished => {
            db.execute("DELETE FROM _coven_move_files WHERE move=?1", [id])?;
        }
        MoveState::Moving | MoveState::Failed => {}
    }
    db.execute(
        "UPDATE _coven_moves SET state=?2 WHERE id=?1",
        sqlive::rusqlite::params![id, state.text()],
    )?;
    Ok(())
}

/// The moves that list files: each moving one, and each failed one that the
/// app hasn't cancelled.
pub fn unended(db: &StoreSql) -> Result<Vec<MoveId>, DbError> {
    Ok(db.query(
        "SELECT id FROM _coven_moves WHERE state IN ('moving','failed') ORDER BY id",
        [],
        |r| r.get(0),
    )?)
}

/// The moving moves none of whose uploads that still store a file waits to
/// be stored, each with those uploads: what one write switches now. A move
/// whose files all dropped out has none.
pub fn complete(db: &StoreSql) -> Result<Vec<(MoveId, Vec<i64>)>, DbError> {
    let moves = db.query(
        "SELECT m.id FROM _coven_moves AS m WHERE m.state='moving'
         AND NOT EXISTS(SELECT 1 FROM _coven_file_uploads AS u
             WHERE u.move=m.id AND u.stored=0
             AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id))",
        [],
        |r| r.get(0),
    )?;
    moves
        .into_iter()
        .map(|id| {
            let uploads = db.query(
                "SELECT u.id FROM _coven_file_uploads AS u WHERE u.move=?1
                 AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id)
                 ORDER BY u.id",
                [id],
                |r| r.get(0),
            )?;
            Ok((id, uploads))
        })
        .collect()
}

/// A move ended with its files switched: whatever its record said ends.
pub fn finish(db: &StoreSql, id: MoveId) -> Result<(), DbError> {
    set(db, id, MoveState::Finished)?;
    crate::pending::clear_move(db, id)
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_moves(id,state)
           SELECT i,CASE i%4 WHEN 0 THEN 'moving' WHEN 1 THEN 'failed' WHEN 2 THEN 'cancelled' ELSE 'finished' END FROM fixture;
         INSERT INTO _coven_move_files(move,file)
           SELECT m.id,'file_' || (2*m.id+c.k) FROM _coven_moves AS m,(SELECT 0 AS k UNION ALL SELECT 1) AS c
           WHERE m.state IN ('moving','failed');",
    )
    .unwrap();
}

/// Record move `id` as still moving.
#[cfg(any(test, feature = "test-utils"))]
pub fn moving(db: &StoreSql, id: i64) {
    db.execute("INSERT INTO _coven_moves(id,state) VALUES(?1,'moving')", [id]).unwrap();
}

/// The scans this module's statements may make, with their reasons, for the
/// plan audit (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, _sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
        ("file_moves.rs", "INSERT INTO _coven_move_files(move,file) VALUES{values}", "2-ROW") => {
            Some("the listed files' rows are the statement's own values")
        }
        (
            "file_moves.rs",
            "SELECT id FROM _coven_moves WHERE state IN ('moving','failed') ORDER BY id",
            "_coven_moves",
        ) => Some("a store's setup ends its moves once"),
        _ => None,
    }
}
