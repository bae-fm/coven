//! The app's triggers that coven's own statements fire: those on the tables
//! they may follow, `coven_files`, `coven_pins`, `coven_pin_requests`,
//! `coven_moves`, `coven_upload_queue`, `coven_downloads` and
//! `coven_pending`, and those on the app's tables as coven applies writes
//! (§9.4). The authorizer judges what each writes, reads and calls as it would
//! in an app statement, and a refusal names the trigger.

use super::StoreSql;
use crate::DbError;

/// Each change coven makes to a file's record: making it, switching where
/// its file is, and deleting it.
pub const FILE_CHANGES: [&str; 3] = [
    "INSERT INTO coven_files(id,audience,size,hash,coordinates,namespace) VALUES('','',0,NULL,'','')",
    "UPDATE coven_files SET coordinates=coordinates,hash=hash",
    "DELETE FROM coven_files",
];

/// Each change coven's own triggers make to the tables they keep for the app:
/// its pins, pin requests, moves, upload queue and pending records, and each
/// change its statements make to the downloads the app asked for.
pub const KEPT_CHANGES: [&str; 18] = [
    "INSERT INTO coven_pins(file) VALUES('')",
    "UPDATE coven_pins SET file=file",
    "DELETE FROM coven_pins",
    "INSERT INTO coven_pin_requests(file) VALUES('')",
    "UPDATE coven_pin_requests SET file=file",
    "DELETE FROM coven_pin_requests",
    "INSERT INTO coven_moves(move,state,file) VALUES(0,'moving','')",
    "UPDATE coven_moves SET state=state",
    "DELETE FROM coven_moves",
    "INSERT INTO coven_upload_queue(file,position,stored) VALUES('',0,0)",
    "UPDATE coven_upload_queue SET file=file,stored=stored",
    "DELETE FROM coven_upload_queue",
    "INSERT INTO coven_downloads(name,kind,position,state) VALUES('','pin',0,'queued')",
    "UPDATE coven_downloads SET state=state,file=file,unanswered=unanswered",
    "DELETE FROM coven_downloads",
    "INSERT INTO coven_pending(record,file,position,cause,move,operation,subject_kind,reason_kind,original_path) VALUES(x'',NULL,0,NULL,NULL,NULL,NULL,NULL,NULL)",
    "UPDATE coven_pending SET record=record,cause=cause,move=move,operation=operation,subject_kind=subject_kind,reason_kind=reason_kind,original_path=original_path",
    "DELETE FROM coven_pending",
];

/// Refuse the app's triggers on the tables they may follow that do what
/// app SQL may not: write coven's tables, read them other than through
/// its views, or call what only those views may, and that write synced
/// tables, since a pin, a move, a queued file, a download, a pending record and what a
/// trigger keeps of a file's record are this device's alone.
/// Coven changes these tables in its own statements, and as it applies
/// merged rows of `coven_files`; the authorizer judges the app's
/// triggers alike in both. Preparing each change, without running it,
/// compiles every trigger it would fire, and those they fire in turn.
pub fn check_followed_triggers(sql: &StoreSql) -> Result<(), DbError> {
    for change in FILE_CHANGES.iter().chain(&KEPT_CHANGES) {
        sql.prepare_host(change)?;
    }
    Ok(())
}
