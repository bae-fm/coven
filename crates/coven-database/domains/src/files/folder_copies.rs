//! The copies one call writes into the person's folder (§17.3): the paths a
//! call reserves, its downloads, and the records of the copies.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_foundation::id_source::FileId;
use coven_foundation::locks::lock_unpoisoned;
use sqlive::rusqlite::params;
use sqlive::{HostTables, SqlValue};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// One copy a call to make files device-only writes (§17.3): its path, the
/// temporary name in the same folder its bytes are written under, and the
/// folders the call makes on its path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FolderCopy {
    /// The file whose bytes the copy holds.
    pub file: FileId,
    /// Where the copy goes.
    pub path: PathBuf,
    /// The name its bytes are written under until they are whole and synced.
    pub temporary: PathBuf,
    /// The folders the call makes that hold it, outermost first.
    pub folders: Vec<PathBuf>,
}

/// A path as the host tables of copies key it.
fn path_key(path: &str) -> SqlValue {
    SqlValue::Text(path.as_bytes().to_vec())
}

/// One active download to a device-only copy, which `_coven_copy_downloads`
/// lists. Dropping it clears the row, including when preparing the copy
/// fails or is cancelled.
pub struct CopyDownload {
    tables: HostTables,
    path: String,
}

impl CopyDownload {
    /// List `path` as downloading.
    pub fn start(tables: HostTables, path: String) -> Result<Self, DbError> {
        let listed = tables.change(|rows| rows.put("_coven_copy_downloads", vec![path_key(&path)]));
        if listed {
            return Err(DbError::Invariant { what: "only one download writes a reserved copy" });
        }
        Ok(Self { tables, path })
    }
}

impl Drop for CopyDownload {
    fn drop(&mut self) {
        self.tables.change(|rows| rows.delete("_coven_copy_downloads", &[path_key(&self.path)]));
    }
}

/// A reservation still held for a switch, or held only while a disk step
/// finishes after the call has been dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CopyReservationState {
    /// The call can still switch its copy.
    Held,
    /// The call was dropped.
    Abandoned,
}

/// The call reserving one path, and whether it can still switch its copy.
#[derive(Clone)]
pub struct ReservedCopy {
    /// Which reservation this is.
    pub reservation: Arc<()>,
    /// Whether the call can still switch its copy.
    pub state: CopyReservationState,
}

impl ReservedCopy {
    /// Whether this is the reservation that `paths` names.
    pub fn belongs_to(&self, paths: &CopyPaths) -> bool {
        Arc::ptr_eq(&self.reservation, &paths.reservation)
    }

    /// Whether the call can still switch its copy.
    pub fn held(&self) -> bool {
        self.state == CopyReservationState::Held
    }
}

/// The paths one call reserved, with the identity of that reservation.
pub struct CopyPaths {
    /// Which reservation this is.
    pub reservation: Arc<()>,
    /// The paths reserved.
    pub paths: Vec<String>,
}

impl CopyPaths {
    /// These paths, leaving this reservation empty.
    pub fn take(&mut self) -> Self {
        Self { reservation: self.reservation.clone(), paths: std::mem::take(&mut self.paths) }
    }

    /// The reservation of `path` in `copies`, if it is this one.
    pub fn owned_copy<'a>(
        &self,
        copies: &'a mut BTreeMap<String, ReservedCopy>,
        path: &str,
    ) -> Option<&'a mut ReservedCopy> {
        match copies.get_mut(path) {
            Some(copy) => {
                if copy.belongs_to(self) {
                    return Some(copy);
                }
                tracing::warn!(
                    %path,
                    reservation = ?Arc::as_ptr(&self.reservation),
                    current = ?Arc::as_ptr(&copy.reservation),
                    "A different reservation owns the copy path",
                );
                None
            }
            None => {
                tracing::warn!(
                    %path,
                    reservation = ?Arc::as_ptr(&self.reservation),
                    "The copy path has no reservation",
                );
                None
            }
        }
    }
}

/// The paths of copies calls reserve, and which calls can still switch them.
/// `_coven_reserved_copies` lists each path whose call can, changed in the
/// same step as the reservations. Clones share them.
#[derive(Clone)]
pub struct ReservedCopies {
    /// Each reserved path's reservation.
    paths: Arc<Mutex<BTreeMap<String, ReservedCopy>>>,
    /// The host tables that list the paths.
    tables: HostTables,
}

impl ReservedCopies {
    /// No path reserved yet.
    pub fn new(tables: HostTables) -> Self {
        Self { paths: Arc::default(), tables }
    }

    /// The reservations as they stand now, which none changes while `read`
    /// runs.
    pub fn with<R>(&self, read: impl FnOnce(&BTreeMap<String, ReservedCopy>) -> R) -> R {
        read(&lock_unpoisoned(&self.paths))
    }

    /// Change the reservations of `touched` paths with `change`, and list
    /// each of those paths in the table exactly while its call can switch
    /// its copy. A live query sees every change in the batch at the same
    /// snapshot.
    pub fn change<'a>(
        &self,
        touched: impl IntoIterator<Item = &'a String>,
        change: impl FnOnce(&mut BTreeMap<String, ReservedCopy>),
    ) {
        self.tables.change(|rows| {
            let mut paths = lock_unpoisoned(&self.paths);
            change(&mut paths);
            for path in touched {
                if paths.get(path).is_some_and(ReservedCopy::held) {
                    rows.put("_coven_reserved_copies", vec![path_key(path)]);
                } else {
                    rows.delete("_coven_reserved_copies", &[path_key(path)]);
                }
            }
        });
    }
}

/// Release the copies that one dropped call or one write held.
pub fn release_reservations(reserved: &ReservedCopies, reservations: &[CopyPaths]) {
    if reservations.iter().all(|reservation| reservation.paths.is_empty()) {
        return;
    }
    let touched = reservations.iter().flat_map(|reservation| &reservation.paths);
    reserved.change(touched, |copies| {
        for reservation in reservations {
            for path in &reservation.paths {
                if reservation.owned_copy(copies, path).is_some() {
                    copies.remove(path);
                }
            }
        }
    });
}

/// The copies one call is writing, kept out of removals until the last of
/// its reservation and the steps it runs drops.
pub struct CopyNames {
    reserved: ReservedCopies,
    /// Until a write takes them to release once it has decided.
    paths: Mutex<CopyPaths>,
}

impl CopyNames {
    /// Whether `copies` still reserves every one of these paths for this call.
    pub fn held_in(&self, copies: &BTreeMap<String, ReservedCopy>) -> bool {
        let paths = lock_unpoisoned(&self.paths);
        paths
            .paths
            .iter()
            .all(|path| copies.get(path).is_some_and(|copy| copy.belongs_to(&paths) && copy.held()))
    }

    /// These paths, for the write that switches their copies, which releases
    /// them from here.
    pub fn take_paths(&self) -> CopyPaths {
        lock_unpoisoned(&self.paths).take()
    }

    /// The paths, as the store reserving them records them.
    pub fn paths(&self) -> Vec<String> {
        lock_unpoisoned(&self.paths).paths.clone()
    }

    /// Reserve `paths` for one call.
    pub fn new(reserved: ReservedCopies, paths: Vec<String>) -> Self {
        let reservation = Arc::new(());
        let copy =
            ReservedCopy { reservation: reservation.clone(), state: CopyReservationState::Held };
        reserved.change(&paths, |copies| {
            copies.extend(paths.iter().cloned().map(|path| (path, copy.clone())));
        });
        Self { reserved, paths: Mutex::new(CopyPaths { reservation, paths }) }
    }

    /// Mark the call's paths as no longer able to switch.
    pub fn abandon(&self) {
        let paths = lock_unpoisoned(&self.paths);
        if paths.paths.is_empty() {
            return;
        }
        self.reserved.change(&paths.paths, |copies| {
            for path in &paths.paths {
                if let Some(copy) = paths.owned_copy(copies, path) {
                    copy.state = CopyReservationState::Abandoned;
                }
            }
        });
    }
}

impl Drop for CopyNames {
    fn drop(&mut self) {
        let reservation = lock_unpoisoned(&self.paths);
        release_reservations(&self.reserved, std::slice::from_ref(&*reservation));
    }
}

/// The call's copy at `path` is placed and its file switched to it: the
/// copy is an original this device records (§17.3).
pub fn keep(db: &StoreSql, path: &str) -> Result<(), DbError> {
    db.execute("UPDATE _coven_copies SET state='kept' WHERE path=?1", [path])?;
    Ok(())
}

/// The kept copy at the original's `path` lost its switch to another
/// device's, unless another of this device's files is recorded there: it is
/// recorded for removal (Appendix C.3).
pub fn lose(db: &StoreSql, path: &[u8], file: FileId) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_copies SET state='lost' WHERE path=CAST(?1 AS TEXT) AND state='kept'
         AND NOT EXISTS(SELECT 1 FROM _coven_user_files WHERE path=?1 AND file!=?2)",
        params![path, file],
    )?;
    Ok(())
}

/// The copy at `path`, recorded as `state`, is removed; its folder links go
/// with it.
pub fn forget(db: &StoreSql, path: &str, state: &str) -> Result<(), DbError> {
    db.execute("DELETE FROM _coven_copies WHERE path=?1 AND state=?2", (path, state))?;
    Ok(())
}

/// A path as coven records it: valid Unicode, as planning a copy checks.
pub fn text(path: &Path) -> Result<&str, DbError> {
    path.to_str().ok_or(DbError::Invariant { what: "a copy's path is valid Unicode" })
}
