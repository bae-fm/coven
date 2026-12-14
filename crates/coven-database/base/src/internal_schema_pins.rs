//! Tests of the table of pinned files (`coven_pins`), its source view and its triggers, whose SQL
//! is in coven-schema.

/// An app's local trigger on `coven_pins` that would delete coven's cache.
#[cfg(any(test, feature = "test-utils"))]
pub const TRIGGER_DELETING_THE_CACHE: &str =
    "CREATE TRIGGER forget AFTER UPDATE ON coven_pins BEGIN DELETE FROM _coven_cache; END";

/// Store a file for each of the rows of `release_files`.
#[cfg(any(test, feature = "test-utils"))]
pub fn store_release_files(db: &crate::sqlite::StoreSql) {
    db.batch(
        "INSERT INTO _coven_stored_files(file,namespace,device,object,object_path,hash)
           SELECT file, 'files', x'0000000000000001', randomblob(16),
                  'cache ' || id, zeroblob(32) FROM release_files",
    )
    .unwrap();
}

/// Keep a pinned copy of each stored file but the first of every tenth
/// release of twelve files.
#[cfg(any(test, feature = "test-utils"))]
pub fn pin_releases(db: &crate::sqlite::StoreSql) {
    db.batch(
        "BEGIN;
         INSERT INTO _coven_cache(namespace,object_path,chunk,path,size,last_read,checked_hash)
           SELECT f.namespace, f.object_path, -2, f.object_path, 1, 1, f.hash FROM _coven_stored_files AS f
           WHERE CAST(substr(f.object_path,8) AS INTEGER)%120<>1;
         COMMIT;",
    )
    .unwrap();
}
