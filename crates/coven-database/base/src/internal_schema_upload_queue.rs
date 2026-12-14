//! Tests of the table of queued files (`coven_upload_queue`) and its triggers, whose SQL is in
//! coven-schema.

/// Queue one upload for each row of `tracks`, in the move 1, inside the
/// caller's transaction.
#[cfg(any(test, feature = "test-utils"))]
pub fn queue_tracks(db: &crate::sqlite::StoreSql) {
    db.batch(
        "INSERT INTO _coven_file_uploads(id,location,device,object,size,hash,copy,move,queued_at)
           SELECT rowid,'upload ' || rowid,zeroblob(8),unhex(printf('%032x',rowid)),bytes,
                  zeroblob(32),'copy ' || rowid,1,zeroblob(13) FROM tracks;
         INSERT INTO _coven_upload_files(file,upload) SELECT file,rowid FROM tracks;",
    )
    .unwrap();
}
