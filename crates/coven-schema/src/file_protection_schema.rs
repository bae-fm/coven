//! What protects each file (§17.2, §17.10): the files each synced row and lost
//! value references, the stored bytes each file record names, the files with a
//! record and no reference, and the files each queued write references, kept
//! until it is sent. A file has a reference while a row references it or a
//! frozen lost value of its record's audience names it.

/// The names of `_coven_lost_files` that are references (§17.2): those of a
/// file whose record is in the lost value's audience, as a reference names a
/// file in its own audience. Coven compares the two where it reads, since a
/// record can arrive after a lost value that names it.
pub(crate) const LOST_REFERENCES: &str =
    "CREATE VIEW _coven_lost_references(file,lost,table_name,key) AS
        SELECT n.file,l.id,l.table_name,l.key FROM _coven_lost_files AS n
        JOIN _coven_lost AS l ON l.id=n.lost
        JOIN coven_files AS f ON f.id=n.file AND f.audience=l.audience;";

macro_rules! coven_file_protection_tables {
    ($visit:ident) => {
        $visit!(_coven_row_file_refs, "
            CREATE TABLE _coven_row_file_refs (
                device BLOB NOT NULL CHECK(length(device)=8),
                object BLOB NOT NULL CHECK(length(object)=16),
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                PRIMARY KEY(device,object,table_name,key)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_row_file_refs_row ON _coven_row_file_refs(table_name,key);
        ");
        // Each stored file's record as the cache keys its bytes, kept with
        // the record (§17.8): what coven's pins and transfer views join a
        // file by. Records over the same stored bytes share an object path.
        $visit!(_coven_stored_files, "
            CREATE TABLE _coven_stored_files (
                file TEXT PRIMARY KEY NOT NULL,
                namespace TEXT NOT NULL,
                device BLOB NOT NULL CHECK(length(device)=8),
                object BLOB NOT NULL CHECK(length(object)=16),
                object_path TEXT NOT NULL,
                hash BLOB NOT NULL CHECK(length(hash)=32)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_stored_files_object ON _coven_stored_files(device,object);
            CREATE INDEX _coven_stored_files_object_path ON _coven_stored_files(namespace,object_path);
        ");
        // The references of this device's rows to files (§17.2): a synced
        // row's merged cell, in any audience and whether or not removal rules
        // took the row out, or a live lost value of the row. They follow a
        // migration's renames.
        $visit!(_coven_file_references, "
            CREATE TABLE _coven_file_references (
                file TEXT NOT NULL,
                table_name TEXT NOT NULL,
                key BLOB NOT NULL,
                column_name TEXT NOT NULL,
                PRIMARY KEY(file,table_name,key,column_name)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_file_references_row ON _coven_file_references(table_name,key);
        ");
        // The files each frozen lost value names (§17.2, §18.7): those whose
        // ids are among its values, whatever its columns are called now.
        // Written and deleted with the lost value.
        $visit!(_coven_lost_files, "
            CREATE TABLE _coven_lost_files (
                file TEXT NOT NULL,
                lost INTEGER NOT NULL REFERENCES _coven_lost(id),
                PRIMARY KEY(file,lost)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_lost_files_lost ON _coven_lost_files(lost);
        ");
        // Files with a record here and no reference (§17.2): those whose last
        // reference went and those whose record arrived with none, as slots,
        // loads and migrations leave them. Each stays until a write of this
        // device deletes the record, once its audience takes one, or the file
        // is referenced again or its record goes.
        $visit!(_coven_unreferenced_files, "
            CREATE TABLE _coven_unreferenced_files (
                file TEXT PRIMARY KEY NOT NULL
            ) STRICT, WITHOUT ROWID;
        ");
        $visit!(_coven_queued_file_refs, "
            CREATE TABLE _coven_queued_file_refs (
                device BLOB NOT NULL CHECK(length(device)=8),
                object BLOB NOT NULL CHECK(length(object)=16),
                writer BLOB NOT NULL CHECK(length(writer)=8),
                number BLOB NOT NULL CHECK(length(number)=8),
                PRIMARY KEY(device,object,writer,number),
                FOREIGN KEY(writer,number) REFERENCES _coven_uploads(device,number) ON DELETE CASCADE
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_queued_file_refs_write ON _coven_queued_file_refs(writer,number);
        ");
        // Each file whose record a change took off this device's bytes,
        // in the record's audience, while a reset may still undo the change
        // (§17.11): this device's write that made it, by number, until the
        // write leaves the queue, then the slot it applied at or before.
        // The file's bytes here stay until the audience's reset bound
        // reaches that slot; `past` marks a change it has reached, whose
        // bytes the transaction's end settles.
        $visit!(_coven_undoable_files, "
            CREATE TABLE _coven_undoable_files (
                file TEXT PRIMARY KEY NOT NULL,
                audience TEXT NOT NULL,
                number BLOB CHECK(number IS NULL OR length(number)=8),
                slot BLOB CHECK(slot IS NULL OR length(slot)=8),
                past INTEGER NOT NULL DEFAULT 0 CHECK(past IN (0,1)),
                CHECK((number IS NULL)!=(slot IS NULL)),
                CHECK(past=0 OR slot IS NOT NULL)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_undoable_files_audience ON _coven_undoable_files(audience,slot);
            CREATE INDEX _coven_undoable_files_number ON _coven_undoable_files(number)
                WHERE number IS NOT NULL;
            CREATE INDEX _coven_undoable_files_past ON _coven_undoable_files(file) WHERE past=1;
        ");
        // The lowest coverage a later reset of each audience may name: the
        // highest coverage announced for it and the slot of its last raise
        // or reset (§16.3, §17.11). It only rises.
        $visit!(_coven_reset_bounds, "
            CREATE TABLE _coven_reset_bounds (
                audience TEXT PRIMARY KEY NOT NULL,
                slot BLOB NOT NULL CHECK(length(slot)=8)
            ) STRICT, WITHOUT ROWID;
        ");
    };
}
