//! The files waiting in this device's upload queue (§4, api.md E4), kept as
//! a table so the app's local triggers can follow them (§9.4), as they
//! follow `coven_pins`.
//!
//! A file is queued while an upload will switch it to the cloud, as
//! `coven_uploads` lists it. Coven's triggers on the uploads' files insert a
//! file's entry as it is queued and delete it as its upload ends, in the same
//! statement. Its place is its upload's, which files sharing one upload share.
//!
//! `stored` says whether storage has the upload's bytes. A file waits in the
//! queue with its bytes stored while other uploads of its move still send.
//! A trigger on the uploads sets it for each file of an upload as the bytes
//! are stored, and the trigger that queues a file copies it from the upload,
//! since a file can join an upload whose bytes are stored already.

/// The table of queued files, which the app's triggers may follow.
pub const UPLOAD_QUEUE: &str = "coven_upload_queue";

/// The table and its index, as every store holds them. The index holds each
/// entry whole, so a read of the queue in order reads the index alone.
pub(crate) const TABLE: &str = "CREATE TABLE coven_upload_queue (
        file TEXT PRIMARY KEY NOT NULL,
        position INTEGER NOT NULL,
        stored INTEGER NOT NULL CHECK(stored IN (0,1))
    ) STRICT, WITHOUT ROWID;
    CREATE INDEX _coven_upload_queue_position ON coven_upload_queue(position,stored);";

/// The triggers keeping the table to the uploads' files and their state, and
/// listing each upload's file among the transfers (`file_downloads_schema.rs`).
pub(crate) const TRIGGERS: &str =
    "CREATE TRIGGER _coven_upload_queue_queued AFTER INSERT ON _coven_upload_files BEGIN
        INSERT INTO coven_upload_queue(file,position,stored)
        VALUES(NEW.file,NEW.upload,
            (SELECT stored FROM _coven_file_uploads WHERE id=NEW.upload));
    END;
    CREATE TRIGGER _coven_upload_queue_stored AFTER UPDATE OF stored ON _coven_file_uploads BEGIN
        UPDATE coven_upload_queue SET stored=NEW.stored
        WHERE file IN (SELECT file FROM _coven_upload_files WHERE upload=NEW.id);
    END;
    CREATE TRIGGER _coven_upload_queue_ended AFTER DELETE ON _coven_upload_files BEGIN
        DELETE FROM coven_upload_queue WHERE file=OLD.file;
    END;
    CREATE TRIGGER _coven_upload_transfers_begun AFTER INSERT ON _coven_upload_files
    WHEN NOT EXISTS(SELECT 1 FROM _coven_upload_files WHERE file!=NEW.file) BEGIN
        DELETE FROM _coven_transfers WHERE kind='upload' AND name!=NEW.file;
    END;
    CREATE TRIGGER _coven_upload_transfers_queued AFTER INSERT ON _coven_upload_files BEGIN
        INSERT INTO _coven_transfers(kind,name) VALUES('upload',NEW.file)
        ON CONFLICT(kind,name) DO UPDATE SET finished=0;
    END;";
