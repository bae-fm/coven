//! What coven keeps of each download the app asked for, beside its row of
//! `coven_downloads` (`downloads.rs`): its files, the app's pause, and how
//! much of the work since the transfers were last idle is done (§17.8).

macro_rules! coven_file_downloads_tables {
    ($visit:ident) => {
        // Each file of a download, in the order the app named them, with its
        // size, which outlasts the file's record. `path` is where a move
        // writes it below the picked folder, as a JSON array of names.
        $visit!(
            _coven_download_files,
            "
            CREATE TABLE _coven_download_files (
                download INTEGER NOT NULL REFERENCES coven_downloads(id) ON DELETE CASCADE,
                number INTEGER NOT NULL,
                file TEXT NOT NULL,
                path TEXT,
                size INTEGER NOT NULL CHECK(size>=0),
                PRIMARY KEY(download,number),
                UNIQUE(download,file)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_download_files_file ON _coven_download_files(file);
        "
        );
        // Present while the app has paused downloads.
        $visit!(
            _coven_download_pause,
            "
            CREATE TABLE _coven_download_pause (
                paused INTEGER PRIMARY KEY CHECK(paused=1)
            ) STRICT;
        "
        );
        // Each transfer asked for since transfers of its kind were last
        // idle, and whether it finished: an upload by its file, a pin or a
        // move by its download's name. The rows outlast their queue, and the
        // write that asks for a transfer while its kind is idle deletes the
        // kind's earlier ones.
        $visit!(
            _coven_transfers,
            "
            CREATE TABLE _coven_transfers (
                kind TEXT NOT NULL CHECK(kind IN ('upload','pin','move')),
                name TEXT NOT NULL,
                finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1)),
                PRIMARY KEY(kind,name)
            ) STRICT, WITHOUT ROWID;
        "
        );
    };
}
