//! The cache's entries of stored bytes, each namespace's budget and the cached
//! bytes it holds, and the cache ranges being written with no writer held
//! (§17.8, Appendix C.3).

macro_rules! coven_cache_tables {
    ($visit:ident) => {
        // Recorded bytes are removed once the writer is free, with no check
        // of their own: its triggers record a removal only for a path no row
        // names, and let no row name a path recorded for removal (Appendix C.3).
        $visit!(_coven_cache, "
            CREATE TABLE _coven_cache (
                namespace TEXT NOT NULL,
                object_path TEXT NOT NULL,
                chunk INTEGER NOT NULL CHECK(chunk>={CACHE_COMPLETE_FILE}),
                chunks INTEGER NOT NULL DEFAULT 1 CHECK(chunks>=1) CHECK(chunk>=0 OR chunks=1),
                path TEXT NOT NULL UNIQUE,
                size INTEGER NOT NULL CHECK(size>=0),
                last_read INTEGER NOT NULL,
                checked_hash BLOB CHECK((chunk={CACHE_COMPLETE_FILE})=(checked_hash IS NOT NULL)) CHECK(checked_hash IS NULL OR length(checked_hash)=32),
                PRIMARY KEY(namespace,object_path,chunk)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX _coven_cache_lru ON _coven_cache(namespace,last_read) WHERE chunk>{CACHE_COMPLETE_FILE};
            CREATE INDEX _coven_cache_recency ON _coven_cache(last_read);
            CREATE TRIGGER _coven_cache_unremoved BEFORE INSERT ON _coven_cache BEGIN
                SELECT RAISE(ABORT,'a file recorded for removal is named by a row')
                WHERE EXISTS(SELECT 1 FROM _coven_file_removals WHERE path=NEW.path);
            END;
        ");
        // Each row holds a declared namespace's budget in bytes and the bytes
        // its cache records hold, which the triggers below update with the
        // records, so a budget check needs no sum: `cached` is the bytes of
        // the chunks and headers, which the budget counts, and `pinned` the
        // bytes of the whole copies, which are the pinned files and which it
        // doesn't. Cache records live only in
        // declared namespaces (FileRef validation). The app's SQL reads
        // them through `coven_cache_bytes` (`internal_schema_views.rs`).
        $visit!(_coven_cache_budgets, "
            CREATE TABLE _coven_cache_budgets (
                namespace TEXT PRIMARY KEY NOT NULL,
                budget INTEGER NOT NULL CHECK(budget>=0),
                cached INTEGER NOT NULL DEFAULT 0 CHECK(cached>=0),
                pinned INTEGER NOT NULL DEFAULT 0 CHECK(pinned>=0)
            ) STRICT, WITHOUT ROWID;
            CREATE TRIGGER _coven_cache_added AFTER INSERT ON _coven_cache BEGIN
                UPDATE _coven_cache_budgets SET
                    cached=cached+CASE WHEN NEW.chunk>{CACHE_COMPLETE_FILE} THEN NEW.size ELSE 0 END,
                    pinned=pinned+CASE WHEN NEW.chunk={CACHE_COMPLETE_FILE} THEN NEW.size ELSE 0 END
                WHERE namespace=NEW.namespace;
            END;
            CREATE TRIGGER _coven_cache_removed AFTER DELETE ON _coven_cache BEGIN
                UPDATE _coven_cache_budgets SET
                    cached=cached-CASE WHEN OLD.chunk>{CACHE_COMPLETE_FILE} THEN OLD.size ELSE 0 END,
                    pinned=pinned-CASE WHEN OLD.chunk={CACHE_COMPLETE_FILE} THEN OLD.size ELSE 0 END
                WHERE namespace=OLD.namespace;
            END;
        ");
        // A pin's download that stopped, kept apart from the cache: the first
        // `size` bytes of a file's encrypted copy, synced, so the next prepare
        // of the file continues from them. `whole` says that they are the
        // whole copy, checked against the file's content hash, which waits for
        // the write that pins the download's files together. The cache never counts or evicts
        // them; the app's unpin, the pin they became, or the stored bytes
        // leaving ends them (§17.8, Appendix C.3).
        $visit!(_coven_cache_partials, "
            CREATE TABLE _coven_cache_partials (
                namespace TEXT NOT NULL,
                object_path TEXT NOT NULL,
                path TEXT NOT NULL UNIQUE,
                size INTEGER NOT NULL CHECK(size>=0),
                whole INTEGER NOT NULL CHECK(whole IN (0,1)),
                PRIMARY KEY(namespace,object_path)
            ) STRICT, WITHOUT ROWID;
            CREATE TRIGGER _coven_cache_partials_unremoved BEFORE INSERT ON _coven_cache_partials BEGIN
                SELECT RAISE(ABORT,'a file recorded for removal is named by a row')
                WHERE EXISTS(SELECT 1 FROM _coven_file_removals WHERE path=NEW.path);
            END;
        ");
        // Cache ranges whose bytes are being written with no writer held;
        // opening makes the abandoned ones removals (Appendix C.3).
        $visit!(_coven_cache_writes, "
            CREATE TABLE _coven_cache_writes (path TEXT NOT NULL PRIMARY KEY) STRICT, WITHOUT ROWID;
        ");
    };
}
