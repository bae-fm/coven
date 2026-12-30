//! The SQLite settings an app may choose for a database's connections, the ones
//! sqlive keeps fixed, and the WAL commands an app may run (SPEC.md section 10,
//! api.md E1).

use crate::authorization::HostError;
use crate::authorization::Policy;
use crate::authorization::PolicyError;
use std::num::NonZeroU32;
use std::time::Duration;

use crate::connection::HostSql;

/// SQLite settings for every connection sqlive opens to a database: the
/// writer and the readers of a writable handle, and every connection of a
/// read-only one. A setting left `None` keeps SQLite's own default, except
/// `checkpoint_fullfsync` on macOS and iOS, which sqlive turns on, and
/// `auto_vacuum`, which is `Incremental`. sqlive applies them as each
/// connection opens, before any of its own statements.
///
/// The settings sqlive's guarantees rest on have no field here: the journal
/// mode, `synchronous`, the locking mode, foreign keys and the rest stay
/// fixed (SPEC.md section 10). One exception serves tests: with the
/// `test-utils` feature, `HostSql::leave_commits_unsynced` turns
/// `synchronous` off on the connection it is called on.
///
/// ```compile_fail
/// let _ = sqlive::SqliteSettings {
///     journal_mode: None,
///     ..Default::default()
/// };
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SqliteSettings {
    /// How long a connection waits for a lock another connection holds before
    /// failing with `SQLITE_BUSY` (`PRAGMA busy_timeout`), at most
    /// `i32::MAX` milliseconds. Unset keeps the 5 seconds rusqlite sets when
    /// it opens a connection. RESTART and TRUNCATE checkpoints wait this long
    /// for readers.
    pub busy_timeout: Option<Duration>,
    /// The size of each connection's page cache (`PRAGMA cache_size`).
    pub cache_size: Option<CacheSize>,
    /// Whether, and past how many cached pages, a transaction writes changed
    /// pages to the file before it commits (`PRAGMA cache_spill`).
    pub cache_spill: Option<CacheSpill>,
    /// Bytes of the database read through memory-mapped I/O (`PRAGMA
    /// mmap_size`), at most `i64::MAX`. SQLite lowers it to the largest size
    /// it was built to map.
    pub mmap_size: Option<u64>,
    /// Where temporary tables and indices are kept (`PRAGMA temp_store`).
    /// Opening a database refuses a SQLite built to default to memory
    /// (`SQLITE_TEMP_STORE=2`) or to keep memory whatever this says (`=3`).
    pub temp_store: Option<TempStore>,
    /// Helper threads one statement may use to sort (`PRAGMA threads`), at
    /// most `i32::MAX`. SQLite lowers it to the most it was built to allow.
    /// Where unset, a fill sorts its indexes on four (`fill_then_index`).
    pub threads: Option<u32>,
    /// The size SQLite truncates the WAL file to at the first commit after
    /// a checkpoint lets the WAL start over (`PRAGMA journal_size_limit`).
    /// Unset is sqlive's 4 MiB.
    pub journal_size_limit: Option<JournalSizeLimit>,
    /// The WAL size at which sqlive checkpoints it, off the commit path; unset
    /// is SQLite's 1000 pages (SPEC.md section 10). None of a writable handle's
    /// connections runs a checkpoint as it commits. A read-only handle's own
    /// commits, which only its cache makes, checkpoint as SQLite's
    /// `PRAGMA wal_autocheckpoint` does.
    pub wal_autocheckpoint: Option<WalAutocheckpoint>,
    /// Whether the query planner may build a temporary index for one query
    /// (`PRAGMA automatic_index`).
    pub automatic_index: Option<bool>,
    /// Whether SQLite checks each page's cells for damage as it reads them
    /// (`PRAGMA cell_size_check`).
    pub cell_size_check: Option<bool>,
    /// Whether deleted content is overwritten in the file (`PRAGMA
    /// secure_delete`).
    pub secure_delete: Option<SecureDelete>,
    /// Whether a commit's sync on macOS and iOS also flushes the drive's own
    /// cache, `F_FULLFSYNC` (`PRAGMA fullfsync`). Other platforms ignore it.
    /// Unset keeps SQLite's default, off, so a power loss can lose the latest
    /// commits.
    pub fullfsync: Option<bool>,
    /// The same for checkpoints (`PRAGMA checkpoint_fullfsync`). Unset is on
    /// for macOS and iOS, so a power loss can't leave the database file
    /// holding only part of a checkpoint after the WAL has started over.
    pub checkpoint_fullfsync: Option<bool>,
    /// How many rows of each index `ANALYZE` reads (`PRAGMA analysis_limit`).
    pub analysis_limit: Option<AnalysisLimit>,
    /// The page size SQLite creates a database with (`PRAGMA page_size`).
    /// SQLite fixes the size once the file has its first page, so an existing
    /// database keeps the size SQLite created it with.
    pub page_size: Option<PageSize>,
    /// The auto-vacuum mode a database is created with (`PRAGMA
    /// auto_vacuum`). Like the page size, an existing database keeps its
    /// own. Unset is `Incremental`, and a host gives back free pages past
    /// 4 MiB through `give_back_free_pages`, as coven does each time a claim
    /// lands (SPEC.md section 10).
    pub auto_vacuum: Option<AutoVacuum>,
}

/// The SQLite settings one connection to a database has in effect,
/// as SQLite reports them. Every connection has the same, except that a
/// writable handle's writer and statistics connection never checkpoint as
/// they commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqliteSettingsInEffect {
    /// `PRAGMA busy_timeout`, to the millisecond.
    pub busy_timeout: Duration,
    /// `PRAGMA cache_size`.
    pub cache_size: CacheSize,
    /// `PRAGMA cache_spill`: when on, the page count past which a
    /// transaction spills, which is never below the cache's own size.
    pub cache_spill: CacheSpill,
    /// `PRAGMA mmap_size`.
    pub mmap_size: u64,
    /// `PRAGMA temp_store`.
    pub temp_store: TempStore,
    /// `PRAGMA threads`.
    pub threads: u32,
    /// `PRAGMA journal_size_limit`.
    pub journal_size_limit: JournalSizeLimit,
    /// `PRAGMA wal_autocheckpoint`, which on a writable handle's readers is
    /// the size at which sqlive checkpoints. Its writer's and its statistics
    /// connection's own are off: neither checkpoints as it commits.
    pub wal_autocheckpoint: WalAutocheckpoint,
    /// `PRAGMA automatic_index`.
    pub automatic_index: bool,
    /// `PRAGMA cell_size_check`.
    pub cell_size_check: bool,
    /// `PRAGMA secure_delete`.
    pub secure_delete: SecureDelete,
    /// `PRAGMA fullfsync`.
    pub fullfsync: bool,
    /// `PRAGMA checkpoint_fullfsync`.
    pub checkpoint_fullfsync: bool,
    /// `PRAGMA analysis_limit`.
    pub analysis_limit: AnalysisLimit,
    /// `PRAGMA page_size`.
    pub page_size: PageSize,
    /// `PRAGMA auto_vacuum`.
    pub auto_vacuum: AutoVacuum,
}

/// A page cache's size, which SQLite counts in pages or in kibibytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheSize {
    /// This many pages, at most `i32::MAX`.
    Pages(u32),
    /// As many pages as fit in this many kibibytes, at most `i32::MAX`.
    Kibibytes(u32),
}

/// Whether a transaction may spill changed pages before it commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheSpill {
    /// Changed pages stay in memory until commit.
    Off,
    /// Spill once the cache holds this many pages, at most `i32::MAX`.
    Pages(NonZeroU32),
}

/// Where temporary tables and indices are kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TempStore {
    /// Where SQLite was built to keep them.
    Default,
    /// In a temporary file.
    File,
    /// In memory.
    Memory,
}

/// How large the WAL file may stay after a checkpoint resets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JournalSizeLimit {
    /// The file keeps its size.
    Unlimited,
    /// The file is truncated to this many bytes, at most `i64::MAX`.
    Bytes(u64),
}

/// When sqlive checkpoints the WAL by itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalAutocheckpoint {
    /// Never: the WAL grows until the app checkpoints it.
    Off,
    /// Once the WAL holds this many pages, at most `i32::MAX`.
    Pages(NonZeroU32),
}

/// Whether deleted content is overwritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecureDelete {
    /// Deleted content stays in free pages until they are reused.
    Off,
    /// Deleted content is overwritten with zeros.
    On,
    /// Overwritten only where that adds no I/O.
    Fast,
}

/// How many rows of each index `ANALYZE` reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnalysisLimit {
    /// Every row.
    Unlimited,
    /// About this many rows, at most `i32::MAX`.
    Rows(NonZeroU32),
}

/// A database page size: a power of two from 512 bytes to 64 KiB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageSize {
    /// 512 bytes.
    Bytes512,
    /// 1 KiB.
    Bytes1024,
    /// 2 KiB.
    Bytes2048,
    /// 4 KiB, SQLite's default.
    Bytes4096,
    /// 8 KiB.
    Bytes8192,
    /// 16 KiB.
    Bytes16384,
    /// 32 KiB.
    Bytes32768,
    /// 64 KiB.
    Bytes65536,
}

/// What happens to the pages deleted content frees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoVacuum {
    /// They stay in the file for reuse.
    Off,
    /// Each commit moves them to the end of the file and truncates it.
    Full,
    /// They are given back only when the app runs an incremental vacuum.
    Incremental,
}

/// SQLite's checkpoint modes (`PRAGMA wal_checkpoint`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Copy nothing: only report how many frames the WAL holds, and how
    /// many of them are in the database file.
    Noop,
    /// Copy what no reader still needs, without waiting.
    Passive,
    /// Wait for the writer lock and for readers, then copy the whole WAL.
    Full,
    /// As `Full`, then wait for readers to leave the WAL, so the next commit
    /// writes the WAL from its start.
    Restart,
    /// As `Restart`, then truncate the WAL file to zero bytes.
    Truncate,
}

/// What a checkpoint did, as SQLite reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalCheckpoint {
    /// SQLite read nothing of the WAL, so it reports no frames: another
    /// connection was checkpointing the WAL, or was committing to it as
    /// SQLite read where it ends. SQLite gives up on this at once, without
    /// waiting out the busy timeout.
    NotStarted,
    /// SQLite read the WAL and copied what it could.
    Ran {
        /// A `Full`, `Restart` or `Truncate` checkpoint could not finish
        /// within the busy timeout, because a reader or another writer held
        /// on.
        busy: bool,
        /// Frames in the WAL.
        log_frames: u32,
        /// Frames copied into the database, this time or before.
        checkpointed_frames: u32,
    },
}

/// How many free pages an incremental vacuum gives back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IncrementalVacuum {
    /// Every free page.
    All,
    /// At most this many, at most `i32::MAX`.
    Pages(NonZeroU32),
}

impl PageSize {
    fn bytes(self) -> u32 {
        match self {
            PageSize::Bytes512 => 512,
            PageSize::Bytes1024 => 1024,
            PageSize::Bytes2048 => 2048,
            PageSize::Bytes4096 => 4096,
            PageSize::Bytes8192 => 8192,
            PageSize::Bytes16384 => 16384,
            PageSize::Bytes32768 => 32768,
            PageSize::Bytes65536 => 65536,
        }
    }

    fn from_bytes<F: HostError, R: HostError>(bytes: i64) -> Result<Self, crate::Error<F, R>> {
        Ok(match bytes {
            512 => PageSize::Bytes512,
            1024 => PageSize::Bytes1024,
            2048 => PageSize::Bytes2048,
            4096 => PageSize::Bytes4096,
            8192 => PageSize::Bytes8192,
            16384 => PageSize::Bytes16384,
            32768 => PageSize::Bytes32768,
            65536 => PageSize::Bytes65536,
            _ => return Err(unreported()),
        })
    }
}

/// sqlive's `checkpoint_fullfsync` where the app leaves it unset. On macOS and
/// iOS a plain `fsync` can leave writes in the drive's cache, in any order. A
/// checkpoint copies the WAL into the database file and lets the next commit
/// write the WAL over from its start, so each of its syncs flushes the drive's
/// cache with `F_FULLFSYNC`: the database file holds the whole checkpoint
/// before any of the WAL is overwritten (coven.md §3). Commits keep a plain
/// `fsync`.
#[cfg(any(target_os = "macos", target_os = "ios"))]
const CHECKPOINT_FULLFSYNC: Option<bool> = Some(true);
/// Elsewhere SQLite's own default stands.
#[cfg(not(any(target_os = "macos", target_os = "ios")))]
const CHECKPOINT_FULLFSYNC: Option<bool> = None;

/// sqlive's `journal_size_limit` where the app leaves it unset: once a
/// checkpoint lets the WAL start over, the file shrinks back to 4 MiB, about
/// the 1000 pages of 4 KiB at which sqlive checkpoints by default, instead of
/// keeping the largest size it ever grew to.
const JOURNAL_SIZE_LIMIT: JournalSizeLimit = JournalSizeLimit::Bytes(4 << 20);

/// sqlive's auto-vacuum mode where the app leaves it unset, so a host can
/// give back the pages its own writes free.
const AUTO_VACUUM: AutoVacuum = AutoVacuum::Incremental;

/// The free pages sqlive leaves in the file for later writes to reuse, the
/// same 4 MiB it lets the WAL file keep (`JOURNAL_SIZE_LIMIT`). A coven
/// store's outgoing queue refills freed pages with its next writes, so
/// vacuuming them at every landing would only move pages back and forth; the
/// problem is the peak left behind.
const KEPT_FREE_BYTES: u64 = 4 << 20;

/// The WAL size at which sqlive checkpoints where the app leaves it unset:
/// SQLite's own automatic checkpoint size.
pub const CHECKPOINT_PAGES: NonZeroU32 = NonZeroU32::new(1000).expect("nonzero");

impl SqliteSettings {
    /// The WAL size at which sqlive checkpoints it, or `None` if it never does.
    pub fn checkpoint_pages(&self) -> Option<NonZeroU32> {
        match self.wal_autocheckpoint {
            None => Some(CHECKPOINT_PAGES),
            Some(WalAutocheckpoint::Pages(pages)) => Some(pages),
            Some(WalAutocheckpoint::Off) => None,
        }
    }

    /// The PRAGMAs that set these choices on any connection.
    fn connection_pragmas<F: HostError, R: HostError>(
        &self,
    ) -> Result<Vec<String>, crate::Error<F, R>> {
        let mut pragmas = Vec::new();
        if let Some(timeout) = self.busy_timeout {
            let milliseconds = int("busy_timeout", timeout.as_millis())?;
            pragmas.push(format!("busy_timeout = {milliseconds}"));
        }
        if let Some(size) = self.cache_size {
            pragmas.push(match size {
                CacheSize::Pages(pages) => format!("cache_size = {}", int("cache_size", pages)?),
                CacheSize::Kibibytes(kib) => format!("cache_size = -{}", int("cache_size", kib)?),
            });
        }
        if let Some(spill) = self.cache_spill {
            pragmas.push(match spill {
                CacheSpill::Off => "cache_spill = OFF".into(),
                CacheSpill::Pages(pages) => {
                    format!("cache_spill = {}", int("cache_spill", pages.get())?)
                }
            });
        }
        if let Some(bytes) = self.mmap_size {
            pragmas.push(format!("mmap_size = {}", int64("mmap_size", bytes)?));
        }
        if let Some(store) = self.temp_store {
            let store = match store {
                TempStore::Default => "DEFAULT",
                TempStore::File => "FILE",
                TempStore::Memory => "MEMORY",
            };
            pragmas.push(format!("temp_store = {store}"));
        }
        if let Some(threads) = self.threads {
            pragmas.push(format!("threads = {}", int("threads", threads)?));
        }
        let bytes = match self.journal_size_limit.unwrap_or(JOURNAL_SIZE_LIMIT) {
            JournalSizeLimit::Unlimited => -1,
            JournalSizeLimit::Bytes(bytes) => int64("journal_size_limit", bytes)?,
        };
        pragmas.push(format!("journal_size_limit = {bytes}"));
        if let Some(checkpoint) = self.wal_autocheckpoint {
            let pages = match checkpoint {
                WalAutocheckpoint::Off => 0,
                WalAutocheckpoint::Pages(pages) => int("wal_autocheckpoint", pages.get())?,
            };
            pragmas.push(format!("wal_autocheckpoint = {pages}"));
        }
        for (name, value) in [
            ("automatic_index", self.automatic_index),
            ("cell_size_check", self.cell_size_check),
            ("fullfsync", self.fullfsync),
            ("checkpoint_fullfsync", self.checkpoint_fullfsync.or(CHECKPOINT_FULLFSYNC)),
        ] {
            if let Some(value) = value {
                pragmas.push(format!("{name} = {}", if value { "ON" } else { "OFF" }));
            }
        }
        if let Some(delete) = self.secure_delete {
            let delete = match delete {
                SecureDelete::Off => "OFF",
                SecureDelete::On => "ON",
                SecureDelete::Fast => "FAST",
            };
            pragmas.push(format!("secure_delete = {delete}"));
        }
        if let Some(limit) = self.analysis_limit {
            let rows = match limit {
                AnalysisLimit::Unlimited => 0,
                AnalysisLimit::Rows(rows) => int("analysis_limit", rows.get())?,
            };
            pragmas.push(format!("analysis_limit = {rows}"));
        }
        Ok(pragmas)
    }

    /// The PRAGMAs that shape a new database file. The page size comes first:
    /// setting the auto-vacuum mode writes the file's first page, which fixes it.
    fn creation_pragmas(&self) -> Vec<String> {
        let mut pragmas = Vec::new();
        if let Some(size) = self.page_size {
            pragmas.push(format!("page_size = {}", size.bytes()));
        }
        let vacuum = match self.auto_vacuum.unwrap_or(AUTO_VACUUM) {
            AutoVacuum::Off => "NONE",
            AutoVacuum::Full => "FULL",
            AutoVacuum::Incremental => "INCREMENTAL",
        };
        pragmas.push(format!("auto_vacuum = {vacuum}"));
        pragmas
    }
}

/// The fewest rows a table keeps the planner's statistics for
/// (SPEC.md section 10). SQLite 3.53 planned a full scan over a rowid range
/// lookup for a table it counted at 2 rows, over an index lookup at 2, and over
/// an index range at 8 to 50.
const SMALL_TABLE: i64 = 100;

/// The table a statistics run creates and drops in its transaction, so that
/// every connection reads the schema, and the new statistics, again. The
/// run leaves the schema as it found it.
pub(crate) const STATISTICS_GATHERED: &str = "sqlive_statistics_gathered";

/// The table of the planner's statistics, which SQLite keeps.
pub(crate) const STATISTICS_TABLE: &str = "sqlite_stat1";

impl<P: Policy> HostSql<P> {
    /// Set the settings sqlive fixes, then the app's choices, on a connection
    /// that has run no statement yet. Changing `temp_store` drops temporary
    /// objects, so this precedes the host's temporary triggers. A writable
    /// connection to an empty file also gets its creation settings, before
    /// anything writes the file.
    pub(crate) fn configure(
        &self,
        settings: &SqliteSettings,
        read_only: bool,
    ) -> Result<(), PolicyError<P>> {
        self.batch(
            "PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON; PRAGMA trusted_schema = OFF;",
        )?;
        let mut pragmas = settings.connection_pragmas()?;
        if !read_only {
            let pages: i64 = self.query_row("PRAGMA page_count", [], |r| r.get(0))?;
            if pages == 0 {
                pragmas.extend(settings.creation_pragmas());
            }
        }
        if pragmas.is_empty() {
            return Ok(());
        }
        self.batch(&format!("PRAGMA {};", pragmas.join("; PRAGMA ")))
    }

    /// Put the database in WAL mode and make every commit durable
    /// (SPEC.md section 10).
    pub(crate) fn enable_wal(&self) -> Result<(), PolicyError<P>> {
        let mode: String = self.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(crate::Error::WalUnavailable { mode });
        }
        self.batch("PRAGMA synchronous = FULL;")
    }

    /// Have this connection's commits wait for no sync to disk, so a power
    /// loss or an operating system's crash can damage the database. A test
    /// that makes many commits and cuts no power calls it on its writer
    /// (SPEC.md section 10).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn leave_commits_unsynced(&self) -> Result<(), PolicyError<P>> {
        self.batch("PRAGMA synchronous = OFF;")
    }

    /// The SQLite settings in effect on this connection.
    pub fn sqlite_settings(&self) -> Result<SqliteSettingsInEffect, PolicyError<P>> {
        let read = |pragma: &str| -> Result<i64, PolicyError<P>> {
            self.query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0))
        };
        let positive = |value: i64| u32::try_from(value).ok().and_then(NonZeroU32::new);
        let cache_size = read("cache_size")?;
        Ok(SqliteSettingsInEffect {
            busy_timeout: Duration::from_millis(unsigned(read("busy_timeout")?)?),
            cache_size: if cache_size < 0 {
                CacheSize::Kibibytes(unsigned(-cache_size)?)
            } else {
                CacheSize::Pages(unsigned(cache_size)?)
            },
            cache_spill: match read("cache_spill")? {
                0 => CacheSpill::Off,
                spill => CacheSpill::Pages(positive(spill).ok_or_else(unreported)?),
            },
            mmap_size: unsigned(read("mmap_size")?)?,
            temp_store: match read("temp_store")? {
                0 => TempStore::Default,
                1 => TempStore::File,
                2 => TempStore::Memory,
                _ => return Err(unreported()),
            },
            threads: unsigned(read("threads")?)?,
            journal_size_limit: match read("journal_size_limit")? {
                -1 => JournalSizeLimit::Unlimited,
                bytes => JournalSizeLimit::Bytes(unsigned(bytes)?),
            },
            wal_autocheckpoint: match read("wal_autocheckpoint")? {
                0 => WalAutocheckpoint::Off,
                checkpoint => {
                    WalAutocheckpoint::Pages(positive(checkpoint).ok_or_else(unreported)?)
                }
            },
            automatic_index: read("automatic_index")? != 0,
            cell_size_check: read("cell_size_check")? != 0,
            secure_delete: match read("secure_delete")? {
                0 => SecureDelete::Off,
                1 => SecureDelete::On,
                2 => SecureDelete::Fast,
                _ => return Err(unreported()),
            },
            fullfsync: read("fullfsync")? != 0,
            checkpoint_fullfsync: read("checkpoint_fullfsync")? != 0,
            analysis_limit: match read("analysis_limit")? {
                0 => AnalysisLimit::Unlimited,
                rows => AnalysisLimit::Rows(positive(rows).ok_or_else(unreported)?),
            },
            page_size: PageSize::from_bytes(read("page_size")?)?,
            auto_vacuum: match read("auto_vacuum")? {
                0 => AutoVacuum::Off,
                1 => AutoVacuum::Full,
                2 => AutoVacuum::Incremental,
                _ => return Err(unreported()),
            },
        })
    }

    /// Checkpoint the WAL outside any transaction, on a connection in WAL
    /// mode: the writer, or a checkpointer's own. SQLite reports the frames
    /// unless it read nothing of the WAL, which it reports as busy with no
    /// frames. Every checkpoint sqlive runs on a database, its checkpointer's
    /// or the host's, goes through here. After each one that read the WAL,
    /// except a `Noop`, which copies nothing, this connection sends the main
    /// file's size to the database's watch, when it holds the watch
    /// (`Database::checkpointed_size`).
    pub fn wal_checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, PolicyError<P>> {
        let pragma = match mode {
            CheckpointMode::Noop => "NOOP",
            CheckpointMode::Passive => "PASSIVE",
            CheckpointMode::Full => "FULL",
            CheckpointMode::Restart => "RESTART",
            CheckpointMode::Truncate => "TRUNCATE",
        };
        let (busy, log, checkpointed): (i64, i64, i64) =
            self.query_row(&format!("PRAGMA main.wal_checkpoint({pragma})"), [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        if (busy, log, checkpointed) == (1, -1, -1) {
            return Ok(WalCheckpoint::NotStarted);
        }
        let frames = |count: i64| {
            u32::try_from(count).map_err(|_overflow| crate::Error::Invariant {
                what: "a checkpoint that read the WAL reports its frames",
            })
        };
        let ran = WalCheckpoint::Ran {
            busy: busy != 0,
            log_frames: frames(log)?,
            checkpointed_frames: frames(checkpointed)?,
        };
        if mode != CheckpointMode::Noop {
            self.send_checkpointed_size()?;
        }
        Ok(ran)
    }

    /// Gather the query planner's statistics where they are missing or stale,
    /// outside any write (SPEC.md section 10). `0x10000` checks every table, not only those this
    /// connection read; `0x10` reads at most SQLite's 2,000 rows of each index,
    /// or the app's own lower `analysis_limit`, and fewer in a schema of over
    /// 100 tables and indexes; `0x02` analyzes a table never analyzed, or one
    /// whose size changed tenfold since. Tables whose statistics hold cost no
    /// reads.
    ///
    /// Then it forgets the statistics of each table under [`SMALL_TABLE`]
    /// rows, which SQLite may plan to read whole: once such a table grows,
    /// every statement would read all of it. Without statistics SQLite
    /// plans each table as a large one, which a small table answers as
    /// quickly. The connection keeps planning with the counts it found, so a
    /// writable open runs this on a connection of its own.
    pub(crate) fn optimize(&self) -> Result<(), PolicyError<P>> {
        self.batch("PRAGMA optimize=0x10012")?;
        if !self.analyzed()? {
            return Ok(());
        }
        self.execute(
            "DELETE FROM sqlite_stat1 WHERE tbl IN (SELECT tbl FROM sqlite_stat1
             GROUP BY tbl HAVING max(CAST(stat AS INTEGER)) < ?1)",
            [SMALL_TABLE],
        )?;
        Ok(())
    }

    /// Whether the database has SQLite's table of statistics.
    fn analyzed(&self) -> Result<bool, PolicyError<P>> {
        self.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='sqlite_stat1')",
            [],
            |r| r.get(0),
        )
    }

    /// Whether a run of [`Self::optimize`] would keep new statistics for a
    /// table: `PRAGMA optimize`, told to name its work without doing it,
    /// names each table whose size changed tenfold since its statistics,
    /// and each one with rows and an index that has none: one never
    /// analyzed, and every one under [`SMALL_TABLE`] rows. Reading at most
    /// that many rows of each tells which a run would keep statistics for.
    /// A run would also forget the old count of a table that shrank under
    /// that many rows, which SQLite meanwhile plans as a large one.
    pub(crate) fn statistics_wanted(&self) -> Result<bool, PolicyError<P>> {
        let named = self.query("PRAGMA optimize=0x10013", [], |r| r.get::<_, String>(0))?;
        for analyze in named {
            let table = analyze.strip_prefix("ANALYZE ").ok_or(crate::Error::Invariant {
                what: "PRAGMA optimize names its work as ANALYZE statements",
            })?;
            let rows: i64 = self.query_row(
                &format!("SELECT count(*) FROM (SELECT 1 FROM {table} LIMIT ?1)"),
                [SMALL_TABLE],
                |r| r.get(0),
            )?;
            if rows >= SMALL_TABLE {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Gather the statistics as [`Self::optimize`] does, on a connection of
    /// their own while the database stays open, and change the schema in the
    /// same transaction: SQLite reads the statistics again only as it reads
    /// the schema, so every connection, the read-only readers among them,
    /// plans with the new ones from its next statement, this one included,
    /// which so loads no count of a table whose statistics it forgot.
    pub(crate) fn gather_statistics_for_every_connection(&mut self) -> Result<(), PolicyError<P>> {
        self.transaction(|connection| {
            connection.optimize()?;
            connection.batch(&format!(
                "CREATE TABLE {STATISTICS_GATHERED}(gathered); DROP TABLE {STATISTICS_GATHERED}"
            ))
        })
    }

    /// Delete the statistics of every table. A connection keeps planning with
    /// the ones it read.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn delete_statistics(&self) -> Result<(), PolicyError<P>> {
        if self.analyzed()? {
            self.batch("DELETE FROM sqlite_stat1")?;
        }
        Ok(())
    }

    /// Gather the statistics on this connection of their own, then close it.
    pub(crate) fn gather_statistics(self) -> Result<(), PolicyError<P>> {
        self.optimize()?;
        self.close()
    }

    /// Give back free pages of an incrementally vacuumed database. SQLite
    /// frees one page per result row, so every row is stepped.
    pub fn incremental_vacuum(&self, pages: IncrementalVacuum) -> Result<(), PolicyError<P>> {
        let sql = match pages {
            IncrementalVacuum::All => "PRAGMA main.incremental_vacuum".to_owned(),
            IncrementalVacuum::Pages(pages) => format!(
                "PRAGMA main.incremental_vacuum({})",
                int("incremental_vacuum", pages.get())?
            ),
        };
        self.query(&sql, [], |_| Ok(()))?;
        Ok(())
    }

    /// Give back the free pages of an incrementally vacuumed database past
    /// the 4 MiB sqlive leaves for later writes to reuse; any other
    /// auto-vacuum mode is the app's choice and keeps its meaning.
    pub fn give_back_free_pages(&self) -> Result<(), PolicyError<P>> {
        let pragma = |name: &str| -> Result<u64, PolicyError<P>> {
            let value: i64 = self.query_row(&format!("PRAGMA main.{name}"), [], |r| r.get(0))?;
            unsigned(value)
        };
        if pragma("auto_vacuum")? != 2 {
            return Ok(());
        }
        let free = pragma("freelist_count")?;
        let page_size = pragma("page_size")?;
        let surplus = free.saturating_sub(KEPT_FREE_BYTES / page_size);
        if let Some(pages) = u32::try_from(surplus).ok().and_then(NonZeroU32::new) {
            self.incremental_vacuum(IncrementalVacuum::Pages(pages))?;
        }
        Ok(())
    }
}

/// `value` as one of SQLite's 32-bit integer settings.
fn int<F: HostError, R: HostError>(
    setting: &'static str,
    value: impl Into<u128>,
) -> Result<i32, crate::Error<F, R>> {
    i32::try_from(value.into()).map_err(|_overflow| crate::Error::SqliteSettingOutOfRange {
        setting,
        maximum: i32::MAX as u64,
    })
}

/// `value` as one of SQLite's 64-bit integer settings.
fn int64<F: HostError, R: HostError>(
    setting: &'static str,
    value: u64,
) -> Result<i64, crate::Error<F, R>> {
    i64::try_from(value).map_err(|_overflow| crate::Error::SqliteSettingOutOfRange {
        setting,
        maximum: i64::MAX as u64,
    })
}

fn unsigned<T: TryFrom<i64>, F: HostError, R: HostError>(
    value: i64,
) -> Result<T, crate::Error<F, R>> {
    T::try_from(value).map_err(|_overflow| unreported())
}

/// SQLite reported a setting outside the values it documents.
fn unreported<F: HostError, R: HostError>() -> crate::Error<F, R> {
    crate::Error::Invariant { what: "SQLite reports a setting within its documented values" }
}

#[cfg(test)]
#[path = "sqlite_settings_tests.rs"]
mod tests;
