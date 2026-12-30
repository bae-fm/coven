//! A disk that a test fills: a VFS over SQLite's own that refuses a write
//! past a number of bytes with `SQLITE_FULL`, as a full disk does.
//!
//! `PRAGMA max_page_count` fails a statement that allocates a page. It fails
//! no write to the WAL, no COMMIT, no checkpoint and no sort file, which this
//! does. It passes every other call through.
//!
//! What fills is the whole process's disk: a temporary file has no name to
//! tell one database's from another's. A test binary that fills it runs its
//! tests one at a time.

use panic_as_error::locks::lock_unpoisoned;
use rusqlite::ffi;
use std::ffi::{c_int, c_void, CStr};
use std::sync::{Mutex, Once};

/// What SQLite writes a file for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskFile {
    /// A database file, which a checkpoint writes.
    Database,
    /// A write-ahead log, which a COMMIT writes, and a transaction that
    /// spills its page cache before it commits.
    Wal,
    /// A rollback journal of a database that has no WAL.
    Journal,
    /// The file of a connection's temporary tables.
    TemporaryDatabase,
    /// The file of a sort that spills, as an index's build does, or the
    /// journal of the temporary database.
    TemporaryJournal,
    /// The file of a table SQLite makes for one statement.
    Transient,
    /// A statement's journal that outgrew memory.
    StatementJournal,
}

const KINDS: usize = 7;

struct Disk {
    /// The bytes each kind of file may still write; `None` while it has room.
    left: [Option<u64>; KINDS],
    /// The writes refused of each kind since the disk last got room.
    refused: [u64; KINDS],
}

static DISK: Mutex<Disk> = Mutex::new(Disk { left: [None; KINDS], refused: [0; KINDS] });

/// Have every database that this process opens from now on write through
/// this VFS.
pub fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        // SAFETY: a null name asks for the default VFS, which SQLite keeps for
        // the life of the process.
        let real = unsafe { ffi::sqlite3_vfs_find(std::ptr::null()) };
        assert!(!real.is_null(), "SQLite has a default VFS");
        // SAFETY: `real` points to a registered VFS, a plain struct of
        // numbers and pointers.
        let mut vfs = unsafe { std::ptr::read(real) };
        vfs.pNext = std::ptr::null_mut();
        vfs.zName = NAME.as_ptr();
        vfs.szOsFile += header_size();
        vfs.xOpen = Some(open);
        REAL.lock().expect("no panic holds it").0 = real;
        // SAFETY: the VFS is leaked, so it lives as long as SQLite can call it.
        let registered = unsafe { ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 1) };
        assert_eq!(registered, ffi::SQLITE_OK, "SQLite registers the VFS");
    });
}

/// A disk that stays full until this drops.
#[must_use = "the disk has room again as soon as this drops"]
pub struct FullDisk(());

/// Let each of `files` write `bytes` more bytes, and refuse its writes past
/// them.
pub fn fill(files: &[DiskFile], bytes: u64) -> FullDisk {
    let mut disk = lock_unpoisoned(&DISK);
    disk.refused = [0; KINDS];
    for file in files {
        disk.left[*file as usize] = Some(bytes);
    }
    FullDisk(())
}

impl FullDisk {
    /// The writes of `file` this full disk has refused.
    pub fn refused(&self, file: DiskFile) -> u64 {
        lock_unpoisoned(&DISK).refused[file as usize]
    }
}

impl Drop for FullDisk {
    fn drop(&mut self) {
        lock_unpoisoned(&DISK).left = [None; KINDS];
    }
}

const NAME: &CStr = c"coven-full-disk";

struct Real(*mut ffi::sqlite3_vfs);
// SAFETY: a registered VFS is immutable and SQLite calls it from any thread.
unsafe impl Send for Real {}
static REAL: Mutex<Real> = Mutex::new(Real(std::ptr::null_mut()));

/// What comes before the real VFS's file in each of this VFS's files.
#[repr(C)]
struct Header {
    base: ffi::sqlite3_file,
    /// The methods of this file, which `base` points to.
    methods: ffi::sqlite3_io_methods,
    kind: DiskFile,
}

/// The header's size, rounded so that the real file behind it is aligned.
fn header_size() -> c_int {
    let size = std::mem::size_of::<Header>().next_multiple_of(8);
    c_int::try_from(size).expect("a header of a few pointers")
}

/// The real VFS's file inside `file`.
///
/// # Safety
/// `file` is one this VFS opened.
unsafe fn real(file: *mut ffi::sqlite3_file) -> *mut ffi::sqlite3_file {
    // SAFETY: the file was allocated with `szOsFile` bytes, which hold the
    // header and then the real VFS's file.
    unsafe { file.byte_add(header_size() as usize) }
}

/// Call the method `$method` of the real file inside `$file`.
macro_rules! through {
    ($file:ident, $method:ident $(, $argument:ident)*) => {{
        // SAFETY: SQLite passes a file this VFS opened, whose real file the
        // real VFS opened, so its methods take it.
        unsafe {
            let real = real($file);
            ((*(*real).pMethods).$method.expect("SQLite's VFS has the method"))(real $(, $argument)*)
        }
    }};
}

unsafe extern "C" fn open(
    _vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let vfs = REAL.lock().expect("no panic holds it").0;
    let kind = if flags & ffi::SQLITE_OPEN_WAL != 0 {
        DiskFile::Wal
    } else if flags & (ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_SUPER_JOURNAL) != 0 {
        DiskFile::Journal
    } else if flags & ffi::SQLITE_OPEN_TEMP_DB != 0 {
        DiskFile::TemporaryDatabase
    } else if flags & ffi::SQLITE_OPEN_TEMP_JOURNAL != 0 {
        DiskFile::TemporaryJournal
    } else if flags & ffi::SQLITE_OPEN_TRANSIENT_DB != 0 {
        DiskFile::Transient
    } else if flags & ffi::SQLITE_OPEN_SUBJOURNAL != 0 {
        DiskFile::StatementJournal
    } else {
        DiskFile::Database
    };
    // SAFETY: `file` has `szOsFile` bytes, the header's and the real VFS's,
    // and the other arguments are SQLite's, passed on as they are.
    unsafe {
        let inner = real(file);
        (*inner).pMethods = std::ptr::null();
        let opened =
            ((*vfs).xOpen.expect("SQLite's VFS opens files"))(vfs, name, inner, flags, out);
        let header = file.cast::<Header>();
        // SQLite closes a file whose methods are set, a failed open's too.
        if (*inner).pMethods.is_null() {
            (*header).base.pMethods = std::ptr::null();
            return opened;
        }
        let version = (*(*inner).pMethods).iVersion.min(2);
        std::ptr::addr_of_mut!((*header).methods).write(methods(version));
        std::ptr::addr_of_mut!((*header).kind).write(kind);
        (*header).base.pMethods = std::ptr::addr_of!((*header).methods);
        opened
    }
}

/// The methods of a file of I/O `version`. Version 2 adds the shared memory
/// a WAL needs; this has no version 3, which would read and write through a
/// memory map and pass the writes by.
fn methods(version: c_int) -> ffi::sqlite3_io_methods {
    ffi::sqlite3_io_methods {
        iVersion: version,
        xClose: Some(close),
        xRead: Some(read),
        xWrite: Some(write),
        xTruncate: Some(truncate),
        xSync: Some(sync),
        xFileSize: Some(file_size),
        xLock: Some(lock),
        xUnlock: Some(unlock),
        xCheckReservedLock: Some(check_reserved_lock),
        xFileControl: Some(file_control),
        xSectorSize: Some(sector_size),
        xDeviceCharacteristics: Some(device_characteristics),
        xShmMap: Some(shm_map),
        xShmLock: Some(shm_lock),
        xShmBarrier: Some(shm_barrier),
        xShmUnmap: Some(shm_unmap),
        xFetch: None,
        xUnfetch: None,
    }
}

unsafe extern "C" fn write(
    file: *mut ffi::sqlite3_file,
    bytes: *const c_void,
    amount: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    // SAFETY: SQLite passes a file this VFS opened, whose header holds its kind.
    let kind = unsafe { (*file.cast::<Header>()).kind } as usize;
    let length = u64::try_from(amount).expect("SQLite writes no negative amount");
    {
        let mut disk = lock_unpoisoned(&DISK);
        match disk.left[kind] {
            Some(left) if length > left => {
                disk.refused[kind] += 1;
                return ffi::SQLITE_FULL;
            }
            Some(left) => disk.left[kind] = Some(left - length),
            None => {}
        }
    }
    through!(file, xWrite, bytes, amount, offset)
}

unsafe extern "C" fn close(file: *mut ffi::sqlite3_file) -> c_int {
    through!(file, xClose)
}

unsafe extern "C" fn read(
    file: *mut ffi::sqlite3_file,
    bytes: *mut c_void,
    amount: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    through!(file, xRead, bytes, amount, offset)
}

unsafe extern "C" fn truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    through!(file, xTruncate, size)
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    through!(file, xSync, flags)
}

unsafe extern "C" fn file_size(
    file: *mut ffi::sqlite3_file,
    size: *mut ffi::sqlite3_int64,
) -> c_int {
    through!(file, xFileSize, size)
}

unsafe extern "C" fn lock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    through!(file, xLock, level)
}

unsafe extern "C" fn unlock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    through!(file, xUnlock, level)
}

unsafe extern "C" fn check_reserved_lock(
    file: *mut ffi::sqlite3_file,
    reserved: *mut c_int,
) -> c_int {
    through!(file, xCheckReservedLock, reserved)
}

unsafe extern "C" fn file_control(
    file: *mut ffi::sqlite3_file,
    operation: c_int,
    argument: *mut c_void,
) -> c_int {
    through!(file, xFileControl, operation, argument)
}

unsafe extern "C" fn sector_size(file: *mut ffi::sqlite3_file) -> c_int {
    through!(file, xSectorSize)
}

unsafe extern "C" fn device_characteristics(file: *mut ffi::sqlite3_file) -> c_int {
    through!(file, xDeviceCharacteristics)
}

unsafe extern "C" fn shm_map(
    file: *mut ffi::sqlite3_file,
    page: c_int,
    page_size: c_int,
    extend: c_int,
    mapped: *mut *mut c_void,
) -> c_int {
    through!(file, xShmMap, page, page_size, extend, mapped)
}

unsafe extern "C" fn shm_lock(
    file: *mut ffi::sqlite3_file,
    offset: c_int,
    count: c_int,
    flags: c_int,
) -> c_int {
    through!(file, xShmLock, offset, count, flags)
}

unsafe extern "C" fn shm_barrier(file: *mut ffi::sqlite3_file) {
    through!(file, xShmBarrier)
}

unsafe extern "C" fn shm_unmap(file: *mut ffi::sqlite3_file, delete: c_int) -> c_int {
    through!(file, xShmUnmap, delete)
}
