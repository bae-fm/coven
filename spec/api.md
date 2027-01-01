# API

- The API is what apps call, listed as Rust declarations with their doc
  comments. What one coven crate offers another is documented in its code,
  not here.
- The declarations include every public root item, inherent method, field and enum variant. Private
  fields are marked `/* private */`; `cfg` attributes show platform and feature availability. Types
  from dependencies keep their qualified names. Standard trait implementations retain their Rust
  meanings; conversions and operational traits are shown where callers use them. Feature gates
  belong to the defining crate; dependency-only gates below name that crate.
- Calls on `handle` are on the `CovenHandle` that opening a store returns.
- App-facing calls reaching storage or the database are `async`;
  transaction callbacks (`CovenWrite`, `MigrationContext`) are synchronous.
- A row is named by its table and its *key*: the values of its primary key
  columns, in order ([§9.2](coven.md#92-keys-and-unique-values)).

Coven re-exports the rusqlite types used in its application signatures, so the app
can name SQL callback results and errors without declaring a second dependency.
`coven::SqliteError` and `coven::SqliteResult` name rusqlite's `Error` and `Result`.
The root also exports `Params`, `Row`, `ToSql`, `types`, `params!` and
`named_params!`. Raw connections and other rusqlite helpers are outside these
re-exports.

```rust
// External types used by the declarations below.
use std::{collections::{BTreeMap, HashMap}, future::Future, num::{NonZeroU64, NonZeroUsize},
          path::{Path, PathBuf}, pin::Pin, sync::Arc, time::{Duration, SystemTime}};
use async_trait::async_trait;
// These SQL items are also exported from coven at its root.
pub use coven_database::{
    named_params, params, types, Params, Row, SqliteError, SqliteResult, ToSql,
};
use tokio::{io::AsyncRead, sync::watch};
use url::Url;
use uuid::Uuid;

/// Primary-key values in declaration order (§9.2).
pub struct RowKey(/* private */);

impl RowKey {
    /// The SQL values identifying the row.
    pub fn values(&self) -> &[rusqlite::types::Value];
}

impl From<&str> for RowKey { /* one text key */ }
impl From<UuidText> for RowKey { /* one UUID text key */ }
impl<A: Into<rusqlite::types::Value>, B: Into<rusqlite::types::Value>> From<(A, B)> for RowKey { /* a two-column key */ }
impl From<Vec<rusqlite::types::Value>> for RowKey { /* any key width */ }
/// Reads the `key` column of coven's views and tables, coven's encoding
/// of a row's key (format.md D3), as for a row that is gone; any other value
/// fails as `DamagedDatabase`.
impl types::FromSql for RowKey;

/// One install of the app, by its 64-bit device id (§10). ToSql/FromSql
/// bind/read its eight big-endian bytes, as `coven_devices` holds it (E4).
pub struct DeviceId(pub u64);

/// A member's UUID from the app's id source, which never changes and is
/// independent of their keys (§10).
/// ToSql/FromSql bind/read canonical text, as `coven_members` holds it (E4).
pub struct MemberId(pub Uuid);

/// A validated Ed25519 public key; invalid and weak points are refused.
pub struct SigningKey(/* private */);

impl SigningKey {
    /// Validate a public signing key, refusing invalid and weak Ed25519 points.
    pub fn from_bytes(bytes: [u8; 32]) -> Result<Self, CryptoError>;

    /// The validated Ed25519 public key's 32 bytes.
    pub fn as_bytes(&self) -> &[u8; 32];

    /// Verify a detached signature against this public key (§12).
    pub fn verify(&self, message: &[u8], signature: &coven_crypto::Signature) -> Result<(), CryptoError>;

    /// Verify an object's signature after hashing all bytes before it (Appendix D.3).
    /// The domain and path are authenticated along with the SHA-256 digest.
    /// Panics if the storage path is empty.
    pub fn verify_object(
        &self,
        path: &str,
        digest: &coven_crypto::ObjectDigest,
        signature: &coven_crypto::Signature,
    ) -> Result<(), CryptoError>;

    /// Verify a snapshot prefix independently of its encrypted data (D9).
    /// `prefix` is exactly kind, version and routing fields, without signatures.
    /// Panics if the storage path is empty.
    pub fn verify_prefix(
        &self,
        path: &str,
        prefix: &[u8],
        signature: &coven_crypto::Signature,
    ) -> Result<(), CryptoError>;

    /// Verify a write's header signature without its part chunks (D9): the
    /// exact cleartext prefix, the complete sealed header chunk and the part
    /// roots. Snapshots carry these to authenticate a write's leaves.
    /// Panics if the storage path is empty.
    pub fn verify_write_header(
        &self,
        path: &str,
        prefix: &[u8],
        header: &[u8],
        roots: &[[u8; 32]],
        signature: &coven_crypto::Signature,
    ) -> Result<(), CryptoError>;
}

/// An X25519 public key (Appendix D).
pub struct SealingKey(/* private */);

impl SealingKey {
    /// Read a public sealing key. Low-order keys are refused when sealing.
    pub fn from_bytes(bytes: [u8; 32]) -> Self;

    /// The public bytes carried with the member's join request (§13.2).
    pub fn as_bytes(&self) -> &[u8; 32];
}

/// The public pair from D2, re-exported without duplicating its type:
/// `signing: SigningKey`, `sealing: SealingKey`.
pub use coven_crypto::MemberPublicKeys;

/// One write: its device and local write number, independent of its slot (§4).
/// Claim numbers separately count every slot kind and remain internal to sync.
pub struct WriteId {
    pub device: DeviceId,
    pub number: u64,
}

/// A positive slot number in the store's one sequence (§5). Slot 0 names
/// nothing: a count of the slots applied or read through stays a `u64`, and 0
/// there means none.
pub struct Slot(NonZeroU64);

impl Slot {
    /// The first slot, where a store's creation lands.
    pub const FIRST: Self;
    /// The slot numbered `number`, or `None` for 0.
    pub fn new(number: u64) -> Option<Self>;
    /// The slot's number, at least 1.
    pub fn get(self) -> u64;
}

/// Row audience; ToSql/FromSql bind/read canonical text (§15).
pub enum Audience {
    Store,
    Circle(CircleId),
}
```

### E1 Opening

- A store lives in one directory on the device, its `StoreDir`, which holds
  the database, coven's copies of files, the cache, the store's settings
  (its id and this device's id), and its storage settings, which
  coven-storage keeps in a file of their own. On the computer that keeps the
  store, the directory has the store's storage folder too
  ([§20.3](coven.md#203-where-a-store-lives)). The store's name is not a setting: a
  rename is synced,
  so the name is the database's committed state, which listing the stores reads without opening the
  store (`StoreInfo::name`, E9).
- Creating, restoring or joining a store makes the directory and writes
  the settings, so the app never chooses a device id ([§10](coven.md#10-members-roles-and-devices)).
- A `create_store` error carries no open handle. If the store becomes visible
  but syncing its directory fails, coven closes it and waits for release before
  returning `StoreCreationError::PublishedButNotSynced { store, source }`.
  The complete store stays on disk; the app can call `open(store)` with its
  usual custody choices. Keeping the error cannot keep the store locked.
- Creation writes the member identity and the device id before it
  publishes the store. A failure before publication removes what it
  wrote of them, and a panic does too, as `StoreCreationError::Bug` (E15).
  It removes only what it wrote: an identity the custody already held is
  refused before anything is written, so no failure takes it away. A panic while
  publishing leaves unknown whether the store became visible, so coven
  reads its marker: a store already published keeps both and returns
  `PublishedButNotSynced` with the bug as its source. Without that check, a
  published store would lose its identity and could never open.
- Provider access is chosen when storage is first attached (E5), not when the
  device-local directory is created. Dropbox's required `DropboxLocation`
  selects not-shared (`AppFolder`) or shared-capable (`SharedFolder`); it has
  no default. With one registered Dropbox key only that key's location kind is
  available; with both the app supplies the user's or its own explicit choice.
  The choice survives reopening and restore and cannot be changed by
  reconnecting.
- A `Coven` is this app's stores on this device: the app directory they live
  under, the OS keychain service their keys and secrets are kept under, and the
  device's network. The app builds one at startup, holds it while it runs, and
  makes every builder, listing and deletion from it. `Coven::new` names the
  keychain service and opens the OS keychain, so an invalid name or a
  keychain coven can't reach fails at startup rather than at the first store; an
  application test builds its installation with `Coven::in_memory` instead.
  `Coven::new` also takes the app's bug sink, its crash reporter, which hears
  every bug in work nobody waits for, in each store and in the `Coven`'s own
  calls (E15). There is no default: an app that names no reporter would lose
  those bugs to a log.
- `Coven::new` takes the app's `FileBudget`, its places for open files, which
  every store the `Coven` opens shares ([§17.3](coven.md#173-staging-a-file)).
  The app makes it once, when it starts, because the process's descriptor limit
  is the app's to divide: its own files and sockets take descriptors the budget
  doesn't count, and an app that opens the person's files itself takes its
  places from the same budget. `FileBudget::under_descriptor_limit` sizes it at
  an eighth of the soft limit on open files, at least 1: 32 places under a macOS
  app's limit of 256, 128 under 1,024. No limit counts as 10,240, macOS's
  `OPEN_MAX`, and so does Windows, whose handles for `std::fs` and SQLite have
  none, giving 1,280. A place stands for at most 4 descriptors: the file it
  opens, or the cache files a stream's reads in flight open (up to 3), and one
  file its work writes beside it. So the places take at most half the limit, and
  the other half holds what the budget doesn't count: each open store's database
  files, coven's locks, sockets and the platform's own descriptors.
- **A piece of work takes its places in one wait, and nothing it awaits waits on
  the budget.** The app calls `FileBudget::lease(count)` for the places the work
  will hold, and the work opens inside the `FileLease` it gets. A task calls
  `lease` only while it holds no place, and a place holder awaits nothing that
  waits on the budget, so every place comes back. The budget serves leases in
  order of asking, so a lease of two is never passed by later leases of one. A
  lease of more places than the budget has fails at once with `LeaseTooLarge`.
  `lease_blocking` and `place_blocking` do the same on a thread of the caller's
  own; call them only off the async workers. A place of a lease waits only for
  another place of the same lease to come back, and a place comes back when
  the file it holds has closed, so a file is never open without its place.
- `Coven::storage_config` reads a closed store's saved location without opening
  its database or custody. The handle's `storage_config` reads the same committed
  `StorageConfig`, including the member's account label and, on Dropbox and
  OneDrive, the folder's `FolderLabel`, so an app can show
  "Dropbox: ana@example.com", the folder `Household` and a link that opens it,
  without keeping a second copy. Neither returns
  credentials or contacts storage. Before setup they return
  `None`; once set up, the location stays, and unreadable settings remain an error.
  An app's live query reads the same location from
  `coven_sync_status.location` (E4), which changes as a connection records a
  new folder label, so a screen shows a renamed folder without reading again.
- `Coven::closed_sync_status` reads a closed store's sync state, its last synced
  time and its unsent work without opening it, so an app can list each store
  with how it last stood, "Synced 2 hours ago" or "Unsent changes", before the
  person picks one. It gives the `SyncStatus` that opening the store shows
  before sync starts (E5), and the `UnsentWork` that `unsent_work()` counts.
- It holds the store's writer lock while it reads. The row the state is
  computed from describes the sync of the handle holding that lock (E5), so
  only the lock shows that no handle runs sync for the store. It takes the lock
  without waiting: an open handle, in this process or another, makes it fail
  with `StoreLockError::AlreadyOpen`, and the app reads that handle's
  `sync_status` instead. In this process the read is registered as an instance
  that is closing, so an open of the store meanwhile waits for it rather than
  failing.
- A store whose replacement or deletion is unfinished is refused as opening
  refuses it. So is a copy whose keychain doesn't name its device, as after a
  restore from a backup that keeps no device-only entries: it fails with
  `CovenError::DeviceKeyMissing`, since it doesn't open and has no state to
  show. The read doesn't open the member's custody, so where opening would
  say `MemberKeysMissing`, for a connected store whose member keys are gone
  too, it says `DeviceKeyMissing`.
- The read uses a read-only connection to coven's own tables and writes
  nothing to the database. It needs none of the app's declarations, and
  refuses a database that holds no coven tables, as a read-only open does.
- Store lock files live beside each store directory: the writer, reader and
  bootstrap locks. Deletion holds all three. It first renames the directory to
  its deletion name, which hides the store and records the deletion, then
  deletes the device's entries for the store, removes the directory, and
  releases and removes every lock file, so a deleted store leaves nothing named
  for it. What a cut deletion leaves, the renamed directory or the lock files
  alone, would refuse the store's id to creation, restore and join; listing the
  stores, and a restore or join of the store, finish it first (§11.6). Holding the bootstrap lock
  keeps out a running restore, join or replacement: after its swap, a running `reset_device`,
  `restore_device` or `resume_replacement` holds only that lock between steps, and deletion must not
  remove files under it. Lock acquisition, creation and lock-file removal are serialized by the
  layout, so no one can lock a lock file between its release and its removal.
- Deleting a store with storage set up loses whatever hasn't been uploaded.
  So before Ana deletes the Household store from her phone, the app shows
  her `unsent_work()`: say, 3 writes and 1 file still waiting. These are the
  same counts `delete_store(IfUnsent::Refuse)` refuses with, read the same
  way, so the warning and the refusal can't disagree, and the app needn't
  attempt a deletion to learn them.
- Deleting a store from the computer that keeps it (§20.3) deletes the store's
  storage too, since the folder is in the store's directory. On Dropbox the
  objects stay for the store's other devices. Here nothing stays, so the app
  tells the person before it calls `delete_store` or `discard_store`. The app
  learns it from `storage_config`, whose location is `OwnComputer`.
- Directory-entry existence checks do not follow symlinks. Only not-found
  means absent; other failures retain their operation, path and OS cause.
- *File protection* is Apple's class for a file: whether it can be read and
  written while the device is locked ([§3](coven.md#3-what-coven-assumes)). On
  Apple platforms, `CovenBuilder::file_protection` takes a `FileProtection`, one
  of Apple's four classes; neither exists elsewhere, where files have no class.
  Unset, coven changes no file's class, and a new file takes its folder's: the
  app's default, unless the app gave the folder another.
- Creating, restoring or joining a store gives its directory the class before
  anything is made there, so each file is made with it. A writable open gives
  it to every folder and file already in the store's directory, folders first,
  unless the directory's `file-protection.json` says the last complete walk
  gave this class. It does so before opening the database, whose WAL and
  shared-memory files are then made with it. Resuming a restore or join walks
  the files it already loaded the same way, and `reset_device` and
  `restore_device` walk the installation they replace before making the new
  one. A read-only open changes no class. Files outside the store's directory
  keep their own folder's class: the store's lock files beside it, and
  SQLite's temporary files.
- Coven bundles stock SQLite, which has none of the `SQLITE_OPEN_FILEPROTECTION_*`
  flags Apple's own SQLite takes, so the folder's class is how the database and
  its WAL and shared-memory files get theirs.
- Opening reads this device's keychain entries, which are readable only while
  the device is unlocked ([Appendix D.6](coven.md#d6-where-secrets-live)), so a
  store opens only then, whatever the class. The class decides what an open
  handle can still do once the device locks, such as sync in the background:

| Class | Once the device locks |
|---|---|
| `Complete` | shortly after, no file of the store can be read or written; the handle's reads, writes and sync fail until the device unlocks |
| `CompleteUnlessOpen` | the files the handle holds open, its database and its WAL and shared-memory files, stay readable and writable, and new files can be made, so a pass can apply and send writes; a step that opens a closed file, such as reading, caching or uploading a file, fails until the device unlocks |
| `CompleteUntilFirstUserAuthentication` | every file of the store stays readable and writable, once the person has unlocked the device since it started; Apple's default for an app's files |
| `None` | every file of the store stays readable and writable, even before the first unlock after the device starts, though a store opens only while it is unlocked |

- Whatever the class, a step that reads or writes this device's keychain
  entries while the device is locked, such as saving a provider sign-in it
  refreshed, fails with `KeychainTemporarilyUnavailable`.
- While the device is locked, Apple refuses to give a file `Complete`, to make
  a file in a `Complete` folder, and to open a closed `Complete` or
  `CompleteUnlessOpen` file. Creating, restoring, joining, opening or replacing
  a store that needs one of these fails with `DeviceLocked`, naming the file:
  `CovenError::DeviceLocked`, `StoreCreationError::DeviceLocked` or
  `BootstrapError::DeviceLocked`, from `FileError::DeviceLocked`. The app waits
  for the device to unlock and calls again. Coven tells the lock's refusal from
  any other `EPERM` by the class of the file, or of the folder a new one goes
  in, which it reads without opening the file.
- Choosing no class after choosing one doesn't undo it: the files keep the
  class they were last given until an open chooses another. A file the walk
  can't open for writing fails the call with its `FileError`, inside
  `DbError::Disk` for an open, and so does Apple's refusal, for a few
  milliseconds after it changes a file's class, to set that file's class again
  (`ResourceBusy`). Nothing records a walk until it completes; the next call
  finishes it, leaving alone the files that already have the class. macOS takes `None` but keeps the
  file at `CompleteUntilFirstUserAuthentication`.
- Only a volume mounted with content protection keeps classes (`mount` lists
  it as `protect`). On one without, such as a disk image, Apple reports every
  file at `CompleteUntilFirstUserAuthentication` and refuses any other class.
  There a store whose app chose a class is refused before any of its files
  change: creating, restoring or joining it fails and leaves no store, and a
  writable open, a resumed restore or join and a replacement fail, even when
  `file-protection.json` names the class. The `FileError` names the store's
  directory and has an `Unsupported` cause, inside `DbError::Disk` for an
  open. Without a class, a store opens on any volume.
- Opening a store needs its declared tables ([E2](#e2-declaring-synced-tables))
  and its migrations ([E13](#e13-migrations)).
- Writable opens create coven's own local tables on a database that holds none ([Appendix
  C.1](coven.md#c1-covens-tables-in-the-apps-database)). Read-only opens refuse a database that
  holds none; any open refuses an internal schema newer than it supports.
- *Progress*: a long operation reports how far it has come, so the app can draw
  a bar instead of a bare spinner ([§4](coven.md#4-writing-locally)). Each
  report is a `Progress`: the step the operation is on, and how many of the
  step's units are done out of its total, which is known as the step begins.
  Each step names its unit. Steps arrive in the order the operation runs
  them; within a step, `done` never goes backwards and never passes `total`,
  and `total` never shrinks. It grows only when work the step had no way to
  count turns up, as slots that land while a restore reads them. An operation
  that starts over, as a restore does when the floor moves past what it read,
  begins its steps again. A step's start and end are always reported, and the
  reports between them come at most four times a second.
- `CovenBuilder::open` calls its `on_progress` with each `Progress<OpenStep>`
  as the open runs: `Rebuilding`, counted in rebuilds, then `Migrating`,
  counted in migrations. It is called on the task awaiting the open, so it
  needn't be `Send`. An app that redraws more slowly than coven reports sees
  the newest report, never an older one after it; a step that starts and ends
  between two redraws may go unseen. An open with nothing to rebuild or
  migrate calls it never. A read-only open runs neither step.
- `CovenHandle::delete_store`, `Coven::discard_store`,
  `CovenBuilder::resume_deletion` and
  `CovenHandle::delete_discarded_devices` call their `on_progress` with each
  `Progress<DeletionStep>` as they delete files, on the task awaiting the
  call, as `open` does. Coven counts the one step, `DeletingFiles`, in files:
  it counts them before it deletes the first, then counts each as it deletes
  it. Coven doesn't count folders and links. A call that fails before coven
  has counted the files calls `on_progress` never, and so does one that finds
  no file to delete.
- *Temporary tables* spill to files once a connection's cache fills. SQLite
  finds a folder for them everywhere but Android, where the app names one, such
  as its cache folder, with `Coven::set_temporary_directory` before the first
  store opens. Without one there, a connection whose temporary tables outgrow
  its cache fails with SQLite's `SQLITE_IOERR_GETTEMPPATH`. Coven builds SQLite
  to keep temporary tables in files unless a connection asks for memory,
  SQLite's own default, on Android too. It refuses to open with a SQLite built
  to keep them in memory unless a connection asks for files
  (`SQLITE_TEMP_STORE=2`), or whatever it asks (`=3`, libsqlite3-sys's Android
  default): a streamed write's staged rows, in coven's temporary tables, would
  then sit in memory whole. Coven also keeps a statement's journal in memory up
  to 124 KiB (`SQLITE_STMTJRNL_SPILL`,
  [§21.2](coven.md#212-what-else-stays-bounded)). It refuses to open with a
  SQLite built without `SQLITE_ENABLE_MEMORY_MANAGEMENT`, which libsqlite3-sys
  no longer sets itself: releasing memory would then free only the releasing
  connection's pages ([sqlive's spec, section
  10](../crates/sqlive/SPEC.md#memory)). Coven builds SQLite with an
  expression depth limit of 4,000 (`SQLITE_MAX_EXPR_DEPTH`), not SQLite's
  1,000: SQLite refuses a statement that reads a WITH table after it has
  opened as many tables as that limit, and each name of a WITH table or a view
  opens that table's tables again, so a read composed of many fragments needs
  more. It refuses to open with a SQLite built with another limit, as the
  compiler refuses to compile with one (`compiler_setup`): a read the build
  accepted could then fail in the app. The app's workspace sets coven's
  `LIBSQLITE3_FLAGS`, `SQLITE_DEFAULT_MEMSTATUS=0 -USQLITE_TEMP_STORE
  -DSQLITE_TEMP_STORE=1 -DSQLITE_STMTJRNL_SPILL=126976
  -DSQLITE_ENABLE_MEMORY_MANAGEMENT -DSQLITE_MAX_EXPR_DEPTH=4000`.
- *SQLite settings* tune the store's connections.
  `CovenBuilder::sqlite_settings` takes sqlive's `SqliteSettings`, which coven
  re-exports with the types of its fields; [sqlive's spec, section
  10](../crates/sqlive/SPEC.md#sqlites-settings) lists every SQLite setting,
  which ones the app can choose, and why the rest are fixed, and §4 says which
  of the fixed ones coven's guarantees rest on. Coven passes the settings to the
  writer and readers of a writable handle, and to every connection of a
  read-only one. The connection that writes a staging file
  ([§16.2](coven.md#162-taking-a-snapshot)) gets them too, except that the file
  has no auto-vacuum, its connection never spills its cache, its journal is in
  memory, and nothing syncs it. Connections coven opens to its other files, such
  as `inputs.db` beside the database, keep SQLite's defaults, with the same
  `checkpoint_fullfsync` on macOS and iOS and sqlive's own checkpoints and
  `journal_size_limit`.
- Coven creates its temporary triggers, the tables the writer keeps for
  staging each slot's rows, and the tables the writer and each reader keep for
  evaluating rules (§9), after `temp_store` applies, since changing it drops
  temporary objects. A connection keeps its tables rather than making them per
  slot: creating or dropping a temporary table makes SQLite parse and plan every
  prepared statement again. The writer empties its staging tables after each
  slot, a reader's read transaction rolls back what it put in its tables, and
  each evaluation on the writer replaces the row the last one left. Coven's own
  `inputs.db` connection keeps its temporary tables in files (§21.2).
- sqlive checkpoints the WAL itself, off the commit path, once it holds
  `wal_autocheckpoint` pages not yet copied, 1,000 when unset, and
  `WalAutocheckpoint::Off` leaves checkpoints to the app. A checkpoint that
  fails other than on a busy or locked database fails the handle with
  `DbError::CheckpointFailed` until the store is reopened, and one that panics
  fails it with the bug, which the bug sink hears once, and every later call
  and live query with `DbError::StoreFailed` (§4, E15). A read-only handle's
  cache connection, the only one of its connections that commits, checkpoints
  as it commits at `wal_autocheckpoint`'s size.
- `sqlite_settings()` on either handle reads back the settings SQLite has in
  effect, as sqlive's `sqlite_settings` does, with sqlive's checkpoint size
  read from the readers. A value larger than SQLite can hold fails the open with
  `DbError::SqliteSettingOutOfRange`.
- The page size and auto-vacuum mode apply only when the store's database is
  created, by whichever call creates it: creating, joining, restoring or
  resetting. A store keeps the ones it was created with.
- `checkpoint(mode)` checkpoints the store's WAL on the writer, between writes,
  as sqlive's `wal_checkpoint` does, and returns what SQLite reports. A store
  created with `AutoVacuum::Incremental`, which is the mode where the app sets
  none, gives back the free pages past 4 MiB each time a claim of writes lands
  (§4); `Off` and `Full` keep their SQLite meaning and coven runs no vacuum on
  them. `incremental_vacuum` stays the app's call for the rest.
- `release_memory()` frees the cached pages no statement is using, as SQLite's
  `sqlite3_db_release_memory` does, once, on an idle reader, which frees the
  pages of every connection and of every store the process has open (§4). A
  host calls it when the OS warns of low memory and when the app goes to the
  background: on Android from `onTrimMemory`, whose `TRIM_MEMORY_UI_HIDDEN` and
  `TRIM_MEMORY_BACKGROUND` levels report the app leaving the screen and waiting
  in the background; on iOS on `didReceiveMemoryWarningNotification` and
  `didEnterBackgroundNotification`. A desktop app needn't. It is safe at any
  time and never waits for a write.
- Of SQLite's settings with no field, coven keeps its own versions in
  `application_id` and `user_version` (E13); the app names a temporary folder
  for the process with `Coven::set_temporary_directory`, before the first store
  opens; and `checkpoint`, `incremental_vacuum` and `release_memory` on the
  handle run SQLite's `wal_checkpoint`, `incremental_vacuum` and
  `shrink_memory`. A statement that meets damage fails with
  `DbError::DamagedDatabase` (§19.3).
- *Collations* are the app's own orders for text, which its SQL names with
  `COLLATE` ([§4](coven.md#4-writing-locally)). `CovenBuilder::collation(name,
  version, compare)` adds one; `compare` takes two strings and returns their
  `Ordering`. Coven registers every collation on each connection it opens to the
  store's database, before any app SQL runs there: the writer, the readers, and
  every connection of a read-only handle. So every builder that opens the store,
  a widget's read-only one included, registers the same collations.
- An order is part of the store's schema. At one `version`, `compare` must be
  deterministic, the same on every device and in every app version that
  registers that version, and a total order. Every change to the order takes a
  new version. A writable open whose version differs from the one the store's
  indexes were built with, or that has none recorded, rebuilds every index in
  that order and records the version, in one transaction before the app's
  migrations; one whose versions match rebuilds nothing.
- A version can't change while a CHECK or generated column of any table, or a
  unique index of a synced table, uses the collation, by naming it or reading a
  column declared in it: the writable open fails with
  `DbError::VersionChangeRefused` and changes nothing. To change such an order,
  the app registers a new name, migrates to it, and keeps registering the old
  one at its version. A new version also may not change whether a term or the
  condition of a synced table's plain index fails with an SQL error on a row,
  since such a failure takes the row out
  ([§9.3](coven.md#93-rows-that-fail-the-schema)). A unique index of a local
  table that the new order makes hold two equal values fails the rebuild with
  SQLite's constraint error, and the open with it. A read-only open, which can't
  rebuild, fails with `DbError::VersionNotRebuilt` when it registers another
  version than the store's indexes were built with.
- SQLite compares collation names without regard to case. A name that is one of
  SQLite's own, `BINARY`, `NOCASE` or `RTRIM`, fails the open with
  `DbError::ReservedCollation`, and a name given twice with
  `DbError::DuplicateCollation`. SQLite refuses any statement that needs a
  collation the app didn't register, including the statistics a writable open,
  or a run while the store stays open, gathers for a table with an index in
  it. A panic in `compare` ends the
  process: SQLite has no way for a comparison to fail.
- *Functions* are the app's own scalar functions, which its SQL calls by name
  ([§4](coven.md#4-writing-locally)). `CovenBuilder::function(name, arguments,
  determinism, compute)` adds one taking exactly `arguments` arguments;
  `compute` reads them from its `FunctionArguments` and returns a value that
  converts into `types::Value`, or an error that fails the statement calling
  it. `FunctionArguments` holds only the arguments: the connection running the
  statement stays coven's. Coven registers every function on the same connections as the
  collations. Every app function is marked safe for triggers and views.
- `Determinism::Deterministic { version }` lets SQLite use the function in an
  index, a partial index's condition, a CHECK and a generated column, and to
  call it once for repeated arguments; `Determinism::Nondeterministic` refuses
  it there, and has no version. A deterministic function the schema uses is
  part of the store's schema, like an order: at one version, the same arguments
  give the same result, or are refused, on every device and in every app
  version. Every change to its results takes a new version, which rebuilds
  exactly the indexes that call it, in their terms or condition, and is refused
  or required as for a collation. A new version may not change whether a term or
  the condition of a synced table's plain index fails on a row, even where the
  function itself refuses no argument. A call counts as SQLite resolves it:
  `x REGEXP y` calls `regexp`. Where a merged row's values make a CHECK, a
  generated column or an index of a synced table call a function that refuses
  them, coven takes the row out
  ([§9.3](coven.md#93-rows-that-fail-the-schema)).
- A writable open whose SQLite is another version than the one that last
  opened the store for writing rebuilds every expression index, coven's own
  included, and records the version, in the transaction that rebuilds for
  the app's versions, before its migrations
  ([§4](coven.md#4-writing-locally)). SQLite 3.53 writes more digits when it
  turns a number into text, so an index on `CAST(rating AS TEXT)` that 3.52
  built misses rows. A new store records the SQLite that created it, and a
  read-only open doesn't compare it.
- SQLite compares function names without regard to case. A name SQLite or coven
  already has, or one starting with `coven_` or `_coven_`, fails the open with
  `DbError::ReservedFunction`, and a name given twice with
  `DbError::DuplicateFunction`. A deterministic function takes at least one
  argument; one that takes none is a constant, and fails the open with
  `DbError::ConstantFunction`. `regexp` is the app's to define: SQLite has
  none, and `x REGEXP y` calls `regexp(y, x)`. SQLite refuses any statement
  that calls a function the app didn't register, such as a write to a table
  with an index on it. A panic in `compute` ends the process.
- *Key custody* is where this device keeps the store keys and circle keys it has opened
  ([§12.2](coven.md#122-exposure-and-which-key-new-data-uses)): every key it has used, so it reads
  writes made under older ones.
- *Identity custody* keeps the stable member id and held private pairs,
  including historical credentials and a pending replacement candidate
  ([Appendix D](coven.md#appendix-d-cryptography-and-keys-reference)).
- CloudKit is a built-in provider on Apple platforms (§20.2). The app supplies
  the container identifier and its iCloud entitlement; coven-storage calls
  Apple's CloudKit framework through `objc2-cloud-kit`. Native failures retain
  their cause in `StorageError::Provider`. On other platforms, setup returns
  `StorageFailure::ProviderUnavailable`; in a Mac program without the entitlement,
  setup returns `StorageFailure::InvalidConfiguration` (§20.2).
- Dropbox, OneDrive and S3 are reached over HTTPS through clients built one
  way, which check each server's certificate with the platform's own verifier
  (`rustls-platform-verifier`). So coven trusts what the device trusts, the
  same for every provider ([Appendix F.1](coven.md#f1-crates)). A verifier that
  cannot start is `StorageFailure::InvalidConfiguration`.
- On Android the verifier asks the JVM. Coven starts it itself, once per
  process, before it builds the HTTPS client, from the JVM and the `Context` the
  app gives `ndk-context`, as the network watch and Block Store use them; the
  app packages the verifier's Android classes and calls nothing. A verifier
  that can't start fails the storage call with
  `StorageFailure::InvalidConfiguration`, its JNI cause kept, where an
  uninitialized verifier would have panicked at the first HTTPS connection.
- On Android, an app built with coven's `block-store` feature keeps the
  person's saved restore codes in Google's Block Store
  ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)), calling
  Google Play services through JNI with the context the app gives `ndk-context`
  for the keystore. The app adds
  `com.google.android.gms:play-services-auth-blockstore` to its dependencies,
  and keeps its classes if it shrinks code. Without them, building the
  keychain fails with `KeyError::Unavailable` naming the missing class. On a
  phone without Google Play services, coven keeps no saved entries. Each call
  waits on Google's `Tasks.await`, which Android refuses on the main thread, so
  such a call made there fails with `KeyError::Keychain`.
- On Android, an app built without the `block-store` feature, which is off
  unless the app turns it on, adds no library of Google's for coven's keychain.
  Coven keeps no saved entries for it, as on a phone without Google Play
  services.
- On Android, coven watches the device's network through
  `ConnectivityManager` (E5). A callback the platform calls must be a Java
  class, which JNI can't define, so coven ships one, compiled, as an Android
  library: a Maven repository in coven-foundation's `android/maven` folder, with
  `fm.coven:coven-network` in it. The app adds that folder as a repository,
  found through `cargo metadata` as the verifier's is, and the library to its
  dependencies; its manifest asks for `ACCESS_NETWORK_STATE`, which merges
  into the app's. Coven loads the class through the app's class loader, with
  the context the app gives `ndk-context`, and registers its native methods
  itself, so the app writes no JNI. Without the library, opening fails with
  `CovenError::NetworkWatch` naming the missing class. The library is
  committed, and `scripts/build-android-library.py` rebuilds it from the Java
  source beside it after that source changes; the build gives the same bytes
  for the same source.
- On Apple platforms coven links Network.framework; on Windows it uses
  `Windows.Networking.Connectivity`; on Linux it talks to NetworkManager over
  the system bus, and works without it (E5).
- Opening reads the build of coven from the identifier that the linker wrote
  into the binary that holds coven's code
  ([§19.1](coven.md#191-what-the-app-sees)). The app links that binary with
  the identifier: the Mach-O `LC_UUID` on Apple platforms, a build id
  (`--build-id`) on Android and Linux, and a CodeView record (`/DEBUG`) on
  Windows. A binary without one fails every open with
  `CovenError::BuildIdentity`.

```rust
/// A store's UUID, independent of its name and location (E1).
/// ToSql/FromSql bind/read its 16 bytes.
pub struct StoreId(pub Uuid);

/// Circle UUID; ToSql/FromSql bind/read canonical text, as `coven_circles`
/// holds it (§15.5, E4).
pub struct CircleId(pub Uuid);

/// ToSql/FromSql for canonical UUID text; bare rusqlite UUIDs bind as BLOBs.
pub struct UuidText(pub Uuid);

/// Text that names none of a type's values: what `FromStr` returns, and
/// what `FromSql` fails with, for `MemberRole`, `DeviceState` and
/// `CloudProvider`, which coven's columns hold by name (E4).
pub struct UnknownName {
    /// What the text was read as, such as "member role".
    pub kind: &'static str,
    pub text: String,
}

/// The wall clock used for timestamps (§7.2).
pub trait Clock: Send + Sync {
    /// The wall clock's current time.
    fn now(&self) -> SystemTime;
    /// Monotonic elapsed time, including system sleep; readings never decrease.
    /// Only differences between readings of this clock are meaningful.
    fn elapsed(&self) -> Duration;
    /// End once `duration` of elapsed time has passed: a deadline work
    /// races, such as a sign-in's wait for its callback or a stalled
    /// transfer's, or an interval, such as the idle time between passes.
    /// Controlled clocks override this to wait for their supplied time.
    fn deadline(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(duration))
    }
    /// Wait out `wait` before trying again: a backoff, a provider's
    /// cooldown, or the spacing between requests coven chose. It passes as
    /// a deadline of the same length does, which is all an app's clock
    /// needs; a test's clock may move its time to the wait's end as coven
    /// arms it, since no work races it.
    fn wait_out(&self, wait: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.deadline(wait)
    }
    /// Wait until the wall clock reads `at` or later, by running or by being
    /// set past it; a time already reached ends the wait at once, and a
    /// clock set back moves the wait's end with it. The clock itself says
    /// when it reaches `at`: nothing reads it again on a timer. A clock that
    /// can't say fails the wait (§13.2). Required: every clock answers it.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>>;
}

/// A clock couldn't wait for a wall-clock time (§13.2): the system refused
/// its timer, or the clock has none. Each failure keeps its cause as the
/// error's source.
#[derive(Clone, Debug)]
pub enum WallTimerError {
    /// The clock has no timer for a wall-clock time: a platform without one,
    /// or a clock that can't say when its reading reaches it.
    NoTimer,
    /// The time is past what the system's wall timer holds; `source` is the
    /// failed conversion where the timer takes the time as another integer.
    OutOfRange { source: Option<TryFromIntError> },
    /// The system couldn't create its timer source.
    TimerSource,
    /// A call that arms or waits on the system's timer failed.
    System { call: &'static str, source: Arc<std::io::Error> },
    /// An app's own clock failed to wait; `clock` builds it.
    Clock(Arc<dyn Error + Send + Sync>),
}

impl WallTimerError {
    pub fn clock(failure: impl Error + Send + Sync + 'static) -> Self;
}

/// A shared clock supplied when opening a store (Appendix F.2).
pub type ClockRef = Arc<dyn Clock>;

/// The system wall clock used unless the app supplies another (E1).
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime;
    fn elapsed(&self) -> Duration;
    /// The system's own timer for an absolute wall-clock time, which the
    /// system moves when its clock is set: a timerfd on `CLOCK_REALTIME`
    /// with `TFD_TIMER_ABSTIME` on Linux and Android, a libdispatch timer
    /// started at a `dispatch_walltime` on Apple platforms, and a waitable
    /// timer with an absolute due time on Windows. Elsewhere, as on the
    /// BSDs, the wait fails. A time at or before the epoch has passed and
    /// arms no timer.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>>;
}

/// Installations for application tests, built in place of `Coven::new`: an
/// isolated in-memory keychain and a network the test drives. The network
/// starts usable and unmetered; each installation has its own. Coven's
/// in-memory-keychain feature builds these and `HeardBugs`, so an app's debug
/// build can use them without the rest of the test-utils feature, which
/// includes it.
#[cfg(feature = "in-memory-keychain")]
impl Coven {
    /// An installation with its stores under `app_dir`, no device-only
    /// entries and none of the person's entries. Its bug sink is a
    /// `HeardBugs` no test can take from, so any bug coven reports to it
    /// fails the test.
    pub fn in_memory(app_dir: PathBuf) -> Self;

    /// `in_memory`, whose bugs in work nobody waits for go to `bugs`, for a
    /// test that hears them (E15).
    pub fn in_memory_reporting_to(app_dir: PathBuf, bugs: coven::task::BugSinkRef) -> Self;

    /// `in_memory`, whose bugs go to `bugs` and whose places for open files are
    /// `files`: the budget an app's test shares with its own reads of files, so
    /// it cannot give coven and the app two budgets. The other constructors
    /// give each installation a budget of its own of 64 places, as another
    /// device is another process.
    pub fn in_memory_sharing(
        app_dir: PathBuf,
        bugs: coven::task::BugSinkRef,
        files: FileBudget,
    ) -> Self;

    /// `in_memory`, whose device-only entries are the ones
    /// `save_device_keychain` saved at `path`: the same device again, which
    /// opens the stores it had, as a test reopens a kept copy of a store in
    /// another process. Its person entries start empty. A file that call
    /// didn't write fails with `KeyError::Material`.
    pub fn in_memory_with_saved_keychain(app_dir: PathBuf, path: &Path) -> Result<Self, KeyError>;

    /// `in_memory_with_saved_keychain`, whose bugs go to `bugs` and whose
    /// places for open files are `files`, as `in_memory_sharing` gives them:
    /// the installation of a test that reopens a kept copy of a store beside
    /// a bug sink and a budget its other parts share.
    pub fn in_memory_with_saved_keychain_sharing(
        app_dir: PathBuf,
        path: &Path,
        bugs: coven::task::BugSinkRef,
        files: FileBudget,
    ) -> Result<Self, KeyError>;

    /// An installation on an Android phone: the person's entries behave as
    /// Block Store keeps them, this phone's own, with its limits (§13.1).
    pub fn with_block_store(app_dir: PathBuf) -> Self;

    /// Another device of the same person, its stores under `app_dir`: its own
    /// empty device-only keychain. It shares the person's entries with this
    /// one as iCloud Keychain would, or with Block Store has its own, empty
    /// (§13.1). It shares this one's bug sink, as do the next two.
    pub fn another_device(&self, app_dir: PathBuf) -> Self;

    /// A new phone set up from this one by direct transfer, its stores under
    /// `app_dir`: a copy of its Block Store entries. Requires `with_block_store`.
    pub fn set_up_new_device(&self, app_dir: PathBuf) -> Self;

    /// A new phone set up from this phone's last cloud backup, its stores
    /// under `app_dir`: the Block Store entries it holds. Requires
    /// `with_block_store`.
    pub fn restore_new_device_from_cloud(&self, app_dir: PathBuf) -> Self;

    /// Google's periodic cloud backup of this phone's Block Store: the entries
    /// stored while end-to-end encryption was available.
    pub fn back_up_to_cloud(&self);

    /// Whether this phone's cloud backup would be end-to-end encrypted: it has
    /// a screen lock. A new installation starts with one.
    pub fn set_end_to_end_encryption(&self, available: bool);

    /// Create through the production builder, then close for a reopening fixture.
    pub async fn create_closed_store(
        &self,
        name: &str,
        ids: IdSourceRef,
    ) -> Result<StoreDir, StoreCreationError>;

    /// Publish a directory fixture without a database or member custody.
    pub fn create_store_dir(
        &self,
        id: StoreId,
        ids: &dyn IdSource,
    ) -> Result<StoreDir, DirectoryCreationError>;

    /// The device moves to another usable network: a network report (E5).
    pub fn join_network(&self, metered: bool);

    /// The device moves to a cellular network, which is metered: a network
    /// report.
    pub fn join_cellular_network(&self);

    /// The device loses its network: no report.
    pub fn lose_network(&self);

    /// The platform fails to say what the device's network is: coven can't
    /// tell, and calls it metered, until the test says again.
    pub fn network_cannot_tell(&self);

    /// The device's network turns metered or unmetered: no report.
    pub fn set_network_metered(&self, metered: bool);

    /// Seed the simulated OS custody as if this installation had opened keys.
    pub fn keep_store_keys(
        &self,
        directory: &StoreDir,
        keys: &StoreKeyring,
    ) -> Result<(), KeyError>;

    /// Save this installation's device-only keychain entries at `path`,
    /// replacing what is there: each store's device id, store keys and member
    /// keys, and every other entry that never leaves the device. The person's
    /// entries stay out. Nothing reaches the OS keychain.
    pub fn save_device_keychain(&self, path: &Path) -> Result<(), KeyError>;

    /// Delete this installation's storage credentials for one store, as a
    /// keychain entry deleted by hand: the location stays recorded, and the
    /// store opens with no storage set up on this device (Appendix F.4).
    pub fn lose_storage_credentials(&self, store: StoreId) -> Result<(), KeyError>;

    /// Refuse the next keychain operation before changing any stored value.
    pub fn fail_next_keychain_operation(&self);
}

/// What an in-memory installation holds: the files of each of its stores and
/// every entry of its keychain (test-utils), which a test process takes of a
/// state it built once and writes into each test's installation.
#[cfg(feature = "test-utils")]
pub struct InstallationCopy { /* private */ }

/// Why a copy of an installation could not be taken or written.
#[cfg(feature = "test-utils")]
pub enum InstallationCopyError {
    /// A store is open, so its files can't be read whole.
    Lock(StoreLockError),
    /// Reading a store's files failed.
    File(FileError),
    /// Publishing a store's directory failed, or the installation holds the
    /// store already.
    Directory(DirectoryCreationError),
}

#[cfg(feature = "test-utils")]
impl Coven {
    /// A copy of what this installation holds: the files of each store it
    /// lists and every entry of its keychain, device-only and the person's.
    /// It holds each store's writer lock while it reads the store's files, so
    /// an open store, here or in another process, refuses with
    /// `StoreLockError::AlreadyOpen`, and a store closing in this process is
    /// waited for. Panics if the keychain is the OS's.
    pub async fn copy(&self) -> Result<InstallationCopy, InstallationCopyError>;

    /// Write `copy`, which `copy` took of another installation, into this
    /// one, which then opens each of its stores as that one does: each
    /// store's files publish as creating a store publishes its directory, and
    /// the keychain's entries replace this keychain's entries of the same
    /// accounts. Refuses a store this installation holds already with
    /// `DirectoryCreationError::AlreadyExists`, having published the stores
    /// before it and written no keychain entry. Panics if the keychain is the
    /// OS's, or keeps the person's entries in another place than that one's
    /// (iCloud Keychain or Block Store).
    pub fn add_copy(&self, copy: &InstallationCopy) -> Result<(), InstallationCopyError>;
}

/// A store a test process makes once and copies for each test that asks for
/// it, a static of the app's tests (test-utils). The first copy makes the
/// store as `create_store` does, in an installation of its own, with random
/// ids and on a clock a millisecond after the Unix epoch, so every clock a
/// test runs later and each write the test makes is newer than the store's
/// first; then it closes the store and keeps its files and its device-only
/// keychain entries in memory. Every copy writes those into the test's
/// installation and opens the copy as `open` does, with every check an open
/// runs. Every copy is the same store, with the same store, member and
/// device ids and keys: an installation takes one copy at most, and a test
/// that needs two stores in one installation, or identities of its own,
/// creates each with `create_store`.
#[cfg(feature = "test-utils")]
pub struct TestStoreTemplate { /* private */ }

/// What a template store is made from: the arguments of `create_store` that
/// every copy gives again.
#[cfg(feature = "test-utils")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestStoreCreation {
    pub name: String,
    pub device_name: String,
    pub person: String,
    pub circles: Vec<String>,
}

#[cfg(feature = "test-utils")]
impl TestStoreTemplate {
    /// A template no copy has made yet.
    pub const fn new() -> Self;

    /// Open, in `installation`, a copy of the template's store, through
    /// `builder`, which configures a builder over an installation as the app
    /// does. The first call makes the store with `creation`, `circle_name`
    /// and `creating`, and a call made meanwhile waits for it; a later call's
    /// `circle_name` and `creating` don't run. A `creation` other than the
    /// first call's fails with `TestStoreError::OtherCreation`, and an
    /// installation that holds a copy already with
    /// `TestStoreError::SecondCopy`, before either writes anything.
    pub async fn copy<C, F>(
        &self,
        installation: &Coven,
        builder: impl Fn(&Coven) -> CovenBuilder,
        creation: &TestStoreCreation,
        circle_name: C,
        creating: F,
    ) -> Result<CovenHandle, TestStoreError>
    where
        C: FnOnce(MemberId) -> String + Send + 'static,
        F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static;
}

/// Why a copy of a template store did not open.
#[cfg(feature = "test-utils")]
pub enum TestStoreError {
    /// Making the template store failed.
    Creation(StoreCreationError),
    /// Closing the template store once made failed.
    Close(SyncError),
    /// The template was made from other arguments than this copy gives.
    OtherCreation { made: TestStoreCreation, asked: TestStoreCreation },
    /// The installation holds a copy of the template's store already.
    SecondCopy(StoreId),
    /// Reading the template store's files, or removing its installation,
    /// failed.
    File(FileError),
    /// Publishing the copy's directory in the installation failed.
    Directory(DirectoryCreationError),
    /// Opening the copy failed.
    Open(CovenError),
}

/// Application storage fixtures, available with coven's test-utils feature.
/// MemoryStorage implements StorageConnector: pass Arc<MemoryStorage> to the builder.
/// Its builder configures the provider location, clock, transfers and listing pages.
/// Clones retain objects; for_device gives another connection to those objects.
/// MemoryLocations is a StorageConnector that gives each location it is asked
/// for its own in-memory storage, and every call that names a location reaches
/// the same objects. storage(config) returns that location's storage itself, so
/// a test can give another account or another network a connection to it, or
/// set its faults.
/// MemoryLocations::copy() returns a MemoryLocationsCopy, plain data that no
/// clock or connection times: what each of its storages durably holds, its
/// objects, its uploads in progress, the accounts it gives access to and the
/// access it retained, its folder's name and location marker, and the id its
/// next object or upload takes. add_copy(copy) adds a new storage for each of
/// copy's, timed by these locations' clock, and adds none, failing with
/// InvalidConfiguration, when these locations already serve one of copy's
/// locations. A write to a new storage leaves the storage it was copied from as
/// it was, and its requests, faults, gates, holds and sign-ins start as a new
/// storage's do: a test process builds a state once and copies it for each test.
/// MemoryStorage::copy() returns the same data for one storage. hold(copy) puts
/// it in a storage that a test built with its own choices, such as a clock or a
/// transfer limit, and the storage keeps those choices. hold panics when the
/// storage already holds an object or an upload, or when the copy is of storage
/// at another location.
/// Faults and BodyFailure inject request and response-body failures, and
/// MemoryRequest records the attempted calls. Storage supplies reads and listings.
/// While Faults::refuse_writes is set, each call that would change what the
/// storage holds fails and reads go through.
/// hold_creations, gate_creations, gate_parts and gate_reads take the test's
/// barrier or semaphore, which holds each create, part or read until the test
/// releases it.
/// The hold_next_* calls and hold_body_at stop one request, or one body at
/// an offset, tell the test it arrived, and wait for the test to resume it.
/// wait_for_object resolves once the provider holds an object at a path the
/// test accepts; a request is recorded as it goes out, before its object is
/// stored, so the request trace can't tell that.
#[cfg(feature = "test-utils")]
pub use coven_storage::test_utils::{
    BodyFailure, Faults, MemoryLocations, MemoryLocationsCopy, MemoryProvider,
    MemoryRequest, MemoryStorage, MemoryStorageBuilder,
};
#[cfg(feature = "test-utils")]
pub use coven_storage::Storage;

/// A controlled clock; forward settings advance elapsed time and wake sleepers.
#[cfg(feature = "test-utils")]
pub struct FixedClock(/* private */);

#[cfg(feature = "test-utils")]
impl FixedClock {
    /// A clock initially set to `now`.
    pub fn new(now: SystemTime) -> Self;

    /// Set the time every subsequent read returns, including a backward jump.
    pub fn set(&self, now: SystemTime);

    /// Move the time forward by exactly `by`: elapsed time gains `by` whole,
    /// whatever resolution the platform's `SystemTime` has.
    pub fn advance(&self, by: Duration);

    /// How many deadlines and waits have begun on this clock so far.
    pub fn sleeps_begun(&self) -> u64;

    /// Wait until a deadline or wait begins after the first `seen`, and
    /// return how many have begun and the latest one's end by `elapsed`, so
    /// a test can set the clock to exactly the wait the code armed.
    pub fn sleep_begun_after(&self, seen: u64)
        -> impl Future<Output = (u64, Duration)> + Send + 'static;
}

/// A `FixedClock` whose backoffs pass as the code arms them: `wait_out` advances
/// the fixed clock by the wait. Deadlines and idle intervals end only
/// when the test moves the clock, as does every wait once held.
#[cfg(feature = "test-utils")]
pub struct PollingClock(/* private */);

#[cfg(feature = "test-utils")]
impl PollingClock {
    /// A polling clock over `clock`, which it moves.
    pub fn new(clock: Arc<FixedClock>) -> Self;

    /// End later waits by the test's moves of the fixed clock alone.
    pub fn hold_waits(&self);

    /// Pass later waits as the code arms them again.
    pub fn release_waits(&self);

    /// Each backoff, cooldown or spacing the code armed, in order.
    pub fn waited(&self) -> Vec<Duration>;
}

/// Deterministic test ids, starting at one.
#[cfg(feature = "test-utils")]
pub struct SequentialIds(/* private */);

#[cfg(feature = "test-utils")]
impl SequentialIds {
    /// A sequence whose first UUID's payload and first device id are one.
    pub fn new() -> Self;

    /// How many ids this sequence has made.
    pub fn made(&self) -> u64;

    /// Go on as a sequence that has made `made` ids: the next id is the one
    /// after them. Panics when this sequence has made more, since it would
    /// make some of them again.
    pub fn skip_to(&self, made: u64);
}

#[cfg(feature = "test-utils")]
impl Clock for FixedClock {
    fn now(&self) -> SystemTime;
    fn elapsed(&self) -> Duration;
    /// Ends when a setting advances elapsed time past it; `wait_out` is a
    /// deadline here too.
    fn deadline(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>>;
    /// Ends when a setting reaches `at`; settings before it, forward or
    /// back, leave it waiting.
    fn sleep_until(
        &self,
        at: SystemTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), WallTimerError>> + Send>>;
}

#[cfg(feature = "test-utils")]
impl IdSource for SequentialIds {
    fn new_id(&self) -> Uuid;
}

#[cfg(feature = "test-utils")]
/// What stands at a name at the top of the signed-in Dropbox.
pub enum DropboxName {
    /// Nothing has the name.
    Free,
    /// A file or folder has it.
    Taken {
        /// The shared folder's id, when what has the name is a shared folder.
        shared_folder_id: Option<String>,
    },
}

#[cfg(feature = "test-utils")]
/// A shared folder Dropbox made: its id and its setup location, both from
/// Dropbox's answer.
pub struct DropboxSharedFolder { /* private fields */ }

#[cfg(feature = "test-utils")]
impl DropboxSharedFolder {
    /// The shared folder's id.
    pub fn shared_folder_id(&self) -> &str;
    /// The folder's name and setup location.
    pub fn folder(&self) -> &StorageFolder;
    /// The folder's name and setup location, taken from the shared folder.
    pub fn into_folder(self) -> StorageFolder;
}

#[cfg(feature = "test-utils")]
/// What Dropbox answered a request to make a shared folder.
pub enum DropboxShare {
    /// The folder is made and shared.
    Shared(DropboxSharedFolder),
    /// Dropbox runs the request as the job with this id.
    Job(String),
    /// A shared folder already has the name.
    AlreadyShared,
}

#[cfg(feature = "test-utils")]
/// How following a sharing job ended.
pub enum DropboxShareJob {
    /// It made and shared the folder.
    Shared(DropboxSharedFolder),
    /// It failed, with the failure Dropbox names.
    Failed(StorageError),
    /// Dropbox no longer knows the job, so it can't say how it ended.
    Forgotten,
}

#[cfg(feature = "test-utils")]
/// One location's watch of the account its provider signs in to outside
/// coven, as the person signs in to iCloud in the device's settings. The
/// platform's registration ends as the watch drops.
pub struct AccountWatch { /* private */ }

#[cfg(feature = "test-utils")]
impl AccountWatch {
    /// Resolves once the account has changed after the change this last
    /// resolved for, or after the watch started; never once no change can be
    /// heard.
    pub async fn changed(&mut self);
}

#[cfg(feature = "test-utils")]
/// Constructs provider connections without committing settings or credentials.
/// Tests replace the connection boundary with in-memory storage.
#[async_trait]
pub trait StorageConnector: Send + Sync {
    /// Read the signed-in account's display label before recording a member's location.
    async fn account_label(
        &self,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<String, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Read the signed-in OneDrive root.
    async fn onedrive_root(
        &self,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Read all immediate OneDrive child folders.
    async fn onedrive_folders(
        &self,
        _parent: &StorageConfig,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<Vec<StorageFolder>, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Create a OneDrive folder without renaming or replacing an occupied name.
    async fn create_onedrive_folder(
        &self,
        _parent: &StorageConfig,
        _name: &str,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<StorageFolder, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Read all shared Dropbox namespaces.
    async fn dropbox_shared_folders(
        &self,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<Vec<StorageFolder>, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// What stands at `name` at the top of the signed-in Dropbox.
    async fn dropbox_name(
        &self,
        _name: &str,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<DropboxName, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Ask Dropbox to make a folder named `name` at the top of the signed-in
    /// Dropbox and share it. The request shares a folder that already has
    /// the name, so the caller looks the name up first.
    async fn share_dropbox_folder(
        &self,
        _name: &str,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<DropboxShare, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Follow a Dropbox sharing job until Dropbox reports its end. An error
    /// is a status check's, which leaves the job's end unknown.
    async fn follow_dropbox_share(
        &self,
        _job: &str,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<DropboxShareJob, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// The shared folder `shared_folder_id`, named `name` at the top of the
    /// signed-in Dropbox, when this account owns it and it holds nothing.
    async fn untouched_dropbox_folder(
        &self,
        _name: &str,
        _shared_folder_id: &str,
        _auth: ProviderAuth,
        _cooldown: Arc<dyn Cooldown>,
    ) -> Result<Option<DropboxSharedFolder>, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }

    /// Create the owner's CloudKit location from the entitled container.
    /// A connector without native CloudKit support refuses this capability.
    async fn prepare_cloudkit(
        &self,
        _container: &str,
        _store: StoreId,
    ) -> Result<StorageConfig, StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }
    /// Watch the account that `config`'s provider signs in to outside coven,
    /// which the app hears nothing about, as the person signs in to iCloud in
    /// the device's settings: none for a provider with no such account. A
    /// panic hearing a change goes to `bugs`.
    fn watch_account(&self, _config: &StorageConfig, _bugs: &BugSinkRef) -> Option<AccountWatch> {
        None
    }
    /// Validate settings and wrap the selected native provider once. The caller
    /// verifies the connection before publication. Every request waits for
    /// the store's shared `cooldown`; a rejected OAuth token is refreshed in
    /// the sign-in's custody (§20.2). The connection writes for `device`. A
    /// setup call makes a connection of its own beside it for its requests
    /// (§20.8).
    async fn connect(
        &self,
        config: StorageConfig,
        auth: coven_storage::ProviderAuth,
        device: DeviceId,
        publications: Arc<dyn coven_storage::PublicationGate>,
        cooldown: Arc<dyn coven_storage::Cooldown>,
        transfers: Arc<coven_storage::TransferBudget>,
    ) -> Result<Arc<coven_storage::StorageConnection>, StorageError>;
    /// Probe an S3 location's service (§20.7), writing only fresh objects under
    /// the store's `.coven-check/<run>/` prefix for `runs.run` and deleting
    /// them, also on failure, then removing what each of `runs.earlier`
    /// left there. The caller recorded `runs.run` before calling; the answer
    /// names the runs whose probes and uploads are confirmed gone.
    /// A connector without native S3 refuses this capability. A rate-limited
    /// probe is sent again while setup's `waits` allow (§20.8).
    async fn detect_s3(
        &self,
        _config: StorageConfig,
        _credentials: S3Credentials,
        _store: StoreId,
        runs: &S3DetectionRuns,
        _waits: &SetupWaits,
    ) -> S3DetectionRun {
        S3DetectionRun::unwritten(runs, Err(StorageFailure::ProviderUnavailable.into()))
    }
    /// Before a store's first setup at a location it needs to itself (a
    /// Dropbox shared folder, a OneDrive folder, or an S3 bucket), refuse a
    /// location whose root holds anything outside the store's folder or the
    /// `coven-location` marker (§20.3).
    /// Reads only. A connector without that provider refuses this capability.
    /// A rate-limited listing is sent again while setup's `waits` allow.
    async fn check_new_store(
        &self,
        _config: StorageConfig,
        _auth: ProviderAuth,
        _store: StoreId,
        _waits: &SetupWaits,
    ) -> Result<(), StorageError> {
        Err(StorageFailure::ProviderUnavailable.into())
    }
}

/// The source of new ids, the app's or `UuidIds` by default (Appendix F.2).
pub trait IdSource: Send + Sync {
    /// A fresh UUID; distinct calls must yield distinct ids.
    fn new_id(&self) -> Uuid;
    /// The default implementation derives a fresh 64-bit device id from this source (§10.4).
    fn new_device_id(&self) -> DeviceId;
}

/// A shared source of ids (Appendix F.2).
pub type IdSourceRef = Arc<dyn IdSource>;

/// Random UUIDv4 ids, independent of the clock (E1).
pub struct UuidIds;

impl IdSource for UuidIds {
    fn new_id(&self) -> Uuid;
}

/// One store's directory; its path and store id are private (E1).
pub struct StoreDir { /* private fields */ }

/// This app's stores on this device: the app directory each has its own
/// directory under, the OS keychain service their keys and secrets are kept
/// under, and the device's network (E1).
#[derive(Clone)]
pub struct Coven { /* private fields */ }

/// A store on this device (E1).
pub struct StoreInfo {
    /// The store's identity.
    pub id: StoreId,
    /// The current name from this device's committed database state. While
    /// a replacement is unfinished, the name its new installation loaded.
    pub name: String,
    /// The work that must finish before the store opens; `None` when none is.
    pub unfinished: Option<Unfinished>,
}

/// Work on a store that must finish before it opens (E1).
pub enum Unfinished {
    /// A replacement of this device's installation, which the call it names
    /// finishes, or `CovenBuilder::resume_replacement` (§19.3).
    Replacement(ReplacedBy),
    /// This device is deleting the store and leaving it, its removal
    /// journaled or about to be: `CovenBuilder::resume_deletion` finishes it
    /// (§11.6).
    Deletion,
}

/// The call that began a replacement, and the only call that finishes it (§19.3).
pub enum ReplacedBy {
    /// `CovenBuilder::reset_device`, which keeps the old copy for inspection.
    Reset,
    /// `CovenBuilder::restore_device`, which commits the restore code's member
    /// keys and removes the old copy (§13.1).
    Restore,
}

/// The opening choices for one store of a `Coven` (E1).
pub struct CovenBuilder { /* private fields */ }

/// A shared handle to the open store and its running work (Appendix F.4).
pub struct CovenHandle { /* private fields */ }

/// A handle that only reads an already open store (§4, E1).
pub struct CovenReadHandle { /* private fields */ }

/// The schema the app's build compiled its statements against (§4.2), made
/// once from its build's fingerprint texts. Clones are the same value.
#[derive(Clone)]
pub struct CompiledSchema { /* private fields */ }

impl CompiledSchema {
    /// The schema that `texts` give together: the whole setup's fingerprint,
    /// or the pieces of the parts the store creates. A text that is no
    /// fingerprint this coven's sqlive writes, or two that give one entry
    /// otherwise, fail with `UnusableFingerprint`.
    pub fn new(texts: &[&str]) -> Result<Self, UnusableFingerprint>;
}

/// A table's name, key, audience, file and shared-trigger declarations (E2).
pub struct SyncedTable { /* private fields */ }

/// A numbered database migration and its optional received-write conversion (§18.3).
pub struct Migration { /* private fields */ }

/// A passphrase owned by custody and erased when dropped (E1).
pub struct Passphrase(/* private */);

impl Passphrase {
    /// Takes ownership of the passphrase without exposing it again.
    pub fn new(secret: String) -> Self;
}

/// The member's Ed25519 and X25519 pairs, erased when dropped (Appendix D).
pub struct MemberKeys { /* private fields */ }

/// Stable member id and held private pairs, including historical credentials
/// and a durable replacement candidate. Applied slots select current authority (§12.3).
/// Private material is erased when dropped.
pub struct MemberIdentity { /* private fields */ }

/// A store's identified 32-byte key (§12), erased on drop.
/// Cloning supplies an independent unlocked snapshot to in-memory custody.
pub struct StoreKey { /* private */ }

impl StoreKey {
    /// Make random key material for an identity supplied by the id source.
    pub fn generate(id: KeyId) -> Result<Self, CryptoError>;

    /// Import a store key opened from custody or a member's sealed copy (§12.1).
    pub fn from_bytes(id: KeyId, bytes: [u8; 32]) -> Self;

    /// The id named by the entry introducing this key, which the id source supplied (§12.1).
    pub fn id(&self) -> KeyId;

    /// SHA-256 of the exact key bytes, committed inside its introducing entry (§12.1).
    pub fn hash(&self) -> [u8; 32];

    /// Check the hash committed by an authorized introduction before accepting this key.
    pub fn check_hash(&self, expected: &[u8; 32]) -> Result<(), MaterialError>;

    /// Derive separate encryption and authorship keys.
    pub fn derive(&self) -> coven_crypto::DerivedKeys;
}

/// One circle's identified 32-byte key, introduced by creation or rotation (§12.1).
/// Cloning supplies an independent unlocked snapshot to in-memory custody.
pub struct CircleKey { /* private */ }

impl CircleKey {
    /// Make a circle key using the operating system's randomness.
    pub fn generate(circle: CircleId, id: KeyId) -> Result<Self, CryptoError>;

    /// Import a circle key opened from custody or a member's sealed copy.
    #[cfg(feature = "test-utils")]
    pub fn from_bytes(circle: CircleId, id: KeyId, bytes: [u8; 32]) -> Self;

    /// The circle whose rows this key protects; file keys travel inside those rows.
    pub fn circle(&self) -> CircleId;

    /// The id named by the entry introducing this key, which the id source supplied.
    pub fn id(&self) -> KeyId;

    /// SHA-256 of the exact key bytes, committed inside its introducing entry (§12.1).
    pub fn hash(&self) -> [u8; 32];

    /// Check the hash committed by an authorized introduction before accepting this key.
    pub fn check_hash(&self, expected: &[u8; 32]) -> Result<(), MaterialError>;

    /// Derive separate encryption and authorship keys.
    pub fn derive(&self) -> coven_crypto::DerivedKeys;
}

/// Every opened store and circle key, including older keys (§12.2, §15.5).
pub struct StoreKeyring { /* private fields */ }

/// The app's provider client ids, kept private (E10).
pub struct OAuthClients { /* private fields */ }

/// A validated encrypted-object path, beginning with its store id (§20.3).
pub struct ObjectPath { /* private fields */ }

impl ObjectPath {
    /// Parses a listed or recorded path, refusing paths outside the store's layout.
    pub fn parse(value: &str) -> Result<Self, PathError>;
    /// The path bound into the object's encryption.
    pub fn as_str(&self) -> &str;
    /// Whether this is the floor pointer's path, which permits conditional
    /// replacement.
    pub fn is_replaceable(&self) -> bool;

    /// One create-once slot in the store's shared sequence (§5).
    pub fn slot(store: StoreId, number: NonZeroU64) -> Self;

    /// The positive number of a sequence slot.
    pub fn slot_number(&self) -> Option<Slot>;

    /// The store's conditionally replaced floor pointer (§16.4).
    pub fn floor(store: StoreId) -> Self;

    /// One floor body, created once at a number of its writing device's own
    /// (§16.4).
    pub fn floor_body(store: StoreId, device: DeviceId, number: NonZeroU64) -> Self;

    /// The writer and number a floor body's path names.
    pub fn floor_body_id(&self) -> Option<(DeviceId, NonZeroU64)>;

    /// The snapshot file that a snapshot path names.
    pub fn snapshot_file_id(&self) -> Option<SnapshotFileId>;

    /// A snapshot written by a device (§16).
    pub fn snapshot(
        store: StoreId,
        audience: Audience,
        device: DeviceId,
        number: NonZeroU64,
    ) -> Self;

    /// A stored object: encrypted file bytes named by their object id (§17.5).
    pub fn file(store: StoreId, device: DeviceId, object: ObjectId) -> Self;

    /// An encrypted join request under its invite id (§13.2).
    pub fn join_request(store: StoreId, invite: InviteId) -> Self;

    /// The invite named by a join request's path.
    pub fn join_request_invite(&self) -> Option<InviteId>;

    /// The store whose objects this path names.
    pub fn store(&self) -> StoreId;

    /// The device named by a snapshot, floor body or uploaded file path.
    pub fn device(&self) -> Option<DeviceId>;

    /// The stored object's id, the last part of a stored file's path.
    pub fn object_id(&self) -> Option<ObjectId>;

    /// The canonical path components, for providers with folder objects.
    pub fn components(&self) -> Vec<&str>;

    /// The last path component.
    pub fn file_name(&self) -> &str;

    /// The provider path with a leading slash.
    pub fn absolute(&self) -> String;
}

/// A path outside the canonical object layout.
pub struct PathError;

/// A prefix of the validated object layout (§20.3).
pub struct ObjectPrefix { /* private fields */ }

impl ObjectPrefix {
    /// The prefix supplied to the provider.
    pub fn as_str(&self) -> &str;

    /// The folder this prefix names, without its closing slash, as a
    /// provider with folders names it.
    pub fn folder(&self) -> &str;

    /// All objects belonging to this store.
    pub fn all(store: StoreId) -> Self;

    /// Every stored file.
    pub fn files(store: StoreId) -> Self;

    /// The files one device uploaded (§17.5).
    pub fn device_files(store: StoreId, device: DeviceId) -> Self;

    /// Every waiting join request.
    pub fn join_requests(store: StoreId) -> Self;

    /// The store whose objects this prefix selects.
    pub fn store(&self) -> StoreId;

    /// Whether a validated path is under this prefix.
    pub fn contains(&self, path: &ObjectPath) -> bool;
}

/// A nonempty byte range, including its start and excluding its end (§17.7).
pub struct ByteRange { /* private fields */ }

impl ByteRange {
    /// Validates that the start is before the end.
    pub fn new(start: u64, end: u64) -> Result<Self, StorageError>;
    /// The first byte included.
    pub fn start(self) -> u64;
    /// The first byte excluded; a read refuses an end beyond the object.
    pub fn end(self) -> u64;
    /// The number of requested bytes, never zero.
    pub fn byte_count(self) -> u64;
}

/// A provider time: Unix seconds and a nanosecond fraction. It keeps
/// every digit the provider returned on every platform, which `SystemTime`
/// cannot: Windows counts it in 100 ns intervals (§20.5). Ordered by time.
pub struct StorageTime(/* seconds: u64, nanos: u32 */);

impl StorageTime {
    /// The Unix epoch, the earliest storage time.
    pub const UNIX_EPOCH: Self;

    /// Validates the nanosecond fraction.
    pub fn new(seconds: u64, nanos: u32) -> Result<Self, coven_format::Error>;
    pub fn seconds(self) -> u64;
    pub fn nanos(self) -> u32;

    /// The exact provider time, refusing one before the Unix epoch.
    pub fn from_system_time(time: std::time::SystemTime) -> Result<Self, coven_format::Error>;

    /// The time `since` the Unix epoch.
    pub fn since_epoch(since: std::time::Duration) -> Self;

    /// The exact time elapsed since the Unix epoch.
    pub fn elapsed_since_epoch(self) -> std::time::Duration;

    /// This time plus `duration`, or `None` past the representable range.
    pub fn checked_add(self, duration: std::time::Duration) -> Option<Self>;

    /// This time minus `duration`, or `None` before the Unix epoch.
    pub fn checked_sub(self, duration: std::time::Duration) -> Option<Self>;

    /// The exact time from `earlier` to this time, or `None` if `earlier` is later.
    pub fn duration_since(self, earlier: Self) -> Option<std::time::Duration>;
}

/// Metadata of a complete object returned by a provider read, listing or status (§20.5).
pub struct StoredObject {
    /// Validated path relative to the store's location.
    pub path: ObjectPath,
    /// Complete encrypted length in bytes.
    pub size: u64,
    /// Server publication time of the complete object, not the uploading device's clock.
    /// Immutable objects retain their first stored time across retries. Replaced
    /// floor objects carry their replacement time (§20.5).
    pub stored_at: StorageTime,
    /// Timestamp resolution; S3 uses its whole-second HEAD/GET representation (§20.5).
    pub time_resolution: Duration,
    /// Native object id, or the complete S3 key.
    pub object_id: String,
    /// Opaque identity that changes when replaced encrypted bytes change (§20.1).
    /// It is not a checksum or proof of byte equality.
    pub revision: String,
    /// Opaque native replacement condition from this same observation. It can
    /// differ from the revision identity, such as an S3 ETag and version id.
    pub replace_token: String,
    /// Native checksum, including its algorithm, encoding and scope.
    pub checksum: Option<ObjectChecksum>,
}

/// A checksum of all encrypted bytes or a multipart composite.
pub enum ObjectChecksum {
    /// Compare using the named algorithm over the complete encrypted object.
    FullObject(ChecksumValue),
    /// A digest derived from part digests; not a complete-object checksum.
    Composite(ChecksumValue),
}

/// Native checksum algorithm and encoding; never inferred from an ETag.
pub enum ChecksumValue {
    Sha1Hex(String),
    DropboxContentHash(String),
    QuickXorBase64(String),
    Sha256Base64(String),
    Crc64NvmeBase64(String),
    Crc32cBase64(String),
    Crc32Base64(String),
    Sha1Base64(String),
}

/// A database or store call's result, retaining its typed cause (Appendix F.5).
pub type CovenResult<T> = Result<T, CovenError>;

/// Failures of opening, reading and writing a store (§4, E1, E3).
pub enum CovenError {
    /// Reading device identity or an app callback's custody operation failed.
    Key(KeyError),
    /// An app callback failed and SQLite also failed to roll it back. Later
    /// calls fail with `DbError::RollbackFailed` until the store is reopened (§4).
    Rollback { operation: Box<CovenError>, rollback: rusqlite::Error },
    /// Cleanup also failed after an app callback failed.
    FileCleanup { write: Box<CovenError>, failures: Vec<DbError> },
    /// The database or a write's validation failed.
    Database(DbError),
    /// A sync step failed inside an app's write, which did not commit, or
    /// while the store opened, keeping sync's own error (E1, E3).
    Sync(SyncError),
    /// An app migration failed or cannot run on this schema.
    Migration(MigrationError),
    /// Coven's internal schema is unsupported or its tables cannot be created.
    CovenSchema(CovenSchemaError),
    /// The directory's settings could not be read.
    Settings(SettingsError),
    /// A file operation in the store's directory failed, such as removing
    /// what resets kept (E5).
    File(FileError),
    /// The writer's lock could not be acquired.
    Lock(StoreLockError),
    /// A required builder choice was not supplied (E1).
    MissingConfiguration { field: &'static str },
    /// The keychain has no entry for this device; nothing changed (§19.3).
    DeviceKeyMissing { store: StoreId },
    /// A connected store's member keys are missing too; only restore continues.
    MemberKeysMissing { store: StoreId },
    /// The call's runtime is shutting down and dropped coven's work for it
    /// unstarted, such as opening's custody work; a dropped database call is
    /// `DbError::Shutdown` (E15).
    Shutdown(Shutdown),
    /// Coven's work for the call panicked, such as opening's custody work or
    /// a sync step: a bug, which the caller reports; a database call that
    /// panicked is `DbError::Bug` (E15).
    Bug(Bug),
    /// The platform refused to let coven watch the device's network, such as
    /// an Android app without coven's Android library (E1, E5).
    NetworkWatch(NetworkWatchError),
    /// The device is locked, and the class the app chose keeps the store's
    /// files closed until it unlocks; the app waits for the unlock and opens
    /// again (E1).
    DeviceLocked { path: PathBuf },
    /// The binary that holds coven's code has no identifier from its linker,
    /// or the loader names no image for it, so coven can't name its build
    /// (E1, §19.1).
    BuildIdentity(BuildIdentityError),
}

/// Why coven can't name the build it runs as (E1, §19.1).
pub enum BuildIdentityError {
    /// The system's loader named no image that holds coven's code.
    NoImage,
    /// The image that holds coven's code has no identifier from its linker.
    NoIdentifier,
}

/// Why coven can't watch the device's network (E5). Each failure keeps the
/// platform's own error as its source.
#[derive(Clone, Debug)]
pub enum NetworkWatchError {
    /// The platform's path monitor couldn't be created.
    MonitorUnavailable,
    /// The platform's path monitor ended before it described the network.
    MonitorEnded,
    /// A call to the platform's network interface failed.
    Platform { call: &'static str, source: Arc<dyn Error + Send + Sync> },
}

/// Invalid input to the pure merge; no partially changed state is returned.
pub enum MergeError {
    /// Milliseconds do not fit in the timestamp's 48 bits.
    MillisecondsOutOfRange(u64),
    /// The final millisecond and counter have both been used.
    TimestampExhausted,
    /// Advancing a generation would exceed its representation.
    GenerationExhausted,
    /// An insert was not made at an even generation, or an edit/delete at an odd one.
    GenerationParity(u64),
    /// No write the author had read moved this row to the specified generation.
    GenerationNotSeen {
        /// The row, including its audience.
        row: coven_merge::RowId,
        /// The generation the change was made at.
        generation: u64,
    },
    /// Causality has not brought the receiving row to this generation.
    GenerationAhead {
        /// The receiving row.
        row: coven_merge::RowId,
    },
    /// A required write is missing from the applied set.
    MissingWrite(WriteId),
    /// A write occurs twice in the input or has already been applied.
    DuplicateWrite(WriteId),
    /// Two different writes have equal timestamps.
    DuplicateTimestamp(WriteId, WriteId),
    /// A timestamp is not larger than that of a write its author had read.
    CausalTimestamp(WriteId),
    /// A write's recorded past omits a predecessor of a write it had read:
    /// its `read_through` is below that of its device's last landed write.
    CausalClosure(WriteId),
    /// The timestamp's device is different from the write's device.
    TimestampDevice(WriteId),
    /// A write's row changes do not include the row passed to `apply`.
    MissingChange(coven_merge::RowId),
    /// A parent generation must name an existing incarnation, an odd generation.
    ParentGeneration(u64),
    /// A reference reaches an audience some readers of the child cannot read.
    ReferenceAudience(coven_merge::RowId),
    /// The removal view listed a row more than once.
    // Requires coven-merge/test-utils; coven/test-utils does not enable it.
    #[cfg(feature = "test-utils")]
    DuplicateRow(coven_merge::RowId),
    /// Stored generations must be contiguous from one through the current one.
    GenerationGap(u64),
    /// A deleted row cannot retain winning cells.
    DeletedRowHasCells,
    /// A lost record has an invalid incarnation or canonical replacer.
    InvalidLostValue(coven_merge::LostKey),
}

/// A failed database call or a write the database refuses (§4, §9, §15, §17).
pub enum DbError {
    /// This handle or a clone has closed the store (E1).
    StoreClosed,
    /// The call's runtime is shutting down and dropped its work (E15): a
    /// call changed nothing (`NotRun`); closing may have stopped partway
    /// (`Unknown`).
    Shutdown(Shutdown),
    /// The call's work panicked: a bug in coven or in the app's callback,
    /// which the caller reports (E15). A write that panicked rolled back,
    /// and the bytes it released or staged are removed as after any failed
    /// write. One that panicked after it committed, telling its live
    /// queries, kept its changes and failed the handle with the bug. A bug
    /// a drop in the call's work found is this call's too.
    Bug(Bug),
    /// An earlier bug may have left this handle's state wrong, so the
    /// handle failed with it, and every call and live query fails with it
    /// until the store is reopened (E15). The call whose work hit the bug
    /// returned it as `Bug`, or the bug sink heard it, so the app shows this
    /// and doesn't report it again.
    StoreFailed(Bug),
    /// SQLite refused or failed a statement, preserving its error.
    Sqlite(rusqlite::Error),
    /// A statement met damage SQLite reports (`SQLITE_CORRUPT`,
    /// `SQLITE_NOTADB`), decoding stored facts found damage (§19.3), or a
    /// snapshot's staged records differ from a second staging's or from
    /// the ones that staging wrote (§16.2, §19.1).
    DamagedDatabase,
    /// Coven's own code broke a rule it relies on, such as a caller's contract
    /// or a step its state machine cannot reach: a bug, never stored damage.
    /// Sync reports it as `Failed(LocalFailure::Bug)` (§19.1).
    Invariant { what: &'static str },
    /// The directory's store id disagrees with the creation entry when it
    /// is prepared, applied or read at opening (§10). Names are not compared.
    StoreSettingsMismatch { store: StoreId },
    /// A synced table declaration or schema is invalid.
    Schema(SchemaError),
    /// A fill's SQL failed as a load ran it, or as `check_fills` did, or a
    /// load's fill left a foreign key broken (§9.4). Nothing committed.
    FillFailed { fill: String, source: Box<DbError> },
    /// A write was given files staged, or a pin prepared, in another open
    /// store, or in this one before it closed: the copies they name aren't
    /// reserved here (§17.3, §17.8).
    PreparedElsewhere,
    /// A write made a file device-only and also removed its last reference,
    /// so the copy kept as its original would name no file (§17.3). Nothing
    /// committed.
    DeviceOnlyUnreferenced { file: FileId },
    /// A pin prepared over a whole copy already kept found that copy gone
    /// when its write committed it, evicted or unpinned since: nothing was pinned, and
    /// preparing again downloads it. A prepare whose partial download the
    /// app's unpin ended meanwhile fails with it too (§17.8).
    PinChanged { file: FileId },
    /// One of coven's steps in this write failed, and the write's closure
    /// went on to return success: the write rolls back, since a failed step
    /// may have made only part of its change (§4).
    StepFailed,
    /// One of the app's statements in this write failed, and the write's
    /// closure went on to return success: the write rolls back, since SQLite
    /// may have kept part of the statement's change or undone rows coven saw
    /// it change (§4).
    StatementFailed,
    /// App SQL read, changed or defined one of coven's internal objects (§4).
    InternalTable { table: String },
    /// App SQL tried transaction control, a PRAGMA, ATTACH, loading an
    /// extension, changing a hidden rowid, or changing the schema outside a
    /// migration (§4, E13); or a statement, coven's own included, tried to
    /// change the store's schema once the open checked it (§4.2).
    StatementForbidden { operation: &'static str },
    /// SQLite rolled the owned transaction back itself, so it can't go on (E3, E13).
    TransactionEnded,
    /// The store's schema differs from the one the app's build compiled its
    /// statements against, as the open's check found: a table, index, view,
    /// trigger, function or collation is only in the store, only in the build,
    /// or in both and different, each named by its kind and name, such as
    /// `trigger notes_touched only in the database` (§4.2).
    CompiledSchemaDiffers(sqlive::SchemaDiffers),
    /// A compiled read ran on a store opened without the schema the app's
    /// build compiled against, so nothing showed that its footprint holds there (§4.2).
    CompiledSchemaUnchecked,
    /// A compiled read's footprint isn't one this coven's sqlive writes:
    /// the app's build compiled the read with another version of it (§4).
    UndecodableFootprint(sqlive::UndecodableFootprint),
    /// SQLite kept another journal mode instead of WAL (§4).
    WalUnavailable { mode: String },
    /// An app's SQLite setting is larger than SQLite can hold (E1).
    SqliteSettingOutOfRange { setting: &'static str, maximum: u64 },
    /// An app collation has the name of one of SQLite's own (E1).
    ReservedCollation { name: String },
    /// The app gave two collations one name, ignoring ASCII case (E1).
    DuplicateCollation { name: String },
    /// An app function has the name of one of SQLite's or coven's own, or
    /// coven's prefix `coven_` or `_coven_` (E1).
    ReservedFunction { name: String },
    /// The app gave two functions one name, ignoring ASCII case (E1).
    DuplicateFunction { name: String },
    /// An app function is deterministic and takes no arguments (E1).
    ConstantFunction { name: String },
    /// A writable open found a new version of an app collation or function
    /// that a CHECK, a generated column or a synced table's unique index of
    /// `table` uses; it changed nothing (§4, E1).
    VersionChangeRefused { name: String, table: String },
    /// A read-only open registers another version of an app collation or
    /// function than the store's indexes were built with; only a writable
    /// open rebuilds them (§4, E1).
    VersionNotRebuilt { name: String, built: u32, registered: u32 },
    /// The wall clock reads past the last time a timestamp holds, or no
    /// later timestamp is left (§7.2).
    ClockOutOfRange,
    /// A value or row exceeds the format (§4), or a write's plaintext or sealed
    /// bytes cannot fit in a SQLite value and its queue row (§6.3).
    TooLarge { field: &'static str, actual: u64, maximum: u64 },
    /// A sum of sizes passes `u64::MAX`: the running total and the term that
    /// did not fit.
    TotalTooLarge { field: &'static str, total: u64, addend: u64 },
    /// The write directly changed another member's row (§9.6). The
    /// transaction, including its upload record, did not commit.
    NotOwner { table: String, key: RowKey, owner: MemberId },
    /// The write directly changed a row of an admin table, and this device's
    /// member isn't an admin in the state it has applied (§9.6). Nothing
    /// committed.
    NotAdmin { table: String, key: RowKey },
    /// The write's foreign-key actions on a row are not the schema's exact
    /// consequence of its direct changes (§9.6). Nothing committed.
    InvalidForeignKeyEffect { table: String, key: RowKey },
    /// A local trigger wrote a synced table or a shared trigger a local one,
    /// including a trigger on `coven_files`, `coven_pins`,
    /// `coven_pin_requests`, `coven_moves`, `coven_upload_queue` or
    /// `coven_pending` and those it fires (§9.4).
    TriggerTarget { trigger: String, table: String },
    /// A bulk write's statement, or a trigger or foreign-key action it would
    /// run, writes a synced table (§4, E3). Nothing committed.
    SyncedTableInBulkWrite { table: String },
    /// A statement of an app before-commit function, or a trigger or
    /// foreign-key action it would run, writes a synced table (§9.4, E1).
    /// Nothing committed.
    SyncedTableBeforeCommit { table: String },
    /// An app before-commit function may write a table that a function
    /// registered before it follows, which has already run or been skipped
    /// (§9.4, E1). Nothing committed.
    BeforeCommitOrder { table: String },
    /// A reference points at a row outside the source row's audience (§15.3).
    ReferenceAudience { table: String, key: RowKey, column: String },
    /// A write targets a circle whose deletion has been applied (§15.9).
    DeletedCircle(CircleId),
    /// A write puts a row in a circle this member isn't in, or a circle
    /// absent from this device's applied membership (§15.3, §15.8).
    NotInCircle(CircleId),
    /// A reset, schema raise or newly readable circle is still loading (§16.5).
    AudienceReloading(Audience),
    /// This device has exhausted its local write identities (§4).
    WriteNumberExhausted,
    /// A write with a synced change on a store a join published, before the
    /// state its device has applied registers the device (§7.1, §13.4).
    /// Nothing committed; the write is made again once the first load has
    /// applied the registration. Device-only tables are written freely.
    NotRegistered,

    /// Self-replacement has paused app writes while queued objects settle
    /// and the new binding and custody are installed (§12.3, E9). A call
    /// that runs journaled operations, such as a key rotation, returns it too
    /// once the replacement has landed and until the device installs the new
    /// pair; the app calls again after that.
    MemberKeysChanging,
    /// An inserted row's independent key holds no UUID (§9.2).
    KeyNotUuid { table: String, key: RowKey },
    /// A root row's audience cell is neither `store` nor a circle id in
    /// canonical lowercase form (§15).
    InvalidAudience { table: String, key: RowKey },
    /// A downloaded write fails the merge's checks, such as a timestamp no
    /// later than a write it had read; it is never applied (§19.1).
    InvalidWrite { write: WriteId, error: MergeError },
    /// A received record or its conversion violates the write format (E13).
    WriteFormat(coven_format::Error),
    /// Snapshots or their gap writes could not be checked or loaded; the
    /// database is unchanged (§16.5, §19.2).
    Snapshot(SnapshotError),
    /// The declared migration kind disagrees with its runtime classification (E13).
    MigrationKindMismatch { version: u32 },
    /// A breaking run's rows of `table` in `audience` differ from the same
    /// migrations run over only that audience's rows and the store's: they
    /// came from another circle, a local table or this device's own state
    /// (§18.1, §18.3, E13).
    MigrationReadsAcross { table: String, audience: Audience },
    /// A change from storage is of `table`, which the app doesn't declare and
    /// no breaking migration of this device stopped or dropped above the
    /// change's version, or a snapshot row is of it. Nothing is applied, and
    /// sync reports that the app needs an update (§18.3).
    UndeclaredTable { table: String },
    /// A row of a table that the last open declared synced has no merge record
    /// at a breaking run, so the check of what the run reads can't tell its
    /// audience: the database is damaged (§18.3).
    UnrecordedRow { table: String },
    /// The converter of a breaking migration failed, or what it made of a change
    /// can't be applied; `source` says why (E13).
    ConversionFailed { version: u32, source: Box<DbError> },
    /// A conversion changed or introduced a reference whose generation it cannot know (E13).
    MigrationReference { table: String, column: String },
    /// A converted row names the same column twice.
    MigrationDuplicateColumn { table: String, column: String },
    /// A converted column is absent from the target schema.
    MigrationColumnMissing { table: String, column: String },
    /// A converted table has no primary index.
    MigrationPrimaryKeyMissing { table: String },
    /// A converted key has the wrong number of values.
    MigrationKeyArity { table: String, expected: usize, actual: usize },
    /// A converted row or reference names an absent table.
    MigrationTableMissing { table: String },
    /// Distinct original references became the same converted reference.
    MigrationReferenceCollision { table: String, reference: coven_merge::ForeignKey },
    /// A write dismissed a removed row, deleting it for good, and also
    /// changed that row or one its delete cascades to (§8.4).
    DismissedRowChanged { table: String, key: RowKey },
    /// A write changed a write-once file reference that named a file (§17.2).
    FileWriteOnce { table: String, key: RowKey },
    /// The user's file is no longer at the recorded path (§17.1).
    UserFileMissing { path: PathBuf },
    /// The user's file changed during preparation or since it was prepared (E3).
    UserFileChanged { path: PathBuf },
    /// No namespace of this name was declared when the store opened (E1).
    UndeclaredNamespace { namespace: String },
    /// A file was staged into a namespace of the other kind: app bytes into a
    /// user namespace, or a user's original into an app one (§17.1); or a
    /// bound reference names a user's file (§17.4).
    NamespaceKind { namespace: String, kind: Provenance },
    /// The id source reused the physical name of a kept file: a cache
    /// file's name, a staged copy's `<folder>/<copy>`, or a staging's folder
    /// (Appendix C.3).
    FileNameReused { name: String },
    /// A file the write staged is referenced by none of its rows (§17.2).
    FileUnreferenced { namespace: String, file: FileId },
    /// A reference names no file this device has a record of in its row's
    /// audience (§17.2).
    FileUnknown { table: String, column: String, file: String },
    /// This device has no record of the file (§17.2): one to move, to make
    /// device-only, or to stage a new file over.
    FileAbsent { file: FileId },
    /// The file is on another device only, and only that device has its
    /// bytes: one to move to the cloud (§17.3), or one a write makes a new
    /// file over (§17.2).
    NotThisDevice { file: FileId },
    /// The file to move is in the cloud already (§17.3).
    NotDeviceOnlyHere { file: FileId },
    /// This computer keeps the store, so the file is here already, as the
    /// person's original or in the storage folder (§20.3): one to move, pin,
    /// or make device-only.
    StoredHere { file: FileId },
    /// The write takes files that were staged before this computer became the
    /// one that keeps the store, so their objects were never made (§20.3).
    /// Staging them again makes them.
    StagedBeforeSetup,
    /// The file to move is in a move already, moving or failed, which `id`
    /// names: a file is in one move at a time, and the app cancels a failed
    /// move to move its files again (§17.3).
    FileInMove { file: FileId, id: MoveId },
    /// A bound reference names a file larger than its limit (§17.4).
    BoundFileTooLarge { table: String, column: String, size: u64, limit: u64 },
    /// A bound reference names a file on one device only that no bound
    /// upload stores (§17.4).
    DeviceOnly { file: FileId },
    /// This device never made the move (§17.3).
    MoveUnknown { id: MoveId },
    /// The move finished: its files are in the cloud (§17.3).
    MoveFinished { id: MoveId },
    /// The move is a bound file's: its upload holds a write until the file
    /// is stored, so it can't be cancelled (§17.4).
    MoveBound { id: MoveId },
    /// The file to make device-only is on one device only already, so
    /// storage holds no bytes of it to download (§17.3).
    NotInCloud { file: FileId },
    /// No record here names the stored bytes a file reference was taken
    /// over any more: the record went, or a switch took it off them, while
    /// a pin downloaded them. The cache keeps none of them (§17.8).
    NoLongerStored { file: FileId },
    /// Another call making files device-only is writing a copy at this path
    /// (§17.3).
    CopyPathTaken { path: PathBuf },
    /// Reading or keeping file bytes failed (E3).
    Disk(FileError),
    /// The storage folder of the store that this computer keeps failed while an
    /// object was made or removed there, such as one that is missing (§20.3).
    StorageFolder(Box<dyn std::error::Error + Send + Sync>),
    /// A write queueing a file's upload, as staging for the cloud or a move
    /// does, could not create the file's random key (§17.3).
    FileKey(CryptoError),
    /// Retaining the store while staging file bytes failed.
    Lock(StoreLockError),
    /// Removing owned bytes or their records failed: on opening (`Ok`), or
    /// after a failed write, whose error it retains (Appendix C.3).
    FileCleanup { write: Result<(), Box<DbError>>, failures: Vec<DbError> },
    /// A snapshot load failed, and so did removing the records it staged,
    /// which its failure ends, or detaching the file they are in (§16.2). Both
    /// failures are kept, and sync judges the load's own as it would alone
    /// (§19.1).
    StagingCleanup { operation: Box<DbError>, cleanup: Box<DbError> },
    /// A transaction failed and rolling it back failed too. Later calls fail
    /// with `RollbackFailed` until the store is reopened (§4).
    Rollback { operation: Box<DbError>, rollback: rusqlite::Error },
    /// An earlier call's rollback failed, so a connection may still be inside
    /// that transaction, holding its uncommitted changes or its old snapshot;
    /// this handle, read-only or not, refuses calls until reopened (§4).
    RollbackFailed,
    /// Saving pending state or the sync status failed. The call that lost
    /// the update and every later call and live query fail with this same
    /// cause until the store is reopened (E5).
    StatePersistence(Arc<DbError>),
    /// One of coven's own WAL checkpoints failed with this cause, other than
    /// on a busy or locked database, so the store's checkpointing stopped.
    /// Rather than stay open while its WAL grows without bound, this handle
    /// and every live query fail with this same cause until reopened (§4).
    CheckpointFailed(Arc<DbError>),
    /// Checking or gathering the query planner's statistics while the store
    /// stays open failed with this cause, other than on a busy or locked
    /// database, so keeping them stopped. Rather than stay open while the
    /// planner plans with statistics that no longer hold, this handle and
    /// every live query fail with this same cause until reopened (§4).
    StatisticsFailed(Arc<DbError>),
    /// Judging, for the live queries, a change to the tables coven keeps in
    /// memory failed with this cause. The change was already made, so rather
    /// than stay open while a live query shows what no longer holds, this
    /// handle and every live query fail with this same cause until reopened
    /// (§4).
    MemoryJudgingFailed(Arc<DbError>),
    /// The handle's clock could not wait for an open invite's expiry, so
    /// the invite would outlive its lifetime. Rather than stay open
    /// without writing expiries, this handle and every live query fail with
    /// this same cause until reopened, and opening writes each expiry
    /// already past (§13.2).
    WallTimer(WallTimerError),
    /// The system refused a thread of the store's databases, one that
    /// checkpoints a WAL, keeps the planner's statistics or judges changes to
    /// the tables in memory, so the store did not open (§4). Or it refused one
    /// that decodes a snapshot's records, so the load failed (§16.2).
    Thread(std::io::Error),
    /// Reading a claim's sealed bytes to retain them failed, and the claim's
    /// transaction did not commit (§11).
    ClaimRead(std::io::Error),
    /// A pending record, its subject, the sync status or an operation's data
    /// could not be encoded, or a stored pending record could not be decoded
    /// as the requested record type (E5).
    StateEncoding(serde_json::Error),
    /// Closing failed for these connections, after every one was tried (E1).
    Closing { failures: Vec<DbError> },

    /// Another claim must settle before this device reserves a new number.
    ClaimPending,

    /// A request to a provider account is between its target being fixed and
    /// its reply, so a revocation queued now could come before grants it
    /// must follow (`confirm_device_cut_off`, §20.9).
    ProviderRequestRunning,

    /// No current claim exists for this operation.
    NoClaim,

    /// Uncertain publication cannot be abandoned or resealed; a landed writes
    /// batch cannot finish until its consumed state has committed.
    ClaimUnsettled,

    /// The installation has exhausted its claim-number representation.
    ClaimNumberExhausted,

    /// The supplied floor evidence does not cover the attempted slot.
    InvalidClaimCoverage,

    /// Slot application must extend the previously committed prefix.
    SequenceGap {
        /// Previously committed coverage.
        applied: u64,
        /// The received slot.
        received: coven_merge::Slot,
    },

    /// A slot's readable original awaits an external prerequisite.
    WriteWaiting(WriteWait),

    /// Protected remote input fills the configured disk budget. No input or
    /// budget change was committed; increase the budget or finish pending work.
    InputBudgetExceeded {
        /// Bytes required after evicting every eligible range.
        required: u64,
        /// Configured encrypted-input limit.
        maximum: u64,
    },

    /// Original row-change evidence is unavailable. Receipt waits without
    /// consuming the write; local authoring rolls back instead of guessing.
    MissingWriteSources(Vec<coven_format::write_sources::ChangeId>),

    /// An operation no longer has the state expected by its caller.
    OperationChanged(OperationId),

    /// The operation a write acknowledges is still running (§11.4).
    OperationRunning(OperationId),

    /// `coven_operations` lists no such operation: no app write journaled
    /// it, or a write acknowledged its outcome already (§11.4).
    OperationUnknown(OperationId),

    /// The prepared raise no longer names the current counted prefix.
    CaptureChanged,
}

impl DbError {
    /// Whether the disk under the store caused this failure: its files could
    /// not be read or kept (`Disk`), the storage folder that this computer keeps
    /// failed (`StorageFolder`), or SQLite found the disk full, failing,
    /// read-only or damaged. Any other failure is not the disk's. A failure
    /// that wraps another counts as the wrapped one: a snapshot's body
    /// (`SnapshotError::Body`), a fill's SQL (`FillFailed`), the operation beside a failed rollback or a
    /// failed removal of staged records, the write beside a failed removal
    /// of released bytes, and the cause in `CheckpointFailed`,
    /// `StatisticsFailed`, `MemoryJudgingFailed` or `StatePersistence`.
    pub fn is_disk(&self) -> bool;

    /// Whether SQLite found the disk full, also inside those wrappers.
    pub fn is_disk_full(&self) -> bool;
}

/// Whether SQLite failed because of the disk under it, from its error code:
/// full, failing, gone read-only, or damaged. `DbError::is_disk` answers it
/// for a `DbError`; this answers it for the SQLite error an app holds.
pub fn sqlite_error_is_disk(error: &rusqlite::Error) -> bool;

/// Why snapshots or their gap writes could not be checked or loaded (§16.5, §19.2).
pub enum SnapshotError {
    /// Reading or checking a selected snapshot's plaintext failed. `staged`
    /// is the digest of its staged records as the failed read left them,
    /// which sync compares with a second staging's to tell damage on this
    /// device from the snapshot's own (§19.1).
    Body { snapshot: SnapshotFileId, error: Box<DbError>, staged: Option<StagedDigest> },
    /// Reading the plaintext supplied by sync failed.
    Read(std::io::Error),
    /// A frame or its merge state failed the format's checks.
    Format(coven_format::Error),
    /// The snapshot needs a different app schema (§18).
    Schema { snapshot: u32, database: u32 },
    /// Authenticating a snapshot's original write evidence needs this key.
    KeyUnavailable { audience: Audience, key: KeyId },
    /// Individually valid records disagree with one another or the schema.
    Inconsistent(&'static str),
    /// A write the snapshot carries does not authenticate:
    /// its header does not open with the key its prefix names, or its
    /// signature does not verify (D9).
    Unauthentic(CryptoError),
    /// A write the snapshot carries names a device whose
    /// member, at the write's read-through, could not write every part it
    /// has (D9).
    Unauthorized,
}

/// A digest of one snapshot staging's records, as staging wrote them or as its
/// tables have them when a load reads them back (§16.2). Two stagings of the
/// same snapshot write the same records, so their digests differ only where
/// this device's disk changed one (§19.1).
pub struct StagedDigest(/* private */);

/// What a downloaded write waits for before it can apply (§5.4, §19.1).
pub enum WriteWait {
    /// These original row changes are unavailable even if their slots were
    /// consumed. A slot read in order never meets it from a genuine write,
    /// whose sources landed before it (§9.5): sync refuses such a slot as
    /// damaged.
    Sources(Vec<coven_format::write_sources::ChangeId>),
    /// The app must support this schema version.
    SchemaVersion(u32),
    /// The audience's reload has not committed its replacement data.
    Reload(Audience),
}

/// A schema rule checked on open and after migrating (§9, §15.1).
pub enum SchemaError {
    /// A before-commit function follows no tables (§9.4).
    BeforeCommitNoTables,
    /// A before-commit function names no matching table in the main schema (§9.4).
    BeforeCommitTable { table: String },
    /// A fill the app declared can't stand in for its triggers in a load
    /// (§9.4).
    Fill { fill: String, problem: FillProblem },
    /// Two namespace declarations share a name (E1).
    DuplicateNamespace { namespace: String },
    /// A synced foreign key does not reference the complete parent primary key (§9.1).
    /// `key` names the referencing columns and referenced table and columns as SQL.
    ForeignKeyNotPrimaryKey { table: String, key: String },
    /// SET DEFAULT is on a synced table or references one (§9.1).
    /// `key` names the referencing columns and referenced table and columns as SQL.
    SetDefault { table: String, key: String },
    /// A declared synced table isn't in the database (E2).
    MissingTable { table: String },
    /// Two declarations name one table (E2).
    DuplicateTable { table: String },
    /// A table's write permission (`owner_only`, `admin_only` or neither)
    /// changed without a breaking migration (§9.6, §18.1).
    WritePermissionChanged { table: String },
    /// A table declares both `audience_column` and `audience_from` (E2).
    TwoAudiences { table: String },
    /// A declared file column isn't in the table (E2).
    FileColumn { table: String, column: String },
    /// A column is declared a file reference twice (E2).
    FileColumnRepeated { table: String, column: String },
    /// A file reference column is generated, so coven can't write it (E2).
    FileColumnGenerated { table: String, column: String },
    /// An SQL foreign key references `coven_files`, which only declared
    /// file columns reference (§17.2, E2). `key` names the referencing
    /// columns and referenced table and columns as SQL.
    FilesForeignKey { table: String, key: String },
    /// A file reference column is also an SQL foreign key (E2).
    FileColumnForeignKey { table: String, column: String },
    /// A synced table's file reference columns changed without a breaking
    /// migration to raise the schema (§18.1).
    FileColumnsChanged { table: String },
    /// A breaking migration's `starts_from` leaves out a synced table that
    /// the app declared when the device last opened and declares after the
    /// migration (§18.3).
    StartsFromOmits { table: String },
    /// The app declares a table that existed before, that it didn't declare
    /// when the device last opened and that has rows or that a breaking
    /// migration stopped syncing with none since to start it, and no
    /// pending breaking migration starts syncing it (§18.3).
    SyncStartsWithoutMigration { table: String },
    /// The app doesn't declare a table that it declared when the device last
    /// opened and that the database keeps, and no pending breaking migration
    /// stops syncing it (§18.3).
    SyncStopsWithoutMigration { table: String },
    /// A trigger declared shared isn't on the table (§9.4).
    MissingTrigger { table: String, trigger: String },
    /// A table, synced or device-local, has no primary key (§9.2).
    NoPrimaryKey { table: String },
    /// A primary key column of a synced or device-local table allows NULL
    /// (§9.2).
    NullableKey { table: String, column: String },
    /// A foreign key includes a generated column (§9.1).
    GeneratedForeignKey { table: String, column: String },
    /// SET NULL would put NULL in a NOT NULL column (§9.1).
    ImpossibleAction { table: String, column: String },
    /// A local table's foreign key could stop coven deleting a synced row (§9.1).
    LocalChildAction { table: String, column: String },
    /// A local table's foreign key could stop coven updating a synced value (§9.1).
    LocalChildUpdate { table: String, column: String },
    /// SQLite chooses the primary key itself (§9.2).
    GeneratedPrimaryKey { table: String },
    /// A synced key, unique or foreign-key column, or a unique index term, uses
    /// a collation other than BINARY (§9.2, D3). `column` names the index for
    /// an expression term.
    KeyCollation { table: String, column: String, collation: String },
    /// An independent key has no text column to hold its UUID (§9.2).
    IndependentKeyNotUuid { table: String },
    /// Declared key columns do not match the table's primary key (E2).
    KeyColumns { table: String },
    /// SET NULL acts on a primary-key column (§9.1).
    PrimaryKeyAction { table: String, column: String },
    /// The audience root column is nullable, is not text, or is generated
    /// (§15, E2).
    AudienceColumn { table: String, column: String },
    /// The audience foreign key spans more than one column (§15.1).
    AudienceForeignKeyColumns { table: String },
    /// The audience foreign key does not point into a synced table (§15.1).
    AudienceForeignKeyTarget { table: String, column: String },
    /// The audience foreign key uses SET NULL (§15.1).
    AudienceForeignKeyAction { table: String, column: String },
    /// Following audience foreign keys forms a loop (§15.1).
    AudienceCycle { table: String },
    /// A unique constraint or shared key spans audiences (§15.2).
    AudienceConstraint { table: String, constraint: String },
    /// A shared trigger lacks WHEN NOT coven_applying() (§9.4).
    SharedTriggerGuard { table: String, trigger: String },
    /// A trigger on `coven_files`, `coven_pins`, `coven_pin_requests`,
    /// `coven_moves`, `coven_upload_queue` or `coven_pending` runs before its
    /// change (§9.4).
    TriggerTiming { trigger: String, table: String },
    /// A host table declaration makes no one table of the main schema with
    /// a primary key, or names the table with coven's prefix `coven_` or
    /// `_coven_` (E1). `why` says which, or gives SQLite's error.
    HostTableDeclaration { declaration: String, why: String },
}

/// Why a writable open refuses a fill (§9.4).
pub enum FillProblem {
    /// The main schema has no app trigger of this name.
    MissingTrigger { trigger: String },
    /// The main schema has no table of this name.
    MissingTable { table: String },
    /// The fills name the trigger twice.
    RepeatedTrigger { trigger: String },
    /// The fills name the table twice.
    RepeatedTable { table: String },
    /// A fill's table is coven's.
    CovenTable { table: String },
    /// A fill's table syncs.
    SyncedTable { table: String },
    /// A fill's trigger is declared shared.
    SharedTrigger { trigger: String },
    /// A fill's trigger follows a view, which no load writes.
    ViewTrigger { trigger: String },
    /// A trigger outside the fill writes one of its tables.
    TableWritten { table: String, trigger: String },
    /// A trigger outside the fill reads one of its tables.
    TableRead { table: String, trigger: String },
    /// A trigger outside the fill follows one of its tables.
    TableFollowed { table: String, trigger: String },
    /// A trigger of the fill writes a table outside it.
    TriggerWrites { trigger: String, table: String },
    /// The fill's SQL writes a table outside it.
    SqlWrites { table: String },
    /// No statement of the fill's SQL writes one of its tables.
    TableUnwritten { table: String },
    /// The fill's SQL reads a table of a fill declared after it.
    SqlReads { table: String, later: String },
    /// SQLite or coven refused the fill's SQL as it prepared it.
    Sql { reason: String },
}

/// Coven's local tables cannot be used at this version (Appendix C.1, E1).
pub enum CovenSchemaError {
    /// The database holds no coven tables, and the read-only connection cannot create them.
    ReadOnly,
    /// The internal schema requires a newer coven.
    SchemaTooNew { current: u32, supported: u32 },
    /// Creating the tables failed and its transaction rolled back.
    Failed { source: Box<DbError> },
}

/// A filesystem failure, including whether bytes already changed (E1, Appendix F.5).
pub enum FileError {
    /// The operation failed without replacing its target.
    Io { operation: &'static str, path: PathBuf, source: Box<dyn std::error::Error + Send + Sync> },
    /// Moving or deleting a directory failed on Windows, which refuses either
    /// while a file in the directory is open. `held` lists the files in it
    /// that refused an exclusive open, and no other platform returns this.
    HeldOpen {
        operation: &'static str,
        path: PathBuf,
        held: Vec<PathBuf>,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// Replacement is visible, but syncing its directory failed.
    AfterReplace { path: PathBuf, source: Box<dyn std::error::Error + Send + Sync> },
    /// Removal is visible, but syncing its directory failed.
    AfterRemove { path: PathBuf, source: Box<dyn std::error::Error + Send + Sync> },
    /// Removing an unpublished temporary file failed too.
    Cleanup { operation: Box<FileError>, cleanup: Box<dyn std::error::Error + Send + Sync> },
    /// The device is locked, and the file's protection class keeps it from
    /// being made, opened or given its class until it unlocks (E1).
    DeviceLocked { path: PathBuf },
    /// The operation's runtime is shutting down and dropped it unstarted (E15).
    Shutdown(Shutdown),
    /// The operation panicked on the blocking pool: a bug (E15).
    Bug(Bug),
}

impl FileError {
    /// Whether readers already see the replacement despite a durability error.
    pub fn installed_new_bytes(&self) -> bool;
}

/// Replace an app-owned file using coven's durable replacement operation.
/// Writes and syncs a temporary sibling, replaces the target, then syncs its
/// directory. The parent must exist; concurrent readers see whole versions.
/// A pre-replacement failure leaves the target unchanged. AfterReplace means
/// the new bytes are visible but directory syncing failed.
/// Windows requires FileRenameInfoEx and a filesystem supporting POSIX replacement;
/// unsupported systems fail with the OS cause, without a weaker rename fallback.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), FileError>;

/// Whether other holders may share a `FileLock`.
pub enum LockMode {
    /// Coexists with other shared holders and excludes exclusive ones.
    Shared,
    /// Excludes every other holder.
    Exclusive,
}

/// An OS lock on an open file, released when dropped. Separate opens of one
/// file exclude each other, within a process and across processes. Unix
/// systems, Android included, take `flock`; Windows takes `LockFileEx`.
/// std's `File::lock` family is not used: on Android it returns `Unsupported`.
pub struct FileLock { /* private */ }

impl FileLock {
    /// Wait for the lock on `file`.
    pub fn lock(file: File, mode: LockMode) -> std::io::Result<FileLock>;
    /// Lock `file` unless another holder excludes it (`TryLockError::WouldBlock`).
    pub fn try_lock(file: File, mode: LockMode) -> Result<FileLock, std::fs::TryLockError>;
}

/// Every file under `dir` this process has open, once per descriptor or handle.
/// Excludes directories and, on Windows, handles opened only to read attributes.
/// Panics if the directory cannot be resolved or enumeration fails. Files closed
/// during enumeration may disappear from the result.
#[cfg(feature = "test-utils")]
pub fn open_files_under(dir: &Path) -> Vec<PathBuf>;

/// Panics naming the open files under `dir`, or if enumeration fails.
#[cfg(feature = "test-utils")]
pub fn assert_no_open_files_under(dir: &Path);

/// Copy the tree at `from` into `to`, making `to` and every folder below
/// it, as restoring a backup of an installation does. Panics on failure.
#[cfg(feature = "test-utils")]
pub fn copy_tree(from: &Path, to: &Path);

/// Copy the tree as `copy_tree` does, with only the files whose name
/// `keep` accepts.
#[cfg(feature = "test-utils")]
pub fn copy_tree_keeping(from: &Path, to: &Path, keep: &dyn Fn(&str) -> bool);

/// Every file in the tree at `dir`, at any depth, sorted by path. Folders
/// are not listed. Panics on failure.
#[cfg(feature = "test-utils")]
pub fn files_under(dir: &Path) -> Vec<PathBuf>;

/// Told once file work reaches `path`: about to open it, or finding its
/// lock held and about to wait for it. An open that finds another instance
/// of its store closing is told at the lock file that instance holds, the
/// one it waits for. A test that stalls the file, as a FIFO in its place
/// does, then knows the work is held there.
#[cfg(feature = "test-utils")]
pub fn when_reached(path: &Path) -> tokio::sync::oneshot::Receiver<()>;

/// The lock file a store's cache range writes share and its opening takes
/// alone (Appendix C.3), for a test to wait on with `when_reached`.
#[cfg(feature = "test-utils")]
pub fn cache_writes_lock(store: &Path) -> PathBuf;

/// The store's directory settings could not be read or written (E1).
pub enum SettingsError {
    /// No settings file exists.
    Missing(StoreId),
    /// The settings do not contain the declared data.
    Corrupt(Box<dyn std::error::Error + Send + Sync>),
    /// Settings name a different store from the directory.
    WrongStore { expected: StoreId, actual: StoreId },
    /// The settings path is not a regular file.
    NotRegularFile(StoreId),
    /// The filesystem operation failed.
    File(FileError),
    /// Reading or writing the settings panicked: a bug (E15).
    Bug(Bug),
}

/// The requested writer, reader or deletion lock could not be taken (E1).
pub enum StoreLockError {
    /// Another live instance in this process, or another process, holds the
    /// lock: opening, bootstrapping, discarding or reading a closed store's
    /// sync status returns this error immediately. If this process's instance is closing, opening,
    /// bootstrapping or discarding the same store waits until its last
    /// blocking work finishes and its lock handles close, then tries to take
    /// the lock. Discarding waits so for a closing read-only handle too, and
    /// for the loading installation of a replacement whose call was dropped,
    /// which closes its database apart from the store's own locks;
    /// opening and bootstrapping share the store with readers and don't wait
    /// on one. The wait uses release notifications, with
    /// no timeout or polling, keyed by canonical directory and store id.
    AlreadyOpen(StoreId),
    /// An unfinished first installation must be resumed by the call that
    /// began it: opening refuses it, and so does a restore on a join's
    /// installation or a join on a recorded restore's, changing nothing.
    BootstrapPending(StoreId),
    /// A replacement of this device's installation recorded itself, just
    /// before its fresh device registered, and did not finish. Opening, read
    /// only too, and the other of `reset_device` and `restore_device`, are
    /// refused before anything changes; only `by`, or
    /// `CovenBuilder::resume_replacement`, finishes it, or
    /// `Coven::discard_store` deletes the store from this device (§19.3).
    ReplacementUnfinished { store: StoreId, by: ReplacedBy },
    /// This device is deleting the store and leaving it: its deletion
    /// recorded itself, just before it journaled the device's removal, and
    /// did not finish. Opening, read only too, and replacing the store are
    /// refused before anything changes; `CovenBuilder::resume_deletion`
    /// finishes it, or `Coven::discard_store` deletes the store from this
    /// device alone (§11.6).
    DeletionUnfinished(StoreId),
    /// A supplied lock protects a different directory.
    WrongDirectory(StoreId),
    /// Opening or locking the lock file failed, or did not run because its
    /// runtime is shutting down (`FileError::Shutdown`).
    File(FileError),
    /// Taking the lock panicked on the blocking pool: a bug (E15).
    Bug(Bug),
}

/// Opening a read-only store or its saved file-storage connection failed (E1).
pub enum ReadOnlyOpenError {
    /// The database or store directory could not be opened.
    Local(CovenError),
    /// Saved settings, credential custody or provider construction failed.
    Storage(SyncError),
    /// Opening panicked: a bug (E15).
    Bug(Bug),
}

/// A store on this device as the listing found it (E1).
pub enum ListedStore {
    /// Its name and state read.
    Readable(StoreInfo),
    /// Its settings, replacement record or name can't be read, for `reason`.
    /// The app shows it as damaged and can offer `discard_store` for it.
    Unreadable { id: StoreId, reason: CovenError },
}

impl ListedStore {
    /// The store this entry lists.
    pub fn id(&self) -> StoreId;
}

/// Listing the app's stores failed (E1). A store that can't be read is not a
/// failure: it is listed as `ListedStore::Unreadable`.
pub enum StoreListError {
    /// Listing directories or reading settings failed.
    File(FileError),
    /// The runtime is shutting down and dropped the listing's work (E15).
    Shutdown(Shutdown),
    /// Listing the stores panicked on the blocking pool: a bug (E15).
    Bug(Bug),
    /// Finishing the recorded deletion of `store` failed. The store is not
    /// listed; the next listing finishes its deletion (§11.6).
    Deletion { store: StoreId, source: StoreDeletionError },
}

/// A store creation failure, with publication and rollback failures explicit.
pub enum DirectoryCreationError {
    /// A directory or file already occupies this store's id. It is untouched.
    AlreadyExists(StoreId),
    /// An operation failed before publication.
    File(FileError),
    /// Writing the new device's settings failed before publication.
    Settings(SettingsError),
    /// The entire store is visible, but syncing its parent failed.
    Published {
        /// The store that is already visible.
        id: StoreId,
        /// The durability error.
        source: std::io::Error,
    },
    /// Removing the unpublished directory also failed.
    Rollback {
        /// The original creation failure.
        operation: Box<DirectoryCreationError>,
        /// The error removing the directory.
        cleanup: std::io::Error,
    },
}

/// Creating a store failed, with publication and rollback made explicit (E1).
pub enum StoreCreationError {
    /// Preparing, publishing or removing the hidden directory failed.
    Directory(BootstrapDirectoryError),
    /// Opening the database or custody failed.
    Store(CovenError),
    /// The device is locked, and the class the app chose keeps the new
    /// store's files from being made until it unlocks. No store was made;
    /// the app waits for the unlock and creates it again (E1).
    DeviceLocked { path: PathBuf },
    /// Creating or persisting the member identity failed.
    Identity(IdentityError),
    /// Closing connections or workers failed.
    Sync(SyncError),
    /// Closing or rollback also failed; both causes remain available.
    Cleanup { operation: Box<StoreCreationError>, cleanup: Box<StoreCreationError> },
    /// Complete store on disk, closed before returning; directory sync failed.
    PublishedButNotSynced {
        /// The published store; reopen it with `CovenBuilder::open`.
        store: StoreId,
        /// The directory-sync failure, retaining any close failure as `Cleanup`.
        source: Box<StoreCreationError>,
    },
    /// Creation's runtime is shutting down and dropped its work (E15). With
    /// `Unknown` it may have stopped before or after publishing the store;
    /// listing the stores shows which.
    Shutdown(Shutdown),
    /// Creation panicked: a bug (E15). As with `Shutdown`, listing the
    /// stores shows whether it published the store.
    Bug(Bug),
}

/// The folder for temporary tables could not be named (E1).
pub enum TemporaryDirectoryError {
    /// A store's database already opened in this process.
    AfterOpening,
    /// Another folder was named already.
    AlreadyNamed { directory: PathBuf },
    /// Not an existing folder, or not UTF-8, or it contains a NUL.
    NotAFolder { directory: PathBuf },
}

/// Deleting the local store stopped at a step the caller may retry (E1).
pub enum StoreDeletionError {
    /// The store is open or its lock could not be taken.
    Lock(StoreLockError),
    /// Writes or files wait to upload, as `unsent_work` counts them;
    /// nothing was deleted.
    Unsent(UnsentWork),
    /// Reading the queue, connecting or journaling this device's removal
    /// failed before the removal was journaled: nothing was deleted, nothing
    /// in storage changed, and the store is as it was.
    Sync(SyncError),
    /// A location is recorded and this device holds no credentials for it,
    /// so it can't publish its removal: the person signs in, then deletes
    /// again. Before the removal was journaled nothing changed; after, the
    /// deletion stays recorded.
    SignInRequired(CloudProvider),
    /// This device's removal is journaled, and the deletion failed before
    /// it applied. The handle is closed, the store lists as being deleted
    /// and refuses opens, and `CovenBuilder::resume_deletion` finishes it.
    Unfinished(SyncError),
    /// This device's removal applied, or no storage was set up, and closing
    /// the handle failed, deleting nothing. `CovenBuilder::resume_deletion`
    /// finishes a recorded deletion, and `Coven::discard_store` either.
    Closing(SyncError),
    /// Opening the store to finish its recorded deletion failed.
    Open(CovenError),
    /// `resume_deletion` found no deletion of the store recorded here.
    NoUnfinishedDeletion(StoreId),
    /// Removing a keychain entry failed.
    Key(KeyError),
    /// Moving or removing the store directory failed. On Windows, when files
    /// in it are open, the error is `FileError::HeldOpen`, which names them.
    File(FileError),
    /// The deletion's runtime is shutting down and dropped it unstarted;
    /// nothing was deleted (E15).
    Shutdown(Shutdown),
    /// The deletion panicked: a bug (E15). Retrying finishes a deletion
    /// that stopped partway.
    Bug(Bug),
}

/// Unlocking, keeping or forgetting keys or host secrets failed (E1, E11).
pub enum KeyError {
    /// The device-only installation id is malformed.
    DeviceIdEncoding,
    /// This handle's custody has closed.
    StoreClosed,
    /// The custody file operation failed.
    File(FileError),
    /// A cryptographic service was unavailable or stored bytes failed validation.
    Crypto(CryptoError),
    /// The stored key or secret material was malformed.
    Material(MaterialError),
    /// The passphrase was wrong or the custody file was altered.
    PassphraseAuthentication,
    /// The passphrase file's header was malformed or unsupported.
    PassphraseHeader,
    /// The stored passphrase settings exceed accepted resource bounds.
    PassphraseParameters,
    /// The device lacks resources needed to unlock or keep keys.
    Unavailable(Box<dyn std::error::Error + Send + Sync>),
    /// The OS credential store refused the call.
    Keychain(KeychainError),
    /// Native NoStorageAccess, or Apple's errSecInteractionNotAllowed (-25308):
    /// a locked session, which unlocking clears; retains the native cause.
    KeychainTemporarilyUnavailable(KeychainError),
    /// Apple's errSecMissingEntitlement (-34018): the app lacks its
    /// keychain-access-groups entitlement; retains the native cause.
    MissingKeychainEntitlement(KeychainError),
    /// The service name is empty or contains NUL.
    InvalidServiceName,

    /// The person's entries need iCloud Keychain or Block Store: Apple
    /// platforms, or an Android phone with Google Play services and an app
    /// built with the `block-store` feature.
    Unsupported,
    /// Block Store already holds its 16 entries for the app (§13.1).
    SavedEntriesFull,
    /// A saved code doesn't fit in a Block Store entry, even with the store's
    /// name shortened (§13.1).
    SavedEntryTooLarge,
    /// The person left the store: their saved entries were deleted, and
    /// this installation refuses to write them again (§14.1).
    Left,

    /// A saved restore-code account's id part is not a store id as coven
    /// writes it.
    RestoreCodeStoreId,
    /// The call's runtime is shutting down and dropped it partway (E15).
    Shutdown(Shutdown),
    /// The call's custody work panicked: a bug (E15). What it changed in
    /// custody is unknown.
    Bug(Bug),
}

/// Secret bytes crossing custody or code boundaries, erased when dropped (§12.4, §13).
pub struct SecretBytes { /* private fields */ }

impl SecretBytes {
    /// Takes ownership of bytes, including their allocation capacity.
    pub fn new(bytes: Vec<u8>) -> Self;
    /// Borrows bytes for custody or a restore code.
    pub fn as_bytes(&self) -> &[u8];

    /// Allocation capacity for tests checking that secret encoders never grow it.
    #[cfg(feature = "test-utils")]
    pub fn capacity(&self) -> usize;
}

/// Secret text, erased when dropped and redacted in diagnostics (§12.4, E10).
pub struct SecretText { /* private fields */ }

impl SecretText {
    /// Takes ownership of text, including its allocation capacity.
    pub fn new(text: String) -> Self;
    /// Borrows text for a provider request or key custody.
    pub fn as_str(&self) -> &str;
}

/// A native keychain cause whose diagnostics do not expose secret bytes (§12.4).
pub struct KeychainError(/* private */);

/// A cryptographic operation failed (Appendix D).
pub enum CryptoError {
    /// The device cannot provide a cryptographic service needed by this call.
    Unavailable(Box<dyn std::error::Error + Send + Sync>),
    /// The ciphertext, key, path, index or associated data did not authenticate.
    Authentication,
    /// A sealed value was truncated or had invalid framing.
    Malformed,
    /// An opened key's audience or identity disagrees with its routing prefix.
    KeyIdentity,
    /// The X25519 public key has low order.
    WeakSealingKey,
    /// The Ed25519 public key is invalid or weak.
    InvalidSigningKey,
    /// The member's signature did not verify.
    Signature,
}

/// A key or encoded secret has an invalid representation, or isn't held (§12.4).
pub enum MaterialError {
    /// The encoded secret or sealed value is malformed.
    Encoding,
    /// A different key is already held under this store key id.
    StoreKeyConflict(KeyId),
    /// A different key is already held under this circle and key id.
    CircleKeyConflict { circle: CircleId, key: KeyId },
    /// The keyring does not hold this store key.
    UnknownStoreKey(KeyId),
    /// The keyring does not hold this circle key.
    UnknownCircleKey { circle: CircleId, key: KeyId },
}

/// A store or circle key's id, from the id source. The admin slot that brings
/// the key in names it (§12.1). ToSql/FromSql bind/read its 16 bytes.
pub struct KeyId(pub Uuid);

/// The two places coven keeps file bytes inside a store (E1).
pub enum FileArea {
    /// Coven's own copies of app-provided files (§17.1).
    AppProvided,
    /// The cache of uploaded files and chunks (§17.8).
    Cache,
}

impl StoreDir {
    /// The store identified by this directory.
    pub fn id(&self) -> StoreId;
    /// The folder of the store's file `area`, for a test that looks at the
    /// files coven keeps there.
    #[cfg(feature = "test-utils")]
    pub fn area_path(&self, area: FileArea) -> PathBuf;
    /// Whether any of the store's files are on disk: its directory, or the
    /// directory under its deletion name that a deletion not yet finished
    /// leaves. A test uses it to see that a deletion removed the store.
    #[cfg(feature = "test-utils")]
    pub fn files_exist(&self) -> bool;
    /// Copy the closed store's directory into `to`, making `to` and every
    /// folder below it, as a backup of the app's folder does. Panics on
    /// failure.
    #[cfg(feature = "test-utils")]
    pub fn copy_files(&self, to: &Path);
    /// Make the store's settings file unreadable, as a disk that wrote half
    /// of it leaves it: listing the store then reports its settings as
    /// unreadable. Panics on failure.
    #[cfg(feature = "test-utils")]
    pub fn damage_settings(&self);
    /// Make the store's storage settings file unreadable, as `damage_settings`
    /// does the store's settings. Panics on failure.
    #[cfg(feature = "test-utils")]
    pub fn damage_storage_settings(&self);
    /// Replace the closed store's directory with the copy at `from`, as
    /// restoring a backup does. Panics on failure.
    #[cfg(feature = "test-utils")]
    pub fn restore_files(&self, from: &Path);
}

impl Coven {
    /// The stores under `app_dir`, their keys and secrets in the OS keychain
    /// under the service `keyring_service`, watching the platform's network.
    /// The app creates `app_dir`; coven creates directories only inside it
    /// and never opens a directory above it, which Android refuses. No key is
    /// read here. A bug in work nobody waits for, in any store or in this
    /// `Coven`'s own calls, goes to `bugs`, the app's crash reporter (E15).
    /// Every store shares `files`, the app's budget of open files.
    /// An empty service name, or one containing NUL, fails with
    /// `KeyError::InvalidServiceName`; an OS keychain coven can't reach
    /// fails with its `KeyError`.
    pub fn new(
        app_dir: PathBuf,
        keyring_service: &str,
        bugs: coven::task::BugSinkRef,
        files: FileBudget,
    ) -> Result<Self, KeyError>;

    /// The stores on this device, ordered by id, with their committed names.
    /// Reads names from their databases. A store whose settings file,
    /// replacement record or name can't be read is listed as `Unreadable` with
    /// why; no older name is substituted.
    /// A store whose replacement or deletion is unfinished is listed with the
    /// work that must finish; an unfinished first installation is not listed.
    /// First it finishes every deletion from the device that a cut call left
    /// under the directory's deletion name and no call holds; a failure there
    /// is `StoreListError::Deletion` (§11.6).
    pub async fn stores(&self) -> Result<Vec<ListedStore>, StoreListError>;

    /// The directory of the store with `id`.
    pub fn store_dir(&self, id: &StoreId) -> StoreDir;

    /// Configure creating, opening, restoring or joining a store.
    pub fn builder(&self) -> CovenBuilder;

    /// Read the recorded location without opening the store or its custody (E1).
    pub async fn storage_config(store_dir: &StoreDir) -> Result<Option<StorageConfig>, SyncError>;

    /// A closed store's sync state, last synced time and unsent work, read
    /// without opening it, under its writer lock taken without waiting: the
    /// state opening shows before sync starts, with the location's
    /// credentials looked up in the keychain as opening does (E1, E5). A copy
    /// whose keychain doesn't name its device fails with `DeviceKeyMissing`,
    /// and an unfinished replacement or deletion as opening fails. An open
    /// handle fails it with `StoreLockError::AlreadyOpen`; an instance of the
    /// store closing in this process is waited for first, and an open of it
    /// meanwhile waits for this read.
    pub async fn closed_sync_status(
        &self,
        store_dir: &StoreDir,
    ) -> Result<ClosedSyncStatus, CovenError>;

    /// Keep SQLite's temporary tables in `directory`, such as the app's cache
    /// folder, for every store this process opens. Called before the first
    /// store opens; naming the same folder again is allowed (E1, §21.2).
    pub fn set_temporary_directory(directory: &Path) -> Result<(), TemporaryDirectoryError>;

    /// Deletes a closed store without opening it: it renames the store's
    /// directory to its deletion name, which hides the store and records the
    /// deletion, then deletes this device's own keychain entries for it, then
    /// the directory and its lock files. The person's saved restore code and
    /// S3 key stay for their next devices (§13.1). Unsent
    /// work is lost; membership stays until this device is removed. For a
    /// store that cannot open, or to finish `CovenHandle::delete_store`. A
    /// store whose `reset_device` or `restore_device` stopped past its record
    /// is deleted whole: both installations, the replacement's directory and
    /// record, and this device's entries, whichever device they name by then.
    /// Refused while a writer, read-only handle, file stream, file I/O or a
    /// running replacement holds its lock. Storage on a cloud provider stays
    /// as it is. On the computer that keeps the store the call deletes the
    /// store's storage with the directory (§20.3). A handle in
    /// this process that is closing, or whose last clone was dropped, is
    /// waited for first, as opening waits for it. A deletion that stopped
    /// part way, a crash included, is finished by retrying, by the next
    /// `stores()`, or by a restore or join of the store (§11.6).
    pub async fn discard_store(
        &self,
        store_dir: &StoreDir,
        on_progress: impl Fn(Progress<DeletionStep>),
    ) -> Result<(), StoreDeletionError>;
}

impl CovenBuilder {
    /// The tables that sync (E2). Required.
    pub fn synced_tables(self, tables: Vec<SyncedTable>) -> Self;

    /// The file namespaces: each kind of file, with its kind and the cache
    /// budget it starts with (§17.1, §17.8). Staging a file into an
    /// undeclared namespace fails with `UndeclaredNamespace`; declaring one
    /// twice fails opening with `SchemaError::DuplicateNamespace`.
    pub fn namespaces(self, namespaces: Vec<Namespace>) -> Self;

    /// The app's schema migrations, numbered from 1 with no gaps (E13).
    /// Required.
    pub fn migrations(self, migrations: Vec<Migration>) -> Self;

    /// The app's host tables, each declared by one `CREATE TABLE` with a
    /// primary key, whose rows the app's process keeps in memory, for facts
    /// that last only as long as it does (§4.1). Every connection of the
    /// handle registers them beside coven's own, writable and read-only
    /// alike, so app SQL reads and joins them, and a live query that read a
    /// row runs again as `change_host_tables` puts or deletes it. Each handle
    /// opens with them empty, and only its `change_host_tables` changes their
    /// rows: SQL writes none, SQLite runs no trigger on them, and app SQL
    /// that makes a table or view of one's name fails with
    /// `DbError::StatementForbidden`. coven checks none of a declaration's
    /// types or constraints on the rows the app puts. A declaration that
    /// makes anything but one such table, or names it with coven's prefix,
    /// fails the open with `SchemaError::HostTableDeclaration`. The build
    /// compiles against the same declarations (`compiler_setup`), and the
    /// check of the compiled schema counts each as a table, so declarations
    /// that differ from the build's fail the open with
    /// `DbError::CompiledSchemaDiffers` (Appendix C.1).
    pub fn host_tables(self, declarations: &[&'static str]) -> Self;

    /// The schema the app's build compiled its statements against (`read!`,
    /// `write!`), which `CompiledSchema::new` makes from the texts its build
    /// script wrote (§4.2). Every open of the store checks the store's whole
    /// schema against it once its migrations are done, a read-only open's too:
    /// a table, index, view, trigger, function or collation only in the store,
    /// only in the build, or different fails the open with
    /// `DbError::CompiledSchemaDiffers`, naming each, and a migrating open
    /// rolls its migrations back. Coven's own objects and functions count only
    /// when a text lists them (Appendix C.1). An app gives one value to every
    /// open its process makes: the value remembers that its triggers on
    /// coven's tables passed (§9.4), so later opens don't check them again.
    /// Without it, each open checks the triggers and compares nothing, and
    /// each compiled read fails with `DbError::CompiledSchemaUnchecked`.
    pub fn compiled_schema(self, schema: &CompiledSchema) -> Self;

    /// The app's write for a member's device as its registration applies
    /// (§13.2). It runs in the transaction that first applies the
    /// registration of one of the member's devices: slot 1 on the device that
    /// creates the store, a join's admission or the snapshot that covers it, a
    /// restore's, a pairing's or a reset's add-device entry. Where audiences
    /// of that device then wait for their rebuild and refuse writes, the
    /// write runs instead in the transaction after which no audience waits
    /// (§13.2, §18.3). It is a local write made right after the slot or
    /// install of its transaction, reading the store as that transaction
    /// leaves it, whose `read_through` is the slot the transaction applies
    /// through, queued for upload as any write is. It runs once on each
    /// device of the member, so it is written to change nothing a second
    /// time: insert the profile only when the member has none, and for a
    /// recovery (`person: None`) point it at the new circle only when it
    /// points elsewhere. For the store's creator it reads the facts slot 1
    /// recorded (§10.3). It runs only while the member reads
    /// `Joining::circle`: with that circle deleted or left it doesn't run.
    /// An error fails the transaction as a failed migration
    /// does (E13): the slot or install doesn't commit, the pass reports the
    /// error and the next pass tries again. Without one, nothing runs.
    pub fn joining_write<F>(self, write: F) -> Self
    where
        F: Fn(&JoiningWrite<'_>, &Joining) -> Result<(), DbError> + Send + Sync + 'static;

    /// Register one of the app's before-commit functions (§9.4), with the
    /// tables it follows. Coven runs it last in each transaction where a
    /// statement may write one of those tables, once, after every other
    /// change of that transaction: a local write (the joining write
    /// included), a bulk write, an applied slot, a snapshot load and a
    /// migration as the store opens. A statement may write a table when
    /// SQLite reports, as it prepares the statement, that the statement or
    /// a trigger or foreign-key action it fires inserts into, updates or
    /// deletes from it, so a statement that matches no row still counts.
    /// Functions run in the order the app registered them, and the writes
    /// of a function count as the transaction's for the functions after it.
    /// A function that may write a table an earlier one follows fails the
    /// transaction with `BeforeCommitOrder`, since the earlier one has run
    /// or been skipped already.
    /// Coven's own transactions, such as one that pins a file or records the
    /// sync facts, run none. A function reads any table app SQL reads,
    /// with the transaction's changes, and writes device-local tables only,
    /// as a local trigger does: a statement that would write a synced table
    /// fails with `SyncedTableBeforeCommit`. So the app keeps what its own
    /// Rust rules compute from synced rows in a local table, right at every
    /// commit, whether this device wrote the rows or another device did. An
    /// error, or a statement of it that failed, fails the transaction: a
    /// write returns the error, an applied slot or a load doesn't commit,
    /// the pass reports the error and the next pass tries again, and a
    /// migration fails the open (E13). Opening requires each function to
    /// name at least one table in the main schema. Coven compares the
    /// unqualified table names without regard to ASCII case.
    pub fn before_commit<F>(self, tables: &[&str], function: F) -> Self
    where
        F: Fn(&CommitSql<'_>) -> Result<(), DbError> + Send + Sync + 'static;

    /// Give SQL that fills the local tables which some of the app's triggers
    /// keep (§9.4). A load that brings most of the rows that those triggers
    /// follow drops them, runs the SQL once and makes them again, in the
    /// transaction that loads (§16.5). Fills run in the order given, so a
    /// later one can read an earlier one's tables. A writable open refuses
    /// one that couldn't stand in for its triggers, with `SchemaError::Fill`,
    /// which the open returns as itself when it migrates too.
    /// A read-only open loads nothing and checks none.
    pub fn fill(self, fill: Fill) -> Self;

    /// The wall clock that timestamps use (§7.2). Defaults to the system clock.
    pub fn clock(self, clock: ClockRef) -> Self;

    /// The source of new ids: store, circle, member, key, invite, file and
    /// stored object ids, the ids of S3 detection runs and upload sessions, and
    /// this install's device id (Appendix F.2). Defaults to `UuidIds`.
    pub fn id_source(self, ids: IdSourceRef) -> Self;

    /// Replace the platform's network with one the test drives (E5).
    #[cfg(feature = "test-utils")]
    pub fn network(self, network: TestNetwork) -> Self;

    /// The app's own OAuth clients for Dropbox and OneDrive. Coven ships none.
    pub fn oauth_clients(self, clients: OAuthClients) -> Self;

    /// The app's sign-in presenter. Desktop defaults to `DesktopOAuthPresenter`;
    /// iOS and Android require a presenter using the platform's sign-in sheet.
    pub fn oauth_presenter(self, presenter: Arc<dyn OAuthPresenter>) -> Self;

    /// How this device finds a computer that keeps the store on the local
    /// network (§20.2). Coven asks it for the store that the builder opens, and
    /// for a restore, a join, a pairing, a reset and a resumed one. Without it, a
    /// device reaches the computer at the addresses it knows. Other providers
    /// never use it, nor does a read-only handle.
    pub fn computer_finder(self, finder: Arc<dyn ComputerFinder>) -> Self;

    /// The relay through which a device reaches the computer that keeps the
    /// store where no address of it answers (§20.2), for the store that the
    /// builder opens, and for a restore, a join, a pairing, a reset and a
    /// resumed one. A device uses it while the computer's app has it on
    /// (`ServingOptions::relay`). Without it, coven asks no relay for anything.
    /// Other providers never use it, nor does a read-only handle.
    pub fn relay(self, relay: Relay) -> Self;

    /// The key with which this phone vouches at the relay for the computer that
    /// keeps the store that the builder opens (§20.2). One key serves each store
    /// on the phone, so an app gives the same one to each. Coven asks for the
    /// vouch and renews it by itself. Without it, or without `relay`, the phone
    /// vouches for no computer, and the relay carries its connections while
    /// another phone does.
    pub fn vouching_key(self, key: Arc<dyn VouchingKey>) -> Self;

    /// Sign in and commit tokens to coven's session custody for setup, restore
    /// or join. Dropping the future cancels sign-in; failure retains the prior
    /// sign-in. Success returns no tokens to the app.
    pub async fn authenticate(&mut self, access: OAuthAccess) -> Result<(), OAuthError>;

    /// How many file uploads run at once. Defaults to one.
    pub fn max_concurrent_uploads(self, n: NonZeroUsize) -> Self;

    /// How many file downloads run at once, pins' and file ranges' (E5, E8).
    /// Defaults to one. Reading the sequence doesn't count against it.
    pub fn max_concurrent_downloads(self, n: NonZeroUsize) -> Self;

    /// Where this device keeps the store keys: the OS keychain by default, a
    /// file sealed with a passphrase, memory for this session only, or the
    /// app's own `Custody<StoreKeyring>`.
    pub fn key_custody(self, custody: CustodyChoice<StoreKeyring>) -> Self;

    /// Where this device keeps its member's keys, with the same four choices
    /// and the app's own `Custody<MemberIdentity>` as the last.
    pub fn identity_custody(self, custody: CustodyChoice<MemberIdentity>) -> Self;

    /// SQLite settings for every connection a handle opens to the store's
    /// database. Unset ones keep SQLite's defaults; the page size and
    /// auto-vacuum mode apply only when the database is created.
    pub fn sqlite_settings(self, settings: SqliteSettings) -> Self;

    /// Apple's protection class for the store's files. Creating, restoring,
    /// joining or replacing a store gives each new installation's directory
    /// the class before anything is made there. A writable open, a resumed
    /// restore or join, and a replacement give it to every file already
    /// there, unless they were last given this class. On a volume that keeps
    /// no classes each of them fails before any file changes. Unset, coven
    /// leaves every class as it is, and new files take their folder's.
    #[cfg(target_vendor = "apple")]
    pub fn file_protection(self, protection: FileProtection) -> Self;

    /// A collation the app's SQL names with `COLLATE name`, ordering text by
    /// `compare` at `version` on every connection a handle opens to the
    /// store's database. At one version `compare` must be deterministic, the
    /// same on every device and app version, and a total order; every change
    /// to the order takes a new version, and a writable open then rebuilds
    /// the indexes in it. A new version may not change whether a term or the
    /// condition of a synced table's plain index fails on a row.
    pub fn collation<F>(self, name: impl Into<String>, version: u32, compare: F) -> Self
    where
        F: Fn(&str, &str) -> Ordering + Send + Sync + 'static;

    /// A scalar function the app's SQL calls as `name(...)` with exactly
    /// `arguments` arguments, on every connection a handle opens to the
    /// store's database. `compute` returns the result, or an error that fails
    /// the statement calling it. A deterministic function the schema uses must,
    /// at its version, give the same result for the same arguments, or refuse
    /// them, on every device and app version; every change to its results takes
    /// a new version, and a writable open then rebuilds the indexes that call
    /// it. A new version may not change whether a term or the condition of a
    /// synced table's plain index fails on a row.
    pub fn function<F, T>(
        self,
        name: impl Into<String>,
        arguments: u8,
        determinism: Determinism,
        compute: F,
    ) -> Self
    where
        F: Fn(&FunctionArguments<'_>) -> SqliteResult<T> + Send + Sync + 'static,
        T: Into<types::Value>;

    /// Creates an open store before publication: its member, first store
    /// key and one key for her private circle and each of `circles` in the
    /// chosen custody, and slot 1 sealed, kept as this device's attempt at it
    /// and applied, so the creator is the store's first admin, `device_name`
    /// names its first device and each of `circles`, named in order, exists
    /// with the creator as its first member from the start (§10.3). Slot 1
    /// records the creator's join facts as an admission records a joiner's:
    /// `person`, her name, and her private circle, which `circle_name` names
    /// from the member id coven makes for her and whose only member she is.
    /// Applying slot 1 runs the app's joining write on this device with those
    /// facts (§13.2). Then `creating`, the app's first write, runs on a
    /// `MemberWrite` with the ids of `circles` in that order, in a write of
    /// its own that reads through slot 1; the store is published only once
    /// it commits. A `person` or circle name the format refuses fails before
    /// anything is made. Cancellation does not interrupt creation or
    /// rollback. Errors carry no handle, and the closure's own error is
    /// `StoreCreationError::Store`; a published store is closed before
    /// returning, and a store that is not published, whether its joining or
    /// creating write failed or not, leaves nothing in custody.
    pub async fn create_store<C, F>(
        self,
        name: &str,
        device_name: &str,
        person: &str,
        circle_name: C,
        circles: &[&str],
        creating: F,
    ) -> Result<CovenHandle, StoreCreationError>
    where
        C: FnOnce(MemberId) -> String + Send + 'static,
        F: FnOnce(&MemberWrite<'_>, &[CircleId]) -> CovenResult<()> + Send + 'static;

    /// Opens the store for reading and writing, taking the store's lock.
    /// Opening creates coven's tables, when the database holds none, before the app's schema, then
    /// unlocks each configured key custody once for this handle's session,
    /// then resumes unfinished operations and committed file work. Empty
    /// custody is allowed; malformed or inaccessible custody fails opening.
    /// Local database calls need no store key. Opening does not start
    /// the sync loop; `start_sync` starts it. Opening records whether
    /// storage is set up, so the sync state is ready once it returns (E5).
    /// A store whose replacement or deletion is unfinished is refused with
    /// `StoreLockError::ReplacementUnfinished` or `DeletionUnfinished`,
    /// changing nothing (§19.3, §11.6).
    /// `on_progress` hears each step the open runs, on this task (§4).
    pub async fn open(
        self,
        store: StoreId,
        on_progress: impl Fn(Progress<OpenStep>),
    ) -> CovenResult<CovenHandle>;

    /// Replaces this copy with a new device loaded from storage when the app
    /// chooses: a damaged database (§19.3), a missing device entry, or another
    /// copy using this id (§19.3). Uses saved settings and custody; no salvage.
    /// A copy that recorded finding another copy using its id registers the
    /// fresh device as a new device of its member and replaces nothing: the
    /// other copy keeps the old id. Every other reset registers the fresh
    /// device in the old id's place. The choice is kept in the reset's record,
    /// so a resumed call registers the same entry. The unsent writes of the
    /// copy that found its id in use go with the old installation, as in
    /// every reset.
    /// A store that never set up storage has nothing to load: the call fails
    /// with `NoStorage`, changing nothing.
    /// On Dropbox and OneDrive it connects through a sign-in this builder
    /// holds, or else the one the store kept; with neither, or a kept one the
    /// provider refuses even after its one refresh, it fails with
    /// `OAuthError::Reauthorize`, and a reset past its record stays
    /// unfinished. The store's recorded location (`storage_config`) names the
    /// provider to sign in to (§19.3).
    /// Checks storage and keys, then loads beside the old copy, which moves
    /// aside only once loading is complete. Saved member keys that history
    /// has replaced fail with MemberKeysReplaced and change nothing. Just
    /// before the fresh device registers, the reset records itself and keeps
    /// the device name on the device; from then on the store refuses opens
    /// with ReplacementUnfinished and the reset only goes forward, finished
    /// by this call or `resume_replacement`. Uses the existing bootstrap
    /// errors; an interrupted call resumes with the same fresh id. A
    /// replacement restore_device began is refused with
    /// ReplacementUnfinished, changing nothing, and a store this device is
    /// deleting with DeletionUnfinished. The returned handle holds a
    /// device-reset notice that unsent edits may have been lost (E5).
    /// `on_status` hears how far the new device has come, as `BootstrapStatus`
    /// reports it for the other bootstrap calls (E10).
    pub async fn reset_device(
        self,
        store: StoreId,
        device_name: &str,
        on_status: impl Fn(BootstrapStatus),
    ) -> Result<CovenHandle, BootstrapError>;

    /// Opens the store for reading only, alongside a handle that has it open,
    /// for example from another process. Its shared lock prevents deletion
    /// while its read connections and local cache connection remain open.
    /// It runs no migration and refuses a database whose schema is newer than
    /// its migrations, that holds no coven tables, or whose indexes were built with other versions of the app's collations and functions.
    /// File reads use saved storage settings and custody credentials when present.
    /// When another computer keeps the store, opening also unlocks the member's
    /// identity, which signs this device's statement to that computer (§20.2).
    /// With other storage it leaves the identity's custody locked.
    /// The handle reaches that computer at its addresses, and not through a
    /// relay (§20.2).
    /// A store whose replacement or deletion is unfinished is refused, as
    /// `open` refuses it.
    pub async fn open_read_only(self, store: StoreId) -> Result<CovenReadHandle, ReadOnlyOpenError>;

    /// Finishes this device's deletion of `store` that `delete_store` began
    /// and recorded: it opens the store as `open` does, then goes on as the
    /// deletion would, with the choice for unsent work it recorded. Before
    /// the device's removal is journaled, a refusal or failure removes the
    /// record and leaves the store as it was; from the journal on, a failure
    /// is `StoreDeletionError::Unfinished` and the deletion stays recorded
    /// (§11.6). The call runs to its end even if the app drops its future. A
    /// store with no deletion recorded fails with
    /// `StoreDeletionError::NoUnfinishedDeletion`.
    pub async fn resume_deletion(
        self,
        store: StoreId,
        on_progress: impl Fn(Progress<DeletionStep>),
    ) -> Result<(), StoreDeletionError>;

    /// Replace provider construction in tests while exercising setup, credential
    /// custody, reconnect, restore and recovery through the production graph.
    /// `coven_storage::test_utils::MemoryStorage` implements this connector.
    #[cfg(feature = "test-utils")]
    pub fn storage_connector(mut self, connector: Arc<dyn StorageConnector>) -> Self;

    /// Open the store's writer with `synchronous = OFF`, so none of its commits
    /// waits for a sync to disk, and a power loss or an operating system's
    /// crash can damage the database. A test that makes many commits and cuts
    /// no power calls this. A build without test-utils has no way to ask for
    /// it.
    #[cfg(feature = "test-utils")]
    pub fn unsynced_commits(mut self) -> Self;
}

/// How far a long operation has come: the step it is on, and how many of that
/// step's units are done out of its total (E1). Steps arrive in the order the
/// operation runs them, and within a step `done` only grows and never passes
/// `total`, which never shrinks.
pub struct Progress<S> {
    pub step: S,
    pub done: u64,
    /// Known as the step begins; grows only when work the step had no way
    /// to count turns up.
    pub total: u64,
}

/// A step of opening a store for writing (§4), in the order they run. A step
/// runs only when it has work to do.
pub enum OpenStep {
    /// Rebuilding the indexes a new version of SQLite, or of one of the app's
    /// collations or functions, changed. Counted in rebuilds: one for each
    /// index, and one for all the indexes in a collation.
    Rebuilding,
    /// Running the app's migrations the store hasn't run yet. Counted in
    /// migrations.
    Migrating,
}

/// The step of deleting files that an app hears about (E1, E5).
pub enum DeletionStep {
    /// Deleting the files. Counted in files.
    DeletingFiles,
}

/// A kind of file, with its cache budget, declared when the store opens
/// (§17.1, §17.8).
pub struct Namespace { /* private fields */ }

impl Namespace {
    /// A namespace of this kind. The budget applies when the namespace is
    /// first declared; `set_cache_budget` changes it after (E8). Opening
    /// refuses a budget over `i64::MAX` bytes with `TooLarge`.
    pub fn new(name: impl Into<String>, kind: Provenance, cache_budget: u64) -> Self;

    /// The name exactly as declared.
    pub fn name(&self) -> &str;

    /// Whose bytes its files are.
    pub fn kind(&self) -> &Provenance;

    /// The initial cache budget in bytes, as declared, not its current
    /// setting. Pinned files' bytes don't count toward it.
    pub fn cache_budget(&self) -> u64;
}

/// Where this device keeps `T`: the store keys (`StoreKeyring`) or the
/// member's identity (`MemberIdentity`).
pub enum CustodyChoice<T: KeyMaterial> {
    Keyring,
    Passphrase(Passphrase),
    /// Starts empty; holds only this handle's session: what opening,
    /// creation, restore or join puts there.
    InMemory,
    Custom(Arc<dyn Custody<T>>),
}

impl CovenHandle {
    /// The stable id, including before storage setup.
    pub fn store_id(&self) -> StoreId;

    /// This installation's device id, available before setup and retained after close.
    pub fn device_id(&self) -> DeviceId;

    /// The same committed location as Coven::storage_config; refused after close.
    pub async fn storage_config(&self) -> Result<Option<StorageConfig>, SyncError>;

    /// Closes the store: stops syncing, operation and file work, closes every
    /// connection, erases the unlocked custody sessions and releases the writer
    /// lock. Closing waits for no answer from storage or from a person. Coven
    /// drops each upload, download, read and status request under way, the
    /// sync pass, and each call waiting on storage or a sign-in; a dropped
    /// call fails with `StoreClosed`. Coven keeps what that work recorded, and
    /// the next open goes on from there, as after a crash (§17.9, Appendix
    /// F.4). A deletion writing its record finishes that first, so no later
    /// open meets the write half done. Open file streams and outstanding file
    /// I/O retain their shared deletion guards. Later database calls on any
    /// clone fail with `DbError::StoreClosed`; custody calls fail with `KeyError::StoreClosed`.
    /// Reports every failure of closing workers and connections, one alone as
    /// itself and several chained as `SyncError::Cleanup`; cancellation does
    /// not stop closing.
    pub async fn close(&self) -> Result<(), SyncError>;

    /// Deletes this store from this device and leaves it. With storage set
    /// up, a location recorded without credentials is refused as
    /// `SignInRequired`, and unsent work unless discarding it as `Unsent`;
    /// both change nothing. Then the deletion records itself in the store's
    /// directory, with `unsent`, and publishes this device's removal
    /// (§14.1), waiting until it applies. A failure before the removal is
    /// journaled removes the record and is `Sync`, the store as it was. From
    /// the journal on it only goes forward: a failure closes the handle and
    /// is `Unfinished`, and the store lists as being deleted
    /// (`Unfinished::Deletion`), refuses opens with `DeletionUnfinished` and
    /// is finished by `CovenBuilder::resume_deletion` (§11.6). Once the
    /// removal applied, or with no storage set up, it closes, a failure
    /// there being `Closing`, and deletes as `Coven::discard_store`. A device
    /// already stopped for good publishes nothing, nor does one that finds
    /// its removal, or a replacement of its member's keys, as it connects or
    /// publishes, in a slot it reads or by the scan for its store keys
    /// (§11.6, §13.1). The call runs to its end even if the app drops its future.
    /// Closing the store while the removal is being published ends it there:
    /// the call fails `Unfinished`, and the deletion stays recorded, as after
    /// a crash. Only this device leaves: the person's restore code and S3 key
    /// stay. On the computer that keeps the store the call publishes no
    /// removal: the store's storage goes too (§20.3).
    pub async fn delete_store(
        &self,
        unsent: IfUnsent,
        on_progress: impl Fn(Progress<DeletionStep>),
    ) -> Result<(), StoreDeletionError>;

    /// The writes and files this device committed and has not uploaded, from
    /// one committed snapshot: what deleting the store would lose. With storage
    /// set up, `delete_store(IfUnsent::Refuse)` refuses with these counts.
    /// Available while disconnected.
    pub async fn unsent_work(&self) -> CovenResult<UnsentWork>;

    /// The same pre-built query, live (E4).
    pub fn subscribe_unsent_work(&self) -> LiveQuery<UnsentWork>;

    /// The SQLite settings the store's connections have in effect.
    pub async fn sqlite_settings(&self) -> Result<SqliteSettingsInEffect, DbError>;

    /// Checkpoints the store's WAL between writes, returning what SQLite
    /// reports. `Restart` and `Truncate` wait up to the busy timeout for
    /// reads still using the WAL, and report `busy` if they outlast it.
    /// `NotStarted` when another connection was checkpointing or committing.
    pub async fn checkpoint(&self, mode: CheckpointMode) -> Result<WalCheckpoint, DbError>;

    /// Gives back free pages of a store created with incremental auto-vacuum,
    /// between writes. On any other store it does nothing.
    pub async fn incremental_vacuum(&self, pages: IncrementalVacuum) -> Result<(), DbError>;

    /// Frees every connection's cached pages that no statement is using, for
    /// when the OS warns of low memory or the app goes to the background.
    /// One release on an idle reader frees them all, since SQLite keeps them
    /// in one pool; safe at any time, and never waits for a write.
    pub async fn release_memory(&self) -> Result<(), DbError>;

    /// Changes the rows of the app's host tables with `edit`, all at once
    /// (E1, E4): a read takes every one of the call's changes or none, and
    /// each live query that read a row it changes runs again, as for a
    /// write. Nothing is written to the database. A panic in `edit`, a put
    /// or delete of a table the app didn't declare included, changes no row
    /// and fails the call with `DbError::Bug` (E15).
    pub async fn change_host_tables<R>(
        &self,
        edit: impl FnOnce(&mut HostTableRows<'_, '_>) -> R + Send + 'static,
    ) -> Result<R, DbError>
    where
        R: Send + 'static;

    /// Read committed plaintext records still awaiting upload in application tests.
    #[cfg(feature = "test-utils")]
    pub async fn test_queued_writes(
        &self,
    ) -> Result<Vec<coven_format::write::WriteRecord>, DbError>;

    /// Check that each fill's SQL gives the rows that its triggers left in
    /// its tables (§9.4), for an application's test to call after its own
    /// writes. For each fill it drops the fill's triggers as a load does,
    /// runs the SQL, and compares the tables with what they were; a fill
    /// whose tables differ fails with `FillCheckError::Differs`. It keeps
    /// nothing of what it runs. It can't find a statement that fills without
    /// emptying first, such as `INSERT OR REPLACE` with no `DELETE`, which
    /// leaves stale rows in a load over rows.
    #[cfg(feature = "test-utils")]
    pub async fn check_fills(&self) -> Result<(), FillCheckError>;
}

/// SQL that fills the local tables which some of the app's triggers keep
/// (§9.4).
#[derive(Clone, Copy)]
pub struct Fill {
    /// The name that coven's errors give the fill.
    pub name: &'static str,
    /// The triggers of the main schema that keep `tables`.
    pub triggers: &'static [&'static str],
    /// The device-local tables that those triggers keep.
    pub tables: &'static [&'static str],
    /// One or more statements that empty `tables` and fill them from what the
    /// store has, with the rows that the triggers would have left.
    pub sql: &'static str,
    // Only `triggers` write `tables`: the app's writes, bulk writes and
    // before-commit functions don't, since a load that uses the fill would
    // lose what they wrote. coven can't check this at the open.
}

/// Why `check_fills` failed.
#[cfg(feature = "test-utils")]
pub enum FillCheckError {
    /// A fill's SQL gives other rows in one of its tables than the triggers
    /// left there.
    Differs { fill: &'static str, table: &'static str },
    /// The store couldn't run the check, a fill's SQL failing among the
    /// reasons.
    Database(DbError),
}

/// The rows of the app's host tables, as one `change_host_tables` call
/// edits them. It reaches the app's tables alone, never coven's.
pub struct HostTableRows<'a, 'rows> { /* private */ }

impl HostTableRows<'_, '_> {
    /// Puts `row`, the values of `table`'s columns in the order its
    /// declaration gives them, in place of the row with its key if there is
    /// one, and says whether there was one. coven checks none of the
    /// declaration's types or constraints. Panics when the app declares no
    /// host table named `table`, when `row` holds another number of values
    /// than the table has columns, or when its key holds a NULL.
    pub fn put(&mut self, table: &str, row: Vec<types::Value>) -> bool;

    /// Deletes the row of `table` whose key is `key`, the values of its
    /// primary key's columns in the order the table declares them, if there
    /// is one. Panics when the app declares no host table named `table`, or
    /// when `key` holds another number of values than the table's primary
    /// key has columns.
    pub fn delete(&mut self, table: &str, key: &[types::Value]);
}

pub enum IfUnsent { Refuse, Discard }

/// Committed writes and staged files not yet uploaded.
pub struct UnsentWork { pub writes: u64, pub files: u64 }

impl UnsentWork {
    /// Whether anything waits to upload.
    pub fn is_empty(&self) -> bool;
}

/// Apple's file protection classes: when a file can be read and written,
/// against whether the device is locked (E1).
#[cfg(target_vendor = "apple")]
pub enum FileProtection {
    /// Readable and writable only while the device is unlocked.
    Complete,
    /// A file open when the device locks stays readable and writable, and new
    /// files can be made; a closed file opens only once it unlocks.
    CompleteUnlessOpen,
    /// Readable and writable from the first unlock after the device starts,
    /// locked or not. Apple's default for an app's files.
    CompleteUntilFirstUserAuthentication,
    /// Readable and writable whenever the device is on.
    None,
}

#[cfg(target_vendor = "apple")]
impl FileProtection {
    /// The class a file or folder has, read without opening it, so a locked
    /// device answers too; `Ok(None)` for a folder with no class of its own.
    #[cfg(feature = "test-utils")]
    pub fn of(path: &Path) -> std::io::Result<Option<Self>>;

    /// Whether a file made in `folder` can be given a class now, learned by
    /// giving a scratch file `Complete`.
    #[cfg(feature = "test-utils")]
    pub fn settable_in(folder: &Path) -> std::io::Result<ProtectionSupport>;
}

/// What a folder's volume does with protection classes now.
#[cfg(all(target_vendor = "apple", feature = "test-utils"))]
pub enum ProtectionSupport {
    /// The volume keeps classes, and a file can be given any of them.
    Keeps,
    /// The volume keeps no classes; a store whose app chose one is refused.
    KeepsNone,
    /// The volume keeps classes, but the device is locked, so a file can't be
    /// given `Complete` until it unlocks.
    Locked,
}

/// `SqliteSettings`, `SqliteSettingsInEffect` and the types of their fields,
/// `CheckpointMode`, `WalCheckpoint` and `IncrementalVacuum` are sqlive's,
/// which coven re-exports (sqlive's spec, section 10).

/// Whether an app function's result depends on its arguments alone; only a
/// deterministic one can appear where a stored value depends on it, and it
/// carries the version of its results (§4).
pub enum Determinism { Deterministic { version: u32 }, Nondeterministic }

/// The arguments SQLite passes one call of an app function.
pub struct FunctionArguments<'a>(/* private */);

impl FunctionArguments<'_> {
    /// Argument `index`, counted from zero, converted as a row's column is.
    /// An index past the function's arguments panics.
    pub fn get<T: types::FromSql>(&self, index: usize) -> SqliteResult<T>;
    /// Argument `index`, counted from zero, as SQLite holds it.
    pub fn get_raw(&self, index: usize) -> types::ValueRef<'_>;
}
```

Example:

```rust
let coven = Coven::new(app_dir, "com.example.notes", Arc::new(CrashReports))?; // E15
let handle = coven.builder()
    .synced_tables(tables())                        // E2
    .namespaces(vec![
        Namespace::new("attachments", Provenance::UserProvided, 2 << 30),
        Namespace::new("thumbnails", Provenance::AppProvided, 256 << 20),
    ])
    .migrations(migrations())                       // E13
    .create_store("Household", "Ana's laptop", "Ana", |member| format!("person:{member}"), &["Gifts"], |write, circles| {
        // Ana's first write: a row in the Gifts circle (§10.3).
        write.execute("INSERT INTO notes VALUES('welcome', 'Hello', ?1)", [circles[0].to_string()])?;
        Ok(())
    })
    .await?;
```

Example, choosing a not-shared Dropbox store when both app keys are registered:

```rust
handle.authenticate(OAuthAccess::Dropbox(DropboxAccess::AppFolder)).await?;
handle.setup_oauth_storage(
    StorageConfig::Dropbox { location: DropboxLocation::AppFolder, account_label: None },
    |progress| show_setup_step(progress),
).await?;
// A shared choice uses DropboxAccess::FullDropbox and
// DropboxLocation::SharedFolder { namespace_id } instead.
```

### E2 Declaring synced tables

- Table names in declarations match SQLite identifiers without regard to ASCII
  case. Opening records SQLite's spelling, which identifies the table in writes,
  snapshots and file retention.
- Declaration getters let app tests inspect builder choices without opening a store.
  They borrow the declarations as supplied, preserving spelling and order; they do
  not report the opened schema or current cache budgets. Getters whose names would
  collide with a builder method use `get_`; boolean getters use `is_`.
- Each synced table declares its kind of key ([§9.2](coven.md#92-keys-and-unique-values)),
  how its rows get their audience ([§15](coven.md#15-circles)), and which of its
  columns reference a file ([§17](coven.md#17-files)). It may restrict direct writes to
  each row's original creator with `owner_only()`, or to admins with
  `admin_only()` ([§9.6](coven.md#96-owner-and-admin-tables)).
- Owner and admin tables use the same foreign-key actions, unique
  constraints, CHECKs and shared triggers as other synced tables. Opening and schema raises
  enforce the ordinary schema rules, including SET DEFAULT's refusal; no
  owner-column or owner-specific RESTRICT requirement is added.
- A table declares at most one of `audience_column` and `audience_from`;
  opening refuses both with `SchemaError::TwoAudiences`. A table that
  declares neither is in the store.

```rust
pub enum RowIdentity {
    /// Each new row gets a UUID, version 4 or 7, in canonical lowercase form.
    IndependentUuid,
    /// App-derived keys: equal keys are one row everywhere.
    SharedKey,
}

/// Who may change a synced table's rows directly (§9.6). The later of
/// `owner_only` and `admin_only` decides; a table with neither is `Anyone`.
pub enum WritePermission {
    /// Every member.
    Anyone,
    /// Only the member whose write created the row.
    Owner,
    /// Only a member who is an admin just before the write's slot.
    Admin,
}

impl SyncedTable {
    /// The table name exactly as supplied to the declaration.
    pub fn name(&self) -> &str;

    /// The declared kind of row identity.
    pub fn identity(&self) -> &RowIdentity;

    /// The declared primary-key columns, in order; defaults to `id`.
    pub fn get_key_columns(&self) -> &[String];

    /// Who may change the table's rows directly.
    pub fn write_permission(&self) -> WritePermission;

    /// The root audience column, including when inheritance was also declared.
    /// Opening refuses a declaration with both audience sources.
    pub fn get_audience_column(&self) -> Option<&str>;

    /// The audience foreign key, including when a root column was also declared.
    /// Opening refuses a declaration with both audience sources.
    pub fn get_audience_from(&self) -> Option<&str>;

    /// The declared file reference columns, in declaration order.
    pub fn file_columns(&self) -> &[FileColumn];

    /// The shared trigger names, in declaration order, including repetitions.
    pub fn shared_triggers(&self) -> &[String];

    /// Declares a synced table and its kind of key.
    pub fn new(name: impl Into<String>, identity: RowIdentity) -> Self;

    /// The columns of its primary key, in order, matching the table's
    /// PRIMARY KEY. Without this call the key is the one column `id`.
    pub fn key_columns<I, S>(self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>;

    /// Only each row's original creating member may directly update or delete
    /// it. Shared-trigger targets count as direct writes; exact foreign-key
    /// consequences are verified separately (§9.6). No app owner column is needed.
    /// A breaking migration may change every row, whichever member's device
    /// runs it. A row that it gives a new key belongs to the member whose
    /// device raises the schema, so keep the keys of rows that are to keep
    /// their owners.
    pub fn owner_only(self) -> Self;

    /// Only a member who is an admin as of the write's slot may directly
    /// insert, update or delete its rows, whoever created them. Shared-trigger
    /// targets count as direct writes; exact foreign-key consequences are
    /// verified separately (§9.6). A breaking migration may change every row,
    /// whichever member's device runs it.
    pub fn admin_only(self) -> Self;

    /// Root audience column: bind Audience or CircleId; NULL and
    /// noncanonical text are refused (§15).
    pub fn audience_column(self, column: impl Into<String>) -> Self;

    /// A descendant: each row takes the audience of the row its
    /// `foreign_key` column points at (§15.1).
    pub fn audience_from(self, foreign_key: impl Into<String>) -> Self;

    /// Declares a column holding a file's id, or NULL (§17.2). A table may
    /// declare several; each references its own file. Opening checks the
    /// column against the table's schema: it must exist, be declared once,
    /// not be generated, and be no SQL foreign key, since coven writes it
    /// when its row moves to another audience. No table may hold an SQL
    /// foreign key into `coven_files` (`FilesForeignKey`).
    pub fn file_column(self, column: FileColumn) -> Self;

    /// Declares the trigger `name` on this table as shared (§9.4); every
    /// trigger not declared shared is local. Opening refuses a shared trigger
    /// without `WHEN NOT coven_applying()`, naming it.
    pub fn shared_trigger(self, name: impl Into<String>) -> Self;
}

/// A namespace's kind: whose bytes its files are (§17.1).
pub enum Provenance {
    /// The user's own file at a path on their device; coven records it and
    /// never copies, changes or deletes it (§17.1).
    UserProvided,
    /// Bytes the app hands to coven, which keeps and owns them.
    AppProvided,
}

/// When a write setting a file reference goes out (§17.4).
pub enum Binding {
    /// Once its file is stored, together with it: the write and every later
    /// write of this device wait for the upload. Its files are app files of
    /// at most `limit` bytes.
    Bound { limit: u64 },
    /// At once; the file is on its uploader only until it is stored.
    Trailing,
}

/// The size limit of a bound reference that declares none: 1.5 MiB (§17.4).
pub const BOUND_FILE_LIMIT: u64 = 3 << 19;

/// A column holding a file's id, or NULL (§17.2). It references the file
/// as a foreign key references its parent, in the row's own audience.
pub struct FileColumn { /* private fields */ }

impl FileColumn {
    /// A trailing file reference held in `column`.
    pub fn new(column: impl Into<String>) -> Self;

    /// Bound, naming files of at most `BOUND_FILE_LIMIT` bytes (§17.4).
    pub fn bound(self) -> Self;

    /// Bound, naming files of at most `limit` bytes (§17.4).
    pub fn bound_with_limit(self, limit: u64) -> Self;

    /// Refuse a write that changes the reference once it names a file
    /// (`FileWriteOnce`).
    pub fn write_once(self) -> Self;

    /// The column exactly as declared.
    pub fn column(&self) -> &str;

    /// When a write setting the reference goes out.
    pub fn binding(&self) -> &Binding;

    /// Whether a reference, once it names a file, can't change.
    pub fn is_write_once(&self) -> bool;
}
```

Which columns are file references, and whether each is write-once, changes
only with a breaking migration
([§18.1](coven.md#181-telling-an-addition-from-a-breaking-change)): every
device must read the same cells as references. Opening with changed file
columns and no migration fails with `SchemaError::FileColumnsChanged`. A
reference's binding and size limit change freely: they decide only when this
device sends its own writes.

A bound reference holds the write that sets it, and every later write of this
device, until its file is stored, so other devices get the row and the stored
file together ([§17.4](coven.md#174-bound-and-trailing-references)). It names
only app files within its limit: a larger file fails the write with
`BoundFileTooLarge`, a user's file with `NamespaceKind`, and a file on one
device only that no bound upload stores, such as one staged with
`Place::DeviceOnly`, with `DeviceOnly`. Keep bound files small: every later
write waits for them.

Example:

```rust
fn tables() -> Vec<SyncedTable> {
    vec![
        // A root: each note is the store's or a circle's.
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
        // Descendants of notes. Each attachment references the user's own
        // file, in the `attachments` namespace (E1), and never changes it.
        SyncedTable::new("attachments", RowIdentity::IndependentUuid)
            .audience_from("note_id")
            .file_column(FileColumn::new("file").write_once()),
        // A thumbnail the app makes, in the note's audience. It is bound:
        // the thumbnail row reaches other devices with its stored file.
        SyncedTable::new("thumbnails", RowIdentity::IndependentUuid)
            .audience_from("note_id")
            .file_column(FileColumn::new("file").bound()),
        // In the store, with keys from the tag's name.
        SyncedTable::new("tags", RowIdentity::SharedKey),
        // A shared key over two columns, which includes note_id (§15.2).
        SyncedTable::new("note_tags", RowIdentity::SharedKey)
            .key_columns(["note_id", "tag_id"])
            .audience_from("note_id"),
    ]
}
```

### E3 Writing

- App SQL runs in one transaction; errors roll back rows and files
  ([§4](coven.md#4-writing-locally)).
- Coven's own state changes are steps on the same `CovenWrite`, beside the
  app's SQL: each runs where it is called, the write's later SQL sees it, and
  it commits or rolls back with the app's statements. A failed step fails the
  write even if the closure goes on and returns success (`StepFailed`). A
  step's refusal passed on with `?` keeps its own error: the write fails
  with `CovenError::Sync`, holding the step's `SyncError`, such as
  `SyncError::NotPending` for retrying an operation that isn't pending
  ([§4](coven.md#4-writing-locally)).
- A statement SQLite fails fails the write too, even if the closure drops
  the error and returns success (`StatementFailed`): SQLite may have kept
  part of its change, or undone rows coven saw it change. A closure that
  returns its own error keeps it. `QueryReturnedNoRows`, and the closure's
  own mapping errors, fail nothing ([§4](coven.md#4-writing-locally)).
- A write fails with its closure's own error type. Ana's music app has a
  `LibraryError` of its own; its closures return one, and `write` gives
  back the app's own value, never one wrapped in coven's error that the app
  must take apart. An app with no error type of its own uses `CovenError`.
  The type implements `WriteFailure`: it takes coven's `DbError` and
  SQLite's error with `From`, says which bug it carries (E15), and keeps a
  failed rollback or byte removal beside the write's own failure, as
  `CovenError`'s `Rollback` and `FileCleanup` do. Without them, a failed
  rollback would be lost behind the app's error, while every later call
  fails with `RollbackFailed` because of it
  ([§4](coven.md#4-writing-locally)).
- A bulk write runs SQL on device-local tables alone, as plain SQLite: no
  row change is recorded, a table empties in one step, and after commit each
  live query that read a table it changed runs again, whatever rows it read
  ([§4](coven.md#4-writing-locally)).
- Ordinary reload queues app writes with their original authored view. Required audience reloads
  and an audience's wait for its rebuild return `AudienceReloading`; self-replacement returns
  `MemberKeysChanging`. Retry after installation to author against its state
  ([§12.3](coven.md#123-replacing-a-members-keys),
  [§16.5](coven.md#165-coming-back-after-a-long-absence)).

```rust
/// The app bytes one staging writes to coven's copies, each file given a
/// new id; a failure discards them (E3). It borrows the store's id source
/// while the app stages.
pub struct WriteBatch<'a> { /* private fields */ }

/// Files staged before the write that puts them in rows, with what the
/// staging's batch returned (§17.3, E3). It holds nothing close waits for:
/// dropped without a write, or after the store closes, its copies are
/// removed by the next write or open.
pub struct StagedFiles<T> { /* private fields */ }

/// One write's SQL and coven's steps, in one transaction (§4, E3).
pub struct CovenWrite<'write> { /* private fields */ }

/// The app's SQL as a member begins: the creator's first write, run by
/// `create_store` after slot 1 applies and before the store is visible
/// (§10.3, E1). It has `execute`, `execute_batch`, `query_row`, `query` and
/// `query_compiled` as `CovenWrite` does, and `SqlRead` and `SqlWrite`; it
/// has no operation, file or administrative step, so it changes nothing in the
/// store's membership.
pub struct MemberWrite<'write> { /* private fields */ }

/// A bulk write's SQL access, borrowing its connection (§4, E3).
pub struct BulkSqlContext<'connection> { /* private fields */ }

/// An error a write's closure fails with, which coven's own failures and
/// SQLite's convert into, and which keeps a failed rollback or byte removal
/// beside the write's own failure (§4, E3). `CovenError`, `DbError` and
/// `SyncError` implement it; an app implements it for its own error type.
pub trait WriteFailure: From<DbError> + From<rusqlite::Error> + coven::task::CarriesBug {
    /// The write failed with `self`, and SQLite then failed to roll it back.
    fn with_rollback(self, rollback: rusqlite::Error) -> Self;
    /// The write failed with `write`, and removing the bytes it released
    /// failed with each of `failures`.
    fn with_cleanup(write: Self, failures: Vec<DbError>) -> Self
    where
        Self: Sized;
}

/// A user's original read whole once before a write: its path, size and
/// modification time, and the content hash and chunk hashes of the bytes the
/// read found, which coven records and checks the original against;
/// callers cannot change them (E3).
pub struct PreparedUserFile { /* private fields */ }

impl PreparedUserFile {
    /// Its size in bytes when it was read, which coven records and checks
    /// the original against.
    pub fn size(&self) -> u64;
    /// Its modification time when it was read: the exact value coven
    /// records and checks the original against, at the precision the
    /// operating system gives (§17.3).
    pub fn modified_at(&self) -> SystemTime;
}

/// Where a staged file is to be, app bytes or a user's original (§17.3). On the
/// computer that keeps the store each staged file is stored, whichever place
/// the app names (§20.3).
pub enum Place {
    /// On this device only, with no upload.
    DeviceOnly,
    /// Uploaded; on this device only until its upload is stored.
    Cloud,
    /// Uploaded, as `Cloud`, and kept whole here too once stored: the write
    /// switching it to the cloud pins it on this device, which makes its
    /// cache copy from coven's copy of app bytes, and downloads a user's
    /// original's from storage, never reading the original (§17.8).
    CloudKeptHere,
}

/// The facts recorded for a user's original file (§17.1).
pub struct UserFile {
    /// The user's path, which coven never changes or deletes.
    pub path: PathBuf,
    /// Its size in bytes.
    pub size: u64,
    /// Its recorded modification time.
    pub modified_at: SystemTime,
}

/// A file's record as this device read it (§17.2, E8).
pub struct FileRef { /* private fields */ }

impl CovenHandle {
    /// Runs one write: the app's SQL and coven's steps, in one transaction.
    /// A statement or shared trigger targeting another owner's row refuses
    /// the transaction with DbError::NotOwner, and one targeting an admin
    /// table's row while this device's member is no admin refuses it with
    /// DbError::NotAdmin (§9.6). Authorized foreign-key actions may change
    /// that row under the declared schema.
    pub async fn write<F, R, E>(&self, write: F) -> Result<R, E>
    where
        F: FnOnce(CovenWrite<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: WriteFailure + Send + 'static;

    /// Runs one bulk write: SQL that changes device-local tables alone, as
    /// plain SQLite with no pre-update hook, so emptying a table takes one
    /// step (§4). A statement that would write a synced table, itself or
    /// through a trigger or foreign-key action, fails the write with
    /// `SyncedTableInBulkWrite`; one that would write coven's tables with
    /// `InternalTable`. Triggers still run, and so do the app's
    /// before-commit functions that follow a table the closure may write,
    /// after it (§9.4, E1). After commit, every live query that read a table
    /// the write's statements or the functions' may change runs again once, whatever rows it read: a small
    /// change that should rerun only the live queries reading its rows
    /// belongs in `write`. Failures, the write lock,
    /// a closed store and a failed handle are as for `write`.
    pub async fn write_bulk<F, R, E>(&self, sql: F) -> Result<R, E>
    where
        F: FnOnce(BulkSqlContext<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: WriteFailure + Send + 'static;

    /// Stages app bytes and users' originals for a write that puts them in
    /// rows (§17.3): `stage` stages each file and returns what that write
    /// needs, such as the ids staging gave them, and the write takes it with
    /// `put_staged`. App bytes are streamed to coven's own copies, synced and
    /// flushed before this returns; an original is not read. On the computer
    /// that keeps the store coven makes an encrypted object of app bytes and a
    /// description of an original in the storage folder instead, and needs no
    /// connection for it (§20.3). Close waits for staging and its cleanup,
    /// including cancellation, but not for the staged files it returns. An
    /// undeclared namespace fails with `UndeclaredNamespace`, and one of the
    /// other kind with `NamespaceKind`; a failed copy or flush removes what it
    /// wrote.
    pub async fn stage_files<F, T, E>(&self, stage: F) -> Result<StagedFiles<T>, E>
    where
        F: FnOnce(&mut WriteBatch<'_>) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: WriteFailure + Send + 'static;
}

impl WriteBatch<'_> {
    /// Stages app bytes as a new file in an app namespace, kept in coven's
    /// own copy, and returns its id for a row to reference. `bytes` is a
    /// byte buffer, or a stream read once, so a large file never has to fit
    /// in memory. The write that takes it makes the file's record, on this
    /// device only; for `Place::Cloud` it also queues the upload, which
    /// switches the record to the cloud when it completes (§17.3).
    pub fn put_file(&mut self, namespace: &str, bytes: impl Into<FileSource>, place: Place)
        -> FileId;

    /// Stages a user's original, read whole once already, as a new file in a
    /// user namespace and returns its id for a row to reference. The write
    /// that takes it makes the file's record, on this device only, and for the
    /// cloud queues its upload. Coven records the original's path, size,
    /// modification time and the hashes its read found, which its upload
    /// checks, now or when the file moves to the cloud; it never changes the
    /// original, nor reads it here (§17.1, §17.3).
    pub fn put_user_file(&mut self, namespace: &str, original: PreparedUserFile, place: Place)
        -> FileId;
}

/// A portable single filename: ASCII letters, digits, `-`, `_` and interior
/// dots, up to 255 bytes. Windows device names are refused on every platform.
pub struct FileName(/* private */);

impl FileName {
    /// The validated filename, for recording an owned file in local metadata.
    pub fn as_str(&self) -> &str;

    /// Validate a single filename before it is joined to an owned directory.
    pub fn new(name: impl Into<String>) -> Result<Self, FileNameError>;
}

/// A name that could escape its directory or alias a Windows device.
pub enum FileNameError {
    /// The name is empty or exceeds a filesystem component's length.
    Length,
    /// The name contains a forbidden byte, starts with a dot or ends with one.
    Character,
    /// The name names a Windows device, even with an extension.
    Reserved,
}

pub enum FileSource {
    Bytes(Vec<u8>),
    Stream(Pin<Box<dyn AsyncRead + Send>>),
}

/// One move's identity on this device, never reused (§17.3). ToSql/FromSql
/// bind/read it as an SQL integer, as `coven_uploads.move` and
/// `coven_pending.move` hold it (E4).
pub struct MoveId(pub i64);

/// A file of this device, on it only, to move to the cloud (§17.3).
pub enum MoveFile {
    /// A user's original: its upload checks the bytes it sends against the
    /// size, modification time and chunk hashes its staging recorded.
    User(FileId),
    /// As `User`, and kept whole here too once stored (§17.8).
    UserKeptHere(FileId),
    /// An app file, uploaded from coven's copy.
    App(FileId),
    /// As `App`, and kept whole here too once stored, its cache copy made
    /// from coven's copy (§17.8).
    AppKeptHere(FileId),
}

impl CovenWrite<'_> {
    /// Puts files `stage_files` staged into this write and returns what its
    /// batch returned, such as their ids, for this write's rows to reference
    /// (§17.3). The write makes each file's record, in the audience of the
    /// rows that name it, and queues its upload for the cloud; on the computer
    /// that keeps the store the record is a stored file's, and nothing uploads
    /// (§20.3). Files another open store staged, or this one before it closed,
    /// fail with `PreparedElsewhere`, and files staged before this computer
    /// became the one that keeps the store with `StagedBeforeSetup`.
    pub fn put_staged<T>(&self, staged: StagedFiles<T>) -> Result<T, DbError>;

    /// Stages a new file over an existing file's bytes, for a row in any
    /// audience, and returns its id for that row to reference. The write
    /// makes it in the audience of the rows that reference it, with
    /// `from`'s namespace, size, place and key; nothing is uploaded again. A
    /// file on this device only gives a new file on this device only, over
    /// the same original or coven's copy. The write fails with `FileAbsent`
    /// if this device has no record of `from`, and with `NotThisDevice` if
    /// `from` is on another device only. A stored `from` of a circle this
    /// device's member has left fails it with `NotInCircle`, and one of an
    /// audience being reloaded with `AudienceReloading` (§17.2).
    pub fn existing_file(&self, from: FileId) -> FileId;

    /// Records a move of these files to the cloud (§17.3). Each must be on
    /// this device only (`NotThisDevice`, `NotDeviceOnlyHere`, `FileAbsent`)
    /// and in no move, a failed one included (`FileInMove`, naming the move). The write reads no file: a user's
    /// original uploads with what its staging recorded. The move survives
    /// restarts; once every file is stored, one write switches them all to
    /// the cloud, changing no app row. A missing original waits; one changed
    /// since its staging, even keeping its size and modification time, fails
    /// the move before a changed byte is sent, and the move's record says
    /// which until the app cancels it. `coven_moves` lists the move's files
    /// with its state from this write on, a failed move's too, until a
    /// switch or a cancel ends it (E4). On the computer that keeps the store a
    /// stored file is there already, and the move fails with `StoredHere`
    /// (§20.3).
    pub fn move_to_cloud(&self, files: Vec<MoveFile>) -> Result<MoveId, DbError>;

    /// Cancels a move, failed or still moving: every file stays on this
    /// device only, and its record and its list in `coven_moves` end. A write staging files for the
    /// cloud returns no move id; `coven_uploads.move` names the move of
    /// each file still uploading (E4). A cancelled move cancels again
    /// without effect; a finished one fails with `MoveFinished`, a bound
    /// file's with `MoveBound` (§17.4), and an id this device never gave a
    /// move with `MoveUnknown`.
    pub fn cancel_move(&self, id: MoveId) -> Result<(), DbError>;

    /// Ordinary SQL inside the write.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> rusqlite::Result<()>;
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

impl BulkSqlContext<'_> {
    /// Ordinary SQL inside the bulk write, on device-local tables; it reads
    /// any table app SQL reads.
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> rusqlite::Result<()>;
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

/// The facts of a member's latest admission, or of slot 1 for the store's
/// creator, which the app's joining write reads (§10.3, §13.2).
pub struct Joining {
    /// The member whose device registers.
    pub member: MemberId,
    /// The name the member's join request carried, or the creator's
    /// `create_store` was given; none after a recovery.
    pub person: Option<String>,
    /// The circle their latest admission made, or the creator's private
    /// circle slot 1 made.
    pub circle: CircleId,
}

/// App SQL inside a joining write: the statements of a local write and none
/// of coven's steps, so it reaches no operation, file or journal. Returning
/// an error rolls back the write and the transaction it runs in: the
/// registration's, or, for a write that waited for audiences, the one after
/// which none waited.
pub struct JoiningWrite<'write> { /* private fields */ }

impl JoiningWrite<'_> {
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> rusqlite::Result<()>;
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    /// Runs a compiled read within this write (`SqlRead::query_compiled`).
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

/// App SQL inside an app before-commit function (§9.4, E1): it reads any
/// table app SQL reads, with the transaction's changes, and writes
/// device-local tables only. Returning an error rolls back the transaction
/// the function runs in, and so does a statement that failed, even when the
/// function goes on.
pub struct CommitSql<'a> { /* private fields */ }

impl CommitSql<'_> {
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> rusqlite::Result<()>;
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

/// Reads a user's file once, before the write, recording its size, whole-file
/// hash and plaintext chunk hashes, which its upload checks, whether it is
/// staged for the cloud or on this device only and moved later. `progress`
/// receives the bytes read so far. Fails if the file changes while it is
/// read. Its path may be any the operating system opens, valid Unicode or
/// not (§17.1). The read holds one place of `lease` until it ends, whichever
/// way it ends (E1).
pub async fn prepare_user_file(
    path: &Path,
    lease: &FileLease,
    progress: impl Fn(u64) + Send + Sync,
) -> Result<PreparedUserFile, DbError>;

/// The text that shows `path`, as `coven_path_text` shows its recorded bytes
/// (§17.3): valid UTF-8 as it is, each other byte as `\x` and two uppercase
/// hex digits, and a backslash already in a name as it is. For a name the
/// app syncs or shows; it can't be turned back into the path.
pub fn path_text(path: &Path) -> String;

/// The path's bytes as coven records them in `coven_user_files.path`
/// (§17.3): on Unix the path's own bytes, on Windows its UTF-16 in WTF-8. A
/// path that is valid Unicode is its UTF-8 on both. An app that keeps paths
/// of its own keeps them as these bytes, so it opens a file by them again
/// and matches them against the paths coven records.
pub fn path_bytes(path: &Path) -> Vec<u8>;

/// The path that `path_bytes` gave `bytes`. Bytes it never gives on this
/// operating system fail: on Windows, bytes that aren't WTF-8, such as a
/// Latin-1 name recorded on Linux. Unix takes any bytes.
pub fn path_from_bytes(bytes: Vec<u8>) -> Result<PathBuf, PathBytesError>;

/// Bytes that are no path on this operating system.
pub struct PathBytesError;

/// A time as `coven_user_files` lists a modification time, in
/// `modified_seconds` and `modified_nanos` (E4): whole seconds since the Unix
/// epoch, rounded down, and the nanoseconds past that second, from 0 through
/// 999,999,999 (§17.3). Half a second before the epoch is (-1, 500,000,000).
/// An app compares a file's time on disk with the view's through it.
pub fn unix_seconds_and_nanos(time: SystemTime) -> (i64, u32);
```

Example:

```rust
let note_id = UuidText(Uuid::now_v7());
let attachment_id = UuidText(Uuid::now_v7());
let prepared = prepare_user_file(&path, &lease, |read| show_progress(read)).await?;

let staged = handle
    .stage_files(move |batch| {
        Ok::<_, CovenError>(batch.put_user_file("attachments", prepared, Place::Cloud))
    })
    .await?;

let file = handle
    .write(move |sql| {
        let file = sql.put_staged(staged)?;
        sql.execute(
            "INSERT INTO notes (id, title, audience) VALUES (?1, ?2, ?3)",
            (&note_id, "Paint colors", Audience::Store),
        )?;
        sql.execute(
            "INSERT INTO attachments (id, note_id, title, file) VALUES (?1, ?2, ?3, ?4)",
            (&attachment_id, &note_id, "Swatches", file),
        )?;
        Ok::<_, CovenError>(file)
    })
    .await?;
```

App bytes are staged the same way:

```rust
let staged = handle
    .stage_files(move |batch| Ok::<_, CovenError>(batch.put_file("covers", cover_bytes, Place::Cloud)))
    .await?;
let cover = handle
    .write(move |sql| {
        let cover = sql.put_staged(staged)?;
        sql.execute("UPDATE notes SET cover = ?1 WHERE id = ?2", (cover, &note_id))?;
        Ok::<_, CovenError>(cover)
    })
    .await?;
```

Staging on this device only, then moving to the cloud as one move:

```rust
let prepared = prepare_user_file(&path, &lease, |read| show_progress(read)).await?;
let staged = handle
    .stage_files(move |batch| {
        Ok::<_, CovenError>(batch.put_user_file("attachments", prepared, Place::DeviceOnly))
    })
    .await?;
let file = handle
    .write(move |sql| {
        let file = sql.put_staged(staged)?;
        sql.execute(
            "INSERT INTO attachments (id, note_id, title, file) VALUES (?1, ?2, ?3, ?4)",
            (&attachment_id, &note_id, "Swatches", file),
        )?;
        Ok::<_, CovenError>(file)
    })
    .await?;
// Later, when the person moves it to the cloud: nothing is read again.
let moved = handle
    .write(move |sql| Ok::<_, CovenError>(sql.move_to_cloud(vec![MoveFile::User(file)])?))
    .await?;
```

### E4 Reading

- Reads run on several read-only connections at once ([§4](coven.md#4-writing-locally)).
- A one-shot read, as `read`, records nothing of what it reads: nothing runs
  it again. A *live query*, as `subscribe` returns, is sqlive's `LiveQuery`,
  which coven re-exports with the other live query types. sqlive's spec states
  how one runs, which writes run it again, what its calls wait for and which
  errors end it ([sections 3 to 8](../crates/sqlive/SPEC.md#3-live-queries)).
- A live query's errors are results and don't end it, except the one saying
  the store closed (`StoreClosed`) or its handle fails every call
  (`RollbackFailed`, `StatePersistence`, `CheckpointFailed`,
  `StatisticsFailed`, `MemoryJudgingFailed`, `WallTimer`, or `StoreFailed`
  for state a bug may have left wrong), and one that carries a bug, as a run that panicked does
  (`DbError::Bug`, E15): after that one, `next_blocking()` returns `None`, and
  never repeats it. A run that fails before it records a read, as when a
  reader doesn't open, runs again after the next commit, whatever that commit
  changes, so a screen doesn't keep its error until the store reopens
  ([sqlive section 3](../crates/sqlive/SPEC.md#3-live-queries)). The examples
  below call `next_blocking()` on a blocking
  thread for brevity; a program with no runtime calls it alone.
- A write's call returns with its live queries marked, in release builds too,
  and before their new results. A query the write changes is marked as the
  write commits, or, when a run of it is reading then, as that read ends. A
  program that answers only after the screens have the new rows, as a save in
  Ana's app might, reads each query's `mark()` and waits for the runs
  ([sqlive section 3](../crates/sqlive/SPEC.md#3-live-queries)).
- A read fails with its closure's own error type, as a write does (E3), and
  a live query with the error type its caller names: Ana's music app's
  closures return its `LibraryError`, and its live query of albums, a
  `LiveQuery<_, LibraryError>`, delivers one. The type takes coven's
  `DbError` with `From` and says which bug it carries (E15). `process` fails
  with the same type. An app with no error type of its own uses
  `CovenError`, and names it as a live query's:
  `LiveQuery<Vec<String>, CovenError>`.
- A screen runs one live query over the local database for each concern it
  shows, such as a list's rows, the list's count or a header's totals. Each
  query's SQL returns what the screen draws for its concern, rows in the order
  the screen draws them ([§4.1](coven.md#41-showing-data)). Writes go to the
  database and live queries carry them to every screen; the app keeps no second
  copy of rows to sort, filter or count. A value computed across tables that a
  screen sorts or filters by lives in a local table that local triggers keep in
  the same write. Only values with no table, such as progress, stay in memory,
  each on its own stream.
- The closure passed to `read` runs SQL while it holds its read snapshot and a
  reader connection, and a live query runs its statements the same way;
  `process` maps the result to the app's types after the connection is
  released.
- A live query runs compiled reads alone (`read!`, [§4.2](coven.md#42-compiled-statements)):
  one, two on one snapshot (`Both`), or a read of coven's own tables that
  coven gives, such as `SyncStatus::live()`, and a request with nothing to
  read reads none (`Maybe`), while a request with something to read returns
  its rows together with the request. A list whose sort picks one of several
  statements reads each one's rows as one type (`ReadAs`). Each of the two
  that `Both` reads may be a compiled read, a `ReadAs`, a `Maybe`, a
  `CovenRead` or another pair. A one-shot read runs the same reads with
  `SqlReadContext::reads`. Each statement takes its values
  from its own parameters, and no Rust runs between two statements, so a
  live query can't take one statement's values from another's rows. A
  screen whose rows depend on other rows reads them in one statement. A
  one-shot read takes a closure, which may run any SQL.
- Table-backed built-in reads work offline. Each `subscribe_x()` counterpart reports the same
  committed data and later changes as its corresponding one-shot read.
- Upload progress counts provider-confirmed parts; file progress counts verified bytes
  committed to the cache. Neither reports bytes merely received or sent. How
  far a transfer in flight has got, bytes handed over or received included,
  is on the transfer watches (E7, E8): memory only, keyed by file, with no
  table or live query.
- This device's open invites are the view `coven_invites` (E10), what the
  sync state is computed from and what the person's retry would do the views
  `coven_sync_status` and `coven_retry_effect` (E5), which a live query
  follows like any other.
- E.g. Ana's app reads `members()` to draw its first list, or subscribes with
  `subscribe_members()` to receive that same list and later committed changes.
- Subscriptions show current results, as slots apply. Their callback
  histories need not match between devices (§10).
- Offer a removed row elsewhere with the same key (§8.4); copying to a new key
  can produce two rows. Published owner and unique claims follow slot order.
- *Coven's state in SQL.* App SQL reads twenty views of coven's own tables
  and eight tables, `coven_files`, `coven_pins`, `coven_pin_requests`,
  `coven_moves`, `coven_upload_queue`, `coven_pending`, `coven_library_bytes`
  and `coven_archive_bytes`, on every handle, in reads, writes and migrations
  alike
  ([§4](coven.md#4-writing-locally)). They are coven's to define and the app's
  to rely on: the columns below are stable. Each is true in every transaction
  that changes the tables behind it, and a live query that reads one reruns
  when coven changes them. The app can't write them, or name an object of its
  own after one.
- The app's migrations may declare local triggers on `coven_files`,
  `coven_pins`, `coven_pin_requests`, `coven_moves`, `coven_upload_queue` and
  `coven_pending`, AFTER their changes, writing only
  local tables and reading only what app SQL reads
  ([§9.4](coven.md#94-triggers)). A trigger on `coven_files` sees each record
  made, switched to its stored bytes (`UPDATE OF coordinates`) and deleted, on
  this device and as another device's write applies; it is how the app learns
  that a file uploaded elsewhere is stored. Making or dropping such a trigger
  changes only this device, so its migration is an addition
  ([§18.1](coven.md#181-telling-an-addition-from-a-breaking-change)). Count or
  group the queue by what such a trigger keeps: `coven_uploads` joins what
  each file waits for into every row it reads.
- A column that holds one of coven's values by name, `coven_members.role`,
  `coven_devices.state` or `coven_sync_status.provider`, reads as its type,
  and its `name()` gives the text the column holds. The type's `FromStr`
  parses the same text when it comes from a JSON array of the column's
  values: Ben's music app gathers each person's device states with
  `json_group_array(d.state)` and parses each string, so the app keeps no
  copy of coven's names that could differ from them. Text that names no
  value fails with `UnknownName`.
  `MemberAccess::from_columns` reads `account` and `access_key_id` together,
  from the columns or from a JSON object of them.
- The file views and tables name files, not rows, by the file's id as
  canonical UUID text, read as `FileId`, the id the app's file reference
  columns hold ([§17.2](coven.md#172-files-and-references)). So a join reads
  `u.file=p.file`, and a file two rows reference is listed once.
- `coven_file_device(coordinates)` gives the device a file is on, as
  `coven_devices.device` holds it, for a file on one device only, and NULL for
  a stored one. `coven_key(v1, v2, ...)` gives a row's key as coven stores it
  (format.md D3), for the app's own key columns in key order.
  `coven_path_text(path)` gives the text that shows an original's path from
  the bytes `coven_user_files.path` holds, as `path_text` gives it (E3); NULL
  gives NULL, and a value that isn't bytes fails the statement. All three are
  deterministic, so an index on an expression can hold them. `coven_key` takes
  one value or more, up to the 1,000 an SQL call can pass; `coven_key()` with
  none fails the statement.
- Whether a file is being sent now lasts only as long as the process, and is
  never stored. `coven_uploads.sending` and `coven_sending` read it from a table
  the upload worker keeps in memory, as it stood at the read's snapshot, and a
  live query that reads either runs again as an upload it shows starts or ends.
  So does whether a stored file is being downloaded to keep whole, which
  `coven_downloading` reads, again as each download it shows starts or ends. A
  read-only handle transfers nothing, and shows every file waiting and none
  downloading.
- `coven_device_only_downloading` lists the files this process is downloading
  to make device-only. A live query runs again when a download it shows starts
  or ends. `coven_device_only_placed` lists files with a copy coven has placed
  in the chosen folder and still reserves for a switch. The placement
  transaction moves the copy from one view to the other. The placed view reads
  placement from the database and reservations from memory, as they stood at the
  read's snapshot. Each view lists a file once, even when concurrent calls
  prepare it at different paths. A read-only handle reserves and downloads no
  copies, so both views are empty.
- The device's network is the same kind of fact. `coven_network`'s `usable`
  and `metered`, and `coven_uploads.metered`, read it from the store's watch
  of the network (E5), as it stood at the read's snapshot, and a live query
  that reads one runs again as the fact it shows changes. A read-only handle
  watches nothing: it shows `usable` NULL and nothing metered, with the setting as
  stored. The tables in memory behind these views are coven's own: app SQL that
  reads one fails with `InternalTable`.
- `coven_sync_state` and `coven_upload_phases` are the two views whose rows
  coven's own code computes. `coven_sync_state` reads the facts coven computes
  the sync state from and passes them to `_coven_sync_state`, which runs the
  computation that the Lean model of [§19.1](coven.md#191-what-the-app-sees)
  checks. A status screen reads the view beside its own rows in its live query,
  which runs again whenever one of those facts changes, a transfer starting or
  ending included, and gives the current state as its first value.
  `SyncStatus::read` reads the view's row as a `SyncStatus` once, and
  `SyncStatus::live()` follows it in a live query. `coven_upload_phases` passes
  each queued upload's facts to `_coven_upload_phase`, which runs the
  computation of its phase that `uploads()` runs and the Lean model of
  [§17.9](coven.md#179-uploads) checks, so a screen that lists files reads what
  each upload is doing beside its own rows, and its live query runs again as the
  pause, the network, a send, a retry or a record changes it. Both read the
  sync that the handle runs, through `coven_sync_status` and
  `coven_retry_effect` (E5), and a live query of either runs again as that
  changes too.
- The sync that a handle runs is the same kind of fact as the network: it
  lasts only as long as the process. `coven_sync_status` shows its location,
  what its running pass moved, whether a worker's panic halted it and which kind
  of address reaches the computer that keeps the store (§20.2), beside how the
  last pass ended and when sync last finished, which the store's
  database stores; `coven_retry_effect` shows whether it is started and what
  stops its passes. coven puts the handle's location in memory as the handle
  opens, from the settings file and the keychain, and puts each later change
  in the step that makes it, so a process that ends leaves nothing behind. A
  read-only handle runs no sync, so it shows sync not running, nothing moving,
  nothing halted and no route, with the location its own open read and the last pass
  that the writer recorded.
- The app's own facts that last only as long as its process go in its host
  tables (E1, [§4.1](coven.md#41-showing-data)). App SQL reads and joins them
  on every handle, in reads, writes and migrations alike, and a live query
  that reads one runs again as `change_host_tables` puts or deletes a row it
  read, as it does for a write. A read takes them as they stood at its
  snapshot, as it takes coven's tables in memory. Each handle's rows are its
  own and start empty, so a read-only handle shows only the rows it put
  itself. SQLite runs no trigger on a host table, so no local trigger
  follows one.
- Count what is being sent through `coven_sending`, which holds one row per
  upload in flight and finds each by index. Counting `sending` over
  `coven_uploads` reads every queued file.
- A pending record's cause is the text of the error the running process met
  for it, written with the record. Opening clears every cause: one an earlier
  run wrote names a failure nothing has met since (E5).
- *The app's schema outside a store, in tests.* With the test-utils feature,
  `make_readable_objects` makes every object app SQL reads, on a connection a
  test opened itself, outside any store, as every store makes it: the eight
  tables above, `coven_library_bytes` with its rows at no bytes, and the twenty
  views. The function also makes the tables of coven's own that the views read
  or that the test writes below fill, all empty but three: the database's table
  of the last pass and the last synced time, with its one row from a store's
  creation; the table in memory of the network, which has the one row of a
  network coven has heard nothing of, so `coven_network` has its one row; and
  the table in memory of the sync a handle runs, which has the one row of a
  handle with no location and sync not running, so `coven_sync_status` and
  `coven_retry_effect` have their one row. The function registers coven's SQL
  functions there too, `coven_key`, `coven_file_device` and `coven_path_text`
  among them, with the device the test names as this device. coven transfers no
  files there and watches no network, so the transfer and network views show
  what a read-only handle shows. `coven_sync_state` shows the state that sync's
  own computation, the one every store registers, gives from the facts there. A
  test that runs the app's schema there calls it first, so the app's triggers
  and views apply and run as in a store, and the app keeps no copy of coven's
  objects or functions that could fall behind them. A build script that checks
  the app's SQL against coven's objects reads the same objects as text from
  `readable_objects_sql`, with no connection and no function. The function
  then makes the app's host tables, which the test passes as its builder
  declares them, as ordinary empty tables, whose rows the test writes with
  SQL. A build script that compiles the app's statements takes coven's
  objects and the app's host tables in `compiler_setup`. The
  `coven-schema` crate depends on no coven crate and no async runtime, so a
  build script takes it without compiling coven's runtime. coven writes no other
  rows on that connection. Of coven's triggers that keep the six tables an app's
  triggers may follow in a store, those that keep `coven_pending` run there too:
  the test writes the rows coven would in the other five. The test gives coven's
  views and `coven_pending` their rows with test writes, each running the
  statements coven's own code runs:
  - `record_user_file` takes a file's id, the original's path and
    modification time, and the bytes it holds, and records the original as
    staging it for the cloud does, with the size, content hash and chunk
    hashes of those bytes, so `coven_user_files` lists it.
  - `record_invite` journals an invite as creating it does, at the stage a
    `RecordedInvite` names: granting, waiting with or without a request, or
    approving a request, each request from a new person with the name they
    typed or from a member recovering. `coven_invites` shows it. An invite
    for a new person gives the role `Member`, and each invite's `made_at` is
    seven days before its `expires_at`, in 2096.
    `refuse_invite` ends it as a provider's sharing refusal does:
    `coven_operations` lists its outcome under the kind `Invite`, with the
    refused address, and it leaves `coven_invites`.
  - `record_change` journals a `StoreChange`, the change of an admin
    entry, as the app's write does, and `coven_operations` lists it running
    under its kind.
    `finish_operation` ends it with an outcome in the outcome type of its
    kind (E6), which `coven_operations` then shows. An outcome of another
    type fails, as coven never writes one.
  - `record_pending` saves a `PendingRecord` as coven saves one, and
    coven's triggers show it in `coven_pending`, as an app's triggers on
    that table see it.
  - `record_connected_storage` records a `StorageConfig` as the store's
    storage with this device holding its credentials, as opening a
    connected store does. Until a test calls it, `coven_sync_state` shows
    `not_synced`, whatever else the test records.
  - `record_last_pass` saves a `LastPass` as how the last pass ended, as the
    loop saves it, so `coven_sync_state` computes its state from it beside
    the pending records the test saves. With the storage connected, a
    `LastPass::failed` of an operation's record and the same record saved
    with `record_pending` give `failed`; one of `Removal::Device` and its
    `Removed` record give `removed`; and a record whose reason is
    `MemberKeysReplaced`, with no last pass, gives `needs_reset`.

  Ben's test of his invite screen records Dan's invite waiting with his
  request, and a pending record that holds Carol's invite because no
  storage is connected, and checks the screen's rows.
- *A read's and a lookup's cost, in tests.* With the test-utils feature,
  `test_track_work` counts SQLite's steps as SQLite counts them for each
  statement: the app's statements in `query` and `query_row`, and apart,
  sqlive's lookups judging whether a write changed rows a live query joins
  ([sqlive's spec, section 7](../crates/sqlive/SPEC.md#what-a-lookup-costs)). A
  test that runs the same read, or the same write beside the same live query,
  over a small table and a large one fails when its steps grow with the table.
  The app's statements count in writes and migrations too. `test_track_work`
  also counts the footprints sqlive builds, each of which says what one
  statement lets its live query narrow, and the sources, cores and edges they
  hold (`WorkCounts`).
- *What applying a change costs, in tests.* With the test-utils feature,
  `test_track_work` also counts the CPU time that each thread applying a slot
  uses inside that call, on every connection it uses (`apply_cpu`). A test
  that applies a change of few rows and one of many, or the same change under
  a small schema and a large one, fails when the time grows with more than
  the change.
- *A statement's bound parameters, in tests.* With the test-utils feature,
  `test_limit_bound_parameters` lowers the most parameters one statement can
  bind, on the writer and every reader, from SQLite's limit of 32,766 to the
  number the test gives. A test of a read that must bind a list as one value,
  not one parameter for each item, lowers it to a few and passes a list longer
  than that, instead of building a list over SQLite's limit.
- *What every read costs, in tests.* With the test-utils feature, `run_reads`
  runs each compiled read of an app on a store and returns the SQLite steps and
  the rows of each statement, or why it did not run. Before it counts a
  step, `run_reads` replaces the query planner's statistics with those of the
  store's rows, so two stores with the same rows give the same counts. A
  statement stops after
  the steps the test gives, so one that would run for minutes fails in
  seconds. The app's build writes the list of its
  reads, and its test gives the values they bind. Ben's test runs his reads on
  stores of 10, 100 and 1,000 albums, states that a store can have 100,000, and
  gives the runs to `growth::failures`. It names each read whose steps grow
  faster than its rows, and each that would take too many steps on a store of
  100,000 albums
  ([sqlive-compose's spec, section
  13](../crates/sqlive-compose/SPEC.md#13-testing-what-a-read-or-a-write-costs)).
- *What every write costs, in tests.* With the test-utils feature, `run_writes`
  runs the saves that an app's test gives it and says what each of the app's
  compiled writes took in them, in the form `growth::failures` takes. It counts
  the steps that a write's runs and their triggers took, and the rows that the
  write itself changed, but not the rows that triggers changed. The count covers
  the writes that `execute`, `query` and `query_row` ran to their ends. Like
  `run_reads`, `run_writes` first replaces the planner's statistics, so the same
  saves on the same rows count the same steps. Ben's test imports the same
  album into stores of 10, 100 and 1,000 albums, and the check names each write
  that takes more steps in the larger store to change the same rows, and each
  write that none of his test's saves ran.
- *What a statement depends on, in tests.* sqlive's `read_report`, with sqlive's
  test-utils feature, says which rows of each table and view a statement depends
  on when a live query runs it ([sqlive's spec, section
  12](../crates/sqlive/SPEC.md#12-testing-what-a-statement-depends-on)). A test
  that depends on sqlive asserts the report of Ben's album page, and fails when the page's statement
  starts to read `tracks` whole.

| View | Column | Holds |
|---|---|---|
| `coven_files`: each file this device has a record of, the files its rows and lost values reference; a table coven writes ([§17.2](coven.md#172-files-and-references)), which local triggers can follow | `id` | the file's id as canonical UUID text, read as `FileId` |
| | `audience` | the store or the circle the record is in |
| | `size` | its size in bytes |
| | `hash` | its content hash, 32 bytes; NULL until it is stored |
| | `coordinates` | where it is (format.md D12): stored at a location with its key, or on one device only; read the device with `coven_file_device` |
| | `namespace` | its namespace, which fixes its kind |
| `coven_file_reads`: each file this device has a record of, with where a read on this device takes its bytes from ([§17.7](coven.md#177-reading-a-file)), by its record | `file` | the file's id, as in `coven_files` |
| | `source` | `stored` for a stored file, which a read takes from the cache or storage; `stored_here` for a stored file on the computer that keeps the store, which a read takes from the person's original or the storage folder ([§20.3](coven.md#203-where-a-store-lives)); `here` for a file on this device only, which a read takes from its original or coven's copy; NULL for a file on another device only, which a read here fails with `DeviceOnly` |
| `coven_user_files`: each user original this device records, while its file's record exists here and doesn't put the file on another device only ([§17.3](coven.md#173-staging-a-file)). On the computer that keeps the store it has the files that this installation staged or stored at setup. A file from before a reset or a restore in place, and another device's new file over an original here, have no row and still read from the original ([§20.3](coven.md#203-where-a-store-lives)): their path is in the storage folder, which no SQL reads | `file` | the file's id, as in `coven_files` |
| | `path` | the original's path as the operating system's bytes, which coven never changes: on Unix its own, on Windows its UTF-16 in WTF-8, as `path_bytes` gives them; show it with `coven_path_text`, and turn it back into a path with `path_from_bytes` |
| | `size` | its size in bytes, recorded when it was staged |
| | `modified_seconds` | its modification time when it was staged, exactly as coven records it and checks the original against, in two parts: whole seconds since the Unix epoch, rounded down, so negative before 1970 |
| | `modified_nanos` | the nanoseconds past `modified_seconds`, from 0 through 999,999,999: half a second before the epoch is -1 and 500,000,000. `unix_seconds_and_nanos` gives a time on disk as the same pair (E3) |
| `coven_uploads`: each file waiting in this device's upload queue, as `uploads()` lists it | `file` | the file's id; this device uploads it |
| | `position` | its place in the queue, smallest first: the order uploads start in |
| | `paused` | 1 while the app has paused uploads (`set_uploads_paused`) and the upload is trailing; 0 for a bound upload, which the pause doesn't hold ([§17.4](coven.md#174-bound-and-trailing-references)) |
| | `metered` | 1 while the network is metered, the app moves files only on unmetered networks, and the upload is trailing; 0 for a bound upload, which the setting doesn't hold ([§17.9](coven.md#179-uploads)); follows the network, which isn't stored |
| | `retry_at` | when its retry wait ends, in milliseconds since the Unix epoch; NULL with none |
| | `pending` | its pending record, read as `PendingRecord`; NULL with none |
| | `bytes_confirmed` | the encrypted bytes the provider confirmed in its resumable session, as `UploadProgress` gives them (E7); NULL with no session, as for a file sent in one request |
| | `bytes_total` | the whole encrypted size its session sends; NULL with no session |
| | `sending` | 1 while this process sends it; never stored, so 0 after reopening and on a read-only handle |
| | `move` | the move its upload belongs to, read as `MoveId`, for `cancel_move`: the id `move_to_cloud` returned, or the move of the write that staged it ([§17.3](coven.md#173-staging-a-file)); files sharing one upload share it. NULL for a bound file's upload, whose move can't be cancelled ([§17.4](coven.md#174-bound-and-trailing-references)) |
| `coven_upload_phases`: each file waiting in this device's upload queue with what its upload is doing, the phase `uploads()` gives it (E7); coven's own code computes it in the read and never stores it | `file` | the file's id, as in `coven_uploads` |
| | `phase` | the phase's kind, in snake case: `uploading`, `stored`, `waiting` or `failed` |
| | `wait` | while it waits, what for, the first that holds, in snake case: `not_syncing`, `cooling_down`, `sync`, `paused`, `metered`, `keys_changing`, `retrying` or `queued` (E7); NULL otherwise |
| | `at` | when the wait ends, in milliseconds since the Unix epoch: for `retrying` its retry, as `coven_uploads.retry_at` holds it, and for `cooling_down` the provider's cooldown, as `coven_retry_effect.cooling_until` holds it; NULL otherwise |
| | `pending` | while it has failed, the pending record that says why, by its `coven_pending.position`: its own, or its move's when that names the original it uploads; NULL otherwise |
| `coven_sending`: each queued file this process is sending now, one per upload in flight | `file` | the file's id, as in `coven_uploads` |
| | `position` | its place in the queue, as in `coven_uploads` |
| `coven_downloading`: each stored file this process is downloading now to keep whole, for a pin (E8); never stored | `file` | the file's id |
| `coven_device_only_downloading`: each file this process is downloading to make device-only (E8) | `file` | the file's id |
| `coven_device_only_placed`: each file whose placed copy still waits for its switch to device-only (E8) | `file` | the file's id |
| `coven_upload_pause`: whether uploads are paused, in one row, with an empty queue too | `paused` | 1 while the app has paused uploads (`set_uploads_paused`); persisted across reopening |
| `coven_cache_bytes`: each namespace the app has declared in this store, including one that a later version no longer declares, and its cache on this device ([§17.8](coven.md#178-cache-and-pinning)) | `namespace` | the namespace's name |
| | `budget` | its budget in bytes, declared or since set (`set_cache_budget`) |
| | `cached` | the bytes of its cached chunks and headers, which the budget counts |
| | `pinned` | the bytes of its pinned whole copies, which the budget doesn't count |
| | `pinning` | the bytes of the partial downloads that stopped pins left in it, which the cache neither counts nor evicts |
| `coven_library_bytes`: the store's own files on this device, one row per part, from the store's creation on ([§17.8](coven.md#178-cache-and-pinning)); a table coven writes | `part` | `database`, the store's database file; `inputs`, the input database's; `copies`, coven's copies of app files that a row names; `captures`, the snapshot and floor bodies this device captured to upload; `storage`, the storage folder of a store that this computer keeps, at 0 on another device; or `rebuild`, a rebuild's store while one runs |
| | `bytes` | the part's size in bytes. For a database file, its size as its last checkpoint left it: coven writes it as the store opens and after each checkpoint that changes it, and leaves out the WAL beside it. For `copies`, coven writes it in the write that keeps or releases a copy, and counts a copy that files share once. For `captures`, coven adds a body's size in the transaction that journals its bytes, and subtracts it before it deletes the body's file. For `storage`, coven measures the folder at its first use after the store opens, and writes the row after each change of the folder. For `rebuild`, the sizes of the rebuild's store's own files together: coven makes the row before the rebuild makes its folder, and deletes the row when it moves the rebuild's folder aside to delete the folder |
| `coven_archive_bytes`: each archive a reset kept in the store's directory ([§19.3](coven.md#193-another-copy-of-the-same-device)); a table coven writes: coven writes a row as the store opens after the swap that kept the archive, and deletes it as coven moves the archive out of the directory to delete it | `archive` | the archive's name in the store's directory |
| | `bytes` | the size of everything in it, in bytes |
| `coven_network`: the device's network as coven last heard from the platform, and the setting that holds transfers on a metered one, in one row (E5, E7) | `usable` | 1 while the device has a usable network, 0 while it has none, NULL where coven can't tell; never stored, read from the platform as the store opens |
| | `metered` | 1 while that network is metered, and while coven can't tell after the platform failed to answer since opening; 0 with none, and where the platform never tells; never stored |
| | `unmetered_only` | 1 while the app moves files only on unmetered networks (`set_unmetered_only`); persisted across reopening |
| `coven_upload_queue`: each file waiting in this device's upload queue, as `coven_uploads` lists it; a table, which local triggers can follow | `file` | the file's id, as in `coven_uploads` |
| | `position` | its place in the queue, as in `coven_uploads` |
| | `stored` | 1 once storage has the upload's bytes, while the file waits for the rest of its move; 0 until then ([§4](coven.md#4-writing-locally)) |
| `coven_pins`: each file this device keeps pinned, whole on this device (E8); a table, which local triggers can follow | `file` | the file's id |
| `coven_pin_requests`: each file a switch to the cloud asked this device to keep whole, whose pin coven has not yet made (E8); a table, which local triggers can follow: a row appears as the switching write records the request and goes as the request ends, whether by the pin made, the app's unpin or the file gone | `file` | the file's id; the copy the request keeps and its wait are coven's, and `pin_requests` reads them |
| `coven_moves`: each file of each move to the cloud that is still moving or has failed ([§17.3](coven.md#173-staging-a-file)), one row per file, since a file is in at most one move; a table, which local triggers can follow: a move's rows appear in the write that records it, a file's as it joins a moving move as a new file over a moving file's bytes, their state changes in the transaction that fails the move, a file's row goes with its record, and the rest go in the write that cancels or switches the move | `move` | the move, read as `MoveId`: the id `move_to_cloud` returned, or the move of the write that staged the file; a bound file's move is listed too, though `cancel_move` refuses it with `MoveBound` ([§17.4](coven.md#174-bound-and-trailing-references)) |
| | `state` | `moving` while its uploads are queued, `failed` once a changed original failed it: its files stay on this device only, none waits for an upload, and the move's pending record says which original until the app cancels it |
| | `file` | the file's id; a file a failed move lists stays in it, and `move_to_cloud` refuses it with `FileInMove`, naming the move, until the app cancels the move |
| `coven_sync_status`: what this installation's sync state is computed from, in one row, with no storage set up too (E5): how the last pass ended and when sync last finished, which the store's database stores from its creation on, and the sync this handle runs, which it stores in memory from its open on; read the state from `coven_sync_state` | `storage` | `none` with no location recorded, `signed_out` with a location whose credentials this device doesn't hold, `connected` with both |
| | `provider` | the recorded location's provider by its `CloudProvider` name: `S3`, `Dropbox`, `OneDrive`, `CloudKit` or `OwnComputer`, read as `CloudProvider`; NULL with none |
| | `location` | the recorded location with its account and folder labels, the `StorageConfig` that `storage_config` returns, read as `StorageConfig`; coven puts it as the handle opens, in each step that records the location, and in the connection's step that records a new folder label (E5); NULL with none |
| | `last_pass` | how the last pass ended, read as `LastPass`; NULL until a pass ends on this device, which counts as synced, since setup, joining and restoring read the store to its end |
| | `moved` | what this handle's running pass moved last: `read` for a slot it hadn't read, `claimed` for a slot it claimed; NULL while it has moved nothing, and on a read-only handle |
| | `halted` | 1 once the upload worker's or the account follower's panic has halted this handle's sync until the store reopens (E15): no pass records how it ended from then on, so the failure the halt recorded stands; 0 until then, and on a read-only handle |
| | `route` | which kind of address of the computer that keeps the store carries this device's connection to it ([§20.2](coven.md#a-computer-that-keeps-the-store)), read as `ComputerRoute`: `local`, `external`, `relay` where a relay carries it, or `none` while no connection is open; NULL on the keeping computer, with another provider, and on a read-only handle |
| | `relay_serving` | on the computer that serves a store, how it stands with the relay ([§20.2](coven.md#a-computer-that-keeps-the-store)), read as `RelayServing`: `off`, `connecting`, `open`, `no_vouch`, `over_limit`, `unreachable`, `blocked`, `replaced` or `fault`; NULL while this handle serves no store |
| | `relay_limit` | on another device, the limit for which it leaves the relay alone now, read as `RelayLimit`: `day_bytes` or `too_many_devices`; NULL once that wait is over (§20.2), and from the next answer of the relay that names none |
| | `relay_until` | when the day's limit ends, in milliseconds since the Unix epoch, as the relay says; set with `over_limit` and with `day_bytes`, and NULL with each other value |
| | `relay_vouch` | on a phone with a `vouching_key`, how it stands as the one that vouches at the relay for the computer that keeps the store ([§20.2](coven.md#a-computer-that-keeps-the-store)), read as `RelayVouch`: `off`, `asking`, `valid`, `unanswered`, `too_many_requests`, `too_many_computers`, `needs_connection`, `cannot_attest`, `revoked` or `fault`; NULL with no such key and until the store connects |
| | `relay_vouch_until` | when the phone's vouch ends, in milliseconds since the Unix epoch, beside each `relay_vouch`, so a renewal that failed leaves it; NULL while the phone has no vouch |
| | `relay_vouch_next` | when the phone asks the relay again, in milliseconds since the Unix epoch, where a time decides that; NULL otherwise |
| | `last_synced` | when a pass last reached the end of the sequence, or setup, joining or restoring finished, in milliseconds since the Unix epoch by the store's clock; never earlier than before; NULL until then |
| `coven_retry_effect`: what the person's retry would do if made now, in one row, from the sync this handle runs, which it stores in memory from its open on (E5) | `effect` | `pass`, `cooling_down`, `failed` or `not_syncing`, computed from the columns below, read as `RetryEffect` with `RetryEffect::read` once or `RetryEffect::live()` in a live query, or, in an app's own query that joins the view, with `RetryEffect::from_columns(effect, cooling_until)` |
| | `syncing` | 1 while a started connection will plan; 0 from the handle's open until sync starts, and always on a read-only handle |
| | `held` | 1 while a failure only new credentials, another start, an iCloud account change, an update or a reset can clear holds every pass |
| | `cooling_until` | while syncing, when the provider cooldown holding every pass ends, in milliseconds since the Unix epoch by the store's clock, rounded up; NULL with no cooldown, and while stopped |
| `coven_sync_state`: the sync state a status screen shows, in one row (E5, [§19.1](coven.md#191-what-the-app-sees)); computed in the read by coven's own code, never stored | `state` | the state's kind, in snake case: `not_synced`, `syncing`, `waiting_to_sync`, `synced`, `offline`, `offline_with_unsent_changes`, `computer_not_reached`, `signed_out`, `no_access`, `storage_full`, `folder_missing`, `clock_wrong`, `update_needed`, `removed`, `needs_reset` or `failed` |
| | `last_synced` | when sync last finished, as `coven_sync_status.last_synced` shows it |
| | `pending` | the pending record that names the state, by its `coven_pending.position`; NULL when the last pass names it, or nothing does |
| | `detail` | the whole state, read as `SyncState`: what syncing does, what waiting waits for, the provider, the cause with its error's text, the removal or reset and what is unsent |
| `coven_pending`: every pending record (§19.1), once for each file it names, or once with no file; a table, which local triggers can follow: a record's rows appear in the transaction that records it, change as what the record says changes, a file's row appears as the record comes to name the file and goes as it stops naming it, and the rest go in the transaction that ends the record | `record` | the record, read as `PendingRecord`, without its cause |
| | `file` | for a record about stored bytes or an upload, each file over them on this device: the files the upload switches, or, while it switches none, the stored files, so a file the upload switches keeps its row as it is stored; for a record about a pin, its file; NULL otherwise |
| | `position` | its place in the order the records arose, smallest first; a record whose condition changes keeps its place |
| | `cause` | the text of the error behind the record, written with it, when this run met that error and no app call received it; NULL otherwise (E5) |
| | `move` | for a record about a move, such as its original found missing, the move, read as `MoveId` and joined to `coven_uploads.move`; NULL otherwise |
| | `operation` | for a record about an operation, the operation, read as `i64` for `OperationId` and joined to `coven_invites.operation` and `coven_operations.operation`; NULL otherwise |
| | `subject_kind` | the kind of `PendingSubject` the record is about, in snake case: `write`, `slot`, `key_copy`, `snapshot_file`, `upload`, `download`, `keep`, `move`, `operation`, `retention`, `audience` or `connection` |
| | `reason_kind` | the kind of `PendingReason` the record gives, in snake case: `missing`, `waits`, `key_unavailable`, `original`, `paused`, `failed` and so on, one for each variant |
| | `original_path` | for a record whose reason is `original`, the original's path as the operating system's bytes, the form `coven_user_files.path` holds, so a join on it finds the original's row; NULL otherwise |
| | `id` | the row's key, which SQLite picks: it names the row for live queries and means nothing else |
| `coven_invites`: this device's invites that haven't ended, each from the write that makes it until approval, decline, cancel or expiry ends it, each a write, or a pass refuses its request (E10) | `invite` | the invite with its stage, decoded with `operation` by `Invite::from_columns`, which `Invite::list` and `Invite::live` use |
| | `operation` | the invite's operation, which names its pending record in `coven_pending`, read as `i64` for `OperationId`; smallest first is the order the invites were made |
| | `stage` | `granting` until the invite's code is shown, `waiting` while it waits for its request or the admin's decision, `approving` once the admin approved the request; as `InviteStage` names them |
| | `request_member` | the member the invite's request names, as canonical UUID text and read as `MemberId`, once a request has arrived; NULL before |
| | `joiner_name` | the name the person asking typed; NULL for a recovery, and before a request has arrived |
| | `invite_id` | the invite's id, as canonical UUID text and read as `InviteId`, the id `Invite::id` carries |
| `coven_operations`: each operation an app's write journaled (§11.4), from that write's commit, and each storage setup, from its journal (§11.6), until a write acknowledges it, in the order they were journaled (E6) | `operation` | its id, read as `i64` for `OperationId` |
| | `kind` | what it does, read as `OperationKind` |
| | `outcome` | NULL while it runs; then how it ended, read in the outcome type of its kind (E6): `ChangeOutcome` for `RenameStore`, `SetRole`, `RemoveMember`, `RemoveDevice`, `RenameCircle`, `DeleteCircle`, `AddCircleMember`, `RemoveCircleMember` and `ApproveJoin`; `FreshChangeOutcome` for `CreateCircle` and `ReplaceMemberKeys`; `InviteOutcome` for `Invite`; `StorageSetupOutcome` for `StorageSetup`. A type fails to read an outcome its kinds never end with |
| | `outcome_kind` | NULL while it runs; then the variant of the outcome it ended with, in snake case: `landed`, `satisfied`, `rejected`, `stopped`, `stopped_unread`, `cancelled`, `undone` or `sharing_refused` |
| | `account` | for an invite that ended with a sharing refusal, the address it was to share with; NULL for every other outcome |
| `coven_members`: every member this device's applied slots name, former ones included | `member` | the member id as canonical UUID text, read as `MemberId` |
| | `role` | `admin` or `member`, read as `MemberRole` |
| | `removed` | 1 for a former member |
| | `is_self` | 1 for the member using this device |
| | `signing`, `sealing` | the member's current public keys, 32 bytes each, read as `[u8; 32]` for `SigningKey::from_bytes` and `SealingKey::from_bytes` |
| | `account`, `access_key_id` | how they reach storage (§14.3): their provider account, or the id of their S3 key, never its secret; one is NULL, as `MemberAccess` holds one or the other, and both are NULL for the store's creator until Set up storage records theirs (§10.3), and for a member of a store that a computer keeps, who has neither; read together as `Option<MemberAccess>` by `MemberAccess::from_columns` |
| `coven_devices`: every device a member registered | `device` | the device id's eight big-endian bytes, read as `DeviceId` |
| | `member` | its member, as in `coven_members` |
| | `name` | its name from its registration |
| | `state` | `active`, `removed` or `replaced`, read as `DeviceState` |
| | `is_self` | 1 for this installation |
| | `keeps_store` | 1 for the device on the computer that keeps the store, which nobody can remove, nor its `member` ([§10.1](coven.md#101-who-may-do-what)); 0 for each other device, and for each device of a store that no computer keeps |
| `coven_circles`: each circle this device's member is in, as `Circles::list()` lists them; a deleted circle isn't listed (§15) | `circle` | the circle id as canonical UUID text, read as `CircleId` |
| | `name` | its current name |
| `coven_circle_members`: each circle's members who remain in the store, as `Circles::members()` lists them; none for a deleted circle | `circle` | the circle, as in `coven_circles` |
| | `member` | the member, as in `coven_members` |
| | `is_self` | 1 for the member using this device |

```rust
/// Reads the `pending` and `record` columns of coven's views.
impl types::FromSql for PendingRecord;
/// Reads `coven_sync_status.last_pass`.
impl types::FromSql for LastPass;
/// Reads `coven_sync_status.location`.
impl types::FromSql for StorageConfig;
/// Reads `coven_operations.kind`.
impl types::FromSql for OperationKind;
/// Read `coven_operations.outcome` once it is not NULL, each for the kinds
/// it lists (E6).
impl types::FromSql for ChangeOutcome;
impl types::FromSql for FreshChangeOutcome;
impl types::FromSql for InviteOutcome;
impl types::FromSql for StorageSetupOutcome;
/// Reads a file id column: the app's file references and coven's file views.
impl types::FromSql for FileId;
/// Reads `coven_uploads.move`, `coven_pending.move` and
/// `coven_moves.move`, the move `cancel_move` takes.
impl types::FromSql for MoveId;
```

Example:

```rust
// The albums still uploading come first, one live query over the app's
// tables and coven's queue.
coven::read!(AlbumsUploadingFirst, r#"
    SELECT a.title FROM albums AS a
    ORDER BY EXISTS(SELECT 1 FROM photos AS p JOIN coven_uploads AS u
                    ON u.file = p.file
                    WHERE p.album_id = a.id) DESC, a.title
"#);
let albums: LiveQuery<_, CovenError> = handle.subscribe(AlbumsUploadingFirstParams {});
```

```rust
// How many of an album's photos are going out now: a lookup per file being
// sent, run again as each upload starts or ends.
coven::read!(AlbumSending(album: String), r#"
    SELECT count(*) AS n FROM coven_sending AS s JOIN photos AS p ON s.file = p.file
    WHERE p.album_id = :album
"#);
let mut sending: LiveQuery<_, CovenError> = handle.subscribe(AlbumSendingParams { album });
```

```rust
// The photos that can't upload, each with its error.
coven::read!(FailingPhotos, r#"
    SELECT e.record, e.cause, p.title FROM coven_pending AS e
    JOIN photos AS p ON e.file = p.file
"#);
// The rows derive no PartialEq, so the query compares what `process` makes.
let mut failing: LiveQuery<Vec<_>, CovenError> = handle
    .subscribe(FailingPhotosParams {})
    .process(|rows: Vec<FailingPhotosRow>| {
        Ok(rows.into_iter().map(|row| (row.record, row.cause, row.title)).collect())
    });
loop {
    failing.changed().await;
    let (failing_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = failing.next_blocking();
        (failing, answer)
    })
    .await
    .unwrap();
    failing = failing_next;
    let Some(rows) = answer else { break };
    show_failures(rows?);
}
```

```rust
/// SQL access to one read-only database snapshot (§4, E4), on either kind
/// of handle.
pub struct SqlReadContext<'connection> { /* private fields */ }

/// Which handle a read or a file stream comes from: the store's one
/// writer, or a read-only handle (E1). Sealed: these two are the only modes.
pub trait Mode: Clone + Send + Sync + 'static {}
/// The store's writer: `CovenHandle`'s reads and streams.
pub enum Writer {}
/// A read-only handle: `CovenReadHandle`'s reads and streams.
pub enum ReadOnly {}
impl Mode for Writer {}
impl Mode for ReadOnly {}

/// An awaitable read that keeps its store borrow until it finishes (E4).
pub struct PendingRead<'a, F, M: Mode = Writer> { /* private fields */ }

impl<F, R, E, M: Mode> Future for PendingRead<'_, F, M>
where
    F: FnOnce(SqlReadContext<'_>) -> Result<R, E> + Send + 'static,
    R: Send + 'static,
    E: From<DbError> + coven::task::CarriesBug + Send + 'static,
{
    type Output = Result<R, E>;
    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output>;
}

/// `LiveQuery`, `ReconfigurableLiveQuery`, `LiveQueryRequests`,
/// `LiveQueryRevision`, `LiveQueryClosed`, `ReconfigurableLiveQueryEvent`,
/// `LiveQueryCause`, `QueryMark`, `ReaderWaits`, `Waiting`, `WaitedCount`
/// and, with test-utils, `LiveQueryRuns` are sqlive's, which coven
/// re-exports (sqlive's spec, section 3). A `LiveQuery<T, E>` that
/// coven returns fails with `E`, which its caller names.

/// What a live query reads on each request (sealed): a compiled read
/// (`read!`), whose rows it returns; a read of coven's own tables that coven
/// gives (`CovenRead`), such as `SyncStatus::live()`; one whose rows read
/// as another type (`ReadAs`); one of these only when there is a request
/// (`Maybe`), which returns the request with its rows; or two of these on
/// one snapshot (`Both`), which return each one's rows.
pub trait LiveReads: Send + Sync + 'static {
    type Rows: Send + 'static;
}
impl<Q: coven::Read + Send + Sync + 'static> LiveReads for Q {
    type Rows = Vec<Q::Row>;
}
/// Two reads that a live query runs on one snapshot, such as a concern's read
/// that is too large for SQLite to prepare as one statement, or a window of a
/// list and the number of rows before it, which two different statements
/// read. Each side may be a pair too. When one side is a `Maybe` with no
/// request, the other side still runs.
pub struct Both<A, B>(pub A, pub B);
impl<A: LiveReads, B: LiveReads> LiveReads for Both<A, B> {
    type Rows = (A::Rows, B::Rows);
}
/// A read of coven's own tables, which coven gives for a live query and
/// reads in one statement. `U` is what it returns of rows of `T`.
pub struct CovenRead<T, U> { /* private fields */ }
impl<T, U> LiveReads for CovenRead<T, U> {
    type Rows = U;
}
/// A compiled read whose rows read as `R`: a list that one of several
/// statements reads, as its sort picks, each with its own row type, reads
/// its rows as one type whichever statement the request picks.
pub struct ReadAs<R> { /* private fields */ }
impl<R> ReadAs<R> {
    /// `read`'s rows, each made an `R` by `row`. A value of `read`'s that
    /// doesn't bind fails the run, as it does for `read` alone.
    pub fn new<Q: coven::Read + Send + Sync + 'static>(
        read: Q,
        row: impl Fn(Q::Row) -> R + Send + Sync + 'static,
    ) -> ReadAs<R>;
}
impl<R> LiveReads for ReadAs<R> {
    type Rows = Vec<R>;
}
/// A read that runs only when there is a request: a request with nothing to
/// read, such as a detail pane with nothing selected, reads nothing and
/// returns `None`, and the query runs again only for a new request. A
/// request returns its rows together with the request, so the caller has
/// neither without the other.
pub struct Maybe<Q, S> { /* private fields */ }
impl<Q, S> Maybe<Q, S> {
    /// The read `read` makes of `request`, or none when there is no request.
    pub fn new(request: Option<Q>, read: impl FnOnce(&Q) -> S) -> Self;
    /// The read `read` makes of `request`, or none when there is no request,
    /// or the error that `read` fails with.
    pub fn try_new<E>(
        request: Option<Q>,
        read: impl FnOnce(&Q) -> Result<S, E>,
    ) -> Result<Self, E>;
}
impl<Q: Clone + Send + Sync + 'static, S: LiveReads> LiveReads for Maybe<Q, S> {
    type Rows = Option<(Q, S::Rows)>;
}

/// An open file with checked identity, header and range-reading state (§17.7).
/// Retaining a stream prevents store deletion, including after the store closes.
/// A read-only handle's stream (`FileStream<ReadOnly>`) reads the same way
/// and records nothing: a failed read goes to its caller only.
pub struct FileStream<M: FilesMode = Writer> { /* private fields */ }

/// What a mode adds to its file owner (sealed with `Mode`): the writer's
/// upload settings, and nothing for a read-only handle, which runs no upload.
pub trait FilesMode: Mode {
    /// The mode's upload state, beside what every file read uses.
    type Uploads: Send + Sync + 'static;
}
impl FilesMode for Writer {
    type Uploads = UploadSettings;
}
impl FilesMode for ReadOnly {
    type Uploads = ();
}
/// The writer's copies of the upload settings (§17.4, §17.9); the app changes
/// them through `CovenHandle`, never through this type.
pub struct UploadSettings { /* private fields */ }

impl CovenHandle {
    /// A read of one consistent snapshot, run when awaited. Attach `process`
    /// to work on the result after the connection is released. It fails
    /// with the closure's own error type.
    pub fn read<F, R, E>(&self, read: F) -> PendingRead<'_, F>
    where
        F: FnOnce(SqlReadContext<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: From<DbError> + coven::task::CarriesBug + Send + 'static;

    /// A live query of `reads` (`LiveReads`). Coven records the tables and
    /// columns the reads read, and the rows their conditions allow, and
    /// reruns them only for writes that touch them. Its results fail with
    /// `E`, which the caller names.
    pub fn subscribe<S, E>(&self, reads: S) -> LiveQuery<S::Rows, E>
    where
        S: LiveReads,
        E: From<DbError> + coven::task::CarriesBug + Send + 'static;

    /// A live query whose request, such as a page or a search term, can be
    /// replaced without starting a new subscription: `reads` gives the
    /// reads of each request, or the error that fails its run, such as a
    /// request whose key doesn't decode. `process` gets the request with
    /// the rows its run read.
    pub fn subscribe_reconfigurable<Q, S, E>(
        &self,
        initial_request: Q,
        reads: impl Fn(&Q) -> Result<S, E> + Send + Sync + 'static,
    ) -> ReconfigurableLiveQuery<Q, S::Rows, E>
    where
        Q: Clone + PartialEq + Send + Sync + 'static,
        S: LiveReads,
        E: From<DbError> + coven::task::CarriesBug + Send + 'static;

    /// In debug builds, how many of the store's live queries a write has
    /// marked to run again whose run has not yet returned its result
    /// (sqlive's spec, section 3). A write's call returns before its
    /// changes reach the live queries, so an app's test that waits until
    /// every write has reached its screens waits until this is zero. A
    /// program that waits in a release build reads each query's `mark()`.
    ///
    /// This count includes a marked query that nobody asks for. An app that
    /// has to know which queries are about to run, and which wait for their
    /// reader, takes a query's `waits()` and starts a guard with its own
    /// `WaitedCount` while a reader waits: the app's count then includes each
    /// marked query with such a guard (sqlive's spec, section 3).
    #[cfg(debug_assertions)]
    pub fn undelivered_live_queries(&self) -> usize;

    /// In debug builds, whether a sync pass is owed or running: a write that
    /// the sync loop has not taken, a request for a pass (a start, a
    /// `sync_now` or a resume) that it has not read, or a pass it may begin
    /// now, including the one running. It is false while sync is stopped or
    /// paused, after the handle closes, and while a cooldown or a retry's
    /// backoff holds the pass, so it ends whatever the provider answers. A
    /// write's call returns after the commit has set it. An app's test that
    /// waits until it is false waits for a sync pass to end.
    #[cfg(debug_assertions)]
    pub fn sync_pass_owed(&self) -> bool;

    /// Every lost value and removed row, as `_coven_lost` holds them (§8.2, §8.4).
    /// References show what was written, even if their parents were deleted.
    pub async fn lost_values(&self) -> CovenResult<Vec<LostValue>>;

    /// `CovenWrite::dismiss_lost_values`, in a write of its own.
    pub async fn dismiss_lost_values(&self, values: &[LostValue]) -> CovenResult<()>;

    /// The lost values, as a live query.
    pub fn subscribe_lost_values(&self) -> LiveQuery<Vec<LostValue>>;
}

impl CovenWrite<'_> {
    /// Dismisses lost values the app has dealt with, as a step of this write
    /// (§4, §8.4), so every device drops them from `_coven_lost`; a removed
    /// row is deleted for good, with its cascade, and never comes back. The
    /// dismissals follow the app's own changes in the write's record, so a
    /// value restored and its loss dismissed in one write go together. A
    /// write that also changes a row its dismissals delete fails with
    /// `DismissedRowChanged`. Deleting an owned removed row requires its
    /// owner's permission (§9.6); dismissing a frozen record changes no row.
    /// A value no longer lost as it was is left alone.
    pub fn dismiss_lost_values(&self, values: &[LostValue]) -> Result<(), DbError>;
}

impl SqlReadContext<'_> {
    /// Ordinary SQL reads. A read context can't write.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    /// Runs a compiled read, on either kind of handle.
    pub fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    /// What `reads` returns, read once in this snapshot: the reads a live
    /// query runs, run as a one-shot read, so a screen's read and its first
    /// value are one value.
    pub fn reads<S: LiveReads>(&self, reads: &S) -> Result<S::Rows, DbError>;
}

/// The reads `SqlReadContext`, `CovenWrite`, `BulkSqlContext` and
/// `CommitSql` offer, so code that reads the same way inside a write and
/// outside one is written once. Inside a write it sees the write's own
/// changes.
pub trait SqlRead {
    fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
    /// Every row of a compiled read (`read!`), taken by its type and bound
    /// by its own parameters (coven.md §4.2).
    fn fetch<Q>(&self, statement: &Q) -> rusqlite::Result<Vec<Q::Row>>
    where
        Q: coven::Read;
    /// The first row `fetch` returns, or `QueryReturnedNoRows` when it
    /// returns none.
    fn fetch_row<Q>(&self, statement: &Q) -> rusqlite::Result<Q::Row>
    where
        Q: coven::Read;
    /// Every row of a `CompiledStatement`, mapped by the caller: a read's SQL
    /// with the footprint its compiler built, as `coven::Read`'s
    /// `compiled` gives it (sqlive-compose's spec, section 9). sqlive builds no footprint for it:
    /// the app carries the footprint compressed, and the store decompresses and
    /// decodes it once, when the statement first runs (sqlive's spec,
    /// section 4). It fails with `CompiledSchemaUnchecked` on a store opened
    /// without the app's schema fingerprint (`CovenBuilder::compiled_schema`),
    /// whose open so never checked that the footprint holds.
    fn query_compiled<T, P, F>(
        &self,
        statement: CompiledStatement,
        params: P,
        map: F,
    ) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}
impl SqlRead for SqlReadContext<'_> {}
impl SqlRead for CovenWrite<'_> {}
impl SqlRead for BulkSqlContext<'_> {}
impl SqlRead for CommitSql<'_> {}
impl SqlRead for JoiningWrite<'_> {}
impl SqlRead for MemberWrite<'_> {}

/// The writes every app SQL context that writes offers, so code that writes
/// is written once for each of them. Each reads as the writer does.
pub trait SqlWrite: SqlRead {
    /// Execute one app statement with parameters.
    fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    /// Runs a compiled write (`write!`) that returns no rows, and returns
    /// how many rows it changed (coven.md §4.2).
    fn run<Q: coven::Write>(&self, statement: &Q) -> rusqlite::Result<usize>;
    /// Runs a compiled write with a RETURNING clause, and returns every row
    /// the clause gives.
    fn run_returning<Q: coven::WriteReturning>(
        &self,
        statement: &Q,
    ) -> rusqlite::Result<Vec<Q::Row>>;
}
impl SqlWrite for CovenWrite<'_> {}
impl SqlWrite for BulkSqlContext<'_> {}
impl SqlWrite for CommitSql<'_> {}
impl SqlWrite for JoiningWrite<'_> {}
impl SqlWrite for MemberWrite<'_> {}

/// Compiled statements, coven's way to query (E4, coven.md §4.2):
/// `sqlive-compose`'s macros and the traits of what an app's build compiles of
/// them (sqlive-compose's spec, sections 9, 11 and 12). A generated row type
/// gives a column no `Option` where the compiler tells that it holds no NULL,
/// as of a scalar subquery that picks a `NOT NULL` column of a row around it,
/// or of that row's parent through a foreign key (sqlive-compose's spec,
/// section 8).
pub use sqlive_compose::{
    choice, fragment, read, records, write, Read, Returning, Statement, Write, WriteReturning,
};

impl<'a, F, R, E, M: Mode> PendingRead<'a, F, M>
where
    F: FnOnce(SqlReadContext<'_>) -> Result<R, E> + Send + 'static,
    R: Send + 'static,
    E: From<DbError> + coven::task::CarriesBug + Send + 'static,
{
    /// Runs `process` on the read's result on a separate worker, after the
    /// read has released its connection. The closure and result cross workers,
    /// so both must be Send and own any borrowed data.
    pub async fn process<P, T>(self, process: P) -> Result<T, E>
    where
        P: FnOnce(R) -> Result<T, E> + Send + 'static,
        T: Send + 'static;
}

/// Makes every object app SQL reads on `connection`, outside any store, as
/// every store makes it, and registers coven's SQL functions there with
/// `device` as this device and sync's computation of the sync state, then
/// makes the app's `host_tables`, as its builder declares them, as ordinary
/// empty tables, for a test that runs the app's schema there (E4).
#[cfg(feature = "test-utils")]
pub fn make_readable_objects(
    connection: &rusqlite::Connection,
    device: DeviceId,
    host_tables: &[&str],
) -> rusqlite::Result<()>;

/// Returns the SQL that `make_readable_objects` runs to make every object app
/// SQL reads: the `CREATE` statements of the tables, views and indexes, and
/// of coven's triggers that keep `coven_pending`. It opens no connection and
/// registers no function, so a build script that checks app SQL against these
/// objects needs only this text. The views' SQL names coven's SQL functions,
/// which the connection that runs the text registers itself (E4). The
/// `coven-schema` crate defines it, with no async runtime, and `coven`
/// re-exports it.
pub fn readable_objects_sql() -> String;

/// Every SQL function coven registers on a store's connection, by name, with
/// its argument count (-1 for any number) and whether it is deterministic:
/// the functions that `make_readable_objects` registers, which coven's views
/// call and app SQL may call. A build script that checks app SQL against the
/// objects of `readable_objects_sql` registers a stand-in for each, so the
/// SQL prepares with no connection to a store, and `compiler_setup` gives the
/// compiler those stand-ins. `coven-schema` defines the list, and `coven`
/// re-exports it with `SqlFunction`.
pub const SQL_FUNCTIONS: [SqlFunction; 21];

/// One entry of `SQL_FUNCTIONS`.
pub struct SqlFunction {
    pub name: &'static str,
    pub arguments: i32,
    pub deterministic: bool,
}

/// Everything sqlive-compose's compiler must know of coven, as the compiler's
/// own `Setup`: one SQL text, `readable_objects_sql` followed by the app's
/// `host_tables`, as its builder declares them, which the text makes as
/// ordinary empty tables; a stand-in for each function of `SQL_FUNCTIONS`;
/// and no collation. Every open of the app's stores has the host tables
/// beside coven's objects, so the fingerprint piece of that one text lists
/// both. An app's build script appends its schema's SQL,
/// in the order its migrations run it, with every function and collation
/// the app registers, which the schema fingerprint the open checks lists
/// (§4.2), and compiles against the result, so no app assembles
/// coven's part itself. The setup names no view to read whole: sqlive decides
/// that from each view's SQL, in the compiler as in a store. `coven-schema`
/// defines it with its `compiler` feature, which adds sqlive-compose's
/// compiler and no async runtime. `coven` doesn't re-export it. The compiler
/// refuses to compile an app's statements with a SQLite built with another
/// expression depth limit than coven's, so the build accepts the reads the
/// app's SQLite prepares.
#[cfg(feature = "compiler")]
pub fn compiler_setup(host_tables: &[&str]) -> sqlive_compose::compiler::Setup;

/// Journals `invite` on a connection `make_readable_objects` prepared, as
/// creating an invite and its later steps do, returning its operation (E4).
#[cfg(feature = "test-utils")]
pub fn record_invite(connection: &rusqlite::Connection, invite: RecordedInvite) -> Result<OperationId, CovenError>;

/// Ends `invite` as the provider's refusal to share with `account` does (E4).
#[cfg(feature = "test-utils")]
pub fn refuse_invite(connection: &rusqlite::Connection, invite: OperationId, account: &str, refusal: SharingRefusal) -> Result<(), CovenError>;

/// Journals `change` as the app's write does, listed in `coven_operations`
/// (E4).
#[cfg(feature = "test-utils")]
pub fn record_change(connection: &rusqlite::Connection, change: StoreChange) -> Result<OperationId, CovenError>;

/// The change of an admin entry (D6), one variant per change, such as
/// `RenameStore { name }`: what `record_change` journals. Re-exported from
/// coven-format, so a test names it through coven.
#[cfg(feature = "test-utils")]
pub use coven_format::admin::StoreChange;

/// Ends the operation `id` the app's write journaled with `outcome`, which
/// must be in the outcome type of its kind, as coven's own outcomes are
/// (E4, E6).
#[cfg(feature = "test-utils")]
pub fn finish_operation(connection: &rusqlite::Connection, id: OperationId, outcome: impl Into<ListedOutcome>) -> Result<(), CovenError>;

/// Saves `record` as coven saves a pending record (E4).
#[cfg(feature = "test-utils")]
pub fn record_pending(connection: &rusqlite::Connection, record: &PendingRecord) -> Result<(), CovenError>;

/// Records `location` as the store's storage, its credentials held on this
/// device, as opening a connected store does (E4).
#[cfg(feature = "test-utils")]
pub fn record_connected_storage(connection: &rusqlite::Connection, location: StorageConfig) -> Result<(), CovenError>;

/// Saves `pass` as how the last pass ended, as the sync loop saves it (E4).
#[cfg(feature = "test-utils")]
pub fn record_last_pass(connection: &rusqlite::Connection, pass: &LastPass) -> Result<(), CovenError>;

/// An invite a test records: its id, the member it fixes, and its stage.
#[cfg(feature = "test-utils")]
pub struct RecordedInvite { pub id: InviteId, pub member: MemberId, pub stage: RecordedInviteStage }

/// Where a recorded invite is, with the request it holds.
#[cfg(feature = "test-utils")]
pub enum RecordedInviteStage {
    Granting,
    Waiting { joiner: Option<RecordedJoiner> },
    Approving { joiner: RecordedJoiner, binding: OperationId },
}

/// Who asks in a recorded invite's request.
#[cfg(feature = "test-utils")]
pub enum RecordedJoiner { NewPerson(String), Recovering }

/// Records the original of `file` at `path`, modified at `modified_at` and
/// holding `bytes`, on a connection `make_readable_objects` prepared, as
/// staging it for the cloud records it (E4).
#[cfg(feature = "test-utils")]
pub fn record_user_file(
    connection: &rusqlite::Connection,
    file: FileId,
    path: &Path,
    modified_at: SystemTime,
    bytes: &[u8],
) -> Result<(), DbError>;

/// Counts the work a store's connections run; clones count into the same
/// counts, and no other store's.
#[cfg(feature = "test-utils")]
#[derive(Clone)]
pub struct WorkCounter { /* private fields */ }

#[cfg(feature = "test-utils")]
impl WorkCounter {
    /// A counter nothing has counted on yet, for a test to give a store.
    pub fn new() -> Self;
    /// The work counted since the last take, starting the next count. The
    /// count of each write's work goes on (`take_writes`).
    pub fn take(&self) -> WorkCounts;
    /// The work of each write that the app ran to its end with `execute`,
    /// `query` or `query_row` since the last take of the writes, by its SQL,
    /// starting that count again. The other counts go on.
    pub fn take_writes(&self) -> BTreeMap<String, WriteWork>;
}

/// The work a store's connections ran.
#[cfg(feature = "test-utils")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkCounts {
    /// Times a call took the writer, read-only work included.
    pub writer_holds: usize,
    /// Transactions committed, unchanged ones included.
    pub commits: usize,
    /// Snapshot bodies parsed, to load, verify or check a file reference.
    pub snapshot_reads: usize,
    /// Rows whose published state an applied slot kept or put back beside
    /// this device's unsent writes (§6.2).
    pub published_rows: usize,
    /// Reads of what a transaction can't change: the schema version,
    /// SQLite's schema cookie, and synced columns' and foreign keys' ids.
    pub constant_reads: usize,
    /// The CPU time that the threads applying slots used inside those calls:
    /// nanoseconds on Unix, CPU cycles on Windows.
    pub apply_cpu: u64,
    /// SQLite steps the app's statements ran in `query` and `query_row`, in
    /// reads, live queries' runs, writes and migrations.
    pub app_read_steps: usize,
    /// The app's statements that return rows, run in `query` and
    /// `query_row`, one per run.
    pub app_read_statements: usize,
    /// SQLite steps the app's statements ran in `execute` and
    /// `execute_batch`, triggers' included, in writes and migrations.
    pub app_write_steps: usize,
    /// Steps of sqlive's lookups judging whether a write changed rows a
    /// live query joins (sqlive's spec, section 7).
    pub lookup_steps: usize,
    /// Footprints sqlive built for live queries' statements: what each
    /// statement lets its live query narrow (sqlive's spec, section 4).
    pub footprints_built: usize,
    /// How much of their statements those footprints read, all together.
    pub footprint_size: FootprintSize,
    /// How long building those footprints took, all together.
    pub footprint_time: Duration,
}

/// sqlive's, which coven re-exports with test-utils: how much of a statement
/// sqlive read to build its footprint (sqlive's spec, section 12).
#[cfg(feature = "test-utils")]
pub use sqlive::FootprintSize;

/// sqlive's, which coven re-exports with test-utils: the steps that one
/// write's runs and their triggers took, and the rows that the write itself
/// changed (sqlive's spec, section 12).
#[cfg(feature = "test-utils")]
pub use sqlive::WriteWork;

#[cfg(feature = "test-utils")]
impl CovenHandle {
    /// Counts the work the store's connections run into `counter`, from the
    /// next call on. Install it between calls, before the one to measure.
    pub async fn test_track_work(&self, counter: WorkCounter) -> Result<(), DbError>;

    /// Sets the most parameters one statement of the store's writer and
    /// readers can bind. A statement prepared after the call with more is
    /// refused.
    pub async fn test_limit_bound_parameters(&self, parameters: i32) -> Result<(), DbError>;

    /// Stops each read of the store that runs past `most` SQLite steps,
    /// rounded up to a multiple of 1,000. The read fails as interrupted. None
    /// removes the limit.
    pub async fn test_limit_read_steps(&self, most: Option<usize>) -> Result<(), DbError>;

    /// Replaces the query planner's statistics with those of the store's rows
    /// now, so SQLite plans each read from the rows alone, not from when coven
    /// last gathered statistics.
    pub async fn test_replace_statistics(&self) -> Result<(), DbError>;
}

/// sqlive-compose's, which coven re-exports with test-utils: the check that no
/// read's work grows faster than what it reads, and no write's faster than what
/// it changes (its spec, section 13).
#[cfg(feature = "test-utils")]
pub use sqlive_compose::growth;

/// The SQLite steps and the rows of each statement of `reads` on the store, or
/// why the statement did not run to its end. `value` gives what a read's parameter binds, or none
/// where the app has no value for it. A statement that runs past `stop_after`
/// steps stops there, and its entry says so. The store's later reads run to
/// their ends. `run_reads` first replaces the query planner's statistics with
/// those of the store's rows, so two stores with the same rows give the same
/// counts.
#[cfg(feature = "test-utils")]
pub async fn run_reads(
    handle: &CovenHandle,
    reads: &[growth::DeclaredRead],
    stop_after: usize,
    value: impl Fn(&growth::DeclaredRead, &growth::DeclaredParameter) -> Option<types::Value>,
) -> CovenResult<BTreeMap<growth::StatementName, Result<growth::Ran, String>>>;

/// The SQLite steps and the changed rows of each of `writes` that `saves`, the
/// app's own saves on the store, run to its end, over all its runs. Two writes
/// with the same SQL each have the runs of both. A write that no save runs has
/// no entry, which `growth::failures` reports. `run_writes` first replaces the
/// query planner's statistics, as `run_reads` does.
#[cfg(feature = "test-utils")]
pub async fn run_writes(
    handle: &CovenHandle,
    writes: &[growth::DeclaredWrite],
    saves: impl Future<Output = ()>,
) -> CovenResult<BTreeMap<growth::StatementName, Result<growth::Ran, String>>>;

/// One `_coven_lost` row (Appendix B.3).
pub struct LostValue {
    pub table: String,
    pub key: RowKey,
    /// One cell's value, or a whole removed row's values.
    pub lost: Lost,
    /// What replaced it: a write that hadn't read it, removal rules, a
    /// breaking change, dropped data sources, or failed row authorization.
    pub replaced_by: Replacement,
    /// Old-shape values kept independently of the current schema (§18.7).
    /// Their table or columns may no longer exist; dismissal still works.
    pub frozen: bool,

    /* private identity for dismissing this loss, including its audience */
}

pub enum Lost {
    Cell(LostCell),
    /// Each of the removed row's columns, with the write that set it.
    Row(Vec<LostCell>),
}

pub struct LostCell {
    pub column: String,
    /// The value as written, without foreign-key null substitution.
    pub value: rusqlite::types::Value,
    /// The write that set the value.
    pub set_by: WriteId,
}

pub enum Replacement {
    Write(WriteId),
    /// Removal rules took the row out: every one that holds (§9.1, §9.2,
    /// §9.3, §15).
    Rules(Vec<RemovalRule>),
    /// A breaking change excluded the write or deleted a hidden row through
    /// its generation. Frozen values retain their original setters (§18.7).
    SchemaChange { version: u32 },
    /// This original row change used dropped data (§9.5, §14.1). Sources name
    /// generation/setter changes, additional direct-execution sources, then
    /// verified foreign-key causes (§9.6),
    /// in authored role/execution order, with repeats. Row identity distinguishes
    /// several causes in the same write. Empty deletes retain their write id.
    DataDependency { write: WriteId, sources: Vec<ChangeSource> },
    /// A member's row change lacked permission; other changes may apply (§9.6).
    NotAuthorized { write: WriteId, reason: RowAuthorizationFailure },
}

/// An original row change or direct execution target used as data (§9.5, §9.6).
pub struct ChangeSource {
    pub write: WriteId,
    pub table: String,
    pub key: RowKey,
    pub audience: Audience,
}

pub enum RowAuthorizationFailure {
    /// A direct target belongs to this member, or a foreign target had no
    /// valid foreign-key derivation from an authorized direct change.
    NotOwner { owner: MemberId },
    /// A direct target is in an admin table, and the write's author wasn't
    /// an admin just before its slot.
    NotAdmin,
    /// The proposed derived payload differs from the reconstructed schema effect.
    InvalidForeignKeyEffect,
}

pub enum RemovalRule {
    ForeignKey { columns: Vec<String>, parent: String, parent_columns: Vec<String> },
    Check { constraint: String },
    /// A generated column that is NOT NULL and NULL, of another type than it
    /// declares in a STRICT table, or whose expression fails (§9.3).
    GeneratedColumn { column: String },
    /// An index whose term or condition fails with an SQL error (§9.3).
    Index { name: String },
    /// The circle is deleted by this entry (§15.9). This describes
    /// the deletion, not a conflicting row edit; deletion is final.
    DeletedCircle { entry: Slot },
    /// The same key is present in another audience, whose row is shown
    /// (§15.4).
    OtherAudience,
    Unique { terms: Vec<String>, partial: Option<String> },
}

/// A handle that only reads, opened with `open_read_only`.
impl CovenReadHandle {
    /// The current name from this device's committed state (E9).
    pub async fn store_name(&self) -> CovenResult<String>;

    /// The SQLite settings this handle's connections have in effect (E1).
    pub async fn sqlite_settings(&self) -> Result<SqliteSettingsInEffect, DbError>;

    /// Changes the rows of the app's host tables, as
    /// `CovenHandle::change_host_tables` does. The rows are this handle's
    /// own: it opens with none, whatever another handle put (E4).
    pub async fn change_host_tables<R>(
        &self,
        edit: impl FnOnce(&mut HostTableRows<'_, '_>) -> R + Send + 'static,
    ) -> Result<R, DbError>
    where
        R: Send + 'static;

    /// Closes read and cache connections on all clones, releases their
    /// storage client and their store lock, while the app still holds the
    /// handle. From its first poll every clone refuses calls with
    /// `StoreClosed`, so none runs after closing begins; a call running then
    /// answers `StoreClosed` too, and discarding the store in this process
    /// waits for the close to release the readers' lock. Reports
    /// connection-close failures; cancellation does not stop closing, which
    /// runs as its own task (E15).
    pub async fn close(&self) -> Result<(), DbError>;

    pub fn read<F, R, E>(&self, read: F) -> PendingRead<'_, F, ReadOnly>
    where
        F: FnOnce(SqlReadContext<'_>) -> Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: From<DbError> + coven::task::CarriesBug + Send + 'static;
    /// The file a row references, by the id the row holds, as
    /// `CovenHandle::file_ref` reads it (E8).
    pub async fn file_ref(&self, file: FileId) -> Result<FileRef, DbError>;
    /// The path, size and modification time coven recorded for a file's
    /// user original on this device, or `None` when it has none.
    pub async fn user_file(&self, file: FileId) -> Result<Option<UserFile>, DbError>;
    pub async fn read_file(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<Vec<u8>, FileReadError>;
    pub async fn open_file_stream(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<FileStream<ReadOnly>, FileReadError>;
}
```

- A read handle's file reads fill the cache like any other, which changes no
  synced state. It keeps no pending record of a file and sends nothing, so
  it has no upload or download in flight.

Example:

```rust
// The order is the query's; process only builds the app's types.
let titles: Vec<Title> = handle
    .read(|sql| Ok::<_, CovenError>(sql.query("SELECT title FROM notes ORDER BY title", [], |row| row.get(0))?))
    .process(|titles: Vec<String>| Ok(titles.into_iter().map(Title::new).collect()))
    .await?;

coven::read!(NotesByTitle, r#"
    SELECT n.id, n.title, n.audience FROM notes AS n ORDER BY n.title
"#);
let mut notes: LiveQuery<Vec<_>, CovenError> = handle
    .subscribe(NotesByTitleParams {})
    .process(|rows: Vec<NotesByTitleRow>| {
        Ok(rows.into_iter().map(|row| (row.id, row.title, row.audience)).collect())
    });
loop {
    notes.changed().await;
    let (notes_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = notes.next_blocking();
        (notes, answer)
    })
    .await
    .unwrap();
    notes = notes_next;
    let Some(Ok(rows)) = answer else { break };
    show_notes(rows);
}

let mut lost = handle.subscribe_lost_values();
loop {
    lost.changed().await;
    let (lost_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = lost.next_blocking();
        (lost, answer)
    })
    .await
    .unwrap();
    lost = lost_next;
    let Some(Ok(values)) = answer else { break };
    offer_to_restore(values);
}
```

### E5 Storage and sync

- *Setting up storage* creates the store at a location on a provider, the
  first time it connects, and connects this device to it.
  - Paths start with this store's id. Other stores can share a CloudKit zone
    or the Dropbox App folder. A Dropbox shared folder, a OneDrive folder and
    an S3 bucket hold one store each (below).
  - `setup_own_computer_storage` takes no location. The store's storage is then
    a folder in the store's directory on this computer (§20.3). The other
    devices reach it while the app there serves the store (below).
  - Once a location is recorded, setup reconnects at it, such as after this
    device's credentials were lost. It refuses a different location with
    `LocationChangeUnsupported`; setup does not relocate a store already used by other devices. The
    member whose account holds the store reconnects with that account; another account fails with
    `StoreOwner` (§20.9).
  - Creating sends slot 1, which `create_store` kept, then claims Set up storage (§10.3). Waiting
    writes then claim a writes slot through ordinary sync.
  - Setup can take a while: it may wait out a minute of rate limits, and a
    reconnect loads what other devices published. So it reports its steps to
    its `on_progress` as `Progress<StorageSetupStep>`
    ([E1](#e1-opening)), on the task awaiting it, and the app shows them
    instead of a bare spinner. Creating a store that needs its location to
    itself first lists the location's root (`CheckingLocation`). S3 then
    detects settings (`DetectingSettings`). iCloud prepares a new store's
    zone (`PreparingZone`); Dropbox and OneDrive read the account's name
    (`ReadingAccount`). Every setup then connects, reads a Dropbox or OneDrive
    folder's name and web address, and checks the provider (`Connecting`). Creating sends
    slot 1 and claims Set up storage (`CreatingStore`). Reconnecting
    loads with loading's own steps and counts (`Loading`, §13.4), then
    publishes changed access (`RecordingAccess`). A step other than `Loading`
    is one unit, done when it ends.
  - Setup is an operation with one point of no return
    ([§11.6](coven.md#116-every-call-that-writes-to-storage-in-steps),
    [§20.8](coven.md#208-checking-a-provider-before-use)). Before its first
    write to storage it journals itself, listed in `coven_operations` as
    `StorageSetup`, and keeps the credentials it connects with in a device
    entry of its own. `cancel_storage_setup` from the setup call until
    `CreatingStore` or `RecordingAccess` begins answers `Undoing`: setup undoes
    what it wrote and fails with `Cancelled`, its outcome `Cancelled`. A cancel
    that comes before setup has journaled itself is kept: setup journals, then
    undoes itself at once. From those steps on it
    answers `Finishing`, and setup finishes; the app stops offering Cancel when
    either step begins. Dropping the call leaves setup running until it ends or
    the store closes.
  - Only finishing commits the location, sign-in and restore code on the
    device; the outcome is `Landed` at slot 1 for a creation, `Landed` at the
    `Set access` slot or `Satisfied` for a reconnect. A failure before the point
    of no return undoes setup, outcome `Undone(Failed)`; one after it is
    returned while setup stays running, and setup starts the sync loop, whose
    connection finishes it. A store that syncs already closes its earlier
    connection first, and syncs again once setup finishes. A claim refused
    after it, slot 1 or the location marker another store holds, or a refused
    `Set access`, undoes setup: `Undone(Failed)` or `Rejected`. Where the
    connection that would finish setup meets the refusal, the outcome alone
    carries it: the connection attempt goes on with the credentials the device
    had committed, or finds no storage set up.
  - A device stops for good when, for one, its member or an admin removes it,
    or another device replaces its member's keys. Setup on such a device ends on either
    side of the point, outcome `Stopped` naming the stop, and setup's own
    credentials go. A connection that setup had committed stays. The call returns `Removed` for
    a removal and `Internal` for another stop, and the connection that would
    finish setup returns the stop rather than go on with the committed
    credentials ([§20.8](coven.md#208-checking-a-provider-before-use)).
  - Opening a store undoes a setup that a crash or closing the store cut
    before its point of no return,
    outcome `Undone(Interrupted)`, and leaves one past it running. When the
    applied state stops the device, opening the store ends a reconnect as
    `Stopped`, on either side of its point. For a setup left running, the first connection attempt
    after `start_sync` connects with setup's own credentials, settles its
    claim and finishes it, as `unlock_store_key` does too. Another setup
    meanwhile fails with `SetupRunning`. When a failure that a person clears
    holds that attempt, such as storage refusing permission, the app calls
    `start_sync` once the person has cleared it, and the attempt tries again.
- *Serving the store* is what the computer that keeps it does for the other
  devices ([§20.2](coven.md#a-computer-that-keeps-the-store)). The app there calls `start_serving`
  after setup and at each later open, with sync on or off:

  ```rust
  let serving = handle
      .start_serving(ServingOptions {
          listen: "0.0.0.0:4710".parse()?,
          local: vec!["192.168.1.20".parse()?, "[fd12:3456:789a:1::20]".parse()?],
          external: Some("household.example.net:4710".parse()?),
          name: "Living room Mac".into(),
          relay: true,
      })
      .await?;
  ```

  - An address without a port has the one that the computer listens on. The app
    calls `start_serving` again with the same `listen` when an address, the name
    or `relay` changes: coven raises the number of the address list, saves it in the
    store's folder, and tells each connected device
    ([§20.2](coven.md#a-computer-that-keeps-the-store)). A call that changes
    none of them keeps the number.
  - Codes carry the name and the addresses, so the computer serves the store
    before its first invite or pairing. Until then `create_invite` and
    `add_device` fail with `StorageFailure::InvalidConfiguration`.
  - The restore code from setup, and the saved copy of it, have no address, so
    another device can't restore from them. Once the computer first serves the
    store, `restore_code()` returns one that has them: show the person that one
    ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)).
  - The app learns the computer's name on the other devices from
    `storage_config()`, such as for "Can't reach Living room Mac" while the
    sync state is `ComputerNotReached`.
  - `coven_sync_status.route` (E4) says which kind of address reaches the
    computer now, such as for "Connected at home".
  - Where no address leads to the computer, a *relay* can
    ([§20.2](coven.md#a-computer-that-keeps-the-store)). The app gives the builder
    of each device the same relay, and the computer's app turns it on with
    `relay: true`. Coven has no relay of its own and uses none that the app didn't
    name.

    ```rust
    let coven = builder.relay(Relay::named("relay.example.net".parse()?));
    ```

    The computer's app reads `coven_sync_status.relay_serving`, such as for "Your
    devices reach this Mac from anywhere" with `open`. A device's app reads
    `relay_limit` beside `ComputerNotReached`, such as for "Today's use of the
    relay is over until 02:00". The computer serves its direct devices whatever
    the relay says.
    `stop_serving` ends the connection to the relay too, and a start that fails,
    as on a port that another program has, makes none: serve on another port.
  - A relay can ask that a phone vouches for the computer
    ([§20.2](coven.md#a-computer-that-keeps-the-store)). The app on the phone gives
    the builder a `vouching_key`, which makes the key in the phone's hardware,
    attests it and signs with it. Coven calls it when a vouch is due, and the app
    calls nothing. The app keeps the key's state where each store of the phone
    finds it, such as in the keychain.

    ```rust
    let coven = builder.relay(relay).vouching_key(phone_key.clone());
    ```

    The app reads `coven_sync_status.relay_vouch`, such as for "Connect to Living
    room Mac at home once" with `needs_connection`.
  - The app calls `computer_needed` as the person needs the computer now: the
    app came to the front, or they play a track or ask for a pin. The call ends the
    waits that a network report ends ([§6.7](coven.md#67-waiting-and-retrying)),
    so a call for each track costs one attempt at most.
  - The builder's `computer_finder` has the app look for the computer on the
    local network. Coven stops the search by dropping the stream that `look`
    returned. Coven does so when a local address carries the connection, when the
    device loses its network or moves to a cellular one, when sync stops, and when
    the store closes. Each address the
    stream gives also ends the waits above, and a join's.

    ```rust
    struct Bonjour;

    impl ComputerFinder for Bonjour {
        fn look(&self, computer: ComputerKey) -> FoundAddresses {
            // Browse for the service that names `computer`, and give each
            // address it resolves to.
            Box::pin(browse("_household._tcp", computer.to_string()))
        }
    }
    ```

  - An invite to such a store takes `InviteAccess::KeepingComputer` (E10).
    Another provider's store refuses it with
    `StorageFailure::InvalidConfiguration`.
- The app calls `authenticate(access)` on the handle before OAuth setup.
  Coven owns the request, checked redirect and code exchange. The builder's
  presenter opens the page and returns the redirect or cancellation; it receives
  no tokens. Sign-in is held in coven's session custody until setup succeeds,
  and from setup's journal on also in setup's own device entry (§11.6). While
  Dropbox runs a new folder's sharing job, a copy is also in an entry kept for
  following it (§20.3).
  Replacing a sign-in does not change an existing storage connection; setup
  verifies the chosen account and location before attaching it.
- Every setup, including reconnection, reaches the candidate provider with the
  newly supplied credentials and checks it before preparing or claiming a
  store entry or committing local state. A fresh sealed test object must be
  created once, refuse a second create at that path, return the original bytes
  through whole and interior ranged reads, and disappear after deletion.
  Listings may lag; check the probe's metadata when it appears.
  Cleanup runs even after a lost create reply;
  a path already occupied before the check is left untouched. A failed check
  returns `StorageSetupError::Check(StorageCheckError::ProviderCheck)`, naming the operation and its
  classified cause; the error retains a cleanup failure too if both fail.
  It also checks conditional replacement for the floor: a matching revision
  succeeds and a stale revision changes nothing. A request refused as
  `RateLimited` during setup is sent again after its requested wait or the
  ordinary delay, until the setup call has waited a minute in all (§20.8).
- An S3 location's behaviors are `S3Settings` (§20.7). Its `S3Profile` names a
  known service or carries custom settings; with no profile, the
  endpoint selects (Appendix E.3): no endpoint means AWS S3; `storage.googleapis.com`
  means GCS XML, using generation conditions and conditional copy to publish
  multipart uploads. Hosts ending in `.r2.cloudflarestorage.com` select R2,
  using conditional PUT and multipart completion and ignoring checksums
  without stated scope. The self-hosted RustFS, SeaweedFS, Ceph RGW and
  Versity Gateway profiles are selected only by name; SeaweedFS publishes
  every object by conditional copy (§20.6). A name or custom profile contradicting a
  known host, a name other than AWS or any custom profile without an
  endpoint, or plain `http` to a known host is `InvalidConfiguration`;
  other endpoints may use `http`.
- A Dropbox shared folder, a OneDrive folder and an S3 bucket hold one store
  each from creation (§20.3): any member reaches everything in them, so a
  member of one store could delete another store's objects there. On S3 coven
  can't tell how far a member's key reaches, so it takes every key to reach
  the whole bucket (§20.7). A store's first setup lists the location's root
  before any write and permits only that store's folder and the root
  `coven-location` marker. Setup later checks that the marker names the same
  store (§20.3). Any other object causes `StorageFailure::OwnLocationRequired`,
  wrapped in `StorageSetupError::Storage`. Reconnecting, restoring and joining
  read that exact marker to verify the location is the store's (§20.3); they
  do not list outside the store's folder. A Dropbox App folder, which can't be
  shared, has no marker and no check.
- An endpoint matching no known host and naming no profile has no AWS
  fallback: setup detects its settings and returns and records the location
  with them as a custom profile. Reconnecting with that same location and no
  profile reuses the recorded settings.
- `detect_s3_settings` runs the same detection for an app that offers
  advanced settings: it probes the bucket with the supplied key, writing only
  fresh objects under the store's `.coven-check` folder and deleting them,
  also on failure. Each detection records its run before its first probe, and
  removes what earlier recorded runs at that bucket left, so a
  detection a crash cut leaves no upload billing for good. Its `S3Detection`
  holds the detected settings and one
  result per probe; the app may prefill and override them, and
  `S3Detection::check` tells whether an override agrees with what was observed.
- Every S3 setup runs detection and checks the effective settings, detected,
  named or custom, against its results before the provider check:
  `CreateOnce`, `MultipartCreateOnce`, `PublicationTime` and `Behavior` name the
  first failure. An override that contradicts a result is refused, never
  accepted. A service that no setting makes safe is refused too: a server that
  accepts writes to an occupied name, e.g. Garage, fails `CreateOnce`. Every
  connection is accepted only after all setup checks pass, including those
  using certified profiles. An endpoint that overwrites on
  create fails `CreateOnce`; setup preserves the prior connection.
- Detection also reads bucket versioning through `GetBucketVersioning`,
  including GCS's XML equivalent. Before the behavior checks, setup refuses
  `Enabled` or `Suspended` with `S3VersioningUnsupported` unless the selected
  service has separate certification with versioning enabled. Sequential
  create-once probes cannot establish this: versioned Ceph RGW accepted both
  concurrent writers while readers saw only one writer's bytes. Custom and
  detected settings never support versioned buckets. A refused/unimplemented
  read retains its cause in detection; uncertified profiles refuse it with
  `S3VersioningUnknown`. A certified profile may proceed with a warning. Other
  read failures fail detection. Member policies need `s3:GetBucketVersioning`
  on the bucket (GCS: `storage.buckets.get`). Hosted R2 has no versioning
  feature; its documented, refused API is recorded as `Unavailable`. Naming
  R2 at another endpoint does not establish that exception. No setup changes
  bucket versioning or commits credentials after a versioning refusal.
- Setup returns the restore code with the committed connection. Credentials,
  keys, location and code commit once the connection is ready; failure retains
  their previous values and connection. An uncertain claim retains its
  destination and exact bytes. Confirmed contention reads forward and
  revalidates; invalidated work undoes its journaled artifacts (§6.3, §11).
- Setup takes the first device's name, as joining and restore do (§10.3, §13).
  Reconnecting an existing device keeps its registered name. Changed provider
  access is published as `Set access` before committing the new credentials.
- A started connection runs one complete sync at a time, immediately after a
  local write or `sync_now`, and every 30 seconds while idle, or every 5 minutes
  while a relay carries the connection to the computer that keeps the store
  ([§6.7](coven.md#67-waiting-and-retrying)), subject to
  connection backoff and provider cooldowns. Stopping finishes the active pass
  first; closing ends it where it waits.
  - `sync_often(interval)` makes idle passes come at most `interval` apart
    until the `SyncOftenGuard` it returns drops, such as while a screen shows
    a restore code and waits for the new device to register. With several
    guards held, the shortest interval wins; once the last drops, idle passes
    return to every 30 seconds, or 5 minutes through a relay. The next idle pass
    comes `interval` after the last pass ended, so taking a guard when that time
    has passed runs one at once. Connection backoff and provider cooldowns still hold every pass.
    A waiting join takes the same kind of guard from its `JoinControl`
    (`check_often`), held by the same mechanism; only the idle loop caps the
    wait, at the 30 seconds or 5 minutes above, the join's checks do not.
    Coven sets no lower bound: each idle pass costs its requests, two for a
    quiet one. The request outlives stopping and starting sync, and runs no
    pass while sync is stopped ([§6.7](coven.md#67-waiting-and-retrying)).
  - `sync_now` never shortens a backoff. Coven watches the device's network
    itself, from opening to closing, and needs no call from the app
    ([§6.7](coven.md#67-waiting-and-retrying)). When the device gains a
    usable network, or moves to another, coven makes a network report: it
    ends every backoff whose last attempt got no provider response, the
    connection's, which the sync state shows as `Offline`, and those of
    coven's operations and queued uploads, whose pending records say
    `answered: false`, and it requests a pass. A backoff after a provider's
    answer, such as a server error, and a provider cooldown hold: a new
    network changes neither. A store that opens on a usable network reports
    it, so a backoff saved while the device had none ends at once. Losing
    the network, or a network turning metered or unmetered, makes no
    report.
  - Each backoff ends durably, keeping its failure count: reopening after the
    report arms none. Reports during a pass coalesce into one more pass, and
    reports during transfers are acted on after them. If the running pass or
    transfer fails for want of a network, its wait ends too: the failure may
    have come before the change. Reports while the connection is stopped apply
    when it starts.
  - What each platform says, and so what coven hears:

    | Platform | Coven asks | A usable network | Metered |
    |---|---|---|---|
    | macOS, iOS | Network.framework's path monitor | the path is satisfied; another set of interfaces, of gateways or of the device's IPv4 addresses on those interfaces is another network | the path is expensive (cellular, a phone's hotspot) or constrained (Low Data Mode) |
    | Android | `ConnectivityManager`'s default-network callback, through coven's Android library (E1) | the default network is validated and not blocked for the app, as Doze and App Standby block it; another default network is another network. Before Android 10 a blocked network isn't reported, so the end of Doze counts as the network coming back | the network has neither `NOT_METERED` nor `TEMPORARILY_NOT_METERED` |
    | Windows | `NetworkInformation`'s internet connection profile, and its `NetworkStatusChanged` event | the profile has internet access; another profile is another network | the profile's cost is fixed or variable, roaming, or over its data limit |
    | Linux | NetworkManager, on the system bus | its connectivity is full, or, where it checks none, it is connected globally; another primary connection is another network | its `Metered` says yes, or guesses yes |
    | Linux without NetworkManager as the store opens, or without a system bus | nothing, and the log says so | never reported | never |

    An IPv6 address is left out on Apple's systems, because a device changes its
    temporary one several times a day on one network.

    Whether the network is *cellular* decides one thing, whether the app's finder
    looks for a computer that keeps the store (E1):

    | Platform | A cellular network |
    |---|---|
    | macOS, iOS | the path uses a cellular interface, and no Wi-Fi or wired one |
    | Android | the default network has the transport `TRANSPORT_CELLULAR` |
    | Windows | the internet connection profile is a mobile broadband one (`IsWwanConnectionProfile`) |
    | Linux | the type of NetworkManager's primary connection is `gsm` or `cdma` |

    Coven treats a network as not cellular when the platform doesn't say that it
    is, and while coven can't tell, so the finder looks.

    The finder also looks on a network that isn't usable, such as the home's
    while its router is cut off from the internet. It stops while the device is on
    no network:

    | Platform | No network |
    |---|---|
    | macOS, iOS | the path isn't satisfied |
    | Android | there is no default network, or Android blocks it for the app |
    | Windows | no connection profile is connected |
    | Linux | NetworkManager's state is below `NM_STATE_CONNECTED_LOCAL` |

    Where coven asks nothing, it makes no report, and no network is metered,
    so the setting to move files only on unmetered networks holds nothing
    there (E7). A watch the platform refuses fails opening with
    `CovenError::NetworkWatch` (E1), since a store that can't watch would
    move files on a metered network the person asked it to keep off; on
    Android that is most often an app that didn't package coven's Android
    library. macOS, iOS, Windows and Linux read the network again at each change; a
    read that fails after opening logs an error and says coven can't tell,
    so `coven_network.usable` is NULL, until the next read succeeds. On
    Linux that includes NetworkManager stopping, until it starts again, and
    the system bus closing, for as long as the store stays open.
    Meanwhile coven calls the network metered, since it may be:
    `coven_network.metered` says 1, and the setting holds what it holds on
    a metered network, with `UploadWait::Metered` (E7).
    A panic in coven's reading of what the platform says can't unwind into
    the platform's callback, which would end the process. It goes to the
    app's bug sink (E15), and coven can't tell, as after a failed read,
    until the platform says again. On Linux, where coven follows
    NetworkManager on a thread of its own, that thread ends with it, as
    when the system bus closes.
  - `retry_now` is the person asking to retry everything now, such as by
    pulling to refresh. `sync_now` leaves every backoff in place; `retry_now`
    ends every ordinary one, answered or not: the connection's, operations',
    audiences', uploads' and downloads', and those before asking again whether
    the file that a device prepared for a raise or a reset is there
    ([§17.10](coven.md#1710-deleting-stored-files)). It requests a pass, travels and coalesces
    as a network report does, and keeps each wait's failure count, so a retry
    that fails again waits the next longer delay. Provider cooldowns,
    failures that never retry, and failures a person clears hold
    ([§6.7](coven.md#67-waiting-and-retrying)): new credentials, a new
    connection, `start_sync` or an iCloud account change ends the last.
  - `retry_now` returns, once the request is in place, a `RetryAnswer`: a
    future that resolves when the first pass after the request ends, so a
    pull-to-refresh spinner can stay until then: `Synced`, or `Failed` with
    the pass's failure. A request made while a pass runs waits for the next
    pass, which it runs; requests made together share one. While a provider
    cooldown holds every pass it resolves at once, `CoolingDown` with when the
    cooldown ends; while a failure only new credentials, another start, an
    iCloud account change, an update or a reset can clear holds them, `Failed`
    with that failure; while sync is stopped, or on a closed handle,
    `NotSyncing`. A request already waiting when a cooldown or such a failure
    begins hears so when the connection's owner next plans, and stopping answers
    every waiting request `NotSyncing`. Dropping the future leaves the retry in
    place. The answer is about the pass; uploads retry on their own, downloads
    when the app reads or pins again, and uploads and pins report in
    `pending()`.
  - What `retry_now` would do if called now is the one row of
    `coven_retry_effect` (E4), which the app follows with a live query, as
    `RetryEffect::live()` reads it, or with a local trigger. `pass`: a pass runs
    and its end answers the retry. `cooling_down` with `cooling_until`,
    `failed` and `not_syncing`: the retry gets that answer at once, with no
    pass. The row holds what decides it, whether sync is started, whether such
    a failure holds every pass, and the cooldown's end, and computes `effect`
    from them. Each change writes the row in the step that makes it, on the
    store's writer, and the retry's answer is decided there from the same row,
    so an app that offers Retry Now only while the effect is `pass` offers it
    only when pressing it runs a pass; the sync state says why it is not. A
    cooldown's end is fixed by the store's clock when it is recorded and kept
    to the millisecond, rounded up, so the row and the answer name one
    instant. Its end is a write too: the connection's owner wakes when the
    cooldown ends and writes it, and any earlier step that finds it over
    writes it first, so the app polls nothing. The owner takes that wake
    before it writes the row, so a cooldown the write still names that ends
    right after wakes it too. While sync is stopped the row
    keeps no cooldown, since no owner would write its end; a held failure
    stays across stopping and starting, as the connection's retry state does.
    Opening writes `not_syncing` with nothing held
    ([§6.7](coven.md#67-waiting-and-retrying)).
  - A write of the row that fails fails the handle, as a pending record does
    (below), and the requests waiting then are answered `Failed` with that
    failure, the `DbError` every later call reports, inside
    `SyncFailure::Other`. `retry_now` and `stop_sync` return it.
  - [A sync pass (§6)](coven.md#6-a-sync-pass) gives the read, apply, claim and effects order.
    An idle pass reads the next slot and the floor: two requests.
  - A missing slot below the floor reloads its snapshots. Returning devices retain eligible queued
    writes ([§16.5](coven.md#165-coming-back-after-a-long-absence)).
  - `Blocked` names a slot that cannot apply and its cause.
    [§5.4's stuck-device rule](coven.md#54-a-stuck-device-stops) applies;
    local reads and eligible app writes continue.
  - File transfers run outside the pass. Their failures appear in `pending()`
    without blocking sequence application.
  - A synced pass reached its read end. Files, provider effects or
    retention may still be pending, but an unapplied discovered slot prevents it.
  - Each pending record names this device's first unmet condition for that subject. Cut-off writes
    record `WritesRefused`; [§19.1](coven.md#191-what-the-app-sees) specifies retries.

- The sync state is what a status screen shows: one of the states of
  [§19.1](coven.md#191-what-the-app-sees), its cause where it has one, and
  when sync last finished. `coven_sync_state` (E4) shows it in one row, which
  the app's live query reads beside its own rows: its first value is the
  current state, read at once from what opening recorded, so the app shows no
  placeholder before it. `sync_status()` reads the row once. Coven names the
  states; the app picks the words.
  - Coven's own code, which the view calls, computes the state in the read
    from the rows of `coven_sync_status` and `coven_retry_effect` (E4), the
    send queue, the bound files in the upload queue with their retry waits,
    the files being sent and the pending records, so the live query runs
    again whenever one of them changes: a write committed while offline
    makes it offline with unsent changes in that transaction. The pause and
    the network hold trailing files only, and the state doesn't read them.
    With several candidates, the first in §19.1's order shows; Appendix H.3
    of coven.md lists which state each fact names.
  - Synced means nothing waits, data or files: a pass held back at a slot
    for a key or a snapshot or by a provider's cooldown waits to sync, with
    what holds it (`SyncWait`); while a file waits in the upload queue the state
    is syncing, uploading a bound file, as it moves or waits its turn,
    waiting to sync while something holds every transfer or the file waits
    out a retry, with what holds it, or failed when its source failed, naming
    it; while a write waits in the send queue the state is syncing, sending,
    when nothing holds the pass or a bound file, else waiting to sync, naming
    what holds it. A waiting file's wait shows before the write's.
  - Syncing names its activity (`SyncActivity`): what the running pass moved
    last, a bound file, a write, or the next pass's turn, in that order. It
    shows only while one of them holds. A pass that finds nothing writes
    nothing the state reads until it ends, and then only the last synced time
    when it ends synced again, so an idle store's state doesn't flicker every
    30 seconds.
  - The cause is the last pass, as `LastPass` keeps it, or the first pending
    record, in the order they arose, that names the state, with the cause
    `coven_pending` keeps beside it. Signed out with no credentials has none.
  - The last synced time is kept across every state and every reopen, and
    never goes backward.
- The row shows what the loop knows, in two kinds of fact. How the last
  pass ended and when sync last finished outlast the process: the store's
  database stores them, from the store's creation on, so a read always finds
  them. The rest describe the sync this handle runs, which the handle stores
  in memory: it starts with no location and sync not running, so a read
  always finds a row, and ends with the process, so no later open finds a
  move or a halt that a process which ended left behind. Opening records
  whether storage is set up there, with the recorded location, before the
  handle exists. Setup, joining and restoring record storage set up, with
  the location, and their finish as the last synced time. A connection that
  records a new folder label records the location again. The loop records
  what the pass moved as it reads a slot it hadn't or claims one, each time
  that changes, and how the pass ended as it ends, before its retries hear
  the answer. The loop, or the attempt to connect, that ends on a failure of
  its own or a panic, in a pass or outside one, records the failure as the
  last pass and that nothing moves, so the state shows it, never syncing.
  A step that changes both kinds of fact, as a pass's end does, changes them
  in one commit, so a screen never shows a new last synced time beside the
  move of the pass that ended. A database fact that can't be written fails
  the handle, as a pending record does (below), and the loop ends. Each
  error is kept as its text, with its typed category beside it
  (`StatusFailure`), so a state read after its process ended still says why.
- Every handle reads the row, and `coven_retry_effect`'s, directly, through
  the app's own view or through `coven_sync_state`, and each shows the sync
  its own process runs. A read-only handle runs none, so it shows sync not
  running, with nothing moving or halted and no route, the location its own open read
  from the settings file and the keychain, and the last pass and the last
  synced time that the writer recorded. So a widget that reads the sync line
  through a read-only handle shows sync not running beside the last synced
  time while the app's writer syncs.
- A closed store's state is read under its writer lock, which shows that no
  handle runs its sync (`Coven::closed_sync_status`, E1). It is the state
  opening shows before sync starts, read from the same facts with what opening
  writes over them: whether a location is recorded and this device holds its
  credentials, read from the keychain; no pass moved, whatever a process that
  ended mid-pass left; sync not running, so a queued write or file waits with
  `SyncWait::NotSyncing`; and nothing sent. The network, which
  coven doesn't watch for a closed store, changes nothing then: what holds
  every transfer comes before it. The last pass, the last synced time, the
  queues and the pending records are read as stored.
- An offline pass describes the last failed attempt, not the connection's
  history. A failed pass: storage refused the whole pass, or coven's own
  operation failed; one that never clears stops sync until a reset.
  - Keep whether the provider answered; `StorageFailure::Network` alone
    cannot decide this. A server error response is not an offline device.
  - A denied required read can fail the pass. A slot’s unavailable key, schema
    or damaged bytes blocks it. A local failure applying it, such as a
    locked keychain, fails it and retries under backoff (§19.1). A failed
    file or retention wait stays with its subject.
  - Removal records a `Connection` block with `Removed`, and stops the loop
    for good. Another copy using this device's id fails the pass with
    `DeviceIdInUse` and stops the loop, recording no pending record (§19.3).
    Local failures also name their pending subject and preserve their typed
    cause for a waiting caller.
  - If the database cannot save a pending record or the sync status row, stop
    the loop and fail database calls and live queries with that cause, as
    `DbError::StatePersistence`, until the store is reopened.
    Never expose an apparently empty pending list after losing its update.
- E.g. Ana syncs successfully, then loses Wi-Fi. The next attempt is offline,
  and her state too. A later provider error denying the required read fails
  the pass: no access to storage. One bad photo while the rest syncs leaves
  the last pass synced, and the state too: a photo is a trailing file, which
  no state names, and its upload's phase is `Failed` with that record as the
  cause. A bad cover, which a write waits for, makes the state failed with
  its record as the cause. Paused uploads with photos queued, and photos
  queued on cellular while the app moves files only on unmetered networks,
  leave the state as it is: each photo's phase is `Waiting(UploadWait::Paused)`
  or `Waiting(UploadWait::Metered)` (E7).
- A device that isn't connected still reads and writes
  ([§2.1](coven.md#21-local-writes)); its writes wait in `_coven_uploads`.
- `start_sync` starts the loop; its first pass builds the provider client from
  custody credentials, failing and backing off like any pass. Tokens refresh
  on provider rejection (§20.2). Called while sync runs, `start_sync` tries
  again a failure that a person clears, such as storage refusing permission,
  and changes nothing else ([§6.7](coven.md#67-waiting-and-retrying)). While
  sync is started, coven hears each change of a CloudKit location's iCloud
  account and makes a new connection, with no app call.
- `stop_sync` first records sync not running, which `coven_retry_effect`
  shows, and answers
  the waiting retries; then the active pass finishes, each upload stops at its
  next part ([§17.9](coven.md#179-uploads)), the providers are released and the
  location recorded, and it returns. Once it
  has, no pass or upload runs until sync starts again. It holds the store's
  call lock throughout, so a `start_sync` asked meanwhile starts after it, and it
  finishes even if the app drops its future. Keys, credentials and location
  remain. Stopping changes nothing the sync state reads; a failure releasing
  the providers is recorded as the last pass's failure, with no pending
  connection record, and returned.

Storage failures retain the same `StorageFailure` through setup, sync state,
uploads, reads and operations. Their `StorageError` carries the native cause
where one exists; setup adds the failed check or its distinct local failure
without reclassifying storage failures. Missing member keys are always
`StorageFailure::MemberKeysMissing`. Pending records retain this same
classification, and whether the provider answered, when the native cause cannot
survive closing the app.

Choosing a folder uses the handle's pending `authenticate` sign-in, so the app never
needs tokens. `onedrive_root` starts at the person's default drive; `onedrive_folders`
reads its immediate child folders across every page. Shared folders use the target
drive and item ids. `create_onedrive_folder` returns
the newly created folder, or the provider's error if its name is occupied. Dropbox
selection requires Full Dropbox access and returns shared-folder namespace ids.

The returned `storage` is passed unchanged to `setup_oauth_storage`; selecting or
creating a folder does not commit settings or credentials. These requests use the
same token refresh and provider cooldown as setup. A failed page fails the listing.

Setup replaces `account_label` with the signed-in member's label before committing
the location and restore code, so personal and work accounts can be told apart.
Dropbox uses the account email; OneDrive uses mail when present, otherwise the
principal name. Joining and restoring record the member's own label, replacing
any label in the code. These labels never select a folder, grant access or change
an upload's destination. S3 has no account label, and coven records none for
CloudKit ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)).

Every connection to a Dropbox shared folder or a OneDrive folder reads
`folder_label` again, the folder's name and web address as its sign-in reads
them: Dropbox's `name` and `preview_url` from `sharing/get_folder_metadata`, or
the OneDrive item's `name` and `webUrl`
([§20.2](coven.md#202-the-providers-and-signing-in)). Setup reads it in its
`Connecting` step and commits it with the location, replacing any the app
passed. Opening reads it when the store connects, before the first pass, and
records it when it changed, with `coven_sync_status.location` (E4) in the
same step, so `storage_config` and a live query show a rename from the next
connection on. A restore reads it as it connects; a join reads it once it has
accepted the share, and both commit it with the location. A missing field, an
empty name or an address other than https fails the connection with
`StorageFailure::Protocol`; another failed read keeps its provider cause. The
Dropbox App folder has none, and a location naming it with one is invalid.
Codes never carry a folder label.

```rust
/// A provider's current folder name and the location storage setup accepts.
pub struct StorageFolder {
    pub name: String,
    pub storage: StorageConfig,
}

impl StorageFolder {
    /// The Dropbox shared folder `shared_folder_id`, named `name`, as a setup
    /// location. An id no location can have fails with `Protocol`.
    pub fn dropbox_shared(name: &str, shared_folder_id: &str) -> Result<Self, StorageError>;
}

impl CovenHandle {
    /// Read the signed-in person's default OneDrive root and its actual item id.
    pub async fn onedrive_root(&self) -> Result<StorageFolder, StorageSetupError>;

    /// Read all immediate child folders, without reading file contents.
    pub async fn onedrive_folders(
        &self, parent: &StorageConfig,
    ) -> Result<Vec<StorageFolder>, StorageSetupError>;

    /// Create this exact name; an occupied name is never renamed or replaced.
    pub async fn create_onedrive_folder(
        &self, parent: &StorageConfig, name: &str,
    ) -> Result<StorageFolder, StorageSetupError>;

    /// Shared namespaces accessible through the pending Full Dropbox sign-in.
    pub async fn dropbox_shared_folders(&self) -> Result<Vec<StorageFolder>, StorageSetupError>;

    /// Make a folder named `name` at the top of the signed-in Dropbox and
    /// share it, for the picker's New folder (§20.3). A name already taken
    /// fails with `AlreadyExists` and nothing is made or shared, unless the
    /// folder there is the one an earlier call by this account asked for,
    /// which the call returns. A name with a slash, or an empty one, fails
    /// with `InvalidConfiguration` before any request. Requires Full Dropbox
    /// sign-in; returns a setup location without committing it. The call
    /// lasts as long as Dropbox's sharing job does, without holding back the
    /// store's other storage calls, and goes on if the app drops its future.
    /// Closing the store stops it with `KeyError::StoreClosed`, and the next
    /// open follows the job. A setup that commits meanwhile stops it with
    /// `LocationChangeUnsupported`.
    pub async fn create_dropbox_shared_folder(
        &self, name: &str,
    ) -> Result<StorageFolder, StorageSetupError>;
}
```

```rust
/// The provider holding a store (§20.2). ToSql/FromSql bind/read its name,
/// as `coven_sync_status.provider` holds it: `S3`, `Dropbox`, `OneDrive`,
/// `CloudKit` or `OwnComputer` (E4).
pub enum CloudProvider {
    /// S3, including compatible providers.
    S3,
    /// Dropbox.
    Dropbox,
    /// OneDrive.
    OneDrive,
    /// iCloud through coven-storage's native Apple-platform adapter.
    CloudKit,
    /// A computer of the person who set up the store, which keeps the
    /// storage in a folder on its disk.
    OwnComputer,
}

impl CloudProvider {
    /// Instructions for cutting off a removed device's provider access (§14.2).
    /// This depends on the provider kind, not on a connected account or request.
    /// None on S3, where a member's devices share one key, and on a person's
    /// own computer, which cuts a removed device off itself.
    pub fn sign_out(self) -> Option<ProviderSignOut>;
    /// Whether a person signs in to it in a browser (OAuth): Dropbox and
    /// OneDrive.
    pub fn signs_in_with_oauth(self) -> bool;
    /// The name `coven_sync_status.provider` holds for it.
    pub fn name(self) -> &'static str;
}
impl FromStr for CloudProvider { type Err = UnknownName; }

/// A store's location, with credentials kept separately (§20.3, E5).
pub enum StorageConfig {
    /// An existing S3 bucket, which the store has to itself: coven takes
    /// every member key to reach the whole bucket (§20.3, §20.7). Paths
    /// start at the bucket's root.
    S3 {
        /// The bucket's name.
        bucket: String,
        /// The signing region.
        region: String,
        /// None is AWS's own endpoint. Known hosts require https (Appendix E.3).
        endpoint: Option<Url>,
        /// A known service's name or custom settings; either must agree
        /// with a known endpoint host. None selects by host:
        /// storage.googleapis.com is GCS XML, hosts ending in
        /// .r2.cloudflarestorage.com are R2, no endpoint or .amazonaws.com is
        /// AWS, and setup detects any other endpoint's settings, recording
        /// them as Custom. All run the setup checks.
        profile: Option<S3Profile>,
    },
    /// Required creation choice: an App folder or a shared-capable namespace,
    /// which holds this store alone (§20.3).
    Dropbox {
        location: DropboxLocation,
        /// Display only; None before setup. Coven reads this member's account at setup.
        account_label: Option<String>,
        /// Display only; None before setup and in the App folder. Each connection reads it.
        folder_label: Option<FolderLabel>,
    },
    /// A OneDrive folder holding this store alone (§20.3); paths within it
    /// start with the store id.
    OneDrive {
        drive_id: String,
        folder_id: String,
        /// Display only; None before setup. Coven reads this member's account at setup.
        account_label: Option<String>,
        /// Display only; None before setup. Each connection reads it.
        folder_label: Option<FolderLabel>,
    },
    /// The CloudKit custom zone reached by the built-in adapter.
    CloudKit {
        /// The app's CloudKit container.
        container: String,
        /// The owner's CloudKit record name.
        owner: String,
        /// The custom zone containing the store.
        zone: String,
    },
    /// A folder in the store's own directory on the computer that keeps the
    /// store (§20.3), which serves it to the other devices. Setup makes the
    /// folder and the computer's key pair.
    OwnComputer {
        /// The public key of the computer that keeps the store. The key alone
        /// is the location: the same key at another address is the same one.
        key: ComputerKey,
        /// What the computer is called and where it can be reached, as this
        /// device last heard; None before the computer first served the
        /// store.
        addresses: Option<AddressList>,
    },
}

/// The name and the addresses of a computer that keeps a store, as it tells
/// them to devices and as codes carry them (§20.2). JSON holds its fields.
pub struct AddressList { /* private fields */ }

impl AddressList {
    /// Rises with each change of the name or the addresses on the computer.
    pub fn number(&self) -> u64;
    /// What the person calls the computer.
    pub fn name(&self) -> &str;
    /// The address that reaches the computer from other networks.
    pub fn external(&self) -> Option<&ComputerAddress>;
    /// The addresses that reach it on its own network, in the app's order.
    pub fn local(&self) -> &[ComputerAddress];
    /// Whether the list has each address that the computer had under this
    /// number. A code can leave some out (format.md D13).
    pub fn is_full(&self) -> bool;
}

/// The Ed25519 public key that names a computer that keeps a store (§20.2).
/// Its text, in `Display` and in JSON, is 64 lowercase hex digits.
pub struct ComputerKey(/* private */);

/// A host and a port at which a computer that keeps a store can be reached
/// (§20.2): an IP address or a DNS name. `Display` and `FromStr` write and
/// read `192.168.1.20:4710`, `[fd00::20]:4710` and `mac.example.com:4710`, and
/// JSON holds that text. A `SocketAddr` converts into one.
pub struct ComputerAddress { /* private fields */ }

impl ComputerAddress {
    /// The host, as `tokio::net::TcpStream::connect` takes it.
    pub fn host(&self) -> String;
    pub fn port(&self) -> u16;
}

/// An address of this computer as the app gives it (§20.2): an IP address or a
/// DNS name, with a port or without one. `FromStr` reads what
/// `ComputerAddress` reads, and also `192.168.1.20`, `fd00::20`, `[fd00::20]`
/// and `mac.example.com`; `Display` writes it back. An `IpAddr` converts into
/// one.
pub struct ServingAddress { /* private fields */ }

/// The text names no host, or has no port where one is needed: port 0, or a
/// name that DNS can't have.
pub struct InvalidAddress(/* private */);

/// Finds a computer that keeps a store on the local network, where the app on
/// that computer announces it (§20.2).
pub trait ComputerFinder: Send + Sync {
    /// Look for the computer with the key `computer`, and give each address at
    /// which it announces itself, again when it announces itself again. The
    /// search lasts until coven drops the stream, and begins with this call.
    /// An address needs no check: coven dials it, and the computer there
    /// proves the key. A stream that ends has nothing more to find until coven
    /// looks again, as after a change of network.
    fn look(&self, computer: ComputerKey) -> FoundAddresses;
}

/// The addresses that a `ComputerFinder` finds, as it finds them.
pub type FoundAddresses = Pin<Box<dyn Stream<Item = ComputerAddress> + Send>>;

/// Which kind of address of the computer that keeps the store carries this
/// device's connection to it (§20.2), as `coven_sync_status.route` holds it.
pub enum ComputerRoute {
    /// A local address of its list, or one that the app found.
    Local,
    /// Its external address.
    External,
    /// The relay that the app named.
    Relay,
    /// No connection to the computer is open.
    None,
}
impl ComputerRoute { pub fn name(self) -> &'static str; }
impl FromStr for ComputerRoute { type Err = UnknownName; }
impl types::ToSql for ComputerRoute;
impl types::FromSql for ComputerRoute;

/// The domain name of a relay, in lowercase, with no scheme, port or path.
pub struct RelayName(/* private */);
impl RelayName { pub fn as_str(&self) -> &str; }
impl FromStr for RelayName { type Err = InvalidRelayName; }
impl Display for RelayName;

/// A relay that the app names (§20.2).
#[derive(Clone)]
pub struct Relay(/* private */);
impl Relay {
    /// The relay called `name`, reached over HTTPS, with its certificate checked
    /// as each other server's is.
    pub fn named(name: RelayName) -> Self;
    /// The relay's domain name.
    pub fn name(&self) -> &RelayName;
}

/// How the computer that serves a store stands with the relay (§20.2), as
/// `coven_sync_status.relay_serving` holds it.
pub enum RelayServing {
    /// The app has the relay off, or gave none.
    Off,
    /// The computer has yet to hear from the relay.
    Connecting,
    /// Devices reach the computer through the relay.
    Open,
    /// The relay knows the computer, and no phone vouches for it, so no device
    /// reaches it there.
    NoVouch,
    /// The day's bytes are used up, until `relay_until`.
    OverLimit,
    /// The relay can't be reached.
    Unreachable,
    /// The relay's owner blocked the computer.
    Blocked,
    /// Another computer has the same key, and it connected later.
    Replaced,
    /// A fault of coven's keeps the computer from the relay. The bug sink has it
    /// (E15).
    Fault,
}
impl RelayServing { pub fn name(self) -> &'static str; }
impl FromStr for RelayServing { type Err = UnknownName; }
impl types::ToSql for RelayServing;
impl types::FromSql for RelayServing;

/// A limit of the computer's for which the relay refused this device (§20.2), as
/// `coven_sync_status.relay_limit` holds it.
pub enum RelayLimit {
    /// The computer's connections through the relay used up the day's bytes.
    DayBytes,
    /// As many devices as the relay takes for one computer are connected.
    TooManyDevices,
}
impl RelayLimit { pub fn name(self) -> &'static str; }
impl FromStr for RelayLimit { type Err = UnknownName; }
impl types::ToSql for RelayLimit;
impl types::FromSql for RelayLimit;

/// How this phone stands at the relay as the one that vouches for the computer
/// that keeps the store (§20.2), as `coven_sync_status.relay_vouch` holds it.
pub enum RelayVouch {
    /// The computer has the relay off. An earlier vouch stands until its end.
    Off,
    /// The phone asks for a vouch or a renewal.
    Asking,
    /// The phone vouches for the computer.
    Valid,
    /// The relay, the computer or the phone's key gave no answer, or the store
    /// couldn't read what it keeps of the vouch.
    Unanswered,
    /// The phone asked the relay too often in one hour.
    TooManyRequests,
    /// The phone vouches for as many computers as the relay takes of one phone,
    /// or has vouched for too many in 30 days.
    TooManyComputers,
    /// The computer doesn't know the phone's key yet: the phone has to connect to
    /// it once, such as on its own network.
    NeedsConnection,
    /// This app on this phone can't vouch.
    CannotAttest,
    /// The maker of the phone's system revoked the phone's keys.
    Revoked,
    /// A fault of coven's keeps the phone from vouching. The bug sink has it
    /// (E15).
    Fault,
}
impl RelayVouch { pub fn name(self) -> &'static str; }
impl FromStr for RelayVouch { type Err = UnknownName; }
impl types::ToSql for RelayVouch;
impl types::FromSql for RelayVouch;

/// The phone's key for a relay, which the app keeps (§20.2). One key serves each
/// store on the phone, and coven's own records are for one store each. So the app
/// also keeps how far the key came at the relay.
pub trait VouchingKey: Send + Sync {
    /// Lend the key, once no other store has it: the relay refuses a request of an
    /// iPhone whose count isn't higher than the last one's. Dropping what this
    /// returns gives the key back.
    async fn lend(&self) -> Box<dyn LentKey>;
    /// Resolves once the app has put `NotEnrolled` in the place of a lasting
    /// refusal, as after an update of the app. Coven tries a refused key again at
    /// no other time.
    async fn may_try_again(&self);
}

/// The phone's key while one store has it.
pub trait LentKey: Send {
    /// How far the key came at the relay, as `keep` kept it last.
    fn state(&self) -> VouchingKeyState;
    /// Keep `state` for each store on the phone, also over a restart, before this
    /// returns.
    async fn keep(&mut self, state: VouchingKeyState) -> Result<(), VouchingKeyError>;
    /// Attest a key that the relay hasn't enrolled, over `bytes`: App Attest's
    /// `clientDataHash` and Android's attestation challenge are their SHA-256. The
    /// app makes the key before or in this call.
    async fn attest(&mut self, bytes: &[u8]) -> Result<Attestation, VouchingKeyError>;
    /// Sign `bytes` with the enrolled key. An iPhone gives the assertion object,
    /// over their SHA-256, and an Android phone ECDSA with SHA-256 in DER.
    async fn sign(&mut self, bytes: &[u8]) -> Result<Vec<u8>, VouchingKeyError>;
}

/// A key and the proof of the phone's hardware that it made it.
pub struct Attestation {
    /// The key's id: the SHA-256 of its 65-byte uncompressed point.
    pub phone: PhoneId,
    /// Who made the phone's system.
    pub platform: PhonePlatform,
    /// App Attest's attestation object, or the Android key's chain of
    /// certificates, from its own to Google's root, each in DER after its length
    /// as two bytes, the high one first.
    pub bytes: Vec<u8>,
}

/// What names a phone to a relay, written as 64 lowercase hexadecimal digits.
pub struct PhoneId(pub [u8; 32]);
impl Display for PhoneId;
impl TryFrom<String> for PhoneId { type Error = InvalidPhoneId; }

/// Who made the phone's system.
pub enum PhonePlatform { Apple, Android }

/// How far the phone's key came at the relay. The app keeps it as coven gives it.
pub enum VouchingKeyState {
    /// The relay has none of the phone's keys. The next try attests one.
    NotEnrolled,
    /// Coven sent the key's attestation and has no answer yet. The next try asks
    /// the relay whether it has the key.
    Sent(PhoneId),
    /// The relay has the key.
    Enrolled(PhoneId),
    /// The relay refuses the phone for good.
    Refused(VouchingRefusal),
}

/// Why a phone can't vouch until something about the phone or the app changes.
pub enum VouchingRefusal {
    /// The phone can't attest a key, or the relay takes no attestation of this app
    /// on this phone: a development build, a phone that is unlocked, or a platform
    /// that the relay has off.
    CannotAttest,
    /// The maker of the phone's system revoked the certificate of its keys.
    Revoked,
}

/// Why the app's key gave no answer.
pub enum VouchingKeyError {
    /// The phone or its maker's service doesn't answer now.
    NoAnswer(Box<dyn Error + Send + Sync>),
    /// The phone has lost the key. Coven enrolls another one.
    KeyGone,
    /// This phone can't attest a key.
    CannotAttest,
}

/// A Dropbox shared folder's or a OneDrive folder's name and web address,
/// as the member's account read them at this device's latest connection
/// (§20.2). Never used to reach storage; kept on this device only.
pub struct FolderLabel {
    /// The provider's name for the folder.
    pub name: String,
    /// Where the folder opens in a browser: always https.
    pub web_url: Url,
}

/// An S3 location's behaviors: a known service's, or its own (§20.7).
pub enum S3Profile {
    /// The known service's settings.
    Named(S3ProfileName),
    /// Settings detected at setup or chosen by the app; restore codes carry them.
    Custom(S3Settings),
}

/// Every S3 behavior the adapter varies, one value each (§20.7).
pub struct S3Settings {
    pub signing: S3Signing,
    /// The condition a create-once single PUT sends.
    pub single_put: S3SinglePut,
    /// Which creates publish by a conditional copy of a staged temporary.
    pub copy_publication: S3CopyPublication,
    /// What the native multipart `Last-Modified` dates.
    pub multipart_timestamp: S3MultipartTimestamp,
    pub checksums: S3Checksums,
    pub listing: S3Listing,
    /// Where a replaceable object's revision comes from.
    pub revision: S3Revision,
    pub response_headers: S3ResponseHeaders,
    /// Whether HEAD and GET request checksum mode.
    pub request_checksums: bool,
}

pub enum S3Signing { AwsSigV4, GoogleHmac }
/// `If-None-Match: *` or `x-goog-if-generation-match: 0`.
pub enum S3SinglePut { IfNoneMatch, GenerationMatch }
pub enum S3CopyPublication {
    /// None: single PUTs and multipart completions (`If-None-Match: *` on
    /// CompleteMultipartUpload) carry the create-once condition.
    Never,
    /// Multipart uploads go to a reserved temporary, then a copy with this
    /// destination condition; single PUTs carry the create-once condition.
    Multipart(S3CopyCondition),
    /// Every create, single-request or multipart, is staged at a reserved
    /// temporary and published by a copy with this destination condition.
    Every(S3CopyCondition),
}
/// `If-None-Match: *` (AWS), `x-goog-if-generation-match: 0` (GCS) or
/// `cf-copy-destination-if-none-match: *` (R2).
pub enum S3CopyCondition { IfNoneMatch, GenerationMatch, CloudflareIfNoneMatch }
pub enum S3MultipartTimestamp { Completion, Start }
pub enum S3Checksums {
    /// Returned checksums state their scope.
    ScopeStated,
    /// Checksums without a stated scope are discarded.
    UnstatedIgnored,
    /// None are returned; any returned checksum is a protocol error.
    Absent,
}
pub enum S3Listing { V2, V1 }
/// ETag uses native versions or `coven-revision` metadata for replacements.
pub enum S3Revision { ETag, Generation }
pub enum S3ResponseHeaders { S3, Google }

/// What detection observed at one location (§20.7).
pub struct S3Detection {
    /// Bucket versioning, or a refused/unimplemented read with its native cause.
    pub versioning: Result<S3BucketVersioning, Arc<StorageError>>,
    /// Settings derived from the results; prefill advanced settings with them.
    pub settings: S3Settings,
    /// One result per probe, in the order run.
    pub results: Vec<S3ProbeResult>,
}

/// The detection runs one detection cleans up after (§20.7): its own, which
/// the caller recorded before detection writes its first probe, and the
/// earlier runs at the same bucket whose probes and uploads no cleanup has
/// confirmed gone.
pub struct S3DetectionRuns {
    /// This detection's run: its probes go under `.coven-check/<run>/`.
    pub run: Uuid,
    /// The earlier runs whose leftovers it removes after its own.
    pub earlier: Vec<Uuid>,
}

/// What one detection did (§20.7).
pub struct S3DetectionRun {
    /// What it observed, or why it failed; a failed cleanup fails it.
    pub detection: Result<S3Detection, StorageError>,
    /// The runs whose probes and uploads it confirmed gone: its own when it
    /// wrote nothing or its cleanup succeeded, and each earlier run whose
    /// leftovers it removed.
    pub cleaned: Vec<Uuid>,
}

impl S3DetectionRun {
    /// A detection that wrote nothing: its own run left nothing, and it
    /// removed no earlier run's leftovers.
    pub fn unwritten(runs: &S3DetectionRuns, detection: Result<S3Detection, StorageError>) -> Self;
}

/// Bucket state read through the XML API; a failed read is not Disabled.
pub enum S3BucketVersioning {
    Disabled,
    Enabled,
    Suspended,
    /// Hosted R2 has no object-versioning feature.
    Unavailable,
}

impl S3Detection {
    /// Whether this probe's behavior held; an unrun probe did not.
    pub fn held(&self, probe: S3Probe) -> bool;
    /// Refuses settings that contradict the results, naming the first
    /// failed check as setup would: CreateOnce, MultipartCreateOnce,
    /// PublicationTime, then Behavior.
    pub fn check(&self, settings: &S3Settings) -> Result<(), StorageCheckError>;
    /// The location setup records, after checking versioning support and its effective settings:
    /// an unrecognized endpoint naming no profile gets these settings as its
    /// custom profile; any other location is kept as given.
    pub fn resolve(&self, location: StorageConfig) -> Result<StorageConfig, StorageCheckError>;
}

pub struct S3ProbeResult {
    pub probe: S3Probe,
    /// Whether the behavior held, as described on each probe.
    pub held: bool,
    /// Native outcome; names no key, endpoint or object.
    pub detail: String,
}

pub enum S3Probe {
    /// A read-only listing is accepted with this signer.
    Signing(S3Signing),
    /// The condition refuses an occupied name, leaving its bytes and time.
    SinglePut(S3SinglePut),
    /// An unfinished multipart upload is absent from HEAD, GET and listing.
    PartialUploadHidden,
    /// Conditional completion refuses an occupied name, leaving bytes, ETag and time.
    ConditionalCompletion,
    /// Native multipart `Last-Modified` dates completion; otherwise it dates start.
    CompletionTimestamp,
    /// A copy with this condition refuses an occupied name, leaving bytes and time.
    CopyPublication(S3CopyCondition),
    /// A copy is dated later than its source.
    CopyTimestamp,
    /// This protocol lists every probe object; V2 must also agree with V1.
    Listing(S3Listing),
    /// HEAD with checksum mode is accepted.
    ChecksumMode,
    /// A checksum arrives without checksum mode.
    PassiveChecksum,
    /// Some probe returned a checksum.
    ChecksumReturned,
    /// Every returned checksum stated its scope.
    ChecksumScopeStated,
    /// GCS's `x-goog-generation` arrived.
    GoogleGeneration,
    /// GCS's `x-goog-hash` or generation arrived.
    GoogleHeaders,
    /// A zero-entry listing at a missing object's key is accepted; status
    /// uses it to tell a missing bucket from a missing object.
    BucketList,
}

/// An S3 service whose known profile a location names (§20.7).
/// Self-hosted services have arbitrary endpoints, so no hostname identifies them.
pub enum S3ProfileName {
    /// Amazon S3.
    Aws,
    /// Google Cloud Storage through its XML API.
    Gcs,
    /// Cloudflare R2.
    R2,
    /// RustFS, self-hosted.
    RustFs,
    /// SeaweedFS's S3 gateway, self-hosted.
    SeaweedFs,
    /// Ceph RADOS Gateway, self-hosted.
    CephRgw,
    /// Versity Gateway, self-hosted.
    VersityGw,
}

/// Dropbox's location fixes its access level at cloud-store creation (§20.2).
pub enum DropboxLocation {
    /// Not-shared: paths are relative to the registered app's folder.
    AppFolder,
    /// Shared-capable: an existing shared namespace, independent of mount paths.
    SharedFolder { namespace_id: String },
}

impl DropboxLocation {
    /// The app registration required to reach this location.
    pub fn access(&self) -> DropboxAccess;
}

impl StorageConfig {
    /// Compare provider location and settings, ignoring display-only account labels.
    pub fn same_location(&self, other: &Self) -> bool;
    /// Whether both are S3 locations naming the same bucket, at one endpoint
    /// and region, whatever profile reaches it.
    pub fn same_s3_bucket(&self, other: &Self) -> bool;

    /// The provider of this location.
    pub fn provider(&self) -> CloudProvider;
    /// The sign-in this location requires (E10).
    pub fn oauth_access(&self) -> Option<OAuthAccess>;
    /// Refuses missing or invalid location information before making a request.
    pub fn validate(&self) -> Result<(), StorageError>;

    /// Decode only a provider location; unknown fields and credential payloads fail.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError>;
    /// Validate the location and encode it as JSON text for
    /// `coven_sync_status.location` (E4).
    pub fn recorded_text(&self) -> Result<String, StorageError>;
}

/// Limits for concurrent transfers (E1, E5).
pub struct TransferLimits {
    /// File uploads running at once. While uploads can run, the upload
    /// worker keeps this many in flight, starting the next as each ends.
    /// A file on S3 sends its parts together on the connections this leaves
    /// free, so one large file uses every one it allows
    /// ([§17.9](coven.md#179-uploads)).
    pub uploads: NonZeroUsize,
    /// Requests for file bytes in flight at once, pins' and file ranges'.
    /// A pin sends as many of one file's requests at once as this lets go,
    /// so one large file uses every one it allows
    /// ([§17.8](coven.md#178-cache-and-pinning)). On iCloud the requests
    /// inside one part wait for that part's one fetch, which takes one
    /// place ([§17.7](coven.md#177-reading-a-file)). Reading the sequence
    /// doesn't count against it: its 16 reads ahead bound it
    /// ([§21.1](coven.md#211-counting-the-requests-of-a-pass)).
    pub downloads: NonZeroUsize,
}

/// The app's places for open files, shared by every store its `Coven` opens
/// (E1). Cloning shares the places.
#[derive(Clone)]
pub struct FileBudget(/* private */);

impl FileBudget {
    /// A budget of `size` places, which the app chooses when it knows its
    /// own descriptors; a test needs a size of its own.
    pub fn new(size: NonZeroUsize) -> Self;

    /// An eighth of the process's soft descriptor limit, at least 1, read
    /// once here. The app calls it once, at its start.
    pub fn under_descriptor_limit() -> Self;

    /// How many places the budget has.
    pub fn size(&self) -> usize;

    /// Takes `count` places in one wait, behind every lease that began waiting
    /// before. Call it only while holding no place of this budget. `count`
    /// above `size` fails at once.
    pub async fn lease(&self, count: usize) -> Result<FileLease, LeaseTooLarge>;

    /// `lease` for a thread of the caller's own; never on an async worker.
    pub fn lease_blocking(&self, count: usize) -> Result<FileLease, LeaseTooLarge>;
}

/// Places taken from a budget in one wait, shared by the openers of one piece
/// of work by cloning it. Its places go back to the budget once it, every
/// place taken from it and every file opened in one are gone.
#[derive(Clone)]
pub struct FileLease(/* private */);

impl FileLease {
    /// One place of this lease. It waits only for another place of the lease to
    /// come back, never for the budget.
    pub async fn place(&self) -> LeasePlace;

    /// `place` for a thread of the caller's own; never on an async worker.
    pub fn place_blocking(&self) -> LeasePlace;

    /// How many places the lease took.
    pub fn count(&self) -> usize;
}

/// What a test reads of a budget, from `FileBudget::watch`. Cloning shares the
/// reading.
#[cfg(feature = "test-utils")]
#[derive(Clone)]
pub struct FileBudgetWatch(/* private */);

#[cfg(feature = "test-utils")]
impl FileBudgetWatch {
    /// The places leased now, and the most leased at once.
    pub fn leased(&self) -> usize;
    pub fn most_leased(&self) -> usize;
    /// The places holding an open file or stream now (taken from a lease and not
    /// yet given back), and the most at once.
    pub fn holding(&self) -> usize;
    pub fn most_holding(&self) -> usize;
    /// Resolves once leases have found the budget full and waited `count` more
    /// times than before this call.
    pub fn lease_waits_from_now(
        &self,
        count: usize,
    ) -> impl std::future::Future<Output = ()> + Send + 'static;
    /// Resolves once the budget is empty: every lease has given its places
    /// back, so no place holds an open file or stream either. A budget empty
    /// at the call resolves at once. A test waits on it until the work that
    /// held the places has ended, such as a response that streamed a file.
    pub fn empty(&self) -> impl std::future::Future<Output = ()> + Send + 'static;
}

#[cfg(feature = "test-utils")]
impl FileBudget {
    /// What a test reads of this budget's use.
    pub fn watch(&self) -> FileBudgetWatch;
    /// A budget of 64 places, as an installation made for a test has.
    pub fn for_test() -> Self;
}

#[cfg(feature = "test-utils")]
impl FileLease {
    /// All 64 places of a budget of its own, for a test with no budget to
    /// watch.
    pub async fn for_test() -> Self;
}

#[cfg(feature = "test-utils")]
impl LeasePlace {
    /// One place of a budget of its own, for a test with no budget to watch.
    pub async fn for_test() -> Self;
}

/// One place of a lease, for one open.
pub struct LeasePlace(/* private */);

impl LeasePlace {
    /// Opens the file at `path` in this place; a failed open gives the place
    /// back.
    pub fn open(self, path: &Path) -> io::Result<LeasedFile<std::fs::File>>;

    /// `open` for a tokio file.
    pub async fn open_async(self, path: &Path) -> io::Result<LeasedFile<tokio::fs::File>>;
}

/// An open file holding its place: it derefs to the file, and the file closes
/// before the place goes back.
pub struct LeasedFile<F>(/* private */);

/// A lease asked for more places than the budget has.
pub struct LeaseTooLarge {
    /// The places asked for.
    pub requested: usize,
    /// The places the budget has.
    pub size: usize,
}

/// What the computer that keeps the store says stopped a device (§14.1).
pub struct ComputerStop {
    pub kind: ComputerStopKind,
    /// The slot whose entry stopped it.
    pub slot: NonZeroU64,
}

pub enum ComputerStopKind {
    /// An admin removed the device.
    DeviceRemoved,
    /// The device's member was removed, or left.
    MemberRemoved,
    /// Another registration took the device's place (§19.3).
    DeviceReplaced,
    /// The member's keys were replaced with a pair that the device doesn't
    /// hold (§12.3).
    MemberKeysReplaced { member: MemberId },
}

/// The single storage failure classification used by every app-facing error (Appendix F.5).
pub enum StorageFailure {
    /// This platform cannot use the selected built-in provider.
    ProviderUnavailable,
    /// The app did not register the access needed by this operation.
    AccessNotRegistered { required: OAuthAccess },
    /// The sign-in lacks the access needed by this operation.
    AccessNotGranted { required: OAuthAccess },
    /// Sharing an App-folder store requires relocation, outside this operation.
    DropboxAppFolderNotShareable,
    /// No address of the computer that keeps the store answered as that
    /// computer: it is asleep, off, elsewhere, or doesn't serve the store now
    /// (§6.7, §20.2). This device has a network, which one of the addresses
    /// showed.
    ComputerNotReached,
    /// The computer that keeps the store can't judge this device now, or its
    /// folder failed the request (§14.2). The answer says nothing of the
    /// device.
    ComputerUnavailable,
    /// The computer with this key serves another store (§20.2).
    AnotherStore,
    /// The store's history, as the computer that keeps the store has read it,
    /// has stopped this device for good (§14.1).
    Stopped(ComputerStop),
    /// The history that the computer has read has no admission of this device
    /// (§13.2, §14.2).
    NotAdmitted {
        /// The invite or the pairing has ended too, so none will come.
        ended: bool,
    },
    /// A first join request came after the invite or the pairing ended, so the
    /// computer that keeps the store created none (§13.2).
    InviteEnded,
    /// No route to the provider, a timeout, an interrupted response, or a
    /// server failure the provider answered with (§6.7).
    Network,
    /// Credentials were refused or must be refreshed.
    Authentication,
    /// The account is signed in but cannot perform this operation.
    PermissionDenied,
    /// The requested object is absent.
    NotFound,
    /// A create-once path is occupied.
    AlreadyExists,
    /// A concurrent mutation defeated a conditional request; retry fixed bytes.
    /// Invalidated multipart publication reports SessionExpired instead (Appendix E.10).
    Conflict,
    /// The bucket, folder or zone is absent, or the storage folder of a store
    /// that this computer keeps.
    ContainerNotFound,
    /// The computer that keeps the store makes the object from its person's
    /// original, and the original is missing, changed or unreadable (§20.3).
    Original(OriginalProblem),
    /// The S3 endpoint or signing region is wrong.
    RegionMismatch,
    /// Every member reaches the whole location (a Dropbox shared folder, a
    /// OneDrive folder, or an S3 bucket), so a store there needs the location
    /// to itself (§20.3). Creating the store found objects outside its own
    /// folder in the location, or the location marker names another store;
    /// reconnecting, restoring or joining found the marker missing,
    /// malformed or naming another store.
    OwnLocationRequired,
    /// Setting up a store that never had storage found another device's
    /// slot 1: another installation claimed this location first (§10.3, D10).
    /// Restore or join it instead.
    StoreExists,
    /// S3 rejected the device clock after one retry with the learned offset
    /// (§20.7), or the clock of the computer that keeps the store reads a time
    /// before 1970, which no object can be dated with.
    ClockSkew,
    /// The provider has no space left, or the disk of the computer that
    /// keeps the store is full.
    QuotaExceeded,
    /// The provider requests a later retry.
    RateLimited,
    /// The request's configuration is invalid.
    InvalidConfiguration,
    /// The provider refused the request for another reason.
    Refused,
    /// Two complete reads of one immutable object returned different bytes:
    /// a fault on the way to the device changed one of them (§19.1).
    Corrupted,
    /// The response or recorded session is malformed.
    Protocol,
    /// An object path is outside the store's layout.
    InvalidPath,
    /// A range is empty, reversed or beyond the object's end.
    InvalidRange,
    /// Coven changes sharing only from the account holding the store. That is
    /// coven's rule, not every provider's limit (§13.2).
    NotStoreOwner,
    /// The invited account is the one holding the store (§13.2).
    InviteeIsStoreOwner,
    /// The provider refused to share the store for a reason only a person
    /// can fix, the invited address's or the inviting account's, so no retry
    /// changes the answer (§13.2).
    SharingRefused(SharingRefusal),
    /// Dropbox cannot upgrade a pending viewer without the recipient's account id.
    AccountIdUnavailable,
    /// The invite belongs to another provider location.
    InvitationMismatch,
    /// The session belongs to another provider or location.
    SessionMismatch,
    /// The recorded upload expired or a publication conflict invalidated it.
    SessionExpired,
    /// A part disagrees with the session's offset, size or alignment.
    InvalidPart,
    /// The request exceeds this provider's single-request limit.
    SingleRequestTooLarge {
        /// Encrypted body length in bytes.
        size: u64,
        /// The adapter's single-request limit in bytes.
        limit: u64,
    },
    /// An S3 object published by `CopyObject` exceeds its single-copy limit,
    /// so this profile refuses it (§20.6 says why).
    CopyTooLarge {
        /// Encrypted body length in bytes.
        size: u64,
        /// The single-copy limit in bytes.
        limit: u64,
    },
    /// Parsing recorded provider data failed.
    Encoding,
    /// Local file access or persisting provider settings or upload progress failed.
    File,
    /// This installation has no member keys in custody.
    MemberKeysMissing,
    /// Coven's work for the request panicked: a bug (E15). `StorageError::Bug`
    /// carries it. Like a local failure's `Bug`, it retries under backoff and
    /// shows failed meanwhile (§19.1).
    Bug,

    /// The installation must complete membership and key-copy catch-up before sending.
    CatchUpRequired,
}

impl StorageFailure {
    /// Retain a diagnostic or native cause alongside this classification.
    pub fn with_source(self, source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> StorageError;
}

/// A storage error preserves its classification and typed cause (§20, E5).
pub enum StorageError {
    /// A failure with no underlying native error; also constructed by `failure.into()`.
    Failure(StorageFailure),
    /// A failure with its diagnostic or original local cause.
    Caused { failure: StorageFailure, source: Box<dyn std::error::Error + Send + Sync> },
    /// A provider failure with its original transport or framework cause.
    /// Its text names that cause safely. An answered request shows its HTTP
    /// status and the error codes the reply states from the provider's fixed
    /// vocabulary, such as S3's `AccessDenied`, Dropbox's `path/not_found`,
    /// Graph's `itemNotFound` or an OAuth `invalid_grant`; a CloudKit failure
    /// shows the domain and code of its NSError, of the errors beneath it and
    /// of each partial-failure item. It never shows a reply's message or
    /// description, which can echo credentials or names. A request to any
    /// provider that got no reply shows every layer of its transport, TLS or
    /// DNS failure, such as "client error (Connect): dns error: …" below
    /// "error sending request", with each URL cut to its scheme and host, so a
    /// signed query, a token or an object path never prints.
    Provider {
        provider: CloudProvider,
        failure: StorageFailure,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// Cleanup failed too; both causes and their classifications are retained.
    Cleanup { operation: Box<StorageError>, cleanup: Box<StorageError> },
    /// Coven's work for the request panicked: a bug (E15). Its failure is
    /// `StorageFailure::Bug`.
    Bug(Bug),
}

impl StorageError {
    /// The stored classification; for Cleanup, the original operation's failure.
    pub fn failure(&self) -> StorageFailure;
    /// The failure when the request alone failed; none for Cleanup, which
    /// leaves state behind that handling the failure itself doesn't know of.
    pub fn own_failure(&self) -> Option<StorageFailure>;
    /// True only for network interruptions and provider throttling.
    pub fn retryable(&self) -> bool;

    /// Whether the provider answered the request behind this failure, even
    /// with an error (E5). `Network` alone cannot say: a server's error
    /// response is an answer; a refused connection or a timeout is not.
    pub fn answered(&self) -> bool;

    /// Whether the provider answered this request with a refusal, so it
    /// stored nothing. A timeout, or a lost, malformed or server-failure
    /// reply, leaves the outcome unknown. The clients resend a request only
    /// after a refusal (a rejected token, a skewed clock), so no earlier
    /// attempt of it stored anything either.
    pub fn refused(&self) -> bool;
}

/// An HTTP provider's original response, retained as a StorageError cause.
/// Display and Debug show the status and the body's fixed-vocabulary error
/// codes (an OAuth `error` and Microsoft's `error_codes`, Dropbox's tags,
/// Graph's `code` and inner codes, Google's `status` and `reason`s,
/// Cloudflare's numeric codes), never the body's other text or the headers,
/// because providers can echo credentials. This also retains Dropbox's asynchronous job failures
/// and malformed OneDrive progress responses, even when HTTP succeeded.
pub struct ProviderResponse { /* private */ }

impl ProviderResponse {
    /// The native HTTP status.
    pub fn status(&self) -> u16;
    /// Inspect native headers explicitly, including Retry-After.
    pub fn headers(&self) -> &reqwest::header::HeaderMap;
    /// Inspect the unmodified response body explicitly. `None` when the whole
    /// body never arrived, or coven refused the response by its headers and
    /// did not read it.
    pub fn body(&self) -> Option<&[u8]>;
}

/// A provider or S3 settings check refused the location (E5).
pub enum StorageCheckError {
    /// The profile has no certification with bucket versioning enabled.
    S3VersioningUnsupported { state: S3BucketVersioning },
    /// The bucket state is unknown and the profile has no versioning certification.
    S3VersioningUnknown { source: Arc<StorageError> },
    /// A provider check failed; cleanup failures retain both causes.
    ProviderCheck { check: StorageCheck, source: StorageError },
    /// A classified storage failure.
    Storage(StorageError),
}

/// Storage setup failed before committing credentials and keys (E5).
pub enum StorageSetupError {
    /// A provider or S3 settings check refused the location. A check's
    /// storage failure is `Storage`, not `Check(Storage(..))`.
    Check(StorageCheckError),
    /// An existing store cannot be relocated by setting up another location.
    LocationChangeUnsupported,
    /// The provider refused or failed setup.
    Storage(StorageError),
    /// Sign-in failed or was cancelled.
    OAuth(OAuthError),
    /// Keeping credentials or keys failed.
    SecureStorage(KeyError),
    /// This device or its member was removed from the store, or a joined
    /// store's admission was refused (§13.2, §14.1).
    Removed,
    /// This member's account holds the store, and setup signed in with
    /// another account. Their access stays on the account that holds it:
    /// the person signs in with that one (§10.1, §20.9).
    StoreOwner,
    /// The store needs a newer app schema or coven format (§18).
    UpdateRequired(RequiredUpdate),
    /// The app cancelled setup before its point of no return, and setup
    /// undid what it wrote (§11.6).
    Cancelled,
    /// Another setup call is running on this store, or a setup past its
    /// point of no return is still finishing; starting sync finishes that
    /// one (§11.6), also after a failure that a person cleared. On a device
    /// without store keys sync can't start, and `unlock_store_key` finishes
    /// it (§20.8).
    SetupRunning,
    /// Local setup failed, with its cause.
    Internal(Box<dyn std::error::Error + Send + Sync>),
    /// Setup's runtime is shutting down and dropped it partway, so how much
    /// of it was saved is unknown (E15).
    Shutdown(Shutdown),
    /// Setup panicked: a bug (E15). How much of it was saved is unknown.
    Bug(Bug),
}

/// The provider operation checked before setup commits anything (E5).
pub enum StorageCheck {
    /// Create a fresh sealed object.
    Create,
    /// Refuse a second create at the same path.
    CreateOnce,
    /// Replace at a matching revision and refuse a stale revision (§16.6).
    ConditionalReplace,
    /// Read the original bytes in full.
    Read,
    /// Read exactly an interior byte range.
    ReadRange,
    /// Run the scoped query and check returned probe metadata; fresh objects may be omitted.
    List,
    /// Delete the object and confirm it is absent.
    Delete,
    /// S3: multipart publication refuses an occupied name with its bytes and
    /// time unchanged, and conditional completion hides unfinished uploads.
    MultipartCreateOnce,
    /// S3: multipart objects are dated by complete publication, as recorded.
    PublicationTime,
    /// S3: another setting agrees with the service's observed behavior.
    Behavior,
}

/// Opening the member's sealed store key failed (§12.1, E5).
pub enum StoreKeyUnlockError {
    /// No storage is connected.
    NoStorage,
    /// Reading the sealed key failed.
    Storage(StorageError),
    /// Unlocking connected while a storage setup past its point of no
    /// return was still finishing, so it finished that setup (§11.6), and
    /// making a key or sealing a key copy for an operation settled there
    /// failed: the device's random source failed, or the recipient's
    /// sealing key is of low order.
    Crypto(CryptoError),
    /// Unlocking or keeping keys in custody failed.
    SecureStorage(KeyError),
    /// This device or its member was removed from the store, or a joined
    /// store's admission was refused (§13.2, §14.1).
    Removed,
    /// The store needs a newer app schema or coven format (§18).
    UpdateRequired(RequiredUpdate),

    /// Sequence validation or local work failed, preserving its cause.
    Other(Box<dyn std::error::Error + Send + Sync>),
    /// Unlocking's runtime is shutting down and dropped it partway, so
    /// whether it kept the keys it opened is unknown (E15).
    Shutdown(Shutdown),
    /// Unlocking panicked: a bug (E15). Whether it kept the keys it opened
    /// is unknown.
    Bug(Bug),
}

/// Sync or an administrative operation failed (§10, §14, §18, E5).
pub enum SyncError {
    /// This call requires work that cannot yet advance (§19.1).
    Pending(Box<PendingRecord>),
    /// The proposed entry violates its byte format.
    Format(coven_format::Error),
    /// A required key is absent from custody, or its material conflicts.
    Key(coven_crypto::MaterialError),
    /// A required sealed key has not arrived; retry after acquiring it.
    /// `audience` is the store or the circle the key belongs to.
    KeyUnavailable { audience: Audience, key: KeyId },
    /// The latest applied prefix no longer permits the operation; its journal
    /// undoes owned artifacts before completion (§11).
    Rejected(OperationRejection),
    /// `confirm_device_cut_off` changed nothing, for this reason.
    CutOffRefused(CutOffRefusal),
    /// The sequence has no next slot: slot numbers are `u64`s, and the
    /// slot it would follow is the last one.
    SequenceExhausted,
    /// An object required by the change failed its checks.
    Damaged(DamagedObject),
    /// This device is not in the store, and won't be again: it or its member
    /// was removed, or a joined store read to the end of the sequence with its
    /// pair bound nowhere in its history, the admission that published it
    /// having been refused. Syncing stops for good (§13.2, §14.1).
    Removed(Removal),
    /// Another copy uses this device's id; this one sends nothing more.
    /// The copy records the stop in its database, which stays until a reset
    /// or deletion, and `reset_device` takes a fresh id for it (§19.3).
    DeviceIdInUse(DeviceIdEvidence),
    /// Held signing credentials are no longer current for this stable id.
    /// Sending stops; restoring with current keys registers a new device.
    MemberKeysReplaced {
        member: MemberId,
        /// The device that wrote the replacement, once this installation has
        /// applied it: none when the error came before, as an old restore code
        /// opening a store whose history it has not read.
        by: Option<ReplacingDevice>,
    },
    /// No storage is connected for a call that requires it.
    NoStorage,
    /// The provider refused or failed the call.
    Storage(StorageError),
    /// The local database failed.
    Database(DbError),
    /// A local invariant or resource failed: the database refusing sync's
    /// own requests (`Database`), local files, directories or the store lock
    /// (`DiskFull`, `DiskDenied` or `DiskOther`, read from the operating
    /// system error in the cause's chain), a database call of a rebuild or a
    /// file read (`DiskFull` when SQLite found the disk full, else
    /// `Database`), or the operation worker stopping on its journal
    /// (`Operation`). The public category is also recorded as
    /// PendingReason::Failed; the initiating call retains the native cause.
    /// Callers failed by one cause, such as a stopped worker's waiters, share it.
    Failed { failure: LocalFailure, source: Arc<dyn std::error::Error + Send + Sync> },
    /// A later step, such as a rollback or closing another owner, failed
    /// too; neither failure is hidden.
    Cleanup { operation: Box<SyncError>, cleanup: Box<SyncError> },
    /// Reading or removing credentials or keys failed.
    SecureStorage(KeyError),
    /// Making or checking signed or encrypted bytes failed.
    Crypto(CryptoError),
    /// The request, invitation or pairing is absent, expired, or no longer
    /// matches.
    InvitationChanged,
    /// The member's provider account holds the store, so they can't be
    /// removed and their access can't move to another account (§10.1, §20.9,
    /// §14.2): OneDrive and CloudKit can't hand a store to another account,
    /// and coven doesn't use Dropbox's ownership transfer (bae-fm/coven#237).
    StoreOwner,
    /// This call needs a newer app schema or coven format (§18).
    UpdateRequired(RequiredUpdate),
    /// A code can't be used for this call, as an invite code naming another
    /// store than the join's directory. Bootstrap reports it as
    /// `BootstrapError::Code`.
    Code(CodeError),
    /// The requested journal row has no retryable work for this call.
    NotPending(OperationId),

    /// Decoding persisted operation data failed, retaining its cause.
    OperationData(serde_json::Error),

    /// Administrative and snapshot publication wait for the retained reload (§11).
    ReloadPending(OperationId),
    /// Deleting stored files waits for this unfinished snapshot, whose
    /// journal still owns references no row holds (§17.10).
    SnapshotPending(OperationId),
    /// The call's runtime is shutting down and dropped its work (E15): a
    /// database call it made changed nothing; a call that runs as its own
    /// task, as closing and replacing credentials do, may have stopped
    /// partway. Its category is `LocalFailure::Shutdown`.
    Shutdown(Shutdown),
    /// The call's work panicked: a bug in coven, which the caller reports
    /// (E15). Its category is `LocalFailure::Bug`.
    Bug(Bug),
    /// The worker this call waits on hit a bug: the sync loop, a
    /// connection attempt, the upload worker or the account follower
    /// panicked and ended, the sync loop ended on a bug in its own work, or
    /// the upload worker's run serving this call failed on it. The bug sink
    /// heard the bug as it happened, so the app shows this and doesn't
    /// report it again (E15). Its category is `LocalFailure::Bug`.
    WorkerFailed(Bug),
}

impl SyncError {
    /// The durable reason for a failed request, without losing its typed cause here.
    pub fn pending_reason(&self, provider: coven_storage::CloudProvider) -> PendingReason;

    /// The local category and one shared cause, for a status and a waiting
    /// caller failed by the same error.
    pub fn into_shared(
        self,
    ) -> (
        LocalFailure,
        Arc<dyn std::error::Error + Send + Sync>,
    );
}

/// What showed that another copy uses this device's id (§19.3).
pub enum DeviceIdEvidence {
    /// A slot signed by this device has a path its journal never attempted.
    UnattemptedSlot { slot: Slot },
    /// An earlier slot replaced this device's id.
    Replaced,
}

/// An object that failed a check when read (§19.1).
pub struct DamagedObject {
    /// The object's path in storage.
    pub path: String,
    /// Which check failed, retaining its cause.
    pub failure: Refusal,
}

/// One file of an audience's snapshot, identified by its storage path (§16).
pub struct SnapshotFileId {
    pub audience: Audience,
    pub device: DeviceId,
    pub number: u64,
}

/// One thing coven cannot currently apply or deliver (§19.1).
pub struct PendingRecord {
    pub subject: PendingSubject,
    /// The first unmet condition for this subject, kept as a typed value.
    pub reason: PendingReason,
    /// The text of the error behind `reason`, naming every cause below it:
    /// an upload, download or read no caller awaited, an attempt of an
    /// operation coven drives itself, what blocked a slot, or, on the
    /// `Connection` record, the failure that stopped a pass.
    /// `coven_pending.cause` keeps it, written with the record. Only the run
    /// that met the error writes one: opening clears every cause, and a
    /// failure that went back to an app call leaves none. Equality ignores
    /// it. A record's text names its subject, its reason and this error.
    pub cause: Option<String>,
}

/// Stable identities; this device keeps one record per subject.
pub enum PendingSubject {
    Write(WriteId),
    Slot(Slot),
    KeyCopy { audience: Audience, key: KeyId, member: MemberId, sealing: SealingKey },

    SnapshotFile(SnapshotFileId),
    /// This device's upload of a stored object, and its reads of its staged
    /// original while the upload waits.
    Upload { device: DeviceId, object: ObjectId },
    /// This device's downloads of a stored object, for the app's pins; a
    /// read's failure goes to its caller and leaves no record (§17.7).
    Download { device: DeviceId, object: ObjectId },
    /// A pin coven keeps for a file kept here, which it downloads itself
    /// (§17.8).
    Keep { file: FileId },
    /// A move of this device's files to the cloud: the files one write staged
    /// for the cloud, or the files the app moved (§17.3).
    Move { id: MoveId },
    Operation { id: OperationId, kind: OperationKind },
    Retention { path: ObjectPath },
    Audience(Audience),
    Connection,
}

/// A condition coven has not yet observed (§19.1).
pub enum Prerequisite {
    /// A completed read and apply through the current sequence end (§11.1),
    /// which a file read or a member-key replacement waits for. A slot never
    /// blocks on it.
    SequenceCatchUp,
    /// This audience must reload: a slot holds a raise or reset of it, and no
    /// snapshot announced after it is named yet (§16.5).
    Reload(Audience),
    /// A slot's reload met a newer floor, which retention moved past the
    /// slots it needed; the next pass retries it from the new floor (§16.2).
    Floor,
}

/// One vocabulary for failed object checks in calls and pending records.
/// Every check that produces a native error retains it as an optional cause,
/// using its narrowest native type. Variants whose checks never produce a
/// native error stay unit; direct verdicts on other variants use cause: None.
/// Immediate calls retain native causes. Local pending records preserve
/// the variant without the process-local error object.
pub enum Refusal {
    Decryption { cause: Option<Arc<CryptoError>> },
    Signature { cause: Option<Arc<CryptoError>> },
    Parse { cause: Option<Arc<dyn std::error::Error + Send + Sync>> },
    InvalidWrite { cause: Option<Arc<DbError>> },
    NotAuthorized,
    InvalidCausality { cause: Option<Arc<MergeError>> },
    /// Identity checks can fail in the format, merge or key-material layer.
    WrongIdentity { cause: Option<Arc<dyn std::error::Error + Send + Sync>> },
    /// Authenticated file plaintext disagrees with the row's content hash.
    ContentHash,
}

pub enum RequiredUpdate {
    AppSchema { version: u32 },
    CovenFormat { version: u16 },
    /// An app that declares `table` can apply what this one can't (§18.3).
    SyncedTable { table: String },
}

/// A source this device cannot deliver; only its local app receives this failure.
pub enum FileSourceFailure {
    Missing,
    Changed,
    Integrity,
}

/// Durable local categories; the failing call also retains its native typed cause.
pub enum LocalFailure {
    Database,
    /// Local file access failed because the disk is full or its quota is
    /// spent, or SQLite found the disk full.
    DiskFull,
    /// ...because the operating system refused this process the file or
    /// folder, or the volume is read-only.
    DiskDenied,
    /// ...for any other reason, including a cause that names no operating
    /// system error.
    DiskOther,
    KeyCustody,
    Crypto,
    Operation,
    /// The work's runtime is shutting down; the next process runs it again,
    /// so it clears by itself (E15).
    Shutdown,
    /// Coven's own code broke its rule or panicked: a bug. The work retries
    /// under backoff, as a database failure does, and fails again until the
    /// bug is fixed (E15).
    Bug,
}

pub enum ProviderAccessAction {
    Grant,
    Revoke,
}

/// Reasons describe the current block, including work waiting without an error.
pub enum PendingReason {
    Missing { path: ObjectPath },
    Waits(Prerequisite),
    /// `holders`: the members that hold the key, as the history applied when
    /// the record was made names them, for a stuck slot's record, the first
    /// write's and a waiting audience's. `Some` and empty: no member holds the key, so no copy will be
    /// sent, and the record names `Failed`. `None`: the record was made without
    /// the history, and names no state.
    KeyUnavailable { audience: Audience, key: KeyId, holders: Option<Vec<KeyHolder>> },
    UpdateRequired(RequiredUpdate),
    NoStorage,
    /// `answered`: whether the provider answered the failed request, even
    /// with an error. A `Network` failure nobody answered is `Offline` (E5).
    Storage { provider: CloudProvider, failure: StorageFailure, answered: bool },
    Refused(Refusal),
    /// The app's migration can't run over the landed rows of the audience that
    /// the record is about, whose rebuild waits for an updated app or another
    /// device's raise (§18.3). The record's cause is the database's error.
    RebuildFailed,
    /// Consumed without effects; a permanent lower-slot cut-off (§14.1).
    WritesRefused { cutoff: Slot, cause: WriteCutoff },
    ProviderPending { action: ProviderAccessAction, account: String },
    AccountInUse { account: String },
    AccessRemains { account: String, shares: Vec<RetainedAccess> },
    FileUnavailable(FileMissingReason),
    /// A move's original is missing, and the move waits for it, or changed,
    /// and the move failed (§17.3).
    Original { path: PathBuf, failure: FileSourceFailure },
    Failed(LocalFailure),
    /// Never a slot's: a slot isn't this device's own request, so a
    /// rejection there blocks it as `Failed(Operation)`.
    Rejected(OperationRejection),
    /// Both causes stay visible; the cleanup cause determines retry (§11.3).
    Cleanup { operation: Box<PendingReason>, cleanup: Box<PendingReason> },
    Paused,
    /// This installation is not in the store (§13.2, §14.1).
    Removed(Removal),
    /// Sending needs this stable member's current credentials (§14.1).
    MemberKeysReplaced {
        member: MemberId,
        /// The device that wrote the replacement, once this installation has
        /// applied it: none when the error came before, as an old restore code
        /// opening a store whose history it has not read.
        by: Option<ReplacingDevice>,
    },
}

pub enum Retry {
    Automatic,
    AfterUpdate,
    AppAction,
    Never,
}

impl PendingRecord {
    /// The record of `subject`'s first unmet condition, with no cause.
    pub fn new(subject: PendingSubject, reason: PendingReason) -> Self;

    /// Automatic: retryable reads, keys, snapshots, provider work and
    /// unfinished operation/undo work, subject to shared backoff.
    /// A failure that clears by itself, of storage or of the local database,
    /// disk or key custody, such as full storage or a locked keychain,
    /// retries automatically. An operation the app started is the exception:
    /// its call returns the failure and the app calls again (§19.1), except
    /// for storage Network/Corrupted/Conflict/RateLimited/NotFound/
    /// SessionExpired, which retry automatically there too.
    /// AfterUpdate: refused immutable objects, which every build of coven
    /// other than the one that refused them rechecks once, and unsupported
    /// formats/schema, retried once coven or the app supports them (§19.1);
    /// a change of a table the app doesn't declare, which each other build
    /// checks once (§19.1);
    /// and a rebuild whose migration failed, retried when the store opens.
    /// Never: WritesRefused or this device's removal/replacement.
    /// AppAction: failures a person clears, such as required credentials;
    /// retried on new credentials or a new connection, as the one coven makes
    /// after an iCloud account change, or when the app starts sync (§6.7).
    /// Other permanent file or coven-owned operation failures are Never.
    /// A move's missing original, and coven's copy failing its check, retry
    /// automatically. A changed original fails its move, which is AppAction:
    /// the app cancels the move (§17.3).
    /// Only a pin's failed download is recorded, and its call returns the
    /// failure: one that would otherwise retry on its own, or clear when a
    /// person acts, is AppAction, retried by the app's next pin or read
    /// (§17.7). A pin coven keeps (`Keep`) is coven's own work: its failures
    /// retry under the shared backoff, a person's clear on new credentials, a
    /// new connection or a start of sync, and a permanent one never (§17.8).
    /// A later slot cannot reverse a cut-off or bypass a blocked slot.
    pub fn retry(&self) -> Retry;
}

/// The absent target named by a rejected administrative change (§10).
pub enum EntryTarget {
    Member(MemberId),
    Device(DeviceId),
    Circle(CircleId),
}

/// Why `confirm_device_cut_off` refused (§14.2, §20.9).
pub enum CutOffRefusal {
    /// The applied history doesn't have the device gone for good: its removal
    /// hasn't reached this device yet, or it was never removed. The call can
    /// succeed after the next pass has read the removal.
    DeviceNotGone,
    /// The member whose device this is doesn't hold the store's account, so
    /// their devices don't change sharing. The call can't succeed here.
    NotStoreOwner,
    /// The store is on S3, or a computer keeps it, where no account is shared.
    /// The call can't succeed.
    NoAccountShared,
}

/// Why validation refused an administrative operation (§10, §11).
pub enum OperationRejection {
    TargetGone(EntryTarget),
    NoAdminLeft,
    KeysAlreadyUsed,
    /// The expected member binding changed while this call was preparing.
    MemberKeysChanged(MemberId),
    /// The author's device, membership or role does not permit it; for a
    /// snapshot, also this device's raise of its audience still waiting
    /// (§16.2).
    NotAllowed,
    /// The admission approving a join would carry a copy of every store key
    /// in history, more than one slot holds (format.md D2): about 22,000
    /// keys, one per removal or exposed key (§13.2).
    AdmissionTooLarge,

    /// The provider account owns the store: its member can't be removed, and
    /// their access can't move to another account (§10.1): OneDrive and
    /// CloudKit can't hand a store to another account, and coven doesn't use
    /// Dropbox's ownership transfer (bae-fm/coven#237).
    StoreOwner,

    /// The device is the computer that keeps the store, or the member is the
    /// one whose device it is: removing either would end each member's storage
    /// (§10.1).
    KeepsStore,
}

/// How the app has this computer serve a store that it keeps (§20.2).
pub struct ServingOptions {
    /// The address and port to listen on. Port 0 takes a free one, which
    /// `Serving::listening` tells.
    pub listen: SocketAddr,
    /// The addresses at which devices reach this computer on its own network,
    /// the most useful first: devices hear the first 16, and a code leaves out
    /// the last ones that it has no room for (format.md D13). One without a port has the port that
    /// the computer listens on.
    pub local: Vec<ServingAddress>,
    /// The address at which devices reach it from other networks. This or a
    /// local one is needed.
    pub external: Option<ServingAddress>,
    /// What the person calls this computer: 1 to 255 bytes with no control
    /// characters.
    pub name: String,
    /// Whether devices also reach this computer through the relay that the
    /// builder was given. Devices hear whether it is on.
    pub relay: bool,
}

/// How this computer serves a store now.
pub struct Serving {
    pub listening: SocketAddr,
    /// The address list that devices hear and codes carry.
    pub addresses: AddressList,
}

/// Why a serving call failed.
pub enum ServingError {
    /// This device isn't the computer that keeps the store.
    NotKeeping,
    /// The server can't start.
    NotServing(NotServing),
    /// The server ended while the call ran, as when the store closes.
    Ended,
    /// The store's history, its settings or its custody can't be read.
    Sync(SyncError),
}

/// Why the server can't start.
pub enum NotServing {
    /// Another program listens on the port.
    PortInUse,
    /// This computer doesn't have the address to listen on.
    AddressNotHere,
    /// The system doesn't let the app listen on the port.
    PortDenied,
    /// The computer's name is empty, too long or has control characters.
    InvalidName(Arc<StorageError>),
    /// The app gave no address at which devices reach this computer.
    NoAddress,
    /// The options turn the relay on, and the app gave the builder none.
    NoRelay,
    /// The store's folder or this computer's key can't be used.
    Storage(Arc<StorageError>),
    /// The system refused to listen for another reason.
    System(Arc<io::Error>),
}

/// The lower-slot event that permanently excluded a writes slot (§14.1).
pub enum WriteCutoff {
    DeviceRemoved,
    MemberRemoved,
    MemberKeysReplaced,
}

impl CovenHandle {
    /// Checks S3 and returns its committed location, key state and restore code.
    /// The location includes any detected settings (§20.7).
    /// `on_progress` is called on this task with each step (E5).
    pub async fn setup_s3_storage(
        &self,
        storage: StorageConfig,
        access_key_id: String,
        secret_access_key: SecretText,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError>;

    /// Probes the S3 service at this location with this member's key (§20.7),
    /// writing only fresh objects under the store's `.coven-check` folder and
    /// deleting them, also on failure, then removing what earlier recorded
    /// detection runs at that bucket left. Commits only its run's
    /// record, kept until its probes and uploads are confirmed gone.
    pub async fn detect_s3_settings(
        &self,
        storage: StorageConfig,
        access_key_id: String,
        secret_access_key: SecretText,
    ) -> Result<S3Detection, StorageSetupError>;

    /// Runs sign-in through the builder's presenter and commits the tokens to
    /// session custody. Setup attaches this sign-in and persists credentials.
    /// Dropping the future cancels presentation without replacing held tokens.
    pub async fn authenticate(&self, access: OAuthAccess) -> Result<(), StorageSetupError>;

    /// Sets up Dropbox or OneDrive using coven's held sign-in.
    /// Without a new sign-in, reconnects using this store's custody credentials.
    /// A provider 401 refreshes once and retries once. Never opens sign-in UI.
    /// `on_progress` is called on this task with each step (E5).
    pub async fn setup_oauth_storage(
        &self,
        storage: StorageConfig,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError>;

    /// Sets up iCloud through the built-in adapter; other platforms return ProviderUnavailable,
    /// and a Mac program without the iCloud entitlement gets InvalidConfiguration.
    /// Coven obtains the current owner and creates the store's custom zone.
    /// `on_progress` is called on this task with each step (E5).
    pub async fn setup_cloudkit_storage(
        &self,
        container: &str,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError>;

    /// Has this computer keep the store: its storage is a folder in the
    /// store's own directory (§20.3). The first setup makes the folder and the
    /// key pair that names the computer. A reconnect uses both, and a folder
    /// that is gone fails with `ContainerNotFound`. On another device, and on a
    /// computer that lost its key, the call fails with
    /// `LocationChangeUnsupported`.
    /// `on_progress` is called on this task with each step (E5).
    pub async fn setup_own_computer_storage(
        &self,
        on_progress: impl Fn(Progress<StorageSetupStep>),
    ) -> Result<StorageSetup, StorageSetupError>;

    /// Serves the store to its members' devices from this computer, which
    /// keeps it, until `stop_serving` or the store closes (§20.2). A call while
    /// the store is served at the same listening address changes the name, the
    /// addresses and whether the relay is on, and leaves open direct
    /// connections. With another listening
    /// address the running server stops first, and a call that then fails
    /// leaves the store unserved.
    pub async fn start_serving(&self, options: ServingOptions) -> Result<Serving, ServingError>;

    /// Stops serving the store: each connection ends, and the call returns
    /// once they have. On a store that isn't served it does nothing.
    pub async fn stop_serving(&self) -> Result<(), ServingError>;

    /// How this computer serves the store now; None while it doesn't.
    pub fn serving(&self) -> Option<Serving>;

    /// Cancels the storage setup running on this store (§11.6), from the
    /// moment its call starts: before its point of no return it undoes what
    /// it wrote and fails with `Cancelled`; from its `CreatingStore` or
    /// `RecordingAccess` step on, or once a crash cut it there, it finishes.
    /// Takes no lock.
    pub fn cancel_storage_setup(&self) -> SetupCancellation;

    /// Opens store keys from their copies sealed to this member in storage
    /// (§12.1), keeps them in custody, and connects without starting sync.
    /// With a storage setup still finishing, it connects with that setup's
    /// credentials and finishes it, also on a device that has committed none,
    /// and returns the location of that connection (§20.8).
    /// Uses the member-key session already held at open; it does not unlock
    /// custody again. Key selection follows §12.2; other waits remain in pending().
    /// A member removed from the store gets `Removed`, also when a floor
    /// written after the removal hides it (§13.1).
    pub async fn unlock_store_key(&self) -> Result<ConnectedStorage, StoreKeyUnlockError>;

    /// Whether the held session has the store key: `Available` or `Locked`.
    /// Reads no custody and derives no passphrase key.
    pub fn store_key_state(&self) -> Result<StoreKeyState, KeyError>;

    /// Starts syncing with the keys unlocked for this session; the first pass
    /// connects. While sync runs, it only tries again a failure that a
    /// person clears, such as a refused permission the person has fixed at
    /// the provider, in the passes, the uploads and the pins coven keeps
    /// (§6.7). Does nothing if no storage is set up.
    /// Once the sync loop has ended on its own, it fails with why:
    /// `SyncError::WorkerFailed` for a panic or a bug in the loop's own
    /// work, and otherwise the failure that ended it (E15).
    pub async fn start_sync(&self) -> Result<(), SyncError>;

    /// Stops syncing, retaining keys, credentials and location: once
    /// `coven_retry_effect` says sync isn't running and the waiting retries
    /// are answered `NotSyncing`, the active pass finishes and each upload
    /// stops at its next part, keeping what was confirmed, the
    /// providers are released, and it returns. A `start_sync` asked
    /// meanwhile starts after it; dropping the future leaves it to finish.
    /// A release failure is recorded as the last pass's failure, without a
    /// pending record, and returned. A failed write of the last pass has
    /// failed the handle; stopping goes on and the failure is returned.
    pub async fn stop_sync(&self) -> Result<(), SyncError>;

    /// Syncs now instead of at the next idle tick. While idle, coven syncs
    /// every 30 seconds, or every 5 minutes through a relay, and at once after
    /// a local write. Requests coalesce while a pass or connection backoff is active; provider cooldowns hold.
    pub fn sync_now(&self);

    /// The person asked to retry everything now. Ends every ordinary
    /// backoff, answered or not: the connection's, operations', audiences'
    /// and uploads'; each keeps its failure count. Syncs now, as
    /// `sync_now` does. Provider cooldowns and failures that never retry
    /// hold. Requests coalesce with network reports (§6.7). The answer
    /// resolves when the first pass after the request ends, or at once as
    /// `coven_retry_effect` says when no pass runs for it. A handle that a
    /// failed write has failed returns that failure.
    pub async fn retry_now(&self) -> Result<RetryAnswer, SyncError>;

    /// The person needs the computer that keeps the store now: the app came to
    /// the front, or they play a track or ask for a pin. Ends each backoff
    /// whose last attempt got no answer, as a network report does, and
    /// coalesces with those (§6.7). Does nothing on the keeping computer and
    /// with another provider.
    pub fn computer_needed(&self);

    /// Idle passes come at most `interval` apart, instead of every 30
    /// seconds, or 5 minutes through a relay, until the guard drops. The shortest interval held wins.
    /// Connection backoff and provider cooldowns hold (§6.7).
    pub fn sync_often(&self, interval: Duration) -> SyncOftenGuard;

    /// The latest completed replacement stored in this installation, or None.
    /// It survives reopening; unsent edits were discarded, or may be lost
    /// for a damaged database (§19.3).
    pub async fn device_reset(&self) -> CovenResult<Option<DeviceReset>>;

    /// The same pre-built query, including a replacement completed during open.
    pub fn subscribe_device_reset(&self) -> LiveQuery<Option<DeviceReset>>;

    /// Deletes the installations `reset_device` kept in the store's
    /// directory, one per reset, and syncs the directory (§19.3). Nothing
    /// reads them once coven stores the reset's notice, and coven never touches
    /// the store's own files. In one step, coven moves each archive out of the
    /// directory into a removal folder and deletes its row in
    /// `coven_archive_bytes`, then it deletes that folder. The call returns
    /// once coven has deleted them. A failure midway returns its `CovenError::File`
    /// and leaves the rest for the next call, which removes what remains;
    /// with none left it succeeds. While one is there, `local_bytes` reports
    /// its size. `on_progress` hears the removal folder's count of files,
    /// what an earlier failed call left there included, then each file as it
    /// goes (E1).
    pub async fn delete_discarded_devices(
        &self,
        on_progress: impl Fn(Progress<DeletionStep>),
    ) -> CovenResult<()>;

    /// This device's pending work, in the order the records arose, as
    /// `coven_pending` lists them by position, including offline, each with
    /// the cause the view keeps beside it (§19.1).
    pub async fn pending(&self) -> CovenResult<Vec<PendingRecord>>;

    /// The sync state and when sync last finished, as `coven_sync_state`
    /// shows them in one committed snapshot (§19.1). An app's screen follows
    /// the view in its own live query (E4). `CovenReadHandle` has none.
    pub async fn sync_status(&self) -> CovenResult<SyncStatus>;

    /// How far the running sync pass has got with what it moved last, which
    /// `coven_sync_status.moved` names (§19.1): as it stands first, then
    /// each change, until the store closes. `CovenReadHandle` has none.
    pub fn subscribe_pass_progress(&self) -> PassProgressWatch;

    /// How many file uploads and file downloads run at once.
    pub fn transfer_limits(&self) -> TransferLimits;

    /// Changes them while the store is open. The next upload to start sees
    /// the new upload limit; transfers already running continue.
    pub fn set_transfer_limits(&self, limits: TransferLimits);
}

/// How far a running pass has got with what it moved last, where that has a
/// count (§19.1). Never stored.
pub enum PassProgress {
    /// The pass sends the slot it claimed: the bytes of the slot's object it
    /// has handed to the connection, out of its whole size.
    Sending(TransferProgress),
    /// The pass reads the slots up to the last one, then applies them.
    /// `total` counts the slots from the first it reads to the last one it
    /// found, and grows when a slot lands past that one while it reads.
    Reading { read: u64, applied: u64, total: u64 },
}

/// Hears how far the running pass has got. Changes that arrive faster than
/// the reader reads are heard as the newest one.
pub struct PassProgressWatch { /* private */ }

impl PassProgressWatch {
    /// The progress as it stands on the first read; after that, wait until
    /// it changes. It is `None` while no pass runs and while what the pass
    /// moved last has no count. `None` in place of a progress once the store
    /// has closed.
    pub async fn next(&mut self) -> Option<Option<PassProgress>>;
}

/// A completed replacement of this installation, not a membership removal.
/// For a copy that found its id in use, `old_device` is the id the other
/// installation keeps, and the registration replaced nothing.
pub struct DeviceReset {
    pub old_device: DeviceId,
    pub new_device: DeviceId,
}

/// A sync step stopped as a whole (E5).
pub enum SyncFailure {
    /// A schema or stored object format is newer than this implementation.
    UpdateRequired(RequiredUpdate),
    /// This device is not in the store (§13.2, §14.1).
    Removed(Removal),
    /// Another copy uses this device's id; this copy sends nothing more (§19.3).
    DeviceIdInUse(DeviceIdEvidence),
    /// This member's keys were replaced with a pair this device doesn't hold,
    /// as the computer that keeps the store told it (§12.3).
    MemberKeysReplaced {
        member: MemberId,
        /// The device that wrote the replacement, where this installation has
        /// applied it.
        by: Option<ReplacingDevice>,
    },
    /// The provider refused or failed a request.
    Storage(Arc<StorageError>),
    /// The pass finished, but this work of coven's own failed its last
    /// attempt; it retries under backoff (E5). The record carries the cause
    /// it keeps, and the failure's text names the subject, the reason and
    /// that error.
    Operation(Box<PendingRecord>),
    /// The pass finished, but it couldn't load or rebuild this audience: a key
    /// is missing, or an object is missing or refused (§18.3). The record names
    /// which.
    Audience(Box<PendingRecord>),
    /// Any other failure, retaining its typed cause.
    Other(Arc<dyn std::error::Error + Send + Sync>),
}

/// What a status screen shows (E5, §19.1): the sync state and when sync
/// last finished, as `coven_sync_state` shows them and `sync_status()` reads
/// them.
pub struct SyncStatus {
    pub state: SyncState,
    /// When a pass last reached the end of the sequence, by the store's
    /// clock; kept across every state and never earlier than before.
    pub last_synced: Option<SystemTime>,
}

impl SyncStatus {
    /// The statement that reads `coven_sync_state`'s row: its `detail` and
    /// `last_synced` columns, which `from_columns` decodes. An app composes
    /// it into its own reads.
    pub const READ: &'static str;
    /// The status that `coven_sync_state`'s `detail` and `last_synced` columns
    /// hold, for an app's own query that reads them; `read` calls it. A
    /// `last_synced` the clock can't name is `DamagedDatabase`.
    pub fn from_columns(state: SyncState, last_synced: Option<i64>) -> Result<SyncStatus, DbError>;
    /// The sync state and when sync last finished, as `coven_sync_state`
    /// shows them in the caller's read, for a one-shot read.
    pub fn read(sql: SqlReadContext<'_>) -> Result<SyncStatus, DbError>;
    /// The same row, for a live query that reads only the view:
    /// `handle.subscribe(SyncStatus::live())`.
    pub fn live() -> CovenRead<(SyncState, Option<i64>), SyncStatus>;
}

/// A closed store's sync status, as `Coven::closed_sync_status` reads it
/// (E1): the state opening shows before sync starts, and what deleting the
/// store would lose. A queued write or file waits to sync with `NotSyncing`,
/// as sync isn't running; `unsent` counts them.
pub struct ClosedSyncStatus {
    pub sync: SyncStatus,
    pub unsent: UnsentWork,
}

/// The sync state (§19.1). With several candidates, the first of `Removed`,
/// `NeedsReset`, `UpdateNeeded`, `SignedOut`, `NoAccess`, `FolderMissing`,
/// `ClockWrong`, `StorageFull`, `ComputerNotReached`,
/// `OfflineWithUnsentChanges`, `Offline`, `Failed`, `Syncing`,
/// `WaitingToSync`, `Synced` shows; `NotSynced` comes before them all.
pub enum SyncState {
    /// No storage location is recorded on this device.
    NotSynced,
    /// Work that clears by itself is under way or next in line, with nothing
    /// holding it: what the running pass moved last, else a bound file, else
    /// a write, else the next pass.
    Syncing(SyncActivity),
    /// Nothing moves, and something holds the work for a while: the last pass
    /// was held back, at a slot for a key or a snapshot or by a provider's
    /// cooldown, or it, a bound file or a write waits out a retry, or sync
    /// isn't running: what the pass waits for, else what the first such file
    /// waits for, else what the write waits for.
    WaitingToSync(SyncWait),
    /// The last pass reached the end of the sequence, every bound file this
    /// device uploads is stored, the send queue is empty, and nothing below
    /// holds: nothing waits. A trailing file never holds it (E7).
    Synced,
    /// The last pass got no provider response.
    Offline(SyncCause),
    /// Offline, and the send queue holds a write or the upload queue a bound
    /// file with bytes to send.
    OfflineWithUnsentChanges(SyncCause),
    /// The last pass got no answer from the computer that keeps the store: it
    /// is off, asleep, not serving, or not on a network this device reaches
    /// (§6.7). The recorded location has its name.
    ComputerNotReached { cause: SyncCause, unsent: UnsentWork },
    /// A location is recorded, but this device holds no credentials for it
    /// (no cause), or storage refused them.
    SignedOut { provider: CloudProvider, cause: Option<SyncCause> },
    /// Signed in, but the account isn't allowed.
    NoAccess(SyncCause),
    StorageFull(SyncCause),
    FolderMissing(SyncCause),
    ClockWrong(SyncCause),
    /// A newer app or coven is needed.
    UpdateNeeded(SyncCause),
    /// This device isn't in the store, and won't be again. What was written
    /// here and not sent never will be: `unsent` counts the writes in the send
    /// queue and the files in the upload queue (`UnsentWork`, E1).
    Removed { removal: Removal, unsent: UnsentWork },
    /// This installation can't send under its keys or id. What was written
    /// here and not sent never will be, as `unsent` counts.
    NeedsReset { reason: ResetReason, unsent: UnsentWork },
    /// A failure only a person clears that has no state of its own, one that
    /// never clears, a bug, or a bound file that can't be uploaded or read,
    /// whose pending record is the cause.
    Failed(SyncCause),
}

/// Why a device isn't in the store, and won't be again (§13.2, §14.1).
pub enum Removal {
    /// An admin removed this device.
    Device,
    /// This device's member was removed, or left.
    Member,
    /// A joined store's history refused the admission that published it: this
    /// device never became a member (§13.2).
    NeverAdmitted,
}

/// Why this installation can't send under its keys or id (§19.3, §12.3).
pub enum ResetReason {
    /// A reset or restore registered another installation in this one's place
    /// (§19.3).
    Replaced,
    /// Another installation uses this device's id: this copy is the one
    /// behind. The app resets it without asking, and the reset registers a new
    /// device (§19.3).
    DeviceIdInUse,
    /// This member's keys were replaced with a pair this device doesn't hold
    /// (§12.3).
    MemberKeysReplaced {
        member: MemberId,
        /// The device that wrote the replacement, once this installation has
        /// applied it: none when the error came before, as an old restore code
        /// opening a store whose history it has not read.
        by: Option<ReplacingDevice>,
    },
}

/// What Syncing is doing, as `Syncing` names it (§19.1): the first of what the
/// running pass moved last, a bound file moving or next in line, a write next
/// in line, and the next pass's turn.
pub enum SyncActivity {
    /// The running pass reads slots it hadn't, which are changes from other
    /// devices; or the next pass's turn has come, after a cooldown or a
    /// newer floor.
    Receiving,
    /// A write goes out: the pass claimed a slot for one, or one waits in the
    /// send queue with nothing holding it.
    Sending,
    /// A bound file uploads or waits its turn in the bound lane; the writes
    /// it holds go out once it is stored.
    UploadingBoundFile,
}

/// A member that holds a key a stopped device waits for (§12.1).
pub struct KeyHolder {
    pub member: MemberId,
    /// The member reads the key's audience now, so its devices send the copy on
    /// their next pass; otherwise it holds the key from before it left the
    /// audience, and a member of the audience has to add it back first.
    pub reads_audience: bool,
    /// Its active devices, as the applied history names them.
    pub devices: Vec<NamedDevice>,
}

/// A device of the store, with the name it was added under.
pub struct NamedDevice { pub id: DeviceId, pub name: String }

/// The device that wrote a member's key replacement, with the member it
/// belongs to: the replaced member's own device, or an admin's (§12.3).
pub struct ReplacingDevice { pub device: NamedDevice, pub member: MemberId }

/// What waiting to sync waits for, as `WaitingToSync` names it: what holds
/// every transfer, the pass's and each file's alike, first; then, for a
/// bound file waiting in the upload queue, what holds that file (§19.1).
pub enum SyncWait {
    /// Sync isn't running (`start_sync`, `stop_sync`).
    NotSyncing,
    /// The provider asked every request to wait until then (§6.7).
    CoolingDown { until: SystemTime },
    /// A slot, or the first write in the send queue, needs a key this device
    /// holds no copy of; another device of a member holding it sends one
    /// (§12.1). A slot waiting on it holds everything: nothing goes out or
    /// comes in until the key arrives (§5.4). `holders` are the other current
    /// members with a copy of the key sealed to their current sealing key, as
    /// the history this device applied names them; empty only when the record
    /// was made without that history. A key no member holds is never sent: the
    /// state is `Failed`.
    KeyCopy { audience: Audience, key: KeyId, holders: Vec<KeyHolder> },
    /// A slot holds a raise or reset of `audience`, and no snapshot announced
    /// after it is named yet; another device takes one (§16.5). Nothing goes
    /// out or comes in until then.
    Snapshot { audience: Audience },
    /// A failure that clears by itself and names no state of its own, on the
    /// pass, a slot's application, coven's own operation or a bound file's
    /// attempt, has failed, and the next try is then, or at the person's
    /// retry (§6.7); the pending list says why. A pass that got no provider
    /// answer is offline instead.
    Retrying { at: SystemTime },
}

/// A network a test drives in place of the platform's (E1 `network`, §6.7):
/// clones drive the same network.
#[cfg(feature = "test-utils")]
pub struct TestNetwork { /* private fields */ }

#[cfg(feature = "test-utils")]
impl TestNetwork {
    /// The network as the platform would describe it as the store opens.
    pub fn new(usable: bool, metered: bool) -> Self;
    /// The device moves to another usable network: a network report.
    pub fn join(&self, metered: bool);
    /// The device moves to a cellular network, which is metered: a network
    /// report.
    pub fn join_cellular(&self);
    /// The device moves to a network without internet access, such as the
    /// home's while its router is cut off: no report.
    pub fn join_without_internet(&self);
    /// The device loses its network: no report.
    pub fn lose(&self);
    /// The same network turns metered or unmetered: no report.
    pub fn set_metered(&self, metered: bool);
}

/// What names a state: the last pass, or the first pending record, in the
/// order they arose, that names it, with the cause `coven_pending` keeps.
pub enum SyncCause {
    Pass(LastPass),
    Pending(PendingRecord),
}

/// How the last pass ended, as `coven_sync_status.last_pass` holds it (E4).
/// Each error is kept as its text, which names every cause below it with
/// secrets and URLs already cut.
pub enum LastPass {
    /// The pass reached its observed end; other subjects may still be pending.
    Synced,
    /// The request preventing the pass received no usable provider response.
    Offline { failure: StorageFailure, error: String },
    /// This slot invokes §5.4's stuck-device rule.
    /// `error` is the text of the error that blocked the slot: the cause
    /// the slot's pending record keeps. A device that opens already blocked
    /// has none until a pass of its own meets the error. Coven logs it when
    /// the blocked slot or its reason changes.
    Blocked { slot: Slot, reason: PendingReason, error: Option<String> },
    /// Storage refused the whole pass, coven's own operation failed, or the
    /// pass couldn't load or rebuild an audience.
    Failed { failure: StatusFailure, error: String },
}

/// What stopped a pass as a whole, as `LastPass` keeps it: a `SyncFailure`
/// without its error objects, whose text it holds beside it.
pub enum StatusFailure {
    UpdateRequired(RequiredUpdate),
    Removed(Removal),
    DeviceIdInUse(DeviceIdEvidence),
    MemberKeysReplaced { member: MemberId, by: Option<ReplacingDevice> },
    Storage(StorageFailure),
    Operation(PendingRecord),
    Audience(PendingRecord),
    Other,
}

impl LastPass {
    /// How a pass that failed as a whole ended.
    pub fn failed(failure: impl Into<SyncFailure>) -> Self;
}

/// Why a pass, or the connection attempt that begins one, failed: how it
/// ended (`LastPass`).
pub enum PassFailure {
    Offline { error: Arc<StorageError> },
    /// `error` is the cause the slot's pending record keeps.
    Blocked { slot: Slot, reason: PendingReason, error: Option<String> },
    Failed { error: SyncFailure },
}

/// What the first sync pass after the person's retry came to.
pub enum RetryOutcome {
    /// The pass reached its read end.
    Synced { finished_at: SystemTime },
    /// The pass failed, or a failure only new credentials, another start,
    /// an iCloud account change, an update or a reset can clear holds every
    /// pass.
    Failed(PassFailure),
    /// A provider cooldown holds every pass until then, by the store's clock.
    /// The pass runs once it ends, with no further request.
    CoolingDown { until: SystemTime },
    /// Sync is stopped or the handle closed, so no pass follows the request.
    NotSyncing,
}

/// Resolves when the first sync pass after a retry request ends.
/// Dropping it leaves the retry in place.
pub struct RetryAnswer { /* private */ }

impl Future for RetryAnswer {
    type Output = RetryOutcome;
}

/// What the person's retry would do if made now, as `coven_retry_effect`
/// shows it.
pub enum RetryEffect {
    /// A pass runs for the retry, and its end answers it.
    Pass,
    /// A provider cooldown holds every pass until then, by the store's
    /// clock: the retry is answered `CoolingDown` at once, and the pass runs
    /// once the cooldown ends.
    CoolingDown { until: SystemTime },
    /// A failure only new credentials, another start, an iCloud account
    /// change, an update or a reset can clear holds every pass: the retry is
    /// answered `Failed` with it at once. The sync state shows the failure.
    Failed,
    /// Sync is stopped or the handle closed: the retry is answered
    /// `NotSyncing` at once.
    NotSyncing,
}

impl RetryEffect {
    /// The statement that reads `coven_retry_effect`'s row: its `effect` and
    /// `cooling_until` columns, which `from_columns` decodes. An app composes
    /// it into its own reads.
    pub const READ: &'static str;
    /// Reads `coven_retry_effect` once: `handle.read(RetryEffect::read)`.
    pub fn read(sql: SqlReadContext<'_>) -> Result<RetryEffect, DbError>;
    /// The same row, for a live query: `handle.subscribe(RetryEffect::live())`.
    pub fn live() -> CovenRead<(String, Option<i64>), RetryEffect>;
    /// The effect `coven_retry_effect`'s `effect` and `cooling_until` columns
    /// name, for an app's own query that reads them; `read` calls it. A pair
    /// the view never computes is an error.
    pub fn from_columns(effect: &str, cooling_until: Option<i64>) -> Result<RetryEffect, DbError>;
}

/// The time a stored count of milliseconds since the Unix epoch names, as
/// `coven_retry_effect.cooling_until` and `coven_sync_status.last_synced`
/// show it, for an app's own query that reads them. A count the clock can't
/// name is `DamagedDatabase`.
pub fn stored_time(millis: i64) -> Result<SystemTime, DbError>;

/// Holds idle passes at most its interval apart; dropping it ends the request.
pub struct SyncOftenGuard { /* private */ }

/// Storage this device has set up, with whether it holds the store key.
pub struct ConnectedStorage {
    pub storage: StorageConfig,
    pub key_state: StoreKeyState,
}

/// What cancelling storage setup did (§11.6).
pub enum SetupCancellation {
    /// Before its point of no return: setup undoes what it wrote and fails
    /// with `StorageSetupError::Cancelled`.
    Undoing,
    /// Past its point of no return: setup finishes.
    Finishing,
    /// No setup is running.
    NoSetup,
}

/// Setup returns the committed connection and code, including on reconnection.
pub struct StorageSetup {
    pub connection: ConnectedStorage,
    pub restore_code: SecretText,
}

/// A step of setting up storage, in the order they run (E5). A step other
/// than `Loading` is one unit, done when it ends.
pub enum StorageSetupStep {
    /// Creating a store in a location it needs to itself: a Dropbox shared
    /// folder, a OneDrive folder, or an S3 bucket.
    CheckingLocation,
    /// S3: detecting settings and checking them against the service (§20.8).
    DetectingSettings,
    /// iCloud, creating a store: reading the account and saving its zone.
    PreparingZone,
    /// Dropbox or OneDrive: reading the signed-in account's name.
    ReadingAccount,
    /// Connecting, reading a Dropbox or OneDrive folder's name and web
    /// address, and checking the provider.
    Connecting,
    /// Creating: past the point of no return, claiming the location where it
    /// holds one store, then slot 1. Cancel no longer undoes setup.
    CreatingStore,
    /// Reconnecting: loading, with loading's steps and counts (§13.4).
    Loading(LoadStep),
    /// Reconnecting with changed access: past the point of no return,
    /// publishing `Set access`. Cancel no longer undoes setup.
    RecordingAccess,
}

pub enum StoreKeyState {
    Available,
    Locked,
}
```

Example:

```rust
// Optional: an advanced-settings screen prefilled from detection.
let detection = handle
    .detect_s3_settings(storage.clone(), access_key_id.clone(), SecretText::new(secret_access_key.clone()))
    .await?;
let settings = edit_advanced_settings(detection.settings, &detection.results);
detection.check(&settings)?;
let StorageConfig::S3 { profile, .. } = &mut storage else { unreachable!() };
*profile = Some(S3Profile::Custom(settings));

let secret = SecretText::new(secret_access_key);
match handle.setup_s3_storage(storage, access_key_id, secret, show_setup_step).await {
    Ok(setup) => {
        remember(setup.connection.storage);
        show_blurred_qr_code(setup.restore_code.as_str());
    }
    Err(error) => return show_setup_error(error),
}

// The sync state, as a live query of `coven_sync_state` follows it; the
// first value is the current state.
let mut status: LiveQuery<_, CovenError> = handle.subscribe(SyncStatus::live());
loop {
    status.changed().await;
    let (status_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = status.next_blocking();
        (status, answer)
    })
    .await
    .unwrap();
    status = status_next;
    let Some(result) = answer else { break };
    let SyncStatus { state, last_synced } = result?;
    show_sync_line(&state, last_synced);
}
```

### E6 Operations and recovery

- Every administrative operation follows [§11](coven.md#11-admin-operations):
  journal, catch up and validate, do prerequisite work, then claim. Contention
  reads forward and validates again. The admin changes an app makes in a write
  (E9, E12) are steps that check against the slots this device has applied and
  journal, with or without storage; a pass runs them. Each returns its
  `OperationId`, or `None` when the applied state already has what it asks.
- `coven_operations` (E4) lists each operation an app's write journaled, from
  that write's commit, and each storage setup, from its journal on (E5): its
  outcome is NULL while it runs, then `Landed`, `Satisfied` or `Rejected`, or
  for a setup `Cancelled` or `Undone`, written in the transaction that ends
  its journal row, so no outcome is lost to a dropped call or a restart.
  Each kind has an outcome type that holds only the ways coven ends that
  kind, so an app reading a row has no case to handle that can't happen:
  only a setup is cancelled or undone, only an invite ends with a sharing
  refusal, and a change naming a new circle or a new pair is never
  satisfied, since no applied state holds it already. Applying a slot
  that stops this device for good, its removal, its replacement by a reset or
  a replacement of its member's keys it doesn't hold, ends every one an app's
  write journaled that still runs, in that transaction, as `Stopped` with that
  stop ([§14.1](coven.md#141-the-cut-off)). A setup ends itself, as `Stopped`
  too (E5). Each ended operation stays listed
  until a write acknowledges it with `acknowledge_operation`, so an app row
  that names the operation changes in that same write
  ([§11.4](coven.md#114-crashes-and-waiting)).
- On reopening or retrying, settle the recorded path and bytes before another
  attempt ([§5.1](coven.md#51-claiming-a-slot)). Each device has one claim counter
  across writes, admin entries, key copies and announcements, and settles its
  current claim before starting another. If the floor has passed the slot,
  compare its recorded claim number c with the snapshot's last included claim L:
  L below c means absent; equal with the recorded digest means landed; above, or
  equal with another digest, means another copy of this device id;
  the resulting app or admin state is not evidence that a claim landed.
- A call asking for work the journal already holds, a registration, a reset of
  the same audience, a removal of the same device or the same access record,
  runs that operation, as a retry does, even while it waits out its retry; it
  never journals a second one, whose claim would meet the first's
  ([§11.4](coven.md#114-crashes-and-waiting)).
- If validation fails, undo the operation's artifacts and end `Rejected`: a
  call waiting for the operation returns it, and `coven_operations` lists it
  for one an app's write journaled. Failed undo reports both causes and keeps
  the journal for retry.
- A claimed entry is final. An already-satisfied request needs no extra entry.
  Neither dropping the call nor resetting data erases cleanup obligations.
- Snapshot creation, reload and retention use journals too (§16).
  Calls retain native errors; local pending records retain the subject and category.

```rust
/// The local integer primary key of one unfinished operation (§11).
pub struct OperationId(pub i64);

/// The app purpose of an unfinished operation (§11.5, §19.4).
pub enum OperationKind {
    CreateStore,
    SetUpStorage,
    RenameStore,
    AddDevice,
    SetRole,
    SetAccess,
    RemoveMember,
    RemoveDevice,
    RenameCircle,
    RemoveCircleMember,
    /// Upload the next floor body, conditionally replace the floor pointer,
    /// then delete slots below the new `first` (§16.6).
    RetainSequence,
    /// Delete stored files nothing retained refers to (§17.10).
    RetainFiles,
    /// Make a circle and publish its first sealed key.
    CreateCircle,
    /// Seal the circle's history and add a member.
    AddCircleMember,
    /// Publish a circle's deletion; its rows are taken out from that slot
    /// (§15.9).
    DeleteCircle,
    /// An owner’s device grants or takes back one account’s required access.
    RevokeAccess,
    /// Migrate the schema, snapshot it and raise the version. No call asks
    /// for it: coven raises each audience a breaking migration captured by
    /// itself (§18.5), so a failed raise retries as coven's other own work
    /// does (§6.7).
    SchemaChange,
    /// Reload at the app's request.
    ReloadFromSnapshot,
    /// A reload sync requires.
    RequiredReload,
    /// Replace an audience key exposed to an excluded member or credential (§12.2).
    RotateKey,
    /// Send an older audience key to a current member whose current sealing key
    /// has no copy of it (§12.1).
    SendKeyCopy,
    /// Publish a member's replacement pair and finish required custody (§12.3, E9).
    ReplaceMemberKeys,
    /// Upload a snapshot, then claim its announcement (§16.2).
    WriteSnapshot,
    /// Record the invite's share and grant it, wait for a join request and
    /// the app's decision, and settle the invite, recording its share's end
    /// (§13.2).
    Invite,
    /// Claim an approved join request's admission: the entry that admits the
    /// new member, or rebinds a recovering member's pair, and registers the
    /// request's device (§13.2).
    ApproveJoin,
    /// Look for a pairing's request, and put its handover or its marker in the
    /// request's place (§13.2).
    Pairing,
    /// Snapshot and reset an audience (§19.4).
    Reset,
    /// Set up storage on this device: check the provider, then create the
    /// store or reconnect to it (§11.6, §20.8).
    StorageSetup,
}

/// Operation calls retain the same typed causes as sync calls (§11).
pub type OperationError = SyncError;

/// How an admin change an app's write journaled ended, for the kinds
/// `RenameStore`, `SetRole`, `RemoveMember`, `RemoveDevice`, `RenameCircle`,
/// `DeleteCircle`, `AddCircleMember`, `RemoveCircleMember` and `ApproveJoin`,
/// as `coven_operations.outcome` holds it until a write acknowledges it
/// (§11.4).
pub enum ChangeOutcome {
    /// Its entry landed at this slot, which this device has applied.
    Landed(Slot),
    /// The applied state already had what it asked for, so it claimed no slot.
    Satisfied,
    /// The caught-up state refused it; its preparation was undone (§11.2, §11.3).
    Rejected(OperationRejection),
    /// This device stopped for good before it ended, so it never will here.
    /// Nothing refused it: another device may still make the same change,
    /// and for a copy of this installation, the other copy may land it
    /// (§14.1, §19.3).
    Stopped(DeviceStop),
    /// The computer that keeps the store told this device that it stopped for
    /// good, while a slot that this device can no longer read may hold the
    /// operation's entry. The other devices show whether it landed (§14.1).
    StoppedUnread(DeviceStop),
}

/// How an admin change an app's write journaled ended, for the kinds
/// `CreateCircle` and `ReplaceMemberKeys`. Each names a new circle or a
/// member's new pair, which no applied state holds yet, so it is never
/// satisfied: a state that holds it already refuses it.
pub enum FreshChangeOutcome {
    Landed(Slot),
    Rejected(OperationRejection),
    Stopped(DeviceStop),
    StoppedUnread(DeviceStop),
}

/// How an invite ended, the kind `Invite`: `coven_operations` lists an
/// invite only once a sharing refusal ends it. The binding its approval
/// journals is an operation of the kind `ApproveJoin`.
pub enum InviteOutcome {
    /// The invite ended because the provider refused to share the store for
    /// a reason only a person can fix (§13.2). The invite is gone from
    /// `coven_invites`; the outcome stays until a write acknowledges it, for
    /// the app to say what went wrong and what to fix.
    SharingRefused {
        /// The address the invite was to share with.
        account: String,
        /// What was refused.
        refusal: SharingRefusal,
    },
}

/// How a storage setup ended, the kind `StorageSetup` (§11.6, E5).
pub enum StorageSetupOutcome {
    /// Its entry landed at this slot: slot 1 for a creation, the `Set access`
    /// slot for a reconnect.
    Landed(Slot),
    /// A reconnect had nothing to claim: the applied state already held what
    /// it asked for.
    Satisfied,
    /// The caught-up state refused the entry it claimed, and setup was
    /// undone (§11.6).
    Rejected(OperationRejection),
    /// This device stopped for good before setup ended, so it never will here
    /// (§14.1, §20.8). A connection that the setup had committed stays.
    Stopped(DeviceStop),
    /// The app cancelled it before its point of no return, and what it had
    /// written was undone (§11.6).
    Cancelled,
    /// It was undone before its point of no return, or refused after it
    /// before anything it claimed landed (§11.6).
    Undone(UndoCause),
}

/// An outcome in the type of its operation's kind, as a test's
/// `finish_operation` writes it (E4).
pub enum ListedOutcome {
    Change(ChangeOutcome),
    FreshChange(FreshChangeOutcome),
    Invite(InviteOutcome),
    StorageSetup(StorageSetupOutcome),
}

/// Why sharing a store was refused for good (§13.2).
pub enum SharingRefusal {
    /// The provider won't take the invited address: it names no account the
    /// provider can share with.
    InvalidAddress,
    /// The inviting account's email is unverified.
    EmailUnverified,
    /// The inviting account's team doesn't share outside the team.
    TeamSharingOff,
    /// The inviting account's plan has no sharing.
    PlanWithoutSharing,
    /// The folder holds as many members or pending invitations as the
    /// inviting account allows.
    TooManyMembers,
}

/// Why an operation was undone (§11.6).
pub enum UndoCause {
    /// The app or device stopped before its point of no return, and opening
    /// the store undid it.
    Interrupted,
    /// A step failed, with this error's text; the call that ran it returned
    /// the error itself.
    Failed { error: String },
}

/// Why a device stopped for good (§14.1, §19.3).
pub enum DeviceStop {
    /// The device is not in the store.
    Removed(Removal),
    /// A reset registered another installation in this device's place.
    Replaced,
    /// History shows another copy of this installation using its device id.
    Copied,
    /// Its member's keys were replaced with a pair it doesn't hold.
    MemberKeysReplaced,
}

impl CovenWrite<'_> {
    /// Acknowledges a finished operation's outcome, as a step of this write,
    /// so it leaves `coven_operations` (§11.4). An app row naming the
    /// operation changes in the same write. One still running fails with
    /// `OperationRunning`; one not listed with `OperationUnknown`.
    pub fn acknowledge_operation(&self, operation: OperationId) -> Result<(), DbError>;

    /// Makes an operation's retry or undo due now, from its recorded
    /// progress, as a step of this write (§4, §11.4): its pending record and
    /// retry wait end in the write, with or without storage. It fails with
    /// `NotPending` for an operation that has finished or never existed, and
    /// with `Pending` and the record for one whose record never retries, or
    /// only after an update not installed yet. It can't bypass a provider
    /// cooldown. Once the write commits, a pass runs the operation as soon as
    /// storage is connected.
    pub fn retry_pending_operation(&self, operation: OperationId) -> Result<(), OperationError>;
}

impl CovenHandle {
    /// The same retry, in a write of its own.
    pub async fn retry_pending_operation(&self, operation: OperationId) -> Result<(), OperationError>;

    /// Waits for an operation an app's write journaled to end and returns its
    /// outcome, as `coven_operations` lists it, read as `O`, the outcome type
    /// of its kind; the outcome stays listed until a write acknowledges it.
    /// It waits for storage too: a pass runs the operation once storage is
    /// connected. One not listed fails with `OperationUnknown`, and one whose
    /// outcome `O` doesn't hold fails to read.
    pub async fn operation_outcome<O: types::FromSql + Clone + PartialEq>(&self, operation: OperationId) -> Result<O, SyncError>;

    /// Reloads this device from the latest snapshot, keeping its waiting
    /// writes, as an operation (§19.2). It cannot bypass §5.4's stuck-device rule.
    /// An audience that waits to be raised to this app's schema keeps its rows,
    /// and with no other audience to reload the call ends with `NotFound`.
    /// A reload left unfinished until retention deletes what it selected ends
    /// with `NotFound`; the next call selects afresh (§16.5).
    pub async fn reload_from_snapshot(&self) -> Result<(), OperationError>;

    /// Resets the store from this device's copy, as an admin (§19.4): writes
    /// a snapshot, then announces it and claims the reset slot. Every device,
    /// including this one, reloads from it. Pre-reset writes outside it are
    /// ignored without loss records; queued writes retain their original pasts when claimed.
    pub async fn reset_store(&self) -> Result<(), SyncError>;

    /// Deletes the stored files of devices gone for good (§14.1) that nothing
    /// refers to (§17.10): for every such device this device is responsible
    /// for, ends the uploads it left and deletes the snapshot files of its
    /// that no load can read (§16.6), lists its file folder again, then
    /// deletes each file found that no retained row, write or snapshot
    /// names, once every other device not
    /// gone for good has published a write that read past the listing; later
    /// passes delete the rest as those writes arrive. Safe at any time; a
    /// gone device may keep uploading until its provider access ends. Returns once the listing and
    /// deletions finish, or with the failure that stopped them, which the
    /// RetainFiles operation also records. `SnapshotPending` while this
    /// device's own snapshot is still being published.
    pub async fn clean_up_gone_devices_files(&self) -> Result<(), SyncError>;
}
```

### E7 Moves and uploads

- A row moves to another audience by an ordinary write that changes its
  root's audience column, or points a descendant at a parent in another
  audience ([§15.4](coven.md#154-moving-rows)).
  - The write commits at once on this device. Each moved row gets a new file
    in its new audience for each file it references, over the same stored
    bytes and key, and the write puts the new file's id in the row
    ([§17.2](coven.md#172-files-and-references)). A row naming a file on
    another device only fails the write with `NotThisDevice`.
- Files enter the upload queue as the staging write commits, including with
  no storage connected. That write fixes the path and key, makes the file's
  record on this device only, and the rows reference the file at once.
  Upload completion switches the record to the stored location as a new local
  write, or switches nothing if the record was deleted meanwhile
  ([§17.3](coven.md#173-staging-a-file)). A `FileRef` taken while the file
  uploaded names the same file afterwards. Pinning and caching change no
  file reference.
- A write setting a bound reference waits in the queue, with every later
  write, until its file is stored; the completion then goes out with them in
  one slot ([§17.4](coven.md#174-bound-and-trailing-references)). Bound
  uploads run in a lane of their own, up to the upload limit beside the
  trailing ones, and the pause holds only trailing uploads.
- `set_unmetered_only(true)`, a step of the app's write or a write of its
  own, moves files only on unmetered networks: while the network is metered
  no trailing upload starts, one in flight stops at its next part, keeping
  its session, and pins' downloads wait before their next request to storage
  (E8). Bound uploads, reads and `prepare_device_only` run on. The setting
  persists and is this device's alone, never synced; `coven_network` shows
  it beside the network, and each trailing upload's phase, `UploadWait::Metered`,
  names it ([§17.9](coven.md#179-uploads)).
- Upload attempts open the source again, checking its size, and an
  original's modification time, before transfer, and the first-read hash of
  each plaintext chunk before encryption. A changed user original reports
  `UserFileChanged`; a changed app-provided copy reports `Integrity`. Retries retain the same
  file id, key and chunk hashes, without an encrypted local copy.
- An upload attempt takes one place of the app's `FileBudget` (E1) before it
  opens its source, and holds it until the attempt ends. An attempt waiting for
  a place holds no place, so it never keeps another from coming back, and a
  upload limit of 3 with a budget of 1 runs one attempt at a time
  ([§17.9](coven.md#179-uploads)).

```rust
impl CovenHandle {
    /// Queue, pause setting and provider-confirmed session progress in one
    /// committed database snapshot, available while disconnected, with the
    /// files this device is sending now.
    pub async fn uploads(&self) -> CovenResult<UploadQueue>;

    /// Optional early retry of recoverable uploads; coven retries on its own.
    /// It joins the uploads in progress, covers every queued file that can
    /// retry whatever its delay, and returns once each one's attempt ended.
    /// An attempt that a connection change stops at its next part doesn't
    /// end it: the retry is answered once a later run has tried the upload.
    /// While uploads are paused it tries only bound ones and returns
    /// `Paused`, and while the setting holds trailing uploads on a metered
    /// network it does the same and returns `Metered`. While a
    /// self-replacement pauses writes it does the same and fails with
    /// `MemberKeysChanging` (§12.3, §17.4). Each answer means a trailing
    /// upload it covers was held; covering only bound ones, it returns
    /// `Drained`. What it covers comes from a read of the queue after it
    /// was asked, so a bound upload queued or waiting by then is always
    /// tried, even when asked as a held run ends. While sync is stopped
    /// it tries none and returns `NotSyncing`. Provider cooldowns still hold; failures stay in
    /// pending() (§6.7). Once the upload worker has ended other than with
    /// the store, by a panic or a failure of the handle, no run follows, so
    /// it fails with why, `SyncError::WorkerFailed` for a panic. The run
    /// serving it that fails answers it with that failure, and with
    /// `WorkerFailed` when the failure is a bug, which the sink hears (E15).
    pub async fn retry_uploads_now(&self) -> Result<DrainOutcome, SyncError>;

    /// `CovenWrite::set_uploads_paused`, in a write of its own.
    pub async fn set_uploads_paused(&self, paused: bool) -> CovenResult<()>;

    /// `CovenWrite::set_unmetered_only`, in a write of its own.
    pub async fn set_unmetered_only(&self, unmetered_only: bool) -> CovenResult<()>;

    /// How far each file this process is sending has got, by file: every
    /// one being sent first, then each change as its bytes go, until the
    /// store closes. The files are the ones `coven_sending` lists (E4).
    pub fn subscribe_upload_transfers(&self) -> TransferWatch;
}

impl CovenWrite<'_> {
    /// Pauses trailing uploads, or resumes them, as a step of this write
    /// (§4, §17.9). A paused upload keeps its place, including a provider
    /// upload session in progress, and stops between confirmed parts; the
    /// setting persists. Bound uploads run on, since writes wait for them
    /// (§17.4). A retry asked after the write returns is never answered
    /// from the setting it replaced.
    pub fn set_uploads_paused(&self, paused: bool) -> Result<(), DbError>;

    /// Moves files only on unmetered networks, or on any, as a step of this
    /// write (§4, §17.9). While the network is metered, trailing uploads
    /// start no more and stop between confirmed parts, and pins' downloads
    /// wait before their next request to storage; bound uploads and reads
    /// run on. The setting persists, on this device only. A retry asked
    /// after the write returns is never answered from the setting it
    /// replaced.
    pub fn set_unmetered_only(&self, unmetered_only: bool) -> Result<(), DbError>;
}

/// How far one file's transfer has got: the bytes of its encrypted object
/// handed to the connection or received, out of the object's whole size.
/// Known from the transfer's start; never stored. A part counts from where
/// it starts in the object; a resumed session starts where the provider
/// confirmed it; a download counts the chunks it already had as it copies
/// them in, and the bytes of its requests in flight as they arrive, in
/// whatever order (coven.md §17.8).
pub struct TransferProgress {
    /// The object's bytes moved so far.
    pub bytes_transferred: u64,
    /// The object's whole encrypted size.
    pub bytes_total: u64,
}

/// Hears how far each file in flight has got, and how each one's transfer
/// ended. Changes that arrive faster than the reader reads are heard
/// together: the next read names each file that differs from what the
/// reader last heard, and how each file it heard in flight ended. A file
/// that started and ended between two reads isn't heard at all; one that
/// ended and started again is heard ending, then moving.
pub struct TransferWatch { /* private */ }

impl TransferWatch {
    /// Every file in flight as one `Reset` on the first read; after that,
    /// wait for a file's progress to change and name each file it changed
    /// for. `None` once the store has closed.
    pub async fn next(&mut self) -> Option<Vec<TransferChange>>;
}

/// A change to one file's progress, or every file's.
pub enum TransferChange {
    /// Every file in flight, as a reader first hears them; a file not
    /// listed has nothing in flight.
    Reset(BTreeMap<FileId, TransferProgress>),
    /// The file started, or its progress moved.
    Updated { file: FileId, progress: TransferProgress },
    /// The file's transfer ended, as `end` says.
    Removed { file: FileId, end: TransferEnd },
}

/// How a file's transfer ended, decided in the step that takes the file out
/// of the files in flight, so a reader never hears it gone without how.
/// When two attempts move one file at once, the last to end says it.
pub enum TransferEnd {
    /// Its bytes all moved: an upload stored them, or a download assembled
    /// and checked the file's whole copy, which the write committing its
    /// pin keeps.
    Finished,
    /// It failed, and its failure went where the transfer's failures go:
    /// an upload's pending record, a pin's call.
    Failed,
    /// A hold stopped it before it finished, and nothing failed: a metered
    /// network, for a download also a connection that is coming, and for an
    /// upload also the pause, or a self-replacement pausing writes. It starts
    /// again once the hold ends (§12.3, §17.8, §17.9).
    Held,
    /// Whatever moved its bytes dropped it before it ended, as a pin's
    /// caller does that drops the call.
    Dropped,
}

pub struct UploadQueue {
    pub paused: bool,
    /// Oldest first.
    pub files: Vec<QueuedUpload>,
}

pub struct QueuedUpload {
    /// The file its upload switches to the cloud.
    pub file: FileId,
    /// What the upload is doing, for a bound file and a trailing one alike:
    /// the sync state names bound files only (§19.1), so a trailing file's
    /// wait and failure show here. Whether it is sending is kept in memory
    /// only: a reopened store shows every file waiting. App SQL reads the
    /// same phase from `coven_upload_phases` (E4).
    pub phase: UploadPhase,
    /// Bytes the provider confirmed in the file's resumable session; `None`
    /// while it has none, as a file sent in one request never does.
    pub progress: Option<UploadProgress>,
    pub queued_at: SystemTime,
}

pub enum UploadPhase {
    /// An attempt is sending it now, in one request or in parts.
    Uploading,
    /// Storage holds its bytes; it waits for the rest of its move (§17.3).
    Stored,
    /// Not being sent, for this reason (§17.9).
    Waiting(UploadWait),
    /// Its pending record names a failure only a person clears, or one that
    /// never clears: a file whose original is missing or changed, coven's
    /// copy failing its check, stored bytes lost or refused, a full account.
    /// The record says which.
    Failed(PendingRecord),
}

/// What a queued upload waits for, the first that holds (§17.9).
pub enum UploadWait {
    /// Sync isn't running (`start_sync`, `stop_sync`).
    NotSyncing,
    /// The provider asked every request to wait until then (§6.7).
    CoolingDown { until: SystemTime },
    /// A slot waits for a key or a snapshot, so no transfer goes out until it
    /// comes (§5.4).
    Sync,
    /// The app paused uploads, and the file's reference trails
    /// (`set_uploads_paused`, §17.4).
    Paused,
    /// The network is metered, or may be, since the platform stopped
    /// answering after opening (E5); the app moves files only on unmetered
    /// networks (`set_unmetered_only`, §17.9), and the file's reference
    /// trails.
    Metered,
    /// A self-replacement of this member's keys pauses writes, and the
    /// file's reference trails (§12.3).
    KeysChanging,
    /// Its last attempt failed, and it retries then, or at the person's
    /// retry (§6.7).
    Retrying { at: SystemTime },
    /// Its turn hasn't come.
    Queued,
}

impl UploadWait {
    /// The wait's kind, in snake case, as `coven_upload_phases.wait` holds
    /// it (E4).
    pub fn kind(self) -> &'static str;
}

/// Encrypted bytes confirmed by the provider and persisted in the resumable
/// session. Sending bytes alone does not advance it; a paused upload keeps it.
pub struct UploadProgress {
    pub bytes_confirmed: u64,
    pub bytes_total: u64,
}

/// What `retry_uploads_now` did.
pub enum DrainOutcome {
    /// Every file it covered was attempted; this many were stored. An upload
    /// whose move failed or was cancelled while it was sent stores no file
    /// and doesn't count (§17.3).
    Drained { uploaded: usize },
    QueueEmpty,
    /// Uploads were paused: no trailing upload was tried, and each bound
    /// one it covered was (§17.4).
    Paused,
    /// The network is metered and the app moves files only on unmetered
    /// networks: no trailing upload was tried, and each bound one it covered
    /// was (§17.9).
    Metered,
    /// Sync is stopped: no upload was tried (§17.4).
    NotSyncing,
}
```

Example:

```rust
// The outbox as a live query over coven's views (E4): each queued photo,
// whether it is being sent, and the bytes the provider confirmed.
coven::read!(Outbox, r#"
    SELECT p.title, u.sending, u.bytes_confirmed, u.bytes_total
    FROM coven_uploads AS u JOIN photos AS p ON u.file = p.file
    ORDER BY u.position
"#);
let mut outbox: LiveQuery<Vec<_>, CovenError> = handle
    .subscribe(OutboxParams {})
    .process(|rows: Vec<OutboxRow>| {
        let shown = rows.into_iter().map(|row| {
            (row.title, row.sending, row.bytes_confirmed, row.bytes_total)
        });
        Ok(shown.collect())
    });
loop {
    outbox.changed().await;
    let (outbox_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = outbox.next_blocking();
        (outbox, answer)
    })
    .await
    .unwrap();
    outbox = outbox_next;
    let Some(rows) = answer else { break };
    let rows = rows?;
    show_outbox(&rows);
    if rows.is_empty() {
        break; // every queued photo is stored
    }
}
```

```rust
// Each photo's bar as its bytes go, beside the outbox: the watch keeps
// progress by file, the id the photo's row holds.
let mut bars = BTreeMap::new();
let mut watch = handle.subscribe_upload_transfers();
while let Some(changes) = watch.next().await {
    for change in changes {
        match change {
            TransferChange::Reset(files) => bars = files,
            TransferChange::Updated { file, progress } => { bars.insert(file, progress); }
            TransferChange::Removed { file, .. } => { bars.remove(&file); }
        }
    }
    draw_bars(&bars);
}
```

### E8 Files and the cache

- A *file reference*, `FileRef`, is a file's record as this device read it,
  taken by the file's id, the id a row's file reference column holds
  ([§17.2](coven.md#172-files-and-references)). A file never changes its
  bytes, so a reference taken while the file uploaded reads it from storage
  once it is stored; reads, status and pins use the record as it now stands.
- Coven reads a file from wherever it is: the user's original, coven's own
  copy, the cache, or storage ([§17](coven.md#17-files)). A file on another
  device only can't be read here: reads, downloads and pins fail with
  `FileReadError::DeviceOnly`, and its status is `DeviceOnly`. A read of a
  file on this device only never fails with `DeviceOnly`, since this device
  keeps the file's bytes while its record keeps the file here
  ([§17.11](coven.md#1711-what-a-device-keeps-about-files)). A pin of such a
  file does fail with `DeviceOnly`, since a pin keeps only stored bytes
  ([§17.8](coven.md#178-cache-and-pinning)). A file a bound
  reference names reaches other devices already stored, with the row naming
  it, so only its uploader sees it on one device only
  ([§17.4](coven.md#174-bound-and-trailing-references)).
- A device caches a file when it reads it; nothing downloads a file because
  its record arrived. Pinning keeps a stored file whole on the device
  ([§17.8](coven.md#178-cache-and-pinning)): `prepare_pin` downloads, and a
  write's `pin` step keeps what it prepared. While a prepare downloads a file,
  `coven_downloading` lists it (E4).
- `prepare_device_only` brings cloud files back to this device, into a folder
  the person picks, reporting each file's bytes and the call's as they
  download, and a write's `make_device_only` step switches them all to
  device-only here ([§17.3](coven.md#173-staging-a-file)). The app reads
  `coven_device_only_downloading` and `coven_device_only_placed` in a live
  query to show each file's state, and takes byte progress from the call.
  A copy leaves the placed view when the switch commits or its reservation
  ends. A failure or a cancel before the switch removes everything the call made.
- On the computer that keeps the store, each stored file is there already, as the
  person's original or in the storage folder
  ([§20.3](coven.md#203-where-a-store-lives)). Reads and status use those, with
  no connection and no cache, and `coven_file_reads` gives the files as
  `stored_here`. `prepare_pin`, `pin`, `prepare_device_only` and `move_to_cloud`
  (E3) fail with `DbError::StoredHere`. `original_problems` lists the person's
  originals that are missing, changed or unreadable.

Ana pins an album and one song cannot be downloaded. The song's reason is in
`pending()`; pin progress still counts the files and bytes kept. There is no
competing failure state in that progress. While the album's other songs
download, `coven_downloading` names the ones in flight, and the download watch
how far each has got: a song's bytes count only once it is kept whole, so pin
progress alone would sit still until then. As each download ends, the watch
says how. The song that can't be downloaded ends `Failed`, so an app that
counts a song whole once its download ends `Finished` never counts it.
Without this, the app would see only that the song left `coven_downloading`,
as a song whose whole copy waits for the pin's write does too.

```rust
/// Plaintext bytes in a full file, write-part or snapshot chunk: 64 KiB.
/// Re-exported from coven-format so app buffers use the same chunk size.
pub const CHUNK_SIZE: usize = 64 * 1024;

/// Stored files ready to be kept whole in one write (§17.8, E8): each
/// file's whole copy, written and checked under a recorded name, or a
/// checked whole copy already kept. It holds nothing close waits for:
/// committed by no write, its copies are removed by the next write or open.
pub struct PreparedPin { /* private fields */ }

impl CovenWrite<'_> {
    /// Keeps a prepared pin's files whole on this device regardless of the
    /// cache budget, which their bytes don't count toward, as a step of this
    /// write (§4, §17.8): each whole copy
    /// becomes the file's pinned cache entry, and each copy already kept
    /// stays. A pin prepared in another open store, or in this one before
    /// it closed, fails with `PreparedElsewhere`; a file whose record left
    /// its stored bytes since with `NoLongerStored`, keeping nothing; and a
    /// copy already kept that the app evicted or unpinned since, or a download
    /// the app's unpin ended, with `PinChanged`, which preparing again
    /// downloads.
    pub fn pin(&self, prepared: PreparedPin) -> Result<(), DbError>;

    /// Stops keeping files and removes their copies from this device, as a
    /// step of this write (§4, §17.8): every cache entry of each file's
    /// bytes, the pinned whole copy and any chunks or header, and the
    /// partial download a pin left, go in the write, and the bytes go once
    /// it has committed. Nothing else is evicted, whatever room the budget
    /// has. A later read downloads the file again. A file on one device
    /// only, or one this device has no record of, has nothing to remove. A file kept here whose pin coven has not yet made has its
    /// pin request ended too: `coven_pin_requests` loses it in this write,
    /// and coven never makes that pin.
    pub fn unpin(&self, files: &[FileId]) -> Result<(), DbError>;

    /// Removes a stored file's copies from the cache, pinned or not, as a
    /// step of this write (§4, §17.8); the bytes go once it has committed.
    /// Never touches a file waiting to upload, or storage; a later read
    /// downloads it again. A file on one device only, or one this device
    /// has no record of, has none.
    pub fn evict_file(&self, file: FileId) -> Result<(), DbError>;

    /// Clears a declared namespace's cache, as a step of this write (§4,
    /// §17.8): every unpinned file and chunk of the namespace goes. Pinned
    /// copies and the partial downloads pins left stay, and so does every
    /// other namespace. The bytes go once the write has committed. An
    /// undeclared namespace fails with `UndeclaredNamespace`.
    pub fn clear_cache(&self, namespace: &str) -> Result<(), DbError>;

    /// Sets a declared namespace's cache budget, in bytes, as a step of this
    /// write (§4, §17.8), and evicts its unpinned files and chunks, least
    /// recently read first, until the unpinned ones are within it; pinned
    /// bytes don't count toward it. The evicted bytes go once the write
    /// has committed. An undeclared namespace fails with
    /// `UndeclaredNamespace`, and a budget over `i64::MAX` bytes, larger than
    /// the largest integer SQLite stores, with `TooLarge`.
    pub fn set_cache_budget(&self, namespace: &str, max_bytes: u64) -> Result<(), DbError>;
}

/// Progress while keeping files whole on this device (§17.8, E8).
pub struct PinProgress {
    /// Files whose bytes have all been kept.
    pub files_completed: u64,
    /// Files requested, including those already present.
    pub files_total: u64,
    /// Verified bytes present in the committed cache for the requested files.
    pub bytes_cached: u64,
    /// Total plaintext size of the requested files, including cached bytes.
    pub bytes_total: u64,
}

impl CovenHandle {
    /// The file a row references, by the id the row holds: its size,
    /// namespace, audience and place, read in one committed state. An id this
    /// device has no record of returns `DbError::FileAbsent`; a malformed
    /// record returns `DbError::DamagedDatabase`.
    pub async fn file_ref(&self, file: FileId) -> Result<FileRef, DbError>;

    /// The file's status as its record now stands (§17.6): one this device
    /// uploads is judged locally, and one on a device only with no upload,
    /// this one or another, from its record, both with no storage request; a
    /// stored one by reading its fixed path's metadata, on the computer that
    /// keeps the store from the storage folder. Network failures and denied access are errors,
    /// not Missing; an object at the fixed path of any size but the file's
    /// complete one is `Integrity`.
    pub async fn file_status(&self, file: &FileRef) -> Result<FileStatus, FileReadError>;

    /// Reads a whole file, in one place of `lease` (E1). A stored file is
    /// checked against its content hash. Bytes not cached wait for a storage
    /// connection that is coming, and fail with `NoStorage` when none is
    /// (§17.7).
    pub async fn read_file(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<Vec<u8>, FileReadError>;

    /// Opens a file for reading ranges (§17.7), as its record stands when it
    /// opens; keep the stream for as long as the file is read. The stream holds
    /// one place of `lease` from its open until it drops, whether its bytes
    /// come from the original, coven's copy, the cache or storage (E1). A file
    /// on this device only reads from its bytes here, uploading or not; a file
    /// only on another device fails with `FileReadError::DeviceOnly`. Its
    /// shared store lock prevents deletion until it and its I/O finish.
    pub async fn open_file_stream(
        &self,
        file: &FileRef,
        lease: &FileLease,
    ) -> Result<FileStream, FileReadError>;

    /// The path, size and modification time coven recorded for a file's
    /// user original on this device, or `None` when it has none. On the
    /// computer that keeps the store a reset and a restore in place drop what
    /// was recorded, and the file still reads from its original (§20.3).
    pub async fn user_file(&self, file: FileId) -> Result<Option<UserFile>, DbError>;

    /// The person's originals that this computer, which keeps the store, can't
    /// serve, by path (§20.3): what opening, requests and reads found since
    /// the store opened. Empty on another device. Checks nothing now.
    pub async fn original_problems(&self) -> Result<Vec<UnavailableOriginal>, DbError>;

    /// Checks each original on that list again, its size and modification time
    /// and the chunks that failed, and returns the list as it then stands.
    /// Takes places of the app's `FileBudget` (E1), one at a time.
    pub async fn check_originals(&self) -> Result<Vec<UnavailableOriginal>, DbError>;

    /// A watch on that list: `changed` returns once the list differs from when
    /// the watch was made or last returned, and `false` once the store closes.
    pub fn watch_original_problems(&self) -> OriginalProblemWatch;

    /// Downloads cloud files to the paths named under `folder`, for a write
    /// to switch them all to device-only on this device with
    /// `CovenWrite::make_device_only`, each copy becoming the original this
    /// device records (§17.3). Each download checks the content hash, and
    /// each copy is written under a temporary name in its final folder and
    /// renamed once synced. The member must be in each file's audience and
    /// may change every row referencing it (`NotInCircle` for a member who
    /// left the file's circle, `NotOwner`, `NotAdmin`); a file of a circle the member was
    /// never in has no record here (`FileAbsent`). Only cloud files of user
    /// namespaces qualify (`NotInCloud`, `NamespaceKind`). Each name is
    /// written as one rule, the same on every platform, makes it valid on
    /// any volume. A path through a symbolic link below the folder, where
    /// something is already, or naming what another path of the call names
    /// once written, case and Unicode form aside, is refused before anything
    /// downloads. `on_progress` is called on this task with each file's
    /// download, at most a few times a second (`DeviceOnlyStep`). Until it
    /// returns, `cancel` stops the call; a failure, a panic in a download
    /// among them, or a cancel removes every copy and folder it made before
    /// it returns. A dropped call stops waiting at once; a step already
    /// under way, making a folder, creating a copy, writing its bytes or
    /// renaming it to its path, finishes with its record, and closing the
    /// store waits for it. The store's next write after it removes what the
    /// call made. The call waits once for one place of the app's `FileBudget`
    /// (E1), before it reads or makes anything, and reads each file in it in
    /// turn; its copies' writers are outside the budget.
    pub async fn prepare_device_only(
        &self,
        folder: &Path,
        files: Vec<(FileId, RelativePath)>,
        cancel: &watch::Receiver<bool>,
        on_progress: impl Fn(Progress<DeviceOnlyStep>),
    ) -> Result<PreparedDeviceOnly, DeviceOnlyError>;

    /// `prepare_device_only`, then `CovenWrite::make_device_only` in a write
    /// of its own. A write that fails removes the copies.
    pub async fn make_device_only(
        &self,
        folder: &Path,
        files: Vec<(FileId, RelativePath)>,
        cancel: &watch::Receiver<bool>,
        on_progress: impl Fn(Progress<DeviceOnlyStep>),
    ) -> Result<(), DeviceOnlyError>;

    /// Prepares keeping stored files whole on this device regardless of the
    /// cache budget, which pinned bytes don't count toward (§17.8): downloads what each lacks, up to the download
    /// limit at once, into a whole copy checked against its content hash,
    /// or notes a checked whole copy already kept, and pins nothing. A write
    /// keeps them with `CovenWrite::pin`. A file only on one device, this
    /// one included while it uploads, is refused with
    /// `FileReadError::DeviceOnly`, and one whose record goes, or leaves its
    /// stored bytes, while it downloads keeps nothing. A failed download is
    /// the stored bytes' pending record; one that succeeds clears it. The
    /// bytes of each download in flight are on
    /// subscribe_download_transfers(). A file staged or moved to be kept
    /// here needs no call: the write switching it to the cloud pins it, and
    /// coven makes that pin itself. While the network is metered and the
    /// app moves files only on unmetered networks (E7), it waits before each
    /// request to storage until that ends; dropping it cancels. While a
    /// storage connection is coming it waits for it too, before it asks for
    /// bytes, and fails with `NoStorage` when the attempt ends without one
    /// (§17.7). A prepare
    /// that stops, dropped or ended by a crash, keeps the bytes it
    /// downloaded of each file, apart from the cache, and the next prepare
    /// of the file continues from them; the app's unpin of the file ends
    /// them, and a prepare it ends fails with `PinChanged`.
    pub async fn prepare_pin(&self, files: &[FileRef]) -> Result<PreparedPin, FileReadError>;

    /// `prepare_pin`, then `CovenWrite::pin` in a write of its own.
    pub async fn pin(&self, files: &[FileRef]) -> Result<(), FileReadError>;

    /// Verified cache coverage for these fixed references, in one snapshot.
    pub async fn pin_progress(&self, files: Vec<FileRef>) -> CovenResult<PinProgress>;

    /// The same pre-built cache query with the same fixed references.
    pub fn subscribe_pin_progress(&self, files: Vec<FileRef>) -> LiveQuery<PinProgress>;

    /// How far each file this process is downloading to keep whole has got,
    /// by file, for a pin: every one being downloaded first,
    /// then each change as its bytes arrive, until the store closes. The
    /// files are the ones `coven_downloading` lists (E4); the watch is the
    /// one E7 describes.
    pub fn subscribe_download_transfers(&self) -> TransferWatch;

    /// `CovenWrite::unpin`, in a write of its own.
    pub async fn unpin(&self, files: &[FileId]) -> CovenResult<()>;

    /// Whether each file is pinned, one answer per file in order, or `None`
    /// for a file this device has no record of. The answer is whether
    /// `coven_pins` lists it (E4).
    pub async fn files_pinned(&self, files: &[FileId]) -> CovenResult<Vec<Option<bool>>>;

    /// The same internal query, live. To watch different files, drop this
    /// query and subscribe with the new files; there is no separate
    /// pin-query type.
    pub fn subscribe_files_pinned(&self, files: &[FileId]) -> LiveQuery<Vec<Option<bool>>>;

    /// `CovenWrite::evict_file`, in a write of its own.
    pub async fn evict_file(&self, file: FileId) -> CovenResult<()>;

    /// `CovenWrite::clear_cache`, in a write of its own.
    pub async fn clear_cache(&self, namespace: &str) -> CovenResult<()>;

    /// `CovenWrite::set_cache_budget`, in a write of its own.
    pub async fn set_cache_budget(&self, namespace: &str, max_bytes: u64) -> CovenResult<()>;
    /// A declared namespace's cache budget, in bytes; each evicts on its own.
    pub async fn get_cache_budget(&self, namespace: &str) -> Result<u64, DbError>;

    /// What the store keeps on this device (§17.8, §19.3), from one read of
    /// coven's tables: each declared namespace's budget and counters, the
    /// partial downloads, the store's own files and the archives resets
    /// kept. A failed read is the call's error.
    pub async fn local_bytes(&self) -> CovenResult<LocalBytes>;

    /// The same read as a live query: it runs again after each write that
    /// changes a row it reads, such as a declared namespace's counters or budget, a
    /// partial download, a database file's size after a checkpoint, a copy
    /// kept or released, a captured body, the storage folder on the computer that
    /// keeps the store, a rebuild's store or an archive. Reading a cached
    /// file updates when coven last read it, and the query does not run
    /// again for that.
    pub fn subscribe_local_bytes(&self) -> LiveQuery<LocalBytes, CovenError>;
}

/// A person's original that the computer keeping the store can't serve (§20.3).
pub struct UnavailableOriginal {
    /// Where the original was when it was staged.
    pub path: PathBuf,
    /// What is wrong with it.
    pub problem: OriginalProblem,
    /// This device's files over it: none when only other devices' records, as
    /// of a circle this computer isn't in, name its object.
    pub files: Vec<FileId>,
}

/// What is wrong with an original that an object is made from (§17.6, §20.3).
pub enum OriginalProblem {
    /// No file is at its path, as with a drive that is unplugged.
    Missing,
    /// Its size, its modification time or a chunk's bytes differ from what its
    /// staging recorded.
    Changed,
    /// The operating system refuses coven the file.
    PermissionDenied,
    /// The disk failed in another way.
    Unreadable,
}

/// Tells when the list of unavailable originals changes.
pub struct OriginalProblemWatch { /* private fields */ }

impl OriginalProblemWatch {
    pub async fn changed(&mut self) -> bool;
}

/// What a store keeps on this device, in bytes on disk (§17.8, §19.3).
pub struct LocalBytes {
    /// Each declared namespace's cache, in declaration order.
    pub namespaces: Vec<NamespaceBytes>,
    /// Partial downloads pins left, kept apart from the cache.
    pub pinning: u64,
    /// The store's own files: its database files as their last checkpoints
    /// left them, coven's copies of app files, the snapshot and floor bodies
    /// this device captured to upload, the storage folder of a store that this
    /// computer keeps, and a rebuild's store while one runs; the sum of
    /// `coven_library_bytes`.
    pub library: u64,
    /// The total size of the archives that resets kept, while there is one.
    pub before_reset: Option<u64>,
}

/// One namespace's cache.
pub struct NamespaceBytes {
    /// The namespace as declared.
    pub namespace: String,
    /// Its budget, declared or since set.
    pub budget: u64,
    /// Chunks and headers: what counts toward the budget.
    pub cached: u64,
    /// Pinned whole copies.
    pub pinned: u64,
}

impl FileRef {
    /// The file's id, which rows hold.
    pub fn id(&self) -> FileId;
    /// The file's size in bytes.
    pub fn size(&self) -> u64;
    /// Its namespace, which fixes its kind.
    pub fn namespace(&self) -> &str;
    /// The audience its record is in, whose encrypted writes carry its key.
    pub fn audience(&self) -> Audience;
    /// Where it is: stored, or on one device only.
    pub fn place(&self) -> FilePlace<'_>;
}

/// Where a file is (§17.2): in storage, or only on one device.
pub enum FilePlace<'a> {
    /// Stored at its location, with its content hash.
    Cloud { location: &'a FileLocation, uploader: DeviceId, content_hash: &'a ContentHash },
    /// Only on one device, which may be this one: while a file uploads, it
    /// is on its uploader only.
    DeviceOnly { device: DeviceId },
}

/// A path below a folder the person picked, as the names the app gives,
/// outermost first: an album's name, then a track's. Each name is one name
/// on every platform, whatever it holds, `/` and `\` included. Coven writes
/// each through one rule that makes it valid on any volume (§17.3), so
/// joined to the folder the path stays inside it. Shown, its names are
/// joined by `/`.
pub struct RelativePath(/* private */);

impl RelativePath {
    pub fn new<S: Into<String>>(names: impl IntoIterator<Item = S>) -> Result<Self, RelativePathError>;
    /// Its names as the app gave them, outermost first.
    pub fn names(&self) -> impl Iterator<Item = &str>;
    /// The path coven writes for it below a folder: each name made valid by
    /// the one rule (§17.3), joined by the platform's separator, for a file
    /// the app writes itself under a name it stores.
    pub fn local_path(&self) -> PathBuf;
}

pub enum RelativePathError {
    /// The path has no names, or a name is empty.
    Empty,
}

/// Why a copy can't go where the app named it (§17.3).
pub enum CopyPathError {
    /// The folder isn't an absolute path to a folder, or a path below it
    /// passes through something that isn't a folder.
    NotAFolder(PathBuf),
    /// A path below the folder passes through a symbolic link.
    Link(PathBuf),
    /// Something is at a file's path already.
    Exists(PathBuf),
    /// Two paths of the call are one path once each name is made valid
    /// (§17.3), or differ only in case or Unicode form, which the default
    /// macOS and Windows volumes hold as one name; refused on every volume.
    /// Each is the path as the app named it, up to the name that clashes.
    Clash { path: RelativePath, other: RelativePath },
    /// The folder's path isn't valid Unicode.
    NotUnicode(PathBuf),
    /// Inspecting a path failed.
    File(FileError),
    /// Inspecting the paths panicked on the blocking pool: a bug (E15).
    Bug(Bug),
}

/// Cloud files downloaded to copies in the person's folder, ready for one
/// write to make them device-only here (§17.3, E8). It holds nothing close
/// waits for. Committed by no write, its copies go with the store's next
/// write or open once it drops.
pub struct PreparedDeviceOnly { /* private fields */ }

impl PreparedDeviceOnly {
    /// Removes the copies, and the folders made for them, now. A failed
    /// removal keeps its record, and the next open removes it.
    pub async fn abandon(self) -> Result<(), DbError>;
}

/// A step of preparing files to be made device-only (§17.3), which a host
/// draws a bar for: one step for each file downloaded, in order. Done and
/// total count the file's bytes; done plus `before`, out of `all`, is how
/// far the whole call has come.
pub enum DeviceOnlyStep {
    /// Downloading one file to its copy.
    Downloading { file: FileId, before: u64, all: u64 },
}

impl CovenWrite<'_> {
    /// Makes a prepared call's files device-only on this device, each
    /// switched to its copy, which becomes the original this device records,
    /// as a step of this write (§4, §17.3). Each must still be one this
    /// device may make device-only, and still stored where its copy came
    /// from (`NotInCloud`); copies prepared in another open store, or in
    /// this one before it closed, fail with `PreparedElsewhere`. A write
    /// that also removes such a file's last reference fails with
    /// `DeviceOnlyUnreferenced`. A write that fails removes the copies.
    pub fn make_device_only(&self, prepared: PreparedDeviceOnly) -> Result<(), DbError>;
}

/// Why no file of a call was made device-only (§17.3). Whatever the call
/// made is removed before it returns, or, if that failed too, at the next
/// open.
pub enum DeviceOnlyError {
    /// The call names one file twice.
    RepeatedFile { file: FileId },
    /// A copy can't go where the app named it.
    Path(CopyPathError),
    /// This device may not make a file device-only, or the write failed:
    /// `FileAbsent`, `NotInCloud`, `NamespaceKind`, `NotInCircle`,
    /// `NotOwner`, `NotAdmin`, `CopyPathTaken`, or the database failing.
    Database(DbError),
    /// Downloading a file failed.
    Download { file: FileId, error: FileReadError },
    /// Writing a folder or a copy failed.
    Disk(FileError),
    /// The app cancelled the call before its files switched.
    Cancelled,
    /// Removing what the call made failed too; the next open removes it.
    Cleanup { error: Box<DeviceOnlyError>, cleanup: DbError },
    /// The call's work panicked: a bug (E15).
    Bug(Bug),
}

/// A stored file's fixed location: the uploader and the stored object's id,
/// with the file's key, which diagnostics never show.
pub struct FileLocation { /* private fields */ }

impl FileLocation {
    /// The device that uploaded the bytes, which owns deleting them.
    pub fn uploader(&self) -> DeviceId;
    /// The stored object's id, the last part of its path.
    pub fn object(&self) -> ObjectId;
}

/// Current availability; never persisted in the file's record (§17.6).
pub enum FileStatus {
    /// Storage holds the complete file at its fixed path.
    Available,
    /// This device is uploading it; until then it is on this device only.
    Uploading,
    /// It is on one device only, with no upload: another device, which may
    /// be gone, and then nothing here can read it, or this one, which reads
    /// it from its bytes here. Nothing waits for it.
    DeviceOnly { device: DeviceId },
    /// Unreadable from storage, with the reason.
    Missing { device: DeviceId, reason: FileMissingReason },
}

pub enum FileMissingReason {
    /// Storage confirms nothing at the path a file's record names: the
    /// provider lost it. Nothing brings it back on its own; the app can stage
    /// it again.
    Lost,
    /// A file this device uploads, on it only until then, whose source
    /// failed: its original is missing, or coven's copy fails its check; its
    /// upload retries (§17.3, §17.9). A changed original fails its move.
    Source(FileSourceFailure),
    /// The computer that keeps the store has the file as its person's
    /// original, and can't read it now (§20.3). The file is available again
    /// once the original is back as it was.
    Original(OriginalProblem),
}

impl<M: FilesMode> FileStream<M> {
    /// The file's whole size in bytes.
    pub fn plaintext_size(&self) -> u64;

    /// Reads `len` bytes at `offset`. A range past the end is an error, never
    /// a short read.
    pub async fn read_at(&self, offset: u64, len: u64) -> Result<Vec<u8>, FileReadError>;

    /// `read_at`, telling `progress` how many of the range's bytes are here
    /// each time that grows while the read fetches from storage. A read the
    /// cache or this device's copy serves alone tells it nothing (§17.7).
    pub async fn read_at_reporting(
        &self,
        offset: u64,
        len: u64,
        progress: &ReadProgress,
    ) -> Result<Vec<u8>, FileReadError>;

    /// The same range as bounded plaintext buffers, without allocating its
    /// whole length. Authentication precedes each yielded buffer; a complete
    /// sequential read of a stored file checks the record's content hash
    /// before the final buffer. A file this device uploads is read as it is
    /// on disk (§17.7).
    pub fn read_range(
        &self,
        offset: u64,
        len: u64,
    ) -> Result<FileRangeStream<'_, M>, FileReadError>;
}

/// Where a read tells how many of its range's bytes are here.
pub struct ReadProgress { /* private */ }

impl ReadProgress {
    /// Tell `report` each new count of the range's bytes in hand.
    pub fn new(report: impl Fn(u64) + Send + Sync + 'static) -> Self;
}

/// A borrowed stream of bounded authenticated plaintext buffers.
pub struct FileRangeStream<'a, M: FilesMode = Writer> { /* private */ }

impl<M: FilesMode> FileRangeStream<'_, M> {
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, FileReadError>;
}

pub enum FileReadError {
    /// This file uses a newer coven format (Appendix C.2).
    UpdateRequired(RequiredUpdate),
    /// Remote status or uncached bytes were requested with no storage connected
    /// and none coming: sync is stopped or no storage is set up (§17.7). A
    /// request made while a connection attempt runs waits for it instead; the
    /// store closing ends the wait with `DbError::StoreClosed`.
    NoStorage,
    /// Storage confirms nothing at the path the file's record names: the
    /// provider lost it (§17.6). Its pending reason is `FileUnavailable(Lost)`.
    Missing { id: String, device: DeviceId },
    /// The file is its person's original on the computer that keeps the store,
    /// and that computer can't read it now (§20.3): `device` staged it. Its
    /// pending reason is `FileUnavailable(Original)`.
    OriginalUnavailable { id: String, device: DeviceId, problem: OriginalProblem },
    /// The file is only on one device, and nothing waits for it (§17.2). A
    /// read, a download of `prepare_device_only` among them, returns it only
    /// for a file on another device, since this device keeps the bytes of
    /// each file whose record keeps it here (§17.7, §17.11). A pin returns it
    /// for a file on any one device, this one included while the file
    /// uploads, since a pin keeps only stored bytes (§17.8).
    DeviceOnly { file: FileId, device: DeviceId },
    /// A user-provided file is gone from its recorded path.
    UserFileMissing { id: String, path: PathBuf },
    /// A user-provided file's size, modification time or checked content no
    /// longer matches what coven recorded.
    UserFileChanged { id: String, path: PathBuf },
    /// A chunk, a copy on this device, or the object at the fixed path failed
    /// its check; a stored object of the wrong size is damage, not absence (§17.6).
    /// `cause` is the authentication failure when a chunk didn't open; a size,
    /// layout or hash disagreement has none.
    Integrity { id: String, cause: Option<Arc<CryptoError>> },
    /// The range lies outside the file.
    RangeOutOfBounds { id: String, offset: u64, end: u64, size: u64 },
    /// Storage failed, including Network when required chunks aren't cached.
    Storage(StorageError),
    /// The database failed, with its cause.
    Database(DbError),
    /// The disk failed, with its cause.
    Disk(FileError),
    /// The store cannot be retained while opening its file.
    Lock(StoreLockError),
    /// Recording what a read or an upload settled failed in sync's own work,
    /// as a retry wait the clock can't hold, keeping its cause; a failed read
    /// whose failure couldn't be recorded keeps both (§17.9).
    Sync(Box<SyncError>),
    /// The read's work panicked: a bug (E15). A record of it fails as
    /// `LocalFailure::Bug`.
    Bug(Bug),
}
```

Making an album local again, into the folder the person picked:

```rust
let (_stop, cancel) = watch::channel(false);
let files = tracks
    .iter()
    .map(|track| Ok((track.file, RelativePath::new([album.as_str(), track.name.as_str()])?)))
    .collect::<Result<Vec<_>, RelativePathError>>()?;
let prepared = match handle
    .prepare_device_only(&music_folder, files, &cancel, |progress| show_bar(&album, progress))
    .await
{
    Ok(prepared) => prepared,
    Err(DeviceOnlyError::Path(CopyPathError::Exists(path))) => return ask_to_move(&path),
    Err(error) => return Err(error.into()),
};
let local = album.id.clone();
handle
    .write(move |sql| {
        sql.make_device_only(prepared)?;
        sql.execute("UPDATE albums SET local_here = 1 WHERE id = ?1", [&local])?;
        Ok::<_, CovenError>(())
    })
    .await?;
```

Example:

```rust
let recording = handle.file_ref(file).await?;
let lease = budget.lease(1).await?;
let stream = handle.open_file_stream(&recording, &lease).await?;

// A voice memo: read its header, then seek to where listening resumes.
let header = stream.read_at(0, 64 * 1024).await?;
let resume_at = position_for(&header, saved_seconds);
match stream.read_at(resume_at, 256 * 1024).await {
    Ok(bytes) => play(bytes),
    Err(FileReadError::Storage(error)) if error.failure() == StorageFailure::Network => show_not_downloaded(),
    Err(error) => return Err(error.into()),
}
```

### E9 Members and devices

- Only admins rename the store, add and remove members, and change roles. Each
  member removes their own devices, and admins any device
  ([§10](coven.md#10-members-roles-and-devices)).
- The handle reads the current store name from its committed database state;
  `subscribe_store_name` publishes that query after commits (E4). Before
  storage is set up, this is the name chosen at local creation. No directory
  setting retains a second name that a rename could leave behind.
- Administrative changes are steps of an app's write, checked against the
  slots this device has applied and journaled offline too; a pass catches up,
  validates them again and claims their slots (§11.1, E6). Each handle call
  below is the same step in a write of its own.
- A member records their own new storage access; an admin may also record an
  S3 replacement for another member. Authority uses the author's role in the
  state immediately preceding its slot.
  To replace their S3 key, the person makes a new one in the provider's
  console (§14.3): `use_access_key` checks it with storage, installs it on
  one device and records it, and returns the key id the record named
  before, for the app to tell the person to delete. Each of the member's
  other devices needs the new key from the person, through `use_access_key`
  too.
- A member can replace their own signing/sealing pair; any admin can publish
  a prepared pair for an existing member with `replace_member_keys_for`.
  Replacement invites provide approval/bootstrap (E10), subject to provider
  access. The expected old binding must still be current at the claim; an
  earlier replacement or removal fails the call and undoes its artifacts.
  Replacing again needs a new call. Both keys must be fresh.

- An admin sends a member's new sealing key only the keys it holds. Each other
  member's device sends the older keys it holds, to every current member
  whose sealing key lacks a copy, in a pass of its own, as the operation
  `SendKeyCopy` (§12.1).

- Replacement preserves the id, role, circle memberships and device ids.
  Historical public bindings remain available for signature checks. Old
  sealing credentials expose their audience keys (§12.2); storage access is
  a separate operation. Neither a restore code nor a key copy proves approval.
- Removing a member publishes one entry. Applying entries is the single path
  that records provider access work.
- The pending list describes unresolved access work, on the owner's devices
  only: no other device records it, since it could neither do the work nor
  see it done. Each owner's device serializes grant and revoke requests, and performs the opposite
  request when a later slot changes the required access (§20.9, §14.2). Pending and failed work
  appears in `pending()`, with the operation id for retry. Derived provider work cannot be discarded
  while its current intention remains unmet: disappearance from this list must not hide a retained
  grant. A later slot can replace or remove an account-sharing intention.
- A superseded or removed member's S3 key, and an ended invite's, leave no
  record: coven forgets them, and the person deletes them in the provider's
  console (§14.3).
- Removing an account can leave access through a parent, a grant reaching other
  accounts, an unidentified recipient, or the owner. `PendingReason::AccessRemains`
  retains these grants and their reasons for the app to present to the owner;
  a waiting call receives that record as `SyncError::Pending`. Each account
  whose grants remain is its own `RevokeAccess` record, so a member whose
  recorded accounts kept grants lists every such account.
  The revocation remains in `pending()` until a retry confirms the owner
  removed those grants, or later slots no longer require that revocation.
  This also preserves the result when no app call is waiting, including a
  revocation initiated by applying another device's removal.

```rust
impl CovenHandle {
    /// The current name from this device's committed state (§10).
    pub async fn store_name(&self) -> CovenResult<String>;

    /// The same internal query, live (E4).
    pub fn subscribe_store_name(&self) -> LiveQuery<String>;

    /// Renames the store, in a write of its own (`CovenWrite::rename_store`).
    pub async fn rename_store(&self, name: &str) -> Result<Option<OperationId>, SyncError>;

    /// The members and their devices at this device's applied slot, in
    /// member-id order, each member's devices in device-id order.
    pub async fn members(&self) -> CovenResult<Vec<MemberInfo>>;

    /// The same internal query, live (E4).
    pub fn subscribe_members(&self) -> LiveQuery<Vec<MemberInfo>>;

    /// Replaces this member's pair and returns its restore code (§10, §12.3).
    /// Refuses app writes with MemberKeysChanging while confirming writes
    /// made under the old binding, then keeps the candidate before claiming its copies
    /// and binding. Success follows the claimed binding, custody and synced-code
    /// refresh. Failure retains both pairs and progress; other devices holding
    /// the old pair report MemberKeysReplaced.
    pub async fn replace_member_keys(&self) -> Result<SecretText, SyncError>;

    /// Publishes a prepared public pair for another member, in a write of its
    /// own (`CovenWrite::replace_member_keys_for`).
    pub async fn replace_member_keys_for(
        &self,
        member: &MemberId,
        keys: MemberPublicKeys,
    ) -> Result<Option<OperationId>, SyncError>;

    /// On S3: this device connects with a key the person made in the
    /// provider's console (§20.10, §14.3), whatever the reason: a
    /// replacement, or a key that stopped being accepted. The call first
    /// checks the key with storage (§20.8): on a connection of its own to
    /// the recorded location, signed with the key, it reads the location
    /// marker and runs the provider check, with a minute of its own for
    /// rate limits, while sync goes on with the old key. A key storage
    /// refuses, or one that can't write, fails the check with `Check`, and
    /// nothing changes. `cancel` stops the check after its step in flight,
    /// deleting its test object, and the call fails `Cancelled`; once the
    /// check passed, the call ignores it and runs to its end, unless the store
    /// closes.
    /// Then the call journals the admin entry that sets this member's
    /// access record to the key (§10), takes the key in custody and the
    /// connection, and claims the entry through the checked connection;
    /// when the record already names the key, nothing is journaled. Without
    /// a connection, the checked one becomes the store's. The member
    /// identity, location and restore code do not change. The person keeps
    /// the key for their other devices, calls this on each, and deletes
    /// the old key, which the result names, in the provider's console;
    /// coven forgets it (§14.3). Uploads and kept pins that the refused key
    /// left waiting try again once the key is taken (§17.9).
    /// The entry is journaled before the key is taken, and runs only while
    /// the connection holds the key: a device killed in between ends the
    /// entry without claiming, and keeps the old key and record. A failure
    /// before the key is taken changes nothing: a call that fails taking the
    /// key ends the entry it journaled. Once the key is taken, a claim storage
    /// fails or leaves uncertain returns `Ok`: the entry stays journaled
    /// with the failure in its pending record, and passes retry it. Any
    /// other failure still fails the call with the key taken: the caught-up
    /// history refusing the entry, which it does only once this member or
    /// device is removed (`Sync(Rejected)`, or `Sync(Removed)` when the
    /// removal applies as the call reads forward), and a failure of this
    /// device's database, a bug or a shutdown. Calling again with
    /// the same key runs that entry at once, without waiting out its retry
    /// wait. Another key's entry whose claim is uncertain or refused never
    /// blocks the call: once the key is taken, the call runs that entry at
    /// once through the new key's connection, and it lands or ends without
    /// claiming. An invalidated operation settles any uncertain claim before
    /// undo (§11). Once this member's removal applies, returns
    /// `Sync(Removed)` and saves nothing: the key would return to the saved
    /// entries the removal emptied (§14.1). A device without store keys scans
    /// for them before it journals the entry, and when the scan finds that
    /// this member was removed, returns `Sync(Removed)` and saves nothing too
    /// (§13.1).
    pub async fn use_access_key(
        &self,
        access_key_id: String,
        secret_access_key: SecretText,
        cancel: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<AccessKeyUsed, UseAccessKeyError>;

    /// Changes a member's role, in a write of its own (`CovenWrite::set_member_role`).
    pub async fn set_member_role(
        &self,
        member: &MemberId,
        role: MemberRole,
    ) -> Result<Option<OperationId>, SyncError>;

    /// The store's bucket and the filled member policy for making a key in
    /// the provider's console (§20.10).
    pub async fn guided_access_key(&self) -> Result<GuidedAccessKey, SyncError>;

    /// Removes a member, in a write of its own (`CovenWrite::remove_member`).
    pub async fn remove_member(&self, member: &MemberId) -> Result<Option<OperationId>, SyncError>;

    /// Removes a device, in a write of its own (`CovenWrite::remove_device`).
    pub async fn remove_device(
        &self,
        device: DeviceId,
    ) -> Result<(Option<OperationId>, Option<ProviderSignOut>), SyncError>;

    /// The person did the provider step `remove_device` named for a lost
    /// device of the account that holds the store, signing it out: nothing
    /// it sent can land any more (§14.2). This device takes back every
    /// account that device's invite shares named which no active member or
    /// open invite uses, by revocations queued as any are, which a pass
    /// runs; a revocation already done before this call is not trusted, as a
    /// grant of the lost device may have landed after it (§20.9). Local: it
    /// records no entry, since any one of the owner's devices acting is
    /// enough. Needs the connection (`NoStorage`). Fails with
    /// `CutOffRefused` naming why: `NoAccountShared` on S3 and on a store that
    /// a computer keeps, `NotStoreOwner` on a device that isn't of the member whose account holds the store
    /// (`holds_store`), and `DeviceNotGone` for a device not gone for good,
    /// which a later pass may change. While a request to one of those
    /// accounts runs it fails with `DbError::ProviderRequestRunning`,
    /// changing nothing; call again once it ends.
    pub async fn confirm_device_cut_off(&self, device: DeviceId) -> Result<(), SyncError>;

    /// Whether this device's member reaches storage through the account that
    /// holds the store (§20.9): only their devices share it and take sharing
    /// back, so only they can confirm a device cut off. False on S3, where no
    /// account holds the store. Reads the sequence forward first; needs the
    /// connection (`NoStorage`).
    pub async fn holds_store(&self) -> Result<bool, SyncError>;
}

/// What using a new S3 key did (§14.3).
pub struct AccessKeyUsed {
    /// The key id this member's access record named before the call, when
    /// the call recorded another: the key the person deletes in the
    /// provider's console. None when the record already named the new key.
    pub replaced: Option<String>,
}

/// Why `use_access_key` failed. Each failure before the call takes the
/// key leaves everything as it was.
pub enum UseAccessKeyError {
    /// The app cancelled while the call checked the key.
    Cancelled,
    /// Checking the key with storage failed: storage refused the key
    /// (`Authentication`, or `PermissionDenied` for a key that can't read
    /// and write the location), or the check couldn't finish.
    Check(StorageCheckError),
    /// Anything else. Before the key was taken, nothing changed. Once it
    /// was taken: the caught-up history refusing the entry after this
    /// member's or device's removal (§14.1), or a failure of this device's
    /// database, a bug or a shutdown.
    Sync(SyncError),
}

impl CovenWrite<'_> {
    /// Renames the store, as an admin (§10). `None` if it already has the name.
    pub fn rename_store(&self, name: &str) -> Result<Option<OperationId>, SyncError>;

    /// Changes a member's role, as an admin (§10).
    pub fn set_member_role(
        &self,
        member: &MemberId,
        role: MemberRole,
    ) -> Result<Option<OperationId>, SyncError>;

    /// Removes this member and all their devices (§14.1). Provider work
    /// appears only in `coven_pending` on the devices of the member whose
    /// account holds the store, including retained grants. Coven forgets the member's S3 keys; the person deletes them in
    /// the provider's console (§14.3). An admin removing themselves leaves:
    /// this device deletes their saved restore code and S3 key before
    /// applying the slot, then stops, and the operation ends landed. On
    /// Android that is this phone's Block Store only (§13.1). A failed
    /// deletion fails the pass, which sync tries again. Each of the member's
    /// own devices keeps their circles and the rows in them, and keeps
    /// committing writes into them, which it never sends (§14.1).
    pub fn remove_member(&self, member: &MemberId) -> Result<Option<OperationId>, SyncError>;

    /// Removes a device: their own, or any as an admin. The provider can't
    /// cut off one device alone, so it also says how the device's member
    /// signs out of the provider and signs in again on the devices they keep,
    /// from the recorded location (§14.2). None on S3: the member's devices
    /// share one key, so nothing at the provider changes. With no recorded
    /// location it fails with `NoStorage`.
    pub fn remove_device(
        &self,
        device: DeviceId,
    ) -> Result<(Option<OperationId>, Option<ProviderSignOut>), SyncError>;

    /// Publishes a prepared public pair for another active member under
    /// §10's authority rules, expecting the pair this device's applied state
    /// binds to them. The target retains its private pair; this step
    /// receives no private keys and changes no local private custody. Its
    /// operation confirms copies of every store key and the held circle keys
    /// before publishing the replacement. Any admin may replace another
    /// member, independently of provider ownership. A self target fails with
    /// `Rejected(NotAllowed)`, even for an admin: that is
    /// `replace_member_keys`. Invalidation undoes the operation's artifacts.
    /// Provider access and installing the prepared private pair are separate
    /// work.
    pub fn replace_member_keys_for(
        &self,
        member: &MemberId,
        keys: MemberPublicKeys,
    ) -> Result<Option<OperationId>, SyncError>;
}

/// Guided console steps for a key made by hand (§20.10).
pub struct GuidedAccessKey {
    pub bucket: String,
    pub policy: String,
}

/// A grant that revocation left for the owner to inspect.
pub struct RetainedAccess {
    /// Native permission, membership or group id, scoped to this store.
    pub provider_id: String,
    /// Why this grant cannot revoke only the requested account.
    pub reason: RetainedAccessReason,
}

pub enum RetainedAccessReason {
    /// The grant also reaches other accounts, including public or group access.
    OtherAccounts,
    /// The grant comes from a parent location.
    Inherited,
    /// The provider did not identify the recipient sufficiently for safe removal.
    UnidentifiedAccount,
    /// The grant belongs to the store's owner.
    StoreOwner,
}

/// How a member reaches storage (format.md D6).
pub enum MemberAccess {
    /// The provider account shared with the member.
    ProviderAccount(String),
    /// The id of the S3 key the person made for the member in the console.
    S3AccessKey { access_key_id: String },
    /// The member reaches the storage on the computer that keeps the store:
    /// no account and no key stands for them (§20.1).
    KeepingComputer {
        /// The computer's public key, which is the store's location.
        key: ComputerKey,
    },
}

impl MemberAccess {
    /// The access the `account` and `access_key_id` columns of a
    /// `coven_members` row hold, from the columns or from a JSON object of
    /// them (E4): `None` when both are NULL, as for a member of a store that a
    /// computer keeps. When both columns are set, it fails with
    /// `BothAccesses`.
    pub fn from_columns(
        account: Option<String>,
        access_key_id: Option<String>,
    ) -> Result<Option<MemberAccess>, BothAccesses>;
}

/// An account and an S3 key id read together as one member's access.
pub struct BothAccesses;

pub struct MemberInfo {
    pub id: MemberId,
    pub keys: MemberPublicKeys,
    pub role: MemberRole,
    /// The member's provider account, the id of their S3 key, or the computer
    /// that keeps the store; never a secret (§14.3). `None` for the store's
    /// creator until Set up storage records theirs (§10.3).
    pub access: Option<MemberAccess>,
    pub devices: Vec<DeviceInfo>,
    /// Whether this is the member using this device.
    pub is_self: bool,
}

pub struct DeviceInfo {
    pub id: DeviceId,
    pub name: String,
    pub state: DeviceState,
    /// This installation's device id matches, even when removed or replaced.
    pub is_self: bool,
    /// Whether this device is on the computer that keeps the store: removing it,
    /// or the member it belongs to, is refused with
    /// `OperationRejection::KeepsStore` (§10.1). False for each device of a
    /// store that no computer keeps. `coven_devices.keeps_store` is the same.
    pub keeps_store: bool,
}

/// ToSql/FromSql bind/read its name, as `coven_devices.state` holds it:
/// `active`, `removed` or `replaced` (E4).
pub enum DeviceState {
    Active,
    Removed,
    /// An earlier add-device slot replaced this id. Later writes are refused (§14.1).
    Replaced,
}

/// ToSql/FromSql bind/read its name, as `coven_members.role` holds it:
/// `admin` or `member` (E4).
pub enum MemberRole {
    Admin,
    Member,
}

impl MemberRole {
    /// The name `coven_members.role` holds for it.
    pub fn name(self) -> &'static str;
}
impl FromStr for MemberRole { type Err = UnknownName; }

impl DeviceState {
    /// The name `coven_devices.state` holds for it.
    pub fn name(self) -> &'static str;
}
impl FromStr for DeviceState { type Err = UnknownName; }

/// How a removed device's member cuts off its provider access (§14.2).
pub enum ProviderSignOut {
    /// Remove the app's access from Dropbox or OneDrive, then sign in again.
    RemoveAppAccess { provider: CloudProvider },
    /// Remove the device from the Apple account.
    RemoveFromAppleAccount,
}
```

### E10 Joining and restore

- A person's new device gets their member's keys from one of their devices
  that has the store open, by pairing with it (§13.2, below), or from their
  restore code: typed in, or read from iCloud Keychain on Apple or Block Store
  on Android ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)).
- The restore code contains only the stable member id and current private
  pair, store id and storage location. On S3, the person keeps their access key
  separately, such as in a password manager, and supplies it on the new device,
  unless their saved entry holds it. Dropbox and OneDrive likewise require the
  person's provider sign-in.
- A restore code carries no name. Before connecting, a device restoring from
  a typed code may show the id, provider and account or location,
  never a store name; it learns the name only after loading. An invite carries
  the current name copied when it was made and the new person's name; it
  expires at the time fixed when it was made (§13.2).
  `decode_code_info` exposes the same location as a saved entry, so a
  typed or scanned code can show which account it is for before connecting. A
  pairing code carries no name either; it expires 30 minutes after it is made.
  `decode_invite_info` and `decode_pairing_info` read an invite or a pairing
  code, and refuse a code of another kind as `join_with_invite` and
  `join_with_pairing` would, before any sign-in, so the app asks for no
  sign-in that the join would refuse.
- Coven's saved entry, in iCloud Keychain or Block Store, saves the code with
  the store's name: the last
  name one of the person's devices saw, kept with the slot that set it. Setup,
  joining, restoring, resetting and member-key replacement save it; a device
  rewrites only the name before applying a rename, and when opening finds its
  own name newer than the entry's. An older name never replaces a newer one, a
  rewrite keeps the entry's code, and an absent entry stays absent. A failed
  rewrite fails the sync pass or the opening call
  ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)). On Android,
  opening also writes the phone's saved entries again, unchanged, so Block
  Store's choice of a cloud copy follows the phone's current screen lock; a
  failed write fails the opening call.
- When that rewrite finds the entry unreadable (another format, damaged,
  another store's code, or copies in more than one keychain group), the device
  replaces it with one copy holding its own current code and the store's
  current name. Opening and applying the rename then succeed. A device that
  holds no current code (keys replaced, no storage location, or the member
  removed) leaves the entry as it is. A refused keychain read still fails the
  call.
- No restore code a person sees holds an S3 key: not the code to write down,
  not the one `restore_code()` shows, nor the saved copy, beside which the S3
  key may be saved in its own entry. Only a restore's record on the device
  holds the key inside its code (§13.1).
- `decode_code_info` reports `carries_s3_key`, so the new device asks for a key
  only when the code holds none: an S3 invite always does, and so does an S3
  pairing's QR code. Restoring or pairing with a code that holds a key and a
  key supplied beside it fails with `InvalidConfiguration` before bootstrap.
- `Coven::saved_restore_codes` lists the saved codes of the installation's
  keychain service so the
  app can offer a choice before opening a store. A readable entry exposes the
  store's saved name and id, provider location, including the member's account
  label, and separate S3-key presence, with no secrets.
  The app passes its selection to `restore_from_saved_code`; no local store or
  provider connection is needed to list it.
- An entry coven can't restore from is listed too, as unreadable, with the
  store id its keychain account names and the reason: saved in another format
  or damaged, holding another store's code, or held in more than one of the
  app's keychain groups. The app offers to forget it. Otherwise one such entry
  would hide every other choice, and the person could never remove it.
- Only a failure to read the keychain itself fails the whole list: the search,
  an entry's bytes, or an S3 key's presence. A locked keychain says nothing
  about any entry, and offering to delete one then could cost the person a good
  code. A restore-code account whose id part is not a store id as coven writes
  it fails the list with `KeyError::RestoreCodeStoreId`: coven never writes one,
  and there is no store id to forget it by.
- Both saved entries belong to the person. Deleting the store from one device
  keeps them; a device deletes them when it applies the person's removal from
  the store, before the slot applies (§14.1).
- `Coven::forget_saved_restore_code(store)` deletes one store's saved restore code
  and S3 key, removing them from all the person's Apple devices, or on Android
  from this phone, leaving other phones' own. It changes no
  store, storage or device's copy, needs no open store or provider connection,
  and succeeds when the entries are already absent. It deletes an unreadable
  entry the same way, by its store id, in every keychain group that holds one.
- A restore records itself on the device before it registers the device:
  the code it restores with, holding the S3 key on S3, and the device's
  name, in a device-only keychain entry, then on Dropbox and OneDrive its
  sign-in, in the store's device credentials, where it refreshes from then
  on. From the record on, the restore only goes forward
  ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)).
  `CovenBuilder::unfinished_restores` lists the restores under way, and
  `resume_restore` finishes one with neither the code nor a new sign-in.
  Cancelling once the record is kept waits for the registration to end,
  then fails with `BootstrapError::RestoreRegistered`, the restore still
  listed. A call that learns that an admin removed the member or the device,
  or that another device replaced the member's keys, ends the restore
  instead, cancelled or not, when it ran with the recorded code's member
  and keys; a call given another code fails and leaves the restore as it
  was. A cancel or a refused registration ends the restore too, while the
  history the installation applied names the device as gone for good, or
  doesn't name it and no registration of it is journaled. Ending deletes
  the kept sign-in, the record and the installation, in that order.
- A device that still holds the store under member keys another device
  replaced restores in place with `CovenBuilder::restore_device`
  ([§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)). The code must
  name that store, or the call fails with `CodeError::WrongStore`.
  `restore_sign_in` gives the sign-in the call needs, or the same refusal,
  before the app signs in, so the app asks for no sign-in the restore would
  refuse. The new
  device loads beside the old copy, which stays openable until the restore
  records itself, just before the new device registers; a failure before
  the record leaves the old copy as it was. From the record on it only goes
  forward: a failure leaves it for the next call, a cancel fails with
  `BootstrapError::RestoreRegistered`, and retrying the same call, or
  `CovenBuilder::resume_replacement` with nothing from the app, finishes it.
  Until then, opening fails with
  `StoreLockError::ReplacementUnfinished { by: Restore }`, `Coven::stores`
  lists the store in that state, and `reset_device` is refused with that error,
  changing nothing ([§19.3](coven.md#193-another-copy-of-the-same-device)).
  A store this device is deleting refuses the restore with
  `StoreLockError::DeletionUnfinished`, changing nothing.
  Only the facts end it before the swap: its registration refused, or the
  new device gone for good, removes the record, the kept entry and the new
  installation, and the old copy is the store again. A call that learns the
  member was removed or its keys replaced ends it that way and returns
  `Removed` or `MemberKeysReplaced`, cancelled or not.
  `Coven::discard_store` can delete the store from the device instead, both
  copies with it. The person's restore code and S3 key stay.
- An admin adds a person with an invite
  ([§13.2](coven.md#132-adding-a-person-invites)). Every invite's checked
  request waits for the admin's decision, with its confirmation number: a code
  someone else saw could be used before the person's, so no request is
  approved on its own.
- Making an invite is a step of the app's write (`CovenWrite::create_invite`
  for a new person, `CovenWrite::add_device_for` for a member who lost every
  device). It needs storage: before setup recorded a location it fails with
  `SyncError::NoStorage` and journals nothing. Otherwise it returns the
  invite's id, the member id it fixes and its operation, and the invite is
  listed from the write's commit as `InviteStage::Granting`. A pass checks it
  again against the history it catches up with, grants its access and fixes
  its code. A check that
  refuses it, such as the admin's role taken away meanwhile, and a grant that
  fails for a reason a retry can fix (`Network`, `RateLimited`, a server
  error) are the invite's pending record under its operation in
  `coven_pending`, not an error of any call; the app shows it beside the
  listed invite and cancels the invite to end it, or the pass retries it. A
  grant the provider refuses with `StorageFailure::SharingRefused` ends the
  invite at once, as a failed request check does: its operation ends with
  `InviteOutcome::SharingRefused` naming the address and the
  `SharingRefusal`, which stays in `coven_operations` until the app
  acknowledges it with `CovenWrite::acknowledge_operation`
  ([§13.2](coven.md#132-adding-a-person-invites)).
- Only the inviting device lists its open invites, in `coven_invites` (E4),
  each with whom it admits, the role it gives a new person (an invite for a
  member's new keys gives none), when this device made it, when it ends, and its
  stage: granting, waiting with its code to show again and the request once one
  has arrived, or approving. The code it lists is the one
  first shown. Other devices' invites are never listed: only the inviting
  device can act on one. It looks for the request on the shared backoff;
  `retry_now` ends that wait (E5). Applying a slot that stops the device for
  good ends every invite it made, in that transaction
  ([§14.1](coven.md#141-the-cut-off)).
- A request that fails the inviting device's checks, its signature, the
  member id it names or the freshness of its keys, ends its invite in the
  pass that read it, as a decline does: the request never changes and holds
  the invite's one path, so no retry could pass it. The invite leaves
  `coven_invites` with no pending record, and the requester's join ends as
  declined ([§13.2](coven.md#132-adding-a-person-invites)).
- An invite ends in a write: approval, decline and cancel each write it, and
  so does expiry. Approving, declining and cancelling are steps of the app's
  write (`CovenWrite::approve_join_request`, `CovenWrite::decline_join_request`,
  `CovenWrite::cancel_invite`), with or without storage, so an app row about
  the decision commits with it. The
  handle wakes at the earliest open invite's expiry, by the inviting
  device's clock, and writes it, with storage disconnected, offline or with
  sync stopped too, so the invite leaves `coven_invites` without a pass;
  opening writes each expiry already past before the handle exists. Deleting
  the ended invite's request and taking back its access is then its own
  work, which a pass does once storage is connected. A failed expiry write
  fails the handle with its cause, which every call and live query reports.
- The joining device keeps the invite code in its own keychain, never synced,
  until the join ends. On Dropbox and OneDrive it keeps the join's provider
  sign-in beside the code, in the store's device credentials, so a restart
  needs nothing from the person on any provider: an S3 invite's code carries
  its key, and CloudKit uses the device's Apple account.
  `CovenBuilder::unfinished_joins` lists the joins this device has under way,
  each as `decode_code_info` reads its code, and `resume_join` continues one
  with neither the code nor a new sign-in. Once the request may have been
  sent, a join can't be cancelled; it ends only by approval, decline or expiry.
  Once it finds its admission, the join publishes the store, deletes its code
  and no longer lists; the store then loads as any store does, and stops as
  any store does: removed, its member's keys replaced, or removed as never
  admitted when the history it loads refused the admission (§13.2).
  Before then a cancel unmounts the Dropbox folder the join may have mounted,
  then removes the join ([§13.2](coven.md#132-adding-a-person-invites)).
- The new person's name a join's request carries goes into the admission,
  and the admission's facts, the name and the circle it made, reach the app's
  joining write (`CovenBuilder::joining_write`, E1) as each device of the
  member registers, the joining phone's among them. A recovery's request
  carries no name ([§13.2](coven.md#132-adding-a-person-invites)).
- A join sends no first request once the invite's `expires_at` has passed by
  the joining device's clock: it ends as an expired one does. An ended
  invite's marker at the request's path (format.md D8) ends a join that
  finds it, sending or checking, as declined, so a request sent after its
  invite ended is never stored to wait for no one.
- The other devices end the requests of an inviting device gone for good
  ([§14.1](coven.md#141-the-cut-off)): an active admin's device that applies
  the stop creates the gone device's marker beside its requests (format.md
  D8), then deletes the requests. A join that finds the marker before
  sending sends nothing; one that finds it beside its waiting request
  deletes the request. Either ends as declined, and the marker is never
  deleted.
- The kept sign-in refreshes where it is kept: a rejected token's one refresh
  is committed to the keychain before any connection uses it, and the joined
  store keeps the refreshed tokens. Otherwise a restart after a refresh would
  resume with a token the provider has already rejected.
- A sign-in the builder holds when a join is resumed replaces the kept one,
  once it is shown to grant the location's access; one that doesn't is
  refused and leaves the kept one. With no sign-in kept or held, or a kept
  one the provider refuses even after its one refresh, the call fails with
  `OAuthError::Reauthorize` and the join stays unfinished. The app then signs
  in with the access the listed join names in `oauth_access`, and resumes.
- A join that ends without a store removes its kept sign-in, then its code,
  then its installation. A failure part way leaves a join that still lists
  and that the next call ends; a sign-in is never left without its code.
- While it waits, the join's status gives the confirmation number, once, and
  not again as its checks pass. `JoinControl::check_often(interval)` makes the
  join check at most `interval` after its last check ended, until the
  `SyncOftenGuard` it returns drops, such as while a screen shows the wait;
  with several guards held the shortest wins, and a guard taken when that
  time has already passed checks at once. A check that finds the request still
  waiting counts toward the doubling as it does without a guard, so a wait
  that resumes after the guard drops continues the doubling where it is. A
  provider cooldown still holds every check.
- Before `create_invite` or `add_device_for` makes any provider change, an App-folder Dropbox
  store fails with `DropboxAppFolderNotShareable`: sharing it requires store
  relocation, outside this operation.
- Inviting the account that holds the store fails with `InviteeIsStoreOwner`.
  CloudKit identifies this case from the saved share: it saves the share, then
  refuses when the returned participants contain no added invitee. The share
  may have changed, but this refusal retains no unwanted participant.
- An `add_device_for` invite fixes an existing active id before the requester
  generates keys. Approval claims one admission that rebinds the id to the
  exact signed request's new pair and registers the request's device, its
  prefix carrying copies of every store key and the held circle keys, and on
  S3 records the invite's new key as the member's access. The join requires
  that admission from its approving device. If the expected binding changed
  first, approval claims nothing and fails; available key bytes alone are
  not admission.
  Restore checks the supplied pair against the current binding and reports
  `SyncError::MemberKeysReplaced` when the history it applied shows an old
  code. A restore that lacks the floor's sealing key answers from the clear
  copies of the store's keys, as
  [§13.1](coven.md#131-a-persons-new-device-pairing-and-the-restore-code)
  step 2 lists: it reports a removal or a replacement that they show, and
  otherwise the key it lacks. Restore never rebinds old keys.
  Before registering, restore checks the signed-in account or S3 key: the
  member whose account holds the store fails with `SyncError::StoreOwner`
  under another account. After registering, it records a changed account or
  key as the member's access, as setup does.
- One of the person's devices adds another by pairing
  ([§13.2](coven.md#132-adding-a-person-invites)): an invite to its own
  member, whose approval hands over the member's private pair instead of
  claiming an admission. `CovenHandle::add_device` makes one, a write of its
  own, with or without storage, and returns its id and codes at once: any
  registered device of an active member may, and a device that isn't fails
  with `Rejected(NotAllowed)`. Nothing is shared or granted, and no slot is
  claimed, then or at approval. On S3 the pairing has two codes with one
  secret: `qr_code` carries the key this device connects with, read from its
  custody, for the app to show only as a QR code, behind a tap;
  `shared_code`, the one to copy or share, carries none. On other providers
  the two are the same text.
- A pairing lives while the screen showing its code is open: the app calls
  `end_add_device` when it closes, which ends it if it hasn't ended and forgets
  it. Opening the store ends and forgets every pairing it finds, left by a
  closed handle or a crash: no screen can show one then. A pairing also ends
  when the person declines its request, when its request fails a check, when
  it expires, 30 minutes after it was made by this device's clock, and when the
  new device is added: this device
  applies an add-device entry, by its member, registering the device the
  request named. Ending puts the marker in the request's or handover's place,
  in a pass, as an ended invite's does. A stop for good of this device ends
  and forgets its pairings in the transaction that applies it, leaving their
  paths to the gone device's marker sweep (§14.1). Nothing lists a device's
  pairings; `follow_add_device` follows one, by its id, from its start until it is
  forgotten, and reports how it ended until then.
- While a pairing waits, every pass looks for its request, with no doubling
  wait: the app holds `sync_often` while the code shows (E5). A request that
  passes the checks an invite's makes, with `joiner` the member's own device,
  waits for the person with its confirmation number. `approve_add_device` takes
  exactly that request, a write of its own, with or without storage: it seals
  the member's current private pair, as this device holds it, to the
  request's sealing key, and journals that handover; a pass puts it in the
  request's place. An expired pairing, or a request the pairing no longer
  shows, fails with `InvitationChanged`. Once approved, declining fails the
  same way, and `end_add_device` still ends it.
- On the new device, `join_with_pairing` holds the whole pairing in one call.
  It makes its installation, connects with the person's own sign-in, or on S3
  the key the code carries or the one the app supplies, sends its request
  with a pair it keeps only in memory, and checks for the handover as a join
  checks for its admission, `JoinControl::check_often` included. Once the
  handover opens, it restores from what it carried, exactly as
  `restore_from_code` does: it loads, checks the pair is the member's current
  one, records the restore and registers its device with its own add-device
  entry. From the record on, the call is a restore, and
  `unfinished_restores` lists it if it stops. Until then nothing it keeps
  outlives the call: cancelling, dropping or failing it removes its
  installation, whether or not its request was sent, since approval binds
  nothing in history. It returns `None` when the pairing ended before its
  handover opened: declined, closed, expired, refused, or its showing device
  gone for good. A store whose unfinished installation holds a join's saved
  code or a restore's record is refused with `StoreLockError::BootstrapPending`
  before anything changes (§13.4).
- Each call takes a `CovenBuilder` from the app's `Coven`, plus its code,
  device name, status callback and cancellation receiver, and
  returns the open `CovenHandle`. Restore and pairing also accept the
  separately supplied S3 credentials. There is no second app-side open.
  - The builder supplies tables, migrations, custody, clock,
    provider clients, sign-in presenter and file-transfer limits once. Ids
    come from the app's id source, `UuidIds` by default (E1). The app
    calls `builder.authenticate(access)` first when `oauth_access` is present,
    except to resume a join, which asks for it only when needed (above);
    bootstrap uses that held sign-in and never opens UI. Session-only `InMemory`
    custody lives with the returned handle. A restore's OAuth sign-in tokens
    move from session custody into the device keychain on successful
    publication; a join's move there as soon as it has saved its code.
  - Every call creates coven's own local tables, when the database holds none, before
    applying the app's migrations, as a writable open does
    ([Appendix C.1](coven.md#c1-covens-tables-in-the-apps-database)).
  - The status callback is called on the task awaiting the call, with each
    phase as it starts: `Opening`, the new installation's open steps;
    `Connecting`; a join's or a pairing's `WaitingForApproval` or `Pending`;
    then `Loading`, with each of loading's steps as a `Progress<LoadStep>` (E1,
    [§13.4](coven.md#134-edge-cases-installing-on-the-device)). A check's
    scan for a join's copies is part of its wait and reports no `Loading`.
    A join's keys first open in the approval check that finds its
    admission: the slot carrying its copies. That check reports its scan as
    `Loading`; the join then publishes the store, reporting `Committing`,
    and reports the store's loading as `Loading`, from streaming on. A phase
    never comes back: once a join's keys open, it reports no
    `WaitingForApproval` or `Pending` again, in that call or any call that
    resumes it. It records the
    opened keys with its saved request before it reports `Loading`. A
    pairing whose handover opens reports a restore's phases from then on,
    `Loading`, `Registering` and `Committing`, and never waits again. A store
    whose first load stopped part way loads the rest in its passes, which
    report no steps. An app
    that redraws more slowly sees the newest report, as `CovenBuilder::open`'s
    caller does.
  - An unfinished store is created at its permanent path with a durable
    `.coven-bootstrap` marker. Listings hide it and ordinary opens refuse it.
    Bootstrap holds its own directory capability and opens the database once;
    publication removes the marker without moving open database or custody files.
    The bootstrap lock is the call's alone: the directories it gives out open
    the unfinished store only while it runs, and once it publishes, cancels or
    is dropped they don't, even when an owner still holds one; dropping it
    releases the lock at once.
  - Keys and credentials enter final custody only after the store loads, except
    a join's kept provider sign-in. The commit runs past the call's point of
    no return and only goes forward: a custody or publication failure, a
    panic in a custody step (`BootstrapError::Bug`, E15) or a crash keeps
    what it wrote, the installation stays listed, and the call that resumes
    it writes everything again before publishing. Ending an unpublished
    installation without its store deletes every device-only entry of the
    store, the provider credentials before the saved code or record (§13.4).
    Errors after publication carry the open handle, including its
    session-only keys, and retain committed custody.
  - A panic while publishing leaves unknown whether the marker went, so
    coven reads it: a store already published keeps its custody, with the
    bug as the error after publication, and one still unpublished fails with
    the bug, its custody kept for the call that resumes it.
  - Cancellation closes the loading database and removes the unpublished store,
    with a join's kept sign-in and code, without committing final keys or
    credentials. Dropping a waiting join's future retains encrypted work for
    explicit retry; a pairing's keeps nothing. There is no cancellable await
    between the final cancellation check, custody commitment, publication and
    returning the handle.
  - A restore registers the supplied device name. A join's request carries
    the name and the installation's device id, and the approval's admission
    registers them (§13.2). A pairing's request carries them too, and the
    paired device registers them itself, with its own add-device entry. Every
    installation receives its own device id; resuming a pending join keeps
    that id.
  - Each loading step logs what it took at info level, so a slow restore shows
    where its time went: opening the database (migrating and optimizing),
    connecting to storage, reading the member's store keys from their copies,
    downloading each snapshot, reading the history in the floor's store
    snapshot, installing snapshots with the slots after them, reading and
    applying slots, registering the device, and committing custody. Each line
    names its time and the slots, rows or bytes it handled. The bootstrap's own
    lines also name the provider requests the step sent, by kind: how many, the
    body bytes and the time spent waiting on the provider. The same lines log
    whenever a sync pass loads snapshots or applies slots.
  - Loading uses snapshots and logs through their owners. The file-transfer
    queue starts with the returned handle and uses the builder's limits.

```rust
/// A one-time invite's UUID, also naming its join-request object (§13.2).
pub struct InviteId(pub Uuid);

/// A file's id from the app's id source, as `coven_files` and the app's file
/// reference columns hold it (§17.2). ToSql/FromSql bind/read canonical text.
pub struct FileId(pub Uuid);

/// A stored object's id from the app's id source, the last part of its path
/// `<store>/files/<uploader>/<object>` (§17.5): never a file's id, since
/// files over the same bytes share one object. ToSql/FromSql bind/read its
/// 16 bytes.
pub struct ObjectId(pub Uuid);

/// What the app may show before using a scanned or typed code (E10).
pub enum CodeInfo {
    /// A restore code reveals no name before loading.
    Restore(CodeMetadata),
    /// An invite carries the store's name captured when the admin made it
    /// and whom it admits: a new person or a member's new keys.
    Invite(InviteInfo),
    /// A pairing code reveals no name either, and holds no keys.
    Pairing(PairingInfo),
}

impl CodeInfo {
    /// The store, member and provider facts shared by every kind.
    pub fn metadata(&self) -> &CodeMetadata;
}

/// What a pairing code tells before connecting (§13.2).
pub struct PairingInfo {
    /// The person's own member id, and the sign-in the new device needs.
    pub metadata: CodeMetadata,
    /// When the pairing ends, 30 minutes after it was made, by the showing
    /// device's clock, to the second: the new device sends no first request
    /// after it.
    pub expires_at: SystemTime,
}

/// What an invite code tells before connecting: as typed or scanned, and as a
/// join under way saved it.
pub struct InviteInfo {
    /// Includes the sign-in the join needs.
    pub metadata: CodeMetadata,
    pub store_name: String,
    /// The inviting admin's name, as their app gave it when it made the
    /// invite, for the joining person's screens to say whom to tell the code
    /// and whom they wait for (§13.2).
    pub inviter: String,
    /// Whom a join with this code gives: a new person's name, or none for a
    /// member's new keys. The join call reads it from the code and takes no
    /// such input (§13.2).
    pub admits: InviteAdmits,
    /// When the invite ends, by the inviting device's clock, to the second:
    /// the joining device sends no first request after it, so the app can
    /// say until when it may be used (§13.2).
    pub expires_at: SystemTime,
    /// On Dropbox and OneDrive, the account the inviting device shared the
    /// folder with: `address()` is the one the invite went to, normalized
    /// (trimmed, lowercase), for the app to name before anything connects.
    /// A join signed in to another account fails with `WrongAccount`. None on
    /// S3 and CloudKit (§13.2).
    pub shared_with: Option<SharedWith>,
}

/// The account an invite shared the folder with (§13.2).
pub struct SharedWith { /* private */ }

impl SharedWith {
    /// The address the invite went to, trimmed and lowercase.
    pub fn address(&self) -> &str;
    /// Dropbox's id for the account, when the share reported one.
    pub fn id(&self) -> Option<&str>;
    /// Whether `signed_in` is that account: by the provider's id when the
    /// share reported one, so an alias or secondary address of the account is
    /// never another account; else by primary address.
    pub fn is(&self, signed_in: &ProviderAccount) -> bool;
}

/// A sign-in's account as the provider reports it: Dropbox's `account_id` and
/// `email`, or Graph's `mail` (`userPrincipalName` when `mail` is null) with
/// no id, the address trimmed and lowercase.
pub struct ProviderAccount {
    pub id: Option<String>,
    pub address: String,
}

/// Whom an invite admits, fixed by the call that makes it: `create_invite`
/// admits a new person, `add_device_for` a member's new keys (§13.2, §13.3).
/// The invite code carries it as one byte.
pub enum InviteAdmits {
    /// A new person: the join's request carries the name they typed.
    NewPerson,
    /// An existing member's new keys: their profile already has a name, so
    /// the request carries none.
    MemberKeys,
}

/// Who a join request is for, and the only place a new person's name lives
/// before the store keeps it (§13.2). The admin's app reads it from the
/// request (`JoinRequest::joiner`).
pub enum Joiner {
    /// A new person, with the name they typed. It follows the format's `name`
    /// rule (format.md D2): an empty one fails the call with
    /// `SyncError::Format` before anything is written.
    NewPerson { name: String },
    /// An existing member's new keys, whose profile already has a name.
    MemberKeys,
}

impl Joiner {
    /// What the invite this request answers admits.
    pub fn admits(&self) -> InviteAdmits;
}

/// Facts that either code carries, without secrets or a store name.
pub struct CodeMetadata {
    /// The store named by the code.
    pub store_id: StoreId,
    /// Stable member id fixed by either kind of code.
    pub member: MemberId,
    /// The provider holding the store.
    pub cloud_provider: CloudProvider,
    /// The code's provider location and account label, without credentials or share tokens.
    pub location: StorageConfig,
    /// Sign-in request for this code: the location's Dropbox access level or
    /// OneDrive's scopes; None for S3, CloudKit and a computer that keeps the
    /// store.
    pub oauth_access: Option<OAuthAccess>,
    /// Whether the code holds an S3 key, so the device asks for none: every S3
    /// invite does, and an S3 pairing's QR code. No restore code a person
    /// sees does.
    pub carries_s3_key: bool,
}

/// The codes used to open a store on a new device (§13).
pub enum CodeKind {
    /// Holds only the person's member id and private keys, store id and
    /// location.
    Restore,
    /// Holds an invite id, chosen member id, secret, initial key id, inviting writer and its
    /// applied slot at invite time; approval is required (§13.2).
    Invite,
    /// Holds a pairing id, the person's member id, a secret and the showing
    /// device, and on S3 in its QR code that device's key; no member keys.
    /// Approval is required (§13.2).
    Pairing,
}

/// A scanned or typed code cannot be used for this call (§13, E10).
pub enum CodeError {
    /// The code does not contain valid restore or invite data.
    Invalid,
    /// The call needs the other kind of code.
    WrongKind { expected: CodeKind, actual: CodeKind },
    /// A valid code names another store than the one it is used for: a
    /// restore code for a store being restored in place, or an invite code
    /// saved for another store's join.
    WrongStore { expected: StoreId, actual: StoreId },
    /// A join's person is not the one the invite admits: a name for an
    /// invite that admits a member's new keys, or none for a new person's.
    WrongJoiner { expected: InviteAdmits, actual: InviteAdmits },
}

/// Filesystem failures while reserving, publishing or cancelling a new device.
pub enum BootstrapDirectoryError {
    /// A store already exists or preparing its directory failed.
    Create(DirectoryCreationError),
    /// Another bootstrap or an open database prevents this operation.
    Lock(StoreLockError),
    /// A filesystem operation failed.
    File(FileError),
    /// An unfinished first installation's settings can't be read. Nothing of
    /// it can be resumed or listed until
    /// `CovenBuilder::discard_unfinished_installation` deletes it.
    Settings { store: StoreId, source: SettingsError },
    /// The work panicked on the blocking pool: a bug (E15).
    Bug(Bug),
}

/// Opening a store on a new device failed (§13, E10).
pub enum BootstrapError {
    /// The person cancelled the call.
    Cancelled,
    /// Cancelling a join after its request may have been sent. The join stays
    /// unfinished and resumable; it ends only by approval, decline or expiry.
    JoinRequestSent,
    /// `resume_join` found no join under way for this store on this device:
    /// none was started here, or it has ended.
    NoUnfinishedJoin(StoreId),
    /// `discard_unfinished_installation` found no unfinished first
    /// installation of this store on this device, or a call holds it.
    NoUnfinishedInstallation(StoreId),
    /// Cancelling a restore once its device may be registered. The restore
    /// stays unfinished and listed; it only finishes (§13.1).
    RestoreRegistered,
    /// `resume_restore` found no restore under way for this store on this
    /// device: none recorded itself here, or it has ended.
    NoUnfinishedRestore(StoreId),
    /// `resume_replacement` found no replacement of this device's
    /// installation of the store past its record, or a connected reset
    /// whose kept record is gone.
    NoUnfinishedReplacement(StoreId),
    /// A join's sign-in is to another account than the one its invite shared
    /// the folder with (Dropbox, OneDrive). Nothing of that sign-in is kept,
    /// and nothing is accepted or sent: the join stays listed, to resume with
    /// a sign-in to the invited account, or to cancel (§13.2). `invited` is
    /// the address the invite went to, `signed_in` the sign-in's primary
    /// address.
    WrongAccount { invited: String, signed_in: String },
    /// The code cannot be used.
    Code(CodeError),
    /// Preparing, publishing or removing the unpublished directory failed.
    Directory(BootstrapDirectoryError),
    /// Loading or opening the store failed.
    Store(CovenError),
    /// The device is locked, and the class the app chose keeps the
    /// installation's files closed until it unlocks. A join's unfinished
    /// installation stays, and a recorded restore's; a restore before its
    /// record removes its own. The app waits for the unlock and calls again
    /// (E1).
    DeviceLocked { path: PathBuf },
    /// Provider sign-in failed.
    OAuth(OAuthError),
    /// Reading or keeping credentials or identity keys failed.
    SecureStorage(KeyError),
    /// Provider admission, signed membership or snapshot loading failed. A
    /// code sync refuses (`SyncError::Code`) is reported as `Code` instead.
    Sync(SyncError),
    /// Cleanup failed too; neither failure is hidden.
    Cleanup { operation: Box<BootstrapError>, cleanup: Box<BootstrapError> },
    /// Publication took effect, but durability or cleanup failed, or a
    /// joined store's first load failed (§13.2). The handle retains the
    /// published store and its session-only keys.
    Published { handle: CovenHandle, source: Box<BootstrapError> },
    /// The saved restore codes' keychain work did not run: its runtime is
    /// shutting down (E15).
    Shutdown(Shutdown),
    /// The call's work panicked: a bug (E15).
    Bug(Bug),
}

/// Opens sign-in and returns the provider's complete redirect URL. Coven holds
/// the expected state, PKCE verifier and resulting tokens (E5, E10).
#[async_trait]
pub trait OAuthPresenter: Send + Sync {
    /// The registered redirect for this provider, without query or fragment.
    fn redirect_uri(&self, provider: CloudProvider) -> &str;
    /// Opens the page and returns its redirect. Native cancellation returns
    /// `OAuthError::Cancelled`; dropping this future must dismiss the sheet.
    async fn present(&self, authorization_url: &str) -> Result<SecretText, OAuthError>;
}

/// The desktop presenter: opens the system browser and listens locally at
/// `http://localhost:19284/callback`. Not shipped on iOS or Android.
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub struct DesktopOAuthPresenter;

#[cfg(not(any(target_os = "ios", target_os = "android")))]
#[async_trait]
impl OAuthPresenter for DesktopOAuthPresenter {
    fn redirect_uri(&self, provider: CloudProvider) -> &str;
    async fn present(&self, authorization_url: &str) -> Result<SecretText, OAuthError>;
}

/// Provider sign-in could not finish (E5, E10).
pub enum OAuthError {
    /// This provider has no OAuth client id or presenter configured.
    Unavailable(CloudProvider),
    /// The redirect state is missing or different.
    StateMismatch,
    /// The provider returned access_denied, retaining its checked callback.
    Denied(OAuthRedirectError),
    /// The callback omitted its authorization code.
    MissingCode,
    /// The person cancelled sign-in.
    Cancelled,
    /// No callback arrived before the deadline.
    Timeout,
    /// A new provider sign-in is required.
    Reauthorize(CloudProvider),
    /// The redirect URI or callback request is malformed.
    InvalidRedirect,
    /// The browser or local redirect listener failed.
    Io(std::io::Error),
    /// The app's native sign-in sheet failed.
    Presentation(Box<dyn std::error::Error + Send + Sync>),
    /// The provider refused sign-in or token exchange, or could not be reached.
    Storage(StorageError),
}

/// A checked OAuth error callback, the cause of Denied or
/// StorageError::Provider. It keeps only the callback's OAuth `error` code,
/// which Display and Debug show, because the provider may echo secrets in any
/// other field.
pub struct OAuthRedirectError { /* private */ }

impl CovenHandle {
    /// Shows this member's code again: stable id, current private pair, store
    /// id and location; no name or storage credentials. The pair is the one current
    /// in the applied prefix; missing current keys report MemberKeysReplaced,
    /// and a retired pair is never exported. A credential change in flight,
    /// such as `replace_member_keys`, finishes first, and the code is the one
    /// it leaves (Appendix F.4).
    pub async fn restore_code(&self) -> Result<String, SyncError>;

    /// Starts a pairing to add another of this member's devices, in a write of
    /// its own, with or without storage, and returns its id and codes (§13.2).
    /// Any registered device of an active member may; one that isn't fails
    /// with `Rejected(NotAllowed)`. It fixes this device's member, a fresh
    /// secret and an expiry 30 minutes from now, by this device's clock, and
    /// shares and claims nothing. On S3, `AddDevice::qr_code` carries the key
    /// this device connects with, read from its custody; one holding no S3
    /// key fails with `StorageFailure::InvalidConfiguration`, and a locked
    /// keychain with
    /// SyncError::SecureStorage(KeyError::KeychainTemporarilyUnavailable).
    pub async fn add_device(&self) -> Result<AddDevice, SyncError>;

    /// The pairing's status, from its start until `end_add_device` forgets it;
    /// None for a pairing this device never made or has forgotten.
    pub async fn add_device_status(
        &self,
        pairing: AddDeviceId,
    ) -> CovenResult<Option<AddDeviceStatus>>;

    /// The same internal query, live (E4), for the screen that shows the code.
    pub fn follow_add_device(&self, pairing: AddDeviceId) -> LiveQuery<Option<AddDeviceStatus>>;

    /// Approves exactly this checked request, in a write of its own, with or
    /// without storage: it seals the member's current private pair, as this
    /// device holds it, to the request's sealing key, and journals that
    /// handover, which a pass puts in the request's place. It claims no slot.
    /// A request the pairing no longer shows, or a pairing that has ended or
    /// expired by now, fails with InvitationChanged.
    pub async fn approve_add_device(&self, request: &AddDeviceRequest) -> Result<(), SyncError>;

    /// Declines exactly this checked request, in a write of its own, with or
    /// without storage: the pairing ends as declined, and a pass puts its
    /// marker in the request's place. A request the pairing no longer shows,
    /// an approved pairing, and one that has ended or expired, fail with
    /// InvitationChanged.
    pub async fn decline_add_device(&self, request: &AddDeviceRequest) -> Result<(), SyncError>;

    /// The screen showing the pairing's code closed: ends the pairing, in a
    /// write of its own, with or without storage, at whatever stage it is,
    /// approved included, and forgets it. A pass then puts its marker in the
    /// place of its request or handover. A pairing that has already ended
    /// is only forgotten; one already forgotten succeeds and changes nothing.
    pub async fn end_add_device(&self, pairing: AddDeviceId) -> Result<(), SyncError>;

    /// Makes an invite for a new person, in a write of its own
    /// (`CovenWrite::create_invite`).
    pub async fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError>;

    /// Makes an invite that adds a device to a member who lost every device,
    /// in a write of its own (`CovenWrite::add_device_for`).
    pub async fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError>;

    /// Approves a request, in a write of its own
    /// (`CovenWrite::approve_join_request`).
    pub async fn approve_join_request(
        &self,
        request: &JoinRequest,
    ) -> Result<OperationId, SyncError>;

    /// Declines a request, in a write of its own
    /// (`CovenWrite::decline_join_request`).
    pub async fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError>;

    /// Cancels an invite, in a write of its own (`CovenWrite::cancel_invite`).
    pub async fn cancel_invite(&self, invite: &InviteId) -> Result<(), SyncError>;
}

impl CovenWrite<'_> {
    /// Invites a new person, as an admin: fixes a fresh member id, to be
    /// added with `role`, and returns the invite's id, that member id and the
    /// invite's operation. The write checks the invite against the applied
    /// state, offline too: one made by a device that isn't a registered
    /// admin fails with `Rejected(NotAllowed)`. A pass then checks it again,
    /// grants its access and fixes its code, which `coven_invites` shows. It
    /// expires `lifetime` after it is made, by this device's clock. The invite
    /// carries `inviter`, the inviting admin's name, which follows the
    /// format's `name` rule (format.md D2): an empty one fails the call with
    /// `SyncError::Format` before any provider change.
    pub fn create_invite(
        &self,
        role: MemberRole,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError>;

    /// Adds a device to `member`, an active member who lost every device, as
    /// an admin (§13.3). It is an invite as `create_invite` makes it, listed,
    /// checked, granted, cancelled and approved the same way, and returns the
    /// same: the invite's id, the member's id and the invite's operation.
    /// Approval rebinds the member's id to the requester's new pair, so the
    /// member's role, circle memberships and device ids stay; changed
    /// provider access is separate. A member who isn't active fails with
    /// `Rejected(TargetGone)`, and this device's own member with
    /// `Rejected(NotAllowed)`; the other failures are `create_invite`'s.
    pub fn add_device_for(
        &self,
        member: MemberId,
        access: InviteAccess,
        lifetime: InviteLifetime,
        inviter: String,
    ) -> Result<(InviteId, MemberId, OperationId), SyncError>;

    /// Approves exactly this checked request, and returns
    /// the operation that binds its pair, listed in `coven_operations` under
    /// the kind `ApproveJoin` until the app acknowledges its outcome (E6).
    /// The write journals it, offline too, without checking it against the
    /// applied state: a pass checks it
    /// after catching up, and a refusal, such as this admin's demotion, is
    /// the operation's outcome. A pass claims one admission: the entry adding
    /// the new member with the invite's role, or rebinding the existing
    /// member's pair, and registering the request's device, its prefix
    /// carrying the joiner's copies of every store key. It waits, claiming
    /// nothing, while this device lacks a store key it must copy. Approval,
    /// once begun, finishes. A rejection is the operation's outcome, met
    /// before anything is claimed, and ends the invite as a decline
    /// does; it is never retried with a new entry. An admission too large
    /// for one slot is refused with `AdmissionTooLarge`. A request the invite no
    /// longer shows and an invite whose lifetime has ended fail with
    /// InvitationChanged.
    pub fn approve_join_request(&self, request: &JoinRequest) -> Result<OperationId, SyncError>;

    /// Declines an open invite's checked request. The write ends the invite,
    /// which leaves `coven_invites` with it; once it commits, a pass deletes
    /// the request, so the requester's join ends as declined, and takes back
    /// the storage access the invite granted. On S3 there is nothing to take
    /// back: the person deletes the invite's key in the provider's console,
    /// and coven forgets it (§14.3). A request the invite no longer shows, an invite whose approval has begun, and one whose lifetime has
    /// ended fail with InvitationChanged; an ended one leaves the list when
    /// coven writes its expiry.
    pub fn decline_join_request(&self, request: &JoinRequest) -> Result<(), SyncError>;

    /// Cancels an invite before anyone joins with it. The write ends the
    /// invite, which leaves `coven_invites` with it; once it commits, a pass
    /// deletes a waiting request, so the requester's join ends as declined,
    /// and takes back the storage access the invite granted. On S3 there is
    /// nothing to take back: the person deletes the invite's key in the
    /// provider's console, and coven forgets it (§14.3). An invite whose
    /// approval has begun, and one whose lifetime has ended, fail with
    /// InvitationChanged.
    pub fn cancel_invite(&self, invite: &InviteId) -> Result<(), SyncError>;
}

/// How the invited person reaches storage (§13.2).
pub enum InviteAccess {
    /// Dropbox, OneDrive or iCloud: the store is shared with
    /// this account.
    ProviderAccount { email: String },
    /// S3: a member key made in the provider's console (§20.10).
    S3AccessKey { access_key_id: String, secret_access_key: SecretText },
    /// S3: the key this device connects with, which coven reads from the
    /// device's custody into the invite, so the app never handles its
    /// secret; the invite names its id (§14.3). A device holding no S3 key
    /// fails the call with `StorageFailure::InvalidConfiguration`.
    HeldS3AccessKey,
    /// A store that a computer keeps: the computer lets the person in by the
    /// store's history, with no account and no key to give (§14.2).
    KeepingComputer,
}

/// How long an invite stays open after it is made (§13.2).
pub enum InviteLifetime {
    SevenDays,
    ThirtyDays,
}

/// One of this device's open invites, as `coven_invites` lists it (E4).
pub struct Invite {
    pub id: InviteId,
    /// Names the invite's pending record in `coven_pending` while its check
    /// or its grant waits or is refused.
    pub operation: OperationId,
    pub member: MemberId,
    /// Whether the invite admits a new person, and with which role, or a
    /// member's new keys.
    pub admits: Invitee,
    /// The access the invite grants: the account shared with, or the id of
    /// the S3 key it carries; never a secret (§14.3).
    pub access: MemberAccess,
    /// When the app's write made the invite, by this device's clock.
    pub made_at: SystemTime,
    /// The invite's lifetime after `made_at`, by the same clock.
    pub expires_at: SystemTime,
    /// Granting its access, waiting for its request or the app's decision,
    /// or approving.
    pub stage: InviteStage,
}

/// Whom an open invite admits, and what its approval gives them (§13.2). The
/// invite's code carries whom alone, as `InviteAdmits`.
pub enum Invitee {
    /// A new person, whom the approval adds to the store with this role.
    NewPerson { role: MemberRole },
    /// An existing member's new keys. The invite gives no role: the member
    /// keeps the one they have (§13.3).
    MemberKeys,
}

/// Where an open invite is (§13.2). The app offers approving and declining
/// only for a request that is `Waiting`.
pub enum InviteStage {
    /// Made by the app's write: a pass checks it again and grants its access,
    /// and then it shows its code. A refusal, or a grant that fails for a
    /// reason a retry can fix, is its pending record; cancelling ends it. A
    /// grant refused for a reason only a person can fix ends the invite
    /// (`InviteOutcome::SharingRefused`).
    Granting,
    /// The code to show as a QR code, again whenever the admin asks, and the
    /// checked request once one has arrived, waiting for the app's decision.
    Waiting { code: String, request: Option<JoinRequest> },
    /// Approval of `request` has begun and finishes without the app;
    /// approving, declining or cancelling fail with InvitationChanged.
    /// `binding` is the operation that binds the request's pair: the one
    /// `approve_join_request` returned, which `coven_operations` lists until
    /// its outcome is acknowledged.
    Approving { code: String, request: JoinRequest, binding: OperationId },
}

impl Invite {
    /// The statement that lists `coven_invites`, in the order the invites were
    /// made: the `invite` and `operation` columns `from_columns` decodes. An
    /// app composes it into its own reads.
    pub const LIST: &'static str;

    /// Reads `coven_invites`, in the order the invites were made, for a
    /// one-shot read: `handle.read(Invite::list)`.
    pub fn list(sql: SqlReadContext<'_>) -> Result<Vec<Invite>, DbError>;

    /// The same list, for a live query: `handle.subscribe(Invite::live())`.
    pub fn live() -> CovenRead<Invite, Vec<Invite>>;

    /// Decodes one invite from the `invite` and `operation` columns of a
    /// `coven_invites` row, for a statement that selects them beside other
    /// columns. `list` decodes each row this way.
    pub fn from_columns(invite: &[u8], operation: OperationId) -> Result<Invite, SyncError>;
}

pub struct JoinRequest {
    pub invite: InviteId,
    /// The stable id fixed by the invite, never chosen by the requester.
    pub member: MemberId,
    pub keys: MemberPublicKeys,
    /// The name the new device gave itself, for the admin to check.
    pub device_name: String,
    /// Who asks: a new person with the name they typed, which the approval
    /// shows, or a member's new keys. The request always names the person its
    /// invite admits: the inviting device refuses any other, as a failed
    /// check (§13.2).
    pub joiner: Joiner,
    pub provider_account_email: Option<String>,
    /// Computed from the invite id and `keys`; the requester's phone shows the
    /// same number (format.md D11).
    pub confirmation: ConfirmationNumber,
    /* private authenticated request record; construct only by receiving a checked request */
}

/// Six digits naming a request's keys, compared by the person approving and
/// the requester before an invite's or a pairing's request is approved
/// (§13.2). Displays as `041 778`.
pub struct ConfirmationNumber(pub u32);

/// A pairing's UUID, which names its request's path in an invite's place
/// (§13.2, format.md D10).
pub struct AddDeviceId(pub Uuid);

/// A pairing `add_device` made: what the screen that adds a device shows.
pub struct AddDevice {
    pub id: AddDeviceId,
    /// The code to show as a QR code, behind a tap. On S3 it carries the key
    /// this device connects with, so the new device asks for none: whoever
    /// sees it reaches the storage as this member until the key is replaced
    /// (§14.3).
    pub qr_code: String,
    /// The code to copy or share as text. It carries no key; on S3 the new
    /// device asks the person for theirs. On other providers it is `qr_code`.
    pub shared_code: String,
    /// 30 minutes after it was made, by this device's clock.
    pub expires_at: SystemTime,
}

/// Where a pairing is (§13.2). The app offers approving and declining only
/// for a request that is `Waiting`, and ends the pairing when its screen
/// closes, whatever its status.
pub enum AddDeviceStatus {
    /// Waiting for a request, then with the checked request, for the person
    /// to compare its number and decide.
    Waiting { request: Option<AddDeviceRequest> },
    /// The person approved `request`: its handover is on its way to the
    /// request's place, or there, waiting for the new device to register.
    Approved { request: AddDeviceRequest },
    /// The pairing has ended, its marker in place or on its way; the app
    /// shows how until it ends the pairing and forgets it.
    Ended(AddDeviceEnd),
}

/// How a pairing ended (§13.2).
pub enum AddDeviceEnd {
    /// This device applied the new device's add-device entry.
    Added { device: DeviceId, name: String },
    /// The person declined the request.
    Declined,
    /// The request failed a check, such as answering for another member or
    /// carrying keys history knows.
    Refused,
    /// 30 minutes passed by this device's clock first.
    Expired,
}

/// A checked pairing request, as `AddDeviceStatus` shows it (§13.2).
pub struct AddDeviceRequest {
    pub pairing: AddDeviceId,
    /// The name the new device gave itself, for the person to check.
    pub device_name: String,
    /// Computed from the pairing id and the request's keys; the new device
    /// shows the same number (format.md D11).
    pub confirmation: ConfirmationNumber,
    /* private authenticated request record; construct only by receiving a checked request */
}

/// The store and member ids, provider location and account, and sign-in requirement. Only an
/// invite returns a store name, captured when the invite was made.
pub fn decode_code_info(code: &str) -> Result<CodeInfo, CodeError>;

/// What an invite code tells, for the app to read before any sign-in and sign
/// in with `metadata.oauth_access` before `join_with_invite`. Refuses the
/// code as that call does: WrongKind for a restore or pairing code, Invalid
/// for one that doesn't decode (§13.2).
pub fn decode_invite_info(code: &str) -> Result<InviteInfo, CodeError>;

/// What a pairing code tells, for the app to read before any sign-in and sign
/// in with `metadata.oauth_access` before `join_with_pairing`. Refuses the
/// code as that call does: WrongKind for a restore or invite code, Invalid
/// for one that doesn't decode (§13.2).
pub fn decode_pairing_info(code: &str) -> Result<PairingInfo, CodeError>;

/// The sign-in that restoring `store` in place from `code` needs, `None` on
/// S3 and CloudKit, for the app to read before any sign-in and sign in with
/// before `CovenBuilder::restore_device`. Refuses the code as that call does:
/// WrongKind for an invite or pairing code, WrongStore for another store's
/// restore code, Invalid for one that doesn't decode (§13.1).
pub fn restore_sign_in(store: StoreId, code: &str) -> Result<Option<OAuthAccess>, CodeError>;

/// Bootstrap progress, using the same records before an open handle exists.
pub enum BootstrapStatus {
    /// Opening a database, with the open's steps as `CovenBuilder::open`
    /// reports them: the new installation's, whose first open runs every
    /// migration, before connecting; or, when `restore_device` finds the
    /// code's keys already installed, the store's own.
    Opening(Progress<OpenStep>),
    /// Connecting to storage, accepting provider access and sending a join
    /// request.
    Connecting,
    /// The request is sent; `confirmation` is the number the person
    /// approving compares: the admin, or for a pairing the person themselves.
    /// Reported once, however many checks the wait holds.
    WaitingForApproval {
        confirmation: ConfirmationNumber,
    },
    /// Loading the store from storage, with loading's steps (§13.4). A
    /// waiting join's scan for its keys is part of its wait; the check in
    /// which its keys open, in its admission, reports that scan. The join
    /// then publishes the store, reporting `Committing`, and reports the
    /// published store's loading from streaming on. A restore's registering
    /// follows the last.
    Loading(Progress<LoadStep>),
    /// Registering this device once the store is loaded: a restore's check of
    /// the access it reaches storage with, the registration, whose claim first
    /// reads the slots added since loading, and the recorded access that
    /// follows (§13.1). No count: the claim's reads aren't known until made.
    /// A join never reports it: its approval registered its device. A
    /// pairing reports it as a restore does.
    Registering,
    /// Keeping the member's keys and the device's credentials in custody and
    /// publishing the store, the last work before the handle opens; for a
    /// join, the work between finding its admission and loading. A
    /// replacement's swap and reopening, reported as `Opening`, come first;
    /// `restore_device` also removes the installation it replaced, on the
    /// blocking pool, with no count.
    Committing,
    Pending(Vec<PendingRecord>),
}

/// A step of loading a store from storage (§13.4), in the order they run. A
/// step runs only when it has work to do.
pub enum LoadStep {
    /// Reading slots for a copy of this member's keys, when the floor holds
    /// none: from the floor's first kept slot, slot 1 without a floor, or a
    /// join's invite, to the end. Counted in slots; the total is the end
    /// found once the first slot is read, and grows if slots land meanwhile.
    FindingKeys,
    /// Streaming one of the floor's snapshots, staging its rows as they
    /// arrive: the store's first, then each circle's the member reads.
    /// Counted in the snapshot's bytes.
    Streaming(Audience),
    /// Installing the staged snapshots' rows. Counted in tables: installing
    /// passes over each snapshot's tables once into a library with no rows, and
    /// twice into one with rows, whose load copies the rows first. Each pass
    /// counts each table once.
    Installing,
    /// Applying, in the same transaction, the slots from the snapshots'
    /// coverage to the load's target. Counted in slots.
    InstallingSlots,
    /// Reading the slots after the target. Counted in slots; the total is the
    /// end found before reading, and grows if slots land meanwhile.
    Reading,
    /// Applying the slots read, one transaction each. Counted in slots.
    Applying,
}

/// The member's S3 access key: entered on a new device, or held in an S3
/// pairing's QR code.
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: SecretText,
}

impl S3Credentials {
    /// Encode the key as it is saved beside a saved restore code.
    pub fn encode(&self) -> Result<SecretBytes, StorageError>;

    /// Read a key saved beside a saved restore code.
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError>;

    /// Refuse a key whose id or secret is empty (`InvalidConfiguration`):
    /// S3 needs both.
    pub fn validate(&self) -> Result<(), StorageError>;
}

/// Opens the store on a new device from the person's restore code, typed in.
/// S3 requires a key: Some(s3_credentials), entered separately, since no code
/// a person sees holds one. Other providers require None; the builder holds
/// its own sign-in when
/// `oauth_access` is present. A missing S3 key, a second key beside one the
/// code holds, or credentials for another provider fail before bootstrap with
/// BootstrapError::Sync carrying StorageFailure::InvalidConfiguration.
/// Before it registers the device, the restore records itself on the device,
/// and from then on only goes forward: dropping or failing the call, or a
/// crash, leaves it listed for `CovenBuilder::resume_restore`. A drop closes
/// the installation and ends the wait for a registration on its way, which may
/// still have landed: resuming settles its claim (§5.1), and sends the same
/// registration again only if the slot is empty (§11.6). Cancelling
/// waits for the registration, then ends the call with
/// `BootstrapError::RestoreRegistered`. A call that learns that an admin
/// removed the member, or that another device replaced its keys, ends the
/// restore and returns `Removed` or `MemberKeysReplaced`, cancelled or not.
/// A floor written after a removal doesn't hide it (§13.1).
/// A cancel or a registration refused ends it while nothing in storage names
/// the device as active. An ended restore removes everything it kept (§13.1).
/// Before the record,
/// a cancel or a failure removes the installation it loaded into. A store whose
/// unfinished installation holds a join's saved code is refused with
/// `StoreLockError::BootstrapPending` before anything changes (§13.4).
pub async fn restore_from_code(
    builder: CovenBuilder,
    code: &str,
    s3_credentials: Option<S3Credentials>,
    device_name: &str,
    on_status: impl Fn(BootstrapStatus),
    cancel: &watch::Receiver<bool>,
) -> Result<CovenHandle, BootstrapError>;

impl CovenBuilder {
    /// Restores this device's installation of `store` from the person's
    /// current restore code, for a device whose member keys were replaced
    /// (§13.1). The code must name `store`; its pair is checked against
    /// history before the store or keychain changes, so an old code fails
    /// with MemberKeysReplaced. The new device loads beside the old copy.
    /// Just before it registers, the restore records itself, keeping the
    /// code, with the S3 key inside it on S3, and the device name on the
    /// device, and on Dropbox and OneDrive the sign-in in the store's device
    /// credentials; from then on the store refuses opens with
    /// ReplacementUnfinished and the restore only goes forward. Once
    /// registered it swaps in; then the pair is committed, the old copy
    /// removed and the saved restore code rewritten. A failure before the
    /// record leaves the old copy unchanged; past it, a failure, or a failed
    /// key commit after the swap, leaves the restore for the next call, and
    /// cancelling waits for the registration, then fails with
    /// RestoreRegistered. A call that learns, before the swap, that an admin
    /// removed the member or that another device replaced its keys ends the
    /// restore instead and returns that error, cancelled or not. Retrying the
    /// call, or `resume_replacement`,
    /// finishes it. A replacement reset_device began is refused with
    /// ReplacementUnfinished, changing nothing. When custody holds the code's
    /// pair and applied history binds it, the store just opens, reporting the
    /// open's steps as `BootstrapStatus::Opening`. S3 credentials as for
    /// `restore_from_code`. `prepare` is the app's step on the new
    /// installation, one bulk write of its device-local tables
    /// (`CovenHandle::write_bulk`, E3), run after loading and before the
    /// record: what it writes takes the old copy's place with the new
    /// installation or not at all. A failed step fails the call before the
    /// record; a call that finds the restore recorded or the pair installed
    /// doesn't run it. The handle holds the device-reset notice (E5).
    pub async fn restore_device(
        self,
        store: StoreId,
        code: &str,
        s3_credentials: Option<S3Credentials>,
        device_name: &str,
        prepare: impl FnOnce(BulkSqlContext<'_>) -> CovenResult<()> + Send + 'static,
        on_status: impl Fn(BootstrapStatus),
        cancel: &watch::Receiver<bool>,
    ) -> Result<CovenHandle, BootstrapError>;

    /// Finishes this device's replacement of `store` past its record, as the
    /// call that began it would, `reset_device` or `restore_device`, from what
    /// it kept on the device: with neither the code nor a new sign-in
    /// (§19.3). On Dropbox and OneDrive it connects through the kept sign-in,
    /// or a sign-in this builder holds once it grants the location's access;
    /// with neither, or a kept one the provider refuses even after its one
    /// refresh, it fails with `OAuthError::Reauthorize` and the replacement
    /// stays unfinished. A store with no replacement past its record, or a
    /// connected reset whose kept device name is gone, fails with
    /// `BootstrapError::NoUnfinishedReplacement`.
    pub async fn resume_replacement(
        self,
        store: StoreId,
        on_status: impl Fn(BootstrapStatus),
        cancel: &watch::Receiver<bool>,
    ) -> Result<CovenHandle, BootstrapError>;
}

/// A saved restore choice, containing no secrets (§13.1).
pub struct SavedRestoreCode {
    /// The store's name as one of the person's devices last saw it: a label
    /// only, never used to find the store, which a rename made since no
    /// device of theirs had it open leaves unchanged.
    pub name: String,
    pub store_id: StoreId,
    /// Provider and account or location as the code holds them, without credentials.
    /// provider() identifies the provider; oauth_access() names its sign-in requirement.
    pub location: StorageConfig,
    /// Whether a separate S3 key was present when this entry was listed.
    pub has_s3_credentials: bool,
}

/// One store's saved entry, as listing found it (§13.1).
pub enum SavedRestoreEntry {
    /// An entry the app can pass to `restore_from_saved_code`.
    Readable(SavedRestoreCode),
    /// An entry coven can't restore from. The app offers to forget it.
    Unreadable {
        /// The store its keychain account names.
        store_id: StoreId,
        reason: UnreadableSavedCode,
    },
}

impl SavedRestoreEntry {
    /// The store this entry is saved under.
    pub fn store_id(&self) -> StoreId;
}

/// Why a saved entry can't be restored from (§13.1).
pub enum UnreadableSavedCode {
    /// Not a saved restore code coven reads: saved in another format, such as
    /// a bare restore code from before entries carried the store's name, or
    /// damaged. Includes a code whose storage location doesn't decode.
    Format,
    /// The code of another store than the one its account names.
    OtherStore,
    /// More than one of the app's keychain groups holds an entry for the store,
    /// so reading it by store id could give either.
    Ambiguous,
}

impl Coven {
    /// The saved entries of this installation's keychain service, in iCloud
    /// Keychain on Apple and in this phone's Block Store on Android, one per store,
    /// ordered by store id; empty when none are saved. An entry coven can't
    /// restore from is listed as `Unreadable`, never omitted, and never fails the
    /// call. A keychain read failure (the search, an entry's bytes or an S3 key's
    /// presence) fails the whole call, as does a restore-code account with no
    /// store id, `KeyError::RestoreCodeStoreId`.
    /// Platforms with neither iCloud Keychain nor Block Store return BootstrapError::SecureStorage(KeyError::Unsupported).
    pub async fn saved_restore_codes(&self) -> Result<Vec<SavedRestoreEntry>, BootstrapError>;

    /// Deletes the store's saved S3 key, then its restore code: from iCloud
    /// Keychain, and so from every one of the person's Apple devices, or from this
    /// phone's Block Store, leaving other phones' own (§13.1).
    /// Readable and unreadable entries alike; every keychain group's copy goes.
    /// Touches no store, storage or device's copy, and needs no open store or
    /// provider connection. Absent entries succeed; after a failure part way the
    /// store is still listed and calling again finishes. A later join, restore,
    /// reset or member-key replacement saves the entry again.
    /// Platforms with neither iCloud Keychain nor Block Store return BootstrapError::SecureStorage(KeyError::Unsupported).
    pub async fn forget_saved_restore_code(&self, store: StoreId) -> Result<(), BootstrapError>;
}

/// Opens the selected store on a new device from its current saved restore
/// code, in iCloud Keychain or Block Store (§13.1). On S3, uses supplied credentials when Some; None reads
/// the S3 key held separately alongside the code. An absent key fails with
/// BootstrapError::Sync carrying StorageFailure::InvalidConfiguration;
/// a keychain read failure is returned. Other providers require None and
/// their own sign-in.
/// Reads by store id, including a code or key refreshed since listing.
/// Returns None when the selected store's code is no longer saved.
pub async fn restore_from_saved_code(
    builder: CovenBuilder,
    saved: &SavedRestoreCode,
    s3_credentials: Option<S3Credentials>,
    device_name: &str,
    on_status: impl Fn(BootstrapStatus),
    cancel: &watch::Receiver<bool>,
) -> Result<Option<CovenHandle>, BootstrapError>;

/// Completes the provider's recipient acceptance using the encrypted invite
/// code before sending the join request. CloudKit acceptance uses coven-storage's
/// native adapter. If access is removed while joining, the provider's
/// permission failure reaches the app and an admin can invite again. Keys and
/// credentials are committed only once the join finds its admission, except a
/// Dropbox or OneDrive sign-in, kept on the device beside the code until the
/// join ends.
///
/// On the new person's device: makes their member keys and the circle the
/// admission will make for them, keeps the code in this device's keychain,
/// writes a join request to storage, and waits for approval. The request
/// carries `name`: the name the person typed, when the invite admits a new
/// person, or none when it admits a member's new keys, as the code's
/// `InviteInfo::admits` says, and the circle, named `circle_name`, with its
/// key's only copy sealed to the person's new keys. A `name` of the other sort
/// fails the call with `CodeError::WrongJoiner` before anything changes, and
/// one that differs from the unfinished join's saved request, or a device name
/// or circle name that does, with `SyncError::InvitationChanged`. Once it finds its admission, it commits the store's custody and
/// publishes the store, which no longer lists as a join, then loads it,
/// reporting `Loading`, and returns the open store. A failure while the
/// published store loads, its storage access lost among them, returns
/// `BootstrapError::Published` with the open handle: the store stays
/// published, its sync retries the load, and the app removes it as any store
/// (§13.2). A sign-in the builder holds to another Dropbox or OneDrive account
/// than the one the invite shared the folder with (`InviteInfo::shared_with`)
/// fails the call with `BootstrapError::WrongAccount`, keeping nothing of it
/// and leaving the join listed. Returns `None` when the request is declined,
/// the invite expires, or the join's access to the shared location is gone
/// before it finds its admission (a permission refusal or a missing location
/// at the acceptance, the request's creation or resend, or any read of the
/// request, the inviting device's marker or the slots; on S3 also a refused
/// key), the invited account's first acceptance of the share being refused
/// among them, including when it expired before the request was
/// sent, which then isn't. It also returns `None` when an admin approved this
/// device, a later approval gave the same member another pair, and storage no
/// longer carries a key copy for this device's pair (§13.2). Dropping the
/// call keeps the unfinished join for `resume_join`. Cancelling through
/// `control` before the request may have been sent unmounts a Dropbox folder
/// the join may have mounted, then removes the unfinished installation; an unmount that fails ends the call
/// with `BootstrapError::Cleanup`, `Cancelled` with the unmount's failure as
/// its `cleanup`, and keeps the join listed for another cancel. Cancelling once the request may have
/// been sent ends the call with `BootstrapError::JoinRequestSent`, keeping the
/// unfinished join, as dropping does; once the join has found its admission,
/// a cancel changes nothing, and the call publishes and loads the store. A store whose unfinished installation
/// holds a restore's record is refused with `StoreLockError::BootstrapPending`
/// before anything changes (§13.4).
pub async fn join_with_invite(
    builder: CovenBuilder,
    code: &str,
    name: Option<String>,
    circle_name: &str,
    device_name: &str,
    on_status: impl Fn(BootstrapStatus),
    control: &JoinControl,
) -> Result<Option<CovenHandle>, BootstrapError>;

/// The app's hold on a running join or pairing: cancel a join before its
/// request is sent, or a pairing before its restore records itself, or ask
/// it to check for approval often while the app shows the wait.
pub struct JoinControl { /* private */ }

impl JoinControl {
    pub fn new() -> Self;
    pub fn cancel(&self);
    /// While the guard lives, the join's wait between checks is at most the
    /// shortest interval held, counted from the end of its last check; a
    /// guard taken after that time checks at once. A check that finds the
    /// request still waiting counts toward the doubling, so a wait that
    /// resumes once the guard drops continues it. A provider cooldown still
    /// holds every check.
    pub fn check_often(&self, interval: Duration) -> SyncOftenGuard;
}

/// On the person's new device: asks one of their devices for their keys
/// with its pairing code, and restores from what it hands over (§13.2). S3
/// requires a key: the one the code holds, when it is the QR code, or else
/// Some(s3_credentials), entered separately. Other providers require None,
/// and the builder holds the person's own sign-in when `oauth_access` is
/// present. A missing S3 key, a second key beside one the code holds, or
/// credentials for another provider fail before anything changes with
/// BootstrapError::Sync carrying StorageFailure::InvalidConfiguration.
///
/// It makes the installation, sends the request with a pair it keeps only in
/// memory, reports `WaitingForApproval` with the confirmation number, and
/// checks the request's path as a join does, `control.check_often` included.
/// Once the handover opens, it restores exactly as `restore_from_code` does,
/// with the code's store, member and location, the pair the handover carried
/// and the key, reporting `Loading`, `Registering` and `Committing`, and
/// returns the open store. A pair that isn't the member's current one fails
/// as an old restore code does, with `SyncError::MemberKeysReplaced`. From
/// the restore's record on, the call is a restore: dropping or failing it
/// leaves it for `CovenBuilder::resume_restore`, and cancelling waits for the
/// registration, then fails with `BootstrapError::RestoreRegistered`, unless
/// it learns that the member was removed or its keys replaced, which ends the
/// restore with that error. Before
/// the record, cancelling through `control`, dropping or failing the call
/// removes the installation, whether or not the request was sent, and
/// cancelling fails with `BootstrapError::Cancelled`. Returns `None` when
/// the pairing ended before its handover opened: declined, closed, expired,
/// refused, or its showing device gone for good, including when it expired
/// before the request was sent, which then isn't. A store whose unfinished
/// installation holds a join's saved code or a restore's record is refused
/// with `StoreLockError::BootstrapPending` before anything changes (§13.4).
pub async fn join_with_pairing(
    builder: CovenBuilder,
    code: &str,
    s3_credentials: Option<S3Credentials>,
    device_name: &str,
    on_status: impl Fn(BootstrapStatus),
    control: &JoinControl,
) -> Result<Option<CovenHandle>, BootstrapError>;

impl CovenBuilder {
    /// The joins under way on this device (§13.2), ordered by store id, each
    /// as `decode_code_info` reads its saved code. A saved code coven can't
    /// read, or an installation whose settings can't be read, fails the call;
    /// neither is skipped. An unfinished installation
    /// that keeps neither a saved code nor a restore's record, and that no
    /// call holds, is deleted: a crash left it before its call wrote to
    /// storage (§13.4).
    pub async fn unfinished_joins(&self) -> Result<Vec<InviteInfo>, BootstrapError>;

    /// Continues an unfinished join from its saved code and the device name
    /// and name its saved request carries, as
    /// `join_with_invite` does. On Dropbox and OneDrive it connects through the
    /// sign-in the join kept, or a sign-in this builder holds, which replaces
    /// the kept one once it grants the location's access and is the account
    /// the invite was shared with (`BootstrapError::WrongAccount` otherwise,
    /// the kept one staying). With neither, or a
    /// kept one the provider refuses even after its one refresh, it fails with
    /// `OAuthError::Reauthorize` and the join stays unfinished. Returns `None`
    /// for the reasons `join_with_invite` gives, after deleting the kept
    /// sign-in and the saved code. A store with no saved code fails with
    /// `BootstrapError::NoUnfinishedJoin`.
    pub async fn resume_join(
        self,
        store: StoreId,
        on_status: impl Fn(BootstrapStatus),
        control: &JoinControl,
    ) -> Result<Option<CovenHandle>, BootstrapError>;

    /// The restores under way on this device (§13.1), ordered by store id,
    /// each as `decode_code_info` reads the code it recorded: restores that
    /// recorded themselves before registering the device and have not ended.
    /// A record coven can't read, or an installation whose settings can't be read,
    /// fails the call; neither is skipped. An
    /// unfinished installation that keeps neither a record nor a join's saved
    /// code, and that no call holds, is deleted, as `unfinished_joins` does
    /// (§13.4).
    pub async fn unfinished_restores(&self) -> Result<Vec<CodeMetadata>, BootstrapError>;

    /// Deletes the store's unfinished first installation from this device: its
    /// directory and this device's entries for it, including a join's saved
    /// code and sign-in or a restore's record. For an installation that can't
    /// resume, such as one whose settings can't be read
    /// (`BootstrapDirectoryError::Settings`). A join whose request was sent
    /// stays pending in the store until its invite expires or is declined,
    /// and a restore past its registration leaves this device registered with
    /// the store, as `Coven::discard_store` does. The person's saved restore
    /// code and S3 key stay. Fails with `BootstrapError::NoUnfinishedInstallation`
    /// when the store has no unfinished first installation, or a call holds
    /// it; repeating after a failure part way finishes the deletion.
    pub async fn discard_unfinished_installation(
        &self,
        store: StoreId,
    ) -> Result<(), BootstrapError>;

    /// Continues an unfinished restore from its record, as `restore_from_code`
    /// does: the code, with an S3 key in it on S3, and the device name. On
    /// Dropbox and OneDrive it connects through the sign-in the restore kept,
    /// or a sign-in this builder holds, which replaces the kept one once it
    /// grants the location's access. With neither, or a kept one the provider
    /// refuses even after its one refresh, it fails with
    /// `OAuthError::Reauthorize` and the restore stays unfinished. Cancelling
    /// ends it as `restore_from_code`'s cancel does. A store with no record
    /// fails with `BootstrapError::NoUnfinishedRestore`.
    pub async fn resume_restore(
        self,
        store: StoreId,
        on_status: impl Fn(BootstrapStatus),
        cancel: &watch::Receiver<bool>,
    ) -> Result<CovenHandle, BootstrapError>;
}

impl OAuthClients {
    /// Registers the access the app offers; None disables a sign-in. Coven
    /// sends the token requests with the builder's clock.
    pub fn new(dropbox: Option<DropboxClients>, onedrive_client_id: Option<String>) -> Self;

    /// Redirect token requests to an HTTP fake while retaining the real protocol.
    // Enabled by coven/test-utils.
    #[cfg(feature = "test-utils")]
    pub fn with_token_endpoint(mut self, endpoint: String) -> Self;
}

/// Dropbox access is fixed by the app registration, not an incremental scope.
pub enum DropboxAccess { AppFolder, FullDropbox }

/// One or both of the app's Dropbox registrations. There is no empty variant.
pub enum DropboxClients {
    AppFolder { app_key: String },
    FullDropbox { app_key: String },
    Both { app_folder_key: String, full_dropbox_key: String },
}

/// Access for this request. Dropbox callers supply the creation choice
/// explicitly, using the only registered access when one key is configured.
pub enum OAuthAccess {
    Dropbox(DropboxAccess),
    OneDrive,
}

impl OAuthAccess {
    /// The provider receiving this authorization request.
    pub fn provider(self) -> CloudProvider;
}
```

- Coven validates the complete callback URL and its state before exchanging the
  code. Missing, duplicate or mismatched callback fields fail sign-in. The
  sign-in deadline is five minutes on a monotonic timer. Dropping the future
  releases the presenter.
- Tokens have no local expiry deadline. Setup, bootstrap, operations, file
  transfers and sync use a token until the provider rejects it with HTTP 401.
- A rejected request refreshes once, commits the replacement to custody,
  then retries once. A failed refresh or second rejection reaches the caller.
- OAuth error codes distinguish the required action in token responses and
  checked redirects: invalid grants and interaction or consent requirements
  are `Authentication`; invalid client, scope, resource or request configuration is
  `InvalidConfiguration`; `server_error` and `temporarily_unavailable` are
  retryable `Network` failures. Only an `access_denied` redirect is `Denied`;
  native cancellation stays `Cancelled`. Other redirect errors are `Refused`.
  Token failures retain the original `ProviderResponse`; redirect failures,
  denial included, keep an `OAuthRedirectError` with the redirect's error code. Each prints
  only the status and the OAuth error code, never a description or other
  provider-supplied detail.
- Refresh and S3 key replacement leave restore codes untouched. Restore
  codes carry the storage location. No restore code a person sees carries an
  S3 key; only a restore's record does (§13.1). No restore code carries OAuth
  tokens.
- Token custody retains the client id and granted access. Refresh uses that
  registered client, including the chosen Dropbox key, and preserves granted
  access only when the provider omits a scope field. A returned scope field is
  authoritative: a missing required scope is `AccessNotGranted`, never a
  successful upgrade. Microsoft's scope field lists only the Graph
  permissions (`Files.ReadWrite.All`, `User.Read`, bare or under
  `https://graph.microsoft.com/`); it grants the requested `offline_access`
  by issuing a refresh token, so OneDrive tokens holding none are
  `AccessNotGranted`. A refresh reply without a new refresh token keeps the
  one it used.

Example, adding Ana's laptop by pairing. On her phone, while Add device shows:

```rust
let _often = handle.sync_often(Duration::from_secs(5));
let pairing = handle.add_device().await?;
// On S3 the QR code holds the key the phone uses; the shared code holds none.
show_blurred_qr_code(&pairing.qr_code);
offer_to_share(&pairing.shared_code);
let mut status = handle.follow_add_device(pairing.id);
loop {
    status.changed().await;
    let (status_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = status.next_blocking();
        (status, answer)
    })
    .await
    .unwrap();
    status = status_next;
    let Some(now) = answer else { break };
    match now? {
        Some(AddDeviceStatus::Waiting { request: Some(request) }) => {
            // "Add Ana's laptop?" with the number the laptop shows.
            if confirm(&request.device_name, &request.confirmation).await {
                handle.approve_add_device(&request).await?;
            } else {
                handle.decline_add_device(&request).await?;
            }
        }
        Some(AddDeviceStatus::Ended(AddDeviceEnd::Added { name, .. })) => show_added(&name),
        Some(AddDeviceStatus::Ended(_)) => show_ended(),
        _ => {}
    }
    if screen_closed() {
        break;
    }
}
// Closing the screen ends the pairing, whatever its status.
handle.end_add_device(pairing.id).await?;
```

On the laptop:

```rust
// Refuses a restore or invite code before asking for a sign-in.
let info = decode_pairing_info(&scanned)?;
let mut builder = coven.builder()
    .synced_tables(tables())
    .migrations(migrations())
    .oauth_clients(oauth_clients.clone())
    .clock(clock.clone());
if let Some(access) = info.metadata.oauth_access {
    builder.authenticate(access).await?;
}
// The QR code holds the key; a shared code needs it entered.
let s3_credentials = match info.metadata.cloud_provider {
    CloudProvider::S3 if !info.metadata.carries_s3_key => Some(ask_for_s3_access_key().await?),
    _ => None,
};
// The waiting screen shows the number; while it shows, the app holds
// control.check_often(Duration::from_secs(5)).
let control = JoinControl::new();
match join_with_pairing(
    builder,
    &scanned,
    s3_credentials,
    "Ana’s laptop",
    |step| show_step(step),
    &control,
)
.await?
{
    Some(handle) => show_store(handle),
    // "This code has ended": Ana opens Add device again for a new one.
    None => show_ended(),
}
```

With no other device at hand, Ana types her restore code instead:

```rust
let info = decode_code_info(&typed)?;
let metadata = info.metadata();
show_provider_location(&metadata.location);
let mut builder = coven.builder()
    .synced_tables(tables())
    .migrations(migrations())
    .oauth_clients(oauth_clients.clone())
    .clock(clock.clone());
if let Some(access) = metadata.oauth_access {
    builder.authenticate(access).await?;
}
// No restore code holds an S3 key.
let s3_credentials = match metadata.cloud_provider {
    CloudProvider::S3 => Some(ask_for_s3_access_key().await?),
    _ => None,
};
let handle = restore_from_code(
    builder,
    &typed,
    s3_credentials,
    "Ana’s laptop",
    |step| show_step(step),
    &cancel_rx,
)
.await?;
```

If the laptop has her saved entries instead, from iCloud Keychain, Ana chooses
from them:

```rust
let saved = coven.saved_restore_codes().await?;
let selected = match choose_saved_store(&saved) {
    SavedRestoreEntry::Readable(selected) => selected,
    // An entry coven can't read is offered only for deletion.
    SavedRestoreEntry::Unreadable { store_id, .. } => {
        coven.forget_saved_restore_code(*store_id).await?;
        return Ok(());
    }
};
let mut builder = coven.builder()
    .synced_tables(tables())
    .migrations(migrations())
    .oauth_clients(oauth_clients.clone());
if let Some(access) = selected.location.oauth_access() {
    builder.authenticate(access).await?;
}
let s3_credentials = if selected.location.provider() == CloudProvider::S3
    && !selected.has_s3_credentials
{
    Some(ask_for_s3_access_key().await?)
} else {
    None
};
match restore_from_saved_code(
    builder, selected, s3_credentials, "Ana's laptop", |step| show_step(step), &cancel_rx,
).await? {
    Some(handle) => show_store(handle),
    None => show_saved_code_removed(),
}
```

If Carol's laptop stopped with `MemberKeysReplaced`, it restores in place from the
code her phone shows, keeping its copy until the new one is ready. Her theme,
read from the old copy before the call, goes into the new one in the same swap:

```rust
// Refuses an invite or another store's code before asking for a sign-in.
let access = restore_sign_in(store, &scanned)?;
let mut builder = coven.builder()
    .synced_tables(tables())
    .migrations(migrations())
    .oauth_clients(oauth_clients.clone());
if let Some(access) = access {
    builder.authenticate(access).await?;
}
let handle = builder
    .restore_device(
        store,
        &scanned,
        s3_credentials,
        "Carol's laptop",
        move |sql| {
            sql.execute("INSERT INTO preferences VALUES('theme',?1)", [theme])?;
            Ok(())
        },
        |step| show_step(step),
        &cancel_rx,
    )
    .await?;
```

Example, Ana adding Carol. On Ana's phone:

```rust
let (invite, _, _) = handle
    .create_invite(
        MemberRole::Member,
        InviteAccess::ProviderAccount { email: "carol@example.com".into() },
        InviteLifetime::SevenDays,
    )
    .await?;

let mut invites: LiveQuery<_, CovenError> = handle.subscribe(Invite::live());
let mut sent = false;
loop {
    invites.changed().await;
    let (invites_next, answer) = tokio::task::spawn_blocking(move || {
        let answer = invites.next_blocking();
        (invites, answer)
    })
    .await
    .unwrap();
    invites = invites_next;
    let Some(open) = answer else { break };
    let found = open?.into_iter().find(|i| i.id == invite).map(|i| i.stage);
    match found {
        // A pass has granted its access and fixed its code.
        Some(InviteStage::Waiting { code, request: None }) if !sent => {
            send_to_carol(&code);
            sent = true;
        }
        // Only a request waiting for Ana is hers to decide.
        Some(InviteStage::Waiting { request: Some(request), .. }) => {
            // Ana asks Carol for the number her phone shows.
            if confirm(&request.confirmation).await {
                handle.approve_join_request(&request).await?;
            } else {
                handle.decline_join_request(&request).await?;
            }
            break;
        }
        _ => {}
    }
}
```

On Carol's phone:

```rust
// Refuses a restore or pairing code before asking for a sign-in.
let info = decode_invite_info(&scanned)?;
let mut builder = coven.builder()
    .synced_tables(tables())
    .migrations(migrations())
    .oauth_clients(oauth_clients.clone())
    .oauth_presenter(platform_sign_in_sheet);
if let Some(access) = info.metadata.oauth_access {
    builder.authenticate(access).await?;
}
// The waiting screen shows Carol's number; while it shows, the app holds
// control.check_often(Duration::from_secs(5)).
let control = JoinControl::new();
match join_with_invite(
    builder,
    &scanned,
    // The name Carol typed on the screen after she scanned the code.
    Some("Carol".into()),
    // The circle her admission makes for her, which her profile will name.
    "Carol's circle",
    "Carol's phone",
    |step| show_step(step),
    &control,
)
.await
{
    Ok(Some(handle)) => show_store(handle),
    Ok(None) => show_declined(),
    // Admitted and published: the store shows why it hasn't loaded yet, its
    // sync retries, and Carol can remove it like any store.
    Err(BootstrapError::Published { handle, .. }) => show_store(handle),
    Err(error) => return Err(error.into()),
}
```

When Carol's app next starts after closing while she waited:

```rust
// Each call consumes its builder, so each gets one configured as above.
let new_builder = || {
    coven.builder()
        .synced_tables(tables())
        .migrations(migrations())
        .oauth_clients(oauth_clients.clone())
        .oauth_presenter(platform_sign_in_sheet.clone())
};
// A join under way: show its waiting screen and continue it with the sign-in
// it kept. Only when that is gone or refused does Carol sign in again.
if let Some(join) = new_builder().unfinished_joins().await?.into_iter().next() {
    let store = join.metadata.store_id;
    let resumed = match new_builder().resume_join(store, |step| show_step(step), &control).await {
        Err(BootstrapError::OAuth(OAuthError::Reauthorize(_))) => {
            let mut builder = new_builder();
            builder.authenticate(join.metadata.oauth_access.expect("a sign-in join")).await?;
            builder.resume_join(store, |step| show_step(step), &control).await
        }
        resumed => resumed,
    };
    match resumed? {
        Some(handle) => show_store(handle),
        None => show_declined(),
    }
}
```

### E11 Keys and secrets

```rust
/// Initializing this device's member identity failed (E11).
pub enum IdentityError {
    /// Custody already holds member keys.
    AlreadyInitialized,
    /// Making the two key pairs failed.
    Crypto(CryptoError),
    /// Reading or persisting identity custody failed.
    Custody(KeyError),
    /// Initializing the identity panicked: a bug (E15).
    Bug(Bug),
}

impl MemberKeys {
    /// The public pair bound to a stable member id by admin entries.
    pub fn public_keys(&self) -> MemberPublicKeys;
    /// Encodes both private seeds for custody or a restore code (§13.1).
    pub fn to_secret_bytes(&self) -> SecretBytes;
    /// Restores both pairs from custody or a restore code.
    pub fn from_secret_bytes(bytes: &[u8]) -> Result<Self, MaterialError>;

    /// Make both member key pairs using the operating system's randomness.
    pub fn generate() -> Result<Self, CryptoError>;

    /// Sign bytes with the member's Ed25519 pair (§12).
    pub fn sign(&self, bytes: &[u8]) -> coven_crypto::Signature;

    /// Sign the digest of every object byte before the signature (Appendix D.3).
    /// Panics if the storage path is empty.
    pub fn sign_object(&self, path: &str, digest: &coven_crypto::ObjectDigest) -> coven_crypto::Signature;

    /// Sign a snapshot's exact kind, version and routing fields (D9).
    /// The prefix domain and path are bound separately from whole-object signing.
    /// Panics if the storage path is empty.
    pub fn sign_prefix(&self, path: &str, prefix: &[u8]) -> coven_crypto::Signature;

    /// Sign a write's cleartext prefix, sealed header chunk and part roots
    /// (D9), separately from the whole-object signature.
    /// Panics if the storage path is empty.
    pub fn sign_write_header(
        &self,
        path: &str,
        prefix: &[u8],
        header: &[u8],
        roots: &[[u8; 32]],
    ) -> coven_crypto::Signature;

    /// Open a store-key box, authenticating the exact path and opaque clear prefix.
    /// Format checks the recipient and opened identity; the caller checks the
    /// introduction commitment before accepting the candidate key.
    /// Panics if the storage path is empty.
    pub fn open_store_key(
        &self,
        path: &str,
        prefix: &[u8],
        sealed: &[u8],
    ) -> Result<StoreKey, CryptoError>;

    /// Open a circle-key box, authenticating the exact path and opaque clear prefix.
    /// Format checks the recipient and opened identity; the caller checks the
    /// introduction commitment before accepting the candidate key.
    /// Panics if the storage path is empty.
    pub fn open_circle_key(
        &self,
        path: &str,
        prefix: &[u8],
        sealed: &[u8],
    ) -> Result<CircleKey, CryptoError>;
}

impl MemberIdentity {
    pub fn member(&self) -> MemberId;
    /// Encodes the id and every held private pair, including pending and
    /// historical credentials. This custody encoding is not a restore code.
    pub fn to_secret_bytes(&self) -> SecretBytes;
    pub fn from_secret_bytes(bytes: &[u8]) -> Result<Self, MaterialError>;

    /// Bind a private pair to the stable id its admin entry names.
    pub fn new(member: MemberId, keys: MemberKeys) -> Self;

    /// Make both key pairs for an independently generated id (§10).
    pub fn generate(member: MemberId) -> Result<Self, CryptoError>;

    /// The active private pair: the one this device signs with and a
    /// restore code exports.
    pub fn keys(&self) -> &MemberKeys;

    /// A self-replacement's fresh pair, kept before its binding is published.
    pub fn candidate(&self) -> Option<&MemberKeys>;

    /// The held private pair whose sealing key is `sealing`. A copy names the
    /// exact credential it is sealed to, and opens only with that one, never
    /// with whichever pair is latest (§12.1).
    pub fn credential(&self, sealing: &SealingKey) -> Option<&MemberKeys>;

    /// Whether some held pair is exactly `keys`.
    #[cfg(feature = "test-utils")]
    pub fn holds(&self, keys: &MemberPublicKeys) -> bool;

    /// This identity keeping `candidate` for a self-replacement. A candidate
    /// already held stays held as a retired credential: its copies may exist.
    pub fn with_candidate(&self, candidate: MemberKeys) -> Self;

    /// This identity with the held pair `current` active, as replay's current
    /// binding selects it (§12.3). The previously active pair and any other
    /// candidate stay held as retired credentials. `None` when no held pair
    /// is `current`.
    pub fn activate(&self, current: &MemberPublicKeys) -> Option<Self>;

    /// This identity with its candidate retired: a replacement that never
    /// became current leaves its copies, so its pair stays held (§12.4).
    pub fn retire_candidate(&self) -> Self;

}

impl StoreKeyring {
    /// Encodes every opened store and circle key for custody (§12.4).
    pub fn to_secret_bytes(&self) -> SecretBytes;
    /// Reads custody bytes, rejecting malformed, duplicate or empty keyrings.
    pub fn from_secret_bytes(bytes: &[u8]) -> Result<Self, MaterialError>;

    /// Start with one opened store key. A keyring always holds a store key.
    pub fn new(key: StoreKey) -> Self;

    /// Keep an opened store key; a different key at the same id is an error.
    pub fn insert_store_key(&mut self, key: StoreKey) -> Result<(), MaterialError>;

    /// Keep an opened circle key, retaining its earlier keys too (§15.5).
    pub fn insert_circle_key(&mut self, key: CircleKey) -> Result<(), MaterialError>;

    /// An opened store key by identity, so older writes still open (§12.2).
    pub fn store_key(&self, key: KeyId) -> Result<&StoreKey, MaterialError>;

    /// All held store-key identities, including keys preceding a member's join.
    pub fn store_key_ids(&self) -> impl Iterator<Item = KeyId> + '_;

    /// All held keys for a circle, including concurrent and historical rotations.
    pub fn circle_key_ids(&self, circle: CircleId) -> impl Iterator<Item = KeyId> + '_;

    /// An opened circle key by its circle and identity (§15.5).
    pub fn circle_key(&self, circle: CircleId, key: KeyId) -> Result<&CircleKey, MaterialError>;
}

impl CovenHandle {
    /// Finishes work using store keys, removes them from custody, erases
    /// them from the held session and drops the provider connection.
    /// A failed custody removal retains the previous session and connection.
    /// A bug in the call's work, such as a panic in the app's custody, is
    /// `KeyError::Bug` (E15).
    pub async fn forget_store_keys(&self) -> Result<(), KeyError>;

    /// Keeps an app secret, such as an API token, in the same keychain and
    /// under the same access policy as coven's keys. Coven records the name in a
    /// separate keychain list before writing the value to its own entry, keeping
    /// the platform's per-secret size limit. Names are arbitrary strings, encoded
    /// into native account names without colliding with coven's entries.
    /// The list always includes every saved secret, even if the database is damaged.
    /// Failure or a crash between writes may leave an extra name; retrying is safe.
    pub fn set_host_secret(&self, name: &str, value: &str) -> Result<(), KeyError>;

    /// The secret, or `None` if it was never set.
    pub fn host_secret(&self, name: &str) -> Result<Option<String>, KeyError>;

    /// Deletes the secret before removing its name from the list; succeeds if absent.
    /// Failure or a crash between these steps may leave an extra name; retrying is safe.
    pub fn delete_host_secret(&self, name: &str) -> Result<(), KeyError>;
}

impl Coven {
    /// This device's secret, or `None` if it was never set. A device secret
    /// belongs to the device, not to a store: every store on the device reads
    /// the same one, and deleting a store leaves it.
    pub fn device_secret(&self, name: &str) -> Result<Option<String>, KeyError>;

    /// Keeps a device secret, such as a pairing with a speaker, in a
    /// device-only entry under the app's keychain service, with the same
    /// access policy as coven's keys. Coven records the name in the device's
    /// secret list before writing the value; a failure between the two may
    /// leave an extra name, and retrying is safe.
    pub fn set_device_secret(&self, name: &str, value: &str) -> Result<(), KeyError>;

    /// Deletes every listed device secret, then the list, as an app's reset of
    /// the device does; every store's entries and the person's stay. Absent
    /// entries succeed, so retrying after a failure finishes.
    pub fn delete_device_secrets(&self) -> Result<(), KeyError>;
}
```

- A store's host secrets go with the store; a device secret stays while any
  store comes and goes. Ana's Mac keeps its pairing with her kitchen speaker
  as a device secret, so a second store on the Mac casts to the speaker
  without pairing again
  ([§12.4](coven.md#124-custody), [Appendix D.6](coven.md#d6-where-secrets-live)).
  The device's own keychain keeps it, never iCloud Keychain or Block Store, so
  Ana's phone pairs on its own. Under `Coven::in_memory` device secrets live in
  the test's in-memory keychain, as every other entry does.

- A custody owner unlocks once at creation or open and retains the capability needed to
  persist through that session. Custom custody obeys the same lifetime:
  `persist` must reuse its unlocked derivation, and `close` erases it.
  Ana adding a historical key saves the changed keyring without another
  passphrase derivation. An empty session can acquire keys during setup.

```rust
/// What custody keeps: the store keys or the member's identity. Sealed:
/// coven alone says how each is named and encoded.
pub trait KeyMaterial: Clone + Send + Sync + 'static { /* sealed */ }
impl KeyMaterial for StoreKeyring {}
impl KeyMaterial for MemberIdentity {}

/// The app's own store for key material this device holds.
pub trait Custody<T: KeyMaterial>: Send + Sync {
    /// Called once at creation or open; None when this device has never held `T`.
    /// Retains the unlocked persistence capability until close.
    fn unlock(&self) -> Result<Option<T>, KeyError>;
    /// Keeps `material`, replacing what was kept.
    fn persist(&self, material: &T) -> Result<(), KeyError>;
    /// Removes what was kept, every copy of it included (§12.4); succeeds if
    /// nothing was kept.
    fn forget(&self) -> Result<(), KeyError>;
    /// Erases held memory after users finish; performs no persistence or IO.
    /// Fallible saves complete through persist before dependent work starts.
    fn close(&self);
}
```

### E12 Circles

- A circle's members add and remove its members ([§15.5](coven.md#155-running-a-circle)).
  Making, renaming, deleting and changing a circle's members are steps of an
  app's write, journaled offline too (E6). A new circle takes rows once its
  slot applies.
- Circle-changing calls return `SyncError` ([E5](#e5-storage-and-sync)), as member calls
  do ([E9](#e9-members-and-devices)). Validation uses the latest applied prefix:
  `Rejected(NotAllowed)` for authority, `Rejected(NoAdminLeft)` for the
  last-admin rule, and `Rejected(TargetGone(target))` for a removed or
  deleted member, device or circle. One the applied slots don't name yet is
  journaled, and the pass that reads on answers `TargetGone` as the
  operation's outcome if it is still absent ([§11.1](coven.md#111-the-steps)).
  The target retains its typed id. `StoreOwner` remains
  a separate provider constraint.
- Removing someone from a circle publishes one entry. Rotation follows in a
  later sync pass; it is not part of that operation (§12.2).

```rust
/// Circle calls borrowing the open store that owns their work (§15, E12).
pub struct Circles<'a> { /* private fields */ }

impl CovenHandle {
    pub fn circles(&self) -> Circles<'_>;
}

impl Circles<'_> {
    /// Makes a circle, in a write of its own (`CovenWrite::create_circle`).
    pub async fn create(&self, name: &str) -> Result<(CircleId, OperationId), SyncError>;

    /// Renames a circle, in a write of its own (`CovenWrite::rename_circle`).
    pub async fn rename(&self, circle: CircleId, name: &str) -> Result<Option<OperationId>, SyncError>;

    /// Deletes a circle, in a write of its own (`CovenWrite::delete_circle`).
    pub async fn delete(&self, circle: CircleId) -> Result<Option<OperationId>, SyncError>;

    /// Adds a store member, in a write of its own (`CovenWrite::add_circle_member`).
    pub async fn add_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError>;

    /// Removes a member, in a write of its own (`CovenWrite::remove_circle_member`).
    pub async fn remove_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError>;

    /// The circles this member is in, in circle-id order.
    pub async fn list(&self) -> CovenResult<Vec<Circle>>;

    /// The same circle-list query, live (E4).
    pub fn subscribe_list(&self) -> LiveQuery<Vec<Circle>>;

    /// A circle's members who are still in the store, in member-id order.
    pub async fn members(&self, circle: CircleId) -> CovenResult<Vec<CircleMemberInfo>>;

    /// The same query for this circle's members, live (E4).
    pub fn subscribe_members(&self, circle: CircleId) -> LiveQuery<Vec<CircleMemberInfo>>;

    /// Resets a circle from this copy; only the snapshot and writes that
    /// read the reset count in that circle, on this device too (§19.4).
    pub async fn reset(&self, circle: CircleId) -> Result<(), SyncError>;
}

impl CovenWrite<'_> {
    /// Makes a circle with this member as its first member and returns its id
    /// with the operation's. Any active member may. Its first key, the copy
    /// that hands it to this member and its introduction follow in a pass;
    /// rows go into it once its slot applies (§15.5). A name that isn't a
    /// valid name fails with `Format`.
    pub fn create_circle(&self, name: &str) -> Result<(CircleId, OperationId), SyncError>;

    /// Renames a circle. Its key, members and rows don't change.
    pub fn rename_circle(&self, circle: CircleId, name: &str) -> Result<Option<OperationId>, SyncError>;

    /// Deletes a circle with one admin slot. The deletion rule hides
    /// its rows permanently; there is no row-delete write (§15.9).
    pub fn delete_circle(&self, circle: CircleId) -> Result<Option<OperationId>, SyncError>;

    /// Adds a store member to the circle. They get its current and earlier
    /// keys, so they read its history. Rejoining devices reload skipped parts,
    /// using the snapshot and retained suffix (§15.7).
    pub fn add_circle_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError>;

    /// Removes someone and replaces the circle's key in the same entry, with
    /// a copy of the new key for each member who stays (§15.8). A member
    /// removing themselves while others stay fails with
    /// `Rejected(NotAllowed)`.
    pub fn remove_circle_member(
        &self,
        circle: CircleId,
        member: &MemberId,
    ) -> Result<Option<OperationId>, SyncError>;
}

pub struct Circle {
    pub id: CircleId,
    pub name: String,
}

pub struct CircleMemberInfo {
    pub member: MemberId,
    pub is_self: bool,
}
```

### E13 Migrations

- Coven migrates its own local tables automatically before the app's migrations; each internal
  migration is atomic ([Appendix C.1](coven.md#c1-covens-tables-in-the-apps-database)).
- The app's schema is a list of migrations numbered from 1 with no gaps.
- Opening runs every migration above the database's version in one
  transaction, so a failure leaves the schema as it was.
- Constructors declare the kind: `addition` or `breaking` for SQL,
  `addition_with` or `breaking_with` for code. Breaking constructors require
  `OldWrites::Convert(f)` or `OldWrites::Drop`; there is no implicit choice.
- Breaking constructors also take the synced tables the migration's schema
  starts from: each synced table the app declared for the version before it,
  as it declared it. The builder's `synced_tables` describe only the newest
  version; coven compares these to find each migration's kind (§18.1), and a
  device that rebuilds a circle below its version declares these at the older
  one (§18.3). Coven checks them against the schema the run has reached just
  before the migration's statements, under the same rules as the newest
  declarations. On a device that last opened at the version before it, they
  must also declare each table they name as that open did, and name each table
  that open declared and the app declares after the migration.
  A failed check fails the run as `MigrationError::Failed` for that migration.
  `Convert` handles eligible received late ordinary changes in version and
  causal order (§18.6;
  [`receive_matches_evaluation`](proofs/queue/CovenQueue/Conversion.lean)).
  - Local migration preserves every queued original record, including untried writes; tried uploads
    also retain their format and sealing keys ([`conversions_preserve_uploads`,
    `conversions_preserve_attempt`](proofs/queue/CovenQueue/Conversion.lean)).
  - Member-key slot cut-offs use the same data rule (§14.1).
  - Before invoking a callback, coven determines candidate schema admission and resolves each
    change's original generation source and replaced setters under §9.5. A dependent change never
    reaches the callback: retain its original write/row identity, generation, operation, names,
    scalar values and failed source identities as a frozen loss. A delete keeps its identity even
    without scalars. Recorded reads only govern readiness ([`dependent_change_not_converted`,
    `converted_change_matches_receiver`](proofs/queue/CovenQueue/Conversion.lean)).
  - One received interpretation, including one audience part, can contain converted changes and
    frozen originals. Conversion is independent of attempt status and preserves device, number,
    timestamp, authored read-through slot, row identity, generation, operation and original source
    identities. Renamed tables and columns retain their sources under the new names; frozen changes
    keep their old names and original cause ([`conversion_preserves_identity`,
    `convertChange_metadata`](proofs/queue/CovenQueue/Conversion.lean); reference and rename
    validation remain implementation obligations).
  - With `Drop`, keep each original change as a schema loss naming the breaking version and consume
    the write. No callback changes any upload record. Already frozen values and causes survive later
    raises ([`explicit_drop_preserves_values`, `conversions_preserve_frozen`,
    `lost_never_reconverted`](proofs/queue/CovenQueue/Conversion.lean)).
  - The author reloading after a competing raise uses the same per-change
    rule as peers. New writes use the atomically reloaded state; an implicit
    own read of an excluded original write creates no data dependence. Only
    the change's recorded data sources establish that dependence (§9.5). Whether a
    source counts is read from the rows and from the entries of past changes,
    which a snapshot carries and dismissing a loss leaves as they are (§9.5).
  - A failed callback aborts the receive or reload transaction, preserving
    the preceding committed values, losses, entries of past changes and applied slot.
    The upload queue remains unchanged on success and failure alike.
- Coven still classifies every migration (§18.1). Either kind mismatch returns
  `DbError::MigrationKindMismatch { version }` and rolls back the whole batch;
  local-only changes accept `addition`. A declaration that the app changed
  with no breaking migration returns the same error on a device that recorded
  the old one, when the first migration that device has to run is an addition
  (§18.3). A table that existed before the run, that the last open didn't
  declare, that has rows or that a breaking migration stopped syncing with none
  since to start it, and that no breaking migration of the run starts syncing returns
  `SchemaError::SyncStartsWithoutMigration` instead, and a table that the last
  open declared, that the database keeps and that the app no longer declares
  with no breaking migration of the run to stop it returns
  `SchemaError::SyncStopsWithoutMigration`, whatever the kinds of the pending
  migrations (§18.3). Reopening checks historical declarations
  against committed classifications before running new migrations.
- Coven lists the tables whose rows SQLite stores itself, with their columns,
  once as the open finds the store, once more when it had to create coven's
  tables, and once after each migration's statements. Coven uses that listing
  for the open's checks and for the temporary triggers that stop app SQL from
  changing a hidden rowid. Between two statements of a migration, coven also
  reads each table that the last statement created, and lists the tables again
  after a statement that altered one. Coven reads a virtual table's columns
  separately, and lists the tables again for each audience's copy and for a
  connection that opens after a statistics run changed SQLite's schema cookie.
  A new store's first run, which makes the whole schema, works the same way.
- As a migration statement runs, coven parses it once, and finds from it both
  whether the statement breaks (§18.1) and what it renames or drops. A run
  with a breaking migration parses its statements again as it makes its
  migration write, to match old names to new across the whole run.
- A breaking migration's changes to a circle's rows come only from that
  circle's rows and the store's, and its changes to the store's rows only from
  the store's: not from another circle, a local table, or coven's views of
  this device (§18.1). Before a run with a breaking migration commits, coven
  runs its migrations again per audience the device reads, over only that
  audience's rows and the store's, and compares (§18.3). A difference rolls
  the whole run back and fails as `MigrationError::Failed` for the run's
  newest migration, with the source
  `DbError::MigrationReadsAcross { table, audience }`.
- A converter sees only the values a change writes, or for a delete the cells
  it removes: an update carries no value it replaced (format D5.5), so a column
  a conversion adds to an update needs only the value it writes. A conversion
  that depends on a replaced value can't be written.
- A released converter keeps giving the same result for the same change: a
  snapshot's loader runs it again, and refuses a snapshot whose value it
  doesn't give (coven.md §18.6).
- A converted change keeps the references its columns carried, renamed
  with them. Changing a reference's value, or adding a column that is a
  reference, fails conversion and leaves application pending without a
  partial commit: the device can't know which generation of the parent the
  old write meant.

```rust
pub enum OldWrites {
    /// Convert eligible changes; never rewrite their original upload records.
    Convert(std::sync::Arc<dyn Fn(&mut RowChange) -> Result<(), DbError> + Send + Sync>),
    /// Retain original changes as frozen schema losses, including their values.
    Drop,
}

impl Migration {
    pub fn addition(version: u32, name: &'static str, sql: &'static str) -> Self;
    pub fn addition_with<F>(version: u32, name: &'static str, f: F) -> Self
    where
        F: Fn(&MigrationContext<'_>) -> Result<(), DbError> + Send + Sync + 'static;

    /// `starts_from`: each synced table the app declared on the version
    /// before this one, as it declared it (§18.3).
    pub fn breaking(
        version: u32,
        name: &'static str,
        sql: &'static str,
        old_writes: OldWrites,
        starts_from: Vec<SyncedTable>,
    ) -> Self;
    pub fn breaking_with<F>(
        version: u32,
        name: &'static str,
        f: F,
        old_writes: OldWrites,
        starts_from: Vec<SyncedTable>,
    ) -> Self
    where
        F: Fn(&MigrationContext<'_>) -> Result<(), DbError> + Send + Sync + 'static;
}

/// SQL access inside the transaction applying a migration (§18.3, E13).
pub struct MigrationContext<'connection> { /* private fields */ }

/// What one row change does (§4).
pub enum ChangeOp {
    /// Inserts the row.
    Insert,
    /// Changes columns of the row.
    Update,
    /// Deletes the row.
    Delete,
}

impl MigrationContext<'_> {
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> rusqlite::Result<usize>;
    pub fn execute_batch(&self, sql: &str) -> rusqlite::Result<()>;
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
    pub fn query<T, P, F>(&self, sql: &str, params: P, map: F) -> rusqlite::Result<Vec<T>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

/// One row change of a write record (§4).
pub struct RowChange {
    pub table: String,
    pub key: RowKey,
    pub op: ChangeOp,
    pub columns: Vec<ColumnChange>,
    /* private: original write/row/generation and authenticated data sources */
}

impl RowChange {
    /// Renames one column of the change.
    pub fn rename_column(&mut self, from: &str, to: &str);
}

/// One column of a row change: the value an insert or update writes, or the
/// cell a delete removes. An update shows no value it replaced (format D5.5).
/// A column that holds a reference also keeps, privately, which generation of
/// its parent the write named (§9.1).
pub struct ColumnChange {
    pub name: String,
    pub value: rusqlite::types::Value,
    /* private: written references and original setter-source identity */
}

impl ColumnChange {
    /// A column the conversion adds; it carries no references.
    pub fn new(name: impl Into<String>, value: rusqlite::types::Value) -> Self;
}

pub enum MigrationError {
    /// The versions aren't 1 to N in order.
    NotContiguous { position: usize, found: u32, expected: u32 },
    /// The database's schema is newer than this app; the app must update.
    SchemaTooNew { current: u32, supported: u32 },
    /// A migration failed, and the transaction rolled back.
    Failed { version: u32, name: &'static str, source: Box<DbError> },
}
```

Example:

```rust
fn migrations() -> Vec<Migration> {
    vec![
        Migration::addition(1, "initial", include_str!("migrations/001_initial.sql")),
        Migration::breaking(2, "rename_attachment_title", "ALTER TABLE attachments RENAME COLUMN title TO name",
            OldWrites::Convert(std::sync::Arc::new(|change| {
                if change.table == "attachments" {
                    change.rename_column("title", "name");
                }
                Ok(())
            })),
            // The tables as version 1 declared them; renaming a column that
            // isn't a key, audience or file column leaves them as they are.
            tables()),
    ]
}
```

### E14 Development tools

- A development tool is a call an app's own development builds use around
  coven, never part of the sync protocol. It opens no store, and it checks and
  records nothing about any store. An app enables these calls with coven's
  `dev-tools` feature; a release build leaves the feature off, so they are
  absent from it.
- Ana works on her app against a test bucket, `ana-dev`. Each time she resets
  her development library she wants it to start on an empty remote: a new
  store refuses a bucket holding anything else (§20.3). Before creating the
  new store she calls `empty_s3_bucket` with the location and key the store
  will connect with. It deletes everything the earlier stores left in
  `ana-dev`, their location marker included, and returns how many objects
  and unfinished uploads went.
- `empty_s3_bucket` first lists the bucket's root with delimiter `/`. Any
  object there other than the location marker `coven-location`, or any folder
  not named by a store id, refuses the call with
  `EmptyS3BucketError::OtherFiles` before anything is removed: the bucket
  holds files no store wrote, which emptying would destroy. Ana pointing the
  tool at her photo bucket by mistake gets that refusal.
- Otherwise it deletes every object in the bucket, whatever wrote it: every
  store's objects, upload temporaries, detection probes and the marker. It
  also aborts every unfinished multipart upload.
- It lists everything before removing anything, so the listing's page markers
  stay valid, and then lists again. Something still in the bucket means a
  device kept writing there while it ran, and the call fails with
  `StorageFailure::Conflict`.
- It takes the app's clock and id source, the ones the app gives
  `CovenBuilder`, and builds neither: Ana's tool and her app share one
  composition root (F.2).
- The location is validated as setup validates it (E5). A location that is not
  S3, an empty key, or an uncatalogued endpoint with no profile is refused
  with `EmptyS3BucketError::Storage`. Listing, aborting and deleting failures
  keep their provider cause there too.

Edge cases:

- The first failure stops the call. What it removed before then stays
  removed. Removal is idempotent: an object already gone counts as deleted,
  and an upload already finished or aborted counts as aborted. So calling
  again finishes the job, and a marker already deleted leaves the root
  holding only store folders, which the listing admits.
- In a versioned bucket, deleting an object leaves its earlier versions and
  a delete marker. The call leaves those: a member key may not delete
  versions. Only the bucket's own lifecycle or an admin removes them.
- It needs only what a member key already may do in the bucket (§20.10):
  list objects and uploads, delete objects and abort uploads.

```rust
/// What emptying an S3 bucket removed (E14).
#[cfg(feature = "dev-tools")]
pub struct EmptiedS3Bucket {
    /// Objects deleted.
    pub objects: usize,
    /// Unfinished multipart uploads aborted.
    pub uploads: usize,
}

/// Why an S3 bucket was not emptied (E14).
#[cfg(feature = "dev-tools")]
pub enum EmptyS3BucketError {
    /// The bucket's root holds something no store wrote: an object other
    /// than the location marker, or a folder not named by a store id.
    /// Nothing was removed.
    OtherFiles,
    /// The location or key was refused, or a request failed. Whatever was
    /// removed before the failure stays removed; emptying again finishes.
    Storage(StorageError),
}

/// Delete every object and abort every unfinished upload in an S3
/// location's bucket, whatever wrote them, and return how many of each went
/// (E14). A bucket whose root holds anything but stores' folders and the
/// location marker is refused with `EmptyS3BucketError::OtherFiles` before
/// anything is removed. The first failure stops it; calling again finishes.
/// Retained versions in a versioned bucket stay. It uses the app's `clock`
/// and `ids`, the ones given to `CovenBuilder::clock` and
/// `CovenBuilder::id_source`, and makes none of its own.
#[cfg(feature = "dev-tools")]
pub async fn empty_s3_bucket(
    location: StorageConfig,
    credentials: S3Credentials,
    clock: ClockRef,
    ids: IdSourceRef,
) -> Result<EmptiedS3Bucket, EmptyS3BucketError>;
```

### E15 Background work, panics and shutdown

- Work an app runs apart from the caller that waits for it, on tokio's
  blocking pool or as its own task, loses its panic. tokio keeps a task's
  panic in its `JoinHandle`, and a dropped handle discards it. Re-raising it
  at the join with `std::panic::resume_unwind` skips every cleanup the caller
  wrote for `Err`.
- `coven::task` turns such a panic into a `TaskFailed` value at the nearest
  join, so the caller's `Err` path runs. The caller reports a `Panicked`
  wherever it reports its own bugs; work nobody waits for reports to the
  app's bug sink instead, as the end of this section describes. A
  `Shutdown` is not a bug. The runtime dropped the work because the process
  is ending it.
- Ana's music app reads an album's tags on the blocking pool with
  `blocking("read the tags", ...)` while it imports the album. The tag reader
  panics on a damaged file with "tag table is empty". The call returns
  `Err(TaskFailed::Panicked(Bug { operation: "read the tags", message: "tag
  table is empty" }))`. The import removes its staged files, as on any other error,
  and the app reports the bug. Had the panic been re-raised, it would have
  unwound through the import and left the staged files behind.
- A `Bug` names where in the code the panic began, in its `location`: the
  file, line and column. Without it the app's crash report would say what
  broke but not where. Only the panic hook's log line, kept apart from the
  report, would say. The tag reader's bug above comes back with `location:
  Some(SourceLocation { file: "src/tags.rs", line: 88, column: 9 })`.
- A panic's payload holds only its text. Where the panic began reaches only
  the process's panic hook. So each of coven's catches marks its thread
  while its work runs. A hook coven adds once, in front of the app's own,
  writes where a panic began into the panicking thread's mark, then calls
  the app's hook. The catch takes the place back with the payload. A panic
  unwinds only on the thread that raised it, so with many threads each
  catch reads only its own thread's panic. A panic outside every catch of
  coven's goes to the app's hook alone.
- A `Bug`'s `kind` says how it showed itself: `Panic` for work that
  panicked, `Found` for a bug code found without one (`Bug::new`). An app
  that reports only the bugs its catches hand it misses a panic on a thread
  no catch runs on, such as a dependency's own. Every panic passes through
  the process's panic hook as it begins. So the app can report each panic
  once, from its own hook, and report only the `Found` bugs its calls and
  its bug sink hand it. `catching_operation` tells that hook the operation
  of the innermost catch of coven's on the panicking thread, or `None`
  outside every catch, so the report says what the work was doing.
- Ben's app reports panics from its hook. The sync loop's panic, later in
  this section, reaches his crash reporter from the hook as "the sync loop
  panicked". The bug sink then hears a `Panic`, and only logs it.
- `blocking` runs a closure on the blocking pool. `caught` runs a future
  inline and catches a panic in any of its polls: one message of a
  long-lived loop fails with its `Bug`, and the loop serves the next.
  `caught_sync` does the same for a synchronous call, such as a callback
  foreign code calls. Unwinding out of an `extern "C"` function ends the
  process, so such a callback catches the panic and answers with its own
  failure value. Work run as its own task or on the blocking pool runs
  under such a catch on its own thread, so its bug, place included, comes
  back through the join as a value.
- `joined` waits for a task spawned as `tokio::spawn(caught(operation,
  work))`, and gives its bug as `TaskFailed::Panicked`. A task whose work
  runs under `caught` fails its join only when its runtime ends it.
  `TaskFailed::of_join` reads any other join. A panic that reached the
  join uncaught gives a `Bug` whose `location` is `None`, since no catch of
  coven's saw it begin.

A runtime that shuts down drops the work it has not finished, and coven's own
calls run work the same way: database calls and file work on the blocking
pool, and calls that must finish even when their caller stops waiting, such
as closing a store, as their own task. A runtime shutting down is not a bug,
so such a call ends with a `Shutdown` in its error instead of a panic.

- Ana's music app waits for an operation's outcome with `operation_outcome`
  (E6). A test of the app opens the store on its own runtime and ends while
  that wait's query is still reading. The query's next read goes to a blocking
  pool that runs nothing more, and `operation_outcome` fails with a
  `SyncError::Shutdown(Shutdown { operation: "live query", outcome:
  ShutdownOutcome::NotRun })`. Had coven panicked there, the test process
  would have aborted.
- `Shutdown.outcome` says how far the work got, so whether a write took
  effect. tokio can't stop a closure on the blocking pool once it has
  started, so the pool only drops a closure it never ran: `NotRun`, and
  nothing the call would change changed. Every database call, coven's file
  work and the custody work that opening, deleting and the saved restore
  codes do run this way.
- A task the runtime drops stops at whichever wait it is at: `Unknown`, and
  what the call would change may be changed in part. Closing a store or a
  read-only handle, `create_store`, storage setup, unlocking store keys,
  `forget_store_keys`, `replace_member_keys`,
  `use_access_key` run as their own task. Their
  caller reads the state again before relying on it: whether the store is
  listed, or what `storage_config` and the key state say.
- The error that carries the `Shutdown` is the call's own:
  `DbError::Shutdown` for a database call, `FileError::Shutdown` for file
  work, wherever a disk failure would appear, and a `Shutdown` variant of
  `CovenError`, `KeyError`, `SyncError`, `StorageSetupError`,
  `StoreKeyUnlockError`, `StoreCreationError`, `StoreDeletionError` and
  `BootstrapError` for the calls above; `UseAccessKeyError` keeps
  `SyncError`'s in `Sync`. `SyncError` takes a database call's
  `Shutdown` as its own and reports it as `LocalFailure::Shutdown`, which
  clears by itself: the next process runs the work again, and a slot whose
  application it stopped is not blocked (§19.1).

Coven's own calls turn a panic in their work into a value the same way. A
panic is a bug, in coven or in the app's callback, and the call's error
carries it as `Bug`: `DbError::Bug` for a database call, `FileError::Bug`
for file work, and a `Bug` variant of each error that has a `Shutdown` one.
`SyncError` reports it as `LocalFailure::Bug`.

- Ana's app writes a note with `write`, and its closure panics on a note
  with no title: "note 43 has no title". The write's transaction rolls back,
  the bytes it staged are removed as after any failed write, and `write`
  returns `Err(DbError::Bug(Bug { operation: "write", message: "note 43 has
  no title" }))`. The next write runs on the same writer. Had the panic
  unwound, it would have ended the app's task that called `write`, skipping
  the cleanup the app does on an error.
- A file removal that fails after such a write joins the bug as
  `DbError::FileCleanup`, as it joins any failed write's error, so neither
  failure is lost.
- CloudKit calls each operation's callbacks on its own queues, where a
  panic unwinding out would end the process. Each callback catches its
  panic, and the first panic in any of an operation's callbacks, such as a
  record's progress or the operation's completion, answers the request with
  `StorageError::Bug`. The completion still runs its own work, such as
  removing the operation's staged asset files.
- A panic as an HTTPS request hands its body to the connection, such as
  in the progress reader that hears the bytes go, fails that request with
  `StorageError::Bug`. Unwound into the connection, it would end the
  exchange with what reads as a network failure, which the caller retries.
- A panic in one of coven's own SQL functions, such as `coven_key`, fails
  the statement that called it and the app's call with `DbError::Bug`, its
  message kept. rusqlite alone reports such a panic as an error that says
  only "unwinding panic". A function changes nothing, so the handle goes
  on.
- Setting up storage and forgetting the store keys hold the running
  connection's passes while they work. A panic in that work fails the call
  with the bug and lets the passes run again, as a failure does. Unwound,
  it would leave sync held until the store closes.
- A panic in one of `prepare_device_only`'s downloads fails the call with
  `DeviceOnlyError::Bug`, and the call removes every copy and folder it
  made before it returns, as after any failure. Unwound, it would leave
  them on disk until the store's next write.

An error that keeps another failure takes the bug that failure carries as
its own `Bug`, never under a disk, lock, storage or custody label, so the
call's own error says it was a bug.

- File and lock work: `StoreLockError::Bug` for taking a store's lock,
  `StoreListError::Bug` for listing the stores, `KeyError::Bug` for
  custody's file work, `LocalFileError::Bug` for reading a file on this
  device, and `StorageError::Bug`, whose failure is `StorageFailure::Bug`,
  for a provider request's local work.
- Each error that keeps one of those, or another call's error, does the
  same: `DbError`, `IdentityError`, `SettingsError`, `CovenError`,
  `SyncError`, `StorageSetupError`, `FileReadError`, `CopyPathError`,
  `DeviceOnlyError`, `BootstrapDirectoryError`, `BootstrapError`,
  `StoreCreationError`, `StoreDeletionError`, `StoreKeyUnlockError`,
  `UseAccessKeyError` and `ReadOnlyOpenError`.
- `CovenError` keeps a database call's bug as
  `CovenError::Database(DbError::Bug)`, as it keeps the call's other
  failures, and a sync step's bug as `CovenError::Bug`.

Work nobody waits for has no caller to return its bug to. A store's
long-lived workers run that way: its sync loop, a connection attempt, the
upload worker, the account follower, the invite expiry, the network follower
and a read-ahead. So does work a call runs as its own task once its caller
stops waiting, such as closing a store. Such a bug goes to the app's bug sink, which the app passes
to `Coven::new`, usually its crash reporter; every store and call of that
`Coven` reports there. The sink has no default. An app that wants its bugs
only logged passes `LoggedBugs`, which logs each at error. Without the sink a
worker's panic would end it unseen, and the work it served would wait for it
forever.

- Ben pulls to refresh the Household store on his phone, and the sync loop's
  pass panics reading slot 412 with "a chunk runs past the slot's end". The
  app's bug sink hears `Bug { operation: "the sync loop", message: "a chunk
  runs past the slot's end" }`. The last pass is recorded failed with the
  bug, so the sync status shows it, and sync stops. Ben's retry is answered
  `Failed` with `SyncError::WorkerFailed` carrying the bug, and a later
  `start_sync` fails with the same `WorkerFailed`. So does a command the
  loop had taken or not yet taken as it panicked, such as a `stop_sync`
  closing it: the loop catches its own panic while it still holds them,
  records the bug, and only then answers them. The sink heard the bug
  already, so Ben's app shows these and reports neither.
- Each worker's owner ends the work it served, so nothing waits on a worker
  that is gone. The sync loop and a connection attempt do as above, and
  answer every waiting retry with `WorkerFailed`, those the panicking pass
  took among them. The upload worker's panic halts sync the same way: the
  last pass is recorded failed with the bug, which a pass the halt met,
  ending after it, doesn't write over, sync stops, the connection's
  owner ends on it, and every retry, `retry_uploads_now` and start fails
  with `WorkerFailed` until the store reopens. Sync never runs on with
  writes going out while files stay queued with no worker to send them; the
  queued files wait with sync not running beside the failed state. The panic
  of the account follower, which connects again at an iCloud account change,
  halts sync in the same way, as coven would hear no later change. When a
  failed handle ends the upload worker instead, each `retry_uploads_now`
  hears that failure. The invite expiry, the
  network follower and a read-ahead only report: the next open writes the
  expiries that passed, the network shows as last heard until the store
  closes, and the next read fetches what the read-ahead would have.
- A worker that doesn't end can still fail on a bug. Ben's app asks
  `retry_uploads_now`, and a database call in the upload run serving it
  panics. The worker sends the bug to the sink and goes on; the retry, and
  every other one that run serves, is answered `WorkerFailed` with the
  bug. The retries waited on the worker's work, so the bug is the
  worker's to report, once.
- A worker that doesn't end can also fail on something that is no bug: a
  database read of the upload run, of the pins coven keeps, or of the bound
  uploads. The worker writes that failure as how the last pass ended, so the
  sync state shows it instead of every queued upload only waiting, and goes
  on. A write of that which fails has failed the handle, which ends the
  worker.
- A call's `Bug` is always a bug its own work hit, and its caller is the
  one that reports it. A bug coven has already reported comes back to later
  calls under a variant naming the work it failed: `SyncError::WorkerFailed`
  for a worker's, and `DbError::StoreFailed` for a handle's, below. Were
  both `Bug`, an app would report one bug once for each call that repeats
  it, or guess from their text which ones are the same.
- A failure such a worker records, answers a retry with, or ends on may
  carry a bug: a database call in the loop's pass that panicked returns
  `DbError::Bug`, and the loop records it as the pass's failure. No caller
  hears of it, so that bug goes to the sink too, once. So does a bug in any
  other database call the sync loop or a connection attempt makes on its
  own: writing what a retry would do, beginning a pass, writing the last
  pass, or saving the connection's wait. Such a write answers the retries
  waiting then with its failure, and the worker stops as on any failure
  of its own write. A sync loop that stops so answers every later command
  with why: `WorkerFailed` for a bug, and otherwise its write's failure,
  which has failed the handle. A loop answers `DbError::StoreClosed` only
  once its store's closing ended it, and `SyncError::NoStorage` once its
  connection was released. So a pass's failure, in the sync status or a retry's
  answer, is never the app's to report. `CarriesBug::bug` finds the bug an
  error carries, itself or through the failure it keeps, and none in
  `WorkerFailed` or `StoreFailed`.
- A live query ends when its run panics or sqlive panics while comparing or
  cloning its result. `next_blocking` returns `DbError::Bug` once, then `None`,
  as for a closed store.
- Coven's blocking runner also drops the query after a task panic and returns
  the bug. A shutdown that drops the task before it starts ends the
  subscription and returns `DbError::Shutdown`.
- The calls that run as their own task, above, run with `spawn_completing`,
  as do stopping sync, `rotate_key` and an administrative operation's
  submission. A caller still waiting gets the bug in the call's error. Once
  none is, the bug goes to the sink, as does a bug the call's error carries.
- Every database call runs on the blocking pool with `blocking_completing`:
  a read, a write, a live query's run and its processing, staging files,
  opening and closing a store, reading a store's name for its listing and
  a reset's discarded database, and reading a file on this device for its
  upload. Ana's app drops a write's future while
  the write runs, and its closure panics with "note 43 has no title". The
  write rolls back and returns `DbError::Bug` to no one, so the sink hears
  `Bug { operation: "write", message: "note 43 has no title" }`.
- Coven's file work runs the same way: listing the stores and their
  recorded deletions, taking a store's lock, each write and sync of a
  staged or cache file, flushing a commit's batch of files, the folder work
  of `prepare_device_only`'s copies, and removing a replaced installation.
  A caller still waiting gets `FileError::Bug`, or the error that keeps it;
  once none is, the bug goes to the sink.
- So does the keychain and custody work of coven's other calls: listing
  the stores, `discard_store`, `storage_config`, the saved restore codes,
  opening a store's custody and owners, creating a store's custody,
  reading a read-only open's saved credentials, closing custody, recording,
  finishing and forgetting a deletion, and undoing a cut storage setup.
  Ana's app asks for `saved_restore_codes` and drops the call when its
  screen closes, and the keychain read panics. The sink hears `Bug {
  operation: "list saved restore codes", .. }`. Coven runs none of its own
  work with `blocking`.

A panic can also leave state half-changed: a lock held as it unwinds is
poisoned, and code that SQLite calls can't fail at all. What coven does
depends on whose state it is. State of one open store that a panic may have
left wrong fails that store's handle with the bug. The store's call whose
work hit it returns it as `DbError::Bug`; one hit outside the store's calls
goes to the sink. Every later call and live query fails with
`DbError::StoreFailed`, carrying the same bug, until the store reopens, as
for the other failures that fail a handle ([§4](coven.md#4-writing-locally)). The bug has
reached its one reporter, so the app shows `StoreFailed` and doesn't report
it. State the whole process shares ends the process. Elsewhere a panic leaves
nothing half-changed, by how the state changes.

- Dan's app writes a note, and a bug in coven's SQL authorizer panics while
  it judges the `INSERT`. SQLite's authorizer can't fail, and what the
  authorizer was recording may be half-changed, so it refuses that statement
  and every later one on its connection. The write fails with
  `DbError::Bug(Bug { operation: "authorize a statement", .. })`, which
  Dan's app reports. The handle fails with the same bug: Dan's next read
  fails with `DbError::StoreFailed` carrying it, which his app only shows,
  and the app reopens the store.
- A hook SQLite calls as a write's transaction changes a row, which
  records the row for sync and for live queries, can't fail. A panic in it,
  which rusqlite drops, and a read of the row's values that fails are kept
  by the hook, and the transaction rolls back with `DbError::Bug` or the
  read's error rather than committing what the hook missed. The next write
  goes on. Only a virtual generated column, which keeps no value, reads as
  absent.
- A panic while the handle's live-query state is held may have left a live
  query untold of a commit. The panic reaches whatever ran it, as any panic
  does. The next use of that state fails the handle with a bug naming it,
  `Bug { operation: "the handle's live queries", .. }`, and each live query
  returns `StoreFailed` with it as its last result, as every later call
  does. A panic after a write commits, as it tells its live queries, fails
  the handle at once, with that panic's own bug. The write's changes stay
  committed, the write returns the bug as `DbError::Bug`, and every later
  call returns `StoreFailed`.
- The registry of the store locks this process holds is shared by every
  store, and its changes check its rules as they go. A panic partway ends
  the process: no one store's handle covers it. A lock's drop that finds
  the registry breaking a rule ends the process the same way, without a
  panic.
- Every other lock coven takes guards state that each change leaves whole
  before anything in it can panic, such as a set it adds a name to or an
  option it takes, so a poisoned lock is used as it is.

Edge cases:

- After a panic, `caught` drops the future at once, inside a catch of its
  own. A drop that panics on state the first panic left behind is logged at
  error and does not unwind into the caller.
- A panic's payload whose own drop panics is dropped the same way, by every
  helper. So none of them unwinds into its caller.
- A payload that is not text, thrown with `std::panic::panic_any`, gives the
  message "a panic whose payload is not text".
- A bug coven finds without a panic, such as a transfer that lost its place
  in its object's entry, names the line that found it (`Bug::new`).
- A bug's `location` is `None` when coven's hook didn't see the panic
  begin. `std::panic::resume_unwind` calls no hook, so a payload resumed
  from a panic elsewhere has no place. Neither does a panic after the app
  replaced the process's hook with one that doesn't call the hook it
  replaced (`std::panic::take_hook`). coven logs a warning for each such
  bug, so a hook set that way shows.
- A catch entered while its thread is already unwinding, such as in a
  `Drop`, doesn't add coven's hook: std refuses to set a hook from a
  panicking thread. The next catch on a thread that isn't panicking adds
  it.
- A catch inside another names its own panic. The outer catch's mark is
  kept aside while the inner one runs, and put back as it ends.
- A panic that work handles itself inside a catch of coven's, such as a
  task tokio runs and catches on the catch's own thread under `block_on`,
  never reaches the catch, but `catching_operation` still names the catch
  as the hook runs.
- tokio reports an aborted task and a task its runtime dropped the same way.
  `joined` and `TaskFailed::of_join` give `Shutdown` with
  `ShutdownOutcome::Unknown` for both; `blocking` gives
  `ShutdownOutcome::NotRun`.
- A store's background workers, such as the upload worker, that the runtime
  dropped have stopped, which is all closing waits for: closing goes on.
- Dropping the future `blocking` or `joined` returns does not stop work
  already spawned: it runs to its end, and its result or panic is dropped.
  Dropping a `spawn_completing` or `blocking_completing` future does not
  stop its work either, and its panic goes to the bug sink, as does a bug
  its error carries. Work that already answered, its answer unread when
  the future drops, reports that answer's bug as the future drops.
- A bug sink whose `report` panics is logged at error; its panic goes no
  further, since nothing above it would catch it.
- Coven's own values never panic as they drop: one dropped during an
  unwind that panicked again would end the process. What a drop finds
  wrong fails the store's handle instead: a write transaction whose hooks
  SQLite won't let go of, a staged or cache file's name released that no
  holder reserved, or a transfer whose file lost its entry in flight. A bug
  a drop finds goes where a panic's does: to the store's call the drop runs
  in, as `DbError::Bug`, or, outside the store's calls, as for a transfer
  dropped on the upload worker's task, to the sink.
- A store's call whose work hits a second bug returns the first, and the
  sink hears the second, so neither is lost. The handle keeps the first
  bug that failed it.

```rust
// These items are in `coven::task`, not at coven's root.

/// Why work apart from its caller gave no result (E15).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TaskFailed {
    /// The work panicked: a bug, which the caller reports.
    Panicked(Bug),
    /// The runtime it ran on is shutting down and dropped it before it
    /// finished. Not a bug: the process is ending the work.
    Shutdown(Shutdown),
}

/// Work that panicked, or that code found wrong without a panic: a bug in
/// it, not a failure its caller can act on (E15). `Bug` displays a `Panic`
/// as "{operation} panicked: {message}" and a `Found` bug as "{operation}
/// found a bug: {message}".
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub struct Bug {
    /// What the work was doing, as its caller named it.
    pub operation: &'static str,
    /// The text the panic carried (`panic_message`).
    pub message: String,
    /// Where the bug showed itself: where the panic began, or where the code
    /// that found the bug made it (`Bug::new`). `None` for a panic no catch
    /// of coven's saw begin: one that reached a join uncaught
    /// (`TaskFailed::of_join`), or one resumed with
    /// `std::panic::resume_unwind` from a panic elsewhere.
    pub location: Option<SourceLocation>,
    /// Whether the bug showed itself as a panic or code found it.
    pub kind: BugKind,
}

/// How a bug showed itself (E15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BugKind {
    /// Work panicked. The process's panic hook saw the panic begin, so an
    /// app whose own hook reports every panic has reported this one.
    Panic,
    /// Code found state its guarantee rules out, without a panic
    /// (`Bug::new`). No hook saw it: whoever the bug reaches reports it.
    Found,
}

impl Bug {
    /// The bug code found in `operation` without a panic, such as state a
    /// `Drop` finds wrong, located where this is called. Its kind is
    /// `BugKind::Found`.
    #[track_caller]
    pub fn new(operation: &'static str, message: impl Into<String>) -> Self;
}

/// The operation of the innermost catch of coven's running on this thread,
/// or `None` outside every one: for the app's own panic hook, to say what
/// the panicking work was doing. It never panics, so a hook can call it.
pub fn catching_operation() -> Option<&'static str>;

/// Where in the code a bug showed itself: the file, line and column of the
/// panic, or of the code that found the bug and made it. Shown as
/// "{file}:{line}:{column}".
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceLocation {
    /// The source file, as the compiler named it.
    pub file: String,
    /// The line in it, from 1.
    pub line: u32,
    /// The column in that line, from 1.
    pub column: u32,
}

/// Work its runtime dropped as it shut down, before the work finished (E15).
/// Not a bug: the process is ending the work. Shown as "{operation} did not
/// run: its runtime is shutting down", or "{operation} may have run in part:
/// ..." for `Unknown`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub struct Shutdown {
    /// What the work was doing, as its caller named it.
    pub operation: &'static str,
    /// How far the work got, so whether anything it would change changed.
    pub outcome: ShutdownOutcome,
}

/// How far work its runtime dropped got (E15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownOutcome {
    /// It never started, so nothing it would change changed: a closure the
    /// blocking pool dropped.
    NotRun,
    /// It may have stopped at any of its waits, after some of its steps: a
    /// task the runtime dropped partway. The caller reads what it would
    /// change before relying on it.
    Unknown,
}

impl TaskFailed {
    /// The failure a joined task's `error` stands for: `Shutdown` with
    /// `ShutdownOutcome::Unknown` for a cancelled task, and `Panicked` for a
    /// panic that reached the join uncaught, whose `Bug` has no `location`.
    pub fn of_join(operation: &'static str, error: tokio::task::JoinError) -> Self;

    /// This failure as the error of the call whose work it ended: its `Bug`
    /// for a panic, its `Shutdown` for the runtime dropping the work.
    pub fn into_error<E: From<Bug> + From<Shutdown>>(self) -> E;

    /// What the failed work was doing, as its caller named it.
    pub fn operation(&self) -> &'static str;

    /// Whether the work panicked, rather than being dropped by its runtime.
    pub fn is_panic(&self) -> bool;
}

/// The text a panic carried: what `panic!` and `expect` were given, or a
/// placeholder for a payload that is not text.
pub fn panic_message(payload: &(dyn std::any::Any + Send)) -> String;

/// Run `work` on the blocking pool. A panic in it, or the runtime dropping it
/// unstarted (`ShutdownOutcome::NotRun`), comes back as `TaskFailed`, never
/// as an unwind.
pub async fn blocking<T: Send + 'static>(
    operation: &'static str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, TaskFailed>;

/// Wait for a task spawned as `tokio::spawn(caught(operation, work))`. Its
/// panic comes back as `TaskFailed::Panicked`, naming where it began; the
/// runtime cancelling it, as `Shutdown`.
pub async fn joined<T: Send + 'static>(
    operation: &'static str,
    task: tokio::task::JoinHandle<Result<T, Bug>>,
) -> Result<T, TaskFailed>;

/// Run `work` inline, catching a panic in any of its polls. Run inline, the
/// work can't be dropped by its runtime, so a panic is its only failure.
/// After a panic `work` is dropped at once, inside a catch of its own.
pub async fn caught<T>(operation: &'static str, work: impl Future<Output = T>) -> Result<T, Bug>;

/// `caught` for a synchronous call: an FFI callback, a dedicated thread's
/// body, a `Drop`.
pub fn caught_sync<T>(operation: &'static str, work: impl FnOnce() -> T) -> Result<T, Bug>;

/// Where a bug in work nobody waits for goes: a store's long-lived workers
/// and work whose caller stopped waiting for it. The app passes its own
/// crash reporter to `Coven::new`.
pub trait BugSink: Send + Sync {
    /// Report `bug`, which no caller hears of otherwise.
    fn report(&self, bug: &Bug);
}

/// A shared `BugSink`.
pub type BugSinkRef = std::sync::Arc<dyn BugSink>;

/// Logs each bug at error: the sink of an app that wants its bugs only
/// logged.
pub struct LoggedBugs;

/// Keeps every bug it hears of and logs each at error: the sink a test
/// gives coven. The test takes each bug it expects; a bug left untaken when
/// the sink drops fails the test, so a bug no test expected never passes
/// unseen.
#[cfg(feature = "in-memory-keychain")]
pub struct HeardBugs { /* private */ }

#[cfg(feature = "in-memory-keychain")]
impl HeardBugs {
    /// A sink that has heard nothing yet, to share with coven.
    pub fn shared() -> std::sync::Arc<Self>;

    /// Every bug heard since the last take, in the order heard.
    pub fn take(&self) -> Vec<Bug>;

    /// Wait for the first bug not yet taken, and take it: for a test whose
    /// bug reaches the sink after the call it made returned.
    pub async fn next(&self) -> Bug;
}

/// An error that may carry a bug: work its call ran panicked, and the
/// call's error says so. Implemented by `Bug`, `TaskFailed`, every coven
/// error with a `Bug` variant, `std::io::Error`, which carries the bug it was
/// made from, and `Infallible`.
pub trait CarriesBug {
    /// The bug this error carries, itself or through the failure it keeps:
    /// one for the caller to report. An earlier bug that an error repeats,
    /// `DbError::StoreFailed`'s or `SyncError::WorkerFailed`'s, was reported
    /// already, so this finds none in it.
    fn bug(&self) -> Option<&Bug>;
}

/// Hand `bug` to `bugs`. A sink that panics too is logged, and its panic
/// goes no further.
pub fn report(bugs: &dyn BugSink, bug: &Bug);

/// Hand the bug `error` carries, if it carries one, to `bugs`. Whether it
/// carried one, so the work logs an error that carried none.
pub fn report_carried(bugs: &dyn BugSink, error: &impl CarriesBug) -> bool;

/// `error`, once the bug it carries, if any, has gone to `bugs`.
pub fn reported<E: CarriesBug>(bugs: &dyn BugSink, error: E) -> E;

/// Run `work` as its own task that nobody waits for: a worker its owner
/// stops. A panic in it goes to `bugs`, then `ended` runs with the bug, so
/// the owner ends what the work served in a way its readers see. A panic in
/// `ended` goes to `bugs` too, and no further.
pub fn spawn_owned<E, F>(
    operation: &'static str,
    bugs: BugSinkRef,
    work: impl Future<Output = ()> + Send + 'static,
    ended: E,
) -> OwnedTask
where
    E: FnOnce(Bug) -> F + Send + 'static,
    F: Future<Output = ()> + Send;

/// A task `spawn_owned` started. Dropping it leaves the task running.
pub struct OwnedTask { /* private */ }

impl OwnedTask {
    /// End the work at its next wait. Its `ended` does not run.
    pub fn abort(&self);
    /// Whether the work has ended.
    pub fn is_finished(&self) -> bool;
    /// Wait until the work has ended: finished, panicked and reported, or
    /// dropped by its runtime as it shuts down.
    pub async fn ended(self);
}

/// Run `work` as its own task, so it finishes even when its caller stops
/// waiting. Its panic comes back as `TaskFailed::Panicked` to a caller still
/// waiting. Once none is, the panic goes to `bugs`, as does a bug its error
/// carries.
pub fn spawn_completing<T: Send + 'static, E: CarriesBug + Send + 'static>(
    operation: &'static str,
    bugs: BugSinkRef,
    work: impl Future<Output = Result<T, E>> + Send + 'static,
) -> CompletingTask<Result<T, E>>;

/// Run `work` on the blocking pool, where it runs to its end even when its
/// caller stops waiting. Its panic comes back as `TaskFailed::Panicked` to a
/// caller still waiting, and the pool dropping it unstarted as `Shutdown`
/// with `ShutdownOutcome::NotRun`. Once no caller waits, the panic goes to
/// `bugs`, as does a bug its error carries.
pub fn blocking_completing<T: Send + 'static, E: CarriesBug + Send + 'static>(
    operation: &'static str,
    bugs: BugSinkRef,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> CompletingTask<Result<T, E>>;

/// The result of work `spawn_completing` or `blocking_completing` runs, a
/// future of `Result<T, TaskFailed>`. Dropping it leaves the work running;
/// the work's bug, or the bug of an answer it gave that no one read, goes to
/// the sink.
pub struct CompletingTask<T> { /* private */ }
```
