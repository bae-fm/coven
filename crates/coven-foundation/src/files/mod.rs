//! Files on disk: the store layout, directory, settings and exclusive lock.

#[cfg(target_vendor = "apple")]
mod asset_files;
#[cfg(target_vendor = "apple")]
pub use asset_files::{AssetFile, AssetFiles};

mod atomic_file;
mod bootstrap;
mod counted_removal;
mod creation;
mod deletion;
mod device_reset;
mod directory;
mod file_budget;
mod file_lock;
mod file_reader;
mod flush_batch;
mod folder_copy;
mod held_open;
mod kept_storage;
mod layout;
mod lock;
mod lock_registry;
mod observed_file;
#[cfg(any(test, feature = "test-utils"))]
mod open_files;
mod path_bytes;
#[cfg(target_vendor = "apple")]
mod protection;
#[cfg(not(target_vendor = "apple"))]
#[path = "protection_elsewhere.rs"]
mod protection;
#[cfg(any(test, feature = "test-utils"))]
mod reached;
mod relative_path;
mod replacement;
mod set_aside;
mod settings;
#[cfg(any(test, feature = "test-utils"))]
mod store_copy;
mod time_bytes;
#[cfg(any(test, feature = "test-utils"))]
mod tree_copy;

#[cfg(any(test, feature = "in-memory-keychain"))]
pub use atomic_file::read_existing;
pub use atomic_file::{replace as write_atomic, AtomicFile, FileError, FileWriter, WriterFolder};
pub use bootstrap::{BootstrapDirectoryError, BootstrapStore};
pub use counted_removal::DeletionStep;
pub use creation::DirectoryCreationError;
pub use deletion::IfUnsent;
pub use device_reset::{
    DeviceReset, Registration, ReplacedBy, ReplacementPhase, ReplacementRecord,
};
#[cfg(any(test, feature = "test-utils"))]
pub use directory::StoreLockProbe;
pub use directory::{
    settle_files, verify_lock, FileArea, FileName, FileNameError, StagedName, StagingFolderError,
    StoreDir, StoreDirAccess, StoreFile, WriterError,
};
#[cfg(any(test, feature = "test-utils"))]
pub use file_budget::FileBudgetWatch;
pub use file_budget::{FileBudget, FileLease, LeasePlace, LeaseTooLarge, LeasedFile};
pub use file_lock::{FileLock, LockMode};
pub use file_reader::FileReader;
#[cfg(all(unix, feature = "test-utils"))]
pub use flush_batch::measurement::staged_batch_cost;
#[cfg(any(test, feature = "test-utils"))]
pub use flush_batch::FlushHook;
pub use flush_batch::{FlushBatch, Flushed};
pub use folder_copy::{
    CopyFolder, CopyPathError, CopyPlan, CopyWriter, MadeFolder, PlacedFile, RecordedCopy,
    WrittenCopy,
};
pub use kept_storage::{
    KeptEntry, KeptFile, KeptFiles, KeptStorage, KeptStorageError, KeptStorageSize, Publication,
};
#[cfg(any(test, feature = "test-utils"))]
pub use kept_storage::{KeptStorageHook, KeptStorageStep};
pub use layout::{ListedDirectory, StoreDirectories};
#[cfg(any(test, feature = "test-utils"))]
pub use lock::{bootstrap_lock, cache_writes_lock, writer_lock};
pub use lock::{
    CacheWriteLock, ClosedStoreLock, StoreClosingGuard, StoreDeletionLock, StoreLock,
    StoreLockError, StoreReadLock,
};
pub use observed_file::{ObservationError, ObservedFile, OriginalProblem, UserFile, UserOriginal};
#[cfg(any(test, feature = "test-utils"))]
pub use open_files::{assert_no_open_files_under, open_files_under};
pub use path_bytes::{path_bytes, path_bytes_text, path_from_bytes, path_text, PathBytesError};
#[cfg(target_vendor = "apple")]
pub use protection::FileProtection;
#[cfg(all(target_vendor = "apple", any(test, feature = "test-utils")))]
pub use protection::ProtectionSupport;
#[cfg(any(test, feature = "test-utils"))]
pub use reached::when_reached;
pub use relative_path::{RelativePath, RelativePathError};
pub use replacement::ReplacementStore;
pub use settings::{SettingsError, StoreSettings};
#[cfg(any(test, feature = "test-utils"))]
pub use store_copy::StoreFiles;
pub use time_bytes::{time_bytes, time_from_bytes, TIME_LEN};
#[cfg(any(test, feature = "test-utils"))]
pub use tree_copy::{copy_tree, copy_tree_keeping, files_under};
