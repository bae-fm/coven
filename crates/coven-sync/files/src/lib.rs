//! A store's files: their uploads, downloads, cache and device-only
//! copies.

mod files;
pub mod recorded_upload;

pub use coven_kept_objects::OriginalProblemWatch;
pub use files::{
    read_upload_queue, ConnectionComing, DownloadEnd, DownloadEnded, DownloadEnds, DrainOutcome,
    FileRangeStream, FileReadError, FileStatus, FileStream, Files, FilesMode, PinProgress,
    QueuedUpload, ReadProgress, TransferLimits, UnavailableOriginal, UploadProgress, UploadQueue,
    UploadSettings,
};
