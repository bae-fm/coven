//! Downloads a test asks for, each followed to its end.
use super::*;
use coven_foundation::files::RelativePath;
use std::path::Path;

/// Why files a test asked for didn't come.
#[derive(Debug)]
pub enum NotDownloaded {
    /// The write asking for them was refused.
    Refused(CovenError),
    /// The download failed, and waits for the app.
    Failed(PendingRecord),
}

/// Pin `files` and wait until they are.
pub async fn pin(handle: &CovenHandle, files: &[FileId]) -> Result<(), NotDownloaded> {
    let ends = handle.subscribe_download_ends().unwrap();
    handle.pin("pin", files).await.map_err(NotDownloaded::Refused)?;
    download_ended(ends, "pin").await.map_err(NotDownloaded::Failed)
}

/// Move `files` to this device, each to its path below `folder`, and wait
/// until they are.
pub async fn move_here(
    handle: &CovenHandle,
    folder: &Path,
    files: Vec<(FileId, RelativePath)>,
) -> Result<(), NotDownloaded> {
    let ends = handle.subscribe_download_ends().unwrap();
    handle.make_device_only("move", folder, files).await.map_err(NotDownloaded::Refused)?;
    download_ended(ends, "move").await.map_err(NotDownloaded::Failed)
}

/// Wait until the download `name` ends, as `ends` tells it, and return what
/// failed it, if it failed.
pub async fn download_ended(mut ends: DownloadEnds, name: &str) -> Result<(), PendingRecord> {
    let end = async {
        loop {
            let end = ends.next().await.expect("the store is open");
            if end.name == name {
                return end.end;
            }
        }
    };
    match within(end).await.expect("the download ends") {
        DownloadEnded::Finished => Ok(()),
        DownloadEnded::Failed(record) => Err(record),
    }
}

/// Wait until the download `name` is in `phase`, as the app's SQL reads it,
/// and, for one that waits, until it waits for `wait`.
pub async fn download_reaches(
    handle: &CovenHandle,
    name: &'static str,
    phase: &str,
    wait: Option<&str>,
) {
    let mut phases: LiveQuery<Vec<(String, String, Option<String>)>, CovenError> = handle
        .subscribe(coven_database::test_utils::LiveSql::of(
            "SELECT name,phase,wait FROM coven_download_phases",
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ));
    let reached = async {
        loop {
            let now = phases.next_inline().await.expect("the live query answers").unwrap();
            if now
                .iter()
                .any(|(named, at, waits)| named == name && at == phase && waits.as_deref() == wait)
            {
                return;
            }
        }
    };
    within(reached).await.expect("the download gets there");
}
