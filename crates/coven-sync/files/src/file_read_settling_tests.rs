//! What a read or a pin leaves of a file's download, against the model.
use super::*;
use coven_database::DownloadState;
use coven_foundation::files::FileLease;

/// The model receives the same controlled boundary outcomes as the real
/// reader and pin. Only a pin that failed leaves a download, which waits for
/// its next try or has failed.
#[tokio::test]
#[ignore = "requires COVEN_IO_LEAN"]
async fn io_differential_download() {
    let mut inputs = Vec::new();
    let mut actual = Vec::new();
    for (pin, (fetched, authenticated, hash, disk)) in [false, true].into_iter().flat_map(|pin| {
        [
            (true, true, true, true),
            (false, true, true, true),
            (false, false, true, true),
            (true, false, true, true),
            (true, true, false, true),
            (true, true, true, false),
        ]
        .map(|outcomes| (pin, outcomes))
    }) {
        let a = Fixture::new(Provenance::AppProvided).await;
        let file = a.uploaded("download", vec![72; CHUNK]).await;
        let b = Fixture::second_device(Provenance::AppProvided).await;
        connect(&b, &a).await;
        for mut write in a.database.test_queued_writes().await.unwrap() {
            if !hash {
                for row in write.parts.iter_mut().flat_map(|part| &mut part.rows) {
                    if let coven_merge::Operation::Insert(columns)
                    | coven_merge::Operation::Update(columns) = &mut row.change.operation
                    {
                        // The completing write is the one storing the file.
                        if let Some(hash) = columns
                            .get_mut("hash")
                            .filter(|hash| hash.value != coven_format::value::Value::Null)
                        {
                            hash.value = coven_format::value::Value::Blob(vec![0; 32]);
                        }
                    }
                }
            }
            coven_sync_base::test_support::apply_write(&b.database, write).await.unwrap();
        }
        let reference = b.database.file_ref(file.id()).await.unwrap();
        if !authenticated {
            a.storage.corrupt_byte(&a.path(&file), 15).await.unwrap();
        }
        a.storage.set_online(fetched);
        let cache = b.directory.area_path(coven_foundation::files::FileArea::Cache);
        let saved = cache.with_file_name("saved-cache");
        if !disk {
            // A file where the cache directory belongs causes a real local
            // persistence failure without depending on the process's UID. It is
            // `LocalFailure::DiskOther`, which a download tries again by itself.
            if cache.exists() {
                std::fs::rename(&cache, &saved).unwrap();
            }
            std::fs::write(&cache, b"not a directory").unwrap();
        }
        let complete = if pin {
            b.pin(&reference).await.is_ok()
        } else {
            b.files.read_file(&reference, &FileLease::for_test().await).await.is_ok()
        };
        let left = b.download(&asked(&reference)).await.map(|(download, _)| download.state);
        actual.push(serde_json::json!({"complete": complete,
            "waits": left == Some(DownloadState::Retrying),
            "failed": left == Some(DownloadState::Failed)}));
        inputs.push(serde_json::json!({"check":"download", "pin":pin, "fetched":fetched,
            "authenticated":authenticated, "hash":hash, "disk":(!disk).then_some("diskOther")}));
        if !disk {
            std::fs::remove_file(&cache).unwrap();
            if saved.exists() {
                std::fs::rename(&saved, &cache).unwrap();
            }
        }
        b.close().await;
        a.close().await;
    }
    assert_eq!(actual, coven_sync_base::test_support::io_runner(&inputs), "{inputs:?}");
}
