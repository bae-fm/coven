//! A write that waits for its bound file, queued before a migration whose
//! audience then waits for its rebuild (§17.4, §18.3).
use super::*;
use coven_database::{FilePlace, Place};
use coven_storage::test_utils::Faults;

/// Ben edits the rule and adds a cover whose upload fails, and his app migrates.
/// The edit is refused, so the store waits for a rebuild under a marker that is
/// queued after the cover's write. The upload completes during the wait: the
/// cover's write and then the marker land, and the rebuild runs.
#[tokio::test]
async fn an_upload_completes_while_the_store_waits_for_a_marker_behind_it() {
    let (group, [ana, ben]) = two().await;
    let new = App::new(UPPER);
    edit(&ben, BEN).await;
    group.storage.set_faults(Faults { refuse_file_uploads: usize::MAX, ..Faults::none() }).await;
    let cover = ben
        .database()
        .staged_write::<_, _, _, _, DbError>(
            |batch| Ok(batch.put_file(app_updates::FILES, b"cover".to_vec(), Place::Cloud)),
            |sql, file| {
                sql.execute("INSERT INTO covers(id,file) VALUES('x',?1)", [file])?;
                Ok(file)
            },
        )
        .await
        .unwrap();
    let ben = update_app(&group, ben, new).await;
    ben_is(&ana, &ben, MemberRole::Member).await;
    ben.sync.pass().await.unwrap();
    assert!(waits(&ben, &Audience::Store).await);
    assert_eq!(app_updates::waiting(&ben).await.len(), 2);

    group.storage.set_faults(Faults::none()).await;
    ben.files.retry_uploads_now().await.unwrap();
    let stored = async |device: &Device| {
        matches!(device.database().file_ref(cover).await.unwrap().place(), FilePlace::Cloud { .. })
    };
    assert!(stored(&ben).await);
    settle(&[&ben]).await;
    let ana = update_app(&group, ana, new).await;
    settle(&[&ana, &ben]).await;
    each_shows(&[&ana, &ben], RULES, &["FIRST"], 1).await;
    each_shows(&[&ana, &ben], "SELECT id FROM covers", &["x"], 1).await;
    assert!(stored(&ana).await && stored(&ben).await);
    close([ana, ben]).await;
}
