use super::*;
use crate::test_support::count;
use crate::test_support::files::{complete_uploads, open};
use crate::test_support::moves::{ask_move, copy, place};
use crate::test_support::sync_facts::Record;
use crate::test_support::TestStore;
use coven_database_base::Provenance;
use coven_database_domains::{DownloadFailure, DownloadLeft};

/// Two of the person's files, stored in the cloud.
async fn tracks(db: &StoreDatabase) -> [FileId; 2] {
    let originals = tempfile::tempdir().unwrap();
    let mut prepared = Vec::new();
    for name in ["one.flac", "two.flac"] {
        let path = originals.path().join(name);
        std::fs::write(&path, name).unwrap();
        let lease = coven_foundation::files::FileLease::for_test().await;
        prepared.push(coven_database_base::prepare_user_file(&path, &lease, |_| {}).await.unwrap());
    }
    let files = db
        .staged_write::<_, _, _, _, DbError>(
            move |batch| {
                Ok(prepared
                    .into_iter()
                    .map(|file| {
                        batch.put_user_file("files", file, coven_database_base::Place::Cloud)
                    })
                    .collect::<Vec<_>>())
            },
            |sql, files| {
                for (row, file) in files.iter().enumerate() {
                    sql.execute("INSERT INTO files(id,file) VALUES(?1,?2)", (row as i64, file))?;
                }
                Ok(files)
            },
        )
        .await
        .unwrap();
    complete_uploads(db).await;
    files.try_into().unwrap()
}

/// A store that has the files of an album in the cloud, and the folder of the
/// person's that a test moves them to.
struct Moving {
    store: TestStore,
    db: StoreDatabase,
    files: [FileId; 2],
    music: tempfile::TempDir,
}

impl Moving {
    async fn new() -> Self {
        let store = TestStore::new();
        let db = open(&store, Provenance::UserProvided).await;
        let files = tracks(&db).await;
        Self { store, db, files, music: tempfile::tempdir().unwrap() }
    }

    fn owner(&self) -> FileDatabase {
        FileDatabase::new(self.db.clone())
    }

    /// Ask to move the album below the folder, as the download `name`.
    async fn ask(&self, name: &'static str) -> DownloadId {
        let [one, two] = self.files;
        let files = [(one, "Album/one.flac"), (two, "Album/two.flac")];
        ask_move(&self.db, name, self.music.path(), &files).await.id
    }

    fn album(&self) -> PathBuf {
        self.music.path().join("Album")
    }

    /// The album's two copies, which make its folder.
    fn copies(&self) -> Vec<FolderCopy> {
        let album = self.album();
        let [one, two] = self.files;
        [(one, "one.flac"), (two, "two.flac")]
            .map(|(file, name)| copy(file, &album.join(name), &[&album]))
            .into()
    }

    async fn cancel(&self, name: &'static str) {
        assert!(self.db.write(move |sql| sql.cancel_download(name)).await.unwrap());
    }
}

/// A run of a move that ended before its switch leaves its copies for the
/// next one: no write removes them, and neither does opening. Cancelling the
/// move removes the copy still being written, the one placed, and the folder
/// that it made for them (§17.3, Appendix C.3).
#[tokio::test]
async fn a_moves_copies_outlive_a_reopen_until_the_app_cancels_it() {
    let mut m = Moving::new().await;
    let download = m.ask("album").await;
    let [one, two] = m.copies().try_into().unwrap();
    let writing = m.owner().record_copies(download, vec![one.clone(), two.clone()]).await.unwrap();
    std::fs::create_dir(m.album()).unwrap();
    m.owner().made_folder(m.album()).await.unwrap();
    std::fs::write(&one.temporary, b"half of one").unwrap();
    place(&m.db, m.music.path(), &two.path, b"two.flac").await;
    drop(writing);
    m.db.close().await.unwrap();

    m.db = open(&m.store, Provenance::UserProvided).await;
    let (writing, made) = m.owner().made_copies(download).await.unwrap().unwrap();
    assert_eq!(made.iter().map(|made| &made.copy).collect::<Vec<_>>(), [&one, &two]);
    assert!(made[0].placed.is_none());
    let placed = made[1].placed.as_ref().unwrap();
    assert_eq!(placed.hashes, crate::test_support::moves::hashes(b"two.flac"));
    drop(writing);
    m.cancel("album").await;
    assert_eq!(count(&m.db, "_coven_copies"), 0);
    assert_eq!(count(&m.db, "_coven_copy_folders"), 0);
    assert!(!m.album().exists());
    assert!(m.music.path().exists());
    m.db.close().await.unwrap();
}

/// A move that fails removes what it made, as it left it: a copy that the
/// person changed meanwhile stays, and so does its folder.
#[tokio::test]
async fn a_failed_move_leaves_a_copy_the_person_changed() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    let copies = m.copies();
    let writing = m.owner().record_copies(download, copies.clone()).await.unwrap();
    std::fs::create_dir(m.album()).unwrap();
    m.owner().made_folder(m.album()).await.unwrap();
    for copy in &copies {
        place(&m.db, m.music.path(), &copy.path, b"downloaded").await;
    }
    std::fs::write(&copies[1].path, b"the person's edit").unwrap();
    drop(writing);
    let failure = DownloadFailure {
        left: DownloadLeft::Failed,
        file: None,
        record: Record::Download(download),
    };
    assert!(m.owner().fail_download(download, failure).await.unwrap());
    assert!(!copies[0].path.exists());
    assert_eq!(std::fs::read(&copies[1].path).unwrap(), b"the person's edit");
    assert_eq!(count(&m.db, "_coven_copies"), 0);
    m.db.close().await.unwrap();
}

/// A reset keeps the record of a download that failed, which its state names
/// (§19.4).
#[tokio::test]
async fn a_reset_keeps_a_failed_downloads_record() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    let record = Record::Download(download);
    let failure =
        DownloadFailure { left: DownloadLeft::Failed, file: None, record: record.clone() };
    assert!(m.owner().fail_download(download, failure).await.unwrap());
    m.db.inspect_writer(|writer, _| {
        writer.transaction(coven_database_base::pending::reset).unwrap();
    });
    let (queue, _) = m.owner().download_queue::<Record>(Record::Download).await.unwrap();
    assert_eq!(queue.into_iter().map(|(_, record)| record).collect::<Vec<_>>(), [Some(record)]);
    m.db.close().await.unwrap();
}

/// A folder that the move found already there stays as the move's copies go,
/// and the folder that it made goes.
#[tokio::test]
async fn a_cancelled_move_keeps_a_folder_it_did_not_make() {
    let m = Moving::new().await;
    let theirs = m.music.path().join("Theirs");
    let album = theirs.join("Album");
    let path = album.join("one.flac");
    let download =
        ask_move(&m.db, "album", m.music.path(), &[(m.files[0], "Theirs/Album/one.flac")]).await.id;
    let writing = m
        .owner()
        .record_copies(download, vec![copy(m.files[0], &path, &[&theirs, &album])])
        .await
        .unwrap();
    // The person made `Theirs` before the run reached it.
    std::fs::create_dir(&theirs).unwrap();
    std::fs::create_dir(&album).unwrap();
    m.owner().made_folder(album.clone()).await.unwrap();
    drop(writing);
    m.cancel("album").await;
    assert!(!album.exists());
    assert!(theirs.exists());
    m.db.close().await.unwrap();
}

/// A cancelled move's copies stay while a run still writes them, and no other
/// move takes their paths. They go as that run ends.
#[tokio::test]
async fn a_cancelled_moves_copies_go_once_its_run_ends() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    let [one, _] = m.copies().try_into().unwrap();
    let writing = m.owner().record_copies(download, vec![one.clone()]).await.unwrap().unwrap();
    std::fs::create_dir(m.album()).unwrap();
    m.owner().made_folder(m.album()).await.unwrap();
    std::fs::write(&one.temporary, b"half").unwrap();
    m.cancel("album").await;
    assert!(one.temporary.exists(), "the run is writing");
    let again = m.ask("again").await;
    assert!(matches!(
        m.owner().record_copies(again, vec![one.clone()]).await,
        Err(DbError::CopyPathTaken { path }) if path == one.path
    ));
    drop(writing);
    m.owner().leave_move().await.unwrap();
    assert!(!m.album().exists());
    assert_eq!(count(&m.db, "_coven_copies"), 0);
    m.db.close().await.unwrap();
}

/// A move that plans its copies waits until the removal of an ended one's has
/// taken them and their folder, though the disk stalls.
#[tokio::test]
async fn a_removal_of_copies_is_waited_for() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    let writing = m.owner().record_copies(download, m.copies()).await.unwrap();
    std::fs::create_dir(m.album()).unwrap();
    m.owner().made_folder(m.album()).await.unwrap();
    drop(writing);
    let (stalled, stalls) = tokio::sync::oneshot::channel();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(Some((stalled, resumed)));
    m.db.test_gate_file_removal(move || {
        let stall = gate.lock().unwrap().take();
        if let Some((stalled, resumed)) = stall {
            stalled.send(()).unwrap();
            resumed.recv().unwrap();
        }
    })
    .await;
    let owner = m.owner();
    let removed = async {
        stalls.await.unwrap();
        let mut removed = std::pin::pin!(owner.copies_removed());
        tokio::select! {
            biased;
            () = &mut removed => panic!("the removal is under way"),
            () = std::future::ready(()) => {}
        }
        assert!(m.album().exists());
        resume.send(()).unwrap();
        removed.await;
        assert!(!m.album().exists());
        assert_eq!(count(&m.db, "_coven_copies"), 0);
    };
    tokio::join!(m.cancel("album"), removed);
    m.db.close().await.unwrap();
}

/// A move that the app cancelled before its run recorded its copies records
/// none.
#[tokio::test]
async fn a_cancelled_move_records_no_copies() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    m.cancel("album").await;
    assert!(m.owner().record_copies(download, m.copies()).await.unwrap().is_none());
    assert_eq!(count(&m.db, "_coven_copies"), 0);
    m.db.close().await.unwrap();
}

/// A run's copies are written while it holds them: dropping the store's last
/// handle meanwhile leaves the store closing, and a reopen waits until the
/// hold drops. Otherwise a run of the reopened store would write the same
/// copies (Appendix C.3).
#[tokio::test]
async fn reopening_waits_for_a_run_that_writes_copies() {
    let m = Moving::new().await;
    let download = m.ask("album").await;
    let writing = m.owner().record_copies(download, m.copies()).await.unwrap();
    drop(m.db);
    let waits = m.store.when_open_waits();
    let mut reopen = Box::pin(open(&m.store, Provenance::UserProvided));
    crate::test_support::until_waiting(&mut reopen, waits).await;
    drop(writing);
    let reopened = reopen.await;
    assert_eq!(count(&reopened, "_coven_copies"), 2);
    reopened.close().await.unwrap();
}

/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (`internal_schema_scan_reasons_tests.rs`).
pub(crate) fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_copies(path,file,temporary,state,size,modified_at,hashes)
           SELECT 'path_' || i,member,'temporary_' || i,CASE i%4 WHEN 0 THEN 'writing' WHEN 1 THEN 'placed' WHEN 2 THEN 'kept' ELSE 'lost' END,
             CASE WHEN i%4!=0 THEN i END,CASE WHEN i%4!=0 THEN zeroblob(13) END,CASE WHEN i%4=1 THEN zeroblob(32) END FROM fixture;
         INSERT INTO _coven_copy_folders SELECT 'folder_' || (i%7),'path_' || i,i%2 FROM fixture;",
    )
    .unwrap();
}
