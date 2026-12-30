//! Applying a streamed write of connected rows does not retain the whole write in memory.
use coven_database::test_support;
use coven_database::test_support::downloads::*;
use coven_database::test_support::records;
use coven_database::test_support::snapshots::stream;
use coven_database::test_support::TestStore;
use coven_database::test_support::{count, sql};
use coven_database::StoreDatabase;
use coven_database_base::DbError;
use coven_database_transactions::{DownloadedPartStream, DownloadedWriteStream};
use coven_foundation::id_source::SequentialIds;
use coven_merge::Audience;
use std::io::Cursor;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct MeasuredAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOCATOR: MeasuredAllocator = MeasuredAllocator;

fn allocated(size: usize) {
    let live = LIVE.fetch_add(size, Ordering::Relaxed) + size;
    PEAK.fetch_max(live, Ordering::Relaxed);
}
// SAFETY: every allocation operation delegates to System with the original
// pointer and layout. The counters never affect allocation or ownership.
unsafe impl GlobalAlloc for MeasuredAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            allocated(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe {
            System.dealloc(pointer, layout);
        }
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let next = unsafe { System.realloc(pointer, layout, size) };
        if !next.is_null() {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            allocated(size);
        }
        next
    }
}

fn state_digest(db: &StoreDatabase) -> coven_crypto::ObjectDigest {
    db.inspect_writer_schema(|db, call,schema| {
        let store=coven_database_domains::merge::merge_store::MergeStore::from_schema(db, call,&schema.schema).without_row_cache();
        let mut digest=coven_crypto::ObjectHasher::new();
        db.for_each("SELECT DISTINCT table_name,key,audience FROM _coven_rows ORDER BY table_name,key,audience",[],|r| {
            let row=coven_database_base::row_queries::read_identity(r)?;
            let state=store.row_without_losses(&row)?.state;
            digest.update(&coven_format::merge_fields::encode_merge_row(&coven_format::snapshot_rows::MergeRow{state})?);
            Ok::<_,DbError>(())
        }).unwrap();
        coven_database_domains::merge::loss_record::visit_table(db,&Audience::Store,coven_database_domains::merge::loss_record::LossTable::Stored,|loss| {
            digest.update(&coven_format::merge_fields::encode_loss(&loss)?);
            Ok::<_,DbError>(())
        }).unwrap();
        digest.finish()
    })
}

#[test]
fn connected_rows_do_not_retain_the_whole_streamed_write_in_memory() {
    const CHILD: &str = "COVEN_STREAM_HEAP_CHILD";
    // The write is 8 MiB of rows. Applying it takes a fixed 6.5 MiB of
    // SQLite page and temp cache plus 1.5 MiB of Rust, and about 12 KiB of
    // Rust for each row, so a merge that streams stays near 9 MiB. A merge
    // that kept the whole write would add the 8 MiB to that fixed amount,
    // past 16 MiB, so a bound of 12 MiB separates the two.
    const ROWS: i64 = 128;
    const BODY: usize = 64 * 1024;
    const WRITE: usize = 8 * 1024 * 1024;
    const _: () = assert!(ROWS as usize * BODY == WRITE);
    const BOUND: usize = 12 * 1024 * 1024;
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "connected_rows_do_not_retain_the_whole_streamed_write_in_memory",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    // SAFETY: this isolated child has not opened SQLite on any thread.
    assert_eq!(
        unsafe {
            sqlive::rusqlite::ffi::sqlite3_config(sqlive::rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 1)
        },
        sqlive::rusqlite::ffi::SQLITE_OK
    );
    tokio::runtime::Runtime::new().unwrap().block_on(async {
    let ids = SequentialIds::new();
    let sa = TestStore::with_ids(&ids);
    let sb = TestStore::with_ids(&ids);
    let schema = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE CASCADE,body TEXT NOT NULL,file TEXT); CREATE INDEX links_parent ON links(parent)";
    let tables = || {
        let mut declarations = references();
        declarations[1] = declarations[1].clone().file_column(coven_database_base::FileColumn::new("file"));
        declarations
    };
    let open = |store: &TestStore| {
        store
            .builder(tables(), vec![coven_database_transactions::Migration::addition(1, "schema", schema)])
            .namespaces(vec![coven_database_base::Namespace::new("linked-files", coven_database_base::Provenance::AppProvided, 1 << 30)])
            .open()
    };
    let a = open(&sa).await.unwrap();
    let b = open(&sb).await.unwrap();
    a.staged_write::<_, _, _, _, coven_database_base::DbError>(|batch| {
        Ok(batch.put_file("linked-files", b"original".to_vec(), coven_database_base::Place::Cloud))
    }, |sql, file| {
        sql.execute("INSERT INTO parents VALUES('parent')", [])?;
        let body = "x".repeat(BODY);
        for i in 0..ROWS {
            sql.execute("INSERT INTO links(id,parent,body,file) VALUES(?1,'parent',?2,?3)", (i.to_string(), &body, file))?;
        }
        Ok(())
    }).await.unwrap();
    for (source, receiver, statement, expected) in [
        (&a, &b, None, ROWS),
        (&b, &a, Some("UPDATE links SET body=replace(body,'x','y')"), ROWS),
        (&b, &a, Some("DELETE FROM parents"), 0),
    ] {
        if let Some(statement) = statement { sql(source, statement).await.unwrap(); }
        let record=records(source).pop().unwrap();
        source.receive_stream(stream(&record),||Ok(())).await.unwrap();
        let prepared = stream(&record);
        // The source bytes represent the remote object: keep them alive
        // throughout measurement so releasing input cannot hide a retained
        // copy in the database's merge views.
        let held: Vec<std::sync::Arc<[u8]>> = prepared.parts.into_iter().map(|part| {
            let DownloadedPartStream::Opened(input) = part else { panic!("readable part") };
            input.into_inner().into()
        }).collect();
        assert!(held.iter().map(|bytes| bytes.len()).sum::<usize>() > WRITE);
        let input = || DownloadedWriteStream {
            signer: coven_database::test_utils::signer(),
            authorship: prepared.authorship.clone(),
            header: prepared.header.clone(),
            parts: held.iter().map(|bytes| DownloadedPartStream::Opened(Cursor::new(bytes.clone()))).collect(),
        };
        let prior = state_digest(receiver);
        let baseline = LIVE.load(Ordering::SeqCst);
        PEAK.store(baseline, Ordering::SeqCst);
        let sqlite_baseline = unsafe {
            sqlive::rusqlite::ffi::sqlite3_memory_highwater(1);
            sqlive::rusqlite::ffi::sqlite3_memory_used()
        };
        assert!(sqlite_baseline > 0, "SQLite memory accounting must be enabled");
        let rows = count(receiver, "links");
        assert!(receiver.receive_stream(input(), || Err(DbError::TransactionEnded)).await.is_err());
        assert_eq!(count(receiver, "links"), rows);
        assert_eq!(state_digest(receiver),prior);
        receiver.receive_stream(input(), || Ok(())).await.unwrap();
        let rust_extra = PEAK.load(Ordering::SeqCst).checked_sub(baseline).unwrap();
        let sqlite_extra = unsafe { sqlive::rusqlite::ffi::sqlite3_memory_highwater(0) } - sqlite_baseline;
        let extra = rust_extra + usize::try_from(sqlite_extra).unwrap();
        // Adding separate peaks is a conservative bound even when they occur
        // at different instants. It includes SQLite's page and temp caches.
        assert!(extra < BOUND, "{statement:?}: streamed merge retained {extra} additional heap bytes (Rust {rust_extra}, SQLite {sqlite_extra})");
        drop(held);
        assert_eq!(count(receiver, "links"), expected);
        assert_eq!(test_support::data(&a,Audience::Store), test_support::data(&b,Audience::Store));
        assert_eq!(test_support::files::owned_paths(&sa).len(), 1, "queued copy");
    }
});
    std::process::exit(86);
}
