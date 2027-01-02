use crate::test_support::AppStore;

/// The upload read starts from the pending records, the bound files in
/// flight and an id-ordered walk that stops at its first match, and reads
/// the queue's rows only through the primary key: no part scans the whole
/// queue, whose table is `_coven_file_uploads` (§19.1). Beside it, the
/// facts count both queues and list the records the state reads.
#[test]
fn the_upload_read_does_not_scan_the_queue() {
    let store = AppStore::open(vec![], "");
    let plan: Vec<String> = store.on_writer(|sql, _| {
        sql.query(&format!("EXPLAIN QUERY PLAN {}", super::READ), [], |r| r.get(3)).unwrap()
    });
    let scans: Vec<&str> = plan
        .iter()
        .map(String::as_str)
        .filter(|line| line.starts_with("SCAN") && !line.starts_with("SCAN (subquery"))
        .collect();
    // `c` is the sync record's one row, and `u` the sync run's, which the
    // views of the status and of the retry effect each read; `w` and `q` count
    // the send queue and the upload queue; `f` is the id-ordered walk under
    // LIMIT 1 over the unstored bound uploads alone, `p` first the pending
    // records with an object, then every record the state reads, and the other
    // `s` the table of files in flight, read once by each of the two walks that leave out the
    // upload being sent and once to mark the uploads being sent. SQLite
    // searches `u`, the outer read of the queue, only by its primary key, and
    // the retry rows through their upload index.
    assert_eq!(
        scans,
        [
            "SCAN c",
            "SCAN u VIRTUAL TABLE INDEX 0:",
            "SCAN u VIRTUAL TABLE INDEX 0:",
            "SCAN w USING COVERING INDEX sqlite_autoindex__coven_uploads_1",
            "SCAN q USING COVERING INDEX _coven_file_uploads_move",
            "SCAN p USING COVERING INDEX _coven_pending_object",
            "SCAN f USING INDEX _coven_file_uploads_bound_unstored",
            "SCAN s VIRTUAL TABLE INDEX 0:",
            "SCAN s VIRTUAL TABLE INDEX 0:",
            "SCAN s VIRTUAL TABLE INDEX 0:",
            "SCAN p"
        ],
        "{plan:#?}"
    );
    assert!(plan.contains(&"SEARCH u USING INTEGER PRIMARY KEY (rowid=?)".to_string()));
}
