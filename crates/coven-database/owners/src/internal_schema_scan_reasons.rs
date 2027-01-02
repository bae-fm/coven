//! Full scans the internal query plans may contain, each with its reason.
/// One internal statement as the plan checks explain it, and the reasons
/// name it: its source file and line, its SQL as written, and as run.
pub(super) struct Statement {
    pub file: String,
    pub line: usize,
    pub template: String,
    pub sql: String,
}
/// Exceptions name the exact source statement and scanned relation. A nested
/// lookup in a whole-table enumeration still has to use its own index. Each
/// domain with its own tables names its statements' scans in its own function
/// `scan_reason`.
pub(super) fn reason(statement: &Statement, relation: &str) -> Option<&'static str> {
    let (file, template, sql) = (&statement.file, &statement.template, &statement.sql);
    database_reason(statement, relation)
        .or_else(|| {
            coven_database_domains::store::store_state_tables::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::history::published::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_transactions::snapshots::snapshot_install::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::merge::write_commit::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_domains::merge::write_commit_store::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::merge::merge_store::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_domains::merge::written_values::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::files::file_queue::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_domains::files::file_downloads::scan_reason(file, template, relation)
        })
        .or_else(|| coven_database_base::file_moves::scan_reason(file, template, sql, relation))
        .or_else(|| coven_database_base::row_queries::scan_reason(file, template, sql, relation))
        .or_else(|| {
            coven_database_domains::history::own_states::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_domains::history::past_changes::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::history::forget_records::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::files::file_removals::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_domains::merge::file_protection::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            crate::database::file_retention::tests::scan_reason(file, template, sql, relation)
        })
        .or_else(|| {
            coven_database_base::migration_records::scan_reason(file, template, sql, relation)
        })
        .or_else(|| coven_database_base::pending::scan_reason(file, template, sql, relation))
        .or_else(|| {
            coven_database_transactions::local::file_write::kept::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_transactions::migrations::raise_capture::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::history::shared_reads::scan_reason(
                file, template, sql, relation,
            )
        })
        .or_else(|| {
            coven_database_domains::history::authorship::scan_reason(file, template, sql, relation)
        })
        .or_else(|| coven_database_domains::store::ownership::scan_reason(file, template, relation))
}

fn database_reason(statement: &Statement, relation: &str) -> Option<&'static str> {
    let file = statement.file.as_str();
    let sql = statement.template.as_str();
    match (file, sql, relation) {
        ("coven_uploads", "SELECT * FROM coven_uploads", "l" | "z" | "w" | "n" | "s") => Some(
            "the view lists every queued file, which its link to its upload enumerates; the pause and setting tables and the network's table in memory hold at most one row each, and the table in memory of files being sent holds one row per upload in flight, and the subquery gives one row",
        ),
        ("coven_cache_bytes", "SELECT * FROM coven_cache_bytes", "b" | "coven_cache_bytes") => {
            Some("the view lists every namespace the app declared, each grouped with its partials")
        }
        ("coven_library_bytes", "SELECT * FROM coven_library_bytes", "coven_library_bytes") => {
            Some("the table holds a row for each part of the store's own files")
        }
        ("coven_archive_bytes", "SELECT * FROM coven_archive_bytes", "coven_archive_bytes") => {
            Some("the table holds a row for each archive that a reset kept, and resets keep few")
        }
        ("coven_file_reads", "SELECT * FROM coven_file_reads", "f") => {
            Some("the view lists every file this device has a record of")
        }
        ("coven_files", "SELECT * FROM coven_files", "coven_files") => {
            Some("the table lists every file this device has a record of")
        }
        (
            "file_moves.rs",
            "SELECT m.id FROM _coven_moves AS m WHERE m.state='moving' AND NOT EXISTS(SELECT 1 FROM _coven_file_uploads AS u WHERE u.move=m.id AND u.stored=0 AND EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id))",
            "m",
        ) => Some(
            "the moves still moving, each with its queued uploads; a finished, failed or cancelled move is in no index entry",
        ),
        (
            "file_pins.rs",
            "SELECT id,file,copy FROM _coven_pin_requests ORDER BY file",
            "_coven_pin_requests",
        ) => Some("the pins coven keeps, each until it is made: the work the download worker does"),
        ("coven_user_files", "SELECT * FROM coven_user_files", "u") => {
            Some("the view lists every user original this device records")
        }
        ("coven_sending", "SELECT * FROM coven_sending", "s") => {
            Some("the files being sent, one per upload in flight, from this process's memory")
        }
        ("coven_downloading", "SELECT * FROM coven_downloading", "d") => Some(
            "the files being downloaded to keep whole, one per download in flight, from this process's memory",
        ),
        ("coven_running_download", "SELECT * FROM coven_running_download", "c") => {
            Some("the one download that runs, from this process's memory")
        }
        (
            "coven_download_phases",
            "SELECT * FROM coven_download_phases",
            "c" | "u" | "n" | "h" | "w" | "z" | "x" | "y",
        ) => Some(
            "the sync record, the table in memory of the sync this process runs, and the network, pause, setting and write pause tables, which hold at most one row each, the table in memory of the one download that runs, the subquery that gives one row, and the one value that says what each download is doing",
        ),
        ("coven_download_phases", "SELECT * FROM coven_download_phases", "d") => {
            Some("the view lists every download")
        }
        ("coven_download_pause", "SELECT * FROM coven_download_pause", "one" | "z") => {
            Some("one constant row, and the pause table, which holds at most one")
        }
        ("coven_transfers", "SELECT * FROM coven_transfers", "t") => {
            Some("the view lists each transfer since its kind was last idle")
        }
        ("coven_downloads", "SELECT * FROM coven_downloads", "coven_downloads") => {
            Some("the table lists every download")
        }
        (
            "coven_upload_phases",
            "SELECT * FROM coven_upload_phases",
            "c" | "u" | "n" | "h" | "w" | "z" | "s" | "x" | "y",
        ) => Some(
            "the sync record, the table in memory of the sync this process runs, and the network, pause, setting and write pause tables, which hold at most one row each, the table in memory of files being sent, one per upload in flight, and the subqueries that give one row and one row per queued file",
        ),
        ("coven_upload_phases", "SELECT * FROM coven_upload_phases", "l") => {
            Some("the view lists every queued file, which its link to its upload enumerates")
        }
        ("coven_upload_pause", "SELECT * FROM coven_upload_pause", "one" | "z") => {
            Some("one constant row, and the pause table holds at most one row")
        }
        ("coven_network", "SELECT * FROM coven_network", "n" | "w") => {
            Some("the network's and the setting's tables hold at most one row each")
        }
        ("coven_pins", "SELECT * FROM coven_pins", "coven_pins") => {
            Some("the table lists every pinned file")
        }
        ("coven_pin_downloaded", "SELECT * FROM coven_pin_downloaded", "p" | "f") => Some(
            "the view lists the files that the pins on their way have whole, each found from its partial copy or from its stored file",
        ),
        ("coven_pin_requests", "SELECT * FROM coven_pin_requests", "coven_pin_requests") => {
            Some("the table lists every file with a pin request")
        }
        ("coven_moves", "SELECT * FROM coven_moves", "coven_moves") => {
            Some("the table lists every file of every moving or failed move")
        }
        ("coven_upload_queue", "SELECT * FROM coven_upload_queue", "coven_upload_queue") => {
            Some("the table lists every queued file")
        }
        ("coven_sync_status", "SELECT * FROM coven_sync_status", "c" | "u") => {
            Some("the sync record and the table in memory of the sync this process runs hold one row each")
        }
        ("sync_status/writes.rs", _, "u") => {
            Some("the halt check reads the table in memory of the sync this process runs, which holds one row")
        }
        ("coven_retry_effect", "SELECT * FROM coven_retry_effect", "u") => {
            Some("the table in memory of the sync this process runs holds one row")
        }
        ("coven_pending", "SELECT * FROM coven_pending", "coven_pending") => {
            Some("the table lists every pending record")
        }
        (
            "database_local_bytes.rs",
            "SELECT (SELECT coalesce(json_group_array(json_array(namespace,budget,cached,pinned)),'[]') FROM (SELECT b.namespace,b.budget,b.cached,b.pinned FROM json_each(?1) AS j JOIN _coven_cache_budgets AS b ON b.namespace=j.value ORDER BY j.key)), (SELECT coalesce(sum(size),0) FROM _coven_cache_partials), (SELECT coalesce(sum(bytes),0) FROM coven_library_bytes), (SELECT count(*) FROM coven_archive_bytes), (SELECT coalesce(sum(bytes),0) FROM coven_archive_bytes)",
            "j",
        ) => Some("the namespaces the app declared, which the statement's one JSON parameter lists"),
        (
            "database_local_bytes.rs",
            "SELECT (SELECT coalesce(json_group_array(json_array(namespace,budget,cached,pinned)),'[]') FROM (SELECT b.namespace,b.budget,b.cached,b.pinned FROM json_each(?1) AS j JOIN _coven_cache_budgets AS b ON b.namespace=j.value ORDER BY j.key)), (SELECT coalesce(sum(size),0) FROM _coven_cache_partials), (SELECT coalesce(sum(bytes),0) FROM coven_library_bytes), (SELECT count(*) FROM coven_archive_bytes), (SELECT coalesce(sum(bytes),0) FROM coven_archive_bytes)",
            "_coven_cache_partials" | "coven_library_bytes" | "coven_archive_bytes",
        ) => Some("the sum over every row, which is the figure asked for"),
        (
            "operation.rs",
            "SELECT a.operation FROM _coven_app_operations AS a JOIN _coven_operations AS o ON o.id=a.operation WHERE a.outcome IS NULL AND o.kind!=?1 ORDER BY a.operation",
            "a",
        ) => Some(
            "only once this installation stops for good, ending the running operations that the app's writes journaled",
        ),
        ("operation.rs", "SELECT EXISTS(SELECT 1 FROM _coven_held_keys)", "_coven_held_keys")
        | ("loss_record.rs", "SELECT EXISTS(SELECT 1 FROM _coven_lost)", "_coven_lost") => {
            Some("an unfiltered EXISTS stops after its first row")
        }
        ("coven_operations", "SELECT * FROM coven_operations", "a") => Some(
            "the view lists every operation the app's writes journaled, until the app acknowledges it",
        ),
        ("coven_members", "SELECT * FROM coven_members", "m") => {
            Some("the view lists every member, former ones included")
        }
        ("coven_devices", "SELECT * FROM coven_devices", "d") => {
            Some("the view lists every device")
        }
        ("coven_circle_members", "SELECT * FROM coven_circle_members", "m" | "s") => Some(
            "the view lists every circle's members, reached from the memberships or from the members they name",
        ),
        (
            "database_claims.rs",
            "SELECT slot,kind,record,applied FROM _coven_slot_records ORDER BY slot",
            "_coven_slot_records",
        ) => Some(
            "opening reconstructs authenticated administrative history once, and passes retain it; a floor check, a load and a rebuild compare the history they read with every original",
        ),
        (
            "cache_progress.rs",
            "SELECT EXISTS(SELECT 1 FROM _coven_cache WHERE namespace=json_extract(j.value,'$.namespace') AND object_path=json_extract(j.value,'$.object') AND chunk=?3), coalesce((SELECT sum(size-chunks*?2) FROM _coven_cache WHERE namespace=json_extract(j.value,'$.namespace') AND object_path=json_extract(j.value,'$.object') AND chunk>=0),0), EXISTS(SELECT 1 FROM _coven_cache WHERE namespace=json_extract(j.value,'$.namespace') AND object_path=json_extract(j.value,'$.object') AND chunk=?3 AND checked_hash=unhex(json_extract(j.value,'$.hash'))) FROM json_each(?1) AS j ORDER BY j.key",
            "j",
        ) => Some("the requested files, which the statement's one JSON parameter lists"),
        (
            "members.rs",
            "SELECT m.member,m.signing,m.sealing,m.role,m.removed,m.access,m.joined_circle,m.joined_person,m.keys_by, d.device,d.name,d.state,d.keeps_store, (SELECT x.member FROM _coven_devices x WHERE x.device=?1) FROM _coven_members m LEFT JOIN _coven_devices d ON d.member=m.member WHERE m.removed=0 ORDER BY m.member,d.device",
            "m",
        ) => Some("the member list returns every current member"),
        (
            "file_queue.rs",
            "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed, u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id WHERE EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id) ORDER BY u.id",
            "u",
        ) => Some("the file queue reader returns every upload a file waits for"),
        (
            "file_queue.rs",
            "SELECT u.id,u.location FROM _coven_file_uploads AS u WHERE u.session IS NULL AND NOT EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id) ORDER BY u.id",
            "u",
        ) => Some(
            "each upload worker run retires every upload no file waits for and no session holds",
        ),
        (
            "file_queue.rs",
            "SELECT u.id,u.location,u.size,u.hash,u.queued_at,u.session,u.bytes_confirmed, u.bytes_total,r.failures,r.not_before,r.wait,u.move,u.stored,u.holds FROM _coven_file_uploads AS u LEFT JOIN _coven_retries AS r ON r.upload=u.id WHERE u.session IS NOT NULL AND NOT EXISTS(SELECT 1 FROM _coven_upload_files AS l WHERE l.upload=u.id) ORDER BY u.id",
            "u",
        ) => Some("each upload worker run aborts the session of every upload no file waits for"),
        (
            "file_table.rs",
            "SELECT table_name,column_name,write_once FROM _coven_file_columns ORDER BY table_name,column_name",
            "_coven_file_columns",
        ) => Some(
            "opening and each migration compare every registered file column with the declarations",
        ),
        ("coven_sync_state", "SELECT * FROM coven_sync_state", "c" | "u" | "s" | "x") => Some(
            "the sync record and the table in memory of the sync this process runs hold one row each, the table in memory of files being sent holds one row per upload in flight, and the subquery gives one row",
        ),
        ("coven_sync_state", "SELECT * FROM coven_sync_state", "w" | "q") => Some(
            "the state counts every waiting write and file: a removed or replaced device says how many it never sent",
        ),
        ("coven_sync_state", "SELECT * FROM coven_sync_state", "p") => Some(
            "the state lists the pending records that have an object with their bound uploads, and it reads every pending record once to leave out those about trailing uploads, downloads, pins and moves of trailing uploads",
        ),
        ("coven_sync_state", "SELECT * FROM coven_sync_state", "f") => Some(
            "the walk to the first queued bound upload with no record and no retry, in id order over the unstored bound ones, stops at its first match",
        ),
        (
            "sync_facts.rs",
            "SELECT u.id,u.original,o.id,m.id FROM _coven_file_uploads AS u LEFT JOIN _coven_pending AS o ON o.device=u.device AND o.object=u.object LEFT JOIN _coven_pending AS m ON m.move=u.move ORDER BY u.id",
            "u",
        ) => Some(
            "the app's read of the whole upload queue, with what is recorded about each upload",
        ),
        (
            "sync_facts.rs",
            "SELECT p.paused,n.unmetered_only,n.metered, EXISTS(SELECT 1 FROM _coven_write_pause WHERE paused=1), n.usable,h.on_network,s.provider IS 'OwnComputer' FROM coven_upload_pause AS p JOIN coven_network AS n JOIN _coven_network AS h JOIN coven_sync_status AS s",
            "one" | "z" | "n" | "w" | "c" | "h" | "u",
        ) => Some(
            "one constant row, and the pause, network, setting and sync tables, which hold at most one row each",
        ),
        (
            "file_queue.rs",
            "SELECT EXISTS(SELECT 1 FROM _coven_upload_pause)",
            "_coven_upload_pause",
        ) => Some("the pause table holds at most one row"),
        (
            "file_queue.rs",
            "SELECT EXISTS(SELECT 1 FROM _coven_unmetered_only)",
            "_coven_unmetered_only",
        ) => Some("the setting's table holds at most one row"),
        (
            "retry.rs",
            "SELECT scope,operation,upload,pin,download,audience,failures,not_before,wait FROM _coven_retries",
            "_coven_retries",
        ) => Some("reopening arms every persisted retry wait"),
        (
            "database_operations.rs",
            "SELECT device FROM _coven_requests_ended",
            "_coven_requests_ended",
        ) => Some(
            "each pass reads every device gone for good whose join requests this device ended, once",
        ),
        (
            "database_operations.rs",
            "SELECT device FROM _coven_gone_storage_cleared",
            "_coven_gone_storage_cleared",
        ) => {
            Some("a pass that clears storage for devices gone for good reads every one it cleared")
        }
        (
            "operation.rs",
            "SELECT id,kind,last_step,data,started_by FROM _coven_operations ORDER BY id",
            "_coven_operations",
        ) => Some("operations() returns every unfinished journal entry"),
        (
            "operation.rs",
            "SELECT id FROM _coven_operations WHERE kind=?1 OR started_by=?1 OR kind=?2 ORDER BY id",
            "_coven_operations",
        ) => Some(
            "the transaction that stops this device for good ends every invite, every pairing and every operation an invite started, among the unfinished journal entries",
        ),
        ("snapshot_conflicts.rs", _, "i" | "b") => Some(
            "a reload visits each row it installed, or had before, once; each lookup of the device's own records is indexed",
        ),
        (
            "snapshot_files.rs",
            _,
            "c" | "p" | "d" | "temp._coven_install_stored" | "temp._coven_install_references",
        ) => Some(
            "a reload visits each row it changed once, and each file reference and stored file those rows hold; each lookup of the device's own records is indexed",
        ),
        ("snapshot_conflicts.rs", sql, "_coven_lost")
            if sql.contains("FROM _coven_lost WHERE frozen=0 AND replacement_kind='rules'") =>
        {
            Some(
                "a reload visits every row the rules take out, through the index of rules losses: they are of audiences the reload keeps, and a replaced row can bring back any of them",
            )
        }
        ("loss_record.rs", sql, "l") if sql.contains("_coven_table_origins named") => {
            Some(
                "once for each table a migration stops: look at its frozen losses, under each name it has had",
            )
        }
        ("loss_record.rs", "{SELECT} ORDER BY l.id", "l") => {
            Some("the public losses reader returns all losses")
        }
        ("loss_record.rs", "{select} WHERE l.frozen=1", "l") => {
            Some("a snapshot looks at each frozen loss for one of an unsent write")
        }
        ("loss_record.rs", "{SELECT} WHERE l.frozen=1 AND l.stopped=0", "l") => Some(
            "putting back every kept row looks at each frozen loss for one of an unsent write",
        ),
        (
            "upload.rs",
            "SELECT rowid,device,number,NULL FROM _coven_uploads ORDER BY rowid",
            "_coven_uploads",
        ) => Some("the queue reader lists every waiting write in insertion order"),
        (
            "migration_capture.rs",
            "SELECT DISTINCT lower(table_name) FROM _coven_columns WHERE synced=1",
            "_coven_columns",
        ) => Some("once per migration: discover every table with synced column metadata"),
        (
            "migration_receive.rs",
            "SELECT version,before_schema,after_schema,tables,columns FROM _coven_conversion_schemas ORDER BY version",
            "_coven_conversion_schemas",
        ) => Some("opening retains every breaking migration's conversion schema"),
        (
            "migration_hidden.rs",
            "SELECT table_name,key,audience FROM _coven_lost WHERE frozen=0 AND replacement_kind='rules'",
            "_coven_lost",
        ) => Some("once per migration: read every hidden row before its identity moves"),
        (
            "migration_state.rs",
            "SELECT id,table_name,column_name FROM _coven_columns WHERE synced=1",
            "_coven_columns",
        ) => Some(
            "once per migration: carry every synced column definition through renames and drops",
        ),
        (
            "migration_state.rs",
            "SELECT id,table_name,identity FROM _coven_foreign_keys",
            "_coven_foreign_keys",
        ) => Some("once per migration: carry all foreign-key definitions through schema changes"),
        (
            "migration_state.rs",
            "SELECT id,table_name,identity FROM _coven_constraints",
            "_coven_constraints",
        ) => Some("once per migration: carry all unique constraints through schema changes"),
        ("reload_gate.rs", "SELECT audience FROM _coven_data_reloads", "_coven_data_reloads") => {
            Some("sync schedules every audience awaiting replacement data")
        }
        (
            "reload_gate.rs",
            "SELECT audience,marker,failed FROM _coven_data_reloads WHERE rebuild=1",
            "_coven_data_reloads",
        ) => Some("applying a slot leaves unread the parts of every audience awaiting its rebuild"),
        (
            "reload_gate.rs",
            "SELECT audience,id,attempted FROM _coven_data_reloads WHERE rebuild=1",
            "_coven_data_reloads",
        ) => Some("a pass looks at every audience awaiting its rebuild"),
        ("reload_gate.rs", _, "_coven_data_reloads")
            if sql.contains("WHERE attempted IS NOT NULL") =>
        {
            Some("a reset forgets every audience's failed attempt, once")
        }
        ("reload_gate.rs", _, "_coven_data_reloads") if sql.contains("failed") => {
            Some("opening the store tries each audience's failed rebuild again")
        }
        (
            "reload_gate.rs",
            "SELECT EXISTS(SELECT 1 FROM _coven_data_reloads)",
            "_coven_data_reloads",
        ) => Some("any row means an audience refuses writes: the first one answers"),
        (
            "sequence.rs",
            "SELECT device,number,digest FROM _coven_last_claims ORDER BY device",
            "_coven_last_claims",
        ) => Some("snapshot coverage records each device's last consumed claim"),
        (
            "merge_store.rs",
            "SELECT timestamp,number FROM _coven_writes INDEXED BY sqlite_autoindex__coven_writes_1 WHERE (slot<=?1 OR ({WRITE_DEVICE_SQL}=?2 AND number<?3)) ORDER BY timestamp DESC LIMIT 1",
            "_coven_writes",
        ) => Some(
            "the timestamp index walks from the newest write down and stops at the first one the applied write had read",
        ),
        ("snapshot_view.rs", _, "temp._coven_snapshot_losses") => {
            Some("a snapshot lists the row of each loss that it gathered for its writing")
        }
        ("snapshot_view.rs", _, "l") if sql.contains("temp._coven_snapshot_listed l") => {
            Some("a snapshot file has the records of each row that it lists")
        }
        ("snapshot_write.rs", _, "c") if sql.contains("FROM _coven_last_claims c") => {
            Some("a snapshot file lists the last write of each device")
        }
        ("snapshot_write.rs", _, "n") if sql.contains("FROM temp._coven_snapshot_writes n") => {
            Some("a snapshot file has each write that it gathered")
        }
        (
            "write_boundary.rs",
            "SELECT slot FROM _coven_boundaries WHERE kind='schema' AND audience=?1 AND snapshot_device=?2 AND snapshot_number=?3",
            "_coven_boundaries",
        ) => Some("the store keeps one raise for each breaking version of an audience"),
        (
            "write_boundary.rs",
            "SELECT b.kind,b.version,b.audience,b.snapshot_device,b.snapshot_number,b.slot,b.included,b.applied FROM _coven_boundaries b ORDER BY b.slot",
            "b",
        ) => Some("boundary selection folds each retained raise and reset in slot order"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "internal_schema_scan_reasons_tests.rs"]
mod tests;
