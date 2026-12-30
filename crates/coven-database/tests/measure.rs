//! The store database's measurements through its public calls, which
//! `scripts/perf.sh run` starts: a program and no test (bazel/rust_test.bzl).
//! The library is built here as it ships, without its test-only hooks into
//! its own calls.

#[path = "measure/bulk_write.rs"]
mod bulk_write;
#[path = "measure/inserts.rs"]
mod inserts;
#[path = "measure/local_writes.rs"]
mod local_writes;
#[path = "measure/restore_rows.rs"]
mod restore_rows;
#[path = "measure/sending_state.rs"]
mod sending_state;
#[path = "measure/write_per_row.rs"]
mod write_per_row;

use coven_database::test_utils::run_measurement;

fn main() {
    run_measurement(&[
        ("app-statements", app_statements),
        ("local-table-writes", local_table_writes),
        ("commits-under-live-query", commits_under_live_query),
        ("bulk-write", bulk_write),
        ("release-import", release_import),
        ("release-import-with-live-queries", release_import_with_live_queries),
        ("release-import-with-files", release_import_with_files),
        ("joined-query-runs", joined_query_runs),
        ("synced-insert", synced_insert),
        ("write-cost-per-row", write_cost_per_row),
        ("restore-rows", restore_rows),
        ("restore-fill", restore_fill),
        // No scenario of perf.py: it takes minutes and tens of gigabytes.
        ("restore-20m-rows", restore_20m_rows),
        ("sending-state", sending_state),
    ]);
}

#[tokio::main(flavor = "current_thread")]
async fn app_statements() {
    local_writes::app_statements().await;
}

#[tokio::main(flavor = "current_thread")]
async fn local_table_writes() {
    local_writes::local_table_writes().await;
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn commits_under_live_query() {
    local_writes::commits_under_live_query().await;
}

#[tokio::main]
async fn bulk_write() {
    bulk_write::clearing_a_local_table().await;
}

#[tokio::main]
async fn release_import() {
    inserts::release_import().await;
}

#[tokio::main]
async fn release_import_with_live_queries() {
    inserts::release_import_with_live_queries().await;
}

#[tokio::main]
async fn release_import_with_files() {
    inserts::release_import_with_files().await;
}

#[tokio::main]
async fn joined_query_runs() {
    inserts::joined_query_runs().await;
}

#[tokio::main]
async fn synced_insert() {
    inserts::synced_insert().await;
}

#[tokio::main(flavor = "current_thread")]
async fn write_cost_per_row() {
    write_per_row::write_cost_per_row().await;
}

#[tokio::main(flavor = "current_thread")]
async fn sending_state() {
    sending_state::reading_what_is_being_sent().await;
}

#[tokio::main]
async fn restore_rows() {
    restore_rows::restore_rows(1_000_000).await;
}

#[tokio::main]
async fn restore_fill() {
    restore_rows::restore_fill().await;
}

#[tokio::main]
async fn restore_20m_rows() {
    restore_rows::restore_rows(20_000_000).await;
}
