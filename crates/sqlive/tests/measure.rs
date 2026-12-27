//! sqlive's measurements, which `scripts/perf.sh run` starts: a program and
//! no test (bazel/rust_test.bzl).

use sqlive::measurements;

fn main() {
    sqlive::run_measurement(&[
        ("app-statements", measurements::app_statements),
        ("local-table-writes", local_table_writes),
        ("statistics", measurements::statistics),
        ("commits-under-live-query", commits_under_live_query),
        ("joined-live-query", joined_live_query),
        ("judged-writes", judged_writes),
    ]);
}

#[tokio::main(flavor = "current_thread")]
async fn local_table_writes() {
    measurements::local_table_writes().await;
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn commits_under_live_query() {
    measurements::commits_under_live_query().await;
}

#[tokio::main(flavor = "current_thread")]
async fn joined_live_query() {
    measurements::joined_live_query().await;
}

#[tokio::main(flavor = "current_thread")]
async fn judged_writes() {
    measurements::judged_writes().await;
}
