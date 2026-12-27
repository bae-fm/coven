//! The store database's measurements, which `scripts/perf.sh run` starts: a
//! program and no test (bazel/rust_test.bzl).

use coven_database_owners::measurements;
use coven_database_owners::test_utils::run_measurement;

fn main() {
    run_measurement(&[
        ("joined-live-query", joined_live_query),
        ("queue-by-release", queue_by_release),
        ("unpinned-releases", unpinned_releases),
        ("store-size", store_size),
    ]);
}

#[tokio::main(flavor = "current_thread")]
async fn joined_live_query() {
    measurements::joined_live_query().await;
}

#[tokio::main(flavor = "current_thread")]
async fn queue_by_release() {
    measurements::queue_by_release().await;
}

#[tokio::main(flavor = "current_thread")]
async fn unpinned_releases() {
    measurements::unpinned_releases().await;
}

#[tokio::main(flavor = "current_thread")]
async fn store_size() {
    measurements::store_size().await;
}
