//! coven's measurements, which `scripts/perf.sh run` starts: a program and no
//! test (bazel/rust_test.bzl).

#[path = "support/grace_clock.rs"]
mod grace_clock;
#[path = "support/notes.rs"]
mod notes;
#[path = "measure/restore.rs"]
mod restore;
#[path = "measure/snapshot_growth.rs"]
mod snapshot_growth;

use coven_database::test_utils::run_measurement;

fn main() {
    run_measurement(&[
        ("restore-checked", restore_checked),
        ("restore-plain", restore_plain),
        ("restore-projections", restore_projections),
        ("snapshot-cost", snapshot_cost),
        ("snapshot-growth", growth),
    ]);
}

#[tokio::main]
async fn restore_checked() {
    restore::restore_checked().await;
}

#[tokio::main]
async fn restore_plain() {
    restore::restore_plain().await;
}

#[tokio::main]
async fn restore_projections() {
    restore::restore_projections().await;
}

#[tokio::main]
async fn snapshot_cost() {
    restore::snapshot_cost().await;
}

#[tokio::main]
async fn growth() {
    snapshot_growth::snapshot_growth().await;
}
