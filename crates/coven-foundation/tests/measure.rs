//! coven-foundation's measurement, which `scripts/perf.sh run` starts: a
//! program and no test (bazel/rust_test.bzl).

fn main() {
    sqlive::run_measurement(&[("staged-batch", staged_batch)]);
}

fn staged_batch() {
    #[cfg(unix)]
    for (layout, batch) in coven_foundation::files::staged_batch_cost() {
        sqlive::report_time(&format!("staged_batch/{layout}"), batch);
    }
    #[cfg(not(unix))]
    panic!("a staged batch's folders are flushed on Unix alone");
}
