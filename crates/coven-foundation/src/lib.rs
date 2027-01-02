//! Coven's clock, id source, the names its columns hold its values by,
//! atomic file writes, store directories and locks,
//! the watch of the device's network, the helpers that take a lock whose
//! holder may have panicked, and the helpers that run coven's own
//! work apart from its caller, turning a panic in it into a value or a report
//! to the app's bug sink, and its runtime shutting down into a value.
//!
//! A service that runs as WebAssembly uses the ids and the names alone: it has
//! no files, no network of its own and no runtime to run work on.

#[cfg(not(target_arch = "wasm32"))]
pub mod clock;
pub mod column_names;
#[cfg(not(target_arch = "wasm32"))]
pub mod counted;
#[cfg(not(target_arch = "wasm32"))]
pub mod files;
pub mod id_source;
#[cfg(target_os = "android")]
pub mod java_exception;
#[cfg(not(target_arch = "wasm32"))]
pub mod locks;
#[cfg(not(target_arch = "wasm32"))]
pub mod network_watch;
#[cfg(not(target_arch = "wasm32"))]
pub mod progress;
#[cfg(not(target_arch = "wasm32"))]
pub mod sharing;
#[cfg(not(target_arch = "wasm32"))]
pub mod task;
#[cfg(not(target_arch = "wasm32"))]
pub mod uuid_text;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_work;

/// A test for each entry, which awaits `helper` with the entry's arguments,
/// under the test `attribute`: the cases of a check run as tests of their
/// own, in parallel, each timed and named when it fails. Under the attribute
/// `test`, `helper` is not async, and each test calls it.
///
/// ```text
/// coven_foundation::test_cases! {
///     tokio::test;
///     a_check_of_a_case;
///     the_first_case(1, "one");
///     the_second_case(2, "two");
/// }
/// ```
#[cfg(any(test, feature = "test-utils"))]
#[macro_export]
macro_rules! test_cases {
    (test; $helper:path; $($name:ident($($arg:expr),*);)*) => {$(
        #[test]
        fn $name() {
            $helper($($arg),*);
        }
    )*};
    ($attribute:meta; $helper:path; $($name:ident($($arg:expr),*);)*) => {$(
        #[$attribute]
        async fn $name() {
            $helper($($arg),*).await;
        }
    )*};
}
