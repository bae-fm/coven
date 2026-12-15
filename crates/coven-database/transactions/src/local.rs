//! The local group of coven-database's transactions part.

pub mod file_write;
pub mod joining_write;
pub mod local_write;
pub mod queue_write;
pub mod staged_files;
pub mod write_record;

#[cfg(test)]
#[path = "local/execution_capture_tests.rs"]
mod execution_capture_tests;

#[cfg(test)]
#[path = "local/removal_tests.rs"]
mod removal_tests;
