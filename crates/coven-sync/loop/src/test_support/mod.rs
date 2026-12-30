//! The whole store's test support: groups of installations that run
//! `SequenceSync`, and their invites.

pub mod app_updates;
pub mod around_migrations;
pub mod group;
pub mod group_invites;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
