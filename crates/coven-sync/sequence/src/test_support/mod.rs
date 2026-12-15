//! Each part's test support: the part's own pass, and the calls of the app's
//! write steps that its tests make. A part's pass is `SequenceSync::pass`'s
//! function run through the part and the parts below it.

pub mod group;
pub mod group_invites;
pub mod history;
pub mod invites;
pub mod keys;
pub mod operations;
pub mod retention;
pub mod sequence;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
