//! Stores a test downloads other devices' writes into: notes, a parent with
//! links, and circle notes with children, on a clock fixed at one second.

use crate::test_support::{notes, TestStore, NOTES};
use crate::StoreDatabase;
use coven_database_base::{RowIdentity, SyncedTable};
use coven_database_transactions::Migration;
use coven_foundation::clock::FixedClock;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

pub async fn open(store: &TestStore) -> StoreDatabase {
    store
        .builder(notes(), vec![Migration::addition(1, "notes", NOTES)])
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1))))
        .open()
        .await
        .unwrap()
}

pub const REFERENCES: &str = "CREATE TABLE parents(id TEXT NOT NULL PRIMARY KEY); CREATE TABLE links(id TEXT NOT NULL PRIMARY KEY,parent TEXT REFERENCES parents(id) ON DELETE SET NULL); CREATE INDEX links_parent ON links(parent)";
pub fn references() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("parents", RowIdentity::SharedKey),
        SyncedTable::new("links", RowIdentity::SharedKey),
    ]
}
pub async fn reference_db(store: &TestStore) -> StoreDatabase {
    store
        .builder(references(), vec![Migration::addition(1, "references", REFERENCES)])
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1))))
        .open()
        .await
        .unwrap()
}

pub const CIRCLE_SCHEMA: &str = "CREATE TABLE notes(id TEXT NOT NULL PRIMARY KEY,audience TEXT NOT NULL,title TEXT); CREATE TABLE children(id TEXT NOT NULL PRIMARY KEY,note TEXT NOT NULL REFERENCES notes(id) ON DELETE CASCADE); CREATE INDEX child_note ON children(note)";
pub fn circle_tables() -> Vec<SyncedTable> {
    vec![
        SyncedTable::new("notes", RowIdentity::IndependentUuid).audience_column("audience"),
        SyncedTable::new("children", RowIdentity::IndependentUuid).audience_from("note"),
    ]
}
pub async fn circle_db(store: &TestStore) -> StoreDatabase {
    store
        .builder(circle_tables(), vec![Migration::addition(1, "circles", CIRCLE_SCHEMA)])
        .clock(Arc::new(FixedClock::new(UNIX_EPOCH + Duration::from_secs(1))))
        .open()
        .await
        .unwrap()
}
