#[path = "database_sync_tests/download.rs"]
pub(crate) mod download;

#[path = "database_sync_tests/internal_schema_retry_effect.rs"]
pub(crate) mod internal_schema_retry_effect;

#[path = "database_sync_tests/internal_schema_sync_status.rs"]
pub(crate) mod internal_schema_sync_status;

#[path = "database_sync_tests/joining_write.rs"]
pub(crate) mod joining_write;

#[path = "database_sync_tests/judge.rs"]
pub(crate) mod judge;

#[path = "database_sync_tests/judge_place.rs"]
pub(crate) mod judge_place;

#[path = "database_sync_tests/judge_view.rs"]
pub(crate) mod judge_view;

#[path = "database_sync_tests/migration_change.rs"]
pub(crate) mod migration_change;

#[path = "database_sync_tests/migration_receive.rs"]
pub(crate) mod migration_receive;

#[path = "database_sync_tests/network_facts.rs"]
pub(crate) mod network_facts;

#[path = "database_sync_tests/write_apply.rs"]
pub(crate) mod write_apply;
