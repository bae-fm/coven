/// Fill this domain's tables from the rows of the plan audit's `fixture`
/// table, inside its transaction (`internal_schema_scan_reasons_tests.rs`).
#[cfg(test)]
pub(crate) fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_gone_storage_cleared SELECT n FROM fixture;
         INSERT INTO _coven_requests_ended SELECT n FROM fixture;",
    )
    .unwrap();
}

#[cfg(test)]
#[path = "database_operations_tests/journal.rs"]
pub(crate) mod journal;

#[cfg(test)]
#[path = "database_operations_tests/operation.rs"]
pub(crate) mod operation;

#[cfg(test)]
#[path = "database_operations_tests/pending.rs"]
pub(crate) mod pending;

#[cfg(test)]
#[path = "database_operations_tests/retry.rs"]
pub(crate) mod retry;
