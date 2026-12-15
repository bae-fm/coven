use super::*;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, WriteId};
use std::collections::BTreeSet;

/// Each read keys its table's rows by primary-key columns and names every
/// other column, so any change to a named row counts.
#[test]
fn reads_key_rows_by_primary_key_and_name_every_other_column() {
    let connection = sqlive::rusqlite::Connection::open_in_memory().unwrap();
    connection.execute_batch(&coven_database_base::internal_schema::initial_schema()).unwrap();
    let device = DeviceId(1);
    let samples = [
        PrerequisiteRows::Slot,
        PrerequisiteRows::Claim,
        PrerequisiteRows::Write(WriteId { device, number: 1 }),
        PrerequisiteRows::Reload(Audience::Store),
        PrerequisiteRows::ProviderAccess("ana@example.com".into()),
        PrerequisiteRows::Operation(coven_database_base::OperationId(1)),
    ];
    for sample in samples {
        for read in sample.reads() {
            let columns: Vec<(String, i64)> = connection
                .prepare("SELECT name,pk FROM pragma_table_info(?1)")
                .unwrap()
                .query_map([&read.table], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert!(!columns.is_empty(), "{} exists", read.table);
            let others: BTreeSet<String> =
                columns.iter().filter(|(_, pk)| *pk == 0).map(|(name, _)| name.clone()).collect();
            assert_eq!(read.columns, others, "{}", read.table);
            let primary: BTreeSet<String> =
                columns.iter().filter(|(_, pk)| *pk > 0).map(|(name, _)| name.clone()).collect();
            let mut keyed = BTreeSet::new();
            read.scope.columns(&mut keyed);
            assert!(keyed.is_subset(&primary), "{}", read.table);
        }
    }
}
