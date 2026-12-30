use super::*;
use coven_foundation::id_source::DeviceId;
use coven_merge::{Audience, WriteId};
use std::collections::{BTreeMap, BTreeSet};

/// A reload's `attempted` is what the last failed attempt at it read, by which
/// the pass alone decides whether to try again (§18.3). No waiting operation
/// reads it, so a change of it is no evidence for a wait.
const NOT_EVIDENCE: (&str, &str) = ("_coven_data_reloads", "attempted");

/// The columns of each unique index of `table` that covers every row.
fn unique_keys(connection: &sqlive::rusqlite::Connection, table: &str) -> Vec<BTreeSet<String>> {
    let mut indexes = BTreeMap::<String, BTreeSet<String>>::new();
    let mut statement = connection
        .prepare(
            "SELECT i.name,c.name FROM pragma_index_list(?1) AS i, pragma_index_info(i.name) AS c
             WHERE i.\"unique\"=1 AND i.partial=0",
        )
        .unwrap();
    let columns = statement
        .query_map([table], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap();
    for column in columns {
        let (index, column) = column.unwrap();
        indexes.entry(index).or_default().insert(column);
    }
    indexes.into_values().collect()
}

/// Each read keys its table's rows by primary-key columns, or by those of a
/// unique index, and names every other column but [`NOT_EVIDENCE`], so any
/// change to a named row that the waiting work reads counts.
#[test]
fn reads_key_rows_by_a_unique_key_and_name_every_other_column_it_waits_on() {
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
            let primary: BTreeSet<String> =
                columns.iter().filter(|(_, pk)| *pk > 0).map(|(name, _)| name.clone()).collect();
            let mut keyed = BTreeSet::new();
            read.scope.columns(&mut keyed);
            assert!(
                keyed.is_subset(&primary) || unique_keys(&connection, &read.table).contains(&keyed),
                "{}",
                read.table
            );
            let others: BTreeSet<String> = columns
                .iter()
                .filter(|(name, pk)| {
                    *pk == 0
                        && !keyed.contains(name)
                        && (read.table.as_str(), name.as_str()) != NOT_EVIDENCE
                })
                .map(|(name, _)| name.clone())
                .collect();
            assert_eq!(read.columns, others, "{}", read.table);
        }
    }
}
