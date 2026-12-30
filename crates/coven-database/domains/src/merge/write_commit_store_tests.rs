use crate::test_support::coven_tables;
use coven_merge::{Audience, RowId};

/// Generations stored together: a new one is fresh, one already stored is
/// found, given the new writer and not fresh, and the others keep theirs.
#[test]
fn stored_generations_tell_inserted_from_found() {
    let directory = tempfile::tempdir().unwrap();
    let mut writer = coven_tables(&directory.path().join("store.db"));
    let row = |n: u8| RowId { table: "notes".into(), key: vec![n], audience: Audience::Store };
    let (one, two, three) = (row(1), row(2), row(3));
    fn store(row: &RowId, generation: u64, writer: i64) -> super::Generation<'_> {
        super::Generation { row, generation, writer, columns: None }
    }
    writer
            .transaction(|writer| {
                let write = |n: u8| {
                    writer.query_row(
                        "INSERT INTO _coven_writes(timestamp,number,read_through,slot,schema_version) VALUES(?1,?2,zeroblob(8),NULL,1) RETURNING id",
                        sqlive::rusqlite::params![vec![n; 16], vec![0, 0, 0, 0, 0, 0, 0, n]],
                        |r| r.get::<_, i64>(0),
                    )
                };
                let (early, late) = (write(1)?, write(2)?);
                let first = super::store_generations(writer, &[store(&one, 1, early), store(&two, 1, early)])?;
                assert!(first.values().all(|stored| stored.fresh));
                let second = super::store_generations(
                    writer,
                    &[store(&one, 1, late), store(&three, 1, late), store(&one, 2, late)],
                )?;
                assert!(!second[&(&one, 1)].fresh);
                assert_eq!(second[&(&one, 1)].ordinal, first[&(&one, 1)].ordinal);
                assert!(second[&(&three, 1)].fresh);
                assert!(second[&(&one, 2)].fresh);
                let writers: Vec<(Vec<u8>, Vec<u8>, i64)> = writer.query(
                    "SELECT key,generation,write_id FROM _coven_rows ORDER BY key,generation",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
                let generation = |n: u64| n.to_be_bytes().to_vec();
                assert_eq!(
                    writers,
                    [
                        (vec![1], generation(1), late),
                        (vec![1], generation(2), late),
                        (vec![2], generation(1), early),
                        (vec![3], generation(1), late),
                    ]
                );
                Ok::<_, coven_database_base::DbError>(())
            })
            .unwrap();
}
