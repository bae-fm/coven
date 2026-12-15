//! Calls tests make on a store: SQL in one write, and a count of a table's rows.

use crate::StoreDatabase;
use coven_database_base::DbError;

pub use coven_database_transactions::test_support::{notes, NOTES};

pub async fn sql(database: &StoreDatabase, sql: &'static str) -> Result<(), DbError> {
    database
        .write(move |context| {
            context.execute_batch(sql)?;
            Ok(())
        })
        .await
}

pub fn count(database: &StoreDatabase, table: &str) -> i64 {
    database.inspect_writer(|db, _| {
        db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0)).unwrap()
    })
}
