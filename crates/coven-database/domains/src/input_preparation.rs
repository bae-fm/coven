//! Bounded decoded records prepared independently of the application writer.
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use std::cell::Cell;

/// A transaction-local catalog on the input connection, for one input
/// transaction. Its SQLite temporary storage spills to disk; each cursor
/// materializes only one bounded record.
pub struct PreparedInputs<'a> {
    db: &'a StoreSql,
    next: Cell<i64>,
}
impl<'a> PreparedInputs<'a> {
    /// Create the catalog in the transaction `db` has open. A failed
    /// transaction rolls it back; `finish` drops it once its records are read.
    pub fn new(db: &'a StoreSql) -> Result<Self, DbError> {
        db.batch("CREATE TEMP TABLE _coven_prepared_records(source INTEGER NOT NULL,ordinal INTEGER NOT NULL,record BLOB NOT NULL,PRIMARY KEY(source,ordinal)) WITHOUT ROWID")?;
        Ok(Self { db, next: Cell::new(0) })
    }
    /// Drop the catalog and every record prepared in it.
    pub fn finish(self) -> Result<(), DbError> {
        Ok(self.db.batch("DROP TABLE temp._coven_prepared_records")?)
    }
    /// The prepared records of one part.
    pub fn records(&self) -> PreparedRecords<'a> {
        let id = self.next.get();
        self.next.set(id + 1);
        PreparedRecords { db: self.db, id, count: 0 }
    }
}

/// Records kept on the input database until the write reads them.
pub struct PreparedRecords<'a> {
    db: &'a StoreSql,
    id: i64,
    count: i64,
}
impl PreparedRecords<'_> {
    /// Add one record.
    pub fn push(&mut self, bytes: Vec<u8>) -> Result<(), DbError> {
        self.db.execute(
            "INSERT INTO temp._coven_prepared_records VALUES(?1,?2,?3)",
            (self.id, self.count, bytes),
        )?;
        self.count += 1;
        Ok(())
    }
    /// Pass each record to `consume`, in order.
    pub fn each(
        &self,
        mut consume: impl FnMut(Vec<u8>) -> Result<(), DbError>,
    ) -> Result<(), DbError> {
        self.db.for_each(
            "SELECT record FROM temp._coven_prepared_records WHERE source=?1 ORDER BY ordinal",
            [self.id],
            |row| consume(row.get(0)?),
        )
    }
}
