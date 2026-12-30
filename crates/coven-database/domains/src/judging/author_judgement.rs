//! The author's judgement of its own write (§9.6): the check every receiver
//! makes, run before the write is queued. A change receivers would refuse
//! refuses the whole local transaction.

use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::write::WriteRecord;

/// Judge a queued write's changes, and refuse it if any change fails.
pub fn judge_own_write(
    database: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    record: &WriteRecord,
) -> Result<(), DbError> {
    let judgement = crate::judging::judge::judge(
        database,
        call,
        schema,
        crate::judging::judge::Originals::Held(record),
    )?;
    #[cfg(any(test, feature = "test-utils"))]
    call.judged((record.clone(), judgement.clone()));
    // A refused action follows from its root, so name a refused direct
    // change first: a row the app's own SQL changed.
    let refused = judgement
        .rows
        .iter()
        .filter_map(|(row, checked)| Some((row, checked.derived, checked.check.as_ref().err()?)))
        .min_by_key(|(_, derived, _)| *derived);
    if let Some((row, _, failure)) = refused {
        return Err(crate::store::permission::refusal(row, failure)?);
    }
    #[cfg(any(test, feature = "test-utils"))]
    for (row, checked) in judgement.rows {
        use coven_database_base::judgement::ChangeVerdict;
        let write = record.header.position;
        let verdict = match checked.derived {
            true => ChangeVerdict::Derived(checked.causes(write)),
            false => ChangeVerdict::Applied,
        };
        call.decided(coven_format::write_sources::ChangeId { write, row }, verdict);
    }
    Ok(())
}
