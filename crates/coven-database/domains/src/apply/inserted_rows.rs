//! The rows a local write inserts that removal need not judge (§9.3).
//!
//! SQLite judged each row the app's statements inserted: its CHECKs, its
//! unique values and its foreign keys, on the values the write's record then
//! holds. Only a row the app can't see could still take such a row out, so the
//! removal rules run for it only when one could. `unjudged` finds the rows
//! where none could; `proofs/merge.md` B9 (`fresh_rows_shown`) is why they show
//! and every other row keeps the removal it has without them.

use crate::merge::merge_store::MergeStore;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_merge::{Audience, RowId, RowUpdate};
use std::collections::{BTreeMap, BTreeSet};

/// The rows of `updates` that show whatever the removal rules would say, so
/// no rule is evaluated for them.
///
/// A row is one of these when the write inserts it, nothing the app can't see
/// competes with it, and nothing stored points at it:
///
/// - *present, passing its CHECKs, outside a deleted circle*: the write
///   inserts it, SQLite checked its values as the statement ran, and a write
///   into a deleted circle is refused when it is queued.
/// - *no rival for its key*: no merge row of its table and key exists in any
///   audience, so no row of any audience holds its key, taken out or not. A
///   row of the write with the same key is a stored row, which has one.
/// - *no rival for a unique value*: no taken-out row of its table claims a
///   unique value in its audience. SQLite's unique indexes include the
///   audience and leave no shown row with its values; a row of the write that
///   takes the same value is touched, and the recompute reaches this one
///   through the app's row.
/// - *nothing stored points at it*: a stored row naming it as a parent is a
///   row its arrival could bring back.
///
/// Its references are fresh without a check. The write's record names each
/// parent from the app's row, which the app shows. Each parent is one of:
///
/// - *a row the write inserts that this function returns too*: it shows, for
///   the reasons given here.
/// - *a row that brings its children into the recompute's region*, so this row
///   is judged with it: one the write inserts that this function doesn't
///   return, one the write puts back after a rule took it out, one of which the
///   write changes what the rules read, or one that such a change reaches from
///   another row.
/// - *any other row*, whether or not the write updates it: it was shown before
///   the write and keeps showing.
pub fn unjudged(
    database: &StoreSql,
    store: &MergeStore<'_>,
    updates: &BTreeMap<RowId, RowUpdate<Value>>,
) -> Result<BTreeSet<RowId>, DbError> {
    store.load_key_rows(updates.keys().map(|row| (row.table.as_str(), row.key.as_slice())))?;
    let mut claiming = BTreeMap::<(&str, &Audience), bool>::new();
    let mut rows = BTreeSet::new();
    for (id, update) in updates {
        if !update.state.present() || !store.key_rows(&id.table, &id.key)?.is_empty() {
            continue;
        }
        let claims = match claiming.get(&(id.table.as_str(), &id.audience)) {
            Some(claims) => *claims,
            None => {
                let claims = coven_database_base::row_queries::holds_claims(
                    database,
                    &id.table,
                    &id.audience,
                )?;
                claiming.insert((id.table.as_str(), &id.audience), claims);
                claims
            }
        };
        if !claims {
            rows.insert(id.clone());
        }
    }
    for pointed in coven_database_base::row_queries::pointed_at(database, &rows)? {
        rows.remove(&pointed);
    }
    Ok(rows)
}
