//! The counted data beneath this installation's provisional write queue.
//!
//! While originals await slots, preserve the published merge state separately.
//! An incoming slot puts back the kept rows it reaches, then folds again the
//! queued writes that reach them (§6.2). App rows are materialized only after
//! both folds, in the enclosing transaction.
//!
//! coven puts back nothing of a row it holds (`holds`), of a table that the app
//! stopped declaring with no migration, and folds no write over it again: its
//! records stay as the queue left them. The state kept aside for it takes this device's writes as they
//! land instead (`advance`), so a migration that syncs the table again finds
//! the row's state without the writes still queued.
//!
//! The kept state holds only what no removal rule decides. Whether a row the
//! kept rows reach shows in the counted projection, and its removal loss, are
//! worked out under the schema that reads them (`removals`); a breaking
//! migration can change those rules (§6.2).

use crate::history::removal_view::{DatabaseRemovalView, States};
use crate::merge::merge_store::MergeStore;
use coven_database_base::removal_schema::TableRules;
use coven_database_base::schema::Schema;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{decoded, encoded};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::{
    loss::{Loss, LossCause, LossValues},
    merge_fields,
    snapshot_rows::MergeRow,
    value::Value,
    write::{RowChange, WriteHeader, WritePart, WriteRecord},
};
use coven_merge::{
    Audience, Cell, LostChange, LostKey, LostValue, RemovalResult, RowId, RowState, RowUpdate,
};
use sqlive::rusqlite::params;
use std::collections::{BTreeMap, BTreeSet};

/// Whether anything is published beside the queue.
pub fn exists(db: &StoreSql) -> Result<bool, DbError> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM _coven_published)", [], |r| r.get(0))?)
}

/// How many rows one statement of `capture_rows` covers.
const CAPTURE_CHUNK: usize = 500;

/// A `VALUES` list of `count` row identities, each `(table, key, audience)`.
fn identity_values(count: usize) -> String {
    vec!["(?,?,?)"; count].join(",")
}

/// The parameters of `identity_values` for `rows`.
fn identity_parameters<'r>(rows: &[&'r RowId]) -> Vec<&'r dyn sqlive::rusqlite::ToSql> {
    rows.iter()
        .flat_map(|row| [&row.table as &dyn sqlive::rusqlite::ToSql, &row.key, &row.audience])
        .collect()
}

/// Preserve each affected row once, before provisional changes reach it. A
/// row kept already keeps what it kept: the first capture wins. Rows are kept
/// aside a chunk at a time, so a write's rows share each statement.
pub fn capture_rows<'a>(
    db: &StoreSql,
    #[cfg_attr(
        not(any(test, feature = "test-utils")),
        expect(unused_variables, reason = "only tests count coven's work")
    )]
    call: &StoreCall<'_>,
    store: &MergeStore<'_>,
    rows: impl IntoIterator<Item = &'a RowId>,
) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_published(singleton) VALUES(1) ON CONFLICT DO NOTHING", [])?;
    let rows: BTreeSet<&RowId> = rows.into_iter().collect();
    let rows: Vec<&RowId> = rows.into_iter().collect();
    for chunk in rows.chunks(CAPTURE_CHUNK) {
        let kept: BTreeSet<RowId> = db
            .query(
                &format!(
                    "WITH k(t,k,a) AS (VALUES {}) SELECT k.t,k.k,k.a FROM k CROSS JOIN _coven_published_rows p ON p.table_name=k.t AND p.key=k.k AND p.audience=k.a",
                    identity_values(chunk.len())
                ),
                sqlive::rusqlite::params_from_iter(identity_parameters(chunk)),
                coven_database_base::row_queries::read_identity,
            )?
            .into_iter()
            .collect();
        let new: Vec<&RowId> = chunk.iter().copied().filter(|row| !kept.contains(*row)).collect();
        if new.is_empty() {
            continue;
        }
        #[cfg(any(test, feature = "test-utils"))]
        call.record_work(|work| work.published_rows += new.len());
        let states = new
            .iter()
            .map(|row| Ok(store.row_without_losses(row)?.state))
            .collect::<Result<Vec<_>, DbError>>()?;
        put_rows(db, &states)?;
        keep_losses(db, &new)?;
        db.execute(
            &format!(
                "WITH k(t,k,a) AS (VALUES {}) INSERT INTO _coven_published_creations SELECT c.* FROM k CROSS JOIN _coven_creations c ON c.table_name=k.t AND c.key=k.k AND c.audience=k.a",
                identity_values(new.len())
            ),
            sqlive::rusqlite::params_from_iter(identity_parameters(&new)),
        )?;
        db.execute(
            &format!(
                "WITH k(t,k,a) AS (VALUES {}) INSERT INTO _coven_published_file_refs(table_name,key,audience,device,object) SELECT f.table_name,f.key,k.a,f.device,f.object FROM k CROSS JOIN _coven_row_file_refs f ON f.table_name=k.t AND f.key=k.k WHERE true ON CONFLICT DO NOTHING",
                identity_values(new.len())
            ),
            sqlive::rusqlite::params_from_iter(identity_parameters(&new)),
        )?;
    }
    Ok(())
}

/// Keep a row's record in the counted state, under the row it names.
pub fn put_row(db: &StoreSql, state: RowState<Value>) -> Result<(), DbError> {
    put_rows(db, &[state])
}

/// Keep each state's record in the counted state, under the row it names, and
/// name the writes they hold.
fn put_rows(db: &StoreSql, states: &[RowState<Value>]) -> Result<(), DbError> {
    use coven_database_base::insert_rows::{insert_rows, value};
    let mut ordinals = BTreeMap::new();
    let mut names = Vec::new();
    for state in states {
        let row = state.row();
        let writes: BTreeSet<_> = state
            .generations()
            .values()
            .copied()
            .chain(state.cells().values().map(|cell| cell.write))
            .collect();
        for write in writes {
            let ordinal = match ordinals.get(&write) {
                Some(ordinal) => *ordinal,
                None => {
                    let ordinal = crate::merge::write_commit::ordinal(db, write)?;
                    ordinals.insert(write, ordinal);
                    ordinal
                }
            };
            names.push(vec![
                value(&row.table)?,
                value(&row.key)?,
                value(&row.audience)?,
                value(&ordinal)?,
            ]);
        }
    }
    insert_rows(
        db,
        4,
        &names,
        |values| {
            format!("INSERT INTO _coven_published_writes(table_name,key,audience,write_id) VALUES {values} ON CONFLICT DO NOTHING")
        },
        |_| Ok(()),
    )?;
    let mut records = Vec::with_capacity(states.len());
    for state in states {
        let row = state.row();
        records.push(vec![
            value(&row.table)?,
            value(&row.key)?,
            value(&row.audience)?,
            value(&encoded(merge_fields::encode_merge_row(&MergeRow { state: state.clone() }))?)?,
        ]);
    }
    insert_rows(
        db,
        4,
        &records,
        |values| {
            format!(
                "INSERT INTO _coven_published_rows(table_name,key,audience,record) VALUES {values}"
            )
        },
        |_| Ok(()),
    )?;
    Ok(())
}

/// Keep a loss in the counted state, beside its row's record.
pub fn put_loss(db: &StoreSql, loss: &Loss) -> Result<(), DbError> {
    name_writes(db, &loss.row, crate::history::forget_entries::active_writes(loss))?;
    db.execute(
        "INSERT INTO _coven_published_losses(table_name,key,audience,record) VALUES(?1,?2,?3,?4)",
        params![
            loss.row.table,
            loss.row.key,
            &loss.row.audience,
            encoded(merge_fields::encode_loss(loss))?
        ],
    )?;
    Ok(())
}

/// Record that the counted state kept for `row` names `writes`, whose
/// entries it reads when it is put back (§16.7).
fn name_writes(
    db: &StoreSql,
    row: &RowId,
    writes: impl IntoIterator<Item = coven_merge::WriteId>,
) -> Result<(), DbError> {
    for write in writes {
        db.execute(
            "INSERT INTO _coven_published_writes(table_name,key,audience,write_id) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
            params![row.table, row.key, &row.audience, crate::merge::write_commit::ordinal(db, write)?],
        )?;
    }
    Ok(())
}

/// Keep the losses of `rows` beside their records. Whether a row shows, and
/// the removal loss that holds it out, are the current rules' outcome:
/// `removals` works them out again under whatever schema reads them. Only
/// what no rule decides is kept: frozen losses, and
/// the cells concurrent writes displaced. A loss of the queue is no part of
/// the counted state (`loss_record::queued`).
fn keep_losses(db: &StoreSql, rows: &[&RowId]) -> Result<(), DbError> {
    for chunk in rows.chunks(CAPTURE_CHUNK) {
        db.for_each(
            &format!(
                "WITH k(t,k,a) AS (VALUES {}) {} WHERE NOT (l.replacement_kind='rules' AND l.frozen=0)",
                identity_values(chunk.len()),
                crate::merge::loss_record::select_listed()
            ),
            sqlive::rusqlite::params_from_iter(identity_parameters(chunk)),
            |r| {
                let loss = crate::merge::loss_record::read(r)?;
                if !crate::merge::loss_record::queued(db, &loss)? {
                    put_loss(db, &loss)?;
                }
                Ok::<_, DbError>(())
            },
        )?;
    }
    Ok(())
}

/// Preserve once, before a queued write changes them, the losses of `rows`
/// under names no synced table has, since a migration dropped or renamed their
/// table: the counted state holds nothing else under those names (§6.2,
/// §18.7).
pub fn capture_dropped<'a>(
    db: &StoreSql,
    rows: impl IntoIterator<Item = &'a RowId>,
) -> Result<(), DbError> {
    db.execute("INSERT INTO _coven_published(singleton) VALUES(1) ON CONFLICT DO NOTHING", [])?;
    for row in rows {
        let audience = &row.audience;
        // A row of a table that the app stopped declaring keeps what it kept
        // as it synced: the queue folds no write over it again.
        let kept: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_published_dropped WHERE table_name=?1 AND key=?2 AND audience=?3)
             OR EXISTS(SELECT 1 FROM _coven_published_losses WHERE table_name=?1 AND key=?2 AND audience=?3)
             OR EXISTS(SELECT 1 FROM _coven_published_rows WHERE table_name=?1 AND key=?2 AND audience=?3)",
            params![row.table, row.key, audience],
            |r| r.get(0),
        )?;
        if kept {
            continue;
        }
        db.execute(
            "INSERT INTO _coven_published_dropped(table_name,key,audience) VALUES(?1,?2,?3)",
            params![row.table, row.key, audience],
        )?;
        keep_losses(db, &[row])?;
    }
    Ok(())
}

/// Before a migration's statement changes `tables`, by lowercase name, keep
/// the counted state of their rows: the migration carries it through the new
/// schema with them (§18.1). A row kept already, by an earlier statement or a
/// queued write, keeps what it kept.
pub fn before_migrating(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &coven_database_base::schema::Schema,
    tables: &BTreeSet<String>,
) -> Result<(), DbError> {
    let store = MergeStore::from_schema(db, call, schema).without_row_cache();
    for table in tables.iter().filter_map(|table| schema.tables.get(table)) {
        let rows = db.query(
            "SELECT table_name,key,audience FROM _coven_rows WHERE table_name=?1
             UNION SELECT table_name,key,audience FROM _coven_lost WHERE table_name=?1",
            [&table.name],
            coven_database_base::row_queries::read_identity,
        )?;
        capture_rows(db, call, &store, &rows)?;
    }
    Ok(())
}

/// The counted state kept aside for `row`, if the queue reached it.
pub fn kept_state(db: &StoreSql, row: &RowId) -> Result<Option<RowState<Value>>, DbError> {
    let Some(bytes) = db
        .query(
            "SELECT record FROM _coven_published_rows WHERE table_name=?1 AND key=?2 AND audience=?3",
            params![row.table, row.key, &row.audience],
            |r| r.get::<_, Vec<u8>>(0),
        )?
        .pop()
    else {
        return Ok(None);
    };
    let oracle = coven_database_base::write_metadata::DatabaseMetadata::new(db);
    let merged = merge_fields::decode_merge_row(&bytes, &oracle)
        .map_err(coven_database_base::write_metadata::MetadataFailure::stored)?;
    Ok(Some(merged.state))
}

/// The counted removals under `schema`, whose synced tables have `rules`, of
/// each row whose stored removal can differ from them (§6.2): the rows the
/// kept rows reach, through children and rivals, as the store holds them or as
/// the slots alone leave them. The result's region is those rows. Every other
/// row reads the same of itself, its parents and its rivals in both, so its
/// stored removal is the counted one (proofs/merge.md B9,
/// `removal_unreached`).
pub fn removals(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &Schema,
    rules: &BTreeMap<String, TableRules>,
) -> Result<RemovalResult, DbError> {
    if !exists(db)? {
        return Ok(RemovalResult::default());
    }
    let mut kept: BTreeSet<RowId> = db
        .query(
            "SELECT table_name,key,audience FROM _coven_published_rows",
            [],
            coven_database_base::row_queries::read_identity,
        )?
        .into_iter()
        .collect();
    let store = MergeStore::from_schema(db, call, schema).with_recent_rows();
    let deleted = crate::store::store_state_tables::deleted_circles(db)?;
    let view = |states| {
        DatabaseRemovalView::without_app(db, call, &store, schema, rules, &deleted, states)
    };
    let (stored, counted) = (view(States::Stored), view(States::Counted));
    kept.retain(|row| stored.covers(row));
    stored.prime(kept.iter().cloned())?;
    counted.prime(kept.iter().cloned())?;
    coven_merge::recompute(&stored, &counted, kept, []).map_err(|e| e.into_db_error(None))
}

/// The counted state of `row`: its kept record, or the store's where the
/// queue didn't reach it.
pub fn counted_state(
    db: &StoreSql,
    store: &MergeStore<'_>,
    row: &RowId,
) -> Result<RowState<Value>, DbError> {
    Ok(match kept_state(db, row)? {
        Some(state) => state,
        None => store.row_without_losses(row)?.state,
    })
}

/// The removal rules of each synced table of `before`, the schema a migration
/// run starts from, by table name. A run reads them before its first
/// statement: they are read from the schema alone, and the statements change
/// it (`removal_losses_of_dropped`).
pub fn rules_before_migrating(
    db: &StoreSql,
    before: &Schema,
) -> Result<BTreeMap<String, TableRules>, DbError> {
    // Every synced table has its columns registered (§18.1).
    let mut rules = BTreeMap::new();
    for name in
        db.query("SELECT DISTINCT lower(table_name) FROM _coven_columns WHERE synced=1", [], |r| {
            r.get::<_, String>(0)
        })?
    {
        if let Some(table) = before.tables.get(&name) {
            rules.insert(table.name.clone(), TableRules::read(db, table)?);
        }
    }
    Ok(rules)
}

/// The counted removal losses of the rows of the tables in `dropped`, by
/// name, under `before`, the schema a migration run starts from, whose synced
/// tables have `rules`. A dropped table keeps them frozen
/// (`published_migration::carry`): once its rules are gone, nothing could work
/// them out again.
///
/// A run's statements are the app's code, so which tables it drops is known
/// only once they have run. `kept` names, in lowercase, the tables whose every
/// row the run has kept aside before changing them, a foreign key's action
/// included: their records hold their values under `before`, and every other
/// table is as `before` has it.
///
/// A row's parents and rivals decide whether it shows (proofs/merge.md B9,
/// `removal_local`), so this reads rows of the dropped tables and of the
/// tables they reference, through any chain, and of no other table. With no
/// dropped table it reads nothing.
pub fn removal_losses_of_dropped(
    db: &StoreSql,
    call: &StoreCall<'_>,
    before: &Schema,
    mut rules: BTreeMap<String, TableRules>,
    dropped: &BTreeSet<String>,
    kept: &BTreeSet<String>,
) -> Result<Vec<Loss>, DbError> {
    if dropped.is_empty() {
        return Ok(Vec::new());
    }
    let lowercase = dropped.iter().map(|table| table.to_ascii_lowercase()).collect();
    // A table the app stops declaring synced is dropped with no statement that
    // kept its rows aside.
    before_migrating(db, call, before, &lowercase)?;
    let kept = kept.union(&lowercase).cloned().collect();
    let deciding = with_referenced(before, lowercase);
    rules.retain(|name, _| deciding.contains(&name.to_ascii_lowercase()));
    coven_database_base::write_schema::with_rule_evaluators(db, before, &rules, || {
        let store = MergeStore::from_schema(db, call, before).with_recent_rows();
        let deleted = crate::store::store_state_tables::deleted_circles(db)?;
        let view = DatabaseRemovalView::without_app(
            db,
            call,
            &store,
            before,
            &rules,
            &deleted,
            States::Migrating { kept: &kept },
        );
        let mut rows = BTreeSet::new();
        for table in rules.keys() {
            rows.extend(db.query(
                "SELECT table_name,key,audience FROM _coven_published_rows WHERE table_name=?1",
                [table],
                coven_database_base::row_queries::read_identity,
            )?);
        }
        view.prime(rows.iter().cloned())?;
        coven_merge::recompute(&view, &view, rows, [])
            .map_err(|e| e.into_db_error(None))?
            .removed
            .into_iter()
            .filter(|(row, _)| dropped.contains(&row.table))
            .map(|(row, rules)| Ok(Loss::removed(&counted_state(db, &store, &row)?, rules)))
            .collect()
    })
}

/// `tables` of `schema`, by lowercase name, with every table they reference,
/// through any chain.
fn with_referenced(schema: &Schema, mut tables: BTreeSet<String>) -> BTreeSet<String> {
    let mut pending: Vec<String> = tables.iter().cloned().collect();
    while let Some(name) = pending.pop() {
        for foreign_key in &schema.tables[&name].foreign_keys {
            let target = foreign_key.target.to_ascii_lowercase();
            if tables.insert(target.clone()) {
                pending.push(target);
            }
        }
    }
    tables
}

/// Forget the published state.
pub fn clear(db: &StoreSql) -> Result<(), DbError> {
    crate::history::forget_entries::unnamed_by_published(db, None)?;
    for table in [
        "_coven_published_writes",
        "_coven_published_rows",
        "_coven_published_losses",
        "_coven_published_creations",
        "_coven_published_dropped",
        "_coven_published_file_refs",
        "_coven_published",
    ] {
        db.execute(&format!("DELETE FROM {table}"), [])?;
    }
    Ok(())
}

/// Release what is kept of `row`.
fn release(db: &StoreSql, row: &RowId) -> Result<(), DbError> {
    crate::history::forget_entries::unnamed_by_published(db, Some(row))?;
    for table in [
        "_coven_published_writes",
        "_coven_published_rows",
        "_coven_published_losses",
        "_coven_published_creations",
        "_coven_published_dropped",
        "_coven_published_file_refs",
    ] {
        db.execute(
            &format!("DELETE FROM {table} WHERE table_name=?1 AND key=?2 AND audience=?3"),
            params![row.table, row.key, &row.audience],
        )?;
    }
    Ok(())
}

/// Release what is kept of `audience`'s rows: a load replaces their records.
pub fn forget_audience(db: &StoreSql, audience: &Audience) -> Result<(), DbError> {
    crate::history::forget_entries::unnamed_by_published(db, None)?;
    for table in [
        "_coven_published_writes",
        "_coven_published_rows",
        "_coven_published_losses",
        "_coven_published_creations",
        "_coven_published_dropped",
        "_coven_published_file_refs",
    ] {
        db.execute(&format!("DELETE FROM {table} WHERE audience=?1"), [audience])?;
    }
    Ok(())
}

/// Whether coven holds `row` as it is through a slot: a row kept aside whose
/// table the app stopped declaring with no migration. coven puts nothing of it
/// back and folds no write over it again, so its records, lost values and
/// creation stay as the queue left them, and `advance` brings its kept record
/// up to date. A breaking migration that stops syncing a table forgets its
/// records and keeps no row's record aside, so it holds none (§18.7).
fn holds(db: &StoreSql, schema: &WriteSchema, row: &RowId) -> Result<bool, DbError> {
    Ok(schema.local(&row.table)
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_published_rows WHERE table_name=?1 AND key=?2 AND audience=?3)",
            params![row.table, row.key, &row.audience],
            |r| r.get(0),
        )?)
}

/// Put back every kept row (`put_back`), delete the queue's losses and release
/// the kept state, but that of the rows coven holds (`holds`), which stays
/// while a write is queued: a slot that changes membership,
/// cut-offs or boundaries changes how every queued write applies, a reload
/// replaces the state beneath them all, and once no queued write is left
/// nothing waits to be folded over the counted state. The rows of each audience
/// in `waiting` stay as they are, with their losses: the app reads them until the
/// audience's reload or rebuild commits (§18.5).
pub fn restore(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    waiting: &BTreeSet<Audience>,
) -> Result<BTreeSet<RowId>, DbError> {
    if !exists(db)? {
        return Ok(BTreeSet::new());
    }
    let rows=db.query("SELECT table_name,key,audience FROM _coven_published_rows UNION SELECT table_name,key,audience FROM _coven_published_losses UNION SELECT table_name,key,audience FROM _coven_published_dropped",[],coven_database_base::row_queries::read_identity)?;
    let mut held = BTreeSet::new();
    for row in &rows {
        if holds(db, schema, row)? {
            held.insert(row.clone());
        }
    }
    let mut touched = crate::merge::loss_record::forget_queued(
        db,
        crate::merge::loss_record::LossTable::Stored,
        |loss| {
            Ok(waiting.contains(&loss.row.audience)
                || crate::merge::loss_record::of_undeclared_change(db, call, schema, loss)?)
        },
    )?;
    touched.retain(|row| schema.syncs(&row.table));
    if rows.iter().any(|row| waiting.contains(&row.audience)) {
        let queued = crate::sending::upload::waiting(db)?;
        for row in rows.into_iter().filter(|row| !waiting.contains(&row.audience)) {
            if held.contains(&row) {
                if !queued {
                    release(db, &row)?;
                }
            } else if release_row(db, call, schema, &row)? {
                touched.insert(row);
            }
        }
        return Ok(touched);
    }
    for row in rows.iter().filter(|row| !held.contains(row)) {
        if put_back(db, call, schema, row)? {
            touched.insert(row.clone());
        }
    }
    if !held.is_empty() && crate::sending::upload::waiting(db)? {
        for row in rows.iter().filter(|row| !held.contains(row)) {
            release(db, row)?;
        }
    } else {
        clear(db)?;
    }
    crate::history::past_changes::put_back(db, call, None)?;
    Ok(touched)
}

/// Before the slot's write `landing` applies, put back those of `rows` the
/// counted projection keeps, and release what it kept of them: a slot of
/// writes reaches only these (§6.2). A row with nothing kept holds the counted
/// state already, but for the queue's losses, which each of `rows` loses: a
/// migration that renames a table keeps nothing under its old name, where the
/// losses of the writes made before it are filed. Returns the rows changed
/// whose table syncs.
pub fn restore_rows<'a>(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    rows: impl IntoIterator<Item = &'a RowId>,
    landing: coven_merge::WriteId,
) -> Result<BTreeSet<RowId>, DbError> {
    let mut touched = BTreeSet::new();
    for row in rows {
        if holds(db, schema, row)? {
            continue;
        }
        if crate::merge::loss_record::forget_queued_at(db, row, landing, |loss| {
            crate::merge::loss_record::of_undeclared_change(db, call, schema, loss)
        })? && schema.syncs(&row.table)
        {
            touched.insert(row.clone());
        }
        if release_row(db, call, schema, row)? {
            touched.insert(row.clone());
        }
    }
    Ok(touched)
}

/// Put back what the counted projection keeps of `row`, if it keeps any, and
/// release it. Returns whether it put back a row whose table syncs.
fn release_row(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    row: &RowId,
) -> Result<bool, DbError> {
    let audience = &row.audience;
    let kept: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_published_rows WHERE table_name=?1 AND key=?2 AND audience=?3)
         OR EXISTS(SELECT 1 FROM _coven_published_losses WHERE table_name=?1 AND key=?2 AND audience=?3)
         OR EXISTS(SELECT 1 FROM _coven_published_dropped WHERE table_name=?1 AND key=?2 AND audience=?3)",
        params![row.table, row.key, audience],
        |r| r.get(0),
    )?;
    if !kept {
        return Ok(false);
    }
    let syncs = put_back(db, call, schema, row)?;
    crate::history::past_changes::put_back(db, call, Some(row))?;
    release(db, row)?;
    Ok(syncs)
}

/// Put back `row`'s kept merge metadata, staged values, losses and creation
/// in place of its current ones; the previously visible app row remains
/// untouched until the final materialization, which works out the row's
/// removal under the current schema and records its removal loss. Returns
/// whether the row's table syncs.
fn put_back(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    row: &RowId,
) -> Result<bool, DbError> {
    #[cfg(any(test, feature = "test-utils"))]
    call.record_work(|work| work.published_rows += 1);
    crate::merge::write_commit::forget(db, &crate::merge::write_commit::StoredRows::Row(row))?;
    crate::merge::loss_record::forget_row(db, row, |loss| {
        crate::merge::loss_record::of_undeclared_change(db, call, schema, loss)
    })?;
    crate::store::ownership::forget_row(db, row)?;
    let present = schema.syncs(&row.table);
    if present {
        if let Some(state) = kept_state(db, row)? {
            crate::staging::staged_rows::put_values(db, row, &state)?;
            crate::merge::write_commit::persist(
                db,
                call,
                &BTreeMap::from([(row.clone(), RowUpdate { state, lost_changes: Vec::new() })]),
                |row| {
                    Ok(crate::merge::merge_store::StoredRow {
                        state: RowState::new(row.clone()),
                        ordinal: None,
                        loss: None,
                        lost_ids: BTreeMap::new(),
                    })
                },
                |id| crate::merge::write_commit::ordinal(db, id),
            )?;
        }
    }
    db.for_each(
        "SELECT record FROM _coven_published_losses WHERE table_name=?1 AND key=?2 AND audience=?3 ORDER BY id",
        params![row.table, row.key, &row.audience],
        |r| {
            let loss = decoded(merge_fields::decode_loss(&r.get::<_, Vec<u8>>(0)?))?;
            crate::merge::file_protection::keep_loss(db, call, schema, &loss)
        },
    )?;
    crate::store::ownership::restore_published(db, row)?;
    Ok(present)
}

/// Merge `change`, one of this device's own write `header` as it lands, into
/// the state kept aside for its row, of a table that the app no longer
/// declares. The change is not judged (§18.3): the row's records hold every
/// queued write as it is, and the kept state holds the ones that landed, with
/// the values that they leave lost.
pub fn advance(
    db: &StoreSql,
    call: &StoreCall<'_>,
    schema: &WriteSchema,
    header: &WriteHeader,
    change: &RowChange,
) -> Result<(), DbError> {
    let row = &change.row;
    let Some(kept) = kept_state(db, row)? else {
        return Ok(());
    };
    let mut displaced = BTreeMap::new();
    let mut lost = BTreeMap::new();
    db.for_each(
        "SELECT id,record FROM _coven_published_losses WHERE table_name=?1 AND key=?2 AND audience=?3 ORDER BY id",
        params![row.table, row.key, &row.audience],
        |r| {
            let id = r.get::<_, i64>(0)?;
            let loss = decoded(merge_fields::decode_loss(&r.get::<_, Vec<u8>>(1)?))?;
            if let (false, LossValues::Cell { column, cell }, LossCause::Write(replaced_by)) =
                (loss.frozen, loss.values, loss.cause)
            {
                let key = LostKey { column, write: cell.write };
                displaced.insert(key.clone(), id);
                lost.insert(
                    key,
                    LostValue { incarnation: loss.generation, value: cell.value, replaced_by },
                );
            }
            Ok::<_, DbError>(())
        },
    )?;
    let oracle = coven_database_base::write_metadata::DatabaseMetadata::new(db);
    let state = RowState::from_parts(
        row.clone(),
        kept.generations().clone(),
        kept.cells().clone(),
        lost,
        &oracle,
    )
    .map_err(coven_database_base::write_metadata::MetadataFailure::stored)?;
    let record = WriteRecord {
        header: header.clone(),
        parts: vec![WritePart {
            audience: row.audience.clone(),
            rows: vec![change.clone()],
            executions: Vec::new(),
            dismissals: Vec::new(),
        }],
    };
    let update = MergeStore::from_schema(db, call, &schema.schema).apply_to(&record, &state)?;
    for change in &update.lost_changes {
        let (LostChange::Remove(key) | LostChange::Put(key, _)) = change;
        if let Some(id) = displaced.get(key) {
            db.execute("DELETE FROM _coven_published_losses WHERE id=?1", [id])?;
        }
        if let LostChange::Put(key, value) = change {
            let loss = Loss {
                row: row.clone(),
                generation: value.incarnation,
                frozen: false,
                values: LossValues::Cell {
                    column: key.column.clone(),
                    cell: Cell { write: key.write, value: value.value.clone() },
                },
                cause: LossCause::Write(value.replaced_by),
            };
            put_loss(db, &loss)?;
        }
    }
    let state = RowState::from_parts(
        row.clone(),
        update.state.generations().clone(),
        update.state.cells().clone(),
        BTreeMap::new(),
        &oracle,
    )
    .map_err(coven_database_base::write_metadata::MetadataFailure::stored)?;
    db.execute(
        "DELETE FROM _coven_published_rows WHERE table_name=?1 AND key=?2 AND audience=?3",
        params![row.table, row.key, &row.audience],
    )?;
    put_row(db, state)?;
    keep_creation(db, row, header.position)
}

/// Keep `row`'s creation in the counted state too, where the write `write`
/// made it.
fn keep_creation(db: &StoreSql, row: &RowId, write: coven_merge::WriteId) -> Result<(), DbError> {
    db.execute(
        "INSERT INTO _coven_published_creations SELECT * FROM _coven_creations WHERE table_name=?1 AND key=?2 AND audience=?3 AND write_id=?4 ON CONFLICT DO NOTHING",
        params![row.table, row.key, &row.audience, encoded(merge_fields::encode_write_id(&write))?],
    )?;
    Ok(())
}

/// Fill the published merge state's tables, thousands of rows each but one marker,
/// from the rows of the plan audit's `fixture` table, inside its transaction
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_published VALUES(1);
         INSERT INTO _coven_published_rows SELECT tab,key,audience,x'00' FROM fixture;
         INSERT INTO _coven_published_losses SELECT i,tab,key,audience,x'00' FROM fixture;
         INSERT INTO _coven_published_creations SELECT tab,key,audience,CAST(device || n AS BLOB),x'00' FROM fixture;
         INSERT INTO _coven_published_dropped SELECT tab,key,audience FROM fixture;
         INSERT INTO _coven_published_file_refs SELECT tab,key,audience,device,substr(key,17,16) FROM fixture;
         INSERT INTO _coven_published_writes SELECT tab,key,audience,i FROM fixture;",
    )
    .unwrap();
}

/// The full scans the published merge state's statements'
/// plans may contain, each with its reason, as the plan audit asks
/// (`internal_schema_scan_reasons.rs`): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("published.rs", template, "2" | "k")
    if template.starts_with("WITH k(t,k,a) AS (VALUES {}) ") =>
    Some("a write's rows are the statement's own values"),
("published.rs", template, "2-ROW")
    if template.starts_with("INSERT INTO _coven_published_") && template.contains("VALUES {values}") =>
    Some("the statement's own rows to insert"),
("published.rs", "SELECT EXISTS(SELECT 1 FROM _coven_published)", "_coven_published") =>
    Some("the counted projection marker has at most one row"),
("published.rs", "DELETE FROM {table}", table) if sql == format!("DELETE FROM {table}") =>
    Some("releasing the counted projection clears all of its retained records"),
("published.rs", "DELETE FROM {table} WHERE audience=?1", "_coven_published_writes" | "_coven_published_dropped" | "_coven_published_file_refs") =>
    Some("a load releases every record kept of the audience it replaces"),
("published.rs", "SELECT table_name,key,audience FROM _coven_published_rows UNION SELECT table_name,key,audience FROM _coven_published_losses UNION SELECT table_name,key,audience FROM _coven_published_dropped", "_coven_published_rows" | "_coven_published_losses" | "_coven_published_dropped") =>
    Some("restoration visits every saved row identity"),
("published.rs", "SELECT table_name,key,audience FROM _coven_published_rows", "_coven_published_rows") =>
    Some("the counted removals start from every kept row"),
("published.rs", "SELECT DISTINCT lower(table_name) FROM _coven_columns WHERE synced=1", "_coven_columns") =>
    Some("once per migration run: discover every synced table to read its rules"),
("published_migration.rs", "CREATE TEMP TABLE _coven_carried_rows AS SELECT * FROM _coven_published_rows; DELETE FROM _coven_published_rows", "_coven_published_rows") =>
    Some("a migration carries every preserved row through schema changes"),
("published_migration.rs", "DELETE FROM _coven_published_writes", "_coven_published_writes") =>
    Some("a migration puts every kept row and loss again, naming their writes again"),
_ => None,
    }
}
