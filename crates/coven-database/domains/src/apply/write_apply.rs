//! The shared merge, removal, and materialization transaction body.
use crate::history::removal_view::DatabaseRemovalView;
use crate::merge::merge_store::MergeStore;
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_rows::AppView;
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::write::WriteRecord;
use coven_foundation::id_source::CircleId;
use coven_merge::RowId;
use std::collections::{BTreeMap, BTreeSet};

/// What an applied record changed: the app rows it reached, and the merged
/// state it gave each row it changes.
pub struct Applied {
    /// The app rows the record reached.
    pub affected: BTreeSet<coven_database_base::write_rows::AppKey>,
    /// The merged state of each row the record changed.
    pub merged: BTreeMap<RowId, coven_merge::RowUpdate<coven_format::value::Value>>,
    /// The files that the frozen lost values the record dismissed had named.
    pub dismissed: BTreeSet<coven_foundation::id_source::FileId>,
}

/// The application of one write to the merge and the app's rows.
pub struct WriteApply<'a> {
    database: &'a StoreSql,
    call: &'a StoreCall<'a>,
    schema: &'a WriteSchema,
    store: &'a MergeStore<'a>,
    before: &'a AppView<'a>,
    visible: &'a AppView<'a>,
    deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
    /// Whether the rows a recompute with no arriving write reaches keep
    /// their counted state first, as a write's rows do: a migration's new
    /// rules recompute them on this device alone, beside the queue.
    keeps_recomputed: bool,
    /// Whether SQLite judged the rows the arriving record inserts as the
    /// app's statements ran: a local write's, which the removal rules then
    /// evaluate only where something the app can't see could take them out
    /// (`inserted_rows`).
    app_judged: bool,
}

impl<'a> WriteApply<'a> {
    /// The application of a write over `before` and `visible`.
    pub fn new(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a WriteSchema,
        store: &'a MergeStore<'a>,
        before: &'a AppView<'a>,
        visible: &'a AppView<'a>,
        deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
    ) -> Self {
        Self {
            database,
            call,
            schema,
            store,
            before,
            visible,
            deleted,
            keeps_recomputed: false,
            app_judged: false,
        }
    }

    /// Apply a local write's record, whose inserted rows the app's own
    /// statements gave to SQLite to judge.
    pub fn local(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        schema: &'a WriteSchema,
        store: &'a MergeStore<'a>,
        before: &'a AppView<'a>,
        visible: &'a AppView<'a>,
        deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
    ) -> Self {
        Self {
            app_judged: true,
            ..Self::new(database, call, schema, store, before, visible, deleted)
        }
    }

    /// Recompute as a migration's new rules do: the rows this reaches keep
    /// their counted state first, while a queue of uncounted writes keeps
    /// one (§6.2).
    pub fn keeping_recomputed(self) -> Self {
        Self { keeps_recomputed: true, ..self }
    }

    /// Apply `record` to the merge, and write its rows and the `touched` ones,
    /// which the rules judge again whether or not the record changes them.
    pub fn apply(
        &self,
        record: Option<&WriteRecord>,
        touched: BTreeSet<RowId>,
    ) -> Result<BTreeSet<coven_database_base::write_rows::AppKey>, DbError> {
        self.apply_merged(record, touched).map(|applied| applied.affected)
    }

    /// `apply`, also giving the merge result of the record's rows.
    pub fn apply_merged(
        &self,
        record: Option<&WriteRecord>,
        mut touched: BTreeSet<RowId>,
    ) -> Result<Applied, DbError> {
        if let Some(record) = record {
            crate::history::published::capture_rows(
                self.database,
                self.call,
                self.store,
                record.parts.iter().flat_map(|p| p.dismissals.iter().map(|d| &d.row)),
            )?;
        }
        let updates = match record {
            Some(record) => self.store.apply(record)?,
            None => BTreeMap::new(),
        };
        let unjudged = if self.app_judged {
            crate::apply::inserted_rows::unjudged(self.database, self.store, &updates)?
        } else {
            BTreeSet::new()
        };
        let mut updated = BTreeSet::new();
        for row in updates.keys().filter(|row| !unjudged.contains(*row)) {
            // The app can put back a row that is out, and new rows below it,
            // which go out with it when it stays out.
            if self.store.row(row)?.loss.is_some() {
                touched.insert(row.clone());
            } else if !touched.contains(row) {
                updated.insert(row.clone());
            }
        }
        let empty = BTreeMap::new();
        let old = DatabaseRemovalView::new(
            self.database,
            self.call,
            self.store,
            self.schema,
            self.before,
            &empty,
            self.deleted,
            None,
        )?;
        let new = DatabaseRemovalView::new(
            self.database,
            self.call,
            self.store,
            self.schema,
            self.visible,
            &updates,
            self.deleted,
            record.map(|r| r.header.position),
        )?;
        let region = self.finish(
            &old,
            &new,
            touched,
            updated,
            &unjudged,
            record.map(|record| record.header.position),
            || match record {
                Some(record) => crate::merge::write_commit::commit(
                    self.database,
                    self.call,
                    self.schema,
                    record,
                    record.parts.iter().flat_map(|part| &part.rows),
                    self.store,
                    &updates,
                    crate::history::past_changes::End::Queued(record.header.position.number),
                ),
                None => Ok(BTreeMap::new()),
            },
        )?;
        let mut affected: BTreeSet<_> =
            region.into_iter().chain(unjudged).map(|row| (row.table, row.key)).collect();
        let mut dismissed = BTreeSet::new();
        if let Some(record) = record {
            let removed = crate::apply::dismissal::apply(self.database, self.call, record)?;
            affected.extend(removed.rows);
            dismissed = removed.named;
        }
        Ok(Applied { affected, merged: updates, dismissed })
    }

    /// Recompute and materialize the rows that `touched` and `updated` reach
    /// (`coven_merge::recompute`), with no write arriving, and return that
    /// region.
    pub fn replace(
        &self,
        old: &DatabaseRemovalView<'_>,
        touched: BTreeSet<RowId>,
        updated: BTreeSet<RowId>,
    ) -> Result<BTreeSet<RowId>, DbError> {
        let updates = BTreeMap::new();
        let new = DatabaseRemovalView::new(
            self.database,
            self.call,
            self.store,
            self.schema,
            self.visible,
            &updates,
            self.deleted,
            None,
        )?;
        self.finish(old, &new, touched, updated, &BTreeSet::new(), None, || Ok(BTreeMap::new()))
    }

    /// Apply the removal rules to the rows `touched` and those the write
    /// `updated`.
    pub fn finish(
        &self,
        old: &DatabaseRemovalView<'_>,
        new: &DatabaseRemovalView<'_>,
        touched: BTreeSet<RowId>,
        updated: BTreeSet<RowId>,
        unjudged: &BTreeSet<RowId>,
        write: Option<coven_merge::WriteId>,
        persist: impl FnOnce() -> Result<
            BTreeMap<RowId, crate::merge::write_commit::StoredGeneration>,
            DbError,
        >,
    ) -> Result<BTreeSet<RowId>, DbError> {
        let judged = || touched.iter().chain(&updated);
        old.prime(judged().cloned())?;
        new.prime(judged().cloned())?;
        self.store.load_key_rows(judged().map(|row| (row.table.as_str(), row.key.as_slice())))?;
        let removal = coven_merge::recompute(old, new, touched, updated)
            .map_err(|error| error.into_db_error(write))?;
        self.store.retain_materialization_values(&removal.region)?;
        // Every row this recomputes keeps its counted state first, while a
        // queue of uncounted writes keeps one (§6.2): a write's rows, and
        // the rows a migration's new rules recompute. Without a queue the
        // stored state is the counted state, and nothing needs keeping. A
        // slot or a snapshot changes the counted state itself, beside the
        // kept rows it put back.
        if write.is_some()
            || (self.keeps_recomputed && crate::history::published::exists(self.database)?)
        {
            crate::history::published::capture_rows(
                self.database,
                self.call,
                self.store,
                removal.region.iter().chain(unjudged),
            )?;
        }
        let stored = persist()?;
        crate::apply::removal::materialize(
            self.database,
            self.call,
            self.schema,
            self.visible,
            new,
            &removal,
            &stored,
        )?;
        Ok(removal.region)
    }
}
