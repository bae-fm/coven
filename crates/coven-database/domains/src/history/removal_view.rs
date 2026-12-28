//! Lazy indexed removal views before and after the merge's row updates.
use crate::merge::merge_store::MergeStore;
use coven_database_base::removal_schema::TableRules;
use coven_database_base::row_cache::{value_weight, RowCache, Weight};
use coven_database_base::schema::{Schema, TableSchema};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_call::StoreCall;
use coven_database_base::write_encoding::{decoded, sql_value};
use coven_database_base::write_rows::{
    column_list, column_name, read_row, row_id, row_key, AppValues, AppView,
};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_foundation::id_source::CircleId;
use coven_merge::{
    Audience, Constraints, ForeignKey, Group, MergeError, OnDelete, Reference, ReferenceValue,
    RemovalRow, RemovalView, RowId, RowState, RowUpdate, WriteId,
};
use sqlive::rusqlite::params_from_iter;
use sqlive::sql::identifier;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// Why a removal view could not be evaluated.
pub enum RemovalFailure {
    /// A read of the database failed.
    Database(DbError),
    /// The merge refused a row.
    Merge(MergeError),
}
impl RemovalFailure {
    /// This failure as a `DbError`, naming the write `write` when it caused it.
    pub fn into_db_error(self, write: Option<WriteId>) -> DbError {
        match self {
            Self::Database(error) => error,
            Self::Merge(error) => match write {
                Some(write) => DbError::InvalidWrite { write, error },
                None => panic!("stored removal view violates merge invariant: {error}"),
            },
        }
    }
}
impl From<DbError> for RemovalFailure {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}
impl From<MergeError> for RemovalFailure {
    fn from(error: MergeError) -> Self {
        Self::Merge(error)
    }
}

/// A row's state as a removal view evaluated it.
#[derive(Clone)]
pub struct EvaluatedRow {
    pub(crate) facts: RemovalRow,
    /// The row's values as evaluated.
    pub values: AppValues,
    /// The constraint values it claims.
    pub constraints: Constraints,
}

impl Weight for EvaluatedRow {
    fn weight(&self) -> usize {
        let values: usize =
            self.values.iter().map(|(name, value)| name.len() + value_weight(value)).sum();
        let claims: usize = self.constraints.unique.values().map(|claim| claim.value.len()).sum();
        values + claims
    }
}

/// The rows the removal rules read from the database.
pub struct DatabaseRemovalView<'a> {
    database: &'a StoreSql,
    #[cfg_attr(
        not(any(test, feature = "test-utils")),
        expect(dead_code, reason = "only tests count coven's work")
    )]
    call: &'a StoreCall<'a>,
    store: &'a MergeStore<'a>,
    schema: &'a Schema,
    /// Each synced table's removal rules, by table name.
    rules: &'a BTreeMap<String, TableRules>,
    states: States<'a>,
    deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
    arriving: Option<WriteId>,
    rows: RowCache<RowId, EvaluatedRow>,
    edges: BTreeMap<RowId, BTreeSet<RowId>>,
    extra_groups: RefCell<BTreeMap<Group, BTreeSet<RowId>>>,
}

/// Where a view reads each row's merged state.
pub enum States<'a> {
    /// The store's, with a write's or a recompute's updates over it. The
    /// rows the app shows are `app`'s.
    /// The app's rows with this write's updates.
    Updated {
        /// The app's rows.
        app: &'a AppView<'a>,
        /// The rows the write updates.
        updates: &'a BTreeMap<RowId, RowUpdate<Value>>,
    },
    /// The store's alone, as the slots and the queue's fold leave it.
    Stored,
    /// The counted projection: the store's, but each row kept aside beside
    /// the queue reads as its counted state (§6.2).
    Counted,
    /// The counted projection once a migration's statements have run:
    /// `Counted`, but every row of the tables `kept` names, in lowercase, is
    /// kept aside. Their records hold their values under the view's schema,
    /// which the app's tables may no longer have, so no claim is looked up in
    /// those tables.
    Migrating {
        /// The tables whose every row is kept aside.
        kept: &'a BTreeSet<String>,
    },
}

impl<'a> DatabaseRemovalView<'a> {
    /// The removal view of `app`'s rows with `updates`.
    pub fn new(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        store: &'a MergeStore<'a>,
        schema: &'a WriteSchema,
        app: &'a AppView<'a>,
        updates: &'a BTreeMap<RowId, RowUpdate<Value>>,
        deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
        arriving: Option<WriteId>,
    ) -> Result<Self, DbError> {
        let mut edges = BTreeMap::<RowId, BTreeSet<RowId>>::new();
        for (id, update) in updates {
            for value in update.state.cells().values().map(|c| &c.value) {
                for parent in value.parents.values() {
                    edges.entry(parent.row.clone()).or_default().insert(id.clone());
                }
            }
        }
        Ok(Self {
            database,
            call,
            store,
            schema: &schema.schema,
            rules: &schema.rules,
            states: States::Updated { app, updates },
            deleted,
            arriving,
            rows: store.row_cache_like(),
            edges,
            extra_groups: RefCell::new(BTreeMap::new()),
        })
    }

    /// The view of `states` under `schema` and its synced tables' `rules`,
    /// which takes no write's app rows: `States::Stored`, or the counted
    /// projection, every row as the slots alone leave it. A row the queue
    /// doesn't reach holds that state in `store` already; a kept row reads its
    /// kept record. A reference only a kept record holds is no edge there, so
    /// a recompute touches every kept row it judges.
    pub fn without_app(
        database: &'a StoreSql,
        call: &'a StoreCall<'a>,
        store: &'a MergeStore<'a>,
        schema: &'a Schema,
        rules: &'a BTreeMap<String, TableRules>,
        deleted: &'a BTreeMap<CircleId, coven_database_base::Slot>,
        states: States<'a>,
    ) -> Self {
        Self {
            database,
            call,
            store,
            schema,
            rules,
            states,
            deleted,
            arriving: None,
            rows: store.row_cache_like(),
            edges: BTreeMap::new(),
            extra_groups: RefCell::new(BTreeMap::new()),
        }
    }

    /// The table `name`.
    pub fn table(&self, name: &str) -> &'a TableSchema {
        &self.schema.tables[&name.to_ascii_lowercase()]
    }

    /// What the merge recorded of `id` before this change.
    pub fn prior(&self, id: &RowId) -> Result<crate::merge::merge_store::StoredRow, DbError> {
        self.store.row(id)
    }

    /// The state of the row `id` after it.
    pub fn state(&self, id: &RowId) -> Result<RowState<Value>, DbError> {
        match &self.states {
            States::Updated { updates, .. } => {
                if let Some(update) = updates.get(id) {
                    return Ok(update.state.clone());
                }
            }
            States::Stored => {}
            States::Counted | States::Migrating { .. } => {
                if let Some(state) = crate::history::published::kept_state(self.database, id)? {
                    self.store.know(&state)?;
                    return Ok(state);
                }
            }
        }
        Ok(self.store.row(id)?.state)
    }

    /// Read the rows `changed` ahead of their evaluation.
    pub fn prime(&self, changed: impl IntoIterator<Item = RowId>) -> Result<(), DbError> {
        for row in changed {
            for group in self.groups(&row).map_err(|error| error.into_db_error(self.arriving))? {
                self.extra_groups.borrow_mut().entry(group).or_default().insert(row.clone());
            }
        }
        Ok(())
    }

    /// Keep `row` as what `id` evaluated to, and return it.
    pub fn remember(&self, id: &RowId, row: EvaluatedRow) -> EvaluatedRow {
        if self.rows.keeps() {
            self.rows.insert(id.clone(), row.clone());
        }
        row
    }

    /// The row `id`, evaluated.
    pub fn evaluated(&self, id: &RowId) -> Result<EvaluatedRow, DbError> {
        if let Some(row) = self.rows.get(id) {
            return Ok(row);
        }
        let state = self.state(id)?;
        let generation = state.generation();
        if !state.present() {
            let row = EvaluatedRow {
                facts: RemovalRow::Absent { generation },
                values: BTreeMap::new(),
                constraints: Constraints::default(),
            };
            return Ok(self.remember(id, row));
        }
        #[cfg(any(test, feature = "test-utils"))]
        self.call.record_work(|work| work.evaluated_rows += 1);
        let table = self.table(&id.table);
        let rules = &self.rules[&table.name];
        let mut values: AppValues =
            state.cells().iter().map(|(n, c)| (n.clone(), c.value.value.clone())).collect();
        let mut references = BTreeMap::new();
        for fk in &table.foreign_keys {
            let name = self.schema.foreign_key(table, fk);
            let Some(setter) = state.cells().get(column_name(table, &fk.columns[0])) else {
                // The before view of an added reference has no cells yet.
                continue;
            };
            let Some(parent) = setter.value.parents.get(&name) else {
                continue;
            };
            let on_delete = match fk.on_delete.as_str() {
                "CASCADE" => OnDelete::Cascade,
                "RESTRICT" => OnDelete::Restrict,
                "NO ACTION" => OnDelete::NoAction,
                "SET NULL" => OnDelete::SetNull { permitted: true },
                action => panic!("unknown SQLite ON DELETE action {action}"),
            };
            references.insert(name, Reference { parent: parent.clone(), on_delete });
        }
        let mut replacement = AppValues::new();
        let mut substituted = Vec::new();
        for (name, reference) in &references {
            let parent_generation = self.state(&reference.parent.row)?.generation();
            let reading = coven_merge::resolve_reference(id, reference, parent_generation)
                .map_err(|error| RemovalFailure::Merge(error).into_db_error(self.arriving))?;
            if reading == ReferenceValue::Null {
                let fk = table
                    .foreign_keys
                    .iter()
                    .find(|fk| self.schema.foreign_key(table, fk) == *name)
                    .expect("reference columns");
                replacement.extend(coven_database_base::removal_sql::null_reference(table, fk));
                substituted.push(name.clone());
            }
        }
        // A CHECK sees the complete row after every required substitution.
        // If that row fails, retain the written references and take the row
        // out under those foreign keys, not under an invented CHECK loss.
        if !replacement.is_empty() {
            if coven_database_base::removal_sql::permits(
                self.database,
                table,
                rules,
                &values,
                &replacement,
            )? {
                values.extend(replacement);
            } else {
                for name in substituted {
                    references.get_mut(&name).expect("substituted reference").on_delete =
                        OnDelete::SetNull { permitted: false };
                }
            }
        }
        // A table with unique values or CHECKs reads them from the staged
        // row; any other needs the stored row only, which evaluating changes
        // nothing in when the values are in that form already.
        values = if rules.unique.is_empty() && rules.checks.is_empty() {
            coven_database_base::removal_sql::stored_values(self.database, table, &values)?
        } else {
            coven_database_base::removal_sql::evaluate_values(self.database, table, &values)?
        };
        let constraints = coven_database_base::removal_sql::constraints(
            self.database,
            table,
            rules,
            &state,
            |write| coven_database_base::sequence::write_order(self.database, write),
        )?;
        let facts = RemovalRow::Present {
            generation,
            started: coven_database_base::sequence::write_order(
                self.database,
                state.generations()[&generation],
            )?,
            references,
            deleted_circle: match id.audience {
                Audience::Store => None,
                Audience::Circle(circle) => self.deleted.get(&circle).copied(),
            },
        };
        let row = EvaluatedRow { facts, values, constraints };
        Ok(self.remember(id, row))
    }

    /// The unique values `values` hold as a row of `id`'s table. A row shown
    /// as its evaluated merged state holds the claims that evaluation read,
    /// so it isn't staged again.
    pub fn unique_values(
        &self,
        id: &RowId,
        values: &AppValues,
    ) -> Result<BTreeMap<coven_merge::UniqueConstraint, Vec<u8>>, DbError> {
        let shown = self.rows.peek(id, |row| {
            (row.facts.present() && row.values == *values).then(|| {
                row.constraints
                    .unique
                    .iter()
                    .map(|(constraint, claim)| (constraint.clone(), claim.value.clone()))
                    .collect()
            })
        });
        if let Some(Some(unique)) = shown {
            return Ok(unique);
        }
        let table = self.table(&id.table);
        coven_database_base::removal_sql::unique_values(
            self.database,
            table,
            &self.rules[&table.name],
            values,
        )
    }
}

impl RemovalView for DatabaseRemovalView<'_> {
    type Error = RemovalFailure;
    fn row(&self, row: &RowId) -> Result<RemovalRow, Self::Error> {
        Ok(self.evaluated(row)?.facts)
    }
    /// The row's evaluation already resolved each reference with
    /// `coven_merge::resolve_reference` against the parent generations this
    /// view reports, which are the merge's inputs for `_references`.
    fn constraints(
        &self,
        row: &RowId,
        _references: &BTreeMap<ForeignKey, ReferenceValue>,
    ) -> Result<Constraints, Self::Error> {
        Ok(self.evaluated(row)?.constraints)
    }
    fn children(&self, id: &RowId) -> Result<BTreeSet<RowId>, Self::Error> {
        let mut children = self.edges.get(id).cloned().unwrap_or_default();
        for name in self.rules.keys() {
            let table = self.table(name);
            for fk in
                table.foreign_keys.iter().filter(|fk| fk.target.eq_ignore_ascii_case(&id.table))
            {
                children.extend(coven_database_base::row_queries::children(
                    self.database,
                    table,
                    &self.schema.foreign_key(table, fk),
                    id,
                )?);
            }
        }
        Ok(children)
    }
    fn groups(&self, id: &RowId) -> Result<BTreeSet<Group>, Self::Error> {
        let row = self.evaluated(id)?;
        let mut groups =
            BTreeSet::from([Group::Key { table: id.table.clone(), key: id.key.clone() }]);
        groups.extend(row.constraints.unique.into_iter().map(|(constraint, claim)| Group::Claim {
            table: id.table.clone(),
            audience: id.audience.clone(),
            constraint,
            value: claim.value,
        }));
        Ok(groups)
    }
    fn members(&self, group: &Group) -> Result<BTreeSet<RowId>, Self::Error> {
        let mut members = match self.extra_groups.borrow().get(group) {
            Some(rows) => rows.clone(),
            None => BTreeSet::new(),
        };
        match group {
            Group::Key { table, key } => {
                members.extend(self.store.key_rows(table, key)?);
            }
            Group::Claim { table, audience, constraint, value } => {
                let table = self.table(table);
                // A table whose every row is kept has each claimant among the
                // rows primed, and the claims table's removed rows.
                let in_app = !matches!(
                    &self.states,
                    States::Migrating { kept } if kept.contains(&table.name.to_ascii_lowercase())
                );
                let unique = self.rules[&table.name]
                    .unique
                    .iter()
                    .find(|c| c.identity == *constraint)
                    .expect("unique claim");
                let parameters =
                    decoded(coven_format::key::decode_key(value)).map_err(DbError::from)?;
                let condition = unique
                    .expressions
                    .iter()
                    .map(|e| format!("({e})=?"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let holders = if in_app {
                    self.database
                        .query(
                            &format!(
                                "SELECT {} FROM main.{} WHERE ({}) AND {condition}",
                                column_list(table),
                                identifier(&table.name),
                                unique.predicate
                            ),
                            params_from_iter(parameters.iter().map(sql_value)),
                            |r| read_row(table, r),
                        )
                        .map_err(DbError::from)?
                } else {
                    Vec::new()
                };
                for values in holders {
                    let key = (table.name.clone(), row_key(table, &values)?);
                    match &self.states {
                        States::Updated { app, .. } => {
                            if let Some(app) = app.row(&key)? {
                                if &app.audience == audience {
                                    members.insert(row_id(&key, &app));
                                }
                            }
                        }
                        // Without a write's app rows, or while they may show the
                        // queue's state, every merge row of its key in the
                        // audience competes; each claims what its state here
                        // claims.
                        States::Stored | States::Counted | States::Migrating { .. } => members
                            .extend(
                                self.store
                                    .key_rows(&table.name, &key.1)?
                                    .into_iter()
                                    .filter(|row| &row.audience == audience),
                            ),
                    }
                }
                members.extend(coven_database_base::row_queries::claimants(
                    self.database,
                    &table.name,
                    constraint,
                    audience,
                    value,
                )?);
                // A reload's installed rows hold their values in its install
                // tables until it commits.
                if self.store.staged()
                    && crate::staging::staged_rows::replaced(self.database, audience)?
                {
                    members.extend(crate::staging::staged_rows::claim_holders(
                        self.database,
                        self.schema,
                        table,
                        unique,
                        audience,
                        &parameters,
                    )?);
                }
            }
        }
        Ok(members)
    }
}
