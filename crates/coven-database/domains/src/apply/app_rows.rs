//! Changing the app's tables from the rows they show to the rows they are to
//! show, one statement for each row (§8.4).
//!
//! SQLite checks a key, a unique value and a CHECK as each statement runs, and
//! a deleted parent takes its children with it, so a row waits for another
//! that gives its value up or leaves its parent. Rows that wait for each other
//! have no order: one of them stands aside first, with a value that no row
//! shows in place of each unique value it takes. The proof is
//! `spec/proofs/merge/CovenMerge/AppTable.lean`.
use crate::apply::removal::change_app_rows;
use crate::history::removal_view::DatabaseRemovalView;
use coven_database_base::declaration::AudienceSource;
use coven_database_base::removal_schema::UniqueSql;
use coven_database_base::schema::{SchemaForeignKey, TableSchema};
use coven_database_base::sqlite::{changed_once, StoreSql};
use coven_database_base::trigger_writes::triggers_write_checks;
use coven_database_base::write_encoding::sql_value;
use coven_database_base::write_rows::{
    column_name, find_values, key_columns, key_predicate, read_values, row_key, target_columns,
    AppKey, AppValues, AppView,
};
use coven_database_base::write_schema::WriteSchema;
use coven_database_base::DbError;
use coven_format::value::Value;
use coven_merge::{RowId, SchemaPart, UniqueConstraint};
use sqlive::rusqlite::{ffi, params_from_iter};
use sqlive::sql::identifier;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};

/// What happens to a row of the app's tables. SQLite has one row for a key,
/// whichever audience it is in, so a row that another audience's row replaces
/// changes in place.
pub enum Change {
    /// It shows the merged values of this row.
    Put(RowId),
    /// It goes.
    Delete,
}

/// The rows to change, in key order, and the rows each waits for.
pub struct Plan {
    rows: Vec<(AppKey, Change)>,
    waits: Vec<BTreeSet<usize>>,
}

impl Plan {
    /// `changes`, none of which waits.
    pub fn new(changes: BTreeMap<AppKey, Change>) -> Self {
        let rows: Vec<_> = changes.into_iter().collect();
        let waits = vec![BTreeSet::new(); rows.len()];
        Self { rows, waits }
    }

    /// The rows and their changes.
    pub fn rows(&self) -> &[(AppKey, Change)] {
        &self.rows
    }

    /// Where the row `key` is, if it changes.
    pub fn position(&self, key: &AppKey) -> Option<usize> {
        self.rows.binary_search_by(|(row, _)| row.cmp(key)).ok()
    }

    /// Whether the row `key` goes.
    pub fn deletes(&self, key: &AppKey) -> Option<usize> {
        self.position(key).filter(|row| matches!(self.rows[*row].1, Change::Delete))
    }

    /// `row` changes after `other`.
    pub fn wait(&mut self, row: usize, other: usize) {
        if row != other {
            self.waits[row].insert(other);
        }
    }

    /// `row` changes after `other`, unless `other` waits for it already.
    pub fn follow(&mut self, row: usize, other: usize) {
        if !self.reaches(other, row) {
            self.wait(row, other);
        }
    }

    /// Whether `from` waits for `to`, directly or through other rows.
    fn reaches(&self, from: usize, to: usize) -> bool {
        let mut seen = BTreeSet::new();
        let mut pending = vec![from];
        while let Some(row) = pending.pop() {
            if row == to {
                return true;
            }
            if seen.insert(row) {
                pending.extend(&self.waits[row]);
            }
        }
        false
    }

    /// No row of `cycle` waits for `row` any more.
    fn release(&mut self, row: usize, cycle: &[usize]) {
        for other in cycle {
            self.waits[*other].remove(&row);
        }
    }

    /// `rows` in groups, each after the groups its rows wait for: a row alone,
    /// or rows that wait for each other (Tarjan's strongly connected
    /// components).
    pub fn groups(&self, rows: &BTreeSet<usize>) -> Vec<Vec<usize>> {
        /// When the search met a row, the earliest row its own search leads
        /// back to, and whether its group is still open.
        struct Visit {
            met: usize,
            back: usize,
            open: bool,
        }
        let mut visits = BTreeMap::<usize, Visit>::new();
        let mut open = Vec::new();
        let mut groups = Vec::new();
        for &root in rows {
            if visits.contains_key(&root) {
                continue;
            }
            let mut enter = Some(root);
            let mut path = Vec::new();
            loop {
                if let Some(row) = enter.take() {
                    let met = visits.len();
                    visits.insert(row, Visit { met, back: met, open: true });
                    open.push(row);
                    path.push((row, self.waits[row].iter().rev()));
                }
                let Some((row, next)) = path.last_mut() else { break };
                let row = *row;
                if let Some(&after) = next.find(|after| rows.contains(after)) {
                    match visits.get(&after).map(|visit| (visit.open, visit.met)) {
                        None => enter = Some(after),
                        Some((true, met)) => lower(&mut visits, row, met, |v| &mut v.back),
                        Some((false, _)) => {}
                    }
                    continue;
                }
                path.pop();
                let (met, back) = (visits[&row].met, visits[&row].back);
                if let Some((parent, _)) = path.last() {
                    lower(&mut visits, *parent, back, |v| &mut v.back);
                }
                if back == met {
                    let start = open.iter().rposition(|o| *o == row).expect("an open row");
                    let mut group = open.split_off(start);
                    for row in &group {
                        visits.get_mut(row).expect("a visited row").open = false;
                    }
                    group.sort_unstable();
                    groups.push(group);
                }
            }
        }
        groups
    }
}

/// Lower a number of `row`'s visit to `value`.
fn lower<V>(
    visits: &mut BTreeMap<usize, V>,
    row: usize,
    value: usize,
    number: impl FnOnce(&mut V) -> &mut usize,
) {
    let number = number(visits.get_mut(&row).expect("a visited row"));
    *number = value.min(*number);
}

/// A row that left the app's tables below another one, to come back.
struct Left {
    key: AppKey,
    values: AppValues,
    /// For a row of a device-local table, the row each of its foreign keys
    /// names, by the key's place in its table.
    parents: Vec<(usize, AppKey)>,
}

/// The app's tables while a plan changes them.
pub struct AppRows<'a> {
    database: &'a StoreSql,
    schema: &'a WriteSchema,
    visible: &'a AppView<'a>,
    view: &'a DatabaseRemovalView<'a>,
    /// Whether a row has changed otherwise than straight to its final values,
    /// so the tables no longer show it as `visible` or its merged state does.
    disturbed: bool,
    /// The rows that left and aren't back.
    gone: BTreeSet<AppKey>,
    /// Those that left below another, which come back once the plan has run
    /// unless it changes them.
    left: Vec<Left>,
    /// The device-local rows that went with a row that goes while others had
    /// left. A number SQLite assigned one of them can be a new row's by now.
    went: BTreeSet<AppKey>,
}

/// A row and the rows below it, and which of them name which: each pair is a
/// row and one that names it.
struct Below {
    rows: Vec<(AppKey, AppValues)>,
    names: Vec<(AppKey, AppKey)>,
}

/// The unique values some rows are to show.
type Claimed = BTreeSet<(String, UniqueConstraint, Vec<u8>)>;

impl<'a> AppRows<'a> {
    /// The tables of `database`, which show `visible`, and are to show `view`.
    pub fn new(
        database: &'a StoreSql,
        schema: &'a WriteSchema,
        visible: &'a AppView<'a>,
        view: &'a DatabaseRemovalView<'a>,
    ) -> Self {
        Self {
            database,
            schema,
            visible,
            view,
            disturbed: false,
            gone: BTreeSet::new(),
            left: Vec::new(),
            went: BTreeSet::new(),
        }
    }

    /// Make the changes of `plan`.
    pub fn change(mut self, mut plan: Plan) -> Result<(), DbError> {
        self.run(&mut plan)?;
        self.bring_back()
    }

    fn run(&mut self, plan: &mut Plan) -> Result<(), DbError> {
        for group in plan.groups(&(0..plan.rows.len()).collect()) {
            if let [row] = group[..] {
                self.change_row(&plan.rows[row])?;
                continue;
            }
            self.disturbed = true;
            let claimed = self.claimed(plan, &group)?;
            let group = group.into_iter().collect();
            loop {
                let ordered = plan.groups(&group);
                let mut released = false;
                for cycle in ordered.iter().filter(|cycle| cycle.len() > 1) {
                    released |= self.release(plan, cycle, &claimed)?;
                }
                if !released {
                    for cycle in ordered {
                        self.change_cycle(plan, cycle)?;
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    /// Change the one row of `cycle`, or delete its rows, which all go: each
    /// one's delete can take only others of the cycle with it. A delete that
    /// SQLite refuses, as where a CHECK refuses NULL in a reference to the row
    /// or an index raises on it, can work once another has gone.
    fn change_cycle(&mut self, plan: &Plan, mut cycle: Vec<usize>) -> Result<(), DbError> {
        while !cycle.is_empty() {
            let mut refused = Vec::new();
            let mut last = None;
            for row in &cycle {
                match self.change_row(&plan.rows[*row]) {
                    Ok(()) => {}
                    Err(error) if refuses(&error) || fails_to_evaluate(&error) => {
                        refused.push(*row);
                        last = Some(error);
                    }
                    Err(error) => return Err(error),
                }
            }
            if let Some(error) = last.filter(|_| refused.len() == cycle.len()) {
                return Err(error);
            }
            cycle = refused;
        }
        Ok(())
    }

    /// The row `key` as its table shows it now.
    fn shown(&self, key: &AppKey) -> Result<Option<AppValues>, DbError> {
        if self.disturbed {
            return read_values(self.database, self.schema.table(&key.0), &key.1);
        }
        Ok(self.visible.row(key)?.map(|row| row.values))
    }

    /// Give a row its final values, or delete it.
    fn change_row(&mut self, (key, change): &(AppKey, Change)) -> Result<(), DbError> {
        let table = self.schema.table(&key.0);
        match change {
            // A cascade can have deleted another row of a cycle that goes.
            Change::Delete => match read_values(self.database, table, &key.1)? {
                Some(values) if self.left.is_empty() => self.delete(table, &values)?,
                Some(values) => {
                    let below = self.below(key, values.clone(), |t, _| !self.synced(t))?;
                    self.delete(table, &values)?;
                    for (row, _) in below.rows {
                        if self.now(&row)?.is_none() {
                            self.went.insert(row);
                        }
                    }
                }
                None => {
                    self.gone.remove(key);
                    self.left.retain(|left| left.key != *key);
                }
            },
            Change::Put(id) => {
                let values = self.view.evaluated(id)?.values;
                match self.shown(key)? {
                    Some(before) => {
                        self.update(table, &before, &values)?;
                    }
                    None if self.gone.contains(key) => {
                        self.left.retain(|left| left.key != *key);
                        self.come_back(key, &values)?;
                    }
                    None => self.insert(table, &values)?,
                }
            }
        }
        Ok(())
    }

    /// Free the rows that wait for one row of `cycle`, and say whether that
    /// was possible. It isn't when the rows all go and none sets another's
    /// reference to NULL: then their order doesn't matter.
    fn release(
        &mut self,
        plan: &mut Plan,
        cycle: &[usize],
        claimed: &Claimed,
    ) -> Result<bool, DbError> {
        let staying = |row: &usize| match &plan.rows[*row] {
            (key, Change::Put(id)) => Some((*row, key.clone(), id.clone())),
            (_, Change::Delete) => None,
        };
        let staying: Vec<_> = cycle.iter().filter_map(staying).collect();
        let Some((first, key, _)) = staying.first() else {
            return self.detach(plan, cycle);
        };
        for (row, key, id) in &staying {
            if self.stands_aside(key, id, claimed)? {
                plan.release(*row, cycle);
                return Ok(true);
            }
        }
        self.leave(key)?;
        plan.release(*first, cycle);
        Ok(true)
    }

    /// The unique values the rows of `group` are to show.
    fn claimed(&self, plan: &Plan, group: &[usize]) -> Result<Claimed, DbError> {
        let mut claimed = Claimed::new();
        for row in group {
            if let (_, Change::Put(id)) = &plan.rows[*row] {
                for (constraint, claim) in self.view.evaluated(id)?.constraints.unique {
                    claimed.insert((id.table.clone(), constraint, claim.value));
                }
            }
        }
        Ok(claimed)
    }

    /// Give the row `key` its final values, `id`'s, but a value that no row
    /// shows in place of each unique value it takes. Says whether SQLite
    /// accepted that.
    ///
    /// A value that a generated column or an index of the table refuses is
    /// none the row can take. SQLite judges the rest as the row changes:
    /// unique values, references and a device-local child's own constraints.
    fn stands_aside(&self, key: &AppKey, id: &RowId, claimed: &Claimed) -> Result<bool, DbError> {
        let Some(before) = self.shown(key)? else {
            // It left the tables, with a row it is below.
            return Ok(true);
        };
        let table = self.schema.table(&key.0);
        let last = self.view.evaluated(id)?;
        let held = self.view.unique_values(id, &before)?;
        let mut claims: BTreeMap<_, _> =
            last.constraints.unique.into_iter().map(|(c, claim)| (c, claim.value)).collect();
        let kept: BTreeSet<_> =
            held.into_iter().filter(|(c, value)| claims.get(c) == Some(value)).collect();
        // A value the row keeps is its own. Any other that a row is to show
        // has to be free.
        let taken = |constraint: &UniqueConstraint, value: &Vec<u8>| {
            let claim = (constraint.clone(), value.clone());
            !kept.contains(&claim) && claimed.contains(&(id.table.clone(), claim.0, claim.1))
        };
        let mut values = last.values;
        for unique in &self.schema.rules[&table.name].unique {
            let clashes = |claims: &BTreeMap<UniqueConstraint, Vec<u8>>| {
                claims.get(&unique.identity).is_some_and(|value| taken(&unique.identity, value))
            };
            if !clashes(&claims) {
                continue;
            }
            for column in self.free_columns(table, unique, &before, &values) {
                let mut trial = values.clone();
                trial.insert(column.to_owned(), stand_in(key, column, &values[column]));
                match self.view.unique_values(id, &trial) {
                    Ok(found) if !clashes(&found) && self.stores(table, &trial)? => {
                        (values, claims) = (trial, found);
                        break;
                    }
                    Ok(_) => {}
                    Err(error) if refuses(&error) || fails_to_evaluate(&error) => {
                        tracing::debug!(table = table.name, column, %error, "no other value");
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        if claims.iter().any(|(constraint, value)| taken(constraint, value)) {
            return Ok(false);
        }
        Ok(self.unchecked(table, || self.update(table, &before, &values))?.is_none())
    }

    /// The columns that can give a row another value of `unique`: those it
    /// reads that SQLite stores, outside the row's key and audience.
    ///
    /// Those that differ between the row's values `before` and `last` come
    /// first: the row's own change reaches what follows them anyway. Another
    /// one doesn't count when a device-local key into it is set to NULL as it
    /// changes, which the final values wouldn't undo. A reference comes after
    /// the others, since the row names no parent while it stands aside with
    /// one.
    fn free_columns<'t>(
        &self,
        table: &'t TableSchema,
        unique: &UniqueSql,
        before: &AppValues,
        last: &AppValues,
    ) -> Vec<&'t str> {
        let changes = |column: &str| before[column] != last[column];
        let audience = match &self.schema.declaration(&table.name).audience {
            AudienceSource::Column(column) => Some(column),
            _ => None,
        };
        let mut columns: Vec<_> = table
            .synced_columns()
            .filter(|column| !key_columns(table).iter().any(|key| key.name == column.name))
            .filter(|column| !audience.is_some_and(|a| a.eq_ignore_ascii_case(&column.name)))
            .filter(|column| {
                unique.dependencies.iter().any(|read| read.eq_ignore_ascii_case(&column.name))
            })
            .map(|column| column.name.as_str())
            .filter(|column| changes(column) || !self.unlinks(table, column))
            .collect();
        columns.sort_by_key(|column| {
            (
                !changes(column),
                table.foreign_keys_of(column).next().is_some(),
                !unique.identity.terms.iter().any(|term| term == column),
            )
        });
        columns
    }

    /// Whether a change of `column` of `table` sets a device-local key to NULL,
    /// directly or through the keys that follow the column.
    fn unlinks(&self, table: &TableSchema, column: &str) -> bool {
        let mut changed = vec![(table, column.to_owned())];
        let mut next = 0;
        while let Some((parent, column)) = changed.get(next).cloned() {
            next += 1;
            for child in self.schema.schema.tables.values() {
                for key in child
                    .foreign_keys
                    .iter()
                    .filter(|key| !key.is_file() && key.target.eq_ignore_ascii_case(&parent.name))
                {
                    let targets = target_columns(parent, key);
                    let Some(place) = targets.iter().position(|target| *target == column) else {
                        continue;
                    };
                    if key.on_update == "SET NULL" {
                        return true;
                    }
                    let follows = column_name(child, &key.columns[place]).to_owned();
                    if !changed.iter().any(|(t, c)| t.name == child.name && *c == follows) {
                        changed.push((child, follows));
                    }
                }
            }
        }
        false
    }

    /// Point one row of `cycle`, whose rows all go, away from another whose
    /// delete would set its reference to NULL, which its CHECKs may refuse.
    /// Says whether there was one.
    fn detach(&self, plan: &mut Plan, cycle: &[usize]) -> Result<bool, DbError> {
        for &row in cycle {
            let key = &plan.rows[row].0;
            let table = self.schema.table(&key.0);
            let Some(before) = read_values(self.database, table, &key.1)? else {
                continue;
            };
            let mut values = before.clone();
            let mut freed = BTreeSet::new();
            let mut kept = BTreeSet::new();
            for reference in table.foreign_keys.iter().filter(|reference| !reference.is_file()) {
                let Some(parent) = self.parent(table, reference, &before)? else { continue };
                let Some(&parent) = cycle.iter().find(|other| plan.rows[**other].0 == parent)
                else {
                    continue;
                };
                if reference.on_delete != "SET NULL" {
                    kept.insert(parent);
                    continue;
                }
                freed.insert(parent);
                for column in &reference.columns {
                    let column = column_name(table, column);
                    values.insert(column.to_owned(), stand_in(key, column, &before[column]));
                }
            }
            if !freed.is_empty() {
                if !self.stores(table, &values)?
                    || self.unchecked(table, || self.update(table, &before, &values))?.is_some()
                {
                    continue;
                }
                for parent in freed.difference(&kept) {
                    plan.waits[*parent].remove(&row);
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether no generated column or index of `table` refuses `values`, which
    /// ignoring CHECKs would not change. Coven judges that by the table's
    /// schema (§9.3), not by an error of the statement that changes the app's
    /// table, which a trigger of the app's can raise too.
    fn stores(&self, table: &TableSchema, values: &AppValues) -> Result<bool, DbError> {
        let failed = coven_database_base::removal_sql::failures(
            self.database,
            table,
            &self.schema.rules[&table.name],
            values,
        )?;
        Ok(failed.iter().all(|part| matches!(part, SchemaPart::Check(_))))
    }

    /// Delete the row `key`, which stays shown but can't stand aside, and
    /// every row below it, synced or device-local, children first. The rows
    /// below come back once the plan has run.
    fn leave(&mut self, key: &AppKey) -> Result<(), DbError> {
        let values = self.now(key)?.expect("a shown row");
        let below = self.below(key, values, |_, _| true)?;
        let mut left = Vec::new();
        for (row, values) in &below.rows {
            self.gone.insert(row.clone());
            if row != key {
                left.push(self.left(row.clone(), values.clone())?);
            }
        }
        self.take_out(below)?;
        self.left.extend(left);
        Ok(())
    }

    /// The row `key`, which has `values`, and those rows below it that
    /// `counts` takes, by their tables and keys.
    fn below(
        &self,
        key: &AppKey,
        values: AppValues,
        counts: impl Fn(&TableSchema, &AppKey) -> bool,
    ) -> Result<Below, DbError> {
        let mut found = BTreeSet::from([key.clone()]);
        let mut below = Below { rows: vec![(key.clone(), values)], names: Vec::new() };
        let mut next = 0;
        while let Some((parent, values)) = below.rows.get(next).cloned() {
            next += 1;
            let table = self.schema.table(&parent.0);
            for child in self.schema.schema.tables.values() {
                for reference in child.foreign_keys.iter().filter(|reference| {
                    !reference.is_file() && reference.target.eq_ignore_ascii_case(&table.name)
                }) {
                    let named: Vec<_> = target_columns(table, reference)
                        .iter()
                        .map(|column| values[column].clone())
                        .collect();
                    for values in find_values(self.database, child, &reference.columns, &named)? {
                        let row = (child.name.clone(), row_key(child, &values)?);
                        if !counts(child, &row) {
                            continue;
                        }
                        below.names.push((parent.clone(), row.clone()));
                        if found.insert(row.clone()) {
                            below.rows.push((row, values));
                        }
                    }
                }
            }
        }
        Ok(below)
    }

    /// Delete the rows `below`, children first.
    fn take_out(&mut self, below: Below) -> Result<(), DbError> {
        let deletes = below.rows.into_iter().map(|(row, _)| (row, Change::Delete)).collect();
        let mut plan = Plan::new(deletes);
        for (parent, child) in below.names {
            if let (Some(parent), Some(child)) = (plan.position(&parent), plan.position(&child)) {
                plan.wait(parent, child);
            }
        }
        self.run(&mut plan)
    }

    /// The row `key`, which shows `values`, as it leaves.
    fn left(&self, key: AppKey, values: AppValues) -> Result<Left, DbError> {
        let table = self.schema.table(&key.0);
        let mut parents = Vec::new();
        if !self.synced(table) {
            for (n, reference) in table.foreign_keys.iter().enumerate() {
                parents.extend(self.parent(table, reference, &values)?.map(|parent| (n, parent)));
            }
        }
        Ok(Left { key, values, parents })
    }

    /// Insert `values`, the row `key` that left, and delete what the app's
    /// triggers put below it as it came back: the device-local rows that were
    /// below it before come back themselves. Those that name it already, since
    /// another row's change pointed them at it or they came back first, stay.
    fn come_back(&mut self, key: &AppKey, values: &AppValues) -> Result<(), DbError> {
        let local = |table: &TableSchema, _: &AppKey| !self.synced(table);
        let already = self.below(key, values.clone(), local)?;
        let already: BTreeSet<_> = already.rows.into_iter().map(|(row, _)| row).collect();
        self.insert(self.schema.table(&key.0), values)?;
        self.gone.remove(key);
        let made =
            |table: &TableSchema, row: &AppKey| !self.synced(table) && !already.contains(row);
        let mut made = self.below(key, values.clone(), made)?;
        made.rows.retain(|(row, _)| row != key);
        self.take_out(made)
    }

    /// Put back the rows that left and that nothing else has put back.
    fn bring_back(mut self) -> Result<(), DbError> {
        let left = std::mem::take(&mut self.left);
        let (synced, local): (Vec<_>, Vec<_>) =
            left.iter().partition(|left| self.synced(self.schema.table(&left.key.0)));
        for left in synced {
            self.come_back(&left.key, &left.values)?;
        }
        // A device-local row goes for good with a parent that did, as the
        // parent's own delete would have taken it. A row that has the number of
        // one that went is another row.
        let mut waiting: BTreeSet<&AppKey> = local.iter().map(|left| &left.key).collect();
        let mut went = &self.went - &local.iter().map(|left| left.key.clone()).collect();
        loop {
            let mut lost = Vec::new();
            for left in local.iter().filter(|left| waiting.contains(&left.key)) {
                let table = self.schema.table(&left.key.0);
                for (n, parent) in &left.parents {
                    if table.foreign_keys[*n].on_delete == "CASCADE"
                        && !waiting.contains(parent)
                        && (went.contains(parent) || self.now(parent)?.is_none())
                    {
                        lost.push(&left.key);
                    }
                }
            }
            if lost.is_empty() {
                break;
            }
            for key in lost {
                waiting.remove(key);
                went.insert(key.clone());
            }
        }
        // The key each row came back with, where it has another, and whether
        // the row was numbered again.
        let mut moved = BTreeMap::<&AppKey, (AppKey, bool)>::new();
        while !waiting.is_empty() {
            let ready = |left: &&&Left| {
                waiting.contains(&left.key)
                    && left
                        .parents
                        .iter()
                        .all(|(_, parent)| *parent == left.key || !waiting.contains(parent))
            };
            // Rows that name each other have no order, and their keys are
            // checked at the commit.
            let left = local
                .iter()
                .find(ready)
                .or_else(|| local.iter().find(|left| waiting.contains(&left.key)))
                .expect("a waiting row");
            waiting.remove(&left.key);
            let table = self.schema.table(&left.key.0);
            let mut values = left.values.clone();
            let (own, others): (Vec<_>, Vec<_>) =
                left.parents.iter().partition(|(_, parent)| *parent == left.key);
            for (n, parent) in others {
                let reference = &table.foreign_keys[*n];
                if waiting.contains(parent) {
                    continue;
                }
                let (now, numbered) =
                    moved.get(parent).cloned().unwrap_or_else(|| (parent.clone(), false));
                let now = if went.contains(parent) { None } else { self.now(&now)? };
                match now {
                    Some(parent) => self.follow(table, reference, &parent, numbered, &mut values),
                    None => values
                        .extend(coven_database_base::removal_sql::null_reference(table, reference)),
                }
            }
            let numbered = self.make_room(table, &mut values)?;
            for (n, _) in own {
                let itself = values.clone();
                self.follow(table, &table.foreign_keys[*n], &itself, numbered, &mut values);
            }
            let key = (table.name.clone(), row_key(table, &values)?);
            self.come_back(&key, &values)?;
            if key != left.key {
                moved.insert(&left.key, (key, numbered));
            }
        }
        Ok(())
    }

    /// Free the key of `values`, a device-local row of `table` that comes
    /// back, where a trigger has made a row with it since the row left. Says
    /// whether the row got another number instead.
    ///
    /// A number that SQLite assigned is free for another row once its row has
    /// left, so the new one is another row and keeps it. A key of the app's own
    /// names the same row, and this device's own stands.
    fn make_room(&mut self, table: &TableSchema, values: &mut AppValues) -> Result<bool, DbError> {
        let key = (table.name.clone(), row_key(table, values)?);
        let Some(there) = self.now(&key)? else {
            return Ok(false);
        };
        let Some(number) = table.rowid_key() else {
            let made = self.below(&key, there, |_, _| true)?;
            self.take_out(made)?;
            return Ok(false);
        };
        let next = format!(
            "SELECT max({})+1 FROM main.{}",
            identifier(&number.name),
            identifier(&table.name)
        );
        let next = self.database.query_row(&next, [], |row| row.get(0))?;
        values.insert(number.name.clone(), Value::Integer(next));
        Ok(true)
    }

    /// Give `values`, a row of `table`, the values that `reference`'s row
    /// `parent` now has, as one update of that row would, or NULL where that
    /// update sets it. The reference of a row that was `numbered` again
    /// follows it whatever its action is, since the app didn't change it.
    fn follow(
        &self,
        table: &TableSchema,
        reference: &SchemaForeignKey,
        parent: &AppValues,
        numbered: bool,
        values: &mut AppValues,
    ) {
        let targets = target_columns(self.schema.table(&reference.target), reference);
        let mut changed = false;
        for (column, target) in reference.columns.iter().zip(&targets) {
            let column = column_name(table, column);
            if values[column] != parent[target] {
                changed = true;
                if numbered || reference.on_update == "CASCADE" {
                    values.insert(column.to_owned(), parent[target].clone());
                }
            }
        }
        if changed && !numbered && reference.on_update == "SET NULL" {
            values.extend(coven_database_base::removal_sql::null_reference(table, reference));
        }
    }

    /// The row `key` as its table has it.
    fn now(&self, key: &AppKey) -> Result<Option<AppValues>, DbError> {
        read_values(self.database, self.schema.table(&key.0), &key.1)
    }

    fn synced(&self, table: &TableSchema) -> bool {
        self.schema.declarations.iter().any(|declaration| declaration.name == table.name)
    }

    /// The row that `reference` of the row `values` of `table` names, if it
    /// names one its table has.
    fn parent(
        &self,
        table: &TableSchema,
        reference: &SchemaForeignKey,
        values: &AppValues,
    ) -> Result<Option<AppKey>, DbError> {
        let target = self.schema.table(&reference.target);
        let named: Vec<_> =
            reference.columns.iter().map(|c| values[column_name(table, c)].clone()).collect();
        let columns = target_columns(target, reference);
        let parent = find_values(self.database, target, &columns, &named)?.pop();
        parent.map(|parent| Ok((target.name.clone(), row_key(target, &parent)?))).transpose()
    }

    /// Run `change`, one statement that gives a row of `table` a value of
    /// coven's, and again with every CHECK ignored when it fails one. A CHECK
    /// can refuse the value, in the row or in a device-local child that
    /// follows it. SQLite checks those that read it as the row takes its final
    /// values. Returns the failure when SQLite refused the row's values.
    ///
    /// CHECKs stay on where a trigger of the app's can write a row that has
    /// some, since nothing would check that row later.
    ///
    /// The PRAGMA expires the connection's prepared statements, as
    /// `change_app_rows` describes, so only such a statement pays for it.
    fn unchecked(
        &self,
        table: &TableSchema,
        change: impl Fn() -> Result<(), DbError>,
    ) -> Result<Option<DbError>, DbError> {
        let refused = match change() {
            Ok(()) => return Ok(None),
            Err(error) => error,
        };
        let checks =
            code(&refused) == Some(ffi::SQLITE_CONSTRAINT_CHECK) || fails_to_evaluate(&refused);
        let error = if !checks && !refuses(&refused) {
            return Err(refused);
        } else if !checks || triggers_write_checks(self.database, &self.schema.schema, &table.name)?
        {
            refused
        } else {
            self.database.batch("PRAGMA ignore_check_constraints=ON")?;
            let changed = change();
            self.database.batch("PRAGMA ignore_check_constraints=OFF")?;
            match changed {
                Ok(()) => return Ok(None),
                Err(error) if refuses(&error) => error,
                Err(error) => return Err(error),
            }
        };
        tracing::debug!(table = table.name, %error, "SQLite refused a row's stand-in value");
        Ok(Some(error))
    }

    /// Set each column of the row `before` that differs in `values`.
    fn update(
        &self,
        table: &TableSchema,
        before: &AppValues,
        values: &AppValues,
    ) -> Result<(), DbError> {
        let changed: Vec<_> =
            table.synced_columns().filter(|c| before[&c.name] != values[&c.name]).collect();
        if changed.is_empty() {
            return Ok(());
        }
        let parameters: Vec<_> = changed
            .iter()
            .map(|c| sql_value(&values[&c.name]))
            .chain(key_columns(table).iter().map(|c| sql_value(&before[&c.name])))
            .collect();
        let statement = format!(
            "UPDATE main.{} SET {} WHERE {}",
            identifier(&table.name),
            changed
                .iter()
                .map(|c| format!("{}=?", identifier(&c.name)))
                .collect::<Vec<_>>()
                .join(","),
            key_predicate(table)
        );
        self.once(&statement, &parameters)
    }

    fn insert(&self, table: &TableSchema, values: &AppValues) -> Result<(), DbError> {
        let columns: Vec<_> = table.synced_columns().collect();
        let statement = format!(
            "INSERT INTO main.{} ({}) VALUES ({})",
            identifier(&table.name),
            columns.iter().map(|c| identifier(&c.name)).collect::<Vec<_>>().join(","),
            vec!["?"; columns.len()].join(",")
        );
        let parameters: Vec<_> = columns.iter().map(|c| sql_value(&values[&c.name])).collect();
        self.once(&statement, &parameters)
    }

    fn delete(&self, table: &TableSchema, values: &AppValues) -> Result<(), DbError> {
        let statement =
            format!("DELETE FROM main.{} WHERE {}", identifier(&table.name), key_predicate(table));
        let key: Vec<_> = key_columns(table).iter().map(|c| sql_value(&values[&c.name])).collect();
        self.once(&statement, &key)
    }

    /// Run `statement`, which changes one row.
    fn once(
        &self,
        statement: &str,
        parameters: &[sqlive::rusqlite::types::Value],
    ) -> Result<(), DbError> {
        changed_once(change_app_rows(self.database, || {
            Ok(self.database.app_execute(statement, params_from_iter(parameters))?)
        })?)
    }
}

/// The extended code of a failure SQLite reported.
fn code(error: &DbError) -> Option<i32> {
    match error {
        DbError::Sqlite(sqlive::rusqlite::Error::SqliteFailure(failure, _)) => {
            Some(failure.extended_code)
        }
        _ => None,
    }
}

/// Whether SQLite refused a statement for the values it had: a constraint, a
/// column's type or a value too large to build. A trigger that raises an error
/// is no such refusal.
fn refuses(error: &DbError) -> bool {
    code(error).is_some_and(|code| {
        matches!(
            code,
            ffi::SQLITE_CONSTRAINT_CHECK
                | ffi::SQLITE_CONSTRAINT_NOTNULL
                | ffi::SQLITE_CONSTRAINT_UNIQUE
                | ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                | ffi::SQLITE_CONSTRAINT_ROWID
                | ffi::SQLITE_CONSTRAINT_DATATYPE
                | ffi::SQLITE_MISMATCH
                | ffi::SQLITE_TOOBIG
        )
    })
}

/// Whether an expression failed as SQLite evaluated it, as `json_extract` of
/// text that isn't JSON does.
fn fails_to_evaluate(error: &DbError) -> bool {
    code(error) == Some(ffi::SQLITE_ERROR)
}

/// A value for `column` that no other row shows, of `last`'s storage class:
/// a number made from the row's key. Text is its digits, which SQLite also
/// reads as a number and as JSON, so a type's affinity or an index's
/// expression accepts it.
fn stand_in(key: &AppKey, column: &str, last: &Value) -> Value {
    let mut hasher = DefaultHasher::new();
    (key, column).hash(&mut hasher);
    // Below 2^53, which a double holds exactly.
    let number = hasher.finish() >> 11;
    match last {
        Value::Integer(_) => Value::Integer(number.cast_signed()),
        Value::Real(_) => Value::Real((number as f64).to_bits()),
        Value::Text(_) | Value::Null => Value::Text(number.to_string()),
        Value::Blob(_) => Value::Blob(number.to_be_bytes().to_vec()),
    }
}

#[cfg(test)]
#[path = "app_rows_tests.rs"]
mod tests;
