use crate::{Audience, ClaimOrder, MergeError, Parent, RowId, Slot};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// The foreign key's ON DELETE action (§9.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OnDelete {
    /// A stale reference takes the child out.
    Cascade,
    /// A stale reference takes the child out.
    Restrict,
    /// A stale reference takes the child out.
    NoAction,
    /// Read null after a parent deletion if SQLite accepts it.
    SetNull {
        /// Whether the row with the substitution passes its table's schema
        /// (§9.3).
        permitted: bool,
    },
}

/// One reference in the merged values, before null substitution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reference {
    /// The parent generation carried by the winning reference's write.
    pub parent: Parent,
    /// The schema's ON DELETE action and substitution constraints.
    pub on_delete: OnDelete,
}

/// What a reference reads as in the app's table. Substitution changes neither
/// its winning write nor its timestamp; lost values stay as written (§9.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReferenceValue {
    /// The original parent; stale references take their children out.
    Original {
        /// The original parent and generation.
        parent: Parent,
        /// The parent's carried generation has been deleted since.
        stale: bool,
    },
    /// A set-null reference whose parent's generation was deleted.
    Null,
}

impl ReferenceValue {
    fn dependency(&self) -> Option<(&RowId, bool)> {
        match self {
            Self::Original { parent, stale } => Some((&parent.row, *stale)),
            Self::Null => None,
        }
    }
}

/// Resolve a winning reference against its parent's generation, before CHECK
/// and unique evaluation. Substitution affects the app's row, while lost values
/// retain the written reference (§9.1).
pub fn resolve_reference(
    child: &RowId,
    reference: &Reference,
    parent_generation: u64,
) -> Result<ReferenceValue, MergeError> {
    reference.parent.validate_written(child)?;
    let stale = parent_generation != reference.parent.generation;
    if stale && matches!(reference.on_delete, OnDelete::SetNull { permitted: true }) {
        return Ok(ReferenceValue::Null);
    }
    Ok(ReferenceValue::Original { parent: reference.parent.clone(), stale })
}

/// The row facts removal reads from merged state, never from prior removals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemovalRow {
    /// An even generation, including zero for a row never inserted.
    Absent {
        /// The row's current even generation.
        generation: u64,
    },
    /// An odd generation, whether or not a rule currently removes the row.
    Present {
        /// The row's current odd generation.
        generation: u64,
        /// The claim order of the write `_coven_rows` records for this
        /// generation (§15.4): the same order unique claims use, never a clock.
        started: ClaimOrder,
        /// Foreign-key names and their merged references.
        references: BTreeMap<crate::ForeignKey, Reference>,
        /// The slot deleting this row's circle, if any.
        deleted_circle: Option<Slot>,
    },
}

impl RemovalRow {
    /// The generation in merged state, independent of removal rules.
    pub fn generation(&self) -> u64 {
        match self {
            Self::Absent { generation } | Self::Present { generation, .. } => *generation,
        }
    }
    /// Whether the row exists before the removal rules run.
    pub fn present(&self) -> bool {
        matches!(self, Self::Present { .. })
    }
}

/// One unique value and the latest claim order of its current input setters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UniqueClaim {
    /// Canonical equality encoding of the whole value: text compares by bytes,
    /// since unique index terms are BINARY (§9.2). Non-conflicting nulls make no claim.
    pub value: Vec<u8>,
    /// The latest winning setter of any of the constraint's columns (§9.2).
    pub order: ClaimOrder,
}

/// One part of a table's schema that a row's values must satisfy, which SQLite
/// judges as it stores the row (§9.3).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SchemaPart {
    /// The CHECK of this name (Appendix B.5).
    Check(String),
    /// The generated column of this name.
    GeneratedColumn(String),
    /// The index of this name.
    Index(String),
}

/// What the schema and the unique constraints say of merged values after
/// reference substitution.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Constraints {
    /// Every part of the schema the merged values fail.
    pub failed: BTreeSet<SchemaPart>,
    /// One non-null claim per constraint, identified by terms and predicate.
    pub unique: BTreeMap<crate::UniqueConstraint, UniqueClaim>,
}

/// Rows competing for one unique value or one key across audiences.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Group {
    /// One unique constraint's value after reference substitution.
    Claim {
        /// The synced table's name.
        table: String,
        /// The audience within which the value must be unique.
        audience: Audience,
        /// The unique constraint's name.
        constraint: crate::UniqueConstraint,
        /// The canonical equality encoding used by [`UniqueClaim`].
        value: Vec<u8>,
    },
    /// One primary key competing across its store and circle audiences.
    Key {
        /// The synced table's name.
        table: String,
        /// The encoded primary key.
        key: Vec<u8>,
    },
}

/// Abstract database view for the removal rules. All answers are functions of
/// the merged state and applied admin slots, independent of which rows are removed.
/// An adapter can prepare this view in memory; the merge itself performs no I/O.
pub trait RemovalView {
    /// Query failure, including the merge invariant errors checked here.
    type Error: From<MergeError>;
    /// Facts for a row. Unknown keys are `Absent { generation: 0 }`.
    fn row(&self, row: &RowId) -> Result<RemovalRow, Self::Error>;
    /// Evaluate constraints on merged values with these resolved references.
    /// Substitution permission is supplied with the reference; schema results
    /// here describe the merged values that remain after that decision.
    fn constraints(
        &self,
        row: &RowId,
        references: &BTreeMap<crate::ForeignKey, ReferenceValue>,
    ) -> Result<Constraints, Self::Error>;
    /// Rows whose references point at this row: the rows its removal takes
    /// out with it. Include removed rows and references before substitution.
    /// A row's parents come from [`Self::row`]; competition belongs in
    /// [`Self::groups`], not in these edges.
    fn children(&self, row: &RowId) -> Result<BTreeSet<RowId>, Self::Error>;
    /// The row's key group and its current unique claim groups, using values
    /// after reference substitution. Include removed rows' claims. The union
    /// of the before/after views in [`recompute`] covers groups a row left.
    fn groups(&self, row: &RowId) -> Result<BTreeSet<Group>, Self::Error>;
    /// Every row in a competition group, including absent and removed rows,
    /// regardless of rank. Region discovery visits each group once per view.
    fn members(&self, group: &Group) -> Result<BTreeSet<RowId>, Self::Error>;
}

/// A rule recorded for a removed row. Every rule that holds at the end is
/// included; unique/other-audience rules retain the once-judged decision.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rule {
    /// The named foreign key is stale or its parent is absent/removed.
    ForeignKey(crate::ForeignKey),
    /// The named CHECK fails on merged values.
    Check(String),
    /// The kept entry deleting the row's circle.
    DeletedCircle(Slot),
    /// The same key won in another audience.
    OtherAudience,
    /// The named unique constraint lost its value to an earlier claim.
    Unique(crate::UniqueConstraint),
    /// The generated column can't hold what the merged values give it.
    GeneratedColumn(String),
    /// The named index fails with an SQL error on merged values.
    Index(String),
}

impl From<SchemaPart> for Rule {
    fn from(part: SchemaPart) -> Self {
        match part {
            SchemaPart::Check(name) => Self::Check(name),
            SchemaPart::GeneratedColumn(column) => Self::GeneratedColumn(column),
            SchemaPart::Index(name) => Self::Index(name),
        }
    }
}

/// Removals and reference readings for a closed region. Replace prior removal
/// records for ALL rows in `region`, including rows absent from `removed`, so
/// rows whose reasons cleared come back. Their merged states never change.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RemovalResult {
    /// Rows recomputed, including deleted/unknown rows at the region's boundary.
    pub region: BTreeSet<RowId>,
    /// Removed rows with every final rule, plus the once-judged losers' rules.
    pub removed: BTreeMap<RowId, BTreeSet<Rule>>,
    /// References as they read in the app's table.
    /// The original cell setters and timestamps are retained in `RowState`.
    pub references: BTreeMap<RowId, BTreeMap<crate::ForeignKey, ReferenceValue>>,
}

/// Full row enumeration for comparison with incremental removal in tests.
#[cfg(any(test, feature = "test-utils"))]
pub trait FullRemovalView: RemovalView {
    /// Every known row, including rows absent by their own generation.
    fn rows(&self) -> Result<Vec<RowId>, Self::Error>;
}

/// Recompute every row using §8.4's three steps. The view controls iteration
/// order; no choice of monotone rule order changes the result (proofs/merge.md B8).
#[cfg(any(test, feature = "test-utils"))]
pub fn removals<V: FullRemovalView>(view: &V) -> Result<RemovalResult, V::Error> {
    let rows = view.rows()?;
    let mut seen = BTreeSet::new();
    for row in &rows {
        if !seen.insert(row.clone()) {
            return Err(MergeError::DuplicateRow(row.clone()).into());
        }
    }
    let mut side = Side::new(view);
    side.read(&seen)?;
    let mut order = rows;
    order.extend(side.facts.keys().filter(|r| !seen.contains(*r)).cloned());
    let outcome = judge(&side.facts, &order);
    Ok(side.into_result(outcome))
}

/// Recompute only the rows whose removal a change can change. `updated` are the
/// rows that a write changed. `touched` are rows to judge again with the rows
/// below them, whatever changed: rows a rule had taken out, which the app can
/// put back with new rows below them, rows whose rules changed, and rows whose
/// stored removals the two views don't give.
///
/// The rows below a `touched` row, and its rivals, are judged again through any
/// chain. An updated row is judged with its parents and rivals in both views,
/// and reaches another row only through what that row reads of it
/// (proofs/merge.md B9, `removal_unreached`):
///
/// - its children, when its generation, or whether step 1 or the last step
///   takes it out, differs between the views;
/// - its rivals, when what it claims among step 1's survivors differs.
///
/// Each row reached that way is judged the same way, until none is added. A
/// round that finds rows below looks twice as many levels down as the one
/// before it, so a long chain of rows takes few rounds. Every other row reads
/// what it read before, so its removal stands; a parent's other children are
/// never read. The caller must include admin changes' rows among `touched`
/// when both views read the changed admin state. No global row enumeration is
/// performed by this function, and each competition group is read at most once
/// from each view.
pub fn recompute<E: From<MergeError>>(
    before: &impl RemovalView<Error = E>,
    after: &impl RemovalView<Error = E>,
    touched: impl IntoIterator<Item = RowId>,
    updated: impl IntoIterator<Item = RowId>,
) -> Result<RemovalResult, E> {
    let mut before = Side::new(before);
    let mut after = Side::new(after);
    let mut reached: BTreeSet<RowId> = touched.into_iter().collect();
    let mut pending: Vec<_> = reached.iter().cloned().collect();
    while let Some(row) = pending.pop() {
        let mut dependents = BTreeSet::new();
        for side in [&mut before, &mut after] {
            dependents.extend(side.view.children(&row)?);
            dependents.extend(side.rivals(&row)?);
        }
        for dependent in dependents {
            if reached.insert(dependent.clone()) {
                pending.push(dependent);
            }
        }
    }
    let mut compared: BTreeSet<RowId> =
        updated.into_iter().filter(|row| reached.insert(row.clone())).collect();
    let mut lowered = BTreeSet::new();
    let mut contested = BTreeSet::new();
    let mut levels = 1_usize;
    while !compared.is_empty() {
        before.read(&reached)?;
        after.read(&reached)?;
        // Every row read is judged again: a set null can give a row a claim
        // that its rivals' groups don't list, so a row read later can change
        // what an earlier one got.
        let order: Vec<_> = before.facts.keys().cloned().collect();
        let was = judge(&before.facts, &order);
        let order: Vec<_> = after.facts.keys().cloned().collect();
        let is = judge(&after.facts, &order);
        let mut found = BTreeSet::new();
        let mut parents = Vec::new();
        for row in &compared {
            if !lowered.contains(row)
                && was.read_by_children(&before.facts, row)
                    != is.read_by_children(&after.facts, row)
            {
                lowered.insert(row.clone());
                parents.push(row.clone());
            }
            if !contested.contains(row)
                && was.read_by_rivals(&before.facts, row) != is.read_by_rivals(&after.facts, row)
            {
                contested.insert(row.clone());
                found.extend(before.rivals(row)?);
                found.extend(after.rivals(row)?);
            }
        }
        for _ in 0..levels {
            if parents.is_empty() {
                break;
            }
            let mut children = BTreeSet::new();
            for row in &parents {
                children.extend(before.view.children(row)?);
                children.extend(after.view.children(row)?);
            }
            parents = children
                .into_iter()
                .filter(|child| !reached.contains(child) && found.insert(child.clone()))
                .collect();
        }
        found.retain(|row| !reached.contains(row));
        if found.is_empty() {
            break;
        }
        reached.extend(found.iter().cloned());
        compared.extend(found);
        levels = levels.saturating_mul(2);
    }
    after.read(&reached)?;
    let order: Vec<_> = after.facts.keys().cloned().collect();
    let outcome = judge(&after.facts, &order);
    Ok(after.into_result(outcome))
}

/// One view of a change, and what has been read from it.
struct Side<'a, E> {
    view: &'a dyn RemovalView<Error = E>,
    /// The members of each competition group read from the view.
    members: BTreeMap<Group, BTreeSet<RowId>>,
    /// The groups whose members [`Self::rivals`] has given.
    spread: BTreeSet<Group>,
    /// The groups whose members [`Self::read`] has read.
    closed: BTreeSet<Group>,
    /// The facts of the rows read, closed under their parents and rivals, so
    /// judging them gives what judging every row of the view gives
    /// (proofs/merge.md B9, `removal_local`).
    facts: BTreeMap<RowId, Facts>,
}

impl<'a, E: From<MergeError>> Side<'a, E> {
    fn new(view: &'a dyn RemovalView<Error = E>) -> Self {
        Self {
            view,
            members: BTreeMap::new(),
            spread: BTreeSet::new(),
            closed: BTreeSet::new(),
            facts: BTreeMap::new(),
        }
    }

    /// The members of the row's groups that no earlier call gave.
    fn rivals(&mut self, row: &RowId) -> Result<BTreeSet<RowId>, E> {
        expand(self.view, &mut self.members, &mut self.spread, row)
    }

    /// Read `rows`, with every parent and rival they read, transitively.
    fn read(&mut self, rows: &BTreeSet<RowId>) -> Result<(), E> {
        let mut found = BTreeMap::new();
        let mut pending: Vec<_> =
            rows.iter().filter(|row| !self.facts.contains_key(*row)).cloned().collect();
        while let Some(row) = pending.pop() {
            if self.facts.contains_key(&row) || found.contains_key(&row) {
                continue;
            }
            let data = self.view.row(&row)?;
            if data.present() != crate::generation_present(data.generation()) {
                return Err(MergeError::GenerationParity(data.generation()).into());
            }
            if let RemovalRow::Present { references, .. } = &data {
                pending.extend(references.values().map(|r| r.parent.row.clone()));
            }
            pending.extend(expand(self.view, &mut self.members, &mut self.closed, &row)?);
            found.insert(row, data);
        }
        let mut read = Vec::with_capacity(found.len());
        for (row, data) in &found {
            let facts = Facts::resolved(self.view, row, data.clone(), |parent| {
                Ok(match found.get(parent) {
                    Some(data) => data.generation(),
                    None => self.facts[parent].row.generation(),
                })
            })?;
            read.push((row.clone(), facts));
        }
        self.facts.extend(read);
        Ok(())
    }

    /// The removals of the rows read, which `outcome` judged.
    fn into_result(self, outcome: Outcome) -> RemovalResult {
        let mut result = RemovalResult::default();
        for (row, fact) in self.facts {
            result.region.insert(row.clone());
            if fact.row.present() {
                if outcome.out.contains(&row) {
                    let mut rules = monotone_rules(&fact, &outcome.out);
                    if let Some(unique) = outcome.losers.get(&row) {
                        rules.extend(unique.iter().cloned());
                    }
                    result.removed.insert(row.clone(), rules);
                }
                result.references.insert(row, fact.references);
            }
        }
        result
    }
}

/// The members of the row's groups not yet in `expanded`, each group read from
/// the view once.
fn expand<E: From<MergeError>>(
    view: &dyn RemovalView<Error = E>,
    members: &mut BTreeMap<Group, BTreeSet<RowId>>,
    expanded: &mut BTreeSet<Group>,
    row: &RowId,
) -> Result<BTreeSet<RowId>, E> {
    let mut rivals = BTreeSet::new();
    for group in view.groups(row)? {
        if expanded.insert(group.clone()) {
            let group_members = match members.entry(group) {
                Entry::Occupied(read) => read.into_mut(),
                Entry::Vacant(unread) => {
                    let read = view.members(unread.key())?;
                    unread.insert(read)
                }
            };
            rivals.extend(group_members.iter().cloned());
        }
    }
    Ok(rivals)
}

/// What the rules read of one row in one view.
struct Facts {
    row: RemovalRow,
    constraints: Constraints,
    references: BTreeMap<crate::ForeignKey, ReferenceValue>,
}

impl Facts {
    /// The facts of `id`, which `view` gives as `row`, with its references
    /// resolved against the generations that `parent_generation` gives.
    fn resolved<E: From<MergeError>>(
        view: &dyn RemovalView<Error = E>,
        id: &RowId,
        row: RemovalRow,
        parent_generation: impl Fn(&RowId) -> Result<u64, E>,
    ) -> Result<Self, E> {
        let mut resolved = BTreeMap::new();
        if let RemovalRow::Present { references, .. } = &row {
            for (name, reference) in references {
                let generation = parent_generation(&reference.parent.row)?;
                resolved.insert(name.clone(), resolve_reference(id, reference, generation)?);
            }
        }
        let constraints =
            if row.present() { view.constraints(id, &resolved)? } else { Constraints::default() };
        Ok(Self { row, constraints, references: resolved })
    }
}

/// What §8.4's three steps take out of a set of rows.
struct Outcome {
    /// The rows that are absent or that step 1 takes out.
    first: BTreeSet<RowId>,
    /// The rows that are absent or that any step takes out.
    out: BTreeSet<RowId>,
    /// The unique and other-audience rules that step 2 judged.
    losers: BTreeMap<RowId, BTreeSet<Rule>>,
}

impl Outcome {
    /// All that a child reads of `row`: its generation, which says whether the
    /// child's reference is stale and what a set null puts in its place, and
    /// whether step 1 and the last step take it out.
    fn read_by_children(&self, facts: &BTreeMap<RowId, Facts>, row: &RowId) -> (u64, bool, bool) {
        (facts[row].row.generation(), self.first.contains(row), self.out.contains(row))
    }

    /// All that a rival reads of `row`: what it claims, while step 1 leaves it
    /// to compete.
    fn read_by_rivals<'f>(
        &self,
        facts: &'f BTreeMap<RowId, Facts>,
        row: &RowId,
    ) -> Option<(&'f BTreeMap<crate::UniqueConstraint, UniqueClaim>, Option<ClaimOrder>)> {
        let fact = &facts[row];
        let started = match fact.row {
            RemovalRow::Present { started, .. } => Some(started),
            RemovalRow::Absent { .. } => None,
        };
        (!self.first.contains(row)).then_some((&fact.constraints.unique, started))
    }
}

/// Run §8.4's three steps over `facts`, which hold each row's parents.
fn judge(facts: &BTreeMap<RowId, Facts>, order: &[RowId]) -> Outcome {
    let mut out: BTreeSet<_> =
        facts.iter().filter(|(_, f)| !f.row.present()).map(|(r, _)| r.clone()).collect();
    // Resolved references are the dependencies that propagate removal.
    // Populate each parent's children in the view's order and reuse this
    // index for both monotone passes.
    let mut children = BTreeMap::<&RowId, Vec<&RowId>>::new();
    for row in order {
        for reference in facts[row].references.values() {
            if let Some((parent, _)) = reference.dependency() {
                children.entry(parent).or_default().push(row);
            }
        }
    }
    close(facts, &children, order, &mut out);
    let first = out.clone();
    let losers = judge_groups(facts, &out);
    out.extend(losers.keys().cloned());
    close(facts, &children, order, &mut out);
    Outcome { first, out, losers }
}

fn close(
    facts: &BTreeMap<RowId, Facts>,
    children: &BTreeMap<&RowId, Vec<&RowId>>,
    order: &[RowId],
    out: &mut BTreeSet<RowId>,
) {
    let mut pending = VecDeque::new();
    for row in order {
        if out.contains(row) || !monotone_rules(&facts[row], out).is_empty() {
            out.insert(row.clone());
            pending.push_back(row);
        }
    }
    while let Some(parent) = pending.pop_front() {
        if let Some(children) = children.get(parent) {
            for child in children {
                // Any resolved parent going out suffices; no need to rescan
                // the child's other references. Collect all rules at the end.
                if out.insert((*child).clone()) {
                    pending.push_back(child);
                }
            }
        }
    }
}

fn monotone_rules(fact: &Facts, out: &BTreeSet<RowId>) -> BTreeSet<Rule> {
    let mut rules = BTreeSet::new();
    for (name, reference) in &fact.references {
        if let Some((parent, stale)) = reference.dependency() {
            if stale || out.contains(parent) {
                rules.insert(Rule::ForeignKey(name.clone()));
            }
        }
    }
    rules.extend(fact.constraints.failed.iter().cloned().map(Rule::from));
    if let RemovalRow::Present { deleted_circle: Some(entry), .. } = fact.row {
        rules.insert(Rule::DeletedCircle(entry));
    }
    rules
}

fn judge_groups(
    facts: &BTreeMap<RowId, Facts>,
    out: &BTreeSet<RowId>,
) -> BTreeMap<RowId, BTreeSet<Rule>> {
    let mut claims = BTreeMap::<Group, Vec<(&RowId, ClaimOrder)>>::new();
    let mut keys = BTreeMap::<(&str, &[u8]), Vec<(&RowId, ClaimOrder)>>::new();
    for (row, fact) in facts {
        if out.contains(row) {
            continue;
        }
        for (name, claim) in &fact.constraints.unique {
            claims
                .entry(Group::Claim {
                    table: row.table.clone(),
                    audience: row.audience.clone(),
                    constraint: name.clone(),
                    value: claim.value.clone(),
                })
                .or_default()
                .push((row, claim.order));
        }
        if let RemovalRow::Present { started, .. } = fact.row {
            keys.entry((&row.table, &row.key)).or_default().push((row, started));
        }
    }
    let mut judged = BTreeMap::<RowId, BTreeSet<Rule>>::new();
    for (group, members) in claims {
        let Group::Claim { constraint, .. } = group else { unreachable!() };
        let &(winner, _) = members
            .iter()
            .min_by_key(|(row, order)| (*order, &row.key))
            .expect("a competition group contains a row");
        for (row, _) in members {
            if row != winner {
                judged.entry(row.clone()).or_default().insert(Rule::Unique(constraint.clone()));
            }
        }
    }
    for members in keys.values() {
        let &(winner, _) = members
            .iter()
            .min_by_key(|(row, order)| (row.audience != Audience::Store, *order, &row.audience))
            .expect("a key group contains a row");
        for (row, _) in members {
            if *row != winner {
                judged.entry((*row).clone()).or_default().insert(Rule::OtherAudience);
            }
        }
    }
    judged
}

#[cfg(test)]
#[path = "removal_tests.rs"]
mod tests;
