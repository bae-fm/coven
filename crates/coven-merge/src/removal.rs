use crate::{Audience, ClaimOrder, MergeError, Parent, RowId, Slot};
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
        /// Whether the substitution passes the row’s CHECK constraints.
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

/// CHECK and unique results on merged values after reference substitution.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Constraints {
    /// Names of all CHECK constraints the merged values fail.
    pub failed_checks: BTreeSet<String>,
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
    /// Substitution permission is supplied with the reference; CHECK results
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
    let region = inputs(view, &mut BTreeSet::new(), seen.clone())?;
    let mut order = rows;
    order.extend(region.keys().filter(|r| !seen.contains(*r)).cloned());
    evaluate(view, region, &order)
}

/// Recompute only the rows whose removal a change can change. `updated` are the
/// rows that a write changed and that no rule took out before it. `touched` are
/// rows to judge again with the rows below them, whatever changed: one that was
/// out, or whose rules changed. The rows a change starts from are the touched
/// rows, and each updated row of which the rules read something different in
/// the two views: an update of a column that no rule reads changes none of what
/// they read, so it changes the removal of no other row. The region is those
/// rows and, through any chain, their children and rivals, in the union of the
/// before/after views, with the other updated rows. Including old edges releases
/// former losers and children when a claim/reference changes. Their parents and
/// rivals in the after view, closed the same way, are evaluated with them, so
/// proofs/merge.md B9 (`Audience.lean`, `removal_local`) gives exactly the full
/// recomputation's answer there. Every other row's inputs and dependencies are
/// unchanged, so its removal stands; a parent's other children are never read.
/// The caller must include admin changes' rows among `touched`. No global row
/// enumeration is performed by this function. Each competition group is
/// expanded at most once in each view, so rivals are visited by group
/// membership rather than by every pair of competing rows.
pub fn recompute<E: From<MergeError>>(
    before: &impl RemovalView<Error = E>,
    after: &impl RemovalView<Error = E>,
    touched: impl IntoIterator<Item = RowId>,
    updated: impl IntoIterator<Item = RowId>,
) -> Result<RemovalResult, E> {
    let mut before_groups = BTreeSet::new();
    let mut after_groups = BTreeSet::new();
    let mut changed: BTreeSet<RowId> = touched.into_iter().collect();
    let mut unmoved = BTreeSet::new();
    for row in updated {
        if Facts::of(before, &row)? == Facts::of(after, &row)? {
            unmoved.insert(row);
        } else {
            changed.insert(row);
        }
    }
    let mut pending: Vec<_> = changed.iter().cloned().collect();
    while let Some(row) = pending.pop() {
        let mut dependents = BTreeSet::new();
        for (view, groups) in [
            (before as &dyn RemovalView<Error = E>, &mut before_groups),
            (after as &dyn RemovalView<Error = E>, &mut after_groups),
        ] {
            dependents.extend(view.children(&row)?);
            dependents.extend(rivals(view, groups, &row)?);
        }
        for dependent in dependents {
            if changed.insert(dependent.clone()) {
                pending.push(dependent);
            }
        }
    }
    changed.extend(unmoved);
    let region = inputs(after, &mut after_groups, changed)?;
    let order: Vec<_> = region.keys().cloned().collect();
    evaluate(after, region, &order)
}

/// The members of the row's groups not yet expanded in this view.
fn rivals<E: From<MergeError>>(
    view: &dyn RemovalView<Error = E>,
    expanded: &mut BTreeSet<Group>,
    row: &RowId,
) -> Result<BTreeSet<RowId>, E> {
    let mut rivals = BTreeSet::new();
    for group in view.groups(row)? {
        if expanded.insert(group.clone()) {
            rivals.extend(view.members(&group)?);
        }
    }
    Ok(rivals)
}

/// The rows' facts, with every parent and rival they read, transitively.
fn inputs<E: From<MergeError>>(
    view: &dyn RemovalView<Error = E>,
    expanded: &mut BTreeSet<Group>,
    rows: BTreeSet<RowId>,
) -> Result<BTreeMap<RowId, RemovalRow>, E> {
    let mut region = BTreeMap::new();
    let mut pending: Vec<_> = rows.into_iter().collect();
    while let Some(row) = pending.pop() {
        if region.contains_key(&row) {
            continue;
        }
        let facts = view.row(&row)?;
        if facts.present() != crate::generation_present(facts.generation()) {
            return Err(MergeError::GenerationParity(facts.generation()).into());
        }
        if let RemovalRow::Present { references, .. } = &facts {
            pending.extend(references.values().map(|r| r.parent.row.clone()));
        }
        pending.extend(rivals(view, expanded, &row)?);
        region.insert(row, facts);
    }
    Ok(region)
}

/// What the rules read of one row: all that its own removal, its children's and
/// its rivals' depend on, besides the removals of the rows it depends on.
#[derive(PartialEq, Eq)]
struct Facts {
    row: RemovalRow,
    constraints: Constraints,
    references: BTreeMap<crate::ForeignKey, ReferenceValue>,
}

impl Facts {
    /// The facts of `id` in `view`.
    fn of<E: From<MergeError>>(view: &dyn RemovalView<Error = E>, id: &RowId) -> Result<Self, E> {
        Self::resolved(view, id, view.row(id)?, |parent| Ok(view.row(parent)?.generation()))
    }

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

fn evaluate<E: From<MergeError>>(
    view: &dyn RemovalView<Error = E>,
    raw: BTreeMap<RowId, RemovalRow>,
    order: &[RowId],
) -> Result<RemovalResult, E> {
    let mut facts = BTreeMap::new();
    for (row, data) in &raw {
        let read = Facts::resolved(view, row, data.clone(), |parent| Ok(raw[parent].generation()))?;
        facts.insert(row.clone(), read);
    }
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
    close(&facts, &children, order, &mut out);
    let judged = judge_groups(&facts, &out);
    out.extend(judged.keys().cloned());
    close(&facts, &children, order, &mut out);
    let mut result =
        RemovalResult { region: raw.into_keys().collect(), ..RemovalResult::default() };
    for (row, fact) in facts {
        if fact.row.present() {
            if out.contains(&row) {
                let mut rules = monotone_rules(&fact, &out);
                if let Some(unique) = judged.get(&row) {
                    rules.extend(unique.iter().cloned());
                }
                result.removed.insert(row.clone(), rules);
            }
            result.references.insert(row, fact.references);
        }
    }
    Ok(result)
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
    rules.extend(fact.constraints.failed_checks.iter().cloned().map(Rule::Check));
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
