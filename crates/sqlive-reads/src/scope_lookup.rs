//! A statement's scopes for one run: its constant conditions bound to the run's
//! values, and each join as a lookup a write runs to judge whether a row it
//! changed meets a partner row in that partner's scope (SPEC.md section 7). A
//! run reads nothing for its joins; the write that changes a joined table asks.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::footprint::{Membership, PartnerValue, Source, Sources};
use crate::row_scope::{Reference, RowScope, Scopes};
use crate::scope_edge::MemberValue;
use crate::scope_row::{RowCondition, RowTest};
use crate::scope_term::{Affinity, RunValues, ScopeTerm};
use crate::scope_window::RowWindow;
use crate::sql_value::SqlValue as Value;

/// What a write asks of SQLite about a changed row.
#[derive(Clone, Copy)]
pub enum Judging<'a> {
    /// Whether some partner row in the lookup's scope holds the value.
    Partner(&'a Lookup, &'a Value),
    /// The same question, asked ahead of a lookup only to spare it
    /// (SPEC.md section 7, "The keys first").
    First(&'a Lookup, &'a Value),
    /// Whether a row passes a condition: the SQL and its parameters.
    Row(&'a str, &'a [Value]),
}

/// Runs one question about a changed row: whether SQLite found a row.
pub type Lookups<'a> = dyn FnMut(Judging<'_>) -> Result<bool, NoAnswer> + 'a;

/// Whether a changed row passes what one question asks of it, a question
/// that stopped counting as passed (`read_set.rs`).
pub(crate) type Passes<'a> = dyn FnMut(Judging<'_>) -> rusqlite::Result<bool> + 'a;

/// Why a question about a changed row has no answer.
#[derive(Debug)]
pub enum NoAnswer {
    /// The question ran past `LOOKUP_STEPS` and stopped. sqlive can't tell
    /// whether the row passes, so it counts the row as passing this question,
    /// and the live query runs again unless another condition rules the row
    /// out (SPEC.md section 7).
    Stopped,
    /// SQLite failed.
    Failed(rusqlite::Error),
}

impl From<rusqlite::Error> for NoAnswer {
    fn from(error: rusqlite::Error) -> Self {
        Self::Failed(error)
    }
}

/// The most SQLite steps one question about a changed row runs. A lookup no
/// index serves reads its partner row by row; past this it stops and rules
/// no row out, so a write's cost stays bounded whatever the app's indexes.
pub const LOOKUP_STEPS: i32 = 1_000;

/// One question about a changed row as sqlive writes it: the values its
/// parameters bind, in order, and each partner the question reads that is a
/// subquery, written once at the head of the question as a materialized CTE
/// however many of its conditions read it (SPEC.md section 7).
#[derive(Clone, Debug)]
pub(crate) struct QuestionSql {
    values: Vec<Value>,
    partners: Vec<String>,
}

impl QuestionSql {
    /// A question whose first parameters bind `values`, the run's.
    pub(crate) fn binding(values: &[Value]) -> Self {
        Self { values: values.to_vec(), partners: Vec::new() }
    }

    /// The SQL of the parameter the next `bind` binds.
    pub(crate) fn next(&self) -> String {
        format!("?{}", self.values.len() + 1)
    }

    /// Bind `value` to the next parameter, and return that parameter's SQL.
    pub(crate) fn bind(&mut self, value: Value) -> String {
        self.values.push(value);
        format!("?{}", self.values.len())
    }

    /// The FROM item `from`, which `qualifier` names, as the question reads
    /// it: a subquery as the CTE that holds its rows.
    fn from(&mut self, from: &str, qualifier: &str) -> String {
        let Some(subquery) =
            from.strip_suffix(&format!(" AS {qualifier}")).filter(|sql| sql.starts_with('('))
        else {
            return from.to_owned();
        };
        let index =
            self.partners.iter().position(|partner| partner == subquery).unwrap_or_else(|| {
                self.partners.push(subquery.to_owned());
                self.partners.len() - 1
            });
        format!("sqlive_partner{index} AS {qualifier}")
    }

    /// `select`, with the partners it reads declared ahead of it.
    pub(crate) fn sql(&self, select: &str) -> String {
        if self.partners.is_empty() {
            return select.to_owned();
        }
        let partners: Vec<String> = self
            .partners
            .iter()
            .enumerate()
            .map(|(index, subquery)| {
                format!("sqlive_partner{index} AS MATERIALIZED (SELECT * FROM {subquery})")
            })
            .collect();
        format!("WITH {} {select}", partners.join(", "))
    }

    /// The values the question's parameters bind.
    pub(crate) fn values(&self) -> &[Value] {
        &self.values
    }
}

/// What each reference to a table among `sources` depends on, for a run
/// bound to
/// `parameters` that returned `last`, the ORDER BY's values of its last row,
/// when it returned as many rows as its LIMIT.
pub(crate) fn scopes(sources: &Sources, parameters: &[Value], last: Option<&[Value]>) -> Scopes {
    let values = RunValues::Run(parameters);
    let found = source_scopes(sources, values, last);
    let mut tables: BTreeMap<String, Vec<Reference>> = BTreeMap::new();
    for (position, (source, scope)) in sources.sources.iter().zip(found).enumerate() {
        let Some(table) = source.table().filter(|_| !source.unread) else {
            continue;
        };
        let reference = Reference {
            scope,
            window: sources.window_at(position, values),
            columns: Arc::clone(&source.columns.read),
        };
        tables.entry(table.to_owned()).or_default().push(reference);
    }
    let unread = crate::unread_columns::unread_reads(&sources.sources, &tables);
    let unread_columns = crate::unread_columns::unread_columns(&sources.sources, &tables);
    // A read through a view read whole in a column nothing reads gives the
    // statement no row, so it widens no table's scope.
    let mut inlined = sources.inlined.clone().unwrap_or_default();
    inlined.extend(unread.inside().cloned());
    Scopes {
        tables,
        unread,
        unread_columns,
        inlined,
        fts5_shadows: sources.fts5_shadows.clone(),
        ..Scopes::default()
    }
}

impl Sources {
    /// A subquery's LIMIT window narrows only changes to its own table.
    pub(crate) fn window_at(
        &self,
        position: usize,
        values: RunValues<'_>,
    ) -> Option<Arc<RowWindow>> {
        self.windows.iter().find(|window| window.item == position)?.bind(values)
    }
}

/// The scope each of `sources` gives its rows, for a run bound to `values`
/// that returned `last`, as `scopes` does. The sources placed after a sorted
/// one look its rows up within its bound too.
pub(crate) fn source_scopes(
    sources: &Sources,
    values: RunValues<'_>,
    last: Option<&[Value]>,
) -> Vec<RowScope> {
    let parameters = values.parameters();
    let mut bound: Vec<Option<RowScope>> = sources.sources.iter().map(|_| None).collect();
    // The rows whose membership finds a row of its partner in
    // `partner_scope`.
    let joined = |membership: &Membership, partner_scope: RowScope| {
        let partner = &sources.sources[membership.partner];
        let lookup = Arc::new(Lookup::new(
            partner,
            membership.value.clone(),
            membership.affinity,
            membership.nulls,
            partner_scope,
            parameters,
        ));
        match &membership.member {
            MemberValue::Column(column) => RowScope::Joined { column: column.clone(), lookup },
            // A write asks SQLite for the expression's value in the
            // changed row and whether a partner row gives it, compared
            // as the statement compares them (`scope_row.rs`).
            MemberValue::Expression { term, .. } => RowScope::Row(Arc::new(RowCondition {
                term: Arc::clone(term),
                parameters: parameters.to_vec(),
                test: RowTest::Joined(lookup),
            })),
        }
    };
    for &position in &sources.order {
        let source = &sources.sources[position];
        let bind = |term: &Option<ScopeTerm>| {
            term.as_ref().and_then(|term| term.bind(values)).unwrap_or(RowScope::All)
        };
        let mut scope = bind(&source.term).and(bind(&source.carried));
        let partner_scope = |membership: &Membership| {
            bound[membership.partner].as_ref().expect("a membership's partner comes first")
        };
        // The memberships that compare columns of this source with one
        // partner's by `=` are one join: one row of the partner gives all
        // their values, so the partner's rows are looked up once for them.
        let listed = |membership: &Membership| {
            matches!(membership.member, MemberValue::Column(_))
                && !membership.nulls
                && !membership.nested
                && !membership.pushed
                && !matches!(
                    (&membership.member, &membership.value),
                    (MemberValue::Column(_), PartnerValue::Column(column))
                        if partner_scope(membership).equal_values(column).is_some()
                )
        };
        let mut groups: Vec<(usize, Vec<&Membership>)> = Vec::new();
        for membership in source.memberships.iter().filter(|membership| listed(membership)) {
            match groups.iter_mut().find(|(partner, _)| *partner == membership.partner) {
                Some((_, group)) => group.push(membership),
                None => groups.push((membership.partner, vec![membership])),
            }
        }
        groups.retain(|(_, group)| group.len() > 1);
        let grouped = |membership: &Membership| {
            listed(membership) && groups.iter().any(|(partner, _)| *partner == membership.partner)
        };
        for membership in source.memberships.iter().filter(|membership| !grouped(membership)) {
            // Rows that must hold given values in the column hold no others.
            if let (MemberValue::Column(member), PartnerValue::Column(column)) =
                (&membership.member, &membership.value)
            {
                if let Some(found) = partner_scope(membership).equal_values(column) {
                    scope = scope.and(RowScope::equal(member.clone(), found));
                    continue;
                }
            }
            scope = scope.and(joined(membership, partner_scope(membership).clone()));
        }
        for (partner, group) in &groups {
            let partner = &sources.sources[*partner];
            let items = group
                .iter()
                .map(|membership| {
                    let MemberValue::Column(column) = &membership.member else {
                        unreachable!("a group lists memberships of columns")
                    };
                    GroupItem {
                        member: column.clone(),
                        value: membership.value.clone(),
                        affinity: membership.affinity,
                    }
                })
                .collect();
            let partner_scope = partner_scope(group[0]).clone();
            scope = scope.and(RowScope::JoinedAll(Arc::new(GroupLookup::new(
                partner,
                items,
                partner_scope,
                parameters,
            ))));
        }
        // An OR's scope passes the rows any of its sides' scopes do.
        for sides in &source.either {
            let either = sides.iter().map(|side| {
                side.memberships.iter().fold(bind(&side.term), |scope, membership| {
                    scope.and(joined(membership, partner_scope(membership).clone()))
                })
            });
            if let Some(either) = either.reduce(RowScope::or) {
                scope = scope.and(either);
            }
        }
        if let (Some(sorted), Some(last)) = (&sources.sorted, last) {
            let found =
                sorted.bound(position, last, parameters, &sources.sources, |membership, before| {
                    joined(membership, partner_scope(membership).clone().and(before))
                });
            if let Some(found) = found {
                scope = scope.and(found);
            }
        }
        bound[position] = Some(scope);
    }
    // A source inside a sorted derived source takes its bound once every
    // source has its scope: it narrows the source's own table, and no lookup
    // of another source.
    let inner: Vec<Option<RowScope>> = (0..sources.sources.len())
        .map(|position| {
            let (sorted, last) = (sources.sorted.as_ref()?, last?);
            sorted.inner_bound(
                position,
                last,
                parameters,
                &sources.sources,
                |membership, before| {
                    let partner = bound[membership.partner]
                        .as_ref()
                        .expect("the footprint builder places every source");
                    joined(membership, partner.clone().and(before))
                },
            )
        })
        .collect();
    bound
        .into_iter()
        .zip(inner)
        .map(|(scope, inner)| {
            let scope = scope.expect("the footprint builder places every source");
            match inner {
                Some(inner) => scope.and(inner),
                None => scope,
            }
        })
        .collect()
}

/// A join's lookup: whether a row of the partner FROM item, in the scope the
/// run gave it, holds a value equal to the changed row's join column, as the
/// statement's equality compares them.
#[derive(Debug)]
pub struct Lookup {
    /// The partner FROM item, as sqlive's SQL names it with its qualifier.
    from: String,
    qualifier: String,
    /// What the partner's rows give.
    value: PartnerValue,
    /// The joined column's.
    affinity: Affinity,
    /// Whether the join is on `IS`, which matches a NULL with a NULL.
    nulls: bool,
    /// The partner's rows in this run.
    scope: RowScope,
    sql: LookupSql,
    first: AskedFirst<(), Arc<Lookup>, Lookup>,
}

/// What a write asks ahead of a lookup, by the lookup's partner (SPEC.md
/// section 7, "The keys first"). Each question finds a row wherever the lookup
/// does.
#[derive(Debug)]
enum AskedFirst<R, K, L> {
    /// Nothing: the partner gives nothing but keys (`Source::gives_keys`).
    /// `R` is what the lookup keeps of it for the scopes that join it.
    Relation(R),
    /// The lookups in the relations of keys that the partner's scope binds the
    /// compared columns to, at least one.
    Keys(Vec<K>),
    /// The same lookup in the partner's `keyed_scope`.
    Keyed(Box<L>),
    /// Nothing: no question is cheaper than the lookup.
    Nothing,
}

impl<R, K, L> AskedFirst<R, K, L> {
    /// For a partner that isn't a relation of keys: `keys`, where its `scope`
    /// binds a compared column to some, and else the lookup that `keyed` makes
    /// in the scope's `keyed_scope`, where it has one.
    fn of_other(keys: Vec<K>, scope: &RowScope, keyed: impl FnOnce(RowScope) -> L) -> Self {
        if !keys.is_empty() {
            return Self::Keys(keys);
        }
        keyed_scope(scope).map_or(Self::Nothing, |scope| Self::Keyed(Box::new(keyed(scope))))
    }
}

/// A lookup's SQL, made with the lookup.
#[derive(Debug)]
struct LookupSql {
    /// The value bound as it is, its parameter last.
    plain: String,
    /// The value given the joined column's affinity, as the statement's
    /// comparison gives it: only for an expression, which has none.
    typed: Option<String>,
    /// The run's parameters, then the scope's values.
    parameters: Vec<Value>,
}

impl Lookup {
    /// The lookup of `partner`, in its `scope` for a run bound to
    /// `parameters`, which its FROM item and an expression can name.
    fn new(
        partner: &Source,
        value: PartnerValue,
        affinity: Affinity,
        nulls: bool,
        scope: RowScope,
        parameters: &[Value],
    ) -> Self {
        let from = partner.from.clone().expect("an edge's partner reads alone");
        let qualifier = partner.qualifier.clone();
        let first = if partner.gives_keys {
            AskedFirst::Relation(())
        } else {
            // A column's value compares with the keys as the looked-up value
            // equal to it does; an expression's need not.
            let mut keys = Vec::new();
            if let PartnerValue::Column(column) = &value {
                keys_binding(&scope, column, &mut keys);
            }
            AskedFirst::of_other(keys, &scope, |keyed| {
                Self::new(partner, value.clone(), affinity, nulls, keyed, parameters)
            })
        };
        let sql = render(&from, &qualifier, &value, affinity, nulls, &scope, parameters);
        Self { from, qualifier, value, affinity, nulls, scope, sql, first }
    }

    /// Whether a partner row in the scope holds `value`, asking `passes` each
    /// question: first those that join no partner but relations of keys, and
    /// the whole scope only when each of them finds a row.
    pub(crate) fn holds(&self, value: &Value, passes: &mut Passes<'_>) -> rusqlite::Result<bool> {
        // NULL equals nothing, so no join matches it, except one on `IS`.
        if matches!(value, Value::Null) && !self.nulls {
            return Ok(false);
        }
        match &self.first {
            AskedFirst::Keys(keys) => {
                for keys in keys {
                    if !passes(Judging::First(keys, value))? {
                        return Ok(false);
                    }
                }
            }
            AskedFirst::Keyed(keyed) => {
                if !passes(Judging::First(keyed, value))? {
                    return Ok(false);
                }
            }
            AskedFirst::Relation(()) | AskedFirst::Nothing => {}
        }
        passes(Judging::Partner(self, value))
    }

    /// The SQL that looks up `value`, and its parameters with `value` last.
    pub fn sql(&self, value: &Value) -> (&str, Vec<Value>) {
        let sql = &self.sql;
        let typed =
            if carries_affinity(self.affinity, value) { sql.typed.as_deref() } else { None };
        let mut parameters = sql.parameters.clone();
        parameters.push(value.clone());
        (typed.unwrap_or(&sql.plain), parameters)
    }
}

/// Adds to `keys` the lookups in the relations of keys that `scope` binds
/// `column` to, directly or through further partners, in the conditions it
/// joins with AND: a row in `scope` holds a value in `column`
/// only if each of them finds it.
fn keys_binding(scope: &RowScope, column: &str, keys: &mut Vec<Arc<Lookup>>) {
    match scope {
        RowScope::And(left, right) => {
            keys_binding(left, column, keys);
            keys_binding(right, column, keys);
        }
        RowScope::Joined { column: joined, lookup } if joined == column => match &lookup.first {
            AskedFirst::Relation(()) => keys.push(Arc::clone(lookup)),
            AskedFirst::Keys(bound) => keys.extend(bound.iter().cloned()),
            AskedFirst::Keyed(_) | AskedFirst::Nothing => {}
        },
        RowScope::JoinedAll(group) => keys.extend(group.keys_of(column).cloned()),
        _ => {}
    }
}

/// The conditions of `scope` on the rows' own columns, with each column that
/// it binds to a relation of keys held to that relation: a scope every row in
/// `scope` is in, which joins nothing else. `None` when `scope` joins nothing
/// else already, or binds no column so, which leaves no cheaper question to
/// ask.
fn keyed_scope(scope: &RowScope) -> Option<RowScope> {
    let keyed = keyed(scope);
    (joins_more_than_keys(scope) && holds_to_keys(&keyed)).then_some(keyed)
}

/// `scope` with each join replaced by what its column is bound to among the
/// relations of keys, and by every row where to none.
fn keyed(scope: &RowScope) -> RowScope {
    let held = |column: &str, keys: &mut dyn Iterator<Item = &Arc<Lookup>>| {
        keys.fold(RowScope::All, |held, lookup| {
            held.and(RowScope::Joined { column: column.to_owned(), lookup: Arc::clone(lookup) })
        })
    };
    match scope {
        RowScope::And(left, right) => keyed(left).and(keyed(right)),
        RowScope::Or(left, right) => keyed(left).or(keyed(right)),
        RowScope::Joined { column, .. } => {
            let mut keys = Vec::new();
            keys_binding(scope, column, &mut keys);
            held(column, &mut keys.iter())
        }
        RowScope::JoinedAll(group) => group.columns().fold(RowScope::All, |found, column| {
            found.and(held(column, &mut group.keys_of(column)))
        }),
        RowScope::Row(row) if row.lookup().is_some() => RowScope::All,
        RowScope::All
        | RowScope::Compare { .. }
        | RowScope::Null { .. }
        | RowScope::In { .. }
        | RowScope::Row(_) => scope.clone(),
    }
}

/// Whether `scope` joins a partner that isn't a relation of keys.
fn joins_more_than_keys(scope: &RowScope) -> bool {
    match scope {
        RowScope::And(left, right) | RowScope::Or(left, right) => {
            joins_more_than_keys(left) || joins_more_than_keys(right)
        }
        RowScope::Joined { lookup, .. } => !matches!(lookup.first, AskedFirst::Relation(())),
        RowScope::JoinedAll(group) => !matches!(group.first, AskedFirst::Relation(_)),
        RowScope::Row(row) => {
            row.lookup().is_some_and(|lookup| !matches!(lookup.first, AskedFirst::Relation(())))
        }
        RowScope::All | RowScope::Compare { .. } | RowScope::Null { .. } | RowScope::In { .. } => {
            false
        }
    }
}

/// Whether `scope`, as `keyed` gives it, holds a column to a relation.
fn holds_to_keys(scope: &RowScope) -> bool {
    match scope {
        RowScope::And(left, right) | RowScope::Or(left, right) => {
            holds_to_keys(left) || holds_to_keys(right)
        }
        RowScope::Joined { .. } => true,
        _ => false,
    }
}

/// A lookup's SQL: the partner's rows in `scope` holding the looked-up value,
/// compared by `IS` when `nulls`.
fn render(
    from: &str,
    qualifier: &str,
    partner: &PartnerValue,
    affinity: Affinity,
    nulls: bool,
    scope: &RowScope,
    parameters: &[Value],
) -> LookupSql {
    let mut question = QuestionSql::binding(parameters);
    let condition = condition(scope, qualifier, &mut question);
    let from = question.from(from, qualifier);
    let value = question.next();
    let operator = if nulls { "IS" } else { "=" };
    let found = |compared: &str| {
        question.sql(&format!(
            "SELECT 1 FROM {from} WHERE {} {operator} {compared} COLLATE BINARY AND {condition} LIMIT 1",
            partner_value(qualifier, partner)
        ))
    };
    // An expression has no affinity, so SQLite applies the joined
    // column's to its values. A value of that affinity's own type, cast
    // to it, carries the affinity into the lookup's comparison; a cast
    // would change a value of any other type, and no conversion makes
    // such a value equal to the expression's.
    let typed = match partner {
        PartnerValue::Expression(_) => cast_to_affinity(&value, affinity).map(|cast| found(&cast)),
        PartnerValue::Column(_) => None,
    };
    LookupSql { plain: found(&value), typed, parameters: question.values().to_vec() }
}

/// `value`, SQL, cast to `affinity`'s type, which carries the affinity into a
/// comparison with an expression, which has none; `None` for an affinity
/// that converts nothing.
fn cast_to_affinity(value: &str, affinity: Affinity) -> Option<String> {
    match affinity {
        Affinity::Text => Some(format!("CAST({value} AS TEXT)")),
        Affinity::Numeric => Some(format!("CAST({value} AS NUMERIC)")),
        _ => None,
    }
}

/// Whether casting `value` to `affinity`'s type keeps it as it is: a cast would
/// change a value of any other type, and no conversion makes such a value equal
/// to an expression's.
fn carries_affinity(affinity: Affinity, value: &Value) -> bool {
    matches!(
        (affinity, value),
        (Affinity::Text, Value::Text(_)) | (Affinity::Numeric, Value::Integer(_) | Value::Real(_))
    )
}

/// The value a partner's rows give, as SQL over the rows `qualifier` names.
fn partner_value(qualifier: &str, value: &PartnerValue) -> String {
    match value {
        PartnerValue::Column(column) => format!("{qualifier}.{}", crate::sql::identifier(column)),
        PartnerValue::Expression(sql) => format!("({sql})"),
    }
}

/// `scope` as an SQL condition on the rows `qualifier` names, its values
/// bound to the question's next parameters. A join inside it lists its partner's
/// values in a subquery that names only the partner's rows, so no name in
/// it can mean a row around it; a join on `IS` also passes a NULL when some
/// partner row in its scope gives NULL.
fn condition(scope: &RowScope, qualifier: &str, bound: &mut QuestionSql) -> String {
    let parameter = |value: &Value, bound: &mut QuestionSql| bound.bind(value.clone());
    match scope {
        RowScope::All => "1".into(),
        RowScope::Compare { column, value, ordering, inclusive } => {
            let operator = match (ordering, inclusive) {
                (Ordering::Equal, _) => "=",
                (Ordering::Less, false) => "<",
                (Ordering::Less, true) => "<=",
                (Ordering::Greater, false) => ">",
                (Ordering::Greater, true) => ">=",
            };
            format!(
                "{qualifier}.{} {operator} {}",
                crate::sql::identifier(column),
                parameter(value, bound)
            )
        }
        RowScope::Null { column, not } => format!(
            "{qualifier}.{} IS {}NULL",
            crate::sql::identifier(column),
            if *not { "NOT " } else { "" }
        ),
        RowScope::In { values, .. } if values.is_empty() => "0".into(),
        RowScope::In { column, values } => {
            let list: Vec<String> = values.iter().map(|value| parameter(value, bound)).collect();
            format!("{qualifier}.{} IN ({})", crate::sql::identifier(column), list.join(","))
        }
        // Its parameters are numbered as the statement's, which the lookup
        // binds first. A comparison with a value no cast keeps as it is
        // passes every row, as a write's question counts it a match.
        RowScope::Row(row) => row.sql(bound).unwrap_or_else(|| "1".into()),
        RowScope::Joined { column, lookup } => {
            joined(&format!("{qualifier}.{}", crate::sql::identifier(column)), lookup, bound)
        }
        RowScope::JoinedAll(group) => group.listed(qualifier, bound),
        RowScope::And(left, right) => format!(
            "({} AND {})",
            condition(left, qualifier, bound),
            condition(right, qualifier, bound)
        ),
        RowScope::Or(left, right) => format!(
            "({} OR {})",
            condition(left, qualifier, bound),
            condition(right, qualifier, bound)
        ),
    }
}

/// Whether `compared`, SQL over a changed row, equals a value some row of
/// `lookup`'s partner in its scope gives, as SQL of the question `bound`. A join inside it lists its partner's values in a subquery that
/// names only the partner's rows, so no name in it can mean a row around
/// it; a join on `IS` also passes a NULL when some partner row in its scope
/// gives NULL.
pub(crate) fn joined(compared: &str, lookup: &Lookup, bound: &mut QuestionSql) -> String {
    let value = partner_value(&lookup.qualifier, &lookup.value);
    let from = bound.from(&lookup.from, &lookup.qualifier);
    let listed = format!(
        "{compared} IN (SELECT {value} FROM {from} WHERE {})",
        condition(&lookup.scope, &lookup.qualifier, bound)
    );
    if lookup.nulls {
        format!(
            "({listed} OR {compared} IS NULL AND EXISTS (SELECT 1 FROM {from} WHERE {value} IS NULL AND {}))",
            condition(&lookup.scope, &lookup.qualifier, bound)
        )
    } else {
        listed
    }
}

/// One equality of a join to a partner: a column of the joined source, and
/// the value of the partner's rows it equals.
#[derive(Clone, Debug)]
pub(crate) struct GroupItem {
    /// The joined source's column, lowercase.
    pub(crate) member: String,
    /// What the partner's rows give.
    pub(crate) value: PartnerValue,
    /// The joined column's affinity.
    pub(crate) affinity: Affinity,
}

/// A join's equalities to one partner, as one question about a changed row:
/// whether one row of the partner, in the scope the run gave it, holds the
/// values of all the changed row's columns (SPEC.md section 7).
#[derive(Debug)]
pub struct GroupLookup {
    /// The partner FROM item, as sqlive's SQL names it with its qualifier.
    from: String,
    qualifier: String,
    items: Vec<GroupItem>,
    /// The partner's rows in this run.
    scope: RowScope,
    /// The question up to the changed row's values: the partner as the
    /// question reads it, its scope as a condition, and the parameters they
    /// bind, which the values follow.
    partner: String,
    condition: String,
    question: QuestionSql,
    /// Each `ColumnKeys` is a column of the joined source that the group binds
    /// to a relation of keys: to the partner itself, when it is one, or to one
    /// that `scope` binds the partner's column to.
    first: AskedFirst<Vec<ColumnKeys>, ColumnKeys, GroupLookup>,
}

/// A column of a joined source, and the lookup in a relation of keys that the
/// column is bound to.
type ColumnKeys = (String, Arc<Lookup>);

/// What a write asks of SQLite about a changed row of a joined group.
enum GroupQuestion {
    /// The answer, with no question to ask.
    Answered(bool),
    /// The SQL, and the parameters to bind to it.
    Ask(String, Vec<Value>),
}

impl GroupLookup {
    /// The group of the equalities `items` to `source`, in its `scope` for a
    /// run bound to `parameters`.
    pub(crate) fn new(
        source: &Source,
        items: Vec<GroupItem>,
        scope: RowScope,
        parameters: &[Value],
    ) -> Self {
        let from = source.from.clone().expect("an edge's partner reads alone");
        let qualifier = source.qualifier.clone();
        let first = if source.gives_keys {
            let lookup = |item: &GroupItem| {
                let value = item.value.clone();
                let lookup =
                    Lookup::new(source, value, item.affinity, false, scope.clone(), parameters);
                (item.member.clone(), Arc::new(lookup))
            };
            AskedFirst::Relation(items.iter().map(lookup).collect())
        } else {
            let mut keys = Vec::new();
            for item in &items {
                if let PartnerValue::Column(column) = &item.value {
                    let mut bound = Vec::new();
                    keys_binding(&scope, column, &mut bound);
                    keys.extend(bound.into_iter().map(|lookup| (item.member.clone(), lookup)));
                }
            }
            AskedFirst::of_other(keys, &scope, |keyed| {
                Self::new(source, items.clone(), keyed, parameters)
            })
        };
        let mut question = QuestionSql::binding(parameters);
        let condition = condition(&scope, &qualifier, &mut question);
        let partner = question.from(&from, &qualifier);
        Self { from, qualifier, items, scope, partner, condition, question, first }
    }

    /// The lookups in the relations of keys that this group binds the joined
    /// source's `column` to.
    fn keys_of<'a>(&'a self, column: &'a str) -> impl Iterator<Item = &'a Arc<Lookup>> {
        let keys = match &self.first {
            AskedFirst::Relation(keys) | AskedFirst::Keys(keys) => keys.as_slice(),
            AskedFirst::Keyed(_) | AskedFirst::Nothing => &[],
        };
        keys.iter().filter(move |(member, _)| member == column).map(|(_, lookup)| lookup)
    }

    /// Whether one partner row in the scope holds the values `row` holds in
    /// the group's columns, asking `passes` each question, the cheaper ones
    /// first, as `Lookup::holds` does.
    pub(crate) fn matches(
        &self,
        row: &crate::row_scope::RowImage,
        passes: &mut Passes<'_>,
    ) -> rusqlite::Result<bool> {
        let (sql, parameters) = match self.question(row) {
            GroupQuestion::Answered(answer) => return Ok(answer),
            GroupQuestion::Ask(sql, parameters) => (sql, parameters),
        };
        match &self.first {
            AskedFirst::Keys(keys) => {
                for (member, keys) in keys {
                    let value = row.get(member).expect("an asked group holds each of its values");
                    if !passes(Judging::First(keys, value))? {
                        return Ok(false);
                    }
                }
            }
            AskedFirst::Keyed(keyed) => {
                if !keyed.matches(row, passes)? {
                    return Ok(false);
                }
            }
            AskedFirst::Relation(_) | AskedFirst::Nothing => {}
        }
        passes(Judging::Row(&sql, &parameters))
    }

    /// The columns of the joined source the group compares, lowercase.
    pub(crate) fn columns(&self) -> impl Iterator<Item = &String> {
        self.items.iter().map(|item| &item.member)
    }

    /// What a write asks of the row it changed. NULL equals nothing, so a
    /// row with a NULL in a column the group compares passes none. A column
    /// the image doesn't hold passes: the write that made it didn't know this
    /// scope would test it.
    fn question(&self, row: &crate::row_scope::RowImage) -> GroupQuestion {
        let values: Vec<Option<&Value>> =
            self.items.iter().map(|item| row.get(&item.member)).collect();
        if values.iter().any(|value| matches!(value, Some(Value::Null))) {
            return GroupQuestion::Answered(false);
        }
        if values.iter().any(Option::is_none) {
            return GroupQuestion::Answered(true);
        }
        let mut question = self.question.clone();
        let mut compared = Vec::with_capacity(self.items.len());
        for (item, value) in self.items.iter().zip(values.into_iter().flatten()) {
            let placeholder = question.bind(value.clone());
            let value = match &item.value {
                PartnerValue::Expression(_) if carries_affinity(item.affinity, value) => {
                    cast_to_affinity(&placeholder, item.affinity).unwrap_or(placeholder)
                }
                _ => placeholder,
            };
            compared.push(format!(
                "{} = {value} COLLATE BINARY",
                partner_value(&self.qualifier, &item.value)
            ));
        }
        let sql = question.sql(&format!(
            "SELECT 1 FROM {} WHERE {} AND {} LIMIT 1",
            self.partner,
            compared.join(" AND "),
            self.condition
        ));
        GroupQuestion::Ask(sql, question.values().to_vec())
    }

    /// Whether the columns of the row `qualifier` names equal the values of
    /// one row of the partner in its scope, as SQL of the question `bound`: a
    /// row value compared with a subquery that names only the
    /// partner's rows, so no name in it can mean a row around it.
    fn listed(&self, qualifier: &str, bound: &mut QuestionSql) -> String {
        let members: Vec<String> = self
            .items
            .iter()
            .map(|item| format!("{qualifier}.{}", crate::sql::identifier(&item.member)))
            .collect();
        let values: Vec<String> =
            self.items.iter().map(|item| partner_value(&self.qualifier, &item.value)).collect();
        let from = bound.from(&self.from, &self.qualifier);
        format!(
            "({}) IN (SELECT {} FROM {from} WHERE {})",
            members.join(", "),
            values.join(", "),
            condition(&self.scope, &self.qualifier, bound)
        )
    }
}
