//! An equality between a column of one of a core's sources, or an expression
//! over a table's own row, and a value of one other source, read as an edge the
//! first takes values by (SPEC.md section 7): from a condition, or from the ON
//! a USING join stands for. `IS` reads the same way, with a NULL matching a
//! NULL. An edge also carries what the other source's terms say of its column
//! to the first.

use crate::from_item::Columns;
use std::sync::Arc;

use crate::footprint::{is_name, FootprintBuilder, PartnerValue};
use crate::scope_row::{item_row_term, RowTerm};
use crate::scope_term::{Affinity, ScopeTerm};
use crate::select_syntax::{parts, strict, Part};
use crate::sql::unparenthesized;
use sqlite3_parser::ast::{Expr, Name};

/// `member`'s column equals a value of `partner`'s rows.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Edge {
    /// The column that takes values from `partner`.
    pub(crate) member: Member,
    pub(crate) partner: usize,
    pub(crate) value: PartnerValue,
    /// Where `partner` sits for the member.
    pub(crate) nesting: Nesting,
    /// Whether the condition is `IS`, which matches a NULL with a NULL.
    pub(crate) nulls: bool,
    /// Whether the footprint builder passed the edge into a derived item's arm from
    /// an edge of the derived item.
    pub(crate) pushed: bool,
}

impl Edge {
    /// Whether `placed` holds the partner, and the derived item the edge
    /// reads through, if any: then the member can take the partner's values.
    pub(crate) fn placed(&self, placed: &[bool]) -> bool {
        placed[self.partner] && self.nesting.through().is_none_or(|through| placed[through])
    }
}

/// Where an edge's partner sits for its member.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Nesting {
    /// An item the condition names, in the member's core or around it.
    Named,
    /// The source of a subquery's value that the member's column is
    /// compared with, in the subquery's core. The member waits for it.
    Subquery,
    /// The source that this derived item, which can't be read alone, passes
    /// the compared column on from unchanged through its one arm
    /// (`derived::passed_source`). The member waits for the source and the
    /// derived item.
    Through(usize),
    /// The partner is an item of a core around the member's, whose value a
    /// derived item of the member's core, a relation of the row around it,
    /// holds in its one row (`derived::passed_around`): the binding's row of
    /// the partner gives the compared value.
    Around,
}

impl Nesting {
    /// Whether the partner sits in a core inside the member's, which the
    /// member waits for.
    pub(crate) fn nested(self) -> bool {
        matches!(self, Self::Subquery | Self::Through(_))
    }

    /// The derived item the edge reads its partner through, if any.
    pub(crate) fn through(self) -> Option<usize> {
        match self {
            Self::Through(derived) => Some(derived),
            Self::Named | Self::Subquery | Self::Around => None,
        }
    }
}

impl FootprintBuilder<'_, '_> {
    /// The member column `member_expr`, written in `core`, names: a bare
    /// column of one of the core's own sources that sqlive narrows by.
    pub(crate) fn member_column(
        &self,
        core: usize,
        member_expr: &Expr<'_>,
    ) -> Option<MemberColumn> {
        if !is_name(member_expr) {
            return None;
        }
        let (item, column) = self.resolve(core, member_expr)?;
        if self.items[item].core != core {
            return None;
        }
        self.narrowed_column(item, column)
    }

    /// `item`'s `column` as a member column, when sqlive narrows by it.
    pub(crate) fn narrowed_column(&self, item: usize, column: String) -> Option<MemberColumn> {
        let found = &self.items[item];
        if found.source.table().is_none() && found.derived.is_none() {
            return None;
        }
        let affinity = found.columns.affinity(&column)?;
        Some(MemberColumn { item, column, affinity })
    }

    /// The member `member_expr`, written in `core`, gives when it is an
    /// expression over the row of one table of the core's own
    /// (`source_of`), that SQLite can evaluate row by row and whose every
    /// name is a column of that table that sqlive compares
    /// (`scope_row::item_row_term`). A write asks SQLite for its value in
    /// each row it changes.
    fn member_expression(&self, core: usize, member_expr: &Expr<'_>) -> Option<Member> {
        let item = self.source_of(core, member_expr)?;
        if self.items[item].core != core {
            return None;
        }
        let mut found = Vec::new();
        parts(member_expr, &mut found);
        let term = item_row_term(self, core, item, member_expr, &found)?;
        let strict = strict(member_expr, self.functions);
        let value = MemberValue::Expression { term, strict };
        Some(Member { item, value, affinity: Affinity::Blob })
    }

    /// The edge `member_expr = other` gives, written in `core` with `other`
    /// first when `first`, when `member_expr` is a member column, if it is a
    /// bare name, or else an expression over one table's row
    /// (`member_expression`), and `other` is
    /// a value of one other source (`partner`); and when SQLite compares
    /// them by BINARY, as sqlive does: the comparison takes the collation of
    /// a COLLATE in either side, else of the first side when that is a
    /// column.
    pub(crate) fn edge(
        &self,
        core: usize,
        member_expr: &Expr<'_>,
        other: &Expr<'_>,
        first: bool,
    ) -> Option<Edge> {
        let member = if is_name(member_expr) {
            self.member_column(core, member_expr)?.into()
        } else {
            self.member_expression(core, member_expr)?
        };
        let partner = self.partner(core, member.item, other)?;
        if is_name(other) {
            let (_, partner_column) = self.resolve(core, other)?;
            return self.column_edge(member, (partner, partner_column), first);
        }
        if first && is_name(stripped(other)) {
            let (_, partner_column) = self.resolve(core, stripped(other))?;
            // A column sqlive gives an affinity compares by BINARY: a
            // table's, or a subquery's that passes such a column on.
            self.items[partner].columns.affinity(&partner_column)?;
        }
        match unparenthesized(other) {
            // A cast or COLLATE gives the expression an affinity or a
            // collation of its own, which SQLite's comparison would use.
            Expr::Cast { .. } | Expr::Collate(..) => None,
            _ if self.items[partner].source.from.is_none() => {
                self.passed_expression_edge(core, member, partner, other)
            }
            _ => self.edge_to(member, partner, PartnerValue::Expression(other.to_string())),
        }
    }

    /// The edge from `member` to the source whose columns the derived item
    /// `derived`, of the member's core, passes on as every column the
    /// expression `other`, written in `core`, names, when sqlive can't read
    /// `derived` alone (`derived::passed_source`): the expression over the
    /// source's own columns. Each row of `derived` is a row of its arm, so
    /// the expression's value in it is the value the rewritten expression
    /// gives for the source's row of a binding of the arm. The expression is
    /// strict, NULL where its columns are, so a binding with no row of the
    /// source or of `derived` gives no value; or no LEFT JOIN adds either,
    /// so every binding a core keeps holds a row of each. The model states
    /// the rule as `Passed.exprEdge` in `crates/sqlive/proofs`.
    fn passed_expression_edge(
        &self,
        core: usize,
        member: Member,
        derived: usize,
        other: &Expr<'_>,
    ) -> Option<Edge> {
        if self.items[derived].core != self.items[member.item].core {
            return None;
        }
        let mut found = Vec::new();
        parts(other, &mut found);
        let mut source = None;
        let mut renamed = Vec::new();
        for part in &found {
            let Part::Name(name) = part else { continue };
            let (item, column) = self.resolve(core, name)?;
            if item != derived {
                return None;
            }
            let (from, passed) = crate::derived::passed_source(self, derived, &column)?;
            if source.is_some_and(|source| source != from) {
                return None;
            }
            source = Some(from);
            let qualifier = crate::sql::identifier(&self.items[from].source.qualifier);
            let passed = crate::sql::identifier(&passed);
            match unparenthesized(name) {
                Expr::Qualified(written, column) => {
                    renamed.push((written.0.as_ptr() as usize, qualifier));
                    renamed.push((column.0.as_ptr() as usize, passed));
                }
                Expr::Id(column) => {
                    renamed.push((column.0.as_ptr() as usize, format!("{qualifier}.{passed}")));
                }
                _ => return None,
            }
        }
        let source = source?;
        if !strict(other, self.functions)
            && !(self.items[derived].always_bound() && self.items[source].always_bound())
        {
            return None;
        }
        let text = crate::select_syntax::text_renamed(other, &renamed);
        Some(Edge {
            member,
            partner: source,
            value: PartnerValue::Expression(text),
            nesting: Nesting::Through(derived),
            nulls: false,
            pushed: false,
        })
    }

    /// The one source other than `member` whose columns `other`, written in
    /// `core`, reads (`source_of`).
    pub(crate) fn partner(&self, core: usize, member: usize, other: &Expr<'_>) -> Option<usize> {
        self.source_of(core, other).filter(|partner| *partner != member)
    }

    /// The one source whose columns `expr`, written in `core`, reads, of
    /// this core or one it sits in, and its parts. `expr` holds no subquery,
    /// no COLLATE, no clock and no function the connection doesn't flag
    /// deterministic: a write evaluates it again, and would get another
    /// answer than the query did. And every binding holds a row of the
    /// source, or `expr` is NULL wherever a column it names is
    /// (`select_syntax::strict`).
    fn source_of(&self, core: usize, expr: &Expr<'_>) -> Option<usize> {
        let mut found = Vec::new();
        parts(expr, &mut found);
        let mut source = None;
        for part in &found {
            let name = match part {
                Part::Name(name) => name,
                Part::Function(..) | Part::Clock => continue,
                Part::Select(_) | Part::Subquery(_) | Part::Table(_) | Part::Collation => {
                    return None
                }
            };
            let (item, _) = self.resolve(core, name)?;
            if source.is_some_and(|source| source != item) {
                return None;
            }
            source = Some(item);
        }
        let source = source?;
        // Over a LEFT JOIN's missing row, an expression that can give a
        // value where the source's columns are NULL gives it in a binding
        // that holds no row of the source: a partner's no lookup finds, and
        // a member's makes the equality true of the NULLs, so it can't make
        // the LEFT JOIN inner (`scope_one_of.rs` reads a column equal to
        // COALESCE).
        let bound = self.items[source].always_bound() || strict(expr, self.functions);
        // A view read whole narrows the tables beside it, so a join on its
        // column does.
        (!self.volatile_by(core, &found, false) && bound).then_some(source)
    }

    /// Whether a lookup that evaluates the expression `found`, written in
    /// `core`, again at a write could get another answer than the query did:
    /// it reads the clock, calls a function the connection doesn't flag
    /// deterministic (an aggregate or a window function takes its rows'
    /// answer), names a column of a derived item that does (any such column
    /// in scope, for a name sqlive can't place), or holds a volatile subquery
    /// (`select_volatile`), or names a column of a view read whole
    /// (`FromItem::column_unjudged`).
    pub(crate) fn volatile(&self, core: usize, found: &[Part<'_>]) -> bool {
        self.volatile_by(core, found, true)
    }

    /// `volatile`, counting the columns of a view read whole when `views`.
    fn volatile_by(&self, core: usize, found: &[Part<'_>], views: bool) -> bool {
        let judged = |item: &crate::from_item::FromItem, column: &str| {
            item.columns.volatile(column) || (views && item.column_unjudged(column))
        };
        found.iter().any(|part| match part {
            Part::Clock => true,
            Part::Function(..) => !part.answers_again(self.functions),
            Part::Name(name) => match self.resolve(core, name) {
                Some((item, column)) => judged(&self.items[item], &column),
                None => self.scope_of(core).any(|scope| {
                    let items = &self.cores[scope].items;
                    items.iter().any(|item| {
                        let item = &self.items[*item];
                        item.columns.any_volatile() || (views && item.is_read_whole())
                    })
                }),
            },
            Part::Select(select) | Part::Subquery(select) => self.select_volatile(select),
            Part::Table(_) | Part::Collation => false,
        })
    }

    /// The edge `member = partner.column` gives, with `partner`'s column
    /// first when `first`: a column first in an equality gives it its
    /// collation, which is BINARY when sqlive gives the column an affinity.
    pub(crate) fn column_edge(
        &self,
        member: Member,
        (partner, partner_column): (usize, String),
        first: bool,
    ) -> Option<Edge> {
        // A relation of the row around it, of the member's core, gives that
        // row's value, as the model's `Edge.throughEdge` reads it.
        if let Some(around) = crate::derived::passed_around(self, partner, &partner_column) {
            if self.items[partner].core != self.items[member.item].core
                || member.item == partner
                || self.items[around.0].core == self.items[partner].core
            {
                return None;
            }
            let edge = self.column_edge(member, around, first)?;
            return (edge.nesting == Nesting::Named)
                .then_some(Edge { nesting: Nesting::Around, ..edge });
        }
        // A USING join reaches here without `source_of`.
        if self.items[partner].columns.volatile(&partner_column) {
            return None;
        }
        let partner_affinity = self.items[partner].columns.affinity(&partner_column);
        if first && partner_affinity.is_none() {
            return None;
        }
        // A derived item of the member's core that can't be read alone gives
        // the values of the source its arm passes the column on from.
        if self.items[partner].source.from.is_none() {
            if self.items[partner].core != self.items[member.item].core {
                return None;
            }
            return self.passed_edge(member, partner, &partner_column);
        }
        let value = self.compared_value(&member, partner, partner_column, partner_affinity)?;
        self.edge_to(member, partner, value)
    }

    /// What `partner`'s column `column`, of `partner_affinity`, gives
    /// `member` to compare with.
    fn compared_value(
        &self,
        member: &Member,
        partner: usize,
        column: String,
        partner_affinity: Option<Affinity>,
    ) -> Option<PartnerValue> {
        Some(match (partner_affinity, &member.value) {
            (Some(partner_affinity), MemberValue::Column(_)) => {
                self.partner_column(member.affinity, partner, column, partner_affinity)?
            }
            // SQLite gives an expression's value the column's affinity, and
            // so does the question that judges a changed row (`scope_row.rs`).
            (Some(_), MemberValue::Expression { .. }) => PartnerValue::Column(column),
            // A column sqlive gives no affinity, as a view's or a
            // function's: a lookup compares it as the statement does, with
            // whatever affinity SQLite gives it.
            (None, _) => PartnerValue::Expression(format!(
                "{}.{}",
                self.items[partner].source.qualifier,
                crate::sql::identifier(&column)
            )),
        })
    }

    /// What `partner`'s column `column`, of affinity `partner_affinity`,
    /// gives a member column of `affinity` to compare with: the column, when
    /// the two share an affinity, and the column as an expression when the
    /// partner's has none (BLOB), as a column declared with no type: SQLite
    /// gives its values the member's affinity, as a lookup gives an
    /// expression's. Columns of two other affinities give nothing: SQLite
    /// converts their values in ways sqlive doesn't follow. The model states
    /// the rule as `columnValue` in `crates/sqlive/proofs`.
    pub(crate) fn partner_column(
        &self,
        affinity: Affinity,
        partner: usize,
        column: String,
        partner_affinity: Affinity,
    ) -> Option<PartnerValue> {
        if partner_affinity == affinity {
            Some(PartnerValue::Column(column))
        } else if partner_affinity == Affinity::Blob {
            Some(PartnerValue::Expression(format!(
                "{}.{}",
                self.items[partner].source.qualifier,
                crate::sql::identifier(&column)
            )))
        } else {
            None
        }
    }

    /// The edge from `member` to `partner`, whose rows give `value`, when
    /// sqlive can read the partner alone. A lookup compares an expression
    /// `value` with the member column's affinity, as SQLite compares a
    /// column with an expression.
    pub(crate) fn edge_to(
        &self,
        member: Member,
        partner: usize,
        value: PartnerValue,
    ) -> Option<Edge> {
        self.items[partner].source.from.as_ref()?;
        Some(Edge { member, partner, value, nesting: Nesting::Named, nulls: false, pushed: false })
    }

    /// The edge from `member` to the source that `derived`'s column `column`
    /// passes on (`derived::passed_source`), through `derived`. A lookup
    /// reads the source in its own scope, as it reads a subquery's source,
    /// and compares as an equality with the source's column would.
    pub(crate) fn passed_edge(&self, member: Member, derived: usize, column: &str) -> Option<Edge> {
        let (source, passed) = crate::derived::passed_source(self, derived, column)?;
        // A source column sqlive gives no affinity gives no edge, as in the
        // model's `Passed.edge`.
        let source_affinity = self.items[source].columns.affinity(&passed)?;
        let value = self.compared_value(&member, source, passed, Some(source_affinity))?;
        Some(Edge {
            member,
            partner: source,
            value,
            nesting: Nesting::Through(derived),
            nulls: false,
            pushed: false,
        })
    }

    /// The edge `member_expr IS other` gives: the equality's, matching a NULL
    /// with a NULL, when no LEFT JOIN adds the partner. A left row no right
    /// row joins holds NULLs in the right side's place with no row a lookup
    /// could find.
    pub(crate) fn is_edge(
        &self,
        core: usize,
        member_expr: &Expr<'_>,
        other: &Expr<'_>,
        first: bool,
    ) -> Option<Edge> {
        let edge = self.edge(core, member_expr, other, first)?;
        // A derived item's NULL says nothing of the source its arm passes
        // the column on from, nor of the row around a relation of that row,
        // which a LEFT JOIN of the relation leaves NULL.
        if matches!(edge.nesting, Nesting::Through(_) | Nesting::Around) {
            return None;
        }
        self.items[edge.partner].always_bound().then_some(Edge { nulls: true, ..edge })
    }

    /// Carry, across each edge between two items of `core` that compares
    /// with a column of the partner, the partner's own term on that column,
    /// and what a derived partner's arms' own terms say of it, to the
    /// member's column. In each row the core keeps, the member's column holds
    /// the partner's column's value, so a term true of one is true of the
    /// other: `f JOIN c ON f.p = c.p WHERE c.p = ?1` narrows `f` as
    /// `f.p = ?1` would, whichever of them goes first. A carried term only
    /// narrows the member's scope, and, through a subquery, CTE or view, the
    /// tables its columns come from (`derived::push_carried`): it carries
    /// nothing further, and leaves the member to take values from the sources
    /// its edges join it to. A LEFT JOIN's right side stays one: the term
    /// holds of each of its rows that joins, and says nothing of its row of
    /// NULLs. An `IS` edge carries no derived partner's arms' terms: a
    /// derived row whose column is NULL says nothing of its arm's sources.
    /// The model states the rule as `Transfer.carry` in
    /// `crates/sqlive/proofs`.
    pub(crate) fn carry_terms(&mut self, core: usize) {
        let mut carried: Vec<(usize, ScopeTerm)> = Vec::new();
        for edge in &self.edges {
            if edge.nesting.nested()
                || self.items[edge.member.item].core != core
                || self.items[edge.partner].core != core
            {
                continue;
            }
            let (PartnerValue::Column(compared), Some(member)) =
                (&edge.value, edge.member.column())
            else {
                continue;
            };
            let rename = |tested: &str| (tested == compared).then(|| member.to_owned());
            let own = self.items[edge.partner]
                .source
                .term
                .as_ref()
                .and_then(|term| term.renamed(&rename, None));
            let pulled = (!edge.nulls)
                .then(|| crate::derived::pulled(self, edge.partner, compared))
                .flatten()
                .and_then(|term| term.renamed(&rename, None));
            carried.extend(own.into_iter().chain(pulled).map(|term| (edge.member.item, term)));
        }
        for (item, term) in carried {
            ScopeTerm::add_to(&mut self.items[item].source.carried, term);
        }
    }

    /// The leftmost item of `core` before `right` that has a column named
    /// `column`, and that column, which SQLite compares `right`'s with;
    /// `None` when an item before it may have the column under a name sqlive
    /// doesn't know.
    pub(crate) fn using_left(
        &self,
        core: usize,
        right: usize,
        column: &str,
    ) -> Option<(usize, String)> {
        for &item in &self.cores[core].items {
            if item == right {
                break;
            }
            let columns = &self.items[item].columns;
            if matches!(columns, Columns::Unknown { .. }) {
                return None;
            }
            if let Some(found) = columns.named(&Name(column)) {
                return Some((item, found));
            }
            if !columns.complete() {
                return None;
            }
        }
        None
    }
}

/// What sqlive narrows one of a core's sources by: a table's or a derived
/// item's column that sqlive gives an affinity, or an expression over a
/// table's own columns.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Member {
    pub(crate) item: usize,
    pub(crate) value: MemberValue,
    /// The affinity a lookup gives a value it compares with the member's:
    /// its column's, or BLOB, which converts nothing, for an expression,
    /// whose comparison the question that judges a row leaves to SQLite.
    pub(crate) affinity: Affinity,
}

/// A member that is one of its source's columns: a table's or a derived
/// item's column that sqlive gives an affinity.
#[derive(Clone)]
pub(crate) struct MemberColumn {
    pub(crate) item: usize,
    pub(crate) column: String,
    pub(crate) affinity: Affinity,
}

impl From<MemberColumn> for Member {
    fn from(MemberColumn { item, column, affinity }: MemberColumn) -> Self {
        Self { item, value: MemberValue::Column(column), affinity }
    }
}

/// What an edge compares of its member's rows.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum MemberValue {
    /// One of its columns, lowercase.
    Column(String),
    /// An expression over a source's own columns, whose value in a changed
    /// row a write asks SQLite for (`scope_row.rs`), and whether it is NULL
    /// wherever those columns are.
    Expression { term: Arc<RowTerm>, strict: bool },
}

impl MemberValue {
    /// This value over the rows the statement names `rows`, of a source whose
    /// column `column` gives for each column the value reads holds the same
    /// value, or `None` when it gives none for one of them.
    pub(crate) fn over(&self, rows: &str, column: &dyn Fn(&str) -> Option<String>) -> Option<Self> {
        Some(match self {
            Self::Column(read) => Self::Column(column(read)?),
            Self::Expression { term, strict } => {
                Self::Expression { term: term.over(rows, column)?, strict: *strict }
            }
        })
    }
}

impl Member {
    /// The member's column, unless it is an expression.
    pub(crate) fn column(&self) -> Option<&str> {
        match &self.value {
            MemberValue::Column(column) => Some(column),
            MemberValue::Expression { .. } => None,
        }
    }

    /// The columns of its item that its value reads.
    pub(crate) fn columns(&self) -> impl Iterator<Item = &str> {
        let (column, term) = match &self.value {
            MemberValue::Column(column) => (Some(column.as_str()), None),
            MemberValue::Expression { term, .. } => (None, Some(term)),
        };
        let read = term.into_iter().flat_map(|term| term.columns.iter());
        column.into_iter().chain(read.map(|read| read.column.as_str()))
    }

    /// This member of the item `item`, whose rows the statement names `rows`
    /// and whose column `column` gives for each of the columns it reads holds
    /// the same value in each row, or `None` when it gives none for one. An
    /// expression that can give a value where those columns are NULL passes
    /// to no item that can be missing (`FootprintBuilder::source_of`).
    pub(crate) fn over(
        &self,
        item: usize,
        rows: &str,
        missing: bool,
        column: &dyn Fn(&str) -> Option<String>,
    ) -> Option<Self> {
        if missing && matches!(self.value, MemberValue::Expression { strict: false, .. }) {
            return None;
        }
        let value = self.value.over(rows, column)?;
        Some(Self { item, value, affinity: self.affinity })
    }
}

/// `expr` without the `+` and CAST SQLite still reads as the column under
/// them, when it chooses a comparison's collation.
fn stripped<'a>(expr: &'a Expr<'a>) -> &'a Expr<'a> {
    match unparenthesized(expr) {
        Expr::Unary(sqlite3_parser::ast::UnaryOperator::Positive, expr)
        | Expr::Cast { expr, .. } => stripped(expr),
        expr => expr,
    }
}
