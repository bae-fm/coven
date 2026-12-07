//! A walk of the SQL SQLite runs for a statement or one of the app's views:
//! each SELECT, its CTEs, its arms and their FROM items, the views those read,
//! and the queries inside every expression (SPEC.md section 4). The walk
//! resolves each FROM item's name as SQLite does, to the innermost CTE of that
//! name or else to the main schema's table or view, reads each view's SQL once,
//! and notes what each query reads. A `Visit` adds what one use of the walk
//! does at a SELECT, at a core and at a FROM clause.

use std::collections::{BTreeMap, BTreeSet};

use crate::schema_objects::SchemaLookups;
use crate::select_syntax::{parts, window_parts, Part};
use crate::view_trees::{ViewTree, ViewTrees};
use sqlite3_parser::ast::{
    CommonTableExpr, Expr, FromClause, JoinConstraint, OneSelect, QualifiedName, ResultColumn,
    Select, SelectTable, SortedColumn,
};

/// The CTE or view whose SQL the walk is reading, the innermost one.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Within {
    /// A CTE, by its place in the CTEs the walk met.
    Cte(usize),
    /// A view, by its name, lowercase.
    View(String),
}

/// The tables a query reads, in its FROM, in the views it reads and in the
/// queries inside it, and the CTEs it reads, whose own tables count too.
#[derive(Clone, Default)]
pub(crate) struct Reads {
    /// Tables of the main schema, by their stored names.
    pub(crate) tables: BTreeSet<String>,
    /// CTEs, by their places in the CTEs the walk met.
    pub(crate) ctes: BTreeSet<usize>,
    /// Views, by their names, lowercase, whose tables `tables` holds.
    pub(crate) views: BTreeSet<String>,
}

impl Reads {
    fn extend(&mut self, other: Self) {
        self.tables.extend(other.tables);
        self.ctes.extend(other.ctes);
        self.views.extend(other.views);
    }
}

/// What a use of the walk does at each SELECT, core and FROM clause, after
/// the walk has read what it holds, with `scope` where the node is.
pub(crate) trait Visit {
    /// Before the walk reads what `core` holds: a SELECT inside it can name
    /// its FROM items.
    fn enter(&mut self, _scope: &Scope<'_, '_>, _core: &OneSelect<'_>) -> rusqlite::Result<()> {
        Ok(())
    }

    /// After the walk has read what the core it last entered holds.
    fn leave(&mut self) {}

    /// At a name that could be a column, in an expression.
    fn name(&mut self, _expr: &Expr<'_>) {}

    /// At `select`, which reads `reads`: a subquery whose first row an
    /// expression takes when `first_row`.
    fn select(
        &mut self,
        _scope: &Scope<'_, '_>,
        _select: &Select<'_>,
        _first_row: bool,
        _reads: &Reads,
    ) -> rusqlite::Result<()> {
        Ok(())
    }

    /// At `core`, which reads `reads`, sorted by `order_by` when it is its
    /// query's only one.
    fn core(
        &mut self,
        _scope: &Scope<'_, '_>,
        _core: &OneSelect<'_>,
        _order_by: &[SortedColumn<'_>],
        _reads: &Reads,
    ) -> rusqlite::Result<()> {
        Ok(())
    }

    /// At `from`, whose FROM items, joined ones included, are `items`.
    fn from(
        &mut self,
        _scope: &Scope<'_, '_>,
        _from: &FromClause<'_>,
        _items: &[&SelectTable<'_>],
    ) -> rusqlite::Result<()> {
        Ok(())
    }
}

/// A walk that only notes what each query reads.
impl Visit for () {}

/// Where the walk is, and what it has met so far.
pub(crate) struct Scope<'c, 'v> {
    schema: &'c SchemaLookups<'c>,
    /// Where the walk reads each view's syntax.
    views_read: &'c ViewTrees<'v>,
    /// What each view read so far reads, by its name, lowercase, so a view
    /// read twice is read once.
    views: BTreeMap<String, Reads>,
    /// The CTEs where the walk is: each one's name, lowercase, which a FROM
    /// item's name means before any table or view of that name, and its place
    /// in `defined`.
    ctes: Vec<(String, usize)>,
    /// Each CTE the walk has met, in the order it met them. A CTE can name
    /// another defined after it in the same WITH, so the walk reads every
    /// CTE's SELECT before it follows the CTEs a query names.
    defined: Vec<Defined<'v>>,
    /// How many cores hold the place the walk is at.
    depth: usize,
    /// The CTE or view whose SQL the walk is reading now.
    within: Option<Within>,
    /// Why the parser couldn't read a view the walk met.
    unread: Option<String>,
}

/// A CTE the walk met.
struct Defined<'v> {
    /// Its name, lowercase.
    name: String,
    /// What it reads.
    reads: Reads,
    /// Its syntax, where the walk read it.
    declared: Option<Declaration<'v>>,
}

/// A CTE's syntax and where its SQL sits.
struct Declaration<'v> {
    cte: &'v CommonTableExpr<'v>,
    /// The CTEs its SQL can name, those of its own WITH among them, as
    /// `Scope::ctes` holds them.
    visible: Vec<(String, usize)>,
    /// How many cores hold its WITH, whose rows its SQL can name.
    depth: usize,
}

/// What a FROM item's name names in one place of the SQL: the innermost CTE
/// of that name visible there, or else the main schema's table or view.
#[derive(Clone, Copy)]
pub(crate) struct NameScope<'s, 'c, 'v> {
    schema: &'c SchemaLookups<'c>,
    views_read: &'c ViewTrees<'v>,
    defined: &'s [Defined<'v>],
    /// The CTEs visible there, innermost last, as `Scope::ctes` holds them.
    ctes: &'s [(String, usize)],
}

/// A CTE's syntax as a FROM item that names it reads it.
pub(crate) struct CteTree<'s, 'c, 'v> {
    /// The names its WITH gives its columns, when it lists them.
    pub(crate) columns: Option<&'v [sqlite3_parser::ast::IndexedColumn<'v>]>,
    pub(crate) select: &'v Select<'v>,
    /// What a name in its SQL names.
    pub(crate) inside: NameScope<'s, 'c, 'v>,
    /// How many cores hold its WITH, whose rows its SQL can name.
    pub(crate) depth: usize,
}

impl<'s, 'c, 'v> CteTree<'s, 'c, 'v> {
    /// Of `outer`, the FROM items of each core around the place a FROM item
    /// names the CTE, outermost first, those its SQL can name: those of the
    /// cores around its WITH, which hold that place too.
    pub(crate) fn outer<'o, T>(&self, outer: &'o [T]) -> &'o [T] {
        &outer[..self.depth]
    }
}

impl<'s, 'c, 'v> NameScope<'s, 'c, 'v> {
    /// The place of the CTE that `name` names, the innermost of that name.
    pub(crate) fn cte(&self, name: &QualifiedName<'_>) -> Option<usize> {
        if name.db_name.is_some() {
            return None;
        }
        self.ctes.iter().rev().find(|(cte, _)| name.name == cte.as_str()).map(|(_, place)| *place)
    }

    /// The syntax of the CTE at `place`; `None` for one whose SQL the walk
    /// doesn't read (`Walk::name_ctes`).
    pub(crate) fn cte_tree(&self, place: usize) -> Option<CteTree<'s, 'c, 'v>> {
        let declared = self.defined[place].declared.as_ref()?;
        Some(CteTree {
            columns: declared.cte.columns,
            select: declared.cte.select,
            inside: NameScope { ctes: &declared.visible, ..*self },
            depth: declared.depth,
        })
    }

    /// The stored name of the main schema's object that `name` names, when
    /// its type is one of `kinds`, `table` or `view`.
    pub(crate) fn object(&self, name: &QualifiedName<'_>, kinds: &[&str]) -> Option<&'c str> {
        self.main(name).filter(|(_, found)| kinds.contains(found)).map(|(stored, _)| stored)
    }

    /// The stored name and the type, `table`, `view` or `virtual`
    /// (`MainSchema::object`), of the main schema's object that `name` names.
    /// A name of another schema reads no table of the app's, and a CTE's name
    /// none of the schema's objects.
    fn main(&self, name: &QualifiedName<'_>) -> Option<(&'c str, &'static str)> {
        if name.db_name.as_ref().is_some_and(|schema| *schema != "main") {
            return None;
        }
        if self.cte(name).is_some() {
            return None;
        }
        self.schema.object(&name.name)
    }

    /// What a name in the SQL of a view names: no CTE of the statement, as
    /// `Walk::view` reads it.
    pub(crate) fn view(&self) -> Self {
        NameScope { ctes: &[], ..*self }
    }

    /// The syntax of the view `stored`, or the parser's message when it
    /// can't read it (`ViewTrees::tree`).
    pub(crate) fn view_tree(&self, stored: &str) -> rusqlite::Result<Result<ViewTree<'v>, String>> {
        self.views_read.tree(self.schema, stored)
    }
}

impl<'c, 'v> Scope<'c, 'v> {
    /// The CTE or view whose SQL the walk is reading now.
    pub(crate) fn within(&self) -> Option<Within> {
        self.within.clone()
    }

    /// Why the parser couldn't read a view the walk met, if it couldn't.
    pub(crate) fn unread(&self) -> Option<&str> {
        self.unread.as_deref()
    }

    /// What a FROM item's name names where the walk is.
    pub(crate) fn name_scope(&self) -> NameScope<'_, 'c, 'v> {
        NameScope {
            schema: self.schema,
            views_read: self.views_read,
            defined: &self.defined,
            ctes: &self.ctes,
        }
    }

    /// The names, lowercase, of the CTEs and the views the walk met.
    pub(crate) fn names(&self) -> BTreeSet<String> {
        self.defined
            .iter()
            .map(|defined| defined.name.clone())
            .chain(self.views.keys().cloned())
            .collect()
    }

    /// The name, lowercase, of the CTE or view `within`.
    pub(crate) fn name_of<'s>(&'s self, within: &'s Within) -> &'s str {
        match within {
            Within::Cte(place) => &self.defined[*place].name,
            Within::View(name) => name,
        }
    }

    /// The CTEs and views a query that reads `reads` runs: those it reads,
    /// and those each of them reads.
    pub(crate) fn run(&self, reads: &Reads) -> BTreeSet<Within> {
        let mut run = BTreeSet::new();
        let mut waiting: Vec<Within> = reads
            .ctes
            .iter()
            .map(|place| Within::Cte(*place))
            .chain(reads.views.iter().map(|view| Within::View(view.clone())))
            .collect();
        while let Some(within) = waiting.pop() {
            if run.contains(&within) {
                continue;
            }
            let read = match &within {
                Within::Cte(place) => &self.defined[*place].reads,
                Within::View(view) => &self.views[view],
            };
            waiting.extend(read.ctes.iter().map(|place| Within::Cte(*place)));
            waiting.extend(read.views.iter().map(|view| Within::View(view.clone())));
            run.insert(within);
        }
        run
    }

    /// The tables `reads` reads, with those of the CTEs it reads and of the
    /// CTEs those read.
    pub(crate) fn tables(&self, reads: &Reads) -> BTreeSet<String> {
        let mut tables = reads.tables.clone();
        let mut followed = BTreeSet::new();
        let mut waiting: Vec<usize> = reads.ctes.iter().copied().collect();
        while let Some(place) = waiting.pop() {
            if !followed.insert(place) {
                continue;
            }
            let cte = &self.defined[place].reads;
            tables.extend(cte.tables.iter().cloned());
            waiting.extend(cte.ctes.iter().copied());
        }
        tables
    }
}

pub(crate) struct Walk<'c, 'v, V> {
    pub(crate) scope: Scope<'c, 'v>,
    pub(crate) visit: V,
}

impl<'c, 'v, V: Visit> Walk<'c, 'v, V> {
    pub(crate) fn new(schema: &'c SchemaLookups<'c>, views: &'c ViewTrees<'v>, visit: V) -> Self {
        Self {
            scope: Scope {
                schema,
                views_read: views,
                views: BTreeMap::new(),
                ctes: Vec::new(),
                defined: Vec::new(),
                depth: 0,
                within: None,
                unread: None,
            },
            visit,
        }
    }

    /// Make `names` the names of CTEs a FROM item can name, whose SQL the
    /// walk doesn't read: their places.
    pub(crate) fn name_ctes(&mut self, names: impl IntoIterator<Item = String>) -> Vec<usize> {
        let mut places = Vec::new();
        for name in names {
            places.push(self.scope.defined.len());
            self.scope.ctes.push((name.clone(), self.scope.defined.len()));
            self.scope.defined.push(Defined { name, reads: Reads::default(), declared: None });
        }
        places
    }

    /// Make `ctes`, the CTEs of one WITH, names a FROM item can name, then
    /// read the SQL of each, which can name them too: their places.
    pub(crate) fn declare(
        &mut self,
        ctes: impl IntoIterator<Item = &'v CommonTableExpr<'v>>,
    ) -> rusqlite::Result<Vec<usize>> {
        let ctes: Vec<&'v CommonTableExpr<'v>> = ctes.into_iter().collect();
        let places = self.name_ctes(
            ctes.iter().map(|cte| crate::sql::name(cte.tbl_name.0).to_ascii_lowercase()),
        );
        for (cte, place) in ctes.iter().zip(&places) {
            self.scope.defined[*place].declared = Some(Declaration {
                cte,
                visible: self.scope.ctes.clone(),
                depth: self.scope.depth,
            });
        }
        for (cte, place) in ctes.iter().zip(&places) {
            let around = self.scope.within.replace(Within::Cte(*place));
            let reads = self.select(cte.select, false);
            self.scope.within = around;
            self.scope.defined[*place].reads = reads?;
        }
        Ok(places)
    }

    /// Read `select`, a subquery whose first row an expression takes when
    /// `first_row`.
    pub(crate) fn select(
        &mut self,
        select: &'v Select<'v>,
        first_row: bool,
    ) -> rusqlite::Result<Reads> {
        let outer = self.scope.ctes.len();
        self.declare(select.with.iter().flat_map(|with| with.ctes.iter()))?;
        let mut reads = Reads::default();
        // A compound's ORDER BY sorts by its result columns; a single
        // SELECT's can name its core's columns too.
        let order_by = match select.body.compounds {
            None => select.order_by.unwrap_or_default(),
            Some(_) => &[],
        };
        let arms = std::iter::once(&select.body.select)
            .chain(select.body.compounds.iter().flatten().map(|compound| &compound.select));
        for arm in arms {
            reads.extend(self.core(arm, order_by)?);
        }
        for term in select.order_by.iter().flat_map(|terms| terms.iter()) {
            reads.extend(self.expr(&term.expr)?);
        }
        if let Some(limit) = select.limit {
            reads.extend(self.expr(&limit.expr)?);
            if let Some(offset) = &limit.offset {
                reads.extend(self.expr(offset)?);
            }
        }
        self.visit.select(&self.scope, select, first_row, &reads)?;
        self.scope.ctes.truncate(outer);
        Ok(reads)
    }

    /// Read one core, sorted by `order_by` when it is the query's only one.
    fn core(
        &mut self,
        core: &'v OneSelect<'v>,
        order_by: &[SortedColumn<'_>],
    ) -> rusqlite::Result<Reads> {
        let mut reads = Reads::default();
        self.visit.enter(&self.scope, core)?;
        self.scope.depth += 1;
        match core {
            OneSelect::Values(rows) => {
                for expr in rows.iter().flat_map(|row| row.iter()) {
                    reads.extend(self.expr(expr)?);
                }
            }
            OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                having,
                window_clause,
                ..
            } => {
                for column in columns.iter() {
                    if let ResultColumn::Expr(expr, _) = column {
                        reads.extend(self.expr(expr)?);
                    }
                }
                if let Some(from) = from {
                    reads.extend(self.from(from)?);
                }
                for expr in where_clause.iter().copied().chain(having.iter().copied()) {
                    reads.extend(self.expr(expr)?);
                }
                for expr in group_by.iter().flat_map(|exprs| exprs.iter()) {
                    reads.extend(self.expr(expr)?);
                }
                let mut found = Vec::new();
                for definition in window_clause.iter().flat_map(|windows| windows.iter()) {
                    window_parts(&definition.window, &mut found);
                }
                reads.extend(self.parts(&found)?);
            }
        }
        self.scope.depth -= 1;
        self.visit.leave();
        self.visit.core(&self.scope, core, order_by, &reads)?;
        Ok(reads)
    }

    /// Each FROM item, then each join's ON.
    fn from(&mut self, from: &'v FromClause<'v>) -> rusqlite::Result<Reads> {
        let items: Vec<&'v SelectTable<'v>> = from
            .select
            .into_iter()
            .chain(from.joins.iter().flatten().map(|join| &join.table))
            .collect();
        let mut reads = Reads::default();
        for item in &items {
            reads.extend(self.item(item)?);
        }
        for join in from.joins.iter().flatten() {
            if let Some(JoinConstraint::On(expr)) = &join.constraint {
                reads.extend(self.expr(expr)?);
            }
        }
        self.visit.from(&self.scope, from, &items)?;
        Ok(reads)
    }

    fn item(&mut self, item: &'v SelectTable<'v>) -> rusqlite::Result<Reads> {
        match item {
            SelectTable::Table(name, ..) => self.named(name),
            SelectTable::TableCall(_, args, _) => {
                let mut reads = Reads::default();
                for arg in args.iter().flat_map(|args| args.iter()) {
                    reads.extend(self.expr(arg)?);
                }
                Ok(reads)
            }
            SelectTable::Select(select, _) => self.select(select, false),
            SelectTable::Sub(from, _) => self.from(from),
        }
    }

    /// The CTE, table or view `name` names, as a FROM item or as the table
    /// of `x IN table` names it.
    fn named(&mut self, name: &QualifiedName<'_>) -> rusqlite::Result<Reads> {
        let names = self.scope.name_scope();
        if let Some(place) = names.cte(name) {
            return Ok(Reads { ctes: BTreeSet::from([place]), ..Reads::default() });
        }
        match names.main(name) {
            Some((table, "table" | "virtual")) => {
                Ok(Reads { tables: BTreeSet::from([table.to_owned()]), ..Reads::default() })
            }
            Some((view, _)) => self.view(view),
            None => Ok(Reads::default()),
        }
    }

    /// Read the main schema's view `stored`, once.
    pub(crate) fn view(&mut self, stored: &str) -> rusqlite::Result<Reads> {
        let name = stored.to_ascii_lowercase();
        if let Some(reads) = self.scope.views.get(&name) {
            return Ok(reads.clone());
        }
        let schema = self.scope.schema;
        // A view's SELECT names no CTE of the statement.
        let ctes = std::mem::take(&mut self.scope.ctes);
        let around = self.scope.within.replace(Within::View(name.clone()));
        let read = match self.scope.views_read.tree(schema, stored) {
            Ok(Ok(tree)) => self.select(tree.select, false).map(Ok),
            Ok(Err(why)) => Ok(Err(why)),
            Err(error) => Err(error),
        };
        self.scope.within = around;
        self.scope.ctes = ctes;
        match read? {
            Ok(mut reads) => {
                reads.views.insert(name.clone());
                self.scope.views.insert(name, reads.clone());
                Ok(reads)
            }
            Err(why) => {
                self.scope.unread.get_or_insert(why);
                Ok(Reads::default())
            }
        }
    }

    pub(crate) fn expr(&mut self, expr: &'v Expr<'v>) -> rusqlite::Result<Reads> {
        let mut found = Vec::new();
        parts(expr, &mut found);
        self.parts(&found)
    }

    fn parts(&mut self, found: &[Part<'v>]) -> rusqlite::Result<Reads> {
        let mut reads = Reads::default();
        for part in found {
            match part {
                Part::Select(select) => reads.extend(self.select(select, false)?),
                Part::Subquery(select) => reads.extend(self.select(select, true)?),
                Part::Table(name) => reads.extend(self.named(name)?),
                Part::Name(name) => self.visit.name(name),
                Part::Collation | Part::Function(..) | Part::Clock => {}
            }
        }
        Ok(reads)
    }
}
