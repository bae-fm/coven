//! Whether a scalar subquery that is a whole result column of a SELECT core
//! finds a row: its own SELECT holds a row of a table row around it
//! (sqlive-compose's `SPEC.md`, section 8). Such a subquery gives what its
//! SELECT gives its one column, where any other can give NULL for no row.
//!
//! The rows around the subquery are those of each FROM item of the core that
//! reads a schema table and that the core never pads: the item's own row,
//! and its parent through each foreign key that SQLite checks at each
//! statement, whose child columns hold no NULL and whose each pair of
//! columns has one declared type and one collation. sqlive keeps foreign
//! keys on, and coven keeps them holding by each commit.
//!
//! A query holds such a row when it can't leave it out: its FROM items read
//! the row's table, or queries that hold the row, views among them, and each term of its WHERE
//! and of its joins is an equality between two columns that equal the same
//! column of the item around, one that holds no NULL.

use sqlite3_parser::ast::{
    Distinctness, Expr, JoinConstraint, JoinOperator, JoinType, Name, OneSelect, Operator,
    ResultColumn, Select, SelectTable,
};

use super::{column_name, qualifier, Analysis};
use crate::derived::Ctes;
use crate::schema_objects::DeclaredForeignKey;
use crate::schema_probe::{schema_column, table_column_never_null};
use crate::select_syntax::{aggregate_owners, conjuncts};
use crate::sql::unparenthesized;

/// A FROM item of a core that reads a schema table and that the core never
/// pads.
pub(super) struct Around {
    /// The name that qualifies its columns, lowercase.
    pub(super) qualifier: String,
    /// The table it reads, as the schema stores its name.
    pub(super) table: String,
}

/// A row that the item around a subquery says exists: the item's own row,
/// or its parent through a foreign key.
struct RowAround {
    /// The table that holds the row, lowercase.
    table: String,
    /// Each column of the row, lowercase, that equals a column of the item
    /// around, with that column.
    known: Vec<(String, String)>,
}

/// One row the rules know a query holds.
#[derive(Clone, PartialEq, Eq)]
struct Held {
    /// The query's columns, in order: each by its name, lowercase, when it
    /// has one, with the column of the item around that it equals, when it
    /// equals one.
    columns: Vec<(Option<String>, Option<String>)>,
}

impl Held {
    fn column(&self, name: &str) -> Option<&(Option<String>, Option<String>)> {
        self.columns.iter().find(|(column, _)| column.as_deref() == Some(name))
    }
}

/// What the walk of one subquery knows of the item around it.
struct Walk<'w> {
    around: &'w Around,
    /// The columns of the item around, lowercase.
    columns: Vec<String>,
    /// Those of `columns` that hold no NULL.
    never_null: Vec<String>,
    rows: Vec<RowAround>,
    /// The number of the first CTE declared inside the subquery: the SQL of
    /// an earlier one can't name the item around.
    first_inside: usize,
}

/// Where a SELECT the walk reads sits.
#[derive(Clone)]
struct Scope {
    /// The qualifiers of the FROM items of each query between the SELECT and
    /// the core around the subquery, lowercase.
    between: Vec<String>,
    /// Whether the SELECT's SQL can name the item around at all.
    sees_around: bool,
}

/// What a column name in a SELECT the walk reads equals.
enum Named {
    /// A column of one of the SELECT's FROM items: the item's place and the
    /// column's name, lowercase.
    Local(usize, String),
    /// A column of the item around, lowercase.
    Around(String),
    /// Anything else.
    Other,
}

/// What a FROM item of a SELECT the walk reads holds.
struct HeldItem {
    qualifier: Option<String>,
    rows: Vec<Held>,
}

impl Analysis<'_> {
    /// Whether the scalar subquery `select`, a whole result column of a core
    /// whose items `around` read schema tables and are never padded, finds a
    /// row, where its SQL can name `ctes`.
    pub(super) fn finds<'a>(
        &self,
        select: &'a Select<'a>,
        around: &[Around],
        ctes: &Ctes<'a>,
    ) -> rusqlite::Result<bool> {
        for item in around {
            let Some(walk) = self.walk(item, self.numbered.get())? else { continue };
            let scope = Scope { between: Vec::new(), sees_around: true };
            if !self.held(select, ctes, &walk, &scope)?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What the walk of a subquery knows of `around`, or `None` when the
    /// schema can't say.
    fn walk<'w>(
        &self,
        around: &'w Around,
        first_inside: usize,
    ) -> rusqlite::Result<Option<Walk<'w>>> {
        let table = &around.table;
        let columns: Vec<String> = self
            .schema
            .columns(table)?
            .iter()
            .map(|column| column.name.to_ascii_lowercase())
            .collect();
        let mut never_null = Vec::new();
        for column in &columns {
            if table_column_never_null(self.connection, table, column)? {
                never_null.push(column.clone());
            }
        }
        let own = RowAround {
            table: table.to_ascii_lowercase(),
            known: columns.iter().map(|column| (column.clone(), column.clone())).collect(),
        };
        let mut rows = vec![own];
        let keys = match self.schema.foreign_keys(table)? {
            Ok(keys) => keys,
            Err(why) => {
                tracing::debug!(table, %why, "the parser can't read a table's foreign keys");
                return Ok(None);
            }
        };
        for key in keys {
            if let Some(parent) = self.parent(table, &key, &never_null)? {
                rows.push(parent);
            }
        }
        Ok(Some(Walk { around, columns, never_null, rows, first_inside }))
    }

    /// The parent row of a row of `table` through `key`, when the key proves
    /// it exists: SQLite checks it at each statement, each child column holds
    /// no NULL, and each child column has its parent column's declared type
    /// and collation.
    fn parent(
        &self,
        table: &str,
        key: &DeclaredForeignKey,
        never_null: &[String],
    ) -> rusqlite::Result<Option<RowAround>> {
        if key.deferred || !key.columns.iter().all(|column| never_null.contains(column)) {
            return Ok(None);
        }
        let Some((parent, "table")) = self.schema.object(&Name(&key.parent)) else {
            return Ok(None);
        };
        if self.schema.is_host_table(parent) {
            return Ok(None);
        }
        let parent_columns = match &key.parent_columns {
            Some(columns) => columns.clone(),
            None => self.primary_key(parent)?,
        };
        if parent_columns.len() != key.columns.len() {
            return Ok(None);
        }
        // SQLite accepts a key that names a parent column the parent lacks,
        // and refuses only a write that the key checks.
        let declared = self.schema.columns(parent)?;
        let lacks =
            |name: &String| !declared.iter().any(|column| column.name.eq_ignore_ascii_case(name));
        if parent_columns.iter().any(lacks) {
            return Ok(None);
        }
        for (child, referenced) in key.columns.iter().zip(&parent_columns) {
            let (Some(child), Some(referenced)) = (
                schema_column(self.connection, table, child)?,
                schema_column(self.connection, parent, referenced)?,
            ) else {
                return Ok(None);
            };
            let same = |one: &Option<String>, other: &Option<String>| match (one, other) {
                (Some(one), Some(other)) => one.eq_ignore_ascii_case(other),
                (None, None) => true,
                _ => false,
            };
            if !same(&child.declared_type, &referenced.declared_type)
                || !same(&child.collation, &referenced.collation)
            {
                return Ok(None);
            }
        }
        Ok(Some(RowAround {
            table: parent.to_ascii_lowercase(),
            known: parent_columns.into_iter().zip(key.columns.iter().cloned()).collect(),
        }))
    }

    /// The primary key columns of `table`, lowercase, in key order.
    fn primary_key(&self, table: &str) -> rusqlite::Result<Vec<String>> {
        self.connection
            .prepare_cached(
                "SELECT lower(name) FROM pragma_table_info(?1,'main') WHERE pk > 0 ORDER BY pk",
            )?
            .query_map([table], |row| row.get(0))?
            .collect()
    }

    /// The rows the rules know `select` holds.
    fn held<'a>(
        &self,
        select: &'a Select<'a>,
        ctes: &Ctes<'a>,
        walk: &Walk<'_>,
        scope: &Scope,
    ) -> rusqlite::Result<Vec<Held>> {
        let with;
        let ctes = match &select.with {
            Some(declared) => {
                let mut numbered = self.numbered.get();
                with = ctes.with(declared, false, &mut numbered);
                self.numbered.set(numbered);
                &with
            }
            None => ctes,
        };
        if select.body.compounds.is_some() || select.limit.is_some() {
            return Ok(Vec::new());
        }
        let OneSelect::Select {
            distinctness,
            columns,
            from: Some(from),
            where_clause,
            group_by: None,
            having: None,
            ..
        } = &select.body.select
        else {
            return Ok(Vec::new());
        };
        if *distinctness == Some(Distinctness::Distinct) {
            return Ok(Vec::new());
        }
        let owners =
            aggregate_owners(columns, Some(from), &mut Vec::new(), self.functions, &mut Vec::new());
        if owners.iter().any(Option::is_none) {
            return Ok(Vec::new());
        }
        let tables = std::iter::once((from.select, None))
            .chain(from.joins.iter().flatten().map(|join| (Some(&join.table), Some(join))));
        let mut items = Vec::new();
        let mut terms = Vec::new();
        for (table, join) in tables {
            let Some(table) = table else { return Ok(Vec::new()) };
            if let Some(join) = join {
                let kind = match join.operator {
                    JoinOperator::Comma | JoinOperator::TypedJoin(None) => JoinType::empty(),
                    JoinOperator::TypedJoin(Some(kind)) => kind,
                };
                if !(kind.is_empty() || kind == JoinType::INNER) {
                    return Ok(Vec::new());
                }
                match &join.constraint {
                    None => {}
                    Some(JoinConstraint::On(on)) => conjuncts(on, &mut terms),
                    Some(JoinConstraint::Using(_)) => return Ok(Vec::new()),
                }
            }
            items.push(table);
        }
        if let Some(predicate) = where_clause {
            conjuncts(predicate, &mut terms);
        }
        let qualifiers: Vec<Option<String>> = items.iter().map(|table| qualifier(table)).collect();
        let mut inner = scope.clone();
        inner.between.extend(qualifiers.iter().flatten().cloned());
        let mut held = Vec::new();
        for (table, qualifier) in items.into_iter().zip(qualifiers) {
            let rows = self.held_item(table, ctes, walk, &inner)?;
            if rows.is_empty() {
                return Ok(Vec::new());
            }
            held.push(HeldItem { qualifier, rows });
        }
        let mut found: Vec<Held> = Vec::new();
        let mut chosen = vec![0; held.len()];
        loop {
            let rows: Vec<&Held> =
                chosen.iter().zip(&held).map(|(&at, item)| &item.rows[at]).collect();
            let kept = terms.iter().all(|term| true_term(term, &held, &rows, walk, scope));
            if kept {
                if let Some(row) = result_row(columns, &held, &rows, walk, scope) {
                    if !found.contains(&row) {
                        found.push(row);
                    }
                }
            }
            // The next combination, the last item's row counting fastest.
            let mut at = held.len();
            loop {
                if at == 0 {
                    return Ok(found);
                }
                at -= 1;
                chosen[at] += 1;
                if chosen[at] < held[at].rows.len() {
                    break;
                }
                chosen[at] = 0;
            }
        }
    }

    /// The rows the rules know the view `stored` holds: those its SELECT
    /// holds, under its column list where it has one. A view's SQL names no
    /// row around the subquery.
    fn held_view(&self, stored: &str, walk: &Walk<'_>) -> rusqlite::Result<Vec<Held>> {
        let scope = Scope { between: Vec::new(), sees_around: false };
        let read = self.schema.read_view(stored, |names, select| {
            let names = names.map(crate::sql::column_list_names);
            let rows = self.held(select, &Ctes::default(), walk, &scope)?;
            Ok(rows.into_iter().map(|row| renamed(row, names.as_deref())).collect())
        })?;
        Ok(read.unwrap_or_else(|why| {
            tracing::debug!(view = stored, %why, "the parser can't read a view's rows");
            Vec::new()
        }))
    }

    /// The rows the rules know the FROM item `table` holds.
    fn held_item<'a>(
        &self,
        table: &'a SelectTable<'a>,
        ctes: &Ctes<'a>,
        walk: &Walk<'_>,
        scope: &Scope,
    ) -> rusqlite::Result<Vec<Held>> {
        match table {
            SelectTable::Table(name, _, _) => {
                if name.db_name.as_ref().is_some_and(|database| *database != "main") {
                    return Ok(Vec::new());
                }
                let cte = name.db_name.is_none().then(|| ctes.named(&name.name)).flatten();
                if let Some(declared) = cte {
                    let Some(inner) = ctes.reading(&declared) else { return Ok(Vec::new()) };
                    // A CTE declared outside the subquery is outside the
                    // core around it too.
                    let scope = if declared.number < walk.first_inside {
                        Scope { between: Vec::new(), sees_around: false }
                    } else {
                        scope.clone()
                    };
                    let rows = self.held(declared.cte.select, &inner, walk, &scope)?;
                    let names = declared.cte.columns.map(crate::sql::column_list_names);
                    return Ok(rows
                        .into_iter()
                        .map(|row| renamed(row, names.as_deref()))
                        .collect());
                }
                if let Some((stored, "view")) = self.schema.object(&name.name) {
                    return self.held_view(stored, walk);
                }
                let Some((stored, "table")) = self.schema.object(&name.name) else {
                    return Ok(Vec::new());
                };
                if self.schema.is_host_table(stored) {
                    return Ok(Vec::new());
                }
                let columns: Vec<String> = self
                    .schema
                    .columns(stored)?
                    .iter()
                    .map(|column| column.name.to_ascii_lowercase())
                    .collect();
                let table = stored.to_ascii_lowercase();
                let rows = walk.rows.iter().filter(|row| row.table == table);
                Ok(rows
                    .map(|row| Held {
                        columns: columns
                            .iter()
                            .map(|column| {
                                let known = row.known.iter().find(|(own, _)| own == column);
                                (Some(column.clone()), known.map(|(_, around)| around.clone()))
                            })
                            .collect(),
                    })
                    .collect())
            }
            SelectTable::Select(select, _) => self.held(select, ctes, walk, scope),
            SelectTable::TableCall(..) | SelectTable::Sub(..) => Ok(Vec::new()),
        }
    }
}

/// `row` under the names of a CTE's column list, when it has one.
fn renamed(mut row: Held, names: Option<&[String]>) -> Held {
    for (column, name) in row.columns.iter_mut().zip(names.into_iter().flatten()) {
        column.0 = Some(name.clone());
    }
    row
}

/// What the column name `expr` equals, in a SELECT whose FROM items are
/// `held`, with `rows` the row chosen of each.
fn named(
    expr: &Expr<'_>,
    held: &[HeldItem],
    rows: &[&Held],
    walk: &Walk<'_>,
    scope: &Scope,
) -> Named {
    if matches!(unparenthesized(expr), Expr::DoublyQualified(..)) {
        return Named::Other;
    }
    let Some((qualifier, name)) = column_name(expr) else { return Named::Other };
    let local: Vec<usize> = (0..held.len())
        .filter(|&at| match qualifier {
            Some(qualifier) => {
                held[at].qualifier.as_deref().is_some_and(|item| *qualifier == Name(item))
            }
            None => rows[at].column(&name).is_some(),
        })
        .collect();
    match (qualifier, &local[..]) {
        (_, [at]) => Named::Local(*at, name),
        (_, [_, _, ..]) => Named::Other,
        // A bare name never names the item around.
        (None, []) => Named::Other,
        (Some(qualifier), []) => {
            let shadowed = scope.between.iter().any(|between| *qualifier == Name(between));
            let around = *qualifier == Name(&walk.around.qualifier);
            if scope.sees_around && !shadowed && around && walk.columns.contains(&name) {
                Named::Around(name)
            } else {
                Named::Other
            }
        }
    }
}

/// The column of the item around that `expr` equals in the chosen `rows`.
fn known(
    expr: &Expr<'_>,
    held: &[HeldItem],
    rows: &[&Held],
    walk: &Walk<'_>,
    scope: &Scope,
) -> Option<String> {
    match named(expr, held, rows, walk, scope) {
        Named::Local(at, name) => rows[at].column(&name)?.1.clone(),
        Named::Around(name) => Some(name),
        Named::Other => None,
    }
}

/// Whether `term` is true in the chosen `rows`: it is `x = y`, where `x` and
/// `y` each equal the same column of the item around, one that holds no
/// NULL.
fn true_term(
    term: &Expr<'_>,
    held: &[HeldItem],
    rows: &[&Held],
    walk: &Walk<'_>,
    scope: &Scope,
) -> bool {
    let Expr::Binary(left, Operator::Equals, right) = unparenthesized(term) else {
        return false;
    };
    let (Some(left), Some(right)) =
        (known(left, held, rows, walk, scope), known(right, held, rows, walk, scope))
    else {
        return false;
    };
    left == right && walk.never_null.contains(&left)
}

/// The row a SELECT whose result columns are `results` holds, of the chosen
/// `rows` of its FROM items `held`, or `None` when a `table.*` names no item.
fn result_row(
    results: &[ResultColumn<'_>],
    held: &[HeldItem],
    rows: &[&Held],
    walk: &Walk<'_>,
    scope: &Scope,
) -> Option<Held> {
    let mut columns = Vec::new();
    for result in results {
        match result {
            ResultColumn::Expr(expr, alias) => {
                let passed = match named(expr, held, rows, walk, scope) {
                    Named::Local(at, name) => rows[at].column(&name).cloned(),
                    Named::Around(_) | Named::Other => None,
                };
                let name = match alias {
                    Some(alias) => Some(crate::sql::alias_name(alias)),
                    None => passed.as_ref().and_then(|(name, _)| name.clone()),
                };
                columns.push((name, passed.and_then(|(_, known)| known)));
            }
            ResultColumn::Star => {
                columns.extend(rows.iter().flat_map(|row| row.columns.iter().cloned()));
            }
            ResultColumn::TableStar(qualifier) => {
                let at = held.iter().position(|item| {
                    item.qualifier.as_deref().is_some_and(|name| *qualifier == Name(name))
                })?;
                columns.extend(rows[at].columns.iter().cloned());
            }
        }
    }
    Some(Held { columns })
}
