//! The columns a FROM subquery, a CTE or one of the app's views returns, and
//! whether equalities with them let it return one row at most.

use std::collections::BTreeSet;

use super::{qualified_name, resolve, Equality, Named, OuterItems, Sorted, Telling};
use crate::comparison::{at_least_as_fine, Traits, BINARY};
use crate::select_syntax::{order_term, parts, OrderTerm, Part};
use crate::sql_walk::{CteTree, NameScope};
use sqlite3_parser::ast::{
    IndexedColumn, JoinConstraint, JoinOperator, JoinType, Name, OneSelect, ResultColumn, Select,
};

/// A column of a subquery: its name, the FROM item's column it passes on when
/// it is one, and its traits.
pub(super) struct Output {
    pub(super) name: Option<String>,
    passes: Option<(usize, String)>,
    pub(super) traits: Traits,
}

impl From<Output> for super::ItemColumn {
    /// The column of a FROM item that reads the SELECT that returns `output`.
    fn from(output: Output) -> Self {
        Self { name: output.name, traits: output.traits }
    }
}

/// `outputs`, a SELECT's columns, under the names `columns` lists for them,
/// as a CREATE VIEW's or a WITH's list names them; `None` when sqlive doesn't
/// know the SELECT's columns, or the list names a number of columns other
/// than the SELECT returns.
fn listed(
    outputs: Option<Vec<Output>>,
    columns: Option<&[IndexedColumn<'_>]>,
) -> Option<Vec<Output>> {
    let mut outputs = outputs?;
    if let Some(columns) = columns {
        let names = crate::sql::column_list_names(columns);
        if names.len() != outputs.len() {
            return None;
        }
        for (output, name) in outputs.iter_mut().zip(names) {
            output.name = Some(name);
        }
    }
    Some(outputs)
}

impl Telling<'_> {
    /// The SELECT of the view `stored`, with the columns it returns under
    /// the names its CREATE VIEW gives them, read in `inside`, what names
    /// name in the view (`NameScope::view`); `None` when the parser can't
    /// read the view or sqlive doesn't know its columns.
    pub(super) fn view_query<'v>(
        &self,
        inside: &NameScope<'_, '_, 'v>,
        stored: &str,
    ) -> rusqlite::Result<Option<(&'v Select<'v>, Vec<Output>)>> {
        let Ok(tree) = inside.view_tree(stored)? else { return Ok(None) };
        // A view's SELECT sees no row around it.
        let outputs = self.outputs(inside, &[], tree.select)?;
        Ok(listed(outputs, tree.columns).map(|outputs| (tree.select, outputs)))
    }

    /// The columns the CTE `tree` returns, under the names its WITH gives
    /// them, where a FROM item inside the cores of `outer` names it; `None`
    /// when sqlive doesn't know its columns.
    pub(super) fn cte_query(
        &self,
        tree: &CteTree<'_, '_, '_>,
        outer: &[OuterItems],
    ) -> rusqlite::Result<Option<Vec<Output>>> {
        let outputs = self.outputs(&tree.inside, tree.outer(outer), tree.select)?;
        Ok(listed(outputs, tree.columns))
    }

    /// The columns the subquery `select` returns, as its first SELECT names
    /// them; `None` when sqlive doesn't know how many a `*` adds, or the
    /// subquery has a WITH of its own, whose names this doesn't resolve.
    pub(super) fn outputs(
        &self,
        scope: &NameScope<'_, '_, '_>,
        outer: &[OuterItems],
        select: &Select<'_>,
    ) -> rusqlite::Result<Option<Vec<Output>>> {
        if select.with.is_some() {
            return Ok(None);
        }
        let OneSelect::Select { columns, from, .. } = &select.body.select else { return Ok(None) };
        let Some(items) = self.items(scope, outer, from.as_ref())? else { return Ok(None) };
        let using = from.iter().flat_map(|from| from.joins.iter().flatten()).any(|join| {
            matches!(join.constraint, Some(JoinConstraint::Using(_)))
                || matches!(
                    join.operator,
                    JoinOperator::TypedJoin(Some(kind)) if kind.contains(JoinType::NATURAL)
                )
        });
        // A compound compares its rows by what its arms give together.
        let compound = select.body.compounds.is_some();
        let mut outputs = Vec::new();
        for column in columns.iter() {
            let starred: Vec<usize> = match column {
                ResultColumn::Expr(expr, given) => {
                    let passes = match resolve(&items, outer, expr) {
                        Named::Own(item, column) => Some((item, column)),
                        Named::Outer(_) | Named::Unfollowed => None,
                    };
                    let name = match given {
                        Some(alias) => Some(crate::sql::alias_name(alias)),
                        None => qualified_name(expr).map(|(_, column)| column),
                    };
                    let traits = self.traits(&items, outer, expr);
                    outputs.push(Output { name, passes, traits });
                    continue;
                }
                // A `*` over a USING or NATURAL join leaves out columns.
                ResultColumn::Star | ResultColumn::TableStar(_) if using => return Ok(None),
                ResultColumn::Star => (0..items.len()).collect(),
                ResultColumn::TableStar(table) => items
                    .iter()
                    .position(|item| {
                        item.qualifier.is_some_and(|named| Name(named) == Name(table.0))
                    })
                    .into_iter()
                    .collect(),
            };
            if starred.is_empty() {
                return Ok(None);
            }
            for place in starred {
                let Some(columns) = &items[place].columns else { return Ok(None) };
                outputs.extend(columns.iter().map(|column| Output {
                    name: column.name.clone(),
                    passes: column.name.clone().map(|name| (place, name)),
                    traits: column.traits.clone(),
                }));
            }
        }
        if compound {
            for output in &mut outputs {
                output.traits = Traits::UNFOLLOWED;
            }
        }
        Ok(Some(outputs))
    }

    /// Whether the subquery or view `select`, whose columns are `outputs`,
    /// returns one row at most for any values, none NULL, of its columns
    /// `fixed` among rows that tie in a sort of its columns `compared`, each
    /// compared by its collation: it is one SELECT
    /// that aggregates with no GROUP BY, or groups by columns that `fixed`
    /// returns, or neither aggregates nor calls a window function, and the
    /// sort of the columns `compared` passes on, with equalities with the
    /// columns `fixed` returns, tells its rows apart.
    pub(super) fn one_row(
        &self,
        scope: &NameScope<'_, '_, '_>,
        outer: &[OuterItems],
        select: &Select<'_>,
        outputs: &[Output],
        fixed: &[(&str, &str)],
        compared: &[(&str, &str)],
    ) -> rusqlite::Result<bool> {
        if select.body.compounds.is_some() {
            return Ok(false);
        }
        let OneSelect::Select { columns, from, where_clause, group_by, having, .. } =
            &select.body.select
        else {
            return Ok(false);
        };
        let mut found = Vec::new();
        for column in columns.iter() {
            if let ResultColumn::Expr(expr, _) = column {
                parts(expr, &mut found);
            }
        }
        for expr in having.iter().copied() {
            parts(expr, &mut found);
        }
        for term in select.order_by.unwrap_or_default() {
            parts(&term.expr, &mut found);
        }
        let windowed = found.iter().any(Part::windowed);
        let aggregated =
            group_by.is_some() || found.iter().any(|part| part.aggregates(self.functions));
        if aggregated && group_by.is_none() && !windowed {
            return Ok(true);
        }
        let Some(mut rows) = self.rows(scope, outer, from.as_ref(), *where_clause, columns)? else {
            return Ok(false);
        };
        // The FROM item's column each fixed column passes on, with the
        // collation the equality compares it by.
        let passed = |&(name, collation): &(&str, &str)| -> Option<((usize, String), String)> {
            let output = outputs.iter().find(|output| output.name.as_deref() == Some(name))?;
            Some((output.passes.clone()?, collation.to_owned()))
        };
        let sorted: Vec<Sorted> = compared
            .iter()
            .filter_map(passed)
            .map(|((item, column), collation)| Sorted { item, column, collation })
            .collect();
        let fixed = fixed.iter().filter_map(passed);
        if let Some(terms) = group_by {
            let fixed: Vec<_> = fixed.collect();
            for term in terms.iter() {
                let (OrderTerm::Position(expr) | OrderTerm::Alias(expr) | OrderTerm::Expr(expr)) =
                    order_term(columns, term)
                else {
                    return Ok(false);
                };
                let Named::Own(item, column) = resolve(&rows.items, outer, expr) else {
                    return Ok(false);
                };
                // A group's key shows one value only where values that
                // compare equal are the same, and then every collation an
                // equality compares it by is as fine as the grouping's.
                if !self.compares_exactly(&rows.items, item, &column)?
                    || !fixed.iter().any(|((place, passed), collation)| {
                        (*place, passed) == (item, &column) && at_least_as_fine(collation, BINARY)
                    })
                {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        if aggregated || windowed {
            return Ok(false);
        }
        for ((item, column), collation) in fixed {
            rows.equalities.push(Equality {
                item,
                column,
                needs: BTreeSet::new(),
                on: None,
                collation,
            });
        }
        self.all_told(scope, outer, &rows, &sorted)
    }
}
