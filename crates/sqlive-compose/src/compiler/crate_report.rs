//! What the compiler reports of each call it compiled, and the check, over
//! the calls of every crate of a workspace, that each column a fragment
//! declares for SQL alone is named by a statement.

use std::collections::BTreeSet;
use std::fmt;

use super::core;
use super::header::{CallKind, Declared, Header};
use super::lex::{self, Kind, Token};
use super::model::Manifest;
use super::source::Call;
use super::{Cause, CompileError, Location};

/// One `fragment!`, `read!` or `write!` call that compiled.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CompiledCall {
    /// Which macro the call is.
    pub kind: CallKind,
    /// The call's name.
    pub name: String,
    /// The call's Rust path: its crate, its modules and its name, as a
    /// spread names a fragment from another crate.
    pub path: String,
    /// Where the call's macro path is.
    pub location: Location,
    /// The call's SQL as its author wrote it, with its spreads in place.
    pub sql: String,
    /// The SQL of each variant of a read's choice, in the choice's order, with
    /// its spreads in place and the variant's column for each marker: empty
    /// for a call with no choice.
    pub variant_sql: Vec<String>,
    /// The tables and views the call's own SQL reads by name in FROM and
    /// JOIN, lowercase, at any depth, with a schema's prefix dropped. It
    /// leaves out the call's own CTEs, its relations, its table-valued
    /// functions, and what the fragments it spreads read.
    pub reads: BTreeSet<String>,
    /// Each spread the call's own SQL writes, in its order.
    pub spreads: Vec<ReportedSpread>,
    /// The columns the header of a fragment that is not complete declares
    /// for SQL alone, which the workspace's check looks for statements that
    /// name.
    pub sql_alone: Vec<String>,
}

/// A spread that a call's SQL writes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReportedSpread {
    /// The fragment's Rust path from its crate's name.
    pub fragment: String,
    /// The name the SQL gives its rows, lowercase: none for a spread that
    /// stands as a relation's rows.
    pub alias: Option<String>,
    /// Whether it stands as a FROM item. Elsewhere, as a value or as a
    /// relation's rows, the SQL around it takes its columns by position.
    pub in_from: bool,
}

impl CompiledCall {
    /// The report of `call`, whose header is `header` and whose path is
    /// `path`, whose SQL under each variant of its choice is `variant_sql`, and
    /// whose own SQL reads `reads` and writes `spreads`.
    pub(crate) fn of(
        call: &Call,
        header: &Header,
        path: String,
        variant_sql: Vec<String>,
        reads: BTreeSet<String>,
        spreads: Vec<ReportedSpread>,
    ) -> Self {
        let sql_alone = header
            .declarations
            .iter()
            .filter(|_| header.is_fragment() && !header.is_complete())
            .filter(|declaration| declaration.declared == Declared::Sql)
            .map(|declaration| declaration.column.to_ascii_lowercase())
            .collect();
        Self {
            kind: header.kind(),
            name: header.name.clone(),
            path,
            location: call.location.clone(),
            sql: header.sql.clone(),
            variant_sql,
            reads,
            spreads,
            sql_alone,
        }
    }

    /// The call's own SQL as its statements run it, with its spreads in place:
    /// one text for each variant of its choice, or `sql` for a call with none.
    fn statement_sql(&self) -> &[String] {
        if self.variant_sql.is_empty() {
            std::slice::from_ref(&self.sql)
        } else {
            &self.variant_sql
        }
    }
}

/// A fragment's column declared for SQL alone that no statement of the
/// workspace names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadSqlColumn {
    /// The fragment's call.
    pub location: Location,
    /// The fragment's Rust path.
    pub fragment: String,
    /// The column.
    pub column: String,
}

impl fmt::Display for UnreadSqlColumn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: {} declares {} for SQL alone, and no statement names it: remove the column, or give it a field",
            self.location, self.fragment, self.column
        )
    }
}

/// Each column that a fragment of a workspace declares for SQL alone and no
/// statement names (`SPEC.md`, section 2), of the calls that `manifests`,
/// the fragments manifest of every crate of the workspace, carry. A complete
/// fragment's columns are skipped.
///
/// # Errors
///
/// Fails when a manifest is no manifest's JSON.
///
/// A statement names a fragment's column when the fragment's own SQL names
/// it outside the result column that returns it, or when a statement that
/// spreads the fragment names it, qualified by the spread's alias or bare. A
/// read with a choice has a statement for each variant, which names the
/// variant's column where the read writes the choice's marker. A fragment that
/// returns a spread's columns with `alias.*` or `*` returns the column too, and
/// a statement that names it of that fragment names it.
pub fn unread_sql_columns(manifests: &[String]) -> Result<Vec<UnreadSqlColumn>, CompileError> {
    let mut calls = Vec::new();
    for text in manifests {
        let manifest: Manifest = serde_json::from_str(text)
            .map_err(|error| CompileError::Crate { cause: Cause::ManifestRead(error) })?;
        calls.extend(manifest.calls);
    }
    Ok(unread_of(&calls))
}

/// Each column of `calls` that `unread_sql_columns` reports.
fn unread_of(calls: &[CompiledCall]) -> Vec<UnreadSqlColumn> {
    let mut unread = Vec::new();
    for call in calls {
        for column in &call.sql_alone {
            let mut seen = BTreeSet::new();
            if !named(calls, call, column, &mut seen) {
                unread.push(UnreadSqlColumn {
                    location: call.location.clone(),
                    fragment: call.path.clone(),
                    column: column.clone(),
                });
            }
        }
    }
    unread
}

/// Whether a statement names `column` of the fragment `fragment`, which
/// `seen` hasn't asked of yet.
fn named(
    calls: &[CompiledCall],
    fragment: &CompiledCall,
    column: &str,
    seen: &mut BTreeSet<String>,
) -> bool {
    if !seen.insert(fragment.path.clone()) {
        return false;
    }
    if own_sql_names(fragment, column) {
        return true;
    }
    for call in calls {
        for spread in call.spreads.iter().filter(|spread| spread.fragment == fragment.path) {
            // A value or a relation's rows takes every column by position.
            if !spread.in_from {
                return true;
            }
            let alias = spread.alias.as_deref();
            let statement_names = call.statement_sql().iter().any(|sql| {
                let tokens = lex::tokens(sql);
                names_of_spread(sql, &tokens, alias, column)
                    || passed_on_names(sql, &tokens, alias, column)
            });
            if statement_names {
                return true;
            }
            let passes_on = call.kind == CallKind::Fragment
                && selects_all_of(&core::outline(&call.sql, &lex::tokens(&call.sql)), alias);
            if passes_on && named(calls, call, column, seen) {
                return true;
            }
        }
    }
    false
}

/// Whether the fragment's own SQL names `column` outside the result column
/// that returns it.
fn own_sql_names(fragment: &CompiledCall, column: &str) -> bool {
    let sql = &fragment.sql;
    let tokens = lex::tokens(sql);
    let outline = core::outline(sql, &tokens);
    let returns = outline.items.iter().find(|item| match (&item.alias, &item.kind) {
        (Some(alias), _) => alias == column,
        (None, core::ItemKind::Column { name, .. }) => name.eq_ignore_ascii_case(column),
        _ => false,
    });
    let outside = |index: &usize| returns.is_none_or(|item| !item.tokens.contains(index));
    (0..tokens.len()).filter(outside).any(|index| is_name(sql, &tokens[index], column))
}

/// Whether `sql` names `column` of the spread `alias`: `alias.column`, or
/// `column` bare.
fn names_of_spread(sql: &str, tokens: &[Token], alias: Option<&str>, column: &str) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        if !is_name(sql, token, column) {
            return false;
        }
        let dot = index.checked_sub(1).filter(|&before| tokens[before].is_symbol(sql, '.'));
        match dot {
            None => true,
            Some(dot) => {
                let qualifier = dot.checked_sub(1).and_then(|before| tokens[before].name(sql));
                alias.is_some() && qualifier.as_deref() == alias
            }
        }
    })
}

/// Whether `sql` names `column` of the spread `alias` through the CTE or
/// subquery around the spread, when that query selects the spread's columns
/// with `alias.*` or `*`: as a column of what reads the CTE or subquery, or
/// by position, into a CTE's column list or where a spread's argument
/// selects the CTE's rows with `*`.
fn passed_on_names(sql: &str, tokens: &[Token], alias: Option<&str>, column: &str) -> bool {
    let Some(alias) = alias else { return false };
    let Some(at) = spread_at(sql, tokens, alias) else { return false };
    let Some((open, close)) = enclosing_query(sql, tokens, at) else { return false };
    let inner = &sql[tokens[open + 1].range.start..tokens[close].range.start];
    let passes = selects_all_of(&core::outline(inner, &lex::tokens(inner)), Some(alias));
    let name = match passes.then(|| query_name(sql, tokens, open, close)).flatten() {
        None => return false,
        // A column list takes every column by position, as a relation does.
        Some(Passed::InOrder) => return true,
        Some(Passed::Named(name)) => name,
    };
    let mut readers: Vec<String> = core::all_from_items(sql, tokens)
        .into_iter()
        .filter(|item| item.table() == Some(name.as_str()))
        .filter_map(|item| item.qualifier)
        .collect();
    readers.push(name.clone());
    let qualified = tokens.iter().enumerate().any(|(index, token)| {
        is_name(sql, token, column)
            && index >= 2
            && tokens[index - 1].is_symbol(sql, '.')
            && tokens[index - 2].name(sql).is_some_and(|qualifier| readers.contains(&qualifier))
    });
    qualified || argument_selects_all_of(sql, tokens, &name)
}

/// Whether the query of `outline` selects every column of the spread
/// `alias`, with `*` or `alias.*`.
fn selects_all_of(outline: &core::Core, alias: Option<&str>) -> bool {
    outline.items.iter().any(|item| match &item.kind {
        core::ItemKind::Star => true,
        core::ItemKind::QualifiedStar(qualifier) => {
            alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias))
        }
        _ => false,
    })
}

/// The index of the marker of the spread whose alias is `alias`.
fn spread_at(sql: &str, tokens: &[Token], alias: &str) -> Option<usize> {
    (0..tokens.len()).find(|&index| {
        if tokens[index].kind != Kind::Marker {
            return false;
        }
        let mut next = index + 1;
        if tokens.get(next).is_some_and(|token| token.is_symbol(sql, '(')) {
            let close = core::matching(sql, tokens, next)
                .expect("a spread's arguments close in SQL that compiled");
            next = close + 1;
        }
        core::alias_at(sql, tokens, next, tokens.len()).is_some_and(|(found, _)| found == alias)
    })
}

/// The parentheses of the innermost query around the token at `at`, a CTE's
/// or a subquery's, when one is around it.
fn enclosing_query(sql: &str, tokens: &[Token], at: usize) -> Option<(usize, usize)> {
    (0..at).rev().filter(|&open| core::opens_query(sql, tokens, open)).find_map(|open| {
        let close = core::matching(sql, tokens, open)?;
        (close > at).then_some((open, close))
    })
}

/// How the query around a spread passes the spread's columns on.
enum Passed {
    /// Under their own names, as columns of the query's name.
    Named(String),
    /// In order, into a CTE's column list, under the list's names.
    InOrder,
}

/// How the query in the parentheses from `open` to `close` passes its
/// columns on: a CTE's, in any form SQLite takes, or a subquery's by its
/// alias.
fn query_name(sql: &str, tokens: &[Token], open: usize, close: usize) -> Option<Passed> {
    let cte = core::ctes(sql, tokens).into_iter().find(|cte| cte.body.start == open + 1);
    if let Some(cte) = cte {
        return Some(if cte.columns { Passed::InOrder } else { Passed::Named(cte.name) });
    }
    core::alias_at(sql, tokens, close + 1, tokens.len()).map(|(alias, _)| Passed::Named(alias))
}

/// Whether a spread's argument in `sql` selects every column of the CTE
/// `name` with `*`, as a relation's rows that take them in order, such as
/// `chosen: (SELECT * FROM picks)`.
fn argument_selects_all_of(sql: &str, tokens: &[Token], name: &str) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        let opens = tokens.get(index + 1).is_some_and(|open| open.is_symbol(sql, '('));
        if token.kind != Kind::Marker || !opens {
            return false;
        }
        let close = core::matching(sql, tokens, index + 1)
            .expect("a spread's arguments close in SQL that compiled");
        (index + 2..close).filter(|&open| core::opens_query(sql, tokens, open)).any(|open| {
            let Some(end) = core::matching(sql, tokens, open) else { return false };
            let inner = &sql[tokens[open + 1].range.start..tokens[end].range.start];
            let inner_tokens = lex::tokens(inner);
            let outline = core::outline(inner, &inner_tokens);
            let star = outline.items.iter().any(|item| item.kind == core::ItemKind::Star);
            star && outline.from.iter().any(|item| item.table() == Some(name))
        })
    })
}

fn is_name(sql: &str, token: &Token, column: &str) -> bool {
    token.name(sql).is_some_and(|name| name == column)
}

#[cfg(test)]
#[path = "crate_report_tests.rs"]
mod tests;
