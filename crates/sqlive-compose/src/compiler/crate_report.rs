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
    /// `path`, whose own SQL reads `reads` and writes `spreads`.
    pub(crate) fn of(
        call: &Call,
        header: &Header,
        path: String,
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
            reads,
            spreads,
            sql_alone,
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
/// fragment that returns a spread's columns with `alias.*` or `*` returns the
/// column too, and a statement that names it of that fragment names it.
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
            let tokens = lex::tokens(&call.sql);
            let alias = spread.alias.as_deref();
            if names_of_spread(&call.sql, &tokens, alias, column) {
                return true;
            }
            // A CTE or a subquery that selects the spread's columns with a
            // star passes them on under its own alias, or by position into a
            // relation's rows when a spread's argument selects a star.
            if stars_inside(&call.sql, &tokens, alias)
                && (star_in_argument(&call.sql, &tokens)
                    || tokens.iter().any(|token| is_name(&call.sql, token, column)))
            {
                return true;
            }
            let passes_on = call.kind == CallKind::Fragment
                && core::outline(&call.sql, &tokens).items.iter().any(|item| match &item.kind {
                    core::ItemKind::Star => true,
                    core::ItemKind::QualifiedStar(qualifier) => {
                        spread.alias.as_deref() == Some(qualifier.to_ascii_lowercase().as_str())
                    }
                    _ => false,
                });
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

/// Whether `sql` selects with a star below its own result columns: `alias.*`
/// of the spread `alias` anywhere, or a `*` after a `SELECT` that isn't the
/// statement's first, as in a CTE or a subquery.
fn stars_inside(sql: &str, tokens: &[Token], alias: Option<&str>) -> bool {
    let first_select = tokens.iter().position(|token| token.is_word(sql, "select"));
    tokens.iter().enumerate().any(|(index, token)| {
        if !token.is_symbol(sql, '*') || index == 0 {
            return false;
        }
        let before = &tokens[index - 1];
        if before.is_symbol(sql, '.') {
            let qualifier = index.checked_sub(2).and_then(|at| tokens[at].name(sql));
            return alias.is_some() && qualifier.as_deref() == alias;
        }
        let select = ["select", "distinct", "all"].iter().any(|word| before.is_word(sql, word));
        select && Some(index - 1) != first_select
    })
}

/// Whether a spread's arguments in `sql` select with a star, as a
/// relation's rows such as `(SELECT * FROM picks)`.
fn star_in_argument(sql: &str, tokens: &[Token]) -> bool {
    tokens.iter().enumerate().any(|(index, token)| {
        let opens = tokens.get(index + 1).is_some_and(|open| open.is_symbol(sql, '('));
        if token.kind != Kind::Marker || !opens {
            return false;
        }
        let close = core::matching(sql, tokens, index + 1)
            .expect("a spread's arguments close in SQL that compiled");
        (index + 2..close).any(|at| {
            tokens[at].is_symbol(sql, '*')
                && ["select", "distinct", "all"]
                    .iter()
                    .any(|word| tokens[at - 1].is_word(sql, word))
        })
    })
}

fn is_name(sql: &str, token: &Token, column: &str) -> bool {
    token.name(sql).is_some_and(|name| name == column)
}

#[cfg(test)]
#[path = "crate_report_tests.rs"]
mod tests;
