//! The check for an app's tests (§9.4): each fill's SQL gives the rows that
//! its triggers left.
#![cfg(any(test, feature = "test-utils"))]

use super::{index_of, run, Index};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::{DbError, Fill};
use sqlive::sql::{identifier, tokens, Token};
use std::collections::BTreeMap;

/// Why the check of the app's fills failed.
#[derive(Debug, thiserror::Error)]
pub enum FillCheckError {
    /// A fill's SQL gives other rows in one of its tables than the triggers
    /// left there.
    #[error("fill {fill:?} gives other rows in {table} than its triggers left")]
    Differs {
        /// The fill's name.
        fill: &'static str,
        /// The table whose rows differ.
        table: &'static str,
    },
    /// The store couldn't run the check, a fill's SQL failing among the
    /// reasons.
    #[error(transparent)]
    Database(#[from] DbError),
}

impl sqlive::panic_as_error::CarriesBug for FillCheckError {
    fn bug(&self) -> Option<&sqlive::panic_as_error::Bug> {
        match self {
            Self::Database(error) => error.bug(),
            Self::Differs { .. } => None,
        }
    }
}

/// Run each fill's SQL as a load does, without the fill's triggers, and
/// compare what it leaves in the fill's tables with what was there, which the
/// triggers kept. Nothing is kept of the check.
pub fn compare(db: &StoreSql, fills: &[Fill]) -> Result<(), FillCheckError> {
    let differs = db.discarded_transaction(|db| {
        // As in a load, so that a fill can empty a table that a key refers to.
        // A fill that leaves its tables as they were leaves their keys sound.
        db.batch("PRAGMA defer_foreign_keys=ON")?;
        for fill in fills {
            let read = |db: &StoreSql| {
                fill.tables
                    .iter()
                    .map(|table| contents(db, fill, table))
                    .collect::<Result<Vec<_>, _>>()
            };
            let kept = read(db)?;
            db.without_triggers(fill.triggers, |db| run(db, fill))?;
            let filled = read(db)?;
            let differs =
                fill.tables.iter().zip(kept.iter().zip(&filled)).find(|(_, (a, b))| a != b);
            if let Some((table, _)) = differs {
                return Ok::<_, DbError>(Some(FillCheckError::Differs { fill: fill.name, table }));
            }
        }
        Ok(None)
    })?;
    differs.map_or(Ok(()), Err)
}

/// Whether a trigger of `fill` states the rowid of a row that it inserts into
/// `table`. SQLite chooses the rowid of a row that its trigger states none
/// for.
fn states_rowid(db: &StoreSql, fill: &Fill, table: &str) -> Result<bool, DbError> {
    let is = |token: &Token, name: &str| match token {
        Token::Word(word) | Token::Quoted(word) | Token::String(word) => {
            word.eq_ignore_ascii_case(name)
        }
        Token::Symbol(_) => false,
    };
    for trigger in fill.triggers {
        let sql: String = db.query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND name=?1 COLLATE NOCASE",
            [trigger],
            |r| r.get(0),
        )?;
        let tokens = tokens(&sql)?;
        // `INTO table (columns)`, with an alias before the list or without.
        let states = (0..tokens.len()).filter(|&at| tokens[at].word("into")).any(|at| {
            let [name, rest @ ..] = &tokens[at + 1..] else {
                return false;
            };
            let rest = match rest {
                [alias, _, rest @ ..] if alias.word("as") => rest,
                rest => rest,
            };
            let [Token::Symbol('('), columns @ ..] = rest else {
                return false;
            };
            is(name, table)
                && columns
                    .iter()
                    .take_while(|token| **token != Token::Symbol(')'))
                    .any(|column| ["rowid", "_rowid_", "oid"].iter().any(|name| is(column, name)))
        });
        if states {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What the check compares of `table`, a table of `fill`, in an order of its
/// own: its rows' columns, and, for an FTS5 table, its index's terms. The rows
/// of an FTS5 table that keeps its own content count with their rowids where a
/// trigger of the fill states them.
fn contents(db: &StoreSql, fill: &Fill, table: &str) -> Result<Vec<String>, DbError> {
    let sql: String = db.query_row(
        "SELECT sql FROM main.sqlite_schema WHERE type='table' AND name=?1 COLLATE NOCASE",
        [table],
        |r| r.get(0),
    )?;
    let columns =
        db.query("SELECT name FROM pragma_table_xinfo(?1,'main') WHERE hidden<>1", [table], |r| {
            r.get::<_, String>(0)
        })?;
    let row = columns
        .iter()
        .map(|column| format!("quote({})", identifier(column)))
        .collect::<Vec<_>>()
        .join("||','||");
    let name = format!("main.{}", identifier(table));
    let Some(Index { content }) = index_of(&sql)? else {
        return Ok(db.query(&format!("SELECT {row} FROM {name} ORDER BY 1"), [], |r| r.get(0))?);
    };
    let terms = terms(db, table)?;
    // The columns of an index over another table's rows are read from that
    // table, and one with no content keeps none: only its terms are its own.
    if content.is_some() {
        return Ok(terms
            .into_iter()
            .flat_map(|(rowid, terms)| terms.into_iter().map(move |term| format!("{rowid} {term}")))
            .collect());
    }
    let by_rowid = states_rowid(db, fill, table)?;
    let mut rows = db.query(&format!("SELECT rowid,{row} FROM {name}"), [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })?;
    rows.sort();
    let mut rows: Vec<_> = rows
        .into_iter()
        .map(|(rowid, row)| {
            let terms = terms.get(&rowid).map_or_else(String::new, |terms| terms.join(";"));
            let rowid = if by_rowid { rowid.to_string() } else { String::new() };
            format!("{rowid} {row} {terms}")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// The terms of the FTS5 table `table`, each with its column and place, by the
/// rowid of the row it is in.
fn terms(db: &StoreSql, table: &str) -> Result<BTreeMap<i64, Vec<String>>, DbError> {
    db.batch(&format!(
        "CREATE VIRTUAL TABLE temp._coven_fill_terms USING fts5vocab(main,{},instance)",
        identifier(table)
    ))?;
    let found = db.query(
        "SELECT doc,quote(term)||' '||quote(col)||' '||quote(offset)
         FROM temp._coven_fill_terms ORDER BY doc,term,col,offset",
        [],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
    )?;
    db.batch("DROP TABLE temp._coven_fill_terms")?;
    let mut terms = BTreeMap::<_, Vec<_>>::new();
    for (rowid, term) in found {
        terms.entry(rowid).or_default().push(term);
    }
    Ok(terms)
}
