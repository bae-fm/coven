//! The WITH entries of one statement, view or fragment: each fragment with
//! inputs that its spreads use, once for each distinct set of inputs, and the
//! rows those spreads give relations (`SPEC.md`, section 4).

use std::collections::BTreeMap;
use std::ops::Range;

use super::lex;
use super::model::{Body, Entry, Fresh};

/// The WITH entries of one statement, view or fragment, in an order where
/// each follows the entries it reads, and the names its spreads give the
/// CTEs they declare inside it.
pub(crate) struct Entries {
    /// What each name starts with: a view's name and `__`, or nothing.
    scope: String,
    list: Vec<Entry>,
    /// The position in `list` of each entry, by its prefix and SQL.
    keys: BTreeMap<(String, Option<Vec<String>>, String), usize>,
    /// The last number each prefix gave a name.
    counts: BTreeMap<String, usize>,
    /// The CTEs that spreads declare inside the SQL.
    fresh: Vec<Fresh>,
    /// The CTEs that stand for a fragment's relations while it compiles,
    /// which its WITH declares and no entry is.
    standing: Vec<String>,
}

impl Entries {
    /// No entries, for a statement or a fragment that isn't a view.
    pub(crate) fn new() -> Self {
        Self {
            scope: String::new(),
            list: Vec::new(),
            keys: BTreeMap::new(),
            counts: BTreeMap::new(),
            fresh: Vec::new(),
            standing: Vec::new(),
        }
    }

    /// No entries, for the view `view`: each name starts with the view's, so
    /// no name inside it equals one of a statement that reads it.
    pub(crate) fn of_view(view: &str) -> Self {
        Self { scope: format!("{view}__"), ..Self::new() }
    }

    /// No entries, for a fragment whose relations stand as the CTEs
    /// `standing` while it compiles.
    pub(crate) fn standing(standing: Vec<String>) -> Self {
        Self { standing, ..Self::new() }
    }

    /// The name of the entry that `prefix`, `columns` and `sql` make: the
    /// earlier one with the same, or a new one, numbered after the last that
    /// `prefix` started. `sql` writes `hole(n)` for the `n`th of `holes`, the
    /// prefixes of the names that a new entry declares inside it.
    pub(crate) fn add(
        &mut self,
        prefix: &str,
        columns: Option<Vec<String>>,
        sql: &str,
        holes: &[String],
    ) -> String {
        let key = (prefix.to_owned(), columns.clone(), tokens(sql));
        if let Some(&at) = self.keys.get(&key) {
            return self.list[at].name.clone();
        }
        let mut sql = sql.to_owned();
        for (index, hole_prefix) in holes.iter().enumerate() {
            let name = self.fresh(hole_prefix);
            sql = sql.replace(&hole(index), &name);
        }
        let name = self.next_name(prefix);
        self.keys.insert(key, self.list.len());
        self.list.push(Entry { prefix: prefix.to_owned(), name: name.clone(), columns, sql });
        name
    }

    /// A name for a CTE that a spread declares inside the SQL, numbered after
    /// the last that `prefix` started, which no entry has.
    pub(crate) fn fresh(&mut self, prefix: &str) -> String {
        let name = self.next_name(prefix);
        self.fresh.push(Fresh { prefix: prefix.to_owned(), name: name.clone() });
        name
    }

    fn next_name(&mut self, prefix: &str) -> String {
        let count = self.counts.entry(prefix.to_ascii_lowercase()).or_default();
        *count += 1;
        format!("{}{prefix}__{count}", self.scope)
    }

    /// How many entries it holds.
    pub(crate) fn len(&self) -> usize {
        self.list.len()
    }

    /// The entries as a WITH clause lists them.
    pub(crate) fn texts(&self) -> Vec<String> {
        self.list.iter().map(Entry::text).collect()
    }

    /// The entries as a WITH clause lists them, after the CTEs that stand
    /// for the fragment's relations: what a SELECT that reads them prepares
    /// under.
    pub(crate) fn declared(&self) -> Vec<String> {
        [self.standing.clone(), self.texts()].concat()
    }

    /// The body of a fragment whose expanded SQL is `sql`, and that reads
    /// these entries.
    pub(crate) fn into_body(self, sql: &str) -> Body {
        Body { sql: sql.trim().to_owned(), needs: self.list, inline: self.fresh }
    }

    /// `before`, a statement, with its spreads replaced as `edits` says and
    /// these entries first in its WITH: the statement, and every edit of
    /// `before` that makes it, each with the range of the spread it comes
    /// from. `added` gives, for each of `edits`, the positions of the entries
    /// its spread added.
    pub(crate) fn statement(
        &self,
        before: &str,
        edits: &[(Range<usize>, String)],
        added: &[Range<usize>],
    ) -> Statement {
        let mut all = edits.to_vec();
        let mut spreads: Vec<Range<usize>> = edits.iter().map(|(range, _)| range.clone()).collect();
        if !self.list.is_empty() {
            let tokens = lex::tokens(before);
            let declared = tokens.first().is_some_and(|first| first.is_word(before, "with"));
            let recursive =
                declared && tokens.get(1).is_some_and(|next| next.is_word(before, "recursive"));
            let at = if declared {
                tokens.get(if recursive { 2 } else { 1 }).map_or(before.len(), |t| t.range.start)
            } else {
                tokens.first().map_or(0, |first| first.range.start)
            };
            let last = self.list.len() - 1;
            for (position, entry) in self.list.iter().enumerate() {
                let open = if position == 0 && !declared { "WITH " } else { "" };
                let close = if position < last || declared { ", " } else { " " };
                all.push((at..at, format!("{open}{}{close}", entry.text())));
                let spread = added
                    .iter()
                    .position(|entries| entries.contains(&position))
                    .expect("each entry is added by a spread");
                spreads.push(edits[spread].0.clone());
            }
        }
        Statement { sql: lex::apply(before, &all), edits: all, spreads }
    }
}

/// A statement with its spreads expanded and its entries in its WITH.
pub(crate) struct Statement {
    pub(crate) sql: String,
    /// Each edit of the SQL before that makes it.
    pub(crate) edits: Vec<(Range<usize>, String)>,
    /// For each of `edits`, the range of the spread in the SQL before that it
    /// comes from.
    pub(crate) spreads: Vec<Range<usize>>,
}

/// The text that stands for the `index`th name a new entry declares inside
/// it, until `Entries::add` names it: no SQL holds the character.
pub(crate) fn hole(index: usize) -> String {
    format!("\u{1}{index}\u{1}")
}

/// The tokens of `sql`, each once, with one space between: what tells two
/// entries' SQL apart.
fn tokens(sql: &str) -> String {
    let tokens = lex::tokens(sql);
    let texts: Vec<&str> = tokens.iter().map(|token| token.text(sql)).collect();
    texts.join(" ")
}

#[cfg(test)]
#[path = "entries_tests.rs"]
mod tests;
