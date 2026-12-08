//! Spreads: the `@path::Fragment` markers of a call's SQL, replaced by the
//! views, WITH entries or subqueries of the fragments they name (`SPEC.md`,
//! sections 3 and 4).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use sqlive_reads::SchemaProbe;

use super::core::{alias_at, all_from_items, matching, Source};
use super::entries::{hole, Entries};
use super::error::Cause;
use super::lex::{self, Kind, Token};
use super::model::{Class, Entry, Record};
use super::rename::renamed;

/// The fragments a call may spread, by the Rust path of their types.
pub(crate) struct Registry {
    crate_path: String,
    records: BTreeMap<String, Record>,
}

impl Registry {
    /// A registry for the crate `crate_name`, with no fragments.
    pub(crate) fn new(crate_name: &str) -> Self {
        Self { crate_path: crate_name.replace('-', "_"), records: BTreeMap::new() }
    }

    /// The crate's own name as a path.
    pub(crate) fn crate_path(&self) -> &str {
        &self.crate_path
    }

    /// The path that names a fragment in this registry: `crate::…` stands for
    /// this crate's own path.
    pub(crate) fn key(&self, written: &str) -> String {
        match written.strip_prefix("crate::") {
            Some(rest) => format!("{}::{rest}", self.crate_path),
            None => written.replace('-', "_"),
        }
    }

    /// Offer `record` to the spreads.
    pub(crate) fn add(&mut self, record: Record) {
        self.records.insert(record.path.clone(), record);
    }

    fn get(&self, key: &str) -> Option<&Record> {
        self.records.get(key)
    }

    /// The path of the record that the fragment at `key` declares.
    pub(crate) fn record_of(&self, key: &str) -> Option<String> {
        self.get(key)?.record.clone()
    }

    /// How a call's own code writes the path of a fragment type: `crate::…`
    /// for a fragment of this crate.
    pub(crate) fn code_path(&self, key: &str) -> String {
        match key.strip_prefix(self.crate_path.as_str()) {
            Some(rest) if rest.starts_with("::") => format!("crate{rest}"),
            _ => key.to_owned(),
        }
    }
}

/// How a spread stands in the SQL.
pub(crate) enum Place {
    /// As a table of a FROM clause.
    Table,
    /// As a value, with the FROM item that gives its parent row.
    Value {
        /// The alias of the FROM item, lowercase.
        parent: String,
        /// The table the fragment's parent row is of.
        table: String,
    },
}

/// What stands for a spread in the SQL.
enum Stand {
    /// The name of a view or a WITH entry, which holds the fragment's rows.
    Name(String),
    /// A subquery in parentheses.
    Subquery(String),
}

/// A fragment spread where the SQL stands.
pub(crate) struct Placed {
    /// The alias the SQL gives it.
    pub(crate) alias: Option<String>,
    /// The fragment.
    pub(crate) record: Record,
    /// How it stands.
    pub(crate) place: Place,
    /// Whether it stands as a FROM item, whose columns a statement names by
    /// the spread's alias. Elsewhere, as a value or as a relation's rows, the
    /// SQL around it takes its columns by position.
    pub(crate) in_from: bool,
}

/// A call's SQL with its spreads expanded.
pub(crate) struct Expansion {
    pub(crate) sql: String,
    pub(crate) placed: Vec<Placed>,
    /// Each spread's range in the SQL before, and the text that replaces it.
    pub(crate) edits: Vec<(Range<usize>, String)>,
    /// For each of `edits`, the positions of the entries its spread added.
    pub(crate) added: Vec<Range<usize>>,
    /// The SQL before, as a SELECT the parser reads that holds what it
    /// writes and none of its fragments' SQL: each spread is a subquery of
    /// its relations' arguments, and each `@parent.column` is NULL.
    pub(crate) own: String,
    /// The path of each fragment that a relation's argument spreads, at any
    /// depth, whose columns the relation takes by position.
    pub(crate) in_arguments: Vec<String>,
}

/// What a spread's relations' arguments write.
struct Arguments {
    /// The own SQL of each argument (`Expansion::own`).
    own: Vec<String>,
    /// The path of each fragment they spread, at any depth.
    fragments: Vec<String>,
}

/// What expanding a call's spreads reads: the fragments it may spread, the
/// schema it prepares a relation's rows on, and the name of the call.
pub(crate) struct Spreads<'a> {
    pub(crate) registry: &'a Registry,
    pub(crate) probe: &'a SchemaProbe,
    pub(crate) concerns: &'a str,
}

/// The paths the markers of `sql` name, as written, and not `@parent`.
pub(crate) fn spread_paths(sql: &str) -> Vec<String> {
    lex::tokens(sql)
        .iter()
        .filter(|token| token.kind == Kind::Marker)
        .map(|token| token.text(sql)[1..].to_owned())
        .filter(|path| path != "parent")
        .collect()
}

/// The one token that an argument's value is.
struct Single {
    kind: Kind,
    text: String,
}

/// What one argument of a spread binds.
struct Argument {
    name: String,
    /// The tokens' text, from the first to the last.
    value: String,
    /// The value, when it is one token.
    single: Option<Single>,
}

/// `sql` with each spread replaced as its fragment's class says: a view's
/// name, the name of a WITH entry that `entries` holds, or a subquery. A
/// name that stands where no FROM item does is a value, which reads it in a
/// subquery.
/// `takes_parent` says that the SQL belongs to a fragment that reads a parent
/// row, so `@parent.column` is its marker for one.
pub(crate) fn expand(
    spreads: &Spreads<'_>,
    entries: &mut Entries,
    takes_parent: bool,
    sql: &str,
) -> Result<Expansion, Cause> {
    let concerns = spreads.concerns;
    let tokens = lex::tokens(sql);
    let mut stands = Vec::new();
    let mut added = Vec::new();
    let mut own = Vec::new();
    let mut spread = Vec::new();
    let mut in_arguments = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        if token.kind != Kind::Marker {
            index += 1;
            continue;
        }
        let written = &token.text(sql)[1..];
        if written == "parent" {
            let named = tokens.get(index + 2).is_some_and(|column| column.name(sql).is_some());
            if !takes_parent {
                return Err(Cause::ParentOutsideFragment { concerns: concerns.to_owned() });
            }
            if !tokens.get(index + 1).is_some_and(|dot| dot.is_symbol(sql, '.')) || !named {
                return Err(Cause::StrayMarker {
                    concerns: concerns.to_owned(),
                    text: "@parent".to_owned(),
                });
            }
            let column = tokens[index + 2].range.end;
            own.push((token.range.start..column, "NULL".to_owned()));
            index += 3;
            continue;
        }
        if !written.contains("::") {
            return Err(Cause::StrayMarker {
                concerns: concerns.to_owned(),
                text: token.text(sql).to_owned(),
            });
        }
        let key = spreads.registry.key(written);
        let record = spreads.registry.get(&key).ok_or_else(|| Cause::UnknownFragment {
            concerns: concerns.to_owned(),
            path: written.to_owned(),
        })?;
        let mut end = token.range.end;
        let mut next = index + 1;
        let mut arguments = Vec::new();
        if tokens.get(next).is_some_and(|open| open.is_symbol(sql, '(')) {
            let close = matching(sql, &tokens, next).ok_or_else(|| Cause::BadSpread {
                concerns: concerns.to_owned(),
                fragment: key.clone(),
            })?;
            arguments = arguments_of(sql, &tokens, next + 1..close, concerns, &key)?;
            end = tokens[close].range.end;
            next = close + 1;
        }
        let alias = alias_at(sql, &tokens, next, tokens.len()).map(|(alias, _)| alias);
        let first = entries.len();
        let (stand, place, relations) = instantiate(spreads, entries, record, &arguments)?;
        in_arguments.extend(relations.fragments);
        let relations = relations.own;
        stands.push((token.range.start..end, stand));
        added.push(first..entries.len());
        let written: String = relations.iter().map(|relation| format!(", {relation}")).collect();
        own.push((token.range.start..end, format!("(SELECT 1{written})")));
        spread.push((alias, record.clone(), place));
        index = next;
    }
    let (edits, in_from) = written(sql, stands);
    let placed = spread
        .into_iter()
        .zip(in_from)
        .map(|((alias, record, place), in_from)| Placed { alias, record, place, in_from })
        .collect();
    let own = lex::apply(sql, &own);
    Ok(Expansion { sql: lex::apply(sql, &edits), placed, edits, added, own, in_arguments })
}

/// The edits that replace each spread of `sql` with what stands for it, a
/// name where it is a FROM item, and elsewhere a value: a subquery that reads
/// the name, or the spread's own subquery. With them, whether each spread
/// stands as a FROM item.
fn written(
    sql: &str,
    stands: Vec<(Range<usize>, Stand)>,
) -> (Vec<(Range<usize>, String)>, Vec<bool>) {
    let text = |stand: &Stand| match stand {
        Stand::Name(text) | Stand::Subquery(text) => text.clone(),
    };
    let edits: Vec<_> = stands.iter().map(|(range, stand)| (range.clone(), text(stand))).collect();
    let named = lex::apply(sql, &edits);
    let tokens = lex::tokens(&named);
    let tables: BTreeSet<usize> = all_from_items(&named, &tokens)
        .into_iter()
        .filter_map(|item| match item.source {
            Source::Table { at, .. } | Source::Derived { at } => Some(tokens[at].range.start),
            _ => None,
        })
        .collect();
    // Where the edit stands in `named`, past the edits before it.
    let mut start = 0;
    let mut before = 0;
    let mut written = Vec::new();
    let mut in_from = Vec::new();
    for (range, stand) in stands {
        start += range.start - before;
        before = range.end;
        let at = start;
        start += text(&stand).len();
        in_from.push(tables.contains(&at));
        let text = match stand {
            Stand::Name(name) if !tables.contains(&at) => format!("(SELECT * FROM {name})"),
            Stand::Name(name) => name,
            Stand::Subquery(subquery) => subquery,
        };
        written.push((range, text));
    }
    (written, in_from)
}

fn arguments_of(
    sql: &str,
    tokens: &[Token],
    range: Range<usize>,
    concerns: &str,
    fragment: &str,
) -> Result<Vec<Argument>, Cause> {
    let bad = || Cause::BadSpread { concerns: concerns.to_owned(), fragment: fragment.to_owned() };
    let mut arguments = Vec::new();
    let mut depth = 0usize;
    let mut start = range.start;
    for index in range.start..=range.end {
        let at_end = index == range.end;
        if !at_end {
            let token = &tokens[index];
            if token.is_symbol(sql, '(') {
                depth += 1;
            } else if token.is_symbol(sql, ')') {
                depth = depth.saturating_sub(1);
            }
        }
        if at_end || (depth == 0 && tokens[index].is_symbol(sql, ',')) {
            if start == index {
                if at_end && start == range.start {
                    break;
                }
                return Err(bad());
            }
            let parts = &tokens[start..index];
            let name = parts[0].name(sql).ok_or_else(bad)?;
            if parts.len() < 3 || !parts[1].is_symbol(sql, ':') {
                return Err(bad());
            }
            let value = &parts[2..];
            let single = (value.len() == 1)
                .then(|| Single { kind: value[0].kind, text: value[0].text(sql).to_owned() });
            arguments.push(Argument {
                name,
                value: sql[value[0].range.start..value[value.len() - 1].range.end].to_owned(),
                single,
            });
            start = index + 1;
        }
    }
    Ok(arguments)
}

/// What stands for the spread of `record` whose arguments are
/// `arguments`, how it stands, and the `own` SQL of each relation's argument.
/// The entries the spread reads go in `entries`.
fn instantiate(
    spreads: &Spreads<'_>,
    entries: &mut Entries,
    record: &Record,
    arguments: &[Argument],
) -> Result<(Stand, Place, Arguments), Cause> {
    let fragment = record.path.clone();
    for (position, argument) in arguments.iter().enumerate() {
        let known = argument.name == "parent"
            || record.parameters.iter().any(|parameter| parameter.name == argument.name)
            || record.relations.iter().any(|relation| relation.name == argument.name);
        if !known {
            return Err(Cause::UnknownArgument { fragment, argument: argument.name.clone() });
        }
        if arguments[..position].iter().any(|earlier| earlier.name == argument.name) {
            return Err(Cause::DuplicateArgument { fragment, argument: argument.name.clone() });
        }
    }
    let find = |name: &str| arguments.iter().find(|argument| argument.name == name);
    let parent = match (&record.parent, find("parent")) {
        (Some(table), Some(argument)) => {
            let alias = argument
                .single
                .as_ref()
                .filter(|single| matches!(single.kind, Kind::Word | Kind::Quoted))
                .and_then(|single| {
                    let name = lex::tokens(&single.text).first()?.name(&single.text)?;
                    Some((single.text.clone(), name))
                });
            let (raw, name) = alias.ok_or_else(|| Cause::BadArgument {
                fragment: fragment.clone(),
                argument: "parent".to_owned(),
            })?;
            Some((raw, name, table.clone()))
        }
        (Some(_), None) => return Err(Cause::MissingParent { fragment }),
        (None, Some(_)) => return Err(Cause::NoParentRow { fragment }),
        (None, None) => None,
    };
    let mut bindings = BTreeMap::new();
    for parameter in &record.parameters {
        let argument = find(&parameter.name).ok_or_else(|| Cause::NoValue {
            fragment: fragment.clone(),
            parameter: parameter.name.clone(),
        })?;
        match &argument.single {
            Some(single) if single.kind == Kind::Parameter && single.text.starts_with(':') => {
                bindings.insert(parameter.name.clone(), single.text.clone());
            }
            _ => {
                return Err(Cause::BadArgument { fragment, argument: parameter.name.clone() });
            }
        }
    }
    let prefix = record_prefix(&record.path);
    // The name each name of the fragment's SQL takes in this spread, by the
    // name, lowercase.
    let mut names = BTreeMap::new();
    // The CTEs of the spread's own WITH, which read a row around it, and
    // their names, lowercase.
    let mut inline = Vec::new();
    let mut inline_names = BTreeSet::new();
    let mut written = Vec::new();
    let mut fragments = Vec::new();
    for relation in &record.relations {
        let argument = find(&relation.name).ok_or_else(|| Cause::MissingRelation {
            fragment: fragment.clone(),
            relation: relation.name.clone(),
        })?;
        let bad =
            || Cause::BadArgument { fragment: fragment.clone(), argument: relation.name.clone() };
        let expansion = expand(spreads, entries, false, &argument.value)?;
        let rows = rows_of(&expansion).ok_or_else(bad)?;
        written.push(expansion.own);
        fragments.extend(expansion.placed.iter().map(|placed| placed.record.path.clone()));
        fragments.extend(expansion.in_arguments.iter().cloned());
        let local = renamed(&prefix, &relation.name);
        let columns: Vec<String> = relation.columns.iter().map(|(name, _)| name.clone()).collect();
        let name = if reads_around(spreads.probe, entries, &rows) {
            let name = entries.fresh(&local);
            inline.push(
                Entry {
                    prefix: local.clone(),
                    name: name.clone(),
                    columns: Some(columns),
                    sql: rows,
                }
                .text(),
            );
            inline_names.insert(name.to_ascii_lowercase());
            name
        } else {
            entries.add(&local, Some(columns), &rows, &[])
        };
        names.insert(local.to_ascii_lowercase(), name);
    }
    let parent_alias = parent.as_ref().map(|(raw, _, _)| raw.as_str());
    let place = match &parent {
        Some((_, parent, table)) => Place::Value { parent: parent.clone(), table: table.clone() },
        None => Place::Table,
    };
    let given = Arguments { own: written, fragments };
    let body = match &record.class {
        Class::View { name } => return Ok((Stand::Name(name.clone()), place, given)),
        Class::Entry(body) | Class::Inline(body) => body,
    };
    for need in &body.needs {
        let sql = remap(&substitute(&need.sql, &bindings, None), &names);
        let name = if names_any(&sql, &inline_names) {
            let name = entries.fresh(&need.prefix);
            let entry = Entry { name: name.clone(), sql, ..need.clone() };
            inline.push(entry.text());
            inline_names.insert(name.to_ascii_lowercase());
            name
        } else {
            entries.add(&need.prefix, need.columns.clone(), &sql, &[])
        };
        names.insert(need.name.to_ascii_lowercase(), name);
    }
    let sql = substitute(&body.sql, &bindings, parent_alias);
    if matches!(record.class, Class::Entry(_)) && inline.is_empty() {
        for (index, fresh) in body.inline.iter().enumerate() {
            names.insert(fresh.name.to_ascii_lowercase(), hole(index));
        }
        let holes: Vec<String> = body.inline.iter().map(|fresh| fresh.prefix.clone()).collect();
        let name = entries.add(&prefix, None, &remap(&sql, &names), &holes);
        return Ok((Stand::Name(name), place, given));
    }
    for fresh in &body.inline {
        names.insert(fresh.name.to_ascii_lowercase(), entries.fresh(&fresh.prefix));
    }
    let subquery = format!("({})", with_ctes(&inline, &remap(&sql, &names)));
    Ok((Stand::Subquery(subquery), place, given))
}

/// The SELECT of the rows that a relation's argument gives once `expansion`
/// expanded it: the SQL inside the subquery in parentheses that the argument
/// is. A spread that is the whole argument stands as a value, so it is such a
/// subquery too.
fn rows_of(expansion: &Expansion) -> Option<String> {
    let rows = expansion.sql.as_str();
    let tokens = lex::tokens(rows);
    let first = tokens.first().filter(|first| first.is_symbol(rows, '('))?;
    let close = matching(rows, &tokens, 0)?;
    (close == tokens.len() - 1)
        .then(|| rows[first.range.end..tokens[close].range.start].trim().to_owned())
}

/// Whether the SELECT `rows` reads a row around the spread, so that it can't
/// be a WITH entry at the top: SQLite fails to prepare it there, after the
/// entries the statement holds.
fn reads_around(probe: &SchemaProbe, entries: &Entries, rows: &str) -> bool {
    let alone = with_ctes(&entries.declared(), &format!("SELECT * FROM ({rows})"));
    probe.prepare(&alone).is_err()
}

/// `sql` with each name that `names` gives a new name for replaced by it.
fn remap(sql: &str, names: &BTreeMap<String, String>) -> String {
    let tokens = lex::tokens(sql);
    let edits: Vec<(Range<usize>, String)> = tokens
        .iter()
        .filter(|token| token.kind == Kind::Word)
        .filter_map(|token| {
            let name = names.get(&token.text(sql).to_ascii_lowercase())?;
            Some((token.range.clone(), name.clone()))
        })
        .collect();
    lex::apply(sql, &edits)
}

/// Whether `sql` names one of `names`, which are lowercase.
fn names_any(sql: &str, names: &BTreeSet<String>) -> bool {
    lex::tokens(sql).iter().any(|token| {
        token.kind == Kind::Word && names.contains(&token.text(sql).to_ascii_lowercase())
    })
}

/// The prefix of the names of the fragment at `path`, its CTEs' and its WITH
/// entries': its crate and its name.
pub(crate) fn record_prefix(path: &str) -> String {
    let crate_name = path.split("::").next().unwrap_or(path);
    let name = path.rsplit("::").next().unwrap_or(path);
    format!("{crate_name}__{name}")
}

/// `sql` with each parameter that `bindings` names replaced by what it binds,
/// and each `@parent.column` by that column of the FROM item `parent`.
fn substitute(sql: &str, bindings: &BTreeMap<String, String>, parent: Option<&str>) -> String {
    let tokens = lex::tokens(sql);
    let mut edits = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        match token.kind {
            Kind::Parameter => {
                if let Some(bound) = bindings.get(&token.text(sql)[1..]) {
                    edits.push((token.range.clone(), bound.clone()));
                }
            }
            Kind::Marker if token.text(sql) == "@parent" => {
                if let (Some(alias), Some(column)) = (parent, tokens.get(index + 2)) {
                    edits.push((
                        token.range.start..column.range.end,
                        format!("{alias}.{}", column.text(sql)),
                    ));
                    index += 2;
                }
            }
            _ => {}
        }
        index += 1;
    }
    lex::apply(sql, &edits)
}

/// `body` under the CTEs `ctes`, which come before the CTEs it declares.
pub(crate) fn with_ctes(ctes: &[String], body: &str) -> String {
    if ctes.is_empty() {
        return body.trim().to_owned();
    }
    match first_cte(body) {
        Some(at) => {
            format!("{}{}, {}", body[..at].trim_start(), ctes.join(", "), body[at..].trim())
        }
        None => format!("WITH {} {}", ctes.join(", "), body.trim()),
    }
}

/// Where the first CTE of `sql`'s WITH starts, after `WITH` and `RECURSIVE`,
/// when `sql` starts with a WITH: CTEs that go before its own go there.
pub(crate) fn first_cte(sql: &str) -> Option<usize> {
    let tokens = lex::tokens(sql);
    if !tokens.first().is_some_and(|first| first.is_word(sql, "with")) {
        return None;
    }
    let recursive = tokens.get(1).is_some_and(|next| next.is_word(sql, "recursive"));
    Some(tokens.get(if recursive { 2 } else { 1 }).map_or(sql.len(), |token| token.range.start))
}

/// `sql` of a fragment that reads a parent row of `table`, with each
/// `@parent.column` a subquery that reads that column of the table, so that
/// SQLite can prepare it with no row to read.
pub(crate) fn without_parent(sql: &str, table: &str) -> String {
    let tokens = lex::tokens(sql);
    let mut edits = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        if token.kind == Kind::Marker && token.text(sql) == "@parent" {
            if let Some(column) = tokens.get(index + 2) {
                edits.push((
                    token.range.start..column.range.end,
                    format!("(SELECT {} FROM {table} WHERE 0)", column.text(sql)),
                ));
                index += 2;
            }
        }
        index += 1;
    }
    lex::apply(sql, &edits)
}

/// The CTE that stands for the relation `relation` of a fragment, with no
/// rows, in the columns the header gives it.
pub(crate) fn empty_relation(prefix: &str, relation: &super::header::Relation) -> String {
    let columns: Vec<&str> = relation.columns.iter().map(|(name, _)| name.as_str()).collect();
    let nulls: Vec<String> =
        relation.columns.iter().map(|(_, ty)| format!("CAST(NULL AS {ty})")).collect();
    format!(
        "{} ({}) AS (SELECT {} WHERE 0)",
        renamed(prefix, &relation.name),
        columns.join(", "),
        nulls.join(", ")
    )
}

#[cfg(test)]
#[path = "spread_tests.rs"]
mod tests;
