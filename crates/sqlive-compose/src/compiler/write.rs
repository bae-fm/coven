//! What the compiler reads of a write's SQL itself: the table it changes, its
//! RETURNING columns, and the parameters that stand alone as a value of a
//! NOT NULL column (`SPEC.md`, section 8). SQLite and the schema check the
//! rest of the statement.

use super::core::{
    compares_distinct, from_item, matching, result_items, starts_query, top_level_parts,
    without_parentheses, Core, FromItem, Item, ItemKind, Source,
};
use super::error::Cause;
use super::header::Header;
use super::lex::{Kind, Token};
use std::ops::Range;

/// The table a write changes.
pub(crate) struct Target {
    /// What the write does to it.
    verb: Verb,
    /// The table's name, lowercase.
    pub(crate) table: String,
    /// The table as a FROM item reads it: its alias, else its name. A spread
    /// that reads a parent row may name it, since the write changes rows of
    /// the table.
    pub(crate) item: FromItem,
    /// The index of the token after the table, and the alias that follows it.
    after: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Verb {
    Insert,
    Update,
    Delete,
}

/// The table that the INSERT, REPLACE, UPDATE or DELETE `tokens` hold
/// changes, or `None` when they are no such statement. A WITH clause may come
/// first.
pub(crate) fn target(sql: &str, tokens: &[Token]) -> Option<Target> {
    let keyword = statement_keyword(sql, tokens)?;
    let word = tokens[keyword].text(sql).to_ascii_lowercase();
    let or_action = |at: usize| {
        if tokens.get(at).is_some_and(|or| or.is_word(sql, "or")) {
            at + 2
        } else {
            at
        }
    };
    let (verb, table) = match word.as_str() {
        "insert" => {
            let into = or_action(keyword + 1);
            tokens.get(into).filter(|token| token.is_word(sql, "into"))?;
            (Verb::Insert, into + 1)
        }
        "replace" => {
            tokens.get(keyword + 1).filter(|token| token.is_word(sql, "into"))?;
            (Verb::Insert, keyword + 2)
        }
        "update" => (Verb::Update, or_action(keyword + 1)),
        "delete" => {
            tokens.get(keyword + 1).filter(|token| token.is_word(sql, "from"))?;
            (Verb::Delete, keyword + 2)
        }
        _ => return None,
    };
    let (item, after) = if verb == Verb::Insert {
        inserted_table(sql, tokens, table)?
    } else {
        let (item, after) = from_item(sql, tokens, table, tokens.len());
        (item, after?)
    };
    let table = item.table()?.to_owned();
    Some(Target { verb, table, item, after })
}

/// The table an INSERT names at `at`, which a schema's name may qualify, and
/// the index after it and its alias. An INSERT's alias follows AS, so that
/// VALUES and SELECT are no alias.
fn inserted_table(sql: &str, tokens: &[Token], at: usize) -> Option<(FromItem, usize)> {
    let first = tokens.get(at)?.name(sql)?;
    let (name, name_at, mut after) =
        if tokens.get(at + 1).is_some_and(|dot| dot.is_symbol(sql, '.')) {
            (tokens.get(at + 2)?.name(sql)?, at + 2, at + 3)
        } else {
            (first, at, at + 1)
        };
    let mut alias = None;
    if tokens.get(after).is_some_and(|token| token.is_word(sql, "as")) {
        alias = tokens.get(after + 1).and_then(|token| token.name(sql));
        after += 2;
    }
    let source = if name_at == at {
        Source::Table { name: name.clone(), at }
    } else {
        Source::Qualified { name: name.clone() }
    };
    let item = FromItem { qualifier: alias.clone().or(Some(name)), alias, source };
    Some((item, after))
}

/// The index of the word that starts the statement: the first token, or the
/// first of the words that start a statement at the depth of the first token
/// after a WITH clause.
fn statement_keyword(sql: &str, tokens: &[Token]) -> Option<usize> {
    if !tokens.first()?.is_word(sql, "with") {
        return Some(0);
    }
    let mut depth = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        if token.is_symbol(sql, '(') {
            depth += 1;
        } else if token.is_symbol(sql, ')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0
            && ["select", "values", "insert", "replace", "update", "delete"]
                .iter()
                .any(|word| token.is_word(sql, word))
        {
            return Some(index);
        }
    }
    None
}

/// The RETURNING items of the statement as the items of a core that reads the
/// table the write changes, so that the compiler types them as it types a
/// read's result columns.
pub(crate) fn returning(sql: &str, tokens: &[Token], target: FromItem) -> Core {
    let mut depth = 0usize;
    let mut items = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if token.is_symbol(sql, '(') {
            depth += 1;
        } else if token.is_symbol(sql, ')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && token.is_word(sql, "returning") {
            items = result_items(sql, tokens, index + 1..tokens.len());
            break;
        }
    }
    Core {
        items,
        from: vec![target],
        aggregates: false,
        groups: false,
        compound: false,
        limited: false,
    }
}

/// Fails when a parameter that can be NULL is the whole value of a NOT NULL
/// column: a VALUES item or a first SELECT's item of an INSERT, and a value
/// of SET in an UPDATE or in an upsert's DO UPDATE. SQLite prepares such a
/// statement and refuses it only when it runs with a NULL.
pub(crate) fn check_not_null(
    header: &Header,
    sql: &str,
    tokens: &[Token],
    target: &Target,
    columns: &[sqlive_reads::TableColumn],
    select_items: &[Item],
) -> Result<(), Cause> {
    let values = write_bindings(sql, tokens, target, columns, select_items)
        .map_err(|reason| Cause::WriteBindings { concerns: header.name.clone(), reason })?;
    for (column, parameter) in values {
        let not_null =
            columns.iter().any(|known| known.not_null && known.name.eq_ignore_ascii_case(&column));
        let declared = header.parameters.iter().find(|declared| declared.name == parameter);
        if not_null && declared.is_some_and(|declared| declared.ty.is_option()) {
            return Err(Cause::NullIntoNotNull {
                concerns: header.name.clone(),
                parameter,
                column,
            });
        }
    }
    Ok(())
}

fn write_bindings(
    sql: &str,
    tokens: &[Token],
    target: &Target,
    columns: &[sqlive_reads::TableColumn],
    select_items: &[Item],
) -> Result<Vec<(String, String)>, &'static str> {
    let mut values = Vec::new();
    match target.verb {
        Verb::Insert => {
            let (names, next) =
                if tokens.get(target.after).is_some_and(|open| open.is_symbol(sql, '(')) {
                    column_list(sql, tokens, target.after)?
                } else {
                    (
                        columns.iter().map(|column| column.name.to_ascii_lowercase()).collect(),
                        target.after,
                    )
                };
            inserted_values(sql, tokens, next, &names, select_items, &mut values)?;
            read_assignments(sql, tokens, next, &["do", "update", "set"], &mut values)?;
        }
        Verb::Update => read_assignments(sql, tokens, target.after, &["set"], &mut values)?,
        Verb::Delete => {}
    }
    Ok(values)
}

/// The name of the parameter `:name` that the tokens in `range` are, with no
/// other token but an alias after AS.
fn lone_parameter(sql: &str, tokens: &[Token], mut range: Range<usize>) -> Option<String> {
    if let [.., as_word, _] = &tokens[range.clone()] {
        if as_word.is_word(sql, "as") {
            range.end -= 2;
        }
    }
    let parts = &tokens[without_parentheses(sql, tokens, range)];
    let [parameter] = parts else { return None };
    if parameter.kind != Kind::Parameter {
        return None;
    }
    parameter.text(sql).strip_prefix(':').map(str::to_owned)
}

/// The column name in a position that SQLite reads as an identifier, where
/// it also accepts a name in single quotes.
fn column_name(sql: &str, token: &Token) -> Option<String> {
    match token.kind {
        Kind::Text => Some(sqlive_reads::sql::name(token.text(sql)).to_ascii_lowercase()),
        _ => token.name(sql),
    }
}

/// The column list in parentheses at `at`, lowercase, and the index after it.
fn column_list(
    sql: &str,
    tokens: &[Token],
    at: usize,
) -> Result<(Vec<String>, usize), &'static str> {
    let close = matching(sql, tokens, at).ok_or("a column list has an unclosed parenthesis")?;
    let names = top_level_parts(sql, tokens, at + 1..close)
        .into_iter()
        .map(|part| match &tokens[part] {
            [column] => column_name(sql, column).ok_or("a column list contains an invalid name"),
            _ => Err("a column list contains an invalid name"),
        })
        .collect::<Result<_, _>>()?;
    Ok((names, close + 1))
}

/// Pair columns and expressions that SQLite has already checked for equal width.
fn bind_values(
    sql: &str,
    tokens: &[Token],
    names: &[String],
    expressions: Vec<Range<usize>>,
    values: &mut Vec<(String, String)>,
) -> Result<(), &'static str> {
    if names.len() != expressions.len() {
        return Err("the column list and value list have different lengths");
    }
    values.extend(names.iter().zip(expressions).filter_map(|(name, expression)| {
        let parameter = lone_parameter(sql, tokens, expression)?;
        Some((name.clone(), parameter))
    }));
    Ok(())
}

/// The values an INSERT's VALUES rows or first SELECT give the columns
/// `names`, by position.
fn inserted_values(
    sql: &str,
    tokens: &[Token],
    mut at: usize,
    names: &[String],
    select_items: &[Item],
    values: &mut Vec<(String, String)>,
) -> Result<(), &'static str> {
    if tokens.get(at).is_some_and(|token| token.is_word(sql, "values")) {
        at += 1;
        while tokens.get(at).is_some_and(|open| open.is_symbol(sql, '(')) {
            let close =
                matching(sql, tokens, at).ok_or("a VALUES row has an unclosed parenthesis")?;
            bind_values(sql, tokens, names, top_level_parts(sql, tokens, at + 1..close), values)?;
            at = close + 1;
            if tokens.get(at).is_some_and(|comma| comma.is_symbol(sql, ',')) {
                at += 1;
            }
        }
        return Ok(());
    }
    if tokens.get(at).is_some_and(|token| token.is_word(sql, "select")) {
        for (name, item) in names.iter().zip(select_items) {
            if matches!(item.kind, ItemKind::Star | ItemKind::QualifiedStar(_)) {
                return Ok(());
            }
            if let Some(parameter) = lone_parameter(sql, tokens, item.tokens.clone()) {
                values.push((name.clone(), parameter));
            }
        }
    }
    Ok(())
}

/// Read the SET of an UPDATE or each DO UPDATE SET of an upsert.
fn read_assignments(
    sql: &str,
    tokens: &[Token],
    from: usize,
    after: &[&str],
    values: &mut Vec<(String, String)>,
) -> Result<(), &'static str> {
    let mut top_level = Vec::new();
    let mut index = from;
    while let Some(token) = tokens.get(index) {
        if token.is_symbol(sql, '(') {
            index = matching(sql, tokens, index)
                .ok_or("an assignment has an unclosed parenthesis")?
                + 1;
        } else {
            top_level.push(index);
            index += 1;
        }
    }
    let mut starts = top_level
        .iter()
        .copied()
        .filter(|&index| {
            after.iter().enumerate().all(|(offset, word)| {
                tokens.get(index + offset).is_some_and(|token| token.is_word(sql, word))
            })
        })
        .peekable();
    let update = after == ["set"];
    if update && starts.peek().is_none() {
        return Err("an UPDATE has no SET clause");
    }
    for start in starts.map(|index| index + after.len()) {
        let end = top_level
            .iter()
            .copied()
            .filter(|&index| index > start)
            .find(|&index| {
                let token = &tokens[index];
                token.is_symbol(sql, ';')
                    || (token.is_word(sql, "on")
                        && tokens.get(index + 1).is_some_and(|word| word.is_word(sql, "conflict")))
                    || (token.is_word(sql, "from") && !compares_distinct(sql, tokens, index))
                    || ["where", "returning", "order", "limit"]
                        .iter()
                        .any(|word| token.is_word(sql, word))
            })
            .unwrap_or(tokens.len());
        for part in top_level_parts(sql, tokens, start..end) {
            read_assignment(sql, tokens, part, values)?;
        }
        if update {
            break;
        }
    }
    Ok(())
}

fn read_assignment(
    sql: &str,
    tokens: &[Token],
    part: Range<usize>,
    values: &mut Vec<(String, String)>,
) -> Result<(), &'static str> {
    let first =
        tokens.get(part.clone()).and_then(|part| part.first()).ok_or("an assignment is empty")?;
    let row_target = first.is_symbol(sql, '(');
    let (names, equals) = if row_target {
        column_list(sql, tokens, part.start)?
    } else {
        let column = column_name(sql, first).ok_or("an assignment has no column name")?;
        (vec![column], part.start + 1)
    };
    if equals >= part.end || !tokens[equals].is_symbol(sql, '=') {
        return Err("an assignment has no equals sign");
    }
    let value = equals + 1..part.end;
    if !row_target {
        return bind_values(sql, tokens, &names, vec![value], values);
    }
    let scalar = names.len() == 1;
    let contents = if scalar {
        without_scalar_wrappers(sql, tokens, value.clone())
    } else {
        without_parentheses(sql, tokens, value.clone())
    };
    if contents.start > value.start && starts_query(sql, &tokens[contents.clone()]) {
        return Err("a row assignment takes its values from a subquery");
    }
    if scalar {
        return bind_values(sql, tokens, &names, vec![value], values);
    }
    if contents.start == value.start {
        return Err("a row assignment has no parenthesized value list");
    }
    bind_values(sql, tokens, &names, top_level_parts(sql, tokens, contents), values)
}

/// The scalar value under its enclosing parentheses and COLLATE clauses.
fn without_scalar_wrappers(sql: &str, tokens: &[Token], mut range: Range<usize>) -> Range<usize> {
    loop {
        range = without_parentheses(sql, tokens, range);
        match &tokens[range.clone()] {
            [.., collate, _] if collate.is_word(sql, "collate") => range.end -= 2,
            _ => return range,
        }
    }
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
