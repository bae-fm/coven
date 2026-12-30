//! Removal constraints from SQLite's schema AST, with original expression text.

use crate::schema::{SchemaIndex, TableSchema};
use crate::schema_source::SchemaSource;
use crate::schema_sql::stored_statement;
use crate::sqlite::StoreSql;
use coven_merge::SchemaPart;
use sqlite3_parser::{
    ast::{
        ColumnConstraint, CreateTableBody, Expr, Name, SortedColumn, Stmt, TabFlags,
        TableConstraint,
    },
    lexer::sql::TokenType,
    Bump,
};
use sqlive::sql::{identifier, name};
use std::collections::{BTreeMap, BTreeSet};

/// What one synced table's schema, unique values and references require.
pub struct TableRules {
    /// The table's columns.
    pub columns: Vec<String>,
    /// The table's columns with each generated one as a column that takes a
    /// value: those of a reload's installed rows (§16.5).
    pub plain_columns: Vec<String>,
    /// Each part of its schema that a row's values can fail (§9.3).
    pub parts: Vec<PartSql>,
    /// Its unique constraints.
    pub unique: Vec<UniqueSql>,
}

/// One part of a table's schema, which SQLite judges by itself: a CHECK, a
/// generated column, or an index with an expression or a condition. A
/// temporary table holds the stored columns, the generated columns the part
/// reads, and the part, so SQLite refuses a row there exactly when the part
/// fails on it (§9.3).
pub struct PartSql {
    /// The part, as a record names it.
    pub part: SchemaPart,
    /// The column and constraint definitions of its table.
    definitions: Vec<String>,
    /// An index part's terms, and its condition if it is partial.
    index: Option<(String, Option<String>)>,
    /// A query that SQLite can't prepare, where the part needs a function or a
    /// collation this open didn't register. Its table isn't made.
    pub unprepared: Option<String>,
}

impl PartSql {
    /// The statements that make the part's temporary table, `table`, whose
    /// rows are numbered in the column `ordinal`, and an index part's index,
    /// `index`. The table has no unique constraint, primary key or foreign
    /// key but that number, and the index isn't unique, so SQLite judges each
    /// row put in it by itself.
    pub fn create(&self, table: &str, index: &str, ordinal: &str) -> String {
        let mut statements = format!(
            "CREATE TEMP TABLE {} ({} INTEGER PRIMARY KEY, {});",
            identifier(table),
            identifier(ordinal),
            self.definitions.join(",")
        );
        if let Some((terms, condition)) = &self.index {
            statements.push_str(&format!(
                "CREATE INDEX temp.{} ON {}({terms})",
                identifier(index),
                identifier(table)
            ));
            if let Some(condition) = condition {
                statements.push_str(&format!(" WHERE {condition}"));
            }
            statements.push(';');
        }
        statements
    }
}

/// The SQL that evaluates one unique constraint.
pub struct UniqueSql {
    /// The constraint as the merge names it.
    pub identity: coven_merge::UniqueConstraint,
    /// The columns the constraint reads.
    pub dependencies: Vec<String>,
    /// The constraint's terms as SQL expressions.
    pub expressions: Vec<String>,
    /// The condition of a partial index, or empty.
    pub predicate: String,
}

/// A unique constraint SQLite indexes by itself.
pub struct AutomaticUnique {
    terms: Vec<String>,
    columns: Vec<String>,
}

impl TableRules {
    /// The rules of `table`, read from its schema.
    pub fn read(db: &StoreSql, table: &TableSchema) -> Result<Self, crate::DbError> {
        let bump = Bump::new();
        let Stmt::CreateTable {
            body:
                CreateTableBody::ColumnsAndConstraints { columns: definitions, constraints, flags },
            ..
        } = stored_statement(&bump, &table.sql)
        else {
            panic!("stored table is not CREATE TABLE")
        };
        let sources = SchemaSource::new(&table.sql).body().parts();
        let mut sources = sources.into_iter();
        let strict = flags.contains(TabFlags::Strict);
        let mut columns = Vec::new();
        let mut plain_columns = Vec::new();
        // The definitions of the columns SQLite stores, and of the ones it
        // computes.
        let mut stored = Vec::new();
        let mut computed = Vec::new();
        let mut checks = Vec::new();
        let mut automatic = Vec::new();
        // Each generated column's expression, by its lowercase name.
        let mut generated = BTreeMap::new();
        for definition in &definitions {
            let column = table
                .columns
                .iter()
                .find(|c| definition.col_name == c.name.as_str())
                .expect("schema column");
            let mut source = sources.next().expect("column source");
            // A STRICT table keeps each value of an ANY column as it is, which
            // a column of no type does; ANY in another table converts text
            // that reads as a number.
            let mut sql = if strict && column.kind.eq_ignore_ascii_case("any") {
                identifier(&column.name)
            } else {
                format!("{} {}", identifier(&column.name), identifier(&column.kind))
            };
            let mut unique = false;
            let mut expression_text = None;
            for constraint in definition.constraints {
                match &constraint.constraint {
                    ColumnConstraint::Check(_) => {
                        let expression = source.node_body(&constraint.constraint);
                        checks.push((
                            check_name(&constraint.name, &expression),
                            expression.text().to_owned(),
                        ));
                    }
                    // A CHECK compares by the column's collation.
                    ColumnConstraint::Collate { collation_name } => {
                        let collation = name(collation_name.0);
                        sql.push_str(&format!(" COLLATE {}", identifier(&collation)));
                    }
                    ColumnConstraint::Generated { .. } => {
                        let expression = source.node_body(&constraint.constraint);
                        expression_text = Some(expression.text().to_owned());
                        generated
                            .insert(column.name.to_ascii_lowercase(), expression.text().to_owned());
                    }
                    ColumnConstraint::Unique(_) => unique = true,
                    _ => {}
                }
            }
            if unique {
                automatic.push(AutomaticUnique {
                    terms: vec![column.name.clone()],
                    columns: vec![column.name.clone()],
                });
            }
            plain_columns.push(sql.clone());
            match expression_text {
                Some(expression) => {
                    sql.push_str(&format!(" AS ({expression})"));
                    computed.push(Computed { column, definition: sql.clone(), expression });
                }
                None => stored.push(sql.clone()),
            }
            columns.push(sql);
        }
        // SQLite also accepts table constraints without commas between them.
        let remainder = sources.map(|s| s.text()).collect::<Vec<_>>().join(",");
        let mut source = SchemaSource::new(&remainder);
        for constraint in constraints.into_iter().flatten() {
            match &constraint.constraint {
                TableConstraint::Check(_, _) => {
                    let expression = source.node_body(&constraint.constraint);
                    checks.push((
                        check_name(&constraint.name, &expression),
                        expression.text().to_owned(),
                    ));
                }
                TableConstraint::Unique { columns, .. } => {
                    let body = source.node_body(&constraint.constraint);
                    let terms = terms(table, columns, &body);
                    let columns =
                        columns.iter().map(|term| automatic_column(table, &term.expr)).collect();
                    automatic.push(AutomaticUnique { terms, columns });
                }
                _ => {}
            }
        }
        // Distinct declarations can share one SQLite autoindex. Keep their
        // identities separately, using the index only to find visible claims.
        let mut indexed = BTreeMap::new();
        for unique in automatic {
            let index = table
                .indices
                .iter()
                .find(|index| index.sql.is_none() && unique.matches(index))
                .expect("UNIQUE declaration's automatic index");
            indexed.insert(
                coven_merge::UniqueConstraint { terms: unique.terms, partial: None },
                index,
            );
        }
        let parts = Parts { table, stored: &stored, computed: &computed, generated: &generated };
        let mut judged = Vec::new();
        for column in &computed {
            judged.push(prepared(db, &parts, parts.generated(column, strict))?);
        }
        for (name, expression) in checks {
            judged.push(prepared(db, &parts, parts.check(name, &expression))?);
        }
        for index in &table.plain_indices {
            let index_sql = IndexSql::read(&bump, &index.sql);
            if let Some(queried) = parts.index(&index.name, &index_sql) {
                judged.push(prepared(db, &parts, queried)?);
            }
        }
        for index in &table.indices {
            let Some(sql) = &index.sql else { continue };
            let index_sql = IndexSql::read(&bump, sql);
            if let Some(queried) = parts.index(&index.name, &index_sql) {
                judged.push(prepared(db, &parts, queried)?);
            }
            let IndexSql { columns, source: body, condition } = index_sql;
            indexed.insert(
                coven_merge::UniqueConstraint {
                    terms: terms(table, columns, &body),
                    partial: condition,
                },
                index,
            );
        }
        let unique = indexed
            .into_iter()
            .map(|(identity, index)| {
                let coven_merge::UniqueConstraint { terms, partial } = identity;
                let expressions: Vec<_> = terms
                    .iter()
                    .zip(&index.columns)
                    .map(|(term, column)| {
                        let expression = match column {
                            Some(column) => identifier(column),
                            None => term.clone(),
                        };
                        // Every unique index term is BINARY (§9.2), but an
                        // expression such as `+title` compares by its column's
                        // collation unless the comparison names the index's.
                        format!("({expression}) COLLATE BINARY")
                    })
                    .collect();
                let sql = format!(
                    "SELECT {} FROM main.{}",
                    expressions.join(","),
                    identifier(&table.name)
                );
                let predicate = partial.clone().unwrap_or_else(|| "1".into());
                let read = db.reads(&format!("{sql} WHERE {predicate}"))?.columns;
                Ok(UniqueSql {
                    identity: coven_merge::UniqueConstraint { terms, partial },
                    dependencies: stored_inputs(db, table, &generated, read)?,
                    expressions,
                    predicate,
                })
            })
            .collect::<Result<_, crate::DbError>>()?;
        Ok(Self { columns, plain_columns, parts: judged, unique })
    }
}

/// One `CREATE INDEX` statement, as its parts.
struct IndexSql<'a> {
    columns: &'a [SortedColumn<'a>],
    /// The indexed terms' source.
    source: SchemaSource<'a>,
    /// The condition of a partial index.
    condition: Option<String>,
}

impl<'a> IndexSql<'a> {
    fn read(bump: &'a Bump, sql: &'a str) -> Self {
        let Stmt::CreateIndex { columns, where_clause, .. } = stored_statement(bump, sql) else {
            panic!("stored index is not CREATE INDEX")
        };
        let mut statement = SchemaSource::new(sql);
        let source = statement.body();
        let condition = where_clause.map(|_| statement.trailing_expression().to_owned());
        Self { columns, source, condition }
    }
}

/// A generated column, as [`Parts`] reads it.
struct Computed<'a> {
    column: &'a crate::schema::SchemaColumn,
    definition: String,
    expression: String,
}

/// Makes the parts of one table's schema.
struct Parts<'a> {
    table: &'a TableSchema,
    stored: &'a [String],
    computed: &'a [Computed<'a>],
    /// Each generated column's expression, by its lowercase name.
    generated: &'a BTreeMap<String, String>,
}

impl Parts<'_> {
    /// The part that computes `column` and refuses a value the column can't
    /// hold.
    fn generated(&self, column: &Computed<'_>, strict: bool) -> Queried {
        let name = &column.column.name;
        let mut own = column.definition.clone();
        if column.column.not_null {
            own.push_str(" NOT NULL");
        }
        // The values a STRICT column takes, once its affinity has converted
        // them.
        let class = match column.column.kind.to_ascii_uppercase().as_str() {
            "INT" | "INTEGER" => Some("integer"),
            "REAL" => Some("real"),
            "TEXT" => Some("text"),
            "BLOB" => Some("blob"),
            _ => None,
        };
        if let Some(class) = class.filter(|_| strict) {
            own.push_str(&format!(" CHECK(typeof({}) IN ('{class}','null'))", identifier(name)));
        }
        Queried {
            part: SchemaPart::GeneratedColumn(name.clone()),
            constraint: Some(own),
            index: None,
            query: self.query(&[&column.expression], None),
        }
    }

    /// The part that judges the CHECK `name`, whose expression is
    /// `expression`.
    fn check(&self, name: String, expression: &str) -> Queried {
        Queried {
            part: SchemaPart::Check(name),
            constraint: Some(format!("CHECK({})", unqualified(expression))),
            index: None,
            query: self.query(&[expression], None),
        }
    }

    /// The part that computes the entry of the index `name`, none for an
    /// index of columns alone, which takes any row.
    fn index(&self, name: &str, index: &IndexSql<'_>) -> Option<Queried> {
        let IndexSql { columns, source, condition } = index;
        let columns: &[SortedColumn<'_>] = columns;
        if condition.is_none()
            && columns.iter().all(|term| indexed_column(self.table, &term.expr).is_some())
        {
            return None;
        }
        let condition = condition.as_deref();
        // A term's collation and order place the entry and can't fail.
        let terms: Vec<_> = columns
            .iter()
            .zip(source.parts())
            .map(|(term, source)| {
                let mut suffix =
                    usize::from(term.order.is_some()) + if term.nulls.is_some() { 2 } else { 0 };
                let mut expr = &term.expr;
                while let Expr::Collate(inner, _) = expr {
                    suffix += 2;
                    expr = inner;
                }
                source.without_suffix(suffix).to_owned()
            })
            .collect();
        let mut expressions: Vec<&str> = terms.iter().map(String::as_str).collect();
        expressions.extend(condition);
        Some(Queried {
            part: SchemaPart::Index(name.to_owned()),
            constraint: None,
            index: Some((terms.join(","), condition.map(unqualified))),
            query: self.query(&expressions[..terms.len()], condition),
        })
    }

    /// The query of `expressions` and `condition` on the table.
    fn query(&self, expressions: &[&str], condition: Option<&str>) -> String {
        let selected: Vec<_> =
            expressions.iter().map(|expression| format!("({expression})")).collect();
        let mut statement =
            format!("SELECT {} FROM main.{}", selected.join(","), identifier(&self.table.name));
        if let Some(condition) = condition {
            statement.push_str(&format!(" WHERE {condition}"));
        }
        statement
    }
}

/// A part as [`Parts`] makes it, with a query of what it reads of the app's
/// table.
struct Queried {
    part: SchemaPart,
    /// The constraint or column that is the part, but for an index.
    constraint: Option<String>,
    index: Option<(String, Option<String>)>,
    query: String,
}

/// The part `queried` of `parts`' table: with the generated columns it reads,
/// or marked unprepared where SQLite can't prepare what it reads.
fn prepared(db: &StoreSql, parts: &Parts<'_>, queried: Queried) -> Result<PartSql, crate::DbError> {
    let Queried { part, constraint, index, query } = queried;
    let reads = |statement: String| match db.reads(&statement) {
        Ok(reads) => Ok(reads.columns),
        Err(error) => Err((statement, crate::DbError::from(error))),
    };
    let walked = reads(query).and_then(|columns| {
        walk_columns(parts.generated, columns, |expression| reads(select(parts.table, expression)))
    });
    let (read, unprepared) = match walked {
        Ok((_, read)) => (read, None),
        // SQLite names a missing function or collation by the primary code it
        // gives other errors of a statement's text, with or without its place.
        Err((
            statement,
            crate::DbError::Sqlite(
                sqlive::rusqlite::Error::SqliteFailure(failure, _)
                | sqlive::rusqlite::Error::SqlInputError { error: failure, .. },
            ),
        )) if failure.extended_code & 0xff == sqlive::rusqlite::ffi::SQLITE_ERROR => {
            (BTreeSet::new(), Some(statement))
        }
        Err((_, error)) => return Err(error),
    };
    let mut definitions = parts.stored.to_vec();
    definitions.extend(
        parts
            .computed
            .iter()
            .filter(|computed| {
                read.contains(&computed.column.name.to_ascii_lowercase())
                    && !matches!(&part, SchemaPart::GeneratedColumn(own) if *own == computed.column.name)
            })
            .map(|computed| computed.definition.clone()),
    );
    definitions.extend(constraint);
    Ok(PartSql { part, definitions, index, unprepared })
}

/// The query of `expression` on `table`.
fn select(table: &TableSchema, expression: &str) -> String {
    format!("SELECT ({expression}) FROM main.{}", identifier(&table.name))
}

/// `expression` with each column's table and database names removed: the
/// temporary table that judges it has another name.
pub fn unqualified(expression: &str) -> String {
    let scanned = sqlive::sql::scan(expression).expect("accepted schema tokens");
    let mut result = String::new();
    let mut kept = 0;
    for pair in scanned.windows(2) {
        if pair[1].0 == TokenType::TK_DOT {
            result.push_str(&expression[kept..pair[0].1.start]);
            kept = pair[1].1.end;
        }
    }
    result.push_str(&expression[kept..]);
    result
}

/// The column of `table` that an index's term `expr` is, under any collation or
/// parentheses, if it is one.
fn indexed_column(table: &TableSchema, mut expr: &Expr<'_>) -> Option<String> {
    loop {
        match expr {
            Expr::Collate(inner, _) => expr = inner,
            Expr::Parenthesized(inner) if inner.len() == 1 => expr = &inner[0],
            _ => return column(table, expr),
        }
    }
}

/// The stored columns `columns` stand for: each generated column counts as
/// the columns its expression reads, through any chain, since it has no cell
/// whose write could date a claim (§9.2). SQLite reports a generated column
/// read, not its inputs.
pub fn stored_inputs(
    db: &StoreSql,
    table: &TableSchema,
    generated: &BTreeMap<String, String>,
    columns: Vec<String>,
) -> Result<Vec<String>, crate::DbError> {
    let (stored, _) = walk_columns(generated, columns, |expression| {
        Ok::<_, crate::DbError>(db.reads(&select(table, expression))?.columns)
    })?;
    Ok(stored)
}

/// Follow `columns` through each generated column among them, whose
/// expression's columns `reads` gives, through any chain: the stored columns
/// they stand for, and the generated ones read on the way, by lowercase name.
fn walk_columns<E>(
    generated: &BTreeMap<String, String>,
    columns: Vec<String>,
    mut reads: impl FnMut(&str) -> Result<Vec<String>, E>,
) -> Result<(Vec<String>, BTreeSet<String>), E> {
    let mut seen = BTreeSet::new();
    let mut stored = Vec::new();
    let mut read = BTreeSet::new();
    let mut pending = columns;
    while let Some(column) = pending.pop() {
        let name = column.to_ascii_lowercase();
        if !seen.insert(name.clone()) {
            continue;
        }
        match generated.get(&name) {
            Some(expression) => {
                pending.extend(reads(expression)?);
                read.insert(name);
            }
            None => stored.push(column),
        }
    }
    Ok((stored, read))
}

impl AutomaticUnique {
    /// Whether `index` is this constraint's.
    pub fn matches(&self, index: &SchemaIndex) -> bool {
        self.columns.len() == index.columns.len()
            && self
                .columns
                .iter()
                .zip(&index.columns)
                .all(|(a, b)| b.as_ref().is_some_and(|b| a.eq_ignore_ascii_case(b)))
    }
}

/// The SQL terms of `columns`, a unique index of `table` as `source` writes it.
pub fn terms(
    table: &TableSchema,
    columns: &[SortedColumn<'_>],
    source: &SchemaSource<'_>,
) -> Vec<String> {
    let parts = source.parts();
    assert_eq!(columns.len(), parts.len(), "AST index terms and source ranges");
    columns
        .iter()
        .zip(parts)
        .map(|(term, source)| match column(table, &term.expr) {
            Some(column) => column,
            None => source
                .without_suffix(
                    usize::from(term.order.is_some()) + if term.nulls.is_some() { 2 } else { 0 },
                )
                .to_owned(),
        })
        .collect()
}

/// The column of `table` that `expr` names, if it is one column.
pub fn column(table: &TableSchema, expr: &Expr<'_>) -> Option<String> {
    let id = match expr {
        Expr::Id(id) => id.0,
        _ => return None,
    };
    // TRUE/FALSE are parsed as identifiers; SQLite resolves them as literals
    // unless the table actually has a column with that name.
    table.columns.iter().find(|c| Name(id) == c.name.as_str()).map(|c| c.name.clone())
}

/// The column of `table` that SQLite indexes for `expr`.
pub fn automatic_column(table: &TableSchema, expr: &Expr<'_>) -> String {
    indexed_column(table, expr).expect("SQLite automatic unique index column")
}

/// The name SQLite reports for a CHECK: its own, or its expression.
pub fn check_name(named: &Option<Name<'_>>, expression: &SchemaSource<'_>) -> String {
    match named {
        Some(named) => name(named.0),
        None => expression.text().trim_ascii().to_owned(),
    }
}

#[cfg(test)]
#[path = "removal_schema_tests.rs"]
mod tests;
