//! Removal constraints from SQLite's schema AST, with original expression text.

use crate::schema::{SchemaIndex, TableSchema};
use crate::schema_source::SchemaSource;
use crate::schema_sql::stored_statement;
use crate::sqlite::StoreSql;
use sqlite3_parser::{
    ast::{ColumnConstraint, CreateTableBody, Expr, Name, SortedColumn, Stmt, TableConstraint},
    Bump,
};
use sqlive::sql::{identifier, name};

/// What one synced table's CHECKs, unique values and references require.
pub struct TableRules {
    /// The table's columns.
    pub columns: Vec<String>,
    /// Each CHECK's name and expression.
    pub checks: Vec<(String, String)>,
    /// Its unique constraints.
    pub unique: Vec<UniqueSql>,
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
            body: CreateTableBody::ColumnsAndConstraints { columns: definitions, constraints, .. },
            ..
        } = stored_statement(&bump, &table.sql)
        else {
            panic!("stored table is not CREATE TABLE")
        };
        let sources = SchemaSource::new(&table.sql).body().parts();
        let mut sources = sources.into_iter();
        let mut columns = Vec::new();
        let mut checks = Vec::new();
        let mut automatic = Vec::new();
        // Each generated column's expression, by its lowercase name.
        let mut generated = std::collections::BTreeMap::new();
        for definition in &definitions {
            let column = table
                .columns
                .iter()
                .find(|c| definition.col_name == c.name.as_str())
                .expect("schema column");
            let mut source = sources.next().expect("column source");
            let mut sql = format!("{} {}", identifier(&column.name), identifier(&column.kind));
            let mut unique = false;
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
                        sql.push_str(&format!(" AS ({})", expression.text()));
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
        let mut indexed = std::collections::BTreeMap::new();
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
        for index in &table.indices {
            let Some(sql) = &index.sql else { continue };
            let Stmt::CreateIndex { columns, where_clause, .. } = stored_statement(&bump, sql)
            else {
                panic!("stored index is not CREATE INDEX")
            };
            let mut source = SchemaSource::new(sql);
            let body = source.body();
            indexed.insert(
                coven_merge::UniqueConstraint {
                    terms: terms(table, columns, &body),
                    partial: where_clause.map(|_| source.trailing_expression().to_owned()),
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
        Ok(Self { columns, checks, unique })
    }
}

/// The stored columns `columns` stand for: each generated column counts as
/// the columns its expression reads, through any chain, since it has no cell
/// whose write could date a claim (§9.2). SQLite reports a generated column
/// read, not its inputs.
pub fn stored_inputs(
    db: &StoreSql,
    table: &TableSchema,
    generated: &std::collections::BTreeMap<String, String>,
    columns: Vec<String>,
) -> Result<Vec<String>, crate::DbError> {
    let mut seen = std::collections::BTreeSet::new();
    let mut stored = Vec::new();
    let mut pending = columns;
    while let Some(column) = pending.pop() {
        if !seen.insert(column.to_ascii_lowercase()) {
            continue;
        }
        match generated.get(&column.to_ascii_lowercase()) {
            Some(expression) => pending.extend(
                db.reads(&format!("SELECT ({expression}) FROM main.{}", identifier(&table.name)))?
                    .columns,
            ),
            None => stored.push(column),
        }
    }
    Ok(stored)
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
pub fn automatic_column(table: &TableSchema, mut expr: &Expr<'_>) -> String {
    loop {
        match expr {
            Expr::Collate(inner, _) => expr = inner,
            Expr::Parenthesized(inner) if inner.len() == 1 => expr = &inner[0],
            _ => return column(table, expr).expect("SQLite automatic unique index column"),
        }
    }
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
