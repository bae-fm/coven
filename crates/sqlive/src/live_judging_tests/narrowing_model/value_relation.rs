//! A relation of values, `SELECT 2 AS key` or the rows of a table whose
//! ids such a relation gives, joined to a table that takes values from
//! another table too: the relation goes before the table, so the table takes
//! both. Sometimes a FROM subquery that a LEFT JOIN adds joins the relation
//! and the table.

use super::{col, eq, item, lit, pick, select, table, term};
use super::{Cond, Core, Item, Join, Out, Query, Source, TABLES};
use crate::random_scopes::Rng;

const JOINED: [&str; 3] = ["a", "b", "c"];

/// One SELECT with neither GROUP BY nor DISTINCT.
fn plain(from: Vec<Item>, conditions: Vec<Cond>, select_: Vec<Out>) -> Core {
    Core { from, conditions, select: select_, group: Vec::new(), distinct: false }
}

/// One or two values as rows of `key`, with no FROM item.
fn values(rng: &mut Rng) -> Query {
    let arms: Vec<Core> = (0..1 + rng.below(2))
        .map(|_| {
            let value = Out::Expr(lit(rng.below(4) as i64), Some("key".to_owned()));
            plain(Vec::new(), Vec::new(), vec![value])
        })
        .collect();
    let ops = vec!["UNION ALL"; arms.len() - 1];
    Query { arms, ops, ..Query::default() }
}

/// A relation of values with one column, `key`.
fn relation(rng: &mut Rng) -> Source {
    let given = values(rng);
    if rng.chance(50) {
        return Source::Query(Box::new(given));
    }
    let shown = plain(
        vec![
            item("v", Source::Query(Box::new(given)), Join::Comma, Vec::new()),
            item(
                "z",
                Source::Table(pick(rng, &TABLES)),
                Join::Inner,
                vec![eq(col("z", "id"), col("v", "key"))],
            ),
        ],
        Vec::new(),
        vec![Out::Expr(col("z", pick(rng, &JOINED)), Some("key".to_owned()))],
    );
    Source::Query(Box::new(select(shown)))
}

pub(super) fn statement(rng: &mut Rng) -> Query {
    let keys = relation(rng);
    let narrowed = pick(rng, &TABLES);
    let keyed = eq(col("k", "key"), col("y", pick(rng, &JOINED)));
    let first = table("x", pick(rng, &TABLES));
    let from_first = col("x", pick(rng, &JOINED));
    let mut show = term::columns("x");
    let from = if rng.chance(50) {
        show.extend(term::columns("y"));
        let on = vec![eq(col("y", pick(rng, &JOINED)), from_first)];
        vec![
            first,
            item("y", Source::Table(narrowed), Join::Inner, on),
            item("k", keys, Join::Inner, vec![keyed]),
        ]
    } else {
        let inside = plain(
            vec![
                item("k", keys, Join::Comma, Vec::new()),
                item("y", Source::Table(narrowed), Join::Inner, vec![keyed]),
            ],
            Vec::new(),
            term::columns("y"),
        );
        show.extend(term::columns("d"));
        let on = vec![eq(col("d", pick(rng, &["id", "a", "b"])), from_first)];
        vec![first, item("d", Source::Query(Box::new(select(inside))), Join::Left, on)]
    };
    let conditions = vec![eq(col("x", pick(rng, &JOINED)), lit(rng.below(4) as i64))];
    select(plain(from, conditions, show))
}
