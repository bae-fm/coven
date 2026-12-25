//! The equalities of `carry` with the tables they carry terms between behind
//! FROM subqueries, as `or_derived::wrapped` puts them there, and a window
//! query joined to a subquery that marks its table's rows with a LEFT JOIN.

use super::{col, eq, item, lit, out, pick, select, table};
use super::{Cond, Core, Join, Out, Query, Source, TABLES};
use crate::random_scopes::Rng;

/// A window query joined to a subquery whose table a LEFT JOIN marks, in
/// either order. The mark's condition leaves out no row of the subquery, so
/// the subquery's table takes its values from the window query's rows, unless
/// a condition on the mark makes the join an inner join.
fn marked_rows_of_a_window(rng: &mut Rng) -> Query {
    let numbered = select(Core {
        from: vec![table("e", pick(rng, &TABLES))],
        conditions: vec![eq(col("e", "a"), lit(rng.below(4) as i64))],
        select: vec![
            out(col("e", "id")),
            Out::RowNumber(Vec::new(), vec![(col("e", "id"), false)], Some("r0".to_owned())),
        ],
        group: Vec::new(),
        distinct: false,
    });
    let mark = select(Core {
        from: vec![table("g", pick(rng, &TABLES))],
        conditions: vec![Cond::Null(col("g", "id"), true)],
        select: vec![out(col("g", "id"))],
        group: Vec::new(),
        distinct: false,
    });
    let on = vec![eq(col("m", "id"), col("f", "id"))];
    let inner = if rng.chance(30) {
        vec![eq(col("m", "id"), lit(rng.below(4) as i64))]
    } else {
        Vec::new()
    };
    let marked = select(Core {
        from: vec![
            table("f", pick(rng, &TABLES)),
            item("m", Source::Query(Box::new(mark)), Join::Left, on),
        ],
        conditions: inner,
        select: vec![out(col("f", "id")), out(col("f", "a"))],
        group: Vec::new(),
        distinct: false,
    });
    let mut from = vec![("w", numbered), ("d", marked)];
    if rng.chance(50) {
        from.reverse();
    }
    let joined = eq(col("d", "a"), col("w", "id"));
    let from = from
        .into_iter()
        .enumerate()
        .map(|(position, (alias, query))| {
            let source = Source::Query(Box::new(query));
            match position {
                0 => item(alias, source, Join::Comma, Vec::new()),
                _ => item(alias, source, Join::Inner, vec![joined.clone()]),
            }
        })
        .collect();
    select(Core {
        from,
        conditions: Vec::new(),
        select: vec![out(col("w", "id")), out(col("w", "r0")), out(col("d", "id"))],
        group: Vec::new(),
        distinct: false,
    })
}

pub(super) fn statement(rng: &mut Rng) -> Query {
    if rng.chance(25) {
        return marked_rows_of_a_window(rng);
    }
    let query = super::carry::statement(rng);
    super::or_derived::wrapped(rng, query)
}
