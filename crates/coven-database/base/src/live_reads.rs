//! What a live query reads on each request: compiled statements alone, so no
//! statement takes its values from another's rows in Rust (§4, api.md E4).

use crate::DbError;
use sqlive::rusqlite::Row;
use sqlive::{LiveStatement, Values};
use sqlive_compose::Read;

/// What a live query reads on each request and returns: a read the app's
/// build compiled (`read!`), which returns its rows, one whose rows read as
/// another type (`ReadAs`), a read of coven's own tables (`CovenRead`), one
/// of these only when there is a request, which returns the request with its
/// rows (`Maybe`), or two of these, another pair included, that read one
/// snapshot (`Both`), which return each one's rows.
/// coven implements it for those alone, and for its own tests' SQL
/// (`LiveSql`).
pub trait LiveReads: sealed::Sealed + Send + Sync + 'static {
    /// The rows the reads return.
    type Rows: Send + 'static;

    /// The rows the statements have read, before they make `Rows`.
    #[doc(hidden)]
    type Taken: Default;

    /// The statements to run, in order, each with its values and with what
    /// takes its rows into `taken`, or the error of a value that doesn't
    /// bind.
    #[doc(hidden)]
    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError>;

    /// What the reads return, made of the rows taken.
    #[doc(hidden)]
    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError>;
}

/// One of the statements a read runs, with what takes each row it reads.
#[doc(hidden)]
pub type Reading<'a> =
    (LiveStatement<'a>, Box<dyn FnMut(&Row<'_>) -> sqlive::rusqlite::Result<()> + 'a>);

/// How a read makes a `T` of each row it reads.
type RowReader<T> = Box<dyn Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync>;

/// What runs statements on one snapshot and hands each row to `each` with its
/// statement's place in the list.
pub type Run<'a> = &'a mut dyn FnMut(
    &[LiveStatement<'_>],
    &mut dyn FnMut(usize, &Row<'_>) -> sqlive::rusqlite::Result<()>,
) -> Result<(), DbError>;

/// What `reads` returns: `run` gets all their statements in one call, so they
/// read one snapshot. Reads with no statement don't call `run`.
pub fn run_reads<S: LiveReads>(reads: &S, run: Run<'_>) -> Result<S::Rows, DbError> {
    let mut taken = S::Taken::default();
    {
        let (statements, mut takers): (Vec<_>, Vec<_>) =
            reads.statements(&mut taken)?.into_iter().unzip();
        if !statements.is_empty() {
            run(&statements, &mut |place, row| takers[place](row))?;
        }
    }
    reads.rows(taken)
}

/// `statement`, each of whose rows `read` reads into `rows`.
fn reading<'a, T>(
    statement: LiveStatement<'a>,
    rows: &'a mut Vec<T>,
    read: impl Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + 'a,
) -> Reading<'a> {
    (
        statement,
        Box::new(move |row| {
            rows.push(read(row)?);
            Ok(())
        }),
    )
}

/// The statement of `read` with the values it binds.
fn statement<Q: Read>(read: &Q) -> Result<LiveStatement<'static>, DbError> {
    let values = Values::named(&read.params()).map_err(DbError::from)?;
    Ok(LiveStatement::compiled(read.compiled(), values))
}

impl<Q> LiveReads for Q
where
    Q: Read + Send + Sync + 'static,
    Q::Row: Send + 'static,
{
    type Rows = Vec<Q::Row>;
    type Taken = Vec<Q::Row>;

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        Ok(vec![reading(statement(self)?, taken, Q::read)])
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        Ok(taken)
    }
}

/// Two reads that a live query reads on one snapshot, such as a concern's read
/// that is too large for SQLite to prepare as one statement, or a window of a
/// list and the number of rows before it, which two different statements
/// read.
#[derive(Clone, Debug, PartialEq)]
pub struct Both<A, B>(pub A, pub B);

impl<A: LiveReads, B: LiveReads> LiveReads for Both<A, B> {
    type Rows = (A::Rows, B::Rows);
    type Taken = (A::Taken, B::Taken);

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        let mut statements = self.0.statements(&mut taken.0)?;
        statements.extend(self.1.statements(&mut taken.1)?);
        Ok(statements)
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        Ok((self.0.rows(taken.0)?, self.1.rows(taken.1)?))
    }
}

/// `values`, bound in order, for a `CovenRead`.
#[doc(hidden)]
pub fn bound(values: &[&dyn sqlive::rusqlite::ToSql]) -> Result<Values, DbError> {
    Ok(Values::positional(values)?)
}

/// No values, for a `CovenRead` whose SELECT binds none.
#[doc(hidden)]
pub fn unbound() -> Result<Values, DbError> {
    Ok(Values::Positional(Vec::new()))
}

/// One of coven's own SELECTs, which may read its tables that app SQL can't:
/// its SQL, the values it binds, how each row reads, and what the rows make,
/// which a one-shot read and a live query (`subscribe`) both read. Only
/// coven's crates make one, as `Invite::live` does for `coven_invites`.
pub struct CovenRead<T, U> {
    sql: String,
    values: Box<dyn Fn() -> Result<Values, DbError> + Send + Sync>,
    row: RowReader<T>,
    finish: Box<dyn Fn(Vec<T>) -> Result<U, DbError> + Send + Sync>,
}

impl<T: 'static> CovenRead<T, Vec<T>> {
    /// `sql`, bound to what `values` gives, whose rows `row` reads.
    #[doc(hidden)]
    pub fn new(
        sql: impl Into<String>,
        values: impl Fn() -> Result<Values, DbError> + Send + Sync + 'static,
        row: impl Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync + 'static,
    ) -> Self {
        Self { sql: sql.into(), values: Box::new(values), row: Box::new(row), finish: Box::new(Ok) }
    }

    /// The read of the first row alone, which fails with `QueryReturnedNoRows`
    /// when there is none, as `query_row` does.
    #[doc(hidden)]
    pub fn one(self) -> CovenRead<T, T> {
        self.then(first)
    }
}

impl<T: 'static, U: 'static> CovenRead<T, U> {
    /// The read whose result `then` makes of this one's.
    #[doc(hidden)]
    pub fn then<V>(
        self,
        then: impl Fn(U) -> Result<V, DbError> + Send + Sync + 'static,
    ) -> CovenRead<T, V> {
        let finish = self.finish;
        CovenRead {
            sql: self.sql,
            values: self.values,
            row: self.row,
            finish: Box::new(move |rows| then(finish(rows)?)),
        }
    }
}

/// What `reads` returns, read once on `db` inside its transaction, as a live
/// query reads it on each run.
pub fn once<S: LiveReads>(reads: &S, db: &crate::sqlite::StoreSql) -> Result<S::Rows, DbError> {
    run_reads(reads, &mut |statements, each| {
        for (index, statement) in statements.iter().enumerate() {
            db.once_rows(statement, |row| each(index, row))?;
        }
        Ok(())
    })
}

impl<T: Send + 'static, U: Send + 'static> LiveReads for CovenRead<T, U> {
    type Rows = U;
    type Taken = Vec<T>;

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        let statement = LiveStatement::host(&self.sql, (self.values)()?);
        Ok(vec![reading(statement, taken, &self.row)])
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        (self.finish)(taken)
    }
}

/// A read the app's build compiled whose rows read as `R`: a list that one of
/// several statements reads, as its sort picks, each with its own row type,
/// reads its rows as one type whichever statement the request picks.
pub struct ReadAs<R> {
    statement: Box<dyn Fn() -> Result<LiveStatement<'static>, DbError> + Send + Sync>,
    row: RowReader<R>,
}

impl<R: 'static> ReadAs<R> {
    /// `read`'s rows, each made an `R` by `row`. A value of `read`'s that
    /// doesn't bind fails the run, as it does for `read` alone.
    pub fn new<Q>(read: Q, row: impl Fn(Q::Row) -> R + Send + Sync + 'static) -> Self
    where
        Q: Read + Send + Sync + 'static,
        Q::Row: Send + 'static,
    {
        Self {
            statement: Box::new(move || statement(&read)),
            row: Box::new(move |columns| Ok(row(Q::read(columns)?))),
        }
    }
}

impl<R: Send + 'static> LiveReads for ReadAs<R> {
    type Rows = Vec<R>;
    type Taken = Vec<R>;

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        Ok(vec![reading((self.statement)()?, taken, &self.row)])
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        Ok(taken)
    }
}

/// A read that runs only when there is a request: a request with nothing to
/// read, such as a detail pane with nothing selected, reads nothing and
/// returns `None`, and the query runs again only for a new request. A
/// request returns its rows together with the request, so the caller has
/// neither without the other.
#[derive(Clone, Debug, PartialEq)]
pub struct Maybe<Q, S>(Option<(Q, S)>);

impl<Q, S> Maybe<Q, S> {
    /// The read `read` makes of `request`, or none when there is no request.
    pub fn new(request: Option<Q>, read: impl FnOnce(&Q) -> S) -> Self {
        Self(request.map(|request| {
            let reads = read(&request);
            (request, reads)
        }))
    }

    /// The read `read` makes of `request`, or none when there is no request,
    /// or the error that `read` fails with.
    pub fn try_new<E>(
        request: Option<Q>,
        read: impl FnOnce(&Q) -> Result<S, E>,
    ) -> Result<Self, E> {
        let Some(request) = request else { return Ok(Self(None)) };
        let reads = read(&request)?;
        Ok(Self(Some((request, reads))))
    }
}

impl<Q: Clone + Send + Sync + 'static, S: LiveReads> LiveReads for Maybe<Q, S> {
    type Rows = Option<(Q, S::Rows)>;
    type Taken = S::Taken;

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        match &self.0 {
            Some((_, reads)) => reads.statements(taken),
            None => Ok(Vec::new()),
        }
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        let Some((request, reads)) = &self.0 else { return Ok(None) };
        Ok(Some((request.clone(), reads.rows(taken)?)))
    }
}

/// The app's SELECT `sql`, which sqlive plans as it first runs it, with the
/// values it binds, how its rows read and what the read returns of them: a
/// live query for coven's own tests of its live queries, which compile no
/// statement.
#[cfg(any(test, feature = "test-utils"))]
pub struct LiveSql<T, U = Vec<T>> {
    statement: TestStatement,
    values: Values,
    row: RowReader<T>,
    finish: Box<dyn Fn(Vec<T>) -> Result<U, DbError> + Send + Sync>,
}

#[cfg(any(test, feature = "test-utils"))]
impl<T: 'static> LiveSql<T> {
    /// `sql`, bound to `values` by position, whose rows `row` reads.
    ///
    /// # Panics
    ///
    /// Panics when a value's `ToSql` fails, as a test's own value doesn't.
    pub fn new(
        sql: impl Into<String>,
        values: &[&dyn sqlive::rusqlite::ToSql],
        row: impl Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync + 'static,
    ) -> Self {
        let values = Values::positional(values).expect("a test's values bind");
        let statement = TestStatement::App(sql.into());
        Self { statement, values, row: Box::new(row), finish: Box::new(Ok) }
    }

    /// `statement`, which a build compiled and binds no value, whose rows
    /// `row` reads.
    pub fn compiled(
        statement: sqlive::CompiledStatement,
        row: impl Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync + 'static,
    ) -> Self {
        let values = Values::Positional(Vec::new());
        let statement = TestStatement::Compiled(statement);
        Self { statement, values, row: Box::new(row), finish: Box::new(Ok) }
    }

    /// `sql`, which binds no value, whose rows `row` reads.
    pub fn of(
        sql: impl Into<String>,
        row: impl Fn(&Row<'_>) -> sqlive::rusqlite::Result<T> + Send + Sync + 'static,
    ) -> Self {
        Self::new(sql, &[], row)
    }

    /// The read of the first row alone, which fails with `QueryReturnedNoRows`
    /// when there is none, as `query_row` does.
    pub fn one(self) -> LiveSql<T, T> {
        let finish = Box::new(first);
        LiveSql { statement: self.statement, values: self.values, row: self.row, finish }
    }
}

/// The statement of a `LiveSql`: the app's SQL, which sqlive plans as it
/// first runs it, or a statement a build compiled.
#[cfg(any(test, feature = "test-utils"))]
enum TestStatement {
    App(String),
    Compiled(sqlive::CompiledStatement),
}

/// The first of `rows`, or `QueryReturnedNoRows` when there is none.
fn first<T>(rows: Vec<T>) -> Result<T, DbError> {
    Ok(rows.into_iter().next().ok_or(sqlive::rusqlite::Error::QueryReturnedNoRows)?)
}

#[cfg(any(test, feature = "test-utils"))]
impl<T: Send + 'static, U: Send + 'static> LiveReads for LiveSql<T, U> {
    type Rows = U;
    type Taken = Vec<T>;

    fn statements<'a>(&'a self, taken: &'a mut Self::Taken) -> Result<Vec<Reading<'a>>, DbError> {
        let values = self.values.clone();
        let statement = match &self.statement {
            TestStatement::App(sql) => LiveStatement::app(sql, values),
            TestStatement::Compiled(statement) => LiveStatement::compiled(*statement, values),
        };
        Ok(vec![reading(statement, taken, &self.row)])
    }

    fn rows(&self, taken: Self::Taken) -> Result<Self::Rows, DbError> {
        (self.finish)(taken)
    }
}

mod sealed {
    /// Keeps `LiveReads` to the reads coven implements it for.
    pub trait Sealed {}

    impl<Q: sqlive_compose::Read> Sealed for Q {}
    impl<A, B> Sealed for super::Both<A, B> {}
    impl<Q, S> Sealed for super::Maybe<Q, S> {}
    impl<R> Sealed for super::ReadAs<R> {}
    impl<T, U> Sealed for super::CovenRead<T, U> {}
    #[cfg(any(test, feature = "test-utils"))]
    impl<T, U> Sealed for super::LiveSql<T, U> {}
}
