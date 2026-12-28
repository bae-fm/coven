//! The check that no read's work grows faster than what it reads, and no
//! write's faster than what it changes (`SPEC.md`, section 13). The compiler
//! lists a crate's reads and writes, an app's test runs each of them on stores
//! of growing size and counts SQLite's steps, and [`failures`] says which grow
//! too fast, take too many steps or did not run.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// A read of a crate, as the compiler lists it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeclaredRead {
    /// The read's Rust path: its crate, its modules and its name.
    pub path: String,
    /// The parameters its statements bind.
    pub parameters: Vec<DeclaredParameter>,
    /// Its one statement, or a statement for each variant of its choice.
    pub statements: Vec<DeclaredStatement>,
}

/// A parameter that a read's statements bind.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeclaredParameter {
    /// Its name, with no `:`.
    pub name: String,
    /// Its Rust type, as the read's header writes it.
    pub ty: String,
}

/// A statement of a read.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeclaredStatement {
    /// The variant of the read's choice that it is for, or none for a read
    /// that takes no choice.
    pub variant: Option<String>,
    /// The SQL that the read runs.
    pub sql: String,
}

/// A write of a crate, as the compiler lists it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeclaredWrite {
    /// The write's Rust path: its crate, its modules and its name.
    pub path: String,
    /// The SQL that it runs.
    pub sql: String,
}

/// One statement of one read, or a write.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StatementName {
    /// The read's or the write's Rust path.
    pub path: String,
    /// The variant of a read's choice.
    pub variant: Option<String>,
}

impl fmt::Display for StatementName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.variant {
            Some(variant) => write!(formatter, "{} by {variant}", self.path),
            None => formatter.write_str(&self.path),
        }
    }
}

/// The runs of each statement on stores that differ in one count.
#[derive(Clone, Debug)]
pub struct Series {
    /// What the stores have more and more of, as a failure names it.
    pub of: String,
    /// How many of it a store of the app can have: as many as the last store
    /// here, or more.
    pub reaches: usize,
    /// The stores: two or more, each larger than the one before it.
    pub stores: Vec<StoreRun>,
}

/// The run of each statement on one store.
#[derive(Clone, Debug)]
pub struct StoreRun {
    /// How many the store has of what its series grows, one or more.
    pub size: usize,
    /// What each statement's run took and returned, or why it did not run.
    pub ran: BTreeMap<StatementName, Result<Ran, String>>,
}

/// What one run of a statement took and returned, or a write's runs together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ran {
    /// The steps SQLite took.
    pub steps: usize,
    /// The rows it returned, or a write's rows that it changed.
    pub rows: usize,
}

/// What the check lets one read or write do that it lets no other do, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowance {
    /// The read's or the write's Rust path.
    pub path: &'static str,
    /// What it may do.
    pub allows: Allows,
    /// Why.
    pub reason: &'static str,
}

/// What an allowance lets a read or a write do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allows {
    /// Take steps that grow as much as the stores of the series that grows
    /// this, though it returns no more rows: a count of the store's albums, or
    /// one album's tracks as one JSON column. It may take more than the most
    /// steps at the size that the series reaches, but not on the test's
    /// stores.
    GrowthWith(&'static str),
    /// Take more than the most steps of a read or a write on the test's stores.
    MoreSteps,
    /// Return no row on any store, or change none.
    NoRows,
}

impl fmt::Display for Allows {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GrowthWith(of) => write!(formatter, "growth with {of}"),
            Self::MoreSteps => formatter.write_str("more steps"),
            Self::NoRows => formatter.write_str("no rows"),
        }
    }
}

/// Why a read, a write or the test itself fails the check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GrowthFailure {
    /// The test gave no series, so it measured no statement.
    NoSeries,
    /// A series has fewer than two stores, an empty one, or one no larger
    /// than the store before it, so it shows no growth.
    NoGrowth {
        /// What the series grows.
        of: String,
    },
    /// A series has a store with more than the series says an app's store can
    /// have, so what it says is wrong.
    PastReach {
        /// What the series grows.
        of: String,
        /// How many of it the store has.
        size: usize,
        /// How many the series says a store can have.
        reaches: usize,
    },
    /// A series has no run of the statement on one of its stores.
    NotRun {
        /// The statement.
        statement: StatementName,
        /// What the series grows.
        of: String,
    },
    /// The statement did not run.
    Failed {
        /// The statement.
        statement: StatementName,
        /// What the series grows.
        of: String,
        /// Why.
        reason: String,
    },
    /// The statement returned or changed no row on any store, so its steps
    /// don't show what it costs. A value that the test binds may name nothing.
    NoRows {
        /// The statement.
        statement: StatementName,
    },
    /// The statement took more steps than a read or a write may.
    TooManySteps {
        /// The statement.
        statement: StatementName,
        /// What the series grows.
        of: String,
        /// How many of it the store had.
        size: usize,
        /// The steps it took.
        steps: usize,
    },
    /// The statement returned or changed no more rows on the last store than on
    /// the one before it, and at the rate its steps grew between them it takes
    /// more than a read or a write may on a store of the size that the app's can
    /// reach.
    TooManyStepsAtReach {
        /// The statement.
        statement: StatementName,
        /// What the series grows.
        of: String,
        /// How many of it such a store has.
        size: usize,
        /// The steps the statement would take there.
        steps: usize,
    },
    /// The statement's steps grew faster than its rows, or than its allowance
    /// lets them.
    GrewTooFast {
        /// The statement.
        statement: StatementName,
        /// What the series grows.
        of: String,
        /// The sizes of the two stores.
        sizes: (usize, usize),
        /// The steps on each.
        steps: (usize, usize),
    },
    /// An allowance gives no reason, names no read, no write or no series of
    /// the test, or its read or write passes without it.
    NeedlessAllowance {
        /// The read's or the write's path, as the allowance gives it.
        path: String,
        /// What it allows.
        allows: Allows,
    },
}

impl fmt::Display for GrowthFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSeries => formatter.write_str("the test gave no series of stores"),
            Self::NoGrowth { of } => {
                write!(formatter, "the series of {of} needs two or more stores that grow")
            }
            Self::PastReach { of, size, reaches } => write!(
                formatter,
                "the series of {of} says that a store can have {reaches}, and has one with {size}"
            ),
            Self::NotRun { statement, of } => {
                write!(formatter, "{statement}: no run with more {of}")
            }
            Self::Failed { statement, of, reason } => {
                write!(formatter, "{statement}: failed with more {of}: {reason}")
            }
            Self::NoRows { statement } => {
                write!(formatter, "{statement}: returned or changed no row on any store")
            }
            Self::TooManySteps { statement, of, size, steps } => {
                write!(formatter, "{statement}: {steps} steps with {size} {of}")
            }
            Self::TooManyStepsAtReach { statement, of, size, steps } => {
                write!(formatter, "{statement}: would take {steps} steps with {size} {of}")
            }
            Self::GrewTooFast { statement, of, sizes, steps } => write!(
                formatter,
                "{statement}: {} steps with {} {of}, {} with {}",
                steps.0, sizes.0, steps.1, sizes.1
            ),
            Self::NeedlessAllowance { path, allows } => write!(
                formatter,
                "the allowance of {allows} for {path} gives no reason, names no statement or \
                 no series of the test, or the statement passes without it"
            ),
        }
    }
}

/// Steps below which a statement's growth is not judged. A statement this
/// short spends most of its steps on starting.
const JUDGED_FROM: usize = 1_000;

/// How far a statement's steps may exceed the growth of its rows. A sort takes
/// more steps for each row when it has more rows, and SQLite chooses another
/// plan for a larger table.
const SLACK: usize = 2;

/// Why `statements` fail the check: each that `series` has no run of, that
/// failed or that returned or changed no row, that takes more than `most_steps`
/// on a store of the series or would on one of the size that the series
/// reaches, or whose steps grow faster than its rows, unless one of
/// `allowances` lets its read or write do so; each allowance that nothing
/// needs; and a series that shows no growth.
#[must_use]
pub fn failures(
    statements: impl IntoIterator<Item = StatementName>,
    series: &[Series],
    most_steps: usize,
    allowances: &[Allowance],
) -> Vec<GrowthFailure> {
    if series.is_empty() {
        return vec![GrowthFailure::NoSeries];
    }
    let mut found: Vec<GrowthFailure> = series.iter().filter_map(Series::fault).collect();
    if !found.is_empty() {
        return found;
    }
    let mut allowed = Allowed { allowances, used: BTreeSet::new() };
    for statement in statements {
        let mut ran = Vec::new();
        for series in series {
            match series.runs_of(&statement) {
                Ok(runs) => ran.push((series, runs)),
                Err(failure) => found.push(failure),
            }
        }
        if ran.len() == series.len()
            && ran.iter().flat_map(|(_, runs)| runs).all(|(_, ran)| ran.rows == 0)
            && !allowed.lets(&statement.path, |allows| allows == Allows::NoRows)
        {
            found.push(GrowthFailure::NoRows { statement: statement.clone() });
        }
        for (series, runs) in &ran {
            let measured: Vec<GrowthFailure> = series
                .too_many_steps(&statement, runs, most_steps, &mut allowed)
                .into_iter()
                .chain(series.too_much_growth(&statement, runs, &mut allowed))
                .collect();
            // Judged either way, since the read uses its allowance of growth
            // here. A failure on the test's stores already names the statement.
            let at_reach =
                series.too_many_steps_at_reach(&statement, runs, most_steps, &mut allowed);
            if measured.is_empty() {
                found.extend(at_reach);
            }
            found.extend(measured);
        }
    }
    found.extend(allowed.needless());
    found
}

/// The app's allowances, with those that a statement has needed.
struct Allowed<'a> {
    allowances: &'a [Allowance],
    used: BTreeSet<usize>,
}

impl Allowed<'_> {
    /// Whether an allowance with a reason lets the read or write at `path`
    /// do what `allows` picks, which it needs.
    fn lets(&mut self, path: &str, allows: impl Fn(Allows) -> bool) -> bool {
        let position = self.allowances.iter().position(|allowance| {
            allowance.path == path && allows(allowance.allows) && !allowance.reason.is_empty()
        });
        self.used.extend(position);
        position.is_some()
    }

    /// The allowances that no statement needed.
    fn needless(&self) -> impl Iterator<Item = GrowthFailure> + '_ {
        self.allowances
            .iter()
            .enumerate()
            .filter(|(position, _)| !self.used.contains(position))
            .map(|(_, allowance)| GrowthFailure::NeedlessAllowance {
                path: allowance.path.into(),
                allows: allowance.allows,
            })
    }
}

impl DeclaredRead {
    /// The names of the read's statements.
    pub fn statement_names(&self) -> impl Iterator<Item = StatementName> + '_ {
        self.statements.iter().map(|statement| StatementName {
            path: self.path.clone(),
            variant: statement.variant.clone(),
        })
    }
}

impl DeclaredWrite {
    /// The write's name.
    pub fn name(&self) -> StatementName {
        StatementName { path: self.path.clone(), variant: None }
    }
}

impl Series {
    /// What keeps the series from showing how a statement's steps grow.
    fn fault(&self) -> Option<GrowthFailure> {
        let of = self.of.clone();
        if !self.grows() {
            return Some(GrowthFailure::NoGrowth { of });
        }
        let past = self.stores.iter().find(|store| store.size > self.reaches)?;
        Some(GrowthFailure::PastReach { of, size: past.size, reaches: self.reaches })
    }

    /// Whether the series has two or more stores, none of them empty, each
    /// larger than the one before it.
    fn grows(&self) -> bool {
        self.stores.len() > 1
            && self.stores[0].size > 0
            && self.stores.windows(2).all(|pair| pair[0].size < pair[1].size)
    }

    /// The run of `statement` on each store, by the store's size.
    fn runs_of(&self, statement: &StatementName) -> Result<Vec<(usize, Ran)>, GrowthFailure> {
        let of = || self.of.clone();
        self.stores
            .iter()
            .map(|store| match store.ran.get(statement) {
                Some(Ok(ran)) => Ok((store.size, *ran)),
                Some(Err(reason)) => Err(GrowthFailure::Failed {
                    statement: statement.clone(),
                    of: of(),
                    reason: reason.clone(),
                }),
                None => Err(GrowthFailure::NotRun { statement: statement.clone(), of: of() }),
            })
            .collect()
    }

    /// The first of `runs` that takes more than `most_steps`.
    fn too_many_steps(
        &self,
        statement: &StatementName,
        runs: &[(usize, Ran)],
        most_steps: usize,
        allowed: &mut Allowed<'_>,
    ) -> Option<GrowthFailure> {
        let &(size, Ran { steps, .. }) = runs.iter().find(|(_, ran)| ran.steps > most_steps)?;
        (!allowed.lets(&statement.path, |allows| allows == Allows::MoreSteps)).then(|| {
            GrowthFailure::TooManySteps {
                statement: statement.clone(),
                of: self.of.clone(),
                size,
                steps,
            }
        })
    }

    /// The steps that the statement would take on a store of the size that the
    /// series reaches, when they are more than `most_steps`: as many more for
    /// each thing added as between the last two of `runs`. A statement that
    /// returned or changed more rows on the last store takes its steps for those.
    fn too_many_steps_at_reach(
        &self,
        statement: &StatementName,
        runs: &[(usize, Ran)],
        most_steps: usize,
        allowed: &mut Allowed<'_>,
    ) -> Option<GrowthFailure> {
        let [.., (small, before), (large, after)] = runs else {
            unreachable!("a series that grows has two or more stores")
        };
        if after.rows > before.rows {
            return None;
        }
        let added = after.steps.saturating_sub(before.steps) * (self.reaches - large);
        let steps = after.steps + added / (large - small);
        (steps > most_steps && !self.lets_growth(statement, allowed)).then(|| {
            GrowthFailure::TooManyStepsAtReach {
                statement: statement.clone(),
                of: self.of.clone(),
                size: self.reaches,
                steps,
            }
        })
    }

    /// Whether an allowance lets the statement's steps grow as the stores do.
    fn lets_growth(&self, statement: &StatementName, allowed: &mut Allowed<'_>) -> bool {
        allowed.lets(
            &statement.path,
            |allows| matches!(allows, Allows::GrowthWith(of) if of == self.of),
        )
    }

    /// The first two of `runs` between which the steps grow faster than the
    /// rows, or than the stores where an allowance lets them grow so.
    fn too_much_growth(
        &self,
        statement: &StatementName,
        runs: &[(usize, Ran)],
        allowed: &mut Allowed<'_>,
    ) -> Option<GrowthFailure> {
        // steps after / steps before > SLACK * large / small.
        let outgrows = |before: Ran, after: Ran, small: usize, large: usize| {
            after.steps * small > SLACK * before.steps.max(JUDGED_FROM) * large
        };
        let faster_than_rows = |pair: &&[(usize, Ran)]| {
            let ((_, before), (_, after)) = (pair[0], pair[1]);
            // A read that returns fewer rows still takes no fewer steps.
            let rows = before.rows.max(1);
            outgrows(before, after, rows, after.rows.max(rows))
        };
        let faster_than_the_stores = |pair: &&[(usize, Ran)]| {
            let ((small, before), (large, after)) = (pair[0], pair[1]);
            faster_than_rows(pair) && outgrows(before, after, small, large)
        };
        let mut pair = runs.windows(2).find(faster_than_rows)?;
        if self.lets_growth(statement, allowed) {
            pair = runs.windows(2).find(faster_than_the_stores)?;
        }
        Some(GrowthFailure::GrewTooFast {
            statement: statement.clone(),
            of: self.of.clone(),
            sizes: (pair[0].0, pair[1].0),
            steps: (pair[0].1.steps, pair[1].1.steps),
        })
    }
}

#[cfg(test)]
#[path = "growth_tests.rs"]
mod tests;
