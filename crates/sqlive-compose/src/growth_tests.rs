use super::*;

const MOST_STEPS: usize = 400_000;

fn statement(path: &str) -> StatementName {
    StatementName { path: path.into(), variant: None }
}

/// The series of stores with `sizes` of `of`, on which `app::Tracks` takes
/// `steps` and returns `rows`.
fn series<const N: usize>(
    of: &str,
    sizes: [usize; N],
    steps: [usize; N],
    rows: [usize; N],
) -> Series {
    let stores = (0..N).map(|at| StoreRun {
        size: sizes[at],
        ran: BTreeMap::from([(
            statement("app::Tracks"),
            Ok(Ran { steps: steps[at], rows: rows[at] }),
        )]),
    });
    Series { of: of.into(), reaches: 1_000, stores: stores.collect() }
}

/// The failures of `app::Tracks` on stores of 10, 100 and 1,000 tracks, as
/// text.
fn found(steps: [usize; 3], rows: [usize; 3], allowances: &[Allowance]) -> Vec<String> {
    let series = [series("tracks", [10, 100, 1_000], steps, rows)];
    let failures = failures([statement("app::Tracks")], &series, MOST_STEPS, allowances);
    failures.iter().map(ToString::to_string).collect()
}

fn allows(allows: Allows) -> Allowance {
    Allowance { path: "app::Tracks", allows, reason: "The person asked for each track." }
}

const ONE_ROW: [usize; 3] = [1, 1, 1];

#[test]
fn steps_that_grow_with_the_rows_pass() {
    assert!(found([2_000, 20_000, 250_000], [10, 100, 1_000], &[]).is_empty());
}

#[test]
fn steps_that_grow_with_the_square_of_the_rows_fail() {
    assert_eq!(
        found([1_000, 3_000, 200_000], [10, 100, 1_000], &[]),
        ["app::Tracks: 3000 steps with 100 tracks, 200000 with 1000"]
    );
}

#[test]
fn steps_that_grow_while_the_rows_do_not_fail() {
    assert_eq!(
        found([1_500, 1_600, 9_000], ONE_ROW, &[]),
        ["app::Tracks: 1600 steps with 100 tracks, 9000 with 1000"]
    );
}

#[test]
fn a_short_statements_growth_is_not_judged() {
    assert!(found([20, 90, 900], ONE_ROW, &[]).is_empty());
}

#[test]
fn an_allowance_lets_steps_grow_as_the_stores_do() {
    let allowance = allows(Allows::GrowthWith("tracks"));
    assert!(found([2_000, 20_000, 250_000], ONE_ROW, &[allowance]).is_empty());
}

#[test]
fn an_allowance_lets_no_steps_grow_faster_than_the_stores() {
    let allowance = allows(Allows::GrowthWith("tracks"));
    assert_eq!(
        found([1_000, 3_000, 200_000], ONE_ROW, &[allowance]),
        ["app::Tracks: 3000 steps with 100 tracks, 200000 with 1000"]
    );
}

/// A read of the tracks may grow with the tracks and not with the albums, in
/// one call of the check.
#[test]
fn an_allowance_is_for_one_series() {
    let sizes = [10, 100, 1_000];
    let series =
        ["tracks", "albums"].map(|of| series(of, sizes, [2_000, 20_000, 200_000], ONE_ROW));
    assert_eq!(
        failures(
            [statement("app::Tracks")],
            &series,
            MOST_STEPS,
            &[allows(Allows::GrowthWith("tracks"))]
        ),
        [GrowthFailure::GrewTooFast {
            statement: statement("app::Tracks"),
            of: "albums".into(),
            sizes: (10, 100),
            steps: (2_000, 20_000),
        }]
    );
}

#[test]
fn a_read_past_the_most_steps_fails() {
    let (steps, rows) = ([50_000, 90_000, 400_001], [10, 100, 1_000]);
    assert_eq!(found(steps, rows, &[]), ["app::Tracks: 400001 steps with 1000 tracks"]);
    assert!(found(steps, rows, &[allows(Allows::MoreSteps)]).is_empty());
}

/// The failures of `app::Tracks`, which returns `rows` and whose steps grow
/// by 4 for each track beside 20,000, when a store can have 100,000 tracks.
fn found_at_reach(rows: [usize; 3], allowances: &[Allowance]) -> Vec<String> {
    let grown = series("tracks", [10, 100, 1_000], [20_040, 20_400, 24_000], rows);
    let series = [Series { reaches: 100_000, ..grown }];
    let failures = failures([statement("app::Tracks")], &series, MOST_STEPS, allowances);
    failures.iter().map(ToString::to_string).collect()
}

#[test]
fn a_read_past_the_most_steps_on_a_store_of_the_size_it_reaches_fails() {
    assert_eq!(
        found_at_reach(ONE_ROW, &[]),
        ["app::Tracks: would take 420000 steps with 100000 tracks"]
    );
}

#[test]
fn an_allowance_of_growth_lets_a_read_past_the_most_steps_at_reach() {
    assert!(found_at_reach(ONE_ROW, &[allows(Allows::GrowthWith("tracks"))]).is_empty());
}

#[test]
fn a_read_that_returns_more_rows_is_not_judged_at_reach() {
    assert!(found_at_reach([10, 100, 1_000], &[]).is_empty());
}

#[test]
fn a_series_past_the_size_it_reaches_fails() {
    let past = Series { reaches: 999, ..series("tracks", [10, 100, 1_000], [20; 3], ONE_ROW) };
    assert_eq!(
        failures([statement("app::Tracks")], &[past], MOST_STEPS, &[]),
        [GrowthFailure::PastReach { of: "tracks".into(), size: 1_000, reaches: 999 }]
    );
}

#[test]
fn an_allowance_of_more_steps_lets_no_read_past_them_at_reach() {
    let grown = series("tracks", [10, 100, 1_000], [386_040, 386_400, 410_000], ONE_ROW);
    let series = [Series { reaches: 100_000, ..grown }];
    let more = allows(Allows::MoreSteps);
    let read = || [statement("app::Tracks")];
    let found = failures(read(), &series, MOST_STEPS, &[more]);
    assert!(matches!(&found[..], [GrowthFailure::TooManyStepsAtReach { .. }]), "{found:?}");
    let growth = allows(Allows::GrowthWith("tracks"));
    assert_eq!(failures(read(), &series, MOST_STEPS, &[more, growth]), []);
    let found = failures(read(), &series, MOST_STEPS, &[growth]);
    assert!(matches!(&found[..], [GrowthFailure::TooManySteps { .. }]), "{found:?}");
}

#[test]
fn a_read_that_returns_no_row_on_any_store_fails() {
    let steps = [10, 10, 10];
    assert_eq!(
        found(steps, [0, 0, 0], &[]),
        ["app::Tracks: returned or changed no row on any store"]
    );
    assert!(found(steps, [0, 0, 1], &[]).is_empty());
    assert!(found(steps, [0, 0, 0], &[allows(Allows::NoRows)]).is_empty());
}

/// A write's rows are those it changes: one that changes each track may take
/// steps for each, and one that changes one of them may not.
#[test]
fn a_writes_steps_are_judged_by_the_rows_it_changes() {
    let write = DeclaredWrite { path: "app::Tracks".into(), sql: "DELETE FROM tracks".into() };
    let judged = |rows| {
        let series = [series("tracks", [10, 100, 1_000], [2_000, 20_000, 200_000], rows)];
        failures([write.name()], &series, MOST_STEPS, &[]).len()
    };
    assert_eq!(judged([10, 100, 1_000]), 0);
    assert_eq!(judged(ONE_ROW), 1);
}

#[test]
fn a_read_with_no_run_fails() {
    let series = [series("tracks", [10, 100], [1, 1], [1, 1])];
    assert_eq!(
        failures([statement("app::Albums")], &series, MOST_STEPS, &[]),
        [GrowthFailure::NotRun { statement: statement("app::Albums"), of: "tracks".into() }]
    );
}

#[test]
fn an_allowance_that_no_read_needs_fails() {
    assert_eq!(
        found([10, 10, 10], ONE_ROW, &[allows(Allows::GrowthWith("tracks"))]),
        ["the allowance of growth with tracks for app::Tracks gives no reason, names no \
          statement or no series of the test, or the statement passes without it"]
    );
}

#[test]
fn an_allowance_that_names_no_read_of_the_test_fails() {
    let allowance = Allowance { path: "app::Trakcs", ..allows(Allows::MoreSteps) };
    assert_eq!(
        found([10, 10, 10], ONE_ROW, &[allowance]),
        ["the allowance of more steps for app::Trakcs gives no reason, names no \
          statement or no series of the test, or the statement passes without it"]
    );
}

#[test]
fn an_allowance_with_no_reason_lets_nothing_pass() {
    let allowance = Allowance { reason: "", ..allows(Allows::GrowthWith("tracks")) };
    assert_eq!(found([1_000, 10_000, 100_000], ONE_ROW, &[allowance]).len(), 2);
}

#[test]
fn a_test_with_no_series_fails() {
    assert_eq!(
        failures([statement("app::Tracks")], &[], MOST_STEPS, &[]),
        [GrowthFailure::NoSeries]
    );
}

#[test]
fn a_series_of_one_store_fails() {
    let series = [series("tracks", [10], [1], [1])];
    assert_eq!(
        failures([statement("app::Tracks")], &series, MOST_STEPS, &[]),
        [GrowthFailure::NoGrowth { of: "tracks".into() }]
    );
}

#[test]
fn a_series_whose_stores_do_not_grow_fails() {
    let series = [series("tracks", [100, 10], [1, 1], [1, 1])];
    assert_eq!(
        failures([statement("app::Tracks")], &series, MOST_STEPS, &[]),
        [GrowthFailure::NoGrowth { of: "tracks".into() }]
    );
}
