use super::*;
use crate::test_utils::announcement;

/// The file of the slots after `after` through `through` that lists `rows` rows.
fn file(after: u64, through: u64, rows: u64) -> SnapshotFile {
    let base = announcement().files()[0].clone();
    SnapshotFile { after, through, rows, number: through, ..base }
}

/// The snapshot of `files`, which cover the slots through the last one's end.
fn earlier(files: &[SnapshotFile]) -> EarlierSnapshot {
    let covers = files.iter().map(|file| file.through).max().unwrap();
    EarlierSnapshot { covers, files: files.to_vec(), barred: Default::default() }
}

/// A file of `changed` rows, `made` of them new since the whole one, starts after
/// slot `after` beside `files`.
fn the_next_file_starts(files: &[SnapshotFile], changed: u64, made: u64, after: u64) {
    assert_eq!(earlier(files).next_after(changed, made), after);
}

/// A file of `changed` rows starts after slot `after` beside a whole one of 1,000
/// rows and one of 5 that the device may not name.
fn beside_a_barred_file(changed: u64, after: u64) {
    let barred = file(10, 20, 5);
    let mut snapshot = earlier(&[file(0, 10, 1000), barred.clone()]);
    snapshot.barred.insert((barred.device, barred.number));
    assert_eq!(snapshot.next_after(changed, 0), after);
}

coven_foundation::test_cases! {
    test;
    the_next_file_starts;
    a_file_starts_where_the_snapshot_ends(&[file(0, 10, 1000)], 1, 0, 10);
    a_file_replaces_a_newer_one_of_as_many_rows(
        &[file(0, 10, 1000), file(10, 20, 5)], 5, 0, 10);
    a_file_leaves_a_newer_one_of_more_rows(&[file(0, 10, 1000), file(10, 20, 6)], 5, 0, 20);
    a_file_replaces_each_one_that_it_outgrows(
        &[file(0, 10, 1000), file(10, 20, 4), file(20, 30, 2), file(30, 40, 1)], 1, 0, 10);
    a_file_stays_once_both_list_more_than_a_hundredth(
        &[file(0, 10, 1000), file(10, 20, 5)], 6, 0, 20);
    a_file_joins_one_as_both_reach_a_hundredth(
        &[file(0, 10, 1000), file(10, 20, 4)], 6, 0, 10);
    a_file_never_replaces_the_whole_one_alone(&[file(0, 10, 1)], 5, 999, 10);
    files_may_list_two_rows_for_each_record(&[file(0, 10, 1000)], 1000, 0, 10);
    a_file_is_whole_past_two_rows_for_each_record(&[file(0, 10, 1000)], 1001, 0, 0);
    a_file_that_stays_named_counts_its_rows(
        &[file(0, 10, 1000), file(10, 20, 600)], 401, 0, 0);
    rows_made_since_the_whole_file_are_records(&[file(0, 10, 1000)], 1001, 1, 10);
    an_announced_number_of_rows_may_be_the_greatest(&[file(0, 10, u64::MAX)], 1, 1, 10);
}

coven_foundation::test_cases! {
    test;
    beside_a_barred_file;
    a_file_beside_one_that_the_device_may_not_name_is_whole(1, 0);
    a_file_may_replace_one_that_the_device_may_not_name(5, 10);
}

/// Take a snapshot each time that `changed` of `records` rows changed, 2,000
/// times over. Return the most files that one named, and the rows uploaded for
/// each changed row. `grows` says whether the changed rows are new ones.
fn repeated(mut records: u64, changed: u64, grows: bool) -> (usize, f64) {
    let mut snapshot = earlier(&[file(0, 1, records)]);
    // The slot that last changed each row; no row changed since the whole file.
    let mut last = vec![0u64; records as usize];
    let (mut most, mut uploaded) = (1, 0);
    for turn in 0..2000u64 {
        let through = turn + 2;
        for number in 0..changed {
            if grows {
                last.push(through);
                records += 1;
            } else {
                // A step that shares no factor with the number of rows spreads
                // the edits over each of them.
                let row = (turn * changed + number) * 7919 % records;
                last[row as usize] = through;
            }
        }
        let since = |after: u64| last.iter().filter(|slot| **slot > after).count() as u64;
        let after = snapshot.next_after(since(snapshot.covers), records - snapshot.whole().rows);
        let rows = if after == 0 { records } else { since(after) };
        uploaded += rows;
        let files = beside(&snapshot.files, file(after, through, rows));
        let announced = crate::sequence::SnapshotAnnouncement {
            covers: through,
            content: crate::sequence::SnapshotContent::Ordinary(files.clone()),
            ..announcement()
        };
        assert!(announced.complete(), "{files:?}");
        most = most.max(files.len());
        snapshot = earlier(&files);
    }
    (most, uploaded as f64 / (2000 * changed) as f64)
}

/// The files stay few and the uploads stay below 3.5 rows for each changed
/// one, whether the changes edit rows or add them.
fn repeated_snapshots_stay_cheap(records: u64, changed: u64, grows: bool) {
    let (most, uploaded) = repeated(records, changed, grows);
    assert!(most <= 210, "{most} files");
    assert!(uploaded < 3.5, "{uploaded} rows uploaded for each changed row");
}

coven_foundation::test_cases! {
    test;
    repeated_snapshots_stay_cheap;
    edits_of_a_thousandth_of_the_rows(2_000, 2, false);
    edits_of_a_four_hundredth_of_the_rows(2_000, 5, false);
    inserts_of_a_thousandth_of_the_rows(2_000, 2, true);
}

/// The files that a file is announced with are those that aren't inside it, in
/// the announcement's order.
#[test]
fn a_file_is_announced_with_those_that_are_not_inside_it() {
    let files = [file(0, 10, 1000), file(8, 20, 5), file(20, 30, 5), file(20, 45, 5)];
    let own = file(10, 40, 7);
    assert_eq!(
        beside(&files, own.clone()),
        [files[0].clone(), files[1].clone(), own, files[3].clone()]
    );
}
