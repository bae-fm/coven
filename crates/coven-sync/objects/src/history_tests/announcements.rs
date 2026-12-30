use super::*;
use crate::test_support::Household;
use coven_format::sequence::{SnapshotContent, SnapshotFile};
use coven_format::test_utils::announced;
use coven_merge::slot;

/// The store's history: Ana's phone announced a whole file through slot 40 at
/// slot 41, and Ben's phone announced that file with one of the slots through 60
/// at slot 61.
fn shared() -> Household {
    let mut household = Household::new();
    household.history.announcements.insert(slot(41), ordinary(40, vec![file(1, 1, 0, 40)]));
    household
        .history
        .announcements
        .insert(slot(61), ordinary(60, vec![file(1, 1, 0, 40), file(2, 1, 40, 60)]));
    household
}

/// The file `number` of `device`, of the store's slots after `after` through
/// `through`.
fn file(device: u64, number: u64, after: u64, through: u64) -> SnapshotFile {
    let id = SnapshotFileId { audience: Audience::Store, device: DeviceId(device), number };
    let whole = announced(id, through, Purpose::Ordinary).files()[0].clone();
    SnapshotFile { after, ..whole }
}

fn ordinary(covers: u64, files: Vec<SnapshotFile>) -> SnapshotAnnouncement {
    announcement(covers, SnapshotContent::Ordinary(files))
}

fn announcement(covers: u64, content: SnapshotContent) -> SnapshotAnnouncement {
    SnapshotAnnouncement { audience: Audience::Store, covers, breaking_version: 0, content }
}

/// Whether the history takes Ana's phone's announcement at slot 100.
fn taken(household: &Household, announcement: &SnapshotAnnouncement) -> bool {
    let header = SlotHeader { device: DeviceId(1), claim: 9, author: household.ana, after: 99 };
    household.history.announcement_allowed(slot(100), &header, announcement)
}

fn an_ordinary_snapshot_is_taken(covers: u64, files: &[SnapshotFile], expected: bool) {
    assert_eq!(taken(&shared(), &ordinary(covers, files.to_vec())), expected);
}

/// Reset the store with Ben's phone's whole file through slot 70, which the
/// entry at slot 72 loads, and check Ana's phone's announcement of `files`.
fn a_snapshot_after_a_reset_is_taken(covers: u64, files: &[SnapshotFile], expected: bool) {
    let mut household = shared();
    let reset = announcement(70, SnapshotContent::Reset(file(2, 2, 0, 70)));
    household.history.boundaries.push(coven_database::BoundaryCoverage {
        boundary: coven_database::Boundary::Reset {
            entry: slot(72),
            snapshot: reset.prepared_id().unwrap(),
        },
        included: 70,
    });
    household.history.announcements.insert(slot(71), reset);
    assert_eq!(taken(&household, &ordinary(covers, files.to_vec())), expected);
}

fn a_preparation_is_taken(device: u64, expected: bool) {
    let reset = announcement(80, SnapshotContent::Reset(file(device, 9, 0, 80)));
    assert_eq!(taken(&shared(), &reset), expected);
}

/// A file of the same device and number as Ben's phone's, with another digest.
fn another_object() -> SnapshotFile {
    SnapshotFile { digest: [1; 32], ..file(2, 1, 40, 60) }
}

coven_foundation::test_cases! {
    test;
    an_ordinary_snapshot_is_taken;
    the_devices_own_whole_file_is_taken(80, &[file(1, 2, 0, 80)], true);
    each_announced_file_with_the_devices_own_is_taken(
        80, &[file(1, 1, 0, 40), file(2, 1, 40, 60), file(1, 2, 60, 80)], true);
    an_own_file_in_place_of_an_announced_one_is_taken(
        80, &[file(1, 1, 0, 40), file(1, 2, 40, 80)], true);
    files_that_leave_out_a_slot_are_refused(
        80, &[file(1, 1, 0, 40), file(2, 1, 40, 60), file(1, 2, 61, 80)], false);
    another_devices_unannounced_file_is_refused(
        80, &[file(1, 1, 0, 40), file(2, 9, 40, 80)], false);
    an_announced_file_with_another_digest_is_refused(
        80, &[file(1, 1, 0, 40), another_object(), file(1, 2, 60, 80)], false);
}

coven_foundation::test_cases! {
    test;
    a_snapshot_after_a_reset_is_taken;
    the_resets_file_with_the_devices_own_is_taken(
        80, &[file(2, 2, 0, 70), file(1, 2, 70, 80)], true);
    a_file_from_before_the_reset_is_refused(
        80, &[file(1, 1, 0, 40), file(1, 2, 40, 80)], false);
    the_devices_own_file_that_ends_before_the_reset_is_refused(
        80, &[file(1, 2, 0, 71), file(1, 3, 71, 80)], false);
}

coven_foundation::test_cases! {
    test;
    a_preparation_is_taken;
    the_devices_own_preparation_is_taken(1, true);
    another_devices_preparation_is_refused(2, false);
}
