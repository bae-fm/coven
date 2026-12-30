use super::*;
use coven_format::{floor::OriginalSlot, snapshot_rows::AdminSlot};

fn entry(slot: u64, applied: bool) -> KeptSlot {
    let original = OriginalSlot { slot: coven_merge::slot(slot), object: vec![1] };
    KeptSlot::Admin(AdminSlot { original, applied })
}

/// A device that applied slot 9 has the entries of slots 2 and 4, and refused
/// the one of slot 4. It reads `kept` in a file of the slots after `after`
/// through 8.
fn a_files_history_is_the_devices(after: u64, kept: &[KeptSlot], expected: bool) {
    let ours = AppliedSlots { through: 9, kept: vec![entry(2, true), entry(4, false)] };
    let whole = coven_format::test_utils::announcement().files()[0].clone();
    let file = SnapshotFile { after, through: 8, ..whole };
    assert_eq!(ours.agrees(kept, &file), expected);
}

coven_foundation::test_cases! {
    test;
    a_files_history_is_the_devices;
    a_whole_file_with_the_devices_entries_is_taken(0, &[entry(2, true), entry(4, false)], true);
    a_file_that_gives_an_entry_another_answer_is_refused(
        0, &[entry(2, true), entry(4, true)], false);
    a_whole_file_that_lacks_an_entry_is_refused(0, &[entry(4, false)], false);
    a_later_file_has_the_entries_of_its_own_slots(3, &[entry(4, false)], true);
    a_later_file_that_lacks_one_of_them_is_refused(3, &[], false);
}
