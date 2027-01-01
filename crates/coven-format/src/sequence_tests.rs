use super::*;
use crate::test_utils as f;
use coven_merge::slot;

#[test]
fn headers_bind_claims_to_exact_slot_paths() {
    for slot in [1, 8, u64::MAX] {
        let path = f::slot_path(slot);
        let header = f::slot_header(slot, u64::MAX);
        let bytes = header.encode(&path).unwrap();
        assert_eq!(bytes.len(), 47);
        assert_eq!(SlotHeader::ENCODED_LEN, 47);
        assert_eq!(SlotHeader::decode(&bytes, &path).unwrap(), header);
        assert!(SlotHeader::decode(&bytes, &f::slot_path(if slot == 1 { 2 } else { 1 })).is_err());
        for end in 0..bytes.len() {
            assert!(SlotHeader::decode(&bytes[..end], &path).is_err());
        }
        let mut invalid = header;
        invalid.claim = 0;
        assert!(invalid.encode(&path).is_err());
    }
}

#[test]
fn bounded_frames_round_trip_and_refuse_wrong_placement() {
    for (slot, frame) in [
        (1, SlotFrame::Admin(f::creation_change())),
        (2, SlotFrame::KeyCopy),
        (7, SlotFrame::Announcement(f::announcement())),
    ] {
        let path = f::slot_path(slot);
        let header = f::slot_header(slot, slot);
        let bytes = frame.encode(&header, &path).unwrap();
        assert_eq!(SlotFrame::decode(&bytes, &path).unwrap(), (header, frame));
        crate::tests::mutations(&bytes, |bytes| {
            if let Ok((header, frame)) = SlotFrame::decode(bytes, &path) {
                assert_eq!(frame.encode(&header, &path).unwrap(), bytes);
            }
        });
    }
    assert!(SlotFrame::Admin(f::creation_change())
        .encode(&f::slot_header(2, 2), &f::slot_path(2))
        .is_err());
    let self_replacement = SlotFrame::Admin(StoreChange::AddDevice {
        name: "Phone".into(),
        replaces: Some(f::slot_header(2, 2).device),
        keeps: None,
    });
    assert!(self_replacement.encode(&f::slot_header(2, 2), &f::slot_path(2)).is_err());
    let future = SlotFrame::Admin(StoreChange::Reset { announcement: slot(3) });
    assert!(future.encode(&f::slot_header(2, 2), &f::slot_path(2)).is_err());
}

/// An announcement of slots 1 to 6 decodes in a later slot as it was encoded,
/// and no other slot takes it.
fn an_announcement_names_prior_coverage(purpose: Purpose) {
    let announcement = f::announced(f::snapshot_header().id, 6, purpose);
    let bytes = announcement.encode(slot(7)).unwrap();
    assert_eq!(SnapshotAnnouncement::decode(&bytes, slot(7)).unwrap(), announcement);
    assert_eq!(announcement.purpose(), purpose);
    assert!(SnapshotAnnouncement::decode(&bytes, slot(6)).is_err());
}

/// The file by the device `device` of the slots after `after` through `through`.
fn file(device: u64, after: u64, through: u64) -> SnapshotFile {
    let base = f::announcement().files()[0].clone();
    SnapshotFile { device: DeviceId(device), after, through, ..base }
}

fn ordinary(covers: u64, files: Vec<SnapshotFile>) -> SnapshotAnnouncement {
    SnapshotAnnouncement { covers, content: SnapshotContent::Ordinary(files), ..f::announcement() }
}

/// An announcement of `files` that covers slot 6 is refused as it is written, and
/// as it is read.
fn these_files_are_refused(content: SnapshotContent) {
    let announcement = SnapshotAnnouncement { covers: 6, content, ..f::announcement() };
    assert!(announcement.encode(slot(7)).is_err());
    let bytes = crate::encode_frame(crate::kinds::SNAPSHOT_ANNOUNCEMENT, &announcement).unwrap();
    assert!(SnapshotAnnouncement::decode(&bytes, slot(7)).is_err());
}

/// An announcement's files are a complete snapshot when each slot through its
/// coverage is in one of them and none reaches past it. Each case has the slots
/// that its files start after and end at.
fn files_of_six_slots_are_complete(slots: &[(u64, u64)], complete: bool) {
    let files = (1..)
        .zip(slots)
        .map(|(number, (after, through))| SnapshotFile { number, ..file(1, *after, *through) })
        .collect();
    let announcement = ordinary(6, files);
    assert_eq!(announcement.complete(), complete);
    let bytes = announcement.encode(slot(9)).unwrap();
    assert_eq!(SnapshotAnnouncement::decode(&bytes, slot(9)).unwrap(), announcement);
}

coven_foundation::test_cases! {
    test;
    an_announcement_names_prior_coverage;
    an_ordinary_announcement_names_prior_coverage(Purpose::Ordinary);
    a_raises_announcement_names_prior_coverage(Purpose::Raise(1));
    a_reset_announcement_names_prior_coverage(Purpose::Reset);
}

coven_foundation::test_cases! {
    test;
    these_files_are_refused;
    a_file_with_no_slot_is_refused(SnapshotContent::Ordinary(vec![file(1, 6, 6)]));
    a_file_number_zero_is_refused(
        SnapshotContent::Ordinary(vec![SnapshotFile { number: 0, ..file(1, 0, 6) }])
    );
    a_file_with_no_bytes_is_refused(
        SnapshotContent::Ordinary(vec![SnapshotFile { size: 0, ..file(1, 0, 6) }])
    );
    a_repeated_file_is_refused(SnapshotContent::Ordinary(vec![file(1, 0, 6), file(1, 0, 6)]));
    one_file_with_two_slot_ranges_is_refused(
        SnapshotContent::Ordinary(vec![file(1, 0, 3), file(1, 3, 6)])
    );
    no_file_is_refused(SnapshotContent::Ordinary(vec![]));
    sizes_that_overflow_together_are_refused(
        SnapshotContent::Ordinary(vec![
            SnapshotFile { size: u64::MAX, ..file(1, 0, 3) },
            file(2, 3, 6),
        ])
    );
    files_out_of_order_are_refused(SnapshotContent::Ordinary(vec![file(1, 3, 6), file(1, 0, 3)]));
    a_raise_to_version_zero_is_refused(
        SnapshotContent::Raise { version: 0, file: file(1, 0, 6), attests: None }
    );
    a_raises_file_that_starts_later_is_refused(
        SnapshotContent::Raise { version: 2, file: file(1, 1, 6), attests: None }
    );
    a_resets_file_that_ends_earlier_is_refused(SnapshotContent::Reset(file(1, 0, 5)));
}

coven_foundation::test_cases! {
    test;
    files_of_six_slots_are_complete;
    a_whole_file_is_complete(&[(0, 6)], true);
    two_files_that_meet_are_complete(&[(0, 4), (4, 6)], true);
    files_that_overlap_are_complete(&[(0, 3), (0, 4), (2, 6)], true);
    a_file_inside_another_leaves_them_complete(&[(2, 3), (0, 6)], true);
    files_without_the_first_slot_are_not_complete(&[(1, 6)], false);
    files_that_leave_out_a_slot_are_not_complete(&[(0, 3), (4, 6)], false);
    files_that_end_before_the_coverage_are_not_complete(&[(0, 5)], false);
    a_file_past_the_coverage_is_not_complete(&[(0, 6), (6, 7)], false);
}

/// An announcement covers a slot at least, since each file has one.
#[test]
fn an_announcement_of_no_slot_is_refused() {
    assert!(ordinary(0, Vec::new()).encode(slot(7)).is_err());
}

/// A creation names the store its path holds (§10.3).
#[test]
fn a_creation_frame_names_the_store_its_path_holds() {
    let other_store = coven_foundation::id_source::StoreId(uuid::Uuid::from_bytes([0x20; 16]));
    let elsewhere = crate::path::ObjectPath::slot(other_store, std::num::NonZeroU64::MIN);
    let header = f::slot_header(1, 1);
    let frame = SlotFrame::Admin(f::creation_change());

    let bytes = frame.encode(&header, &f::slot_path(1)).unwrap();
    assert_eq!(
        frame.encode(&header, &elsewhere),
        Err(Error::Invalid { field: "creation slot", rule: Rule::Store })
    );
    assert_eq!(
        SlotFrame::decode(&bytes, &elsewhere),
        Err(Error::Invalid { field: "creation slot", rule: Rule::Store })
    );
}
