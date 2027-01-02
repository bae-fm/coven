use super::*;
use crate::access::{KeeperStop, KeeperStopKind};
use crate::fixture::{part_headers, slot, upload, Device, Household, GB};
use crate::protocol::{read_answer, Request};
use crate::test_utils::SupplierFault;
use crate::{MembershipChange, Region};
use futures_util::FutureExt;
use std::num::NonZeroU64;

/// Two parts, the second of one byte.
fn two_parts() -> Vec<u8> {
    (0..=PART_UNIT).map(|index| (index % 251) as u8).collect()
}

/// Bytes that go in one part.
fn one_part() -> Vec<u8> {
    vec![5; 100_000]
}

#[test]
fn an_object_has_at_most_ten_thousand_parts() {
    assert_eq!((part_size(1), part_count(1)), (PART_UNIT, 1));
    let most = PART_UNIT * MOST_PARTS;
    assert_eq!((part_size(most), part_count(most)), (PART_UNIT, 10_000));
    assert_eq!((part_size(most + 1), part_count(most + 1)), (2 * PART_UNIT, 5_001));
    assert_eq!(size_of_part(PART_UNIT + 1, 2), Some(1));
    assert_eq!(size_of_part(PART_UNIT + 1, 3), None);
    assert_eq!(size_of_part(PART_UNIT + 1, 0), None);
}

#[test]
fn a_large_object_is_at_its_path_once_it_is_finished() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = two_parts();
    let file = upload(ana.file(1), bytes.len());
    household.send(ana, &file, &bytes);
    let status = Request::Status { path: file.path.clone() };
    assert_eq!(household.ask(ana, status.clone()), Reply::Status(None));
    assert_eq!(household.used(), 9 + file.size);
    // The answer got lost: the device finishes it again.
    for _ in 0..2 {
        assert_eq!(household.ask(ana, Request::FinishUpload(file.clone())), Reply::Done);
    }
    let Reply::Status(Some(object)) = household.ask(ana, status) else { panic!("no object") };
    assert_eq!((object.id, object.size), (file.id, file.size));
    assert_eq!(household.read_at(ana, file.path.clone()), bytes);
    assert_eq!(household.used(), 9 + file.size);
    assert_eq!(
        household.ask(ana, Request::ResumeUpload(file.clone())),
        Reply::Resumed(Progress::Published)
    );
    // Nothing of it is left to remove, and its deletion removes it.
    household.clock.advance(Duration::from_millis(UPLOAD_LIFETIME));
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [bytes.len()]);
    assert_eq!(household.ask(ana, Request::Delete { path: file.path }), Reply::Done);
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    assert_eq!(household.used(), 9);
}

#[test]
fn a_part_is_what_its_link_names() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    assert_eq!(household.begin(ana, &file), Reply::Done);
    let sha256 = <sha2::Sha256 as sha2::Digest>::digest(&bytes).into();
    let signed = household.ask(ana, Request::SignPart { upload: file, number: 1, sha256 });
    let Reply::SendPartTo { url } = signed else { panic!("{signed:?}") };
    let other = vec![6; bytes.len()];
    let status = |headers: &[u8], body: &[u8]| {
        household.supplier.answer("PUT", &url, &part_headers(headers), body).unwrap().status
    };
    assert_eq!(status(&other, &other), 403);
    assert_eq!(status(&bytes, &other), 400);
    assert_eq!(status(&bytes, &bytes), 200);
    household.clock.advance(Duration::from_secs(601));
    assert_eq!(status(&bytes, &bytes), 401);
}

#[test]
fn an_upload_with_a_missing_part_stays_open() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = two_parts();
    let file = upload(ana.file(1), bytes.len());
    assert_eq!(household.begin(ana, &file), Reply::Done);
    household.send_part(ana, &file, 2, &bytes);
    assert_eq!(
        household.ask(ana, Request::ResumeUpload(file.clone())),
        Reply::Resumed(Progress::Parts(vec![2]))
    );
    let finish = Request::FinishUpload(file.clone());
    assert_eq!(household.ask(ana, finish.clone()), Reply::Failed(Failed::InvalidPart));
    household.send_part(ana, &file, 1, &bytes);
    assert_eq!(household.ask(ana, finish), Reply::Done);
}

/// The supplier did what the service asked, and its answer got lost. The
/// device asks again, and the object is there once.
fn a_lost_answer_changes_nothing(request: &'static str) {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    household.supplier.fail_next(request, SupplierFault::LosesAnswer);
    let begun = household.begin(ana, &file);
    if begun != Reply::Done {
        assert_eq!(begun, Reply::Failed(Failed::Unavailable));
        assert_eq!(household.begin(ana, &file), Reply::Done);
    }
    household.send_part(ana, &file, 1, &bytes);
    let finish = || household.ask(ana, Request::FinishUpload(file.clone()));
    let finished = finish();
    if finished != Reply::Done {
        assert_eq!(finished, Reply::Failed(Failed::Unavailable));
        assert_eq!(finish(), Reply::Done);
    }
    household.tidy();
    assert_eq!(household.read_at(ana, file.path.clone()), bytes);
    assert_eq!(household.supplier.version_sizes(), [bytes.len()]);
    assert_eq!(household.supplier.upload_count(), 0);
    assert_eq!(household.ask(ana, Request::Delete { path: file.path.clone() }), Reply::Done);
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    assert!(!household.library.host().take_failures().is_empty());
}

coven_foundation::test_cases! {
    test;
    a_lost_answer_changes_nothing;
    a_beginnings_lost_answer_changes_nothing("begin");
    a_part_listings_lost_answer_changes_nothing("parts");
    a_completions_lost_answer_changes_nothing("complete");
}

/// A device's first request to begin is slow, and the device asks again. The
/// second request's answer comes first, and the device sends the bytes. The
/// first request's answer then comes before or after the device finishes.
fn a_late_beginning_changes_nothing(finishes_first: bool) {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    let begin = Request::BeginUpload { upload: file.clone(), note: ObjectNote::Plain };
    let body = household.body(ana, begin, b"");
    let mut first = Box::pin(household.library.answer(Region::Europe, &body));
    household.library.host().hold_answers(true);
    assert!(first.as_mut().now_or_never().is_none());
    household.library.host().hold_answers(false);
    household.send(ana, &file, &bytes);
    let finish = || household.ask(ana, Request::FinishUpload(file.clone()));
    let mut late = || {
        let answer = first.as_mut().now_or_never().unwrap();
        read_answer(&answer).unwrap().0
    };
    if finishes_first {
        assert_eq!(finish(), Reply::Done);
        household.tidy();
        assert_eq!(late(), Reply::Failed(Failed::SessionExpired));
    } else {
        assert_eq!(late(), Reply::Done);
        assert_eq!(finish(), Reply::Done);
    }
    household.tidy();
    assert_eq!(household.supplier.upload_count(), 0);
    assert_eq!(household.read_at(ana, file.path.clone()), bytes);
    assert_eq!(household.used(), 9 + file.size);
}

coven_foundation::test_cases! {
    test;
    a_late_beginning_changes_nothing;
    a_beginning_that_answers_before_the_finish_changes_nothing(false);
    a_beginning_that_answers_after_the_finish_changes_nothing(true);
}

#[test]
fn an_uploads_id_names_one_upload() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let file = upload(ana.file(1), 100_000);
    assert_eq!(household.begin(ana, &file), Reply::Done);
    for other in [upload(ana.file(2), 100_000), upload(ana.file(1), 100_001)] {
        assert_eq!(household.begin(ana, &other), Reply::Refused(Refusal::Malformed));
    }
    assert_eq!(household.used(), 9 + file.size);
}

/// An object that went up in parts is replaced by one that the service itself
/// stores, and the supplier keeps nothing of it.
#[test]
fn a_floor_pointer_in_parts_is_replaced() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let floor = upload(ObjectPath::floor(crate::fixture::STORE), bytes.len());
    household.send(ana, &floor, &bytes);
    assert_eq!(household.ask(ana, Request::FinishUpload(floor.clone())), Reply::Done);
    let status = household.ask(ana, Request::Status { path: floor.path.clone() });
    let Reply::Status(Some(object)) = status else { panic!("{status:?}") };
    let replace = Request::Replace { path: floor.path.clone(), revision: object.revision };
    assert_eq!(household.ask_with(ana, replace, b"another").0, Reply::Done);
    let read = Request::Read { path: floor.path, range: None };
    assert_eq!(household.ask_with(ana, read, b"").1, b"another");
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    assert_eq!(household.used(), 9 + 7);
}

/// Two devices sent a slot's bytes in parts. One gets the slot, and nothing of
/// the other's stays at the supplier.
#[test]
fn one_of_two_uploads_gets_a_slot() {
    let household = Household::with_amount(GB);
    let (ana, dan) = (&household.ana, Device::new(0xd, 4, 4));
    household.change(ana, 2, dan.admission(false));
    let (first, second) = (one_part(), vec![6; 70_000]);
    let anas = upload(slot(3), first.len());
    let dans = Upload { id: Uuid::from_u128(4), ..upload(slot(3), second.len()) };
    household.send(ana, &anas, &first);
    household.send(&dan, &dans, &second);
    assert_eq!(household.ask(&dan, Request::FinishUpload(dans)), Reply::Done);
    let lost = household.ask(ana, Request::FinishUpload(anas));
    assert_eq!(lost, Reply::Failed(Failed::AlreadyExists));
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [second.len()]);
    assert_eq!(household.read_at(ana, slot(3)), second);
    assert_eq!(household.used(), 9 + 8 + second.len() as u64);
}

/// Ana removes Dan's device while the supplier completes its upload.
#[test]
fn a_removed_devices_upload_is_not_published() {
    let household = Household::with_amount(GB);
    let (ana, dan) = (&household.ana, Device::new(0xd, 4, 4));
    household.change(ana, 2, dan.admission(false));
    let bytes = one_part();
    let file = upload(dan.file(1), bytes.len());
    household.send(&dan, &file, &bytes);
    let body = household.body(&dan, Request::FinishUpload(file.clone()), b"");
    let mut finishing = Box::pin(household.library.answer(Region::Europe, &body));
    household.library.host().hold_answers(true);
    assert!(finishing.as_mut().now_or_never().is_none());
    household.change(ana, 3, MembershipChange::RemoveDevice { device: dan.device });
    household.library.host().hold_answers(false);
    let answer = finishing.as_mut().now_or_never().unwrap();
    let stop =
        KeeperStop { kind: KeeperStopKind::DeviceRemoved, slot: NonZeroU64::new(3).unwrap() };
    let (reply, _): (Reply, _) = read_answer(&answer).unwrap();
    assert_eq!(reply, Reply::Refused(Refusal::Stopped(stop)));
    assert_eq!(household.ask(ana, Request::Status { path: file.path }), Reply::Status(None));
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    // Three slots, of 9, 8 and 8 bytes.
    assert_eq!(household.used(), 25);
}

/// Ana's restored laptop sends the slot that registers it in parts. Her phone
/// replaces her keys while the supplier completes the upload.
#[test]
fn a_stopped_device_registers_in_no_slot() {
    let household = Household::with_amount(GB);
    let (ana, restored) = (&household.ana, Device::new(0xa, 1, 2));
    let bytes = one_part();
    let own = upload(slot(2), bytes.len());
    let note = ObjectNote::Membership(MembershipChange::AddDevice { replaces: None });
    let begin = Request::BeginUpload { upload: own.clone(), note };
    assert_eq!(household.ask(&restored, begin), Reply::Done);
    household.send_part(&restored, &own, 1, &bytes);
    let body = household.body(&restored, Request::FinishUpload(own), b"");
    let mut finishing = Box::pin(household.library.answer(Region::Europe, &body));
    household.library.host().hold_answers(true);
    assert!(finishing.as_mut().now_or_never().is_none());
    let signing = coven_crypto::MemberKeys::from_seed(7).public_keys().signing;
    household.change(ana, 2, MembershipChange::ReplaceMemberKeys { member: ana.member, signing });
    household.library.host().hold_answers(false);
    let answer = finishing.as_mut().now_or_never().unwrap();
    let (reply, _): (Reply, _) = read_answer(&answer).unwrap();
    let kind = KeeperStopKind::MemberKeysReplaced { member: ana.member };
    let stop = KeeperStop { kind, slot: NonZeroU64::new(2).unwrap() };
    assert_eq!(reply, Reply::Refused(Refusal::Stopped(stop)));
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
}

/// Ana's device replaces her keys while the supplier completes its upload. The
/// request says who the device is by the earlier pair. The device says it again
/// by the new one, and the upload is finished.
#[test]
fn a_device_that_replaced_its_keys_finishes_its_upload() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    household.send(ana, &file, &bytes);
    let body = household.body(ana, Request::FinishUpload(file.clone()), b"");
    let mut finishing = Box::pin(household.library.answer(Region::Europe, &body));
    household.library.host().hold_answers(true);
    assert!(finishing.as_mut().now_or_never().is_none());
    let keys = coven_crypto::MemberKeys::from_seed(7);
    let signing = keys.public_keys().signing;
    household.change(ana, 2, MembershipChange::ReplaceMemberKeys { member: ana.member, signing });
    household.library.host().hold_answers(false);
    let answer = finishing.as_mut().now_or_never().unwrap();
    let reply = read_answer(&answer).unwrap().0;
    assert!(matches!(reply, Reply::Refused(Refusal::Stopped(_))), "{reply:?}");
    let renewed = Device { keys, ..ana.clone() };
    assert_eq!(household.ask(&renewed, Request::FinishUpload(file.clone())), Reply::Done);
    household.tidy();
    assert_eq!(household.read_at(&renewed, file.path), bytes);
}

/// Ana's device removes itself with a slot that it sends in parts. The slot
/// stays.
#[test]
fn a_device_removes_itself_with_a_slot_in_parts() {
    let household = Household::with_amount(GB);
    let (ana, phone) = (&household.ana, Device::new(0xa, 1, 2));
    household.change(&phone, 2, MembershipChange::AddDevice { replaces: None });
    let bytes = one_part();
    let own = upload(slot(3), bytes.len());
    let note = ObjectNote::Membership(MembershipChange::RemoveDevice { device: ana.device });
    let begin = Request::BeginUpload { upload: own.clone(), note };
    assert_eq!(household.ask(ana, begin), Reply::Done);
    household.send_part(ana, &own, 1, &bytes);
    assert_eq!(household.ask(ana, Request::FinishUpload(own.clone())), Reply::Done);
    household.tidy();
    assert_eq!(household.read_at(&phone, slot(3)), bytes);
    let amount = household.ask(&phone, Request::Amount);
    let Reply::Amount(amount) = amount else { panic!("{amount:?}") };
    assert_eq!(amount.used, 9 + 8 + own.size);
}

/// An upload is past its week. The service is about to end it, and waits for
/// the supplier to remove another object. The device finishes the upload
/// meanwhile, and its object stays.
#[test]
fn a_finished_upload_is_not_tidied() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let deleted = upload(ana.file(1), bytes.len());
    household.send(ana, &deleted, &bytes);
    assert_eq!(household.ask(ana, Request::FinishUpload(deleted.clone())), Reply::Done);
    assert_eq!(household.ask(ana, Request::Delete { path: deleted.path }), Reply::Done);
    let late = Upload { id: Uuid::from_u128(2), ..upload(ana.file(2), bytes.len()) };
    household.send(ana, &late, &bytes);
    household.clock.advance(Duration::from_millis(UPLOAD_LIFETIME));
    let mut tidying = Box::pin(household.library.tidy());
    household.library.host().hold_answers(true);
    assert!(tidying.as_mut().now_or_never().is_none());
    household.library.host().hold_answers(false);
    assert_eq!(household.ask(ana, Request::FinishUpload(late.clone())), Reply::Done);
    tidying.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(household.read_at(ana, late.path), bytes);
}

#[test]
fn an_upload_ends_after_a_week() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    household.send(ana, &file, &bytes);
    let expires = household.library.host().tidies_at().unwrap();
    assert_eq!(
        expires.duration_since(household.library.host().now()).unwrap().as_millis(),
        604_800_000
    );
    household.clock.set(expires);
    household.tidy();
    assert_eq!(household.supplier.upload_count(), 0);
    assert_eq!(household.used(), 9);
    for request in [Request::ResumeUpload(file.clone()), Request::FinishUpload(file)] {
        assert_eq!(household.ask(ana, request), Reply::Failed(Failed::SessionExpired));
    }
}

/// The supplier is too busy to remove a deleted object. The service tries
/// again.
#[test]
fn a_removal_that_failed_is_tried_again() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = one_part();
    let file = upload(ana.file(1), bytes.len());
    household.send(ana, &file, &bytes);
    assert_eq!(household.ask(ana, Request::FinishUpload(file.clone())), Reply::Done);
    assert_eq!(household.ask(ana, Request::Delete { path: file.path }), Reply::Done);
    household.supplier.fail_next("remove", SupplierFault::Busy);
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [bytes.len()]);
    household.clock.set(household.library.host().tidies_at().unwrap());
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    assert!(!household.library.host().keys().iter().any(|key| key.starts_with(LEFT)));
}

#[test]
fn a_device_lists_and_ends_its_uploads() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let file = upload(ana.file(1), 100_000);
    assert_eq!(household.begin(ana, &file), Reply::Done);
    let device = ana.device;
    let listed = || household.ask(ana, Request::DeviceUploads { device });
    assert_eq!(listed(), Reply::Uploads(vec![file.id]));
    for _ in 0..2 {
        assert_eq!(household.ask(ana, Request::EndUpload { device, id: file.id }), Reply::Done);
    }
    assert_eq!(listed(), Reply::Uploads(Vec::new()));
    household.tidy();
    assert_eq!(household.supplier.upload_count(), 0);
}
