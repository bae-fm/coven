use crate::access::{KeeperStop, KeeperStopKind};
use crate::fixture::{slot, Device, Household, DAY, GB, NOW, STORE};
use crate::protocol::{
    Failed, ObjectNote, PermitRefusal, RateLimit, Refusal, Reply, Request, StorageAmount,
    StorageFull, StorageLimit, Upload,
};
use crate::records;
use crate::test_utils::SupplierFault;
use crate::MembershipChange;
use coven_crypto::{CodeStatement, Keeper, MemberKeys};
use coven_format::invite_end::InviteEnd;
use coven_format::path::{ObjectPath, ObjectPrefix};
use coven_foundation::id_source::InviteId;
use std::num::NonZeroU64;
use std::time::Duration;
use uuid::Uuid;

const PLAIN: ObjectNote = ObjectNote::Plain;

fn refused(reply: Reply) -> Refusal {
    match reply {
        Reply::Refused(refusal) => refusal,
        reply => panic!("{reply:?}"),
    }
}

fn failed(reply: Reply) -> Failed {
    match reply {
        Reply::Failed(failed) => failed,
        reply => panic!("{reply:?}"),
    }
}

fn stopped(kind: KeeperStopKind, slot: u64) -> Refusal {
    Refusal::Stopped(KeeperStop { kind, slot: NonZeroU64::new(slot).unwrap() })
}

#[test]
fn a_library_takes_a_permit_that_its_runner_signed_for_it() {
    let household = Household::unmade();
    let ana = &household.ana;
    assert_eq!(refused(household.ask(ana, Request::Amount)), Refusal::NoLibrary);
    let others = Household::unmade().permit(1, GB, NOW + DAY);
    assert_eq!(
        refused(household.ask(ana, Request::Make { permit: others })),
        Refusal::Permit(PermitRefusal::NotSigned)
    );
    let permit = household.permit(1, GB, NOW + DAY);
    let present = Request::Present { permit: permit.clone() };
    assert_eq!(refused(household.ask(ana, present)), Refusal::NoLibrary);
    // The founder who lost the answer makes it again.
    for _ in 0..2 {
        assert_eq!(household.ask(ana, Request::Make { permit: permit.clone() }), Reply::Done);
    }
    let amount = StorageAmount { amount: GB, ends_at: NOW + DAY, used: 0 };
    assert_eq!(household.ask(ana, Request::Amount), Reply::Amount(amount));
    let stranger = Device::new(0xb, 2, 2);
    assert_eq!(refused(household.ask(&stranger, Request::Make { permit })), Refusal::LibraryExists);
}

/// Whoever runs the service has no place in the store, and can present a
/// permit. An old one changes nothing.
#[test]
fn a_later_permit_opens_a_library_again() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    household.clock.advance(Duration::from_secs(365 * DAY));
    let file = |number| (ana.file(number), PLAIN, b"a file".as_slice());
    let create = |(path, note, bytes)| household.try_create(ana, path, note, bytes);
    let ended = StorageFull { limit: StorageLimit::Ended, amount: GB, used: 9 };
    assert_eq!(failed(create(file(1))), Failed::Full(ended));
    let runner = Device::new(0xf, 9, 9);
    let now = NOW + 365 * DAY;
    let permit = household.permit(3, 2 * GB, now + DAY);
    assert_eq!(household.ask(&runner, Request::Present { permit }), Reply::Done);
    assert!(matches!(create(file(1)), Reply::Created(_)));
    let old = household.permit(2, 9 * GB, now + 9 * DAY);
    assert_eq!(
        refused(household.ask(&runner, Request::Present { permit: old })),
        Refusal::Permit(PermitRefusal::Replaced)
    );
}

/// Two permits have the number that the library has. The same one changes
/// nothing, and the other is refused.
#[test]
fn another_permit_with_the_last_number_is_refused() {
    let household = Household::with_amount(GB);
    let present = |amount, ends_at| {
        let permit = household.permit(1, amount, ends_at);
        household.ask(&household.ana, Request::Present { permit })
    };
    let ends_at = NOW + 365 * DAY;
    assert_eq!(present(GB, ends_at), Reply::Done);
    for other in [present(2 * GB, ends_at), present(GB, ends_at + DAY)] {
        assert_eq!(refused(other), Refusal::Permit(PermitRefusal::Replaced));
    }
    let amount = StorageAmount { amount: GB, ends_at, used: 9 };
    assert_eq!(household.ask(&household.ana, Request::Amount), Reply::Amount(amount));
}

#[test]
fn a_device_with_a_wrong_clock_hears_the_time() {
    let household = Household::with_amount(GB);
    let body = household.body(&household.ana, Request::Amount, b"");
    household.clock.advance(Duration::from_secs(301));
    let answer = household.library.answer(crate::Region::Europe, &body);
    let answer = futures_util::FutureExt::now_or_never(answer).unwrap();
    let (reply, _): (Reply, _) = crate::protocol::read_answer(&answer).unwrap();
    assert_eq!(refused(reply), Refusal::ClockSkew { now: NOW + 301 });
}

/// Each of them created the slot while the other did.
#[test]
fn one_of_two_devices_gets_a_slot() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    household.create(ana, slot(2), PLAIN, b"one");
    let second = household.try_create(ana, slot(2), PLAIN, b"two");
    assert_eq!(failed(second), Failed::AlreadyExists);
    let (reply, bytes) =
        household.ask_with(ana, Request::Read { path: slot(2), range: Some((1, 3)) }, b"");
    assert!(matches!(reply, Reply::Reading(_)));
    assert_eq!(bytes, b"ne");
}

/// A slot below the floor is deleted, and a device's late request for it comes
/// after that: its entry was applied once already.
#[test]
fn a_deleted_slot_is_not_created_again() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    household.create(ana, slot(2), PLAIN, b"two");
    assert_eq!(household.ask(ana, Request::Delete { path: slot(1) }), Reply::Done);
    let late = household.try_create(ana, slot(1), PLAIN, b"late");
    assert_eq!(failed(late), Failed::AlreadyExists);
    assert_eq!(refused(household.try_create(ana, slot(4), PLAIN, b"far")), Refusal::NotAllowed);
}

#[test]
fn a_replacement_needs_the_revision_that_is_there() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let floor = ObjectPath::floor(STORE);
    let created = household.try_create(ana, floor.clone(), PLAIN, b"first");
    let Reply::Created(first) = created else { panic!("{created:?}") };
    let replace = |revision, bytes| {
        household.ask_with(ana, Request::Replace { path: floor.clone(), revision }, bytes).0
    };
    assert_eq!(replace(first.revision, b"second"), Reply::Done);
    assert_eq!(failed(replace(first.revision, b"third")), Failed::Conflict);
    let status = household.ask(ana, Request::Status { path: floor.clone() });
    let Reply::Status(Some(second)) = status else { panic!("{status:?}") };
    assert_eq!((second.id, second.size), (first.id, 6));
    assert_ne!(second.revision, first.revision);
}

/// Dan is admitted in slot 2 and removed in slot 3. His device gets nothing
/// more, and hears which slot removed him.
#[test]
fn a_removed_member_hears_the_slot_that_removed_them() {
    let household = Household::with_amount(GB);
    let (ana, dan) = (&household.ana, Device::new(0xd, 4, 4));
    assert_eq!(refused(household.ask(&dan, Request::Amount)), Refusal::NotAdmitted { ended: true });
    household.change(ana, 2, dan.admission(false));
    household.create(&dan, dan.file(1), PLAIN, b"a file");
    household.change(ana, 3, MembershipChange::RemoveMember { member: dan.member });
    for request in [
        Request::Read { path: slot(1), range: None },
        Request::List { prefix: ObjectPrefix::all(STORE), after: None },
        Request::Status { path: slot(3) },
    ] {
        assert_eq!(
            refused(household.ask(&dan, request)),
            stopped(KeeperStopKind::MemberRemoved, 3)
        );
    }
    // Ana is the admin of a member with no device left: she deletes his file.
    assert_eq!(household.ask(ana, Request::Delete { path: dan.file(1) }), Reply::Done);
}

#[test]
fn a_member_who_is_no_admin_changes_no_other_member() {
    let household = Household::with_amount(GB);
    let (ana, dan) = (&household.ana, Device::new(0xd, 4, 4));
    household.change(ana, 2, dan.admission(false));
    let change = MembershipChange::RemoveMember { member: ana.member };
    let reply = household.try_create(&dan, slot(3), ObjectNote::Membership(change), b"entry");
    assert_eq!(refused(reply), Refusal::NotAllowed);
    // The refused request created no slot.
    household.create(&dan, slot(3), PLAIN, b"a write");
}

/// Ana's restored laptop has her pair and no place in the store yet. Its
/// registration puts it in the place of the old one.
#[test]
fn a_restored_device_registers_and_replaces_the_old_one() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let restored = Device::new(0xa, 1, 2);
    assert!(matches!(household.ask(&restored, Request::Amount), Reply::Amount(_)));
    let early = household.ask(&restored, Request::Delete { path: slot(1) });
    assert_eq!(refused(early), Refusal::NotAllowed);
    for path in [restored.file(1), slot(2), ObjectPath::floor(STORE)] {
        let early = household.try_create(&restored, path, PLAIN, b"too early");
        assert_eq!(refused(early), Refusal::NotAllowed);
    }
    let replaces = Some(ana.device);
    household.change(&restored, 2, MembershipChange::AddDevice { replaces });
    assert_eq!(
        refused(household.ask(ana, Request::Amount)),
        stopped(KeeperStopKind::DeviceReplaced, 2)
    );
    household.create(&restored, restored.file(1), PLAIN, b"a file");
}

/// The device that replaced its member's keys goes on with either pair that it
/// shows; the member's other device hears that its keys are old.
#[test]
fn replaced_keys_stop_the_members_other_devices() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let phone = Device::new(0xa, 1, 2);
    household.change(&phone, 2, MembershipChange::AddDevice { replaces: None });
    let keys = MemberKeys::from_seed(7);
    let signing = keys.public_keys().signing;
    let change = MembershipChange::ReplaceMemberKeys { member: ana.member, signing };
    household.change(ana, 3, change);
    let replaced = KeeperStopKind::MemberKeysReplaced { member: ana.member };
    assert_eq!(refused(household.ask(&phone, Request::Amount)), stopped(replaced, 3));
    let renewed = Device { keys, ..ana.clone() };
    assert!(matches!(household.ask(&renewed, Request::Amount), Reply::Amount(_)));
}

/// A full library refuses files. Its slots, and the files that its writes wait
/// for, go on.
#[test]
fn a_full_library_takes_slots_and_bound_files() {
    let household = Household::with_amount(20);
    let ana = &household.ana;
    household.create(ana, ana.file(1), PLAIN, b"12345");
    let full = Failed::Full(StorageFull { limit: StorageLimit::Amount, amount: 20, used: 14 });
    assert_eq!(failed(household.try_create(ana, ana.file(2), PLAIN, b"1234567")), full);
    let large = Upload { path: ana.file(3), id: Uuid::from_u128(3), size: GB };
    assert_eq!(failed(household.begin(ana, &large)), full);
    assert_eq!(household.supplier.upload_count(), 0);
    household.create(ana, slot(2), PLAIN, b"a write");
    household.create(ana, ana.file(4), ObjectNote::Bound, b"a cover");
    assert_eq!(household.used(), 28);
}

/// The supplier stores each file, whatever its size, so files take no room
/// from the slots that the service itself stores.
#[test]
fn a_small_file_goes_to_the_supplier() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    household.create(ana, ana.file(1), PLAIN, b"a thumbnail");
    assert_eq!(household.supplier.version_sizes(), [11]);
    assert!(!household.library.host().keys().contains(&records::content(&ana.file(1))));
    // It comes through the service, also over the limit of signed downloads.
    household.library.use_up_downloads();
    let read = Request::Read { path: ana.file(1), range: Some((2, 7)) };
    let (reply, bytes) = household.ask_with(ana, read, b"");
    assert!(matches!(reply, Reply::Reading(_)), "{reply:?}");
    assert_eq!(bytes, b"thumb");
    assert_eq!(household.ask(ana, Request::Delete { path: ana.file(1) }), Reply::Done);
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [0; 0]);
    assert_eq!(household.used(), 9);
}

#[test]
fn a_small_file_is_replaced() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let created = household.try_create(ana, ana.file(1), ObjectNote::Bound, b"first");
    let Reply::Created(first) = created else { panic!("{created:?}") };
    let replace = |bytes| {
        let (path, revision) = (ana.file(1), first.revision);
        household.ask_with(ana, Request::Replace { path, revision }, bytes).0
    };
    assert_eq!(replace(b"another"), Reply::Done);
    assert_eq!(failed(replace(b"a third")), Failed::Conflict);
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [7]);
    let (reply, bytes) =
        household.ask_with(ana, Request::Read { path: ana.file(1), range: None }, b"");
    let Reply::Reading(second) = reply else { panic!("{reply:?}") };
    assert_eq!((second.id, bytes.as_slice()), (first.id, b"another".as_slice()));
    assert_eq!(household.used(), 9 + 7);
}

/// The supplier got a small file, and its answer got lost. The device sends the
/// file again, and the supplier has it once.
#[test]
fn a_small_files_lost_answer_leaves_nothing() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    household.supplier.fail_next("put", SupplierFault::LosesAnswer);
    let lost = household.try_create(ana, ana.file(1), PLAIN, b"a file");
    assert_eq!(failed(lost), Failed::Unavailable);
    assert_eq!(household.used(), 9);
    household.create(ana, ana.file(1), PLAIN, b"a file");
    household.tidy();
    assert_eq!(household.supplier.version_sizes(), [6]);
}

/// Bound files have an amount of their own, which their deletion gives back.
#[test]
fn bound_files_have_a_bound_of_their_own() {
    let household = Household::with_amount(20);
    let ana = &household.ana;
    // 1 GiB and a twentieth of the amount.
    let (allowed, size) = ((1 << 30) + 1, 64 * 1024 * 1024_u64);
    let begin = |number: u64| {
        let upload =
            Upload { path: ana.file(number.into()), id: Uuid::from_u128(number.into()), size };
        household.ask(ana, Request::BeginUpload { upload, note: ObjectNote::Bound })
    };
    for number in 1..=allowed / size {
        assert_eq!(begin(number), Reply::Done);
    }
    let used = allowed / size * size;
    let full = StorageFull { limit: StorageLimit::BoundFiles, amount: allowed, used };
    assert_eq!(failed(begin(9_999)), Failed::Full(full));
    let (device, id) = (ana.device, Uuid::from_u128(1));
    assert_eq!(household.ask(ana, Request::EndUpload { device, id }), Reply::Done);
    assert_eq!(begin(9_999), Reply::Done);
}

/// What a library downloads has a limit of its own: its small objects go on.
#[test]
fn a_library_over_its_download_limit_goes_on_syncing() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let bytes = vec![7; 100_000];
    let upload = crate::fixture::upload(ana.file(1), bytes.len());
    household.send(ana, &upload, &bytes);
    assert_eq!(household.ask(ana, Request::FinishUpload(upload.clone())), Reply::Done);
    household.library.use_up_downloads();
    let read = household.ask(ana, Request::Read { path: ana.file(1), range: None });
    let Failed::Limited { limit: RateLimit::Downloads, seconds } = failed(read) else {
        panic!("another failure")
    };
    household.create(ana, slot(2), PLAIN, b"a write");
    household.clock.advance(Duration::from_secs(seconds.into()));
    assert_eq!(household.read_at(ana, ana.file(1)), bytes);
}

#[test]
fn a_library_that_asks_too_often_waits() {
    let household = Household::with_amount(GB);
    let library = household.library.state().unwrap().library;
    household.library.take(RateLimit::Requests, 10_000, &library).unwrap();
    let limited = Failed::Limited { limit: RateLimit::Requests, seconds: 60 };
    assert_eq!(failed(household.ask(&household.ana, Request::Amount)), limited);
    household.clock.advance(Duration::from_secs(60));
    assert!(matches!(household.ask(&household.ana, Request::Amount), Reply::Amount(_)));
}

/// Eve holds Ana's invite. It gives her the invite's own path, once.
#[test]
fn a_code_gives_its_own_path() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let invite = InviteId(Uuid::from_u128(0x17));
    let code = CodeStatement::sign(
        &ana.keys,
        STORE,
        Keeper::Service(crate::fixture::ADDRESS),
        ana.member,
        ana.device,
        invite,
        NOW + DAY,
    );
    let eve = Device { code: Some(code), ..Device::new(0xe, 5, 5) };
    let own = ObjectPath::join_request(STORE, ana.device, invite);
    assert_eq!(
        refused(household.ask(&eve, Request::Read { path: slot(1), range: None })),
        Refusal::NotAdmitted { ended: false }
    );
    household.create(&eve, own.clone(), PLAIN, b"a request");
    let again = household.try_create(&eve, own.clone(), PLAIN, b"a request");
    assert_eq!(failed(again), Failed::AlreadyExists);
    // Ana ends the invite in place of the request.
    assert_eq!(household.ask(ana, Request::Delete { path: own.clone() }), Reply::Done);
    let marker = InviteEnd { kept_until: NOW + DAY }.encode();
    household.create(ana, own.clone(), PLAIN, &marker);
    assert_eq!(refused(household.ask(&eve, Request::Amount)), Refusal::NotAdmitted { ended: true });
    assert!(matches!(household.ask(&eve, Request::Status { path: own }), Reply::Status(Some(_))));
}

#[test]
fn an_expired_code_makes_no_first_request() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    let invite = InviteId(Uuid::from_u128(0x17));
    let keeper = Keeper::Service(crate::fixture::ADDRESS);
    let code = CodeStatement::sign(&ana.keys, STORE, keeper, ana.member, ana.device, invite, NOW);
    let eve = Device { code: Some(code), ..Device::new(0xe, 5, 5) };
    let own = ObjectPath::join_request(STORE, ana.device, invite);
    let reply = household.try_create(&eve, own, PLAIN, b"a request");
    assert_eq!(refused(reply), Refusal::InviteEnded);
}

#[test]
fn a_listing_has_pages() {
    let household = Household::with_amount(GB);
    let ana = &household.ana;
    for number in 1..=3 {
        household.create(ana, ana.file(number), PLAIN, b"a file");
    }
    let list = |after| {
        let prefix = ObjectPrefix::device_files(STORE, ana.device);
        match household.ask(ana, Request::List { prefix, after }) {
            Reply::Listed { objects, more } => (objects, more),
            reply => panic!("{reply:?}"),
        }
    };
    let (first, more) = list(None);
    assert!(more);
    assert_eq!((first.len(), &first[0].path), (2, &ana.file(1)));
    let (rest, more) = list(first.last().map(|object| object.path.clone()));
    assert!(!more);
    assert_eq!(rest.iter().map(|object| &object.path).collect::<Vec<_>>(), [&ana.file(3)]);
}
