use super::*;
use crate::fixture::{Device as Person, STORE};
use coven_crypto::MemberKeys;
use coven_foundation::id_source::{InviteId, ObjectId};
use uuid::Uuid;

const KEEPER: Keeper<'static> = Keeper::Service("https://storage.example");

fn statement(person: &Person) -> AccessStatement {
    let access = person.access.public();
    AccessStatement::sign(person.member, &person.keys, STORE, KEEPER, person.device, &access)
}

fn slot(number: u64) -> NonZeroU64 {
    NonZeroU64::new(number).unwrap()
}

/// Ana founded the store with device 1, and admitted Dan with device 4.
fn ana_and_dan() -> (Roster, Person, Person) {
    let (ana, dan) = (Person::new(0xa, 1, 1), Person::new(0xd, 4, 4));
    let mut roster = Roster::founded(ana.member, ana.keys.public_keys().signing, ana.device);
    roster.apply(&statement(&ana), slot(2), &dan.admission(false)).unwrap();
    (roster, ana, dan)
}

/// Dan lost his phone. His recovery gives him another pair and another device,
/// and stops the lost one.
#[test]
fn a_recovery_stops_the_members_earlier_devices() {
    let (mut roster, ana, dan) = ana_and_dan();
    let recovered = Person::new(0xd, 5, 5);
    let change = MembershipChange::RecoverMember {
        member: dan.member,
        signing: recovered.keys.public_keys().signing,
        device: recovered.device,
    };
    assert_eq!(roster.apply(&statement(&ana), slot(3), &change), Ok(vec![dan.device]));
    assert_eq!(roster.standing(&statement(&recovered)), Standing::Inside);
    let kind = KeeperStopKind::MemberKeysReplaced { member: dan.member };
    let stop = KeeperStop { kind, slot: slot(3) };
    assert_eq!(roster.standing(&statement(&dan)), Standing::Stopped(stop));
}

/// An entry that changes what is changed already stops nobody.
#[test]
fn a_change_that_is_made_already_changes_nothing() {
    let (mut roster, ana, dan) = ana_and_dan();
    let before = roster.clone();
    let signing = dan.keys.public_keys().signing;
    for change in
        [dan.admission(true), MembershipChange::ReplaceMemberKeys { member: dan.member, signing }]
    {
        assert_eq!(roster.apply(&statement(&ana), slot(3), &change), Ok(Vec::new()));
        assert_eq!(roster, before);
    }
}

#[test]
fn the_first_stop_stays() {
    let (mut roster, ana, dan) = ana_and_dan();
    let removals = [
        MembershipChange::RemoveDevice { device: dan.device },
        MembershipChange::RemoveMember { member: dan.member },
    ];
    for (number, change) in (3..).zip(&removals) {
        roster.apply(&statement(&ana), slot(number), change).unwrap();
    }
    let stop = KeeperStop { kind: KeeperStopKind::DeviceRemoved, slot: slot(3) };
    assert_eq!(roster.standing(&statement(&dan)), Standing::Stopped(stop));
}

/// An admin who becomes a plain member admits nobody.
#[test]
fn a_changed_role_counts_from_its_slot() {
    let (mut roster, ana, dan) = ana_and_dan();
    let eve = Person::new(0xe, 6, 6).admission(false);
    assert_eq!(roster.apply(&statement(&dan), slot(3), &eve), Err(NotTheirs));
    let promote = MembershipChange::ChangeRole { member: dan.member, admin: true };
    roster.apply(&statement(&ana), slot(3), &promote).unwrap();
    let demote = MembershipChange::ChangeRole { member: ana.member, admin: false };
    roster.apply(&statement(&dan), slot(4), &demote).unwrap();
    assert_eq!(roster.apply(&statement(&ana), slot(5), &eve), Err(NotTheirs));
    roster.apply(&statement(&dan), slot(5), &eve).unwrap();
}

/// Each device deletes what it stored, and what a gone device of its member
/// left. An admin's deletes what a gone device left once its member has no
/// other device.
#[test]
fn who_deletes_what_a_gone_device_left() {
    let (mut roster, ana, dan) = ana_and_dan();
    let laptop = Person::new(0xd, 4, 5);
    let register = MembershipChange::AddDevice { replaces: None };
    roster.apply(&statement(&laptop), slot(3), &register).unwrap();
    let file = ObjectPath::file(STORE, dan.device, ObjectId(Uuid::from_u128(1)));
    let request = ObjectPath::join_request(STORE, dan.device, InviteId(Uuid::from_u128(1)));
    let marker = ObjectPath::device_gone(STORE, dan.device);
    let deletes = |roster: &Roster, who: &Person, path: &ObjectPath| {
        roster.allows(who.device, ObjectChange::Delete, path)
    };
    assert!(deletes(&roster, &dan, &file));
    assert!(!deletes(&roster, &laptop, &file) && !deletes(&roster, &ana, &file));
    let remove = |device| MembershipChange::RemoveDevice { device };
    roster.apply(&statement(&ana), slot(4), &remove(dan.device)).unwrap();
    assert!(deletes(&roster, &laptop, &file) && !deletes(&roster, &ana, &file));
    for who in [&laptop, &ana] {
        assert!(deletes(&roster, who, &request) && !deletes(&roster, who, &marker));
        assert!(roster.allows(who.device, ObjectChange::Create, &marker));
    }
    roster.apply(&statement(&ana), slot(5), &remove(laptop.device)).unwrap();
    assert!(deletes(&roster, &ana, &file));
}

/// A code outlives the pair that signed it, and not its maker.
#[test]
fn a_code_counts_while_its_maker_is_there() {
    let (mut roster, ana, dan) = ana_and_dan();
    let invite = InviteId(Uuid::from_u128(1));
    let code = |keys: &MemberKeys| {
        CodeStatement::sign(keys, STORE, KEEPER, dan.member, dan.device, invite, 9)
    };
    let standing =
        |roster: &Roster, code: &CodeStatement| roster.code(code, STORE, "https://storage.example");
    let made = code(&dan.keys);
    assert_eq!(standing(&roster, &made), CodeStanding::Made);
    assert_eq!(standing(&roster, &code(&ana.keys)), CodeStanding::Unknown);
    let signing = MemberKeys::from_seed(9).public_keys().signing;
    let replace = MembershipChange::ReplaceMemberKeys { member: dan.member, signing };
    roster.apply(&statement(&dan), slot(3), &replace).unwrap();
    assert_eq!(standing(&roster, &made), CodeStanding::Made);
    let remove = MembershipChange::RemoveMember { member: dan.member };
    roster.apply(&statement(&ana), slot(4), &remove).unwrap();
    assert_eq!(standing(&roster, &made), CodeStanding::MakerGone);
}
