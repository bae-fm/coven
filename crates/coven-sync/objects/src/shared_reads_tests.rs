use crate::test_support::Household;
use coven_database::PublishedRead;
use coven_foundation::id_source::DeviceId;
use coven_merge::Audience;
use coven_sync_base::test_support::effects::circle;
use std::collections::BTreeMap;

/// Through which slot Ben's phone had read, when its last write claims all of
/// Household's slots, and since its migration it had read a circle through slot
/// 1 alone: the circle that the admission of `member` made.
fn read_by_bens_phone(member: u8) -> (u64, u64) {
    let household = Household::new();
    let read_through = household.slots;
    let circle = Audience::Circle(circle(member).circle);
    let shared = BTreeMap::from([(Audience::Store, read_through), (circle, 1)]);
    let published = BTreeMap::from([(DeviceId(2), PublishedRead { read_through, shared })]);
    let read = household.history.read_by(&published);
    assert_eq!(read.len(), 1);
    (read[&DeviceId(2)], read_through)
}

#[test]
fn a_circle_nobody_raised_holds_back_its_members_devices() {
    let (read, _) = read_by_bens_phone(2);
    assert_eq!(read, 1);
}

/// Ben isn't in the circle that Ana's creation of the store made her.
#[test]
fn a_circle_nobody_raised_holds_back_no_other_device() {
    let (read, claimed) = read_by_bens_phone(1);
    assert_eq!(read, claimed);
}
