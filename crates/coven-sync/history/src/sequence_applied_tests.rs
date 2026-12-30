use super::*;
use coven_format::{floor::OriginalSlot, snapshot_rows::AdminSlot};

fn entry(applied: bool) -> KeptSlot {
    let original = OriginalSlot { slot: coven_merge::slot(4), object: vec![1] };
    KeptSlot::Admin(AdminSlot { original, applied })
}

/// A snapshot that says that an entry took effect, when this device
/// refused it, has another history than the device.
#[test]
fn a_snapshot_that_gives_an_entry_another_answer_is_refused() {
    let ours = AppliedSlots { through: 9, kept: vec![entry(false)] };
    let path = ObjectPath::slot(
        coven_foundation::id_source::StoreId(uuid::Uuid::nil()),
        coven_merge::slot(9).into(),
    );
    assert!(ours.check_snapshot(&[entry(false)], 8, &path).is_ok());
    assert!(ours.check_snapshot(&[entry(true)], 8, &path).is_err());
}
