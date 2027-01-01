use super::*;
use crate::test_support::KeysGroup;
use coven_database::test_utils::LiveSql;
use coven_storage::RelayVouch;
use std::time::{Duration, UNIX_EPOCH};

/// What the store keeps of a vouch is there again when it is read, whichever of
/// its parts are set.
#[tokio::test]
async fn the_saved_vouch_is_read_back() {
    let device = KeysGroup::new().device(1).await;
    let record = StoreVouch::new(device.database.clone(), device.waits.clone());
    assert_eq!(record.saved().await.unwrap(), SavedVouch::default());
    let at = |seconds| UNIX_EPOCH + Duration::from_secs(seconds);
    for saved in [
        SavedVouch { phone: Some(PhoneId([7; 32])), until: Some(at(9000)), held: None },
        SavedVouch {
            phone: Some(PhoneId([8; 32])),
            until: None,
            held: Some((VouchLimit::Computers, at(5000))),
        },
        SavedVouch { held: Some((VouchLimit::Requests, at(6000))), ..SavedVouch::default() },
        SavedVouch::default(),
    ] {
        record.save(saved).await.unwrap();
        assert_eq!(record.saved().await.unwrap(), saved);
    }
}

/// The store's row takes each standing that coven shows.
#[tokio::test]
async fn each_standing_has_its_name_in_the_row() {
    let device = KeysGroup::new().device(1).await;
    let record = StoreVouch::new(device.database.clone(), device.waits.clone());
    let now = Some(device.clock.now());
    let sql = "SELECT relay_vouch FROM coven_sync_status WHERE relay_vouch IS NOT NULL";
    let row = LiveSql::of(sql, |row| row.get::<_, String>(0)).one();
    let mut shown = device.database.subscribe::<_, DbError>(row);
    for vouch in [
        RelayVouch::Off,
        RelayVouch::Asking,
        RelayVouch::Valid,
        RelayVouch::Unanswered,
        RelayVouch::TooManyRequests,
        RelayVouch::TooManyComputers,
        RelayVouch::NeedsConnection,
        RelayVouch::CannotAttest,
        RelayVouch::Revoked,
        RelayVouch::Fault,
    ] {
        record.show(VouchStatus { vouch, until: now, next: now });
        assert_eq!(shown.next_inline().await.unwrap().unwrap(), vouch.name());
    }
}
