use super::*;

/// Ben's entry is beaten to its slot by Ana's removal of him from Gifts. His
/// call applies it, undoes what is left and fails; the copies he claimed stay
/// in history, and the key they carry counts as exposed (§11.3, §12.2).
#[tokio::test]
async fn a_rotation_beaten_to_its_slot_by_a_removal_is_rejected_and_its_copies_stay_exposed() {
    let creates = rotation_creates().await;
    let (group, ana, ben, circle) = gifts().await;
    let audience = coven_merge::Audience::Circle(circle);
    let keys_before: Vec<_> =
        ben.sync.history.keys.read().unwrap().unwrap().circle_key_ids(circle).collect();
    let copies = ben.sync.history.lock().await.history().copies.len();
    let result = rotating(&group, &ben, circle, creates, async || {
        ana.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
    })
    .await;
    assert!(
        matches!(result, Err(SyncError::Rejected(OperationRejection::NotAllowed))),
        "{result:?}"
    );
    assert!(ben.database().operations().await.unwrap().is_empty());
    let ring = ben.sync.history.keys.read().unwrap().unwrap();
    let rotated: Vec<_> =
        ring.circle_key_ids(circle).filter(|key| !keys_before.contains(key)).collect();
    assert_eq!(rotated.len(), 1, "the new key stays in custody");
    let session = ben.sync.history.lock().await;
    assert!(session.history().copies.len() > copies, "the claimed copies stay in history");
    assert!(session.history().exposed(&audience, rotated[0]));
    drop(session);
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
