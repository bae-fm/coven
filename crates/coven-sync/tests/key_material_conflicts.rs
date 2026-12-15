//! A store key that custody holds under a key's id with other material than
//! the history names fails opening and unlocking with that key's material
//! error, and custody keeps what it held (E5).

#![cfg(feature = "test-utils")]
use coven_crypto::StoreKeyring;
use coven_merge::Audience;
use coven_sync::test_support::group::Group;
use coven_sync::SyncError;

/// A store key custody holds under the store key's id with other material
/// conflicts with this member's copy in history: opening the sequence fails
/// with that key's material error, and custody keeps what it held (E5).
#[tokio::test]
async fn a_held_key_whose_material_conflicts_fails_with_its_material_error() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let key = group.ring.store_key_ids().next().unwrap();
    let conflicting = StoreKeyring::new(coven_crypto::StoreKey::from_bytes(key, [9; 32]));
    ana.persist_ring(&conflicting);
    let result = ana.open_owner().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Key(coven_crypto::MaterialError::StoreKeyConflict(id))) if *id == key
        ),
        "{:?}",
        result.err()
    );
    assert_eq!(ana.ring().to_secret_bytes().as_bytes(), conflicting.to_secret_bytes().as_bytes());
    ana.database().close().await.unwrap();
}

/// Ben's custody holds Ana's rotated store key under its id with other
/// material before he has read the rotation. Opening the sequence finds
/// nothing wrong in the history he applied; unlocking reads the rotation,
/// whose copy for Ben is sound, and fails with the held key's material
/// error, not as damage to the copy, and custody keeps what it held (E5).
#[tokio::test]
async fn unlocking_against_a_held_key_whose_material_conflicts_fails_with_its_material_error() {
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ana.sync.keys().rotate_key(Audience::Store).await.unwrap();
    let rotated = ana
        .history()
        .await
        .introductions
        .iter()
        .rev()
        .find(|introduction| introduction.audience == Audience::Store)
        .map(|introduction| introduction.key)
        .unwrap();
    let mut conflicting = ben.ring();
    assert!(conflicting.store_key_ids().all(|key| key != rotated));
    conflicting.insert_store_key(coven_crypto::StoreKey::from_bytes(rotated, [9; 32])).unwrap();
    ben.persist_ring(&conflicting);
    let opened = ben.open_owner().await.unwrap();
    let result = opened.sequence().unlock().await;
    assert!(
        matches!(
            &result,
            Err(SyncError::Key(coven_crypto::MaterialError::StoreKeyConflict(id))) if *id == rotated
        ),
        "{result:?}"
    );
    assert_eq!(ben.ring().to_secret_bytes().as_bytes(), conflicting.to_secret_bytes().as_bytes());
    for device in [&ana, &ben] {
        device.database().close().await.unwrap();
    }
}
