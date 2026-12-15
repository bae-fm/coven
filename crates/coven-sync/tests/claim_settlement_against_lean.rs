//! A device's settlement of its own kept claim, against the Lean model's
//! `settle` (§5.1).

#![cfg(feature = "test-utils")]
use coven_database::{ClaimAttempt, ClaimSettlement, ClaimWork};
use coven_format::{
    admin::StoreChange,
    sealed_slot::{SlotKind, SlotObjectPrefix},
    sequence::{SlotFrame, SlotHeader},
};
use coven_storage::{ObjectPath, Storage};
use coven_sync::test_support::group::{access, Group};
use coven_sync::SyncError;
use coven_sync_base::test_support::{assert_lean_agrees, LeanCase};
use coven_sync_objects::slot_object;
use serde_json::json;
use std::io::Cursor;

async fn compare(prior: usize, current: usize, offset: u64) -> LeanCase {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    for i in 0..prior {
        ana.hold_key(&format!("prior-{i}")).await;
        ana.sync
            .operations()
            .administer(StoreChange::SetAccess {
                member: ana.identity.member(),
                access: access(&format!("prior-{i}")),
            })
            .await
            .unwrap();
    }
    let after = ana.database().applied_slot().await.unwrap();
    let number = ana.database().claim_counter().await.unwrap() + 1;
    let path = ObjectPath::slot(group.store, (after + 1).try_into().unwrap());
    let seal = |n, name: &str| {
        slot_object::seal_bounded(
            &path,
            &SlotHeader {
                device: ana.device_id(),
                claim: n,
                author: ana.identity.member(),
                after,
            },
            &SlotFrame::Admin(StoreChange::SetAccess {
                member: ana.identity.member(),
                access: access(name),
            }),
            SlotObjectPrefix {
                format: coven_format::FormatVersion::CURRENT,
                key: group.ring.store_key_ids().next().unwrap(),
                kind: SlotKind::Admin,
            },
            &group.ring,
            &ana.identity,
        )
        .unwrap()
    };
    let own = seal(number, "own");
    let mut hash = coven_crypto::ObjectHasher::new();
    hash.update(&own);
    let digest = format!("{:?}", hash.finish().as_bytes());
    let journal = own.clone();
    let attempted = path.clone();
    ana.database()
        .begin_claim(ClaimWork::Writes(0), move |n| {
            assert_eq!(n, number);
            Ok::<_, SyncError>(ClaimAttempt { path: attempted, bytes: Cursor::new(journal) })
        })
        .await
        .unwrap();
    let incoming_number = match current {
        3 => number + offset,
        4 => number - 1,
        _ => number,
    };
    let current_json = match current {
        0 => serde_json::Value::Null,
        1 => {
            group.storage.create(&path, &own).await.unwrap();
            json!({"device":ana.device_id().0,"number":number,"bytes":"own"})
        }
        2..=4 => {
            group.storage.create(&path, &seal(incoming_number, "copy")).await.unwrap();
            json!({"device":ana.device_id().0,"number":incoming_number,"bytes":"different"})
        }
        _ => unreachable!(),
    };
    let input = json!({"kind":"settle","recorded":{"device":ana.device_id().0,"number":number,"slot":after+1,"bytes":"own","digest":digest},
        "current":current_json,"floor":{"first_kept":1,"last_claims":[]}});
    let result = ana.settle_open(&mut group.ring.clone()).await;
    let verdict = match result {
        Ok(Some(ClaimSettlement::Landed)) => "landed",
        Ok(Some(ClaimSettlement::Retry)) => "retry",
        Err(SyncError::DeviceIdInUse(_)) => "copy",
        other => panic!("unexpected settlement {other:?}: {input}"),
    };
    ana.database().close().await.unwrap();
    LeanCase::new(input, json!(verdict))
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_kept_settlement_exhaustive_matches_lean() {
    let mut cases = Vec::new();
    for prior in 0..3 {
        for current in 0..5 {
            cases.push(compare(prior, current, 1).await);
        }
    }
    assert_lean_agrees(cases);
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; scripts/check.sh builds sequenceRunner"]
async fn sequence_kept_settlement_seeded_matches_lean() {
    let mut cases = Vec::new();
    let mut rng = 0xc01d_u64;
    for _ in 0..16 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        cases.push(
            compare((rng % 6) as usize, ((rng >> 8) % 5) as usize, 1 + ((rng >> 16) % 100))
                .await,
        );
    }
    assert_lean_agrees(cases);
}
