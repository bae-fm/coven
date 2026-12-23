//! A write made before a circle member's removal keeps its authored
//! permission after the removal, as the Lean model decides it.
#![cfg(feature = "test-utils")]
use coven_format::admin::StoreChange;
use coven_merge::Audience;
use coven_sync::test_support::group::*;
use coven_sync_base::test_support::run_lean;

async fn offline_circle_write(compare: bool) {
    use serde_json::json;
    let group = Group::new();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let circle = ana.invites().create_circle("Gifts".into()).await.unwrap();
    ana.sync
        .operations()
        .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
        .await
        .unwrap();
    ben.sync.pass().await.unwrap();
    pin(ben.database(), "00000000-0000-4000-8000-000000000001", circle, "before removal").await;
    let originals = ben.database().waiting_snapshot_headers().await.unwrap();
    let original = originals
        .iter()
        .find(|header| header.parts.iter().any(|part| part.audience == Audience::Circle(circle)))
        .unwrap()
        .clone();
    ana.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
    let removal = ana.database().applied_slot().await.unwrap();
    assert!(original.header.read_through < removal);
    let mut after_read = original.clone();
    after_read.header.read_through = removal;
    let (before_allowed, after_allowed) = {
        let history = ana.history().await;
        (history.write_signer(&original).is_ok(), history.write_signer(&after_read).is_ok())
    };
    assert!(before_allowed);
    assert!(!after_allowed);
    ben.sync.pass().await.unwrap();
    ana.sync.pass().await.unwrap();
    assert_eq!(
        pins(ana.database()).await,
        vec![("00000000-0000-4000-8000-000000000001".into(), "before removal".into())]
    );
    if compare {
        // Prefix zero projects the shared state immediately before removal.
        let part = |read_through| {
            json!({"audience":1,"version":1,"read_through":read_through,
            "unique_claims":[],"owner_creations":[],"writes":[1],"rows":[]})
        };
        let input = json!({"kind":"apply","member_count":3,
            "initial":{"name":"sequence tests","members":[{"member":0,"role":"admin","key_gen":0},
                {"member":2,"role":"member","key_gen":0}],
                "devices":[{"device":0,"member":0},{"device":2,"member":2}]},
            "audiences":[{"audience":1,"version":1,"writers":[0,2]}],
            "slots":[{"kind":"admin","device":0,"claim":1,"digest":"removal",
                "entry":{"kind":"circleMember","audience":1,"member":2,"allowed":false}},
                {"kind":"writes","device":2,"claim":1,"digest":"before","key_gen":0,"parts":[part(0)]},
                {"kind":"writes","device":2,"claim":2,"digest":"after","key_gen":0,"parts":[part(1)]}]});
        let model = run_lean("COVEN_SEQUENCE_LEAN", &input);
        let refused = model["audiences"][0]["refused"].as_array().unwrap();
        assert_eq!(
            (!refused.contains(&json!(2)), !refused.contains(&json!(3))),
            (before_allowed, after_allowed)
        );
    }
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}

#[tokio::test]
async fn circle_write_uses_authored_permission_after_removal() {
    offline_circle_write(false).await;
}

#[tokio::test]
#[ignore = "requires COVEN_SEQUENCE_LEAN; lean_differential_test builds sequenceRunner"]
async fn sequence_authored_circle_permission_matches_lean() {
    offline_circle_write(true).await;
}
