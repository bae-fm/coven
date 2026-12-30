//! A device keeps the record of a change while a write that it could still land
//! itself could name the change, so each device gives that write one verdict
//! (§16.7).
#![cfg(feature = "test-utils")]
use coven_database::{test_support, IncomingSlot, SlotContent, StoreDatabase};
use coven_format::write::WriteRecord;
use coven_sync::test_support::group::{insert, rows, Device, Group};

async fn retitle(device: &Device, title: &'static str) {
    device
        .database()
        .write(move |sql| {
            sql.execute("UPDATE notes SET title=?1", [title])?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Apply `write` of `ben`'s device as the next slot on `device`.
async fn apply(device: &Device, ben: &Device, write: WriteRecord) {
    let database: &StoreDatabase = device.database();
    let after = database.applied_slot().await.unwrap();
    let header = coven_format::sequence::SlotHeader {
        device: ben.device_id(),
        claim: 1_000,
        author: ben.identity.member(),
        after,
    };
    let applied = database
        .apply_slot::<coven_sync_base::PendingRecord, _, _>(
            IncomingSlot {
                slot: coven_merge::slot(after + 1),
                header,
                digest: [1; 32],
                content: SlotContent::Writes {
                    size: 1,
                    writes: vec![test_support::stream(write.into())],
                },
            },
            device.identity.member(),
            device.history().await.writers(),
            || Ok(()),
        )
        .await
        .unwrap();
    assert_eq!(applied, coven_database::ApplyOutcome::Applied);
}

/// Ben's title is replaced by Ana's, and she lands a write that read past hers.
/// Ben's last landed write is the replaced one. A changed app on Ben's device
/// then lands an edit over his replaced title, with a `read_through` that no
/// check refuses, since it is past his last landed write's. Ana's device and
/// Ben's, whose snapshot another device could have loaded, show the same title.
#[tokio::test]
async fn a_late_edit_of_the_forgetting_device_is_judged_alike() {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    insert(ana.database(), "note", "first").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    retitle(&ben, "ben").await;
    ben.sync.pass().await.unwrap();

    // The write that the changed app lands is one that Ben's device could have
    // made before it read Ana's title.
    let (ben, changed) = group.copy(ben).await;
    ana.sync.pass().await.unwrap();
    retitle(&ana, "ana").await;
    ana.sync.pass().await.unwrap();
    insert(ana.database(), "other", "past the replaced title").await;
    ana.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(3600));
    retitle(&changed, "late").await;
    let write = test_support::records(changed.database()).pop().unwrap();

    for device in [&ana, &ben] {
        apply(device, &ben, write.clone()).await;
    }
    let shown = [rows(ana.database()).await, rows(ben.database()).await];
    for device in [ana, ben, changed] {
        device.database().close().await.unwrap();
    }
    assert_eq!(shown[0][0], ("note".into(), "late".into()));
    assert_eq!(shown[0], shown[1]);
}
