//! Which device raises a circle, and the writes that wait for a circle's
//! raise.

use crate::test_support::*;
use coven_database::{DbError, Replacement, StoreDatabase};
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_sync_operations::test_support::{private_circle, OperationsGroup};
use coven_sync_sequence::test_support::MadeStores;

async fn deed(db: &StoreDatabase, id: &'static str, circle: CircleId, title: &'static str) {
    db.write(move |sql| {
        sql.execute("INSERT INTO deeds VALUES(?1,?2,?3)", (id, circle.to_string(), title))?;
        Ok(())
    })
    .await
    .unwrap();
}
async fn deeds(db: &StoreDatabase) -> Vec<(String, String)> {
    db.read(|sql| {
        Ok::<_, DbError>(sql.query("SELECT id,title FROM deeds ORDER BY id", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?)
    })
    .await
    .unwrap()
}

/// Ana's circle Garden, which Ben, an admin, isn't in, on the old app, and
/// Ben's installation opened by an app with a breaking migration to version 2:
/// a copy of the store this test process made.
async fn garden_before_ben() -> (RetentionGroup, RetentionDevice, RetentionDevice, CircleId) {
    static GARDEN: MadeStores<CircleId> = MadeStores::new();
    let group = RetentionGroup::new();
    group.journal_raises();
    let ([ana, ben], garden) = GARDEN
        .copy_into(&group, |storage| async move {
            let group = RetentionGroup { base: OperationsGroup::on(storage) };
            let (ana, ben) = group.admitted().await;
            let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
            ben.retention.pass().await.unwrap();
            group.made([&ana, &ben], garden).await
        })
        .await;
    let ana = group.open_copy(ana).await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.open_copy(ben).await;
    (group, ana, ben, garden)
}

/// Ana's phone prepares Garden on the old app, so its creation entry records
/// base 0, and her app updates with a breaking migration before the entry
/// applies. Her migration raised only what she read then, the store, and that
/// raise has finished. Garden has no rows when its creation applies, so her
/// phone holds its state at version 2 and raises it; without that, Garden
/// would stay below her version and none of her Garden snapshots would count
/// (§15.5, §18.3).
#[tokio::test]
async fn a_circle_its_maker_migrated_before_creating_is_raised_by_the_maker() {
    use coven_foundation::id_source::{IdSource, KeyId};
    use coven_sync_operations::Request;
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(ana.database.store_state().await.unwrap().reached(&coven_merge::Audience::Store), 2);
    assert!(ana.database.raise_captures().await.unwrap().is_empty());
    assert!(ana.database.operations().await.unwrap().is_empty());

    // The entry as her phone prepared it before the update, its key in
    // custody.
    let garden = CircleId(group.ids.new_id());
    let key = coven_crypto::CircleKey::from_bytes(garden, KeyId(group.ids.new_id()), [9; 32]);
    let mut ring = ana.keys.read().unwrap().unwrap();
    let (key_id, hash) = (key.id(), key.hash());
    ring.insert_circle_key(key).unwrap();
    ana.keys.persist(&ring).unwrap();
    ana.operations
        .start_request_row(
            Request::Change(coven_format::admin::StoreChange::CreateCircle {
                circle: garden,
                name: "Garden".into(),
                breaking_version: 0,
                key: key_id,
                key_hash: hash,
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    let state = ana.database.store_state().await.unwrap();
    assert!(state.reads_circle(garden, &ana.identity.member()));
    assert_eq!(state.circles[&garden].base, 0);
    assert_eq!(state.reached(&coven_merge::Audience::Circle(garden)), 2);
    assert!(ana.database.raise_captures().await.unwrap().is_empty());
    let announced = ana.operations.snapshot(coven_merge::Audience::Circle(garden)).await.unwrap();
    let history = ana.history.lock().await.history().clone();
    assert_eq!(history.announcements[&announced].breaking_version, 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's app migrates while he reads only the store, and Ana, still on the old
/// app, then adds him to Garden. Ben never held Garden's rows at version 0, so
/// he can't make its raise body and doesn't raise it. Ana's update captures
/// Garden, which she held, and raises it; Ben reloads Garden from her raise,
/// and his Garden snapshots count from then on (§15.7, §18.3).
#[tokio::test]
async fn a_circle_joined_after_migrating_is_raised_by_a_member_who_held_it() {
    let (group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ben.database.store_state().await.unwrap();
    assert!(state.reads_circle(garden, &ben.identity.member()));
    assert_eq!(state.reached(&coven_merge::Audience::Store), 2);
    assert_eq!(state.reached(&coven_merge::Audience::Circle(garden)), 0);
    assert!(ben.database.raise_captures().await.unwrap().is_empty());

    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.reached(&coven_merge::Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&coven_merge::Audience::Circle(garden)].snapshot.device, ana.device);
    let announced = ben.operations.snapshot(coven_merge::Audience::Circle(garden)).await.unwrap();
    let history = ben.history.lock().await.history().clone();
    assert_eq!(history.announcements[&announced].breaking_version, 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's app reached version 2 before Ana added him to Garden, which nobody
/// has raised. His pin in Garden is written at version 2, which Garden hasn't
/// reached, and every device would refuse it there, so it waits in his queue,
/// Ben's one write pins into Garden and into Orchard, neither raised. Ana
/// was removed from Orchard after adding him, so only Garden's raise comes: it ends the
/// write's wait for Garden, and the write records its wait for Orchard in
/// Ben's pin in Garden waits for Garden's raise, and he deletes Garden
/// instead. Nobody can raise a deleted circle, so the pin waits for nothing:
/// applying the deletion ends its record, his next pass sends it and the
/// note behind it, and Garden takes the pin out with its other rows (§15.9,
/// Ana's update starts raising Garden, and storage refuses the raise's
/// snapshot, so the raise stays journaled. Ben deletes Garden before it
/// resumes. Nobody raises a deleted circle, so on resuming the raise finds
/// nothing to claim: it adopts that state as it would an established
/// version, deletes its snapshot and ends satisfied, not rejected (§15.9,
/// §18.3).
#[tokio::test]
async fn a_raise_started_before_its_circle_is_deleted_claims_nothing() {
    use coven_storage::test_utils::Faults;
    let (group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();

    let ana = group.reopen(ana).await;
    let refused: std::collections::BTreeMap<_, _> = (1..=8)
        .map(|number| {
            let path = coven_storage::ObjectPath::snapshot(
                group.store,
                coven_merge::Audience::Circle(garden),
                ana.device,
                std::num::NonZeroU64::new(number).unwrap(),
            );
            (path, (coven_storage::StorageFailure::Network, 503))
        })
        .collect();
    ana.storage.set_faults(Faults { create_failures: refused, ..Faults::none() }).await;
    ana.retention.pass().await.unwrap();
    let raise = ana
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == coven_database::operation_kind::SEQUENCE)
        .expect("the raise stays journaled, waiting to upload its snapshot");
    ana.storage.set_faults(Faults::none()).await;

    ben.operations
        .administer(coven_format::admin::StoreChange::DeleteCircle { circle: garden })
        .await
        .unwrap();
    // The pass applies the deletion; the raise waits for its retry.
    ana.retention.pass().await.unwrap();
    ana.history.retry_operation(raise.id).await.unwrap();
    let member = ana.member.read().unwrap().unwrap();
    let mut session = ana.history.lock().await;
    let mut ring = ana.sequence.ring(&mut session, &member).await.unwrap();
    let outcome = ana
        .operations
        .run_administration(&mut session, &mut ring, &member, raise.id)
        .await
        .unwrap();
    assert_eq!(outcome, coven_sync_base::operation_outcome::EntryOutcome::Satisfied);
    drop(session);
    let operations = ana.database().operations().await.unwrap();
    assert!(operations.is_empty(), "{operations:?}");
    let session = ana.history.lock().await;
    assert!(!session
        .history()
        .announcements
        .values()
        .any(
            |announcement| announcement.snapshot.audience == coven_merge::Audience::Circle(garden)
        ));
    drop(session);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana's breaking update journals the store's raise to version 2, and her
/// phone stops before the raise takes its snapshot. Her app then updates
/// again, to version 3, adding a column: her capture moves to version 3, so
/// the snapshot she takes is at version 3, and the journaled raise to 2 has
/// nothing left to raise. It ends, and the raise publishes version 3, the
/// version its snapshot is taken at (§18.5).
#[tokio::test]
async fn an_addition_moves_a_raise_journaled_before_its_snapshot() {
    use coven_merge::Audience;
    use coven_sync_operations::Request;
    use coven_sync_operations::SnapshotRequest;
    let group = RetentionGroup::new();
    group.journal_raises();
    let ana = group.created().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    ana.operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: Audience::Store,
                purpose: coven_format::sequence::Purpose::Raise(2),
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();

    group.version.store(3, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    // The store's capture and Ana's private circle's each move to 3.
    let moved = ana.database().raise_captures().await.unwrap();
    let moved: Vec<_> =
        moved.iter().map(|capture| (capture.audience.clone(), capture.version)).collect();
    let private = Audience::Circle(private_circle(&ana).await);
    assert_eq!(moved.len(), 2);
    assert!(moved.contains(&(Audience::Store, 3)) && moved.contains(&(private, 3)), "{moved:?}");
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Store), 3);
    assert!(ana.database().raise_captures().await.unwrap().is_empty());
    let operations = ana.database().operations().await.unwrap();
    assert!(operations.is_empty(), "{operations:?}");
    ana.database.close().await.unwrap();
}

/// Ana's update journals the store's raise to version 2, and her phone stops
/// at the raise's snapshot step: its migration marker hasn't landed yet. Ben
/// then writes, and her next pass applies his slot and lands her marker, so
/// the state her raise prepared at is behind the one she has applied. The
/// raise takes its capture again from that state when it resumes, and
/// publishes (§16.3, §18.5).
#[tokio::test]
async fn a_raise_resumed_at_its_snapshot_after_a_pass_applied_more_publishes() {
    use coven_merge::Audience;
    use coven_sync_operations::Request;
    use coven_sync_operations::SnapshotRequest;
    let group = RetentionGroup::new();
    group.journal_raises();
    let (ana, ben) = group.admitted().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let raise = ana
        .operations
        .start_request_row(
            Request::Snapshot(SnapshotRequest {
                audience: Audience::Store,
                purpose: coven_format::sequence::Purpose::Raise(2),
            }),
            coven_database::operation_kind::COVEN,
        )
        .await
        .unwrap();
    let member = ana.member.read().unwrap().unwrap();
    let mut session = ana.history.lock().await;
    let mut ring = ana.sequence.ring(&mut session, &member).await.unwrap();
    let stopped = ana.operations.run_administration(&mut session, &mut ring, &member, raise).await;
    assert!(
        matches!(
            stopped,
            Err(coven_sync_base::SyncError::Database(coven_database::DbError::ClaimUnsettled))
        ),
        "{stopped:?}"
    );
    drop(session);

    insert(ben.database(), "b", "Ben's note").await;
    ben.retention.pass().await.unwrap();
    ana.history.retry_operation(raise).await.unwrap();
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let state = ana.database().store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Store), 2);
    assert!(ana.database().raise_captures().await.unwrap().is_empty());
    let operations = ana.database().operations().await.unwrap();
    assert!(operations.is_empty(), "{operations:?}");
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's app migrates while he reads only the store. Ana, still on the old
/// app, pins in Garden, adds him, pins again and writes a store row. His passes
/// go past the admission and Garden's later writes without stopping: the store
/// goes on, Garden's parts pass unread, writes into Garden are refused, and the
/// device queues the migration write its rebuild of Garden will run under,
/// read through the admission's slot (§18.3, §18.4).
#[tokio::test]
async fn a_circle_readable_below_the_devices_version_waits_for_its_rebuild_while_the_pass_goes_on()
{
    use coven_merge::Audience;
    let (_group, ana, ben, garden) = garden_before_ben().await;
    pin(ana.database(), "00000000-0000-4000-8000-000000000001", garden, "before").await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    let admitted = ana.database().applied_slot().await.unwrap();
    ana.retention.pass().await.unwrap();
    pin(ana.database(), "00000000-0000-4000-8000-000000000002", garden, "after").await;
    insert(ana.database(), "00000000-0000-4000-8000-000000000003", "store row").await;
    ana.retention.pass().await.unwrap();
    let written = ana.database().applied_slot().await.unwrap();
    assert!(written > admitted);

    ben.retention.pass().await.unwrap();
    // The device's rebuild marker is queued, read through the admission.
    let queued = ben.database().waiting_snapshot_headers().await.unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    let marker = &queued[0].header;
    assert_eq!(marker.disposition, coven_format::write::WriteDisposition::Migration);
    assert_eq!(marker.read_through, admitted);
    assert_eq!(marker.schema_version, 2);
    assert!(queued[0].parts.is_empty());
    let waiting = ben.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[&Audience::Circle(garden)], Some(marker.position));
    assert!(ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().iter().any(
        |record| record.reason
            == coven_sync_base::PendingReason::Waits(coven_sync_base::Prerequisite::Reload(
                Audience::Circle(garden)
            ))
    ));

    ben.retention.pass().await.unwrap();
    assert!(ben.database().waiting_snapshot_headers().await.unwrap().is_empty());
    // The pass went on through the slots after the admission; Garden's parts
    // passed unread.
    assert!(ben.database().applied_slot().await.unwrap() >= written);
    assert!(pins(ben.database()).await.is_empty());
    let refused = ben
        .database()
        .write(move |sql| {
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000004',?1,'mine')",
                [garden.to_string()],
            )?;
            Ok(())
        })
        .await;
    assert!(
        matches!(refused, Err(coven_database::DbError::AudienceReloading(Audience::Circle(c))) if c == garden),
        "{refused:?}"
    );
    // Its own marker lands for the device like any migration marker, and the
    // pass that reads it rebuilds the circle.
    ben.retention.pass().await.unwrap();
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's app migrated before Ana, still on the old app, added him to Garden,
/// where she had pinned. No device that migrated holds Garden's rows at
/// version 2, so Ben rebuilds it: once his marker has a slot he migrates
/// Garden and the store as they were when he started reading it, reads on to
/// the end of the sequence, holds Ana's first pin at version 2 and raises
/// Garden and the store. Her second pin landed after the slot he started
/// reading at, so it is a late write, which this migration drops into lost
/// values, as it would on a device that held Garden then (§18.6). Ana's
/// update finds both raised and loads them. A pin Ben makes after the rebuild
/// waits for Garden's raise and then sends (§18.3).
#[tokio::test]
async fn a_circle_joined_after_migrating_is_rebuilt_and_raised_by_the_member_who_joined() {
    use coven_merge::Audience;
    let (group, ana, ben, garden) = garden_before_ben().await;
    let before = "00000000-0000-4000-8000-000000000001";
    let after = "00000000-0000-4000-8000-000000000002";
    pin(ana.database(), before, garden, "before").await;
    ana.retention.pass().await.unwrap();
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    pin(ana.database(), after, garden, "after").await;
    ana.retention.pass().await.unwrap();

    // His marker is queued, sent and lands; the pass after it rebuilds.
    for _ in 0..4 {
        ben.retention.pass().await.unwrap();
    }
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    assert_eq!(pins(ben.database()).await, [(before.to_string(), "before".to_string())]);
    for _ in 0..3 {
        ben.retention.pass().await.unwrap();
    }
    // He raised Garden himself.
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device);
    assert!(ben.database().raise_captures().await.unwrap().is_empty());
    let mine = "00000000-0000-4000-8000-000000000003";
    pin(ben.database(), mine, garden, "mine").await;
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();

    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device);
    assert!(ana.database.raise_captures().await.unwrap().is_empty());
    ana.retention.pass().await.unwrap();
    assert_eq!(pins(ana.database()).await, pins(ben.database()).await);
    assert_eq!(pins(ana.database()).await.len(), 2);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Garden holds a deed only its creator, Ana, may change. Ben, who rebuilds
/// Garden, is not its author, so the snapshot of his rebuild carries her
/// write's evidence, and the load of it checks that evidence as it checks a
/// snapshot of any other member (§9.6, §16.2). Ana's update loads his raise
/// and holds the deed.
#[tokio::test]
async fn a_rebuilt_circle_carries_the_evidence_of_another_members_owned_rows() {
    use coven_merge::Audience;
    let group = RetentionGroup::new();
    group.journal_raises();
    group.owned.store(true, std::sync::atomic::Ordering::SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    let garden = ana.operations.create_circle(&ana.ids, "Garden").await.unwrap();
    ben.retention.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    let deed_id = "00000000-0000-4000-8000-0000000000d1";
    deed(ana.database(), deed_id, garden, "the deed").await;
    ana.retention.pass().await.unwrap();
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ana.retention.pass().await.unwrap();
    for _ in 0..7 {
        ben.retention.pass().await.unwrap();
    }
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert_eq!(deeds(ben.database()).await, [(deed_id.to_string(), "the deed".to_string())]);
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device);
    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(deeds(ana.database()).await, deeds(ben.database()).await);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben's pin into Garden, which waits for its rebuild, is refused, and the
/// note behind it goes on. Ana's update raises Garden; Ben loads her raise,
/// which ends the wait, and his pin then writes and sends (§18.3).
#[tokio::test]
async fn a_write_into_a_circle_awaiting_its_rebuild_is_refused_until_a_raise_of_the_circle_loads() {
    use coven_merge::Audience;
    let (group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(ben.database().rebuilds_waiting().await.unwrap().len(), 1);
    let id = "00000000-0000-4000-8000-000000000001";
    let refused = ben
        .database()
        .write(move |sql| {
            sql.execute("INSERT INTO pins VALUES(?1,?2,'seeds')", (id, garden.to_string()))?;
            Ok(())
        })
        .await;
    assert!(matches!(refused, Err(coven_database::DbError::AudienceReloading(_))), "{refused:?}");
    insert(ben.database(), "00000000-0000-4000-8000-000000000002", "after the pin").await;
    ben.retention.pass().await.unwrap();

    let ana = group.reopen(ana).await;
    ana.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 2);
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    pin(ben.database(), id, garden, "seeds").await;
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    assert_eq!(pins(ana.database()).await, [(id.to_string(), "seeds".to_string())]);
    assert!(rows(ana.database())
        .await
        .contains(&("00000000-0000-4000-8000-000000000002".into(), "after the pin".into())));
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Garden waits for its rebuild and Ben deletes it. Nobody can raise or
/// rebuild a deleted circle, so applying the deletion ends the wait and its
/// record, and writes into Garden meet the deletion (§15.9, §18.3).
#[tokio::test]
async fn a_circle_deleted_while_it_awaits_its_rebuild_waits_no_more() {
    use coven_merge::Audience;
    let (_group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let waits = async |ben: &RetentionDevice| {
        ben.database()
            .pending::<coven_sync_base::PendingRecord>()
            .await
            .unwrap()
            .into_iter()
            .filter(|record| {
                record.reason
                    == coven_sync_base::PendingReason::Waits(coven_sync_base::Prerequisite::Reload(
                        Audience::Circle(garden),
                    ))
            })
            .count()
    };
    assert_eq!(ben.database().rebuilds_waiting().await.unwrap().len(), 1);
    assert_eq!(waits(&ben).await, 1);

    ben.operations
        .administer(coven_format::admin::StoreChange::DeleteCircle { circle: garden })
        .await
        .unwrap();
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    assert!(ben.database().reloading_audiences().await.unwrap().is_empty());
    assert_eq!(waits(&ben).await, 0, "applying the deletion ended the wait");
    let refused = ben
        .database()
        .write(move |sql| {
            sql.execute(
                "INSERT INTO pins VALUES('00000000-0000-4000-8000-000000000001',?1,'seeds')",
                [garden.to_string()],
            )?;
            Ok(())
        })
        .await;
    assert!(
        matches!(refused, Err(coven_database::DbError::DeletedCircle(c)) if c == garden),
        "{refused:?}"
    );
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Garden waits for Ben's rebuild when his app runs a second breaking
/// migration. The rebuild now reaches that migration's version, so it runs
/// under that migration's write (§18.4).
#[tokio::test]
async fn a_second_breaking_migration_points_a_waiting_rebuild_at_its_marker() {
    use coven_merge::Audience;
    let (group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    let first = ben.database().rebuilds_waiting().await.unwrap()[&Audience::Circle(garden)];

    group.version.store(4, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    let queued = ben.database().waiting_snapshot_headers().await.unwrap();
    let marker = &queued.last().unwrap().header;
    assert_eq!(marker.schema_version, 4);
    let waiting = ben.database().rebuilds_waiting().await.unwrap();
    assert_eq!(waiting[&Audience::Circle(garden)], Some(marker.position));
    assert_ne!(waiting[&Audience::Circle(garden)], first);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ben waits for Garden's rebuild when his app runs a second breaking
/// migration. Garden is not a circle he ever held at any version, so the
/// migration captures the store and the circle his admission made, not
/// Garden; the rebuild, which now reaches the
/// second migration's version, installs the capture of Garden itself and Ben
/// raises it at that version (§18.3).
#[tokio::test]
async fn a_second_breaking_migration_does_not_capture_a_circle_awaiting_its_rebuild() {
    use coven_merge::Audience;
    let (group, ana, ben, garden) = garden_before_ben().await;
    ana.operations
        .administer(coven_format::admin::StoreChange::AddCircleMember {
            circle: garden,
            member: ben.identity.member(),
        })
        .await
        .unwrap();
    ben.retention.pass().await.unwrap();
    assert!(ben
        .database()
        .rebuilds_waiting()
        .await
        .unwrap()
        .contains_key(&Audience::Circle(garden)));

    group.version.store(4, std::sync::atomic::Ordering::SeqCst);
    let ben = group.reopen(ben).await;
    let captured: Vec<_> = ben
        .database()
        .raise_captures()
        .await
        .unwrap()
        .into_iter()
        .map(|capture| capture.audience)
        .collect();
    // The circle Ben's admission made for him is one he holds at every
    // version, so it is captured with the store; Garden, which he never held
    // at any version, is not.
    assert!(captured.contains(&Audience::Store), "{captured:?}");
    assert!(!captured.contains(&Audience::Circle(garden)), "{captured:?}");
    assert_eq!(captured.len(), 2, "{captured:?}");

    for _ in 0..8 {
        ben.retention.pass().await.unwrap();
    }
    assert!(ben.database().rebuilds_waiting().await.unwrap().is_empty());
    let state = ben.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Circle(garden)), 4);
    assert_eq!(state.schema[&Audience::Circle(garden)].snapshot.device, ben.device);
    assert!(ben.database().raise_captures().await.unwrap().is_empty());
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

// A part ahead of its audience's version, §18.5: a write a device made on its
// new app and sent in a capture before its raise.

/// The version the store reached and the device whose raise established it.
async fn store_raise(device: &RetentionDevice) -> (u32, coven_foundation::id_source::DeviceId) {
    let state = device.database.store_state().await.unwrap();
    let version = state.schema.get(&Audience::Store).expect("the store was raised");
    (version.number, version.snapshot.device)
}

/// Ana writes note `b` at version 2, then both devices reach version 4, where
/// the migrations to 2 and 4 are breaking with `Drop` and 3 is an addition.
async fn ana_writes_between_two_breaking_migrations(
    group: &RetentionGroup,
) -> (RetentionDevice, RetentionDevice) {
    group.journal_raises();
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    ana.retention.pass().await.unwrap();
    ben.retention.pass().await.unwrap();
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    insert(&ana.database, "b", "between the migrations").await;
    group.version.store(4, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let ben = group.reopen(ben).await;
    (ana, ben)
}

#[tokio::test]
async fn a_captured_write_sent_ahead_of_the_raise_is_in_the_writers_raise() {
    let group = RetentionGroup::new();
    let (ana, ben) = ana_writes_between_two_breaking_migrations(&group).await;
    for _ in 0..4 {
        ana.retention.pass().await.unwrap();
        ben.retention.pass().await.unwrap();
    }
    for device in [&ana, &ben] {
        assert_eq!(store_raise(device).await, (4, ana.device));
        assert_eq!(
            rows(device.database()).await,
            vec![("b".to_string(), "between the migrations".to_string())]
        );
        assert!(device.database().lost_values().await.unwrap().is_empty());
    }
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_captured_write_a_racing_raise_covers_is_a_lost_value_everywhere() {
    let group = RetentionGroup::new();
    let (ana, ben) = ana_writes_between_two_breaking_migrations(&group).await;
    ana.storage.set_faults(refuse_snapshots(&group, &ana, &[Audience::Store])).await;
    ana.retention.pass().await.unwrap();
    for _ in 0..4 {
        ben.retention.pass().await.unwrap();
    }
    ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
    for _ in 0..4 {
        ana.retention.pass().await.unwrap();
    }
    ben.retention.pass().await.unwrap();
    let mut kept = Vec::new();
    for device in [&ana, &ben] {
        assert_eq!(store_raise(device).await, (4, ben.device));
        assert!(rows(device.database()).await.is_empty());
        let lost = device.database().lost_values().await.unwrap();
        assert_eq!(lost.len(), 1);
        assert_eq!(lost[0].table, "notes");
        assert!(lost[0].frozen);
        assert_eq!(lost[0].replaced_by, Replacement::SchemaChange { version: 4 });
        kept.push((lost[0].key.clone(), lost[0].lost.clone()));
    }
    assert_eq!(kept[0], kept[1]);
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

/// Ana's rename keeps its claim open over her breaking update's first pass,
/// so the pass starts no raise. The pass that ends the claim runs the rename,
/// and her captures are raised after it (§11.4, §18.5).
#[tokio::test]
async fn a_raise_waits_for_an_open_claim() {
    use coven_storage::test_utils::Faults;
    use coven_storage::{ObjectPath, StorageFailure};
    let group = RetentionGroup::new();
    group.journal_raises();
    let ana = group.created().await;
    group.version.store(2, std::sync::atomic::Ordering::SeqCst);
    let ana = group.reopen(ana).await;
    let rename = ana
        .operations
        .journal(coven_format::admin::StoreChange::RenameStore { name: "Ours".into() })
        .await;
    // The migration's marker takes the next slot, and the rename the one
    // after it.
    let next = ana.database.applied_slot().await.unwrap() + 2;
    let slot = ObjectPath::slot(group.store, next.try_into().unwrap());
    group
        .storage
        .set_faults(Faults {
            create_failures: [(slot, (StorageFailure::Network, 500))].into(),
            ..Faults::none()
        })
        .await;
    ana.retention.pass().await.unwrap();
    let claim = ana.database.current_claim().await.unwrap().unwrap();
    assert_eq!(claim.work, coven_database::ClaimWork::Operation(rename));
    let journaled = ana.database.operations().await.unwrap();
    let sequence: Vec<_> = journaled
        .iter()
        .filter(|record| record.kind == coven_database::operation_kind::SEQUENCE)
        .map(|record| record.id)
        .collect();
    assert_eq!(sequence, [rename]);
    assert_eq!(ana.database.raise_captures().await.unwrap().len(), 2);

    group.storage.set_faults(Faults::none()).await;
    group.clock.set(std::time::UNIX_EPOCH + std::time::Duration::from_secs(120));
    ana.retention.pass().await.unwrap();
    assert!(matches!(
        ana.operations.outcome(rename).await,
        Some(coven_sync_base::ChangeOutcome::Landed(_))
    ));
    assert!(ana.database.raise_captures().await.unwrap().is_empty());
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.reached(&Audience::Store), 2);
    ana.database.close().await.unwrap();
}
