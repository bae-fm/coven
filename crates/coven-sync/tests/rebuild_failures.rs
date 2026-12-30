//! A load or rebuild that fails for one audience leaves that audience waiting,
//! with a record of why, while the pass goes on with the others and sends the
//! queue (§18.3).
#![cfg(feature = "test-utils")]
use coven_crypto::{custody::Keychain, StoreKeyring};
use coven_database::BuildId;
use coven_format::admin::StoreChange;
use coven_foundation::clock::{within, Clock};
use coven_foundation::id_source::CircleId;
use coven_merge::Audience;
use coven_storage::{
    test_utils::Faults, test_utils::MemoryRequest, ByteRange, ObjectPath, Storage, StorageFailure,
};
use coven_sync::test_support::app_updates::waiting;
use coven_sync::test_support::{group::*, history::Custody};
use coven_sync::{
    LastPass, LocalFailure, NetworkOwner, PendingReason, PendingRecord, PendingSubject,
    Prerequisite, StatusFailure, SyncCause, SyncError, SyncLoop, SyncState, SyncWait,
};
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, UNIX_EPOCH};

const EARLY: &str = "00000000-0000-4000-8000-000000000001";

const OTHER: &str = "00000000-0000-4000-8000-000000000002";

const LATE: &str = "00000000-0000-4000-8000-000000000003";

/// Ana, on the old app, makes two circles and snapshots each. Ben, on the new
/// app, is added to both, and has read that and sent his markers: the next
/// pass rebuilds them, in the order given.
async fn two_waiting() -> (Group, Device, Device, [CircleId; 2]) {
    two_waiting_with("first").await
}

/// `two_waiting`, with `title` in the first circle's pin.
async fn two_waiting_with(title: &'static str) -> (Group, Device, Device, [CircleId; 2]) {
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let (ana, ben) = group.admitted().await;
    let mut circles = [
        ana.invites().create_circle("Garden".into()).await.unwrap(),
        ana.invites().create_circle("Shed".into()).await.unwrap(),
    ];
    circles.sort();
    pin(ana.database(), EARLY, circles[0], title).await;
    pin(ana.database(), OTHER, circles[1], "second").await;
    ana.sync.pass().await.unwrap();
    for circle in circles {
        ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    group.version.store(2, SeqCst);
    let ben = group.reopen(ben).await;
    for circle in circles {
        ana.sync
            .operations()
            .administer(StoreChange::AddCircleMember { circle, member: ben.identity.member() })
            .await
            .unwrap();
    }
    // He applies the two additions, then sends and reads back his markers.
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, circles.map(Audience::Circle));
    assert_eq!(ben.database().rebuild_plans().await.unwrap().len(), 2);
    (group, ana, ben, circles)
}

async fn audiences_waiting(device: &Device) -> Vec<Audience> {
    device.database().rebuilds_waiting().await.unwrap().into_keys().collect()
}

/// The record of `circle`'s wait.
async fn record(device: &Device, circle: CircleId) -> Option<PendingRecord> {
    let subject = PendingSubject::Audience(Audience::Circle(circle));
    let records = device.database().pending::<PendingRecord>().await.unwrap();
    records.into_iter().find(|record| record.subject == subject)
}

async fn reason(device: &Device, circle: CircleId) -> PendingReason {
    record(device, circle).await.expect("the circle has a record").reason
}

/// The newest snapshot of `audience` that `device`'s history names.
async fn snapshot_path(group: &Group, device: &Device, audience: Audience) -> ObjectPath {
    let history = device.history().await;
    let announcement = history
        .announcements
        .values()
        .rev()
        .find(|announcement| announcement.snapshot.audience == audience)
        .expect("a snapshot of the audience");
    coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap()
}

/// How many times `device` asked storage for the object at `path`.
fn asked_for(device: &Device, path: &ObjectPath) -> usize {
    device
        .storage
        .request_trace()
        .iter()
        .filter(|request| {
            matches!(request, MemoryRequest::Read(read, _) | MemoryRequest::Status(read)
                if *read == *path)
        })
        .count()
}

async fn close(devices: &[&Device]) {
    for device in devices {
        device.database().close().await.unwrap();
    }
}

/// Run a loop over `device` until a pass ends keeping an audience back, and
/// give the record that pass ended on beside the state.
async fn kept_back(device: &Device) -> (PendingRecord, SyncState) {
    let mut last = LastPass::follow(device.database());
    let (codes, _) = device.restore_codes(Keychain::in_memory("rebuild-failures").unwrap());
    let worker = SyncLoop::new(device.sync.clone(), codes);
    worker.start().await.unwrap();
    let ended = last
        .wait_for(|last| {
            matches!(last, Some(LastPass::Failed { failure: StatusFailure::Audience(_), .. }))
        })
        .await;
    let Some(LastPass::Failed { failure: StatusFailure::Audience(record), .. }) = ended else {
        unreachable!("waited for a pass that kept an audience back")
    };
    let state = coven_sync::sync_status(device.database()).await.unwrap().state;
    worker.close().await.unwrap();
    (record, state)
}

/// Garden's snapshot is damaged: the other circle is rebuilt in the same
/// pass, the write Ben queued into the store goes out, and his write into the
/// other circle goes out once its raise lands. The state is failed and names
/// the damaged circle.
#[tokio::test]
async fn a_damaged_snapshot_keeps_back_its_circle_alone() {
    let (group, ana, ben, [first, second]) = two_waiting().await;
    let path = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    insert(ben.database(), LATE, "queued before the pass").await;
    ben.sync.pass().await.unwrap();

    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(first)]);
    assert!(waiting(&ben).await.is_empty(), "the store's write went out");
    let reason = reason(&ben, first).await;
    assert!(matches!(reason, PendingReason::Refused(_)), "{reason:?}");
    pin(ben.database(), LATE, second, "after the pass").await;
    for _ in 0..6 {
        ben.sync.pass().await.unwrap();
    }
    assert!(waiting(&ben).await.is_empty(), "the circle's write went out");
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(first)]);

    let (record, state) = kept_back(&ben).await;
    assert_eq!(record.subject, PendingSubject::Audience(Audience::Circle(first)));
    assert!(
        matches!(&state, SyncState::Failed(SyncCause::Pass(LastPass::Failed {
            failure: StatusFailure::Audience(named), ..
        })) if named.subject == record.subject),
        "{state:?}"
    );
    close(&[&ana, &ben]).await;
}

/// Storage can't be reached for a snapshot: the pass ends with that error and
/// records nothing for the circle, and the next pass rebuilds both.
#[tokio::test]
async fn storage_that_cannot_be_reached_ends_the_pass() {
    let (group, ana, ben, [first, second]) = two_waiting().await;
    let path = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    let faults =
        Faults { read_failures: [(path, StorageFailure::Network)].into(), ..Faults::none() };
    ben.storage.set_faults(faults).await;
    let error = ben.sync.pass().await.unwrap_err();
    assert!(
        matches!(&error, SyncError::Storage(error) if error.failure() == StorageFailure::Network),
        "{error:?}"
    );
    assert_eq!(audiences_waiting(&ben).await, [first, second].map(Audience::Circle));
    for circle in [first, second] {
        assert!(!record(&ben, circle).await.is_some_and(|record| record.keeps_audience_back()));
    }
    ben.storage.set_faults(Faults::none()).await;
    ben.sync.pass().await.unwrap();
    assert!(audiences_waiting(&ben).await.is_empty());
    close(&[&ana, &ben]).await;
}

/// What stops the install of a rebuilt circle on Ben's device: no failure
/// of its snapshot in storage.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// His disk fills.
    FullDisk,
    /// A fact his store holds no longer decodes.
    StoreDamage,
    /// What his load staged changes on his disk before he installs it.
    StagedDamage,
}

/// The pass fails with the database's own error, which records no failed
/// rebuild: both circles wait as they did, and the next pass loads them
/// (§16.2, §19.1).
async fn an_install_stopped_by_the_device_leaves_the_circle_waiting(stop: Stop) {
    // A title of more pages than the store has free, which its install needs.
    let (_group, ana, ben, circles) = two_waiting_with("a".repeat(256 * 1024).leak()).await;
    let once = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let stopping = once.clone();
    match stop {
        Stop::FullDisk | Stop::StoreDamage => ben.database().inspect_writer(|db, _| {
            db.on_test_point(move |db, name| {
                if name != "load began" || !stopping.swap(false, SeqCst) {
                    return;
                }
                match stop {
                    Stop::FullDisk => {
                        let pages: u32 =
                            db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
                        db.batch(&format!("PRAGMA max_page_count={pages}")).unwrap();
                    }
                    // The load's own transaction, which rolls it back.
                    _ => db
                        .batch(
                            "PRAGMA ignore_check_constraints=ON;
                 UPDATE _coven_sequence SET applied=x'00';
                 PRAGMA ignore_check_constraints=OFF;",
                        )
                        .unwrap(),
                }
            })
        }),
        Stop::StagedDamage => ben
            .database()
            .damage_next_staged_read(coven_database::StagedDamage::Record)
            .await
            .unwrap(),
    }

    let error = ben.sync.pass().await.unwrap_err();
    let failed = match stop {
        Stop::FullDisk => {
            matches!(&error, SyncError::Database(error) if error.is_disk_full())
                && error.local_failure() == LocalFailure::DiskFull
        }
        Stop::StoreDamage | Stop::StagedDamage => {
            matches!(&error, SyncError::Database(coven_database::DbError::DamagedDatabase))
        }
    };
    assert!(failed, "{stop:?}: {error:?}");
    assert_eq!(audiences_waiting(&ben).await, circles.map(Audience::Circle));
    for circle in circles {
        assert!(!record(&ben, circle).await.is_some_and(|record| record.keeps_audience_back()));
    }
    assert_eq!(ben.database().staged_snapshot_records().await.unwrap(), 0);

    ben.database().inspect_writer(|db, _| {
        db.on_test_point(|_, _| {});
        db.batch("PRAGMA max_page_count=1073741823").unwrap();
    });
    ben.sync.pass().await.unwrap();
    assert!(audiences_waiting(&ben).await.is_empty());
    close(&[&ana, &ben]).await;
}

coven_foundation::test_cases! {
    tokio::test;
    an_install_stopped_by_the_device_leaves_the_circle_waiting;
    a_disk_that_fills_in_a_rebuilt_circles_install_fails_the_pass(Stop::FullDisk);
    a_store_damaged_in_a_rebuilt_circles_install_fails_the_pass(Stop::StoreDamage);
    staged_damage_in_a_rebuilt_circles_install_fails_the_pass(Stop::StagedDamage);
}

/// Garden's snapshot isn't in storage: nothing asks for it until its wait ends,
/// then one pass does, and the person's retry ends the next wait at once.
#[tokio::test]
async fn a_missing_snapshot_is_asked_for_when_its_wait_ends() {
    let (group, ana, ben, [first, _]) = two_waiting().await;
    let path = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    group.storage.delete(&path).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(first)]);
    assert_eq!(reason(&ben, first).await, PendingReason::Missing { path: path.clone() });
    let asked = asked_for(&ben, &path);

    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    assert_eq!(asked_for(&ben, &path), asked, "no request before the wait ends");

    group.clock.set(UNIX_EPOCH + coven_storage::retry_delay(0));
    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    let after_wait = asked_for(&ben, &path);
    assert_eq!(after_wait - asked, asked, "one try when it ends");

    drop(ben.waits().retry_requested().await.unwrap());
    ben.waits().end_reported_waits(NetworkOwner::Connection).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(asked_for(&ben, &path) - after_wait, asked, "and one at once on retry");

    let (_, state) = kept_back(&ben).await;
    assert!(matches!(state, SyncState::WaitingToSync(SyncWait::Retrying { .. })), "{state:?}");
    close(&[&ana, &ben]).await;
}

/// The device closes and opens with a refused circle and a missing one: the
/// records stay, with no cause, the missing object keeps its wait, the refused
/// one waits under the same build and is tried under another.
#[tokio::test]
async fn kept_circles_stay_kept_through_a_reopen() {
    let (group, ana, ben, [first, second]) = two_waiting().await;
    let refused = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    let missing = snapshot_path(&group, &ben, Audience::Circle(second)).await;
    group.storage.corrupt_byte(&refused, 0).await.unwrap();
    group.storage.delete(&missing).await.unwrap();
    ben.sync.pass().await.unwrap();
    let kept = [record(&ben, first).await.unwrap(), record(&ben, second).await.unwrap()];

    let ben = group.reopen(ben).await;
    let asked = [asked_for(&ben, &refused), asked_for(&ben, &missing)];
    ben.sync.pass().await.unwrap();
    assert_eq!([asked_for(&ben, &refused), asked_for(&ben, &missing)], asked);
    for (circle, before) in [first, second].into_iter().zip(kept) {
        let after = record(&ben, circle).await.unwrap();
        assert_eq!(after, PendingRecord { cause: None, ..before });
    }

    group.clock.set(UNIX_EPOCH + coven_storage::retry_delay(0));
    ben.sync.pass().await.unwrap();
    assert!(asked_for(&ben, &missing) > asked[1], "the missing object's wait ended");
    assert_eq!(asked_for(&ben, &refused), asked[0]);

    ben.database().set_pending_build(BuildId(2)).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert!(asked_for(&ben, &refused) > asked[0], "another build tries the refused one");
    close(&[&ana, &ben]).await;
}

/// Ben deletes one circle that a record keeps back and leaves the other: the
/// records and their waits go.
#[tokio::test]
async fn a_kept_circle_that_is_deleted_or_left_has_no_record_or_wait() {
    let (group, ana, ben, circles) = two_waiting().await;
    for circle in circles {
        let path = snapshot_path(&group, &ben, Audience::Circle(circle)).await;
        group.storage.delete(&path).await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    assert_eq!(audience_waits(&ben).await, 2);
    let [first, second] = circles;
    let change = StoreChange::DeleteCircle { circle: first };
    ben.sync.operations().administer(change).await.unwrap();
    // Ana updates to read what Ben sends, raising nothing of her own.
    group.raises.store(false, SeqCst);
    let ana = group.reopen(ana).await;
    ana.sync.pass().await.unwrap();
    ana.sync.keys().remove_circle_member(second, ben.identity.member()).await.unwrap();
    for _ in 0..3 {
        ben.sync.pass().await.unwrap();
    }
    for circle in circles {
        assert!(record(&ben, circle).await.is_none());
    }
    assert_eq!(audience_waits(&ben).await, 0);
    assert!(audiences_waiting(&ben).await.is_empty());
    close(&[&ana, &ben]).await;
}

async fn audience_waits(device: &Device) -> usize {
    let waits = device.database().retry_waits().await.unwrap();
    waits
        .iter()
        .filter(|(subject, _)| matches!(subject, coven_database::RetrySubject::Audience(_)))
        .count()
}

/// Carol's Gifts and Ana's Garden each hold a pin below a floor, and Ana then
/// replaces Ben's keys, so his new phone, on the new app, has Garden's key and
/// not Gifts'. It rebuilds the store and Garden, and reads nothing of Gifts,
/// however long it waits, until Carol's copy of the key arrives.
#[tokio::test]
async fn a_missing_key_is_waited_for_with_no_request() {
    let mut group = Group::new();
    // The devices keep their keys through a reopen.
    group.custody = Custody::Passphrase;
    group.raises.store(true, SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.invites().create_circle("Gifts".into()).await.unwrap();
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    for (device, circle) in [(&carol, gifts), (&ana, garden)] {
        let add = StoreChange::AddCircleMember { circle, member: ben.identity.member() };
        device.sync.operations().administer(add).await.unwrap();
    }
    pin(carol.database(), EARLY, gifts, "scarf").await;
    carol.sync.pass().await.unwrap();
    pin(ana.database(), OTHER, garden, "spade").await;
    ana.sync.pass().await.unwrap();
    // A floor over every audience's snapshot.
    carol.sync.operations().snapshot(Audience::Circle(gifts)).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    for device in [&ana, &ben, &carol] {
        device.sync.pass().await.unwrap();
        let own = Audience::Circle(private_circle(device).await);
        device.sync.operations().snapshot(own).await.unwrap();
    }
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
    ana.retain_sequence().await.unwrap();
    let replacement = coven_crypto::MemberIdentity::new(
        ben.identity.member(),
        coven_format::test_utils::keys_from_seed(12),
    );
    ana.invites()
        .replace_member_keys_for(ben.identity.member(), replacement.keys().public_keys())
        .await
        .unwrap();

    group.version.store(2, SeqCst);
    group.joining.store(true, SeqCst);
    let phone = group.newcomer(replacement, group.storage.for_device()).await;
    let register = StoreChange::AddDevice { name: "Ben's phone".into(), replaces: None };
    phone.sync.operations().administer(register).await.unwrap();
    for _ in 0..3 {
        phone.sync.pass().await.unwrap();
    }
    let waiting = audiences_waiting(&phone).await;
    assert!(waiting.contains(&Audience::Circle(gifts)), "{waiting:?}");
    assert!(!waiting.contains(&Audience::Circle(garden)), "{waiting:?}");
    assert!(!waiting.contains(&Audience::Store), "{waiting:?}");
    assert_eq!(pins(phone.database()).await, [(OTHER.to_string(), "spade".to_string())]);
    let lacked = reason(&phone, gifts).await;
    assert!(
        matches!(&lacked, PendingReason::KeyUnavailable { holders: Some(holders), .. }
            if holders.iter().map(|holder| holder.member).eq([carol.identity.member()])),
        "{lacked:?}"
    );

    let path = snapshot_path(&group, &phone, Audience::Circle(gifts)).await;
    let asked = asked_for(&phone, &path);
    group.clock.set(UNIX_EPOCH + 2 * coven_sync_base::GRACE);
    for _ in 0..3 {
        phone.sync.pass().await.unwrap();
    }
    assert_eq!(asked_for(&phone, &path), asked);
    let kept = record(&phone, gifts).await.unwrap();
    let phone = group.reopen(phone).await;
    phone.sync.pass().await.unwrap();
    assert_eq!(asked_for(&phone, &path), 0);
    assert_eq!(record(&phone, gifts).await.unwrap(), PendingRecord { cause: None, ..kept });

    // Carol updates, raising nothing of her own, and sends the key.
    group.raises.store(false, SeqCst);
    let carol = group.reopen(carol).await;
    carol.sync.pass().await.unwrap();
    phone.sync.pass().await.unwrap();
    assert!(!audiences_waiting(&phone).await.contains(&Audience::Circle(gifts)));
    assert!(record(&phone, gifts).await.is_none());
    close(&[&ana, &ben, &carol, &phone]).await;
}

/// Carol's Gifts, at version 0, and Ana's Garden, which her app raised with
/// the store to version 2, beside the snapshots she then took. Ben is in both.
async fn gifts_below_the_raised_store() -> (Group, [Device; 3], [CircleId; 2]) {
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let ana = group.device(1).await;
    let ben = group.device(2).await;
    let carol = group.device(3).await;
    group.create(&ana).await;
    group.admit(&ana, &ben).await;
    group.admit(&ana, &carol).await;
    let gifts = carol.invites().create_circle("Gifts".into()).await.unwrap();
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    for (device, circle) in [(&carol, gifts), (&ana, garden)] {
        let add = StoreChange::AddCircleMember { circle, member: ben.identity.member() };
        device.sync.operations().administer(add).await.unwrap();
    }
    pin(carol.database(), EARLY, gifts, "scarf").await;
    carol.sync.pass().await.unwrap();
    pin(ana.database(), OTHER, garden, "spade").await;
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    group.version.store(2, SeqCst);
    let ana = group.reopen(ana).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    (group, [ana, ben, carol], [gifts, garden])
}

/// Ben's new laptop rebuilds the store and Garden from the store's newest
/// snapshot, which is damaged: it is read once, with the second read that
/// confirms a refusal, both get a record, and Gifts, which starts from no such
/// snapshot, is rebuilt.
#[tokio::test]
async fn a_damaged_snapshot_of_the_store_is_read_once() {
    let (group, [ana, ben, carol], [gifts, garden]) = gifts_below_the_raised_store().await;
    group.version.store(4, SeqCst);
    group.joining.store(true, SeqCst);
    let laptop = group.laptop(&ben).await;
    let path = snapshot_path(&group, &laptop, Audience::Store).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    for _ in 0..3 {
        laptop.sync.pass().await.unwrap();
    }
    assert_eq!(audiences_waiting(&laptop).await, [Audience::Store, Audience::Circle(garden)]);
    assert!(record(&laptop, gifts).await.is_none());
    let reason = reason(&laptop, garden).await;
    assert!(matches!(reason, PendingReason::Refused(_)), "{reason:?}");
    let cause = record(&laptop, garden).await.unwrap().cause.unwrap();
    assert!(cause.contains(path.as_str()), "{cause}");
    assert_eq!(asked_for(&laptop, &path), 2);
    close(&[&ana, &ben, &carol, &laptop]).await;
}

/// Ben's laptop migrates to version 2 and then to 4 before it rebuilds, so the
/// store and Garden each have two steps. The store's snapshot is damaged: the
/// store gets a record, and Garden waits for the store with none of its own.
#[tokio::test]
async fn a_circle_with_several_steps_waits_for_a_store_that_is_kept_back() {
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let (ana, ben) = group.admitted().await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: ben.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    pin(ana.database(), OTHER, garden, "spade").await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().snapshot(Audience::Store).await.unwrap();
    ana.sync.operations().snapshot(Audience::Circle(garden)).await.unwrap();
    group.version.store(2, SeqCst);
    group.joining.store(true, SeqCst);
    let laptop = group.laptop(&ben).await;
    // This pass sends the marker of version 2.
    laptop.sync.pass().await.unwrap();
    group.version.store(4, SeqCst);
    let laptop = group.reopen(laptop).await;
    let path = snapshot_path(&group, &laptop, Audience::Store).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    for _ in 0..3 {
        laptop.sync.pass().await.unwrap();
    }
    let reason = record(&laptop, garden).await.unwrap().reason;
    assert_eq!(reason, PendingReason::Waits(Prerequisite::Reload(Audience::Circle(garden))));
    assert!(audiences_waiting(&laptop).await.contains(&Audience::Circle(garden)));
    let store = laptop.database().pending::<PendingRecord>().await.unwrap();
    assert!(
        store.iter().any(|record| record.subject == PendingSubject::Audience(Audience::Store)
            && matches!(record.reason, PendingReason::Refused(_))),
        "{store:?}"
    );
    assert_eq!(asked_for(&laptop, &path), 2);
    close(&[&ana, &laptop]).await;
    ben.database().close().await.unwrap();
}

/// Garden's snapshot is damaged, and Ana's updated app then raises it, which
/// announces another snapshot of it: Ben loads that one in the pass that reads
/// it, and Garden's record goes.
#[tokio::test]
async fn a_later_snapshot_of_a_kept_circle_loads_in_the_pass_that_reads_it() {
    let (group, ana, ben, [first, _]) = two_waiting().await;
    let path = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert!(record(&ben, first).await.is_some());

    let ana = group.reopen(ana).await;
    for _ in 0..4 {
        ana.sync.pass().await.unwrap();
    }
    assert_eq!(ana.database().store_state().await.unwrap().reached(&Audience::Circle(first)), 2);
    ben.sync.pass().await.unwrap();
    assert!(audiences_waiting(&ben).await.is_empty());
    assert!(record(&ben, first).await.is_none());
    assert_eq!(pins(ben.database()).await[0], (EARLY.to_string(), "first".to_string()));
    close(&[&ana, &ben]).await;
}

/// Ben's installation records waits for two circles that history has at his
/// app's version, so each loads with no rebuild.
async fn recorded_waits() -> (Group, Device, Device, [CircleId; 2]) {
    let group = Group::new();
    let (ana, ben) = group.admitted().await;
    let mut circles = [
        ana.invites().create_circle("Garden".into()).await.unwrap(),
        ana.invites().create_circle("Shed".into()).await.unwrap(),
    ];
    circles.sort();
    for circle in circles {
        let add = StoreChange::AddCircleMember { circle, member: ben.identity.member() };
        ana.sync.operations().administer(add).await.unwrap();
    }
    pin(ana.database(), EARLY, circles[0], "first").await;
    pin(ana.database(), OTHER, circles[1], "second").await;
    ana.sync.pass().await.unwrap();
    for circle in circles {
        ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    for circle in circles {
        ben.database()
            .rebuild_wait_fixture::<PendingRecord>(Audience::Circle(circle), group.clock.now())
            .unwrap();
    }
    (group, ana, ben, circles)
}

/// Garden's snapshot is damaged: its load records why, and Shed's goes on.
#[tokio::test]
async fn a_load_at_the_apps_version_that_fails_keeps_back_its_circle_alone() {
    let (group, ana, ben, [first, second]) = recorded_waits().await;
    let damaged = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    group.storage.corrupt_byte(&damaged, 0).await.unwrap();
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(first)]);
    assert!(matches!(reason(&ben, first).await, PendingReason::Refused(_)));
    assert!(record(&ben, second).await.is_none());
    close(&[&ana, &ben]).await;
}

/// Ana's floor moves past the slot after Shed's snapshot while it loads. That
/// is no failure: the pass goes on, and both circles load from the floor.
#[tokio::test]
async fn a_load_at_the_apps_version_that_meets_a_newer_floor_is_no_failure() {
    let (group, ana, ben, circles) = recorded_waits().await;
    let [_, second] = circles;
    let held = snapshot_path(&group, &ben, Audience::Circle(second)).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_read(held, entered, resumed).await;
    let during = async {
        entering.await.unwrap();
        insert(ana.database(), LATE, "after the snapshots").await;
        ana.sync.pass().await.unwrap();
        for circle in circles.into_iter().chain([private_circle(&ana).await]) {
            ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
        }
        ana.sync.operations().snapshot(Audience::Store).await.unwrap();
        group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
        ana.retain_sequence().await.unwrap();
        resume.send(()).unwrap();
    };
    let (pass, ()) = tokio::join!(ben.sync.pass(), during);
    pass.unwrap();
    ben.sync.pass().await.unwrap();
    assert!(audiences_waiting(&ben).await.is_empty());
    for circle in circles {
        assert!(record(&ben, circle).await.is_none());
    }
    close(&[&ana, &ben]).await;
}

/// The first slot after both circles' snapshots, which each rebuild reads. The
/// device forgets its copy, so it asks the provider for the slot.
async fn slot_both_read(group: &Group, device: &Device, circles: [CircleId; 2]) -> ObjectPath {
    let history = device.history().await;
    let covers = history
        .announcements
        .values()
        .filter(|announcement| {
            circles.map(Audience::Circle).contains(&announcement.snapshot.audience)
        })
        .map(|announcement| announcement.covers)
        .max()
        .expect("the circles' snapshots");
    let kept = coven_merge::slot(covers + 2);
    device.database().forget_slot_inputs_below(kept).await.unwrap();
    ObjectPath::slot(group.store, coven_merge::slot(covers + 1).into())
}

/// A slot that both rebuilds read is damaged: it is read once, with the second
/// read that confirms a refusal, and each circle gets a record.
#[tokio::test]
async fn a_damaged_slot_of_the_store_is_read_once() {
    let (group, ana, ben, circles) = two_waiting().await;
    let path = slot_both_read(&group, &ben, circles).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    let asked = asked_for(&ben, &path);
    ben.sync.pass().await.unwrap();
    assert_eq!(asked_for(&ben, &path) - asked, 2);
    for circle in circles {
        let reason = reason(&ben, circle).await;
        assert!(matches!(reason, PendingReason::Refused(_)), "{reason:?}");
    }
    close(&[&ana, &ben]).await;
}

/// A slot that fails its checks and is gone before the second read is a missing
/// object.
#[tokio::test]
async fn a_damaged_slot_that_is_gone_at_its_second_read_is_missing() {
    let (group, ana, ben, circles) = two_waiting().await;
    let [first, _] = circles;
    let path = slot_both_read(&group, &ben, circles).await;
    group.storage.corrupt_byte(&path, 0).await.unwrap();
    // The second read asks for the whole object as a range.
    let size = group.storage.read_object(&path, None).await.unwrap().bytes.len();
    let again = MemoryRequest::Read(path.clone(), Some(ByteRange::new(0, size as u64).unwrap()));
    let request = MemoryRequest::Read(path.clone(), None);
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    ben.storage.hold_next_request_of(request.clone(), entered, resumed).await;
    let during = async {
        entering.await.unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (second, seconded) = tokio::sync::oneshot::channel();
        ben.storage.hold_next_request_of(again, entered, seconded).await;
        resume.send(()).unwrap();
        entering.await.unwrap();
        group.storage.delete(&path).await.unwrap();
        second.send(()).unwrap();
    };
    let (pass, ()) = tokio::join!(ben.sync.pass(), during);
    pass.unwrap();
    assert_eq!(reason(&ben, first).await, PendingReason::Missing { path });
    close(&[&ana, &ben]).await;
}

/// Ben holds the key that sealed Garden's snapshot and lacks the older one
/// that a write it carries was sealed under: Garden waits for that key, and
/// Shed is rebuilt.
#[tokio::test]
async fn a_key_that_a_snapshots_writes_name_is_waited_for() {
    let group = Group::new();
    group.raises.store(true, SeqCst);
    let (ana, ben) = group.admitted().await;
    let carol = group.device(3).await;
    group.admit(&ana, &carol).await;
    let garden = ana.invites().create_circle("Garden".into()).await.unwrap();
    let shed = ana.invites().create_circle("Shed".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle: garden, member: carol.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    pin(ana.database(), EARLY, garden, "early").await;
    pin(ana.database(), OTHER, shed, "other").await;
    ana.sync.pass().await.unwrap();
    // Carol's removal gives Garden a new key.
    ana.sync.keys().remove_circle_member(garden, carol.identity.member()).await.unwrap();
    pin(ana.database(), LATE, garden, "late").await;
    ana.sync.pass().await.unwrap();
    for circle in [garden, shed] {
        ana.sync.operations().snapshot(Audience::Circle(circle)).await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    group.version.store(2, SeqCst);
    let ben = group.reopen(ben).await;
    for circle in [garden, shed] {
        let add = StoreChange::AddCircleMember { circle, member: ben.identity.member() };
        ana.sync.operations().administer(add).await.unwrap();
    }
    ben.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();

    let ring = ben.ring();
    let older = ring.circle_key_ids(garden).min().unwrap();
    let mut stores = ring.store_key_ids().map(|id| ring.store_key(id).unwrap().clone());
    let mut without = StoreKeyring::new(stores.next().unwrap());
    for key in stores {
        without.insert_store_key(key).unwrap();
    }
    for circle in [garden, shed] {
        for id in ring.circle_key_ids(circle).filter(|id| *id != older) {
            without.insert_circle_key(ring.circle_key(circle, id).unwrap().clone()).unwrap();
        }
    }
    ben.persist_ring(&without);
    ben.sync.pass().await.unwrap();
    assert_eq!(audiences_waiting(&ben).await, [Audience::Circle(garden)]);
    let lacked = reason(&ben, garden).await;
    assert!(
        matches!(&lacked, PendingReason::KeyUnavailable { key, .. } if *key == older),
        "{lacked:?}"
    );
    close(&[&ana, &ben, &carol]).await;
}

/// The first circle's snapshot is missing and the second's is damaged: the
/// state shows the failure, not the wait.
#[tokio::test]
async fn a_refused_circle_shows_over_one_that_waits() {
    let (group, ana, ben, [first, second]) = two_waiting().await;
    let missing = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    let damaged = snapshot_path(&group, &ben, Audience::Circle(second)).await;
    group.storage.delete(&missing).await.unwrap();
    group.storage.corrupt_byte(&damaged, 0).await.unwrap();
    ben.sync.pass().await.unwrap();
    let (record, state) = kept_back(&ben).await;
    assert_eq!(record.subject, PendingSubject::Audience(Audience::Circle(second)));
    assert!(matches!(state, SyncState::Failed(_)), "{state:?}");
    close(&[&ana, &ben]).await;
}

/// A running loop starts a pass of its own when a missing object's wait ends.
#[tokio::test]
async fn the_loop_wakes_when_a_missing_objects_wait_ends() {
    let (group, ana, ben, [first, _]) = two_waiting().await;
    let path = snapshot_path(&group, &ben, Audience::Circle(first)).await;
    group.storage.delete(&path).await.unwrap();
    let mut last = LastPass::follow(ben.database());
    let (codes, _) = ben.restore_codes(Keychain::in_memory("rebuild-failures-wake").unwrap());
    let worker = SyncLoop::new(ben.sync.clone(), codes);
    worker.start().await.unwrap();
    last.wait_for(|last| {
        matches!(last, Some(LastPass::Failed { failure: StatusFailure::Audience(_), .. }))
    })
    .await;
    worker.parked_from_now().await;
    let asked = asked_for(&ben, &path);
    let mut requests = ben.storage.subscribe_requests();
    group.clock.set(UNIX_EPOCH + coven_storage::retry_delay(0));
    within(requests.wait_for(|_| asked_for(&ben, &path) > asked))
        .await
        .expect("the loop asked for the snapshot again")
        .unwrap();
    worker.close().await.unwrap();
    close(&[&ana, &ben]).await;
}
