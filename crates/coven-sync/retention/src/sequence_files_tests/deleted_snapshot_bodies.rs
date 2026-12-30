//! What a device kept of a snapshot counts only while its body is in storage
//! (§17.10).

use super::*;
use coven_database::{operation_kind, FileEvidence};
use coven_foundation::id_source::FileId;
use coven_merge::Audience;
use coven_storage::{
    test_utils::{Faults, MemoryRequest},
    StorageFailure,
};
use coven_sync_base::{object_input::ObjectInput, NetworkOwner};
use std::time::{Duration, UNIX_EPOCH};

/// The longest wait of §6.7: every wait saved before this passes is over.
const LONGEST_WAIT: Duration = Duration::from_secs(300);

fn lookups(device: &RetentionDevice, body: &ObjectPath) -> usize {
    let status = MemoryRequest::Status(body.clone());
    device.storage.request_trace().iter().filter(|request| **request == status).count()
}

fn reads(device: &RetentionDevice, body: &ObjectPath) -> usize {
    device
        .storage
        .request_trace()
        .iter()
        .filter(|request| matches!(request, MemoryRequest::Read(path, _) if path == body))
        .count()
}

async fn stored(group: &RetentionGroup, object: &ObjectPath) -> bool {
    group.storage.status(object).await.unwrap().is_some()
}

async fn recorded_absent(device: &RetentionDevice, body: &ObjectPath) -> bool {
    device.database().snapshot_absent(body.snapshot_id().unwrap()).await.unwrap()
}

/// The path of every body an announcement `device` keeps names.
async fn announced_bodies(group: &RetentionGroup, device: &RetentionDevice) -> Vec<ObjectPath> {
    let history = device.history.lock().await.history().clone();
    let bodies = history.announcements.values().map(|announcement| {
        coven_sync_objects::snapshot_object::path(group.store, &announcement.snapshot).unwrap()
    });
    bodies.collect()
}

/// The path of the body of the raise that set the store's version.
async fn raise_body(group: &RetentionGroup, device: &RetentionDevice) -> ObjectPath {
    let state = device.database().store_state().await.unwrap();
    coven_sync_objects::snapshot_object::path(group.store, &state.schema[&Audience::Store].snapshot)
        .unwrap()
}

/// Those of `bodies` whose names, as `device` kept them, include `object`.
async fn naming(
    device: &RetentionDevice,
    bodies: &[ObjectPath],
    object: &ObjectPath,
) -> Vec<ObjectPath> {
    let file = (object.device().unwrap(), object.object_id().unwrap());
    let mut naming = Vec::new();
    for body in bodies {
        let Some(input) = ObjectInput::retained(device.database(), body).await.unwrap() else {
            continue;
        };
        if matches!(input.files().await.unwrap(), Some(FileEvidence::Complete(names))
            if names.contains(&file))
        {
            naming.push(body.clone());
        }
    }
    naming
}

/// `device` makes `file` device-only and publishes that switch, which names
/// none of the stored location it leaves (§17.10). Returns the folder that
/// holds the copy.
async fn made_device_only(device: &RetentionDevice, file: FileId) -> tempfile::TempDir {
    let folder = tempfile::tempdir().unwrap();
    let prepared = device
        .files()
        .prepare_device_only(
            folder.path(),
            vec![(file, coven_foundation::files::RelativePath::new(["recording"]).unwrap())],
            &tokio::sync::watch::channel(false).1,
            tokio::sync::watch::channel(None).0,
        )
        .await
        .unwrap();
    device.database().write(move |sql| sql.make_device_only(prepared)).await.unwrap();
    device.retention.pass().await.unwrap();
    folder
}

/// Each of `others` reads what `device` published and publishes a write of
/// its own, which `device` then reads.
async fn seen_by(device: &RetentionDevice, others: &[&RetentionDevice], note: &'static str) {
    for other in others {
        other.retention.pass().await.unwrap();
        let id = format!("{note}-{:?}", other.device);
        other
            .database()
            .write(move |sql| {
                sql.execute("INSERT INTO notes VALUES(?1,'seen')", [id])?;
                Ok(())
            })
            .await
            .unwrap();
        other.retention.pass().await.unwrap();
    }
    device.retention.pass().await.unwrap();
}

/// Close `device` and open its installation again at schema `version`.
async fn reopened(
    group: &RetentionGroup,
    device: RetentionDevice,
    version: usize,
) -> RetentionDevice {
    device.files().close().await;
    device.database().close().await.unwrap();
    let identity = device.identity.clone();
    let temp = device.inner.inner._temp;
    let directory =
        StoreDirectories::new(temp.path().into(), group.bugs.clone()).store_dir(&group.store);
    let database = file_database(directory, version).await;
    let (ring, storage) = (Some(group.ring.clone()), group.storage.for_device());
    group.attach(temp, identity, ring, storage, database).await
}

async fn close<const N: usize>(devices: [RetentionDevice; N]) {
    for device in devices {
        device.files().close().await;
        device.database().close().await.unwrap();
    }
}

/// Ana's and her laptop's installations of the app of [`file_database`].
async fn ana_and_her_laptop(group: &RetentionGroup) -> [RetentionDevice; 2] {
    let ana = file_device(group, 1).await;
    group.create(&ana).await;
    let (temp, directory) = group.directory();
    let database = file_database(directory, 1).await;
    let (ring, storage) = (Some(group.ring.clone()), group.storage.for_device());
    let laptop = group.attach(temp, ana.identity.clone(), ring, storage, database).await;
    let added = StoreChange::AddDevice { name: "Ana's laptop".into(), replaces: None };
    laptop.operations.administer(added).await.unwrap();
    ana.retention.pass().await.unwrap();
    [ana, laptop]
}

/// The uploader stored a recording, and snapshots alone name its stored file
/// now: the floor has deleted the slots that did, and the uploader has made
/// the file device-only. Ana has not written since, so the candidate still
/// waits for her.
struct NamedBySnapshotsAlone {
    group: RetentionGroup,
    ana: RetentionDevice,
    uploader: RetentionDevice,
    object: ObjectPath,
    /// Every announced snapshot's body.
    bodies: Vec<ObjectPath>,
    /// The body of the snapshot Ana took last, which names the file.
    ordinary: ObjectPath,
    _copy: tempfile::TempDir,
}

/// Build [`NamedBySnapshotsAlone`]. The uploader is Ben; with `raised` it is
/// Ana's laptop, and one of the snapshots is that of a raise of the store,
/// whose announcement stays. Ben couldn't read Ana's circle, which her raise
/// raises too.
async fn named_by_snapshots_alone(raised: bool) -> NamedBySnapshotsAlone {
    let group = RetentionGroup::new();
    let [mut ana, mut uploader] =
        if raised { ana_and_her_laptop(&group).await } else { admitted_with_files(&group).await };
    uploader.retention.pass().await.unwrap();
    let (file, object) = stored_recording(&group, &uploader, "recording").await;
    uploader.retention.pass().await.unwrap();
    ana.retention.pass().await.unwrap();
    if raised {
        // The updated app's first pass raises the store.
        ana = reopened(&group, ana, 2).await;
        uploader = reopened(&group, uploader, 2).await;
        ana.retention.pass().await.unwrap();
        uploader.retention.pass().await.unwrap();
        // Ana's retention deletes her raise's body once her floor covers it:
        // storage refuses it that until the test deletes the body for her.
        let raise = raise_body(&group, &ana).await;
        let refused = [(raise, StorageFailure::PermissionDenied)].into();
        ana.storage.set_faults(Faults { delete_failures: refused, ..Faults::none() }).await;
        // Her raise raised her private circle too, and the floor moves once
        // each has an ordinary snapshot.
        let audiences = ana.history.lock().await.history().introduced_audiences();
        for circle in audiences.into_iter().filter(|audience| *audience != Audience::Store) {
            ana.operations.snapshot(circle).await.unwrap();
        }
    }
    let ordinary = ana.operations.snapshot(Audience::Store).await.unwrap();
    let ordinary = announced_body(&group, &ana, ordinary).await;
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
        uploader.retention.pass().await.unwrap();
    }
    let copy = made_device_only(&uploader, file).await;
    let bodies = announced_bodies(&group, &uploader).await;
    NamedBySnapshotsAlone { group, ana, uploader, object, bodies, ordinary, _copy: copy }
}

/// The uploader's device has read the snapshots that name its file. Once their
/// owner deletes the bodies, nothing names it: it deletes it as it asks again.
async fn a_deleted_body_lets_its_file_go(raised: bool) {
    let NamedBySnapshotsAlone { group, ana, uploader, object, bodies, ordinary, _copy } =
        named_by_snapshots_alone(raised).await;
    seen_by(&uploader, &[&ana], "seen").await;
    uploader.retention.pass().await.unwrap();
    assert!(stored(&group, &object).await, "the snapshots name it");
    let bodies = naming(&uploader, &bodies, &object).await;
    assert!(bodies.contains(&ordinary), "{bodies:?}");
    if raised {
        let raise = raise_body(&group, &uploader).await;
        assert!(bodies.contains(&raise), "{bodies:?}");
    }
    let asked: Vec<usize> = bodies.iter().map(|body| lookups(&uploader, body)).collect();
    ana.storage.set_faults(Faults::none()).await;
    for body in &bodies {
        group.storage.delete(body).await.unwrap();
    }
    uploader.retention.pass().await.unwrap();
    assert!(stored(&group, &object).await, "the wait is not over");

    group.clock.advance(LONGEST_WAIT);
    uploader.retention.pass().await.unwrap();
    assert!(!stored(&group, &object).await, "nothing names it");
    for (body, asked) in bodies.iter().zip(asked) {
        assert!(recorded_absent(&uploader, body).await);
        assert_eq!(lookups(&uploader, body), asked + 1);
        let kept = uploader.database().retained_observation(body.as_str().to_owned());
        assert!(kept.await.unwrap().is_none(), "what was kept of it goes");
    }
    close([ana, uploader]).await;
}

#[tokio::test]
async fn a_deleted_snapshot_body_lets_the_file_it_alone_named_go() {
    a_deleted_body_lets_its_file_go(false).await;
}

#[tokio::test]
async fn a_deleted_raise_body_lets_the_file_it_named_go_while_its_announcement_stays() {
    a_deleted_body_lets_its_file_go(true).await;
}

/// While every candidate waits for another device a pass makes no request for
/// a snapshot. Then a body that exists keeps its file, and is asked about on
/// the schedule of §6.7, which survives a reopen and which the person's retry
/// ends, and never downloaded again. A snapshot that names no candidate is
/// never asked about.
#[tokio::test]
async fn a_body_that_exists_keeps_its_file_and_is_asked_about_as_its_wait_ends() {
    let NamedBySnapshotsAlone { group, ana, uploader: mut ben, object, bodies, ordinary, _copy } =
        named_by_snapshots_alone(false).await;
    let body = &ordinary;
    let requested = |ben: &RetentionDevice| {
        bodies.iter().map(|body| (lookups(ben, body), reads(ben, body))).collect::<Vec<_>>()
    };
    let before = requested(&ben);
    for _ in 0..3 {
        ben.retention.pass().await.unwrap();
    }
    assert_eq!(requested(&ben), before, "Ana has not written since");
    // Ana's newer snapshot leaves the file out.
    ana.retention.pass().await.unwrap();
    let newer = ana.operations.snapshot(Audience::Store).await.unwrap();
    let newer = announced_body(&group, &ana, newer).await;
    seen_by(&ben, &[&ana], "seen").await;
    let downloaded = reads(&ben, body);
    assert!(downloaded > 0, "Ben read what it names");
    let (asked, of_newer) = (lookups(&ben, body), lookups(&ben, &newer));
    for _ in 0..3 {
        ben.retention.pass().await.unwrap();
    }
    assert_eq!(lookups(&ben, body), asked + 1, "it asks once, then waits a second");
    group.clock.advance(Duration::from_secs(1));
    for _ in 0..3 {
        ben.retention.pass().await.unwrap();
    }
    assert_eq!(lookups(&ben, body), asked + 2);
    group.clock.advance(Duration::from_secs(1));
    ben.retention.pass().await.unwrap();
    assert_eq!(lookups(&ben, body), asked + 2, "the second wait is 2 seconds");
    assert_eq!(reads(&ben, body), downloaded, "no body is downloaded again");
    assert_eq!(lookups(&ben, &newer), of_newer, "it names no candidate");
    assert!(ben.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());

    // The person's retry ends the wait, and a network report doesn't.
    let waits = ben.inner.inner.dependencies.waits.clone();
    waits.report_network();
    waits.end_reported_waits(NetworkOwner::Connection).await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(lookups(&ben, body), asked + 2);
    drop(waits.retry_requested().await.unwrap());
    waits.end_reported_waits(NetworkOwner::Connection).await.unwrap();
    ben.retention.pass().await.unwrap();
    assert_eq!(lookups(&ben, body), asked + 3);

    // The third wait is 4 seconds, as the retry kept the backoff.
    ben = reopened(&group, ben, 1).await;
    group.clock.advance(Duration::from_secs(3));
    ben.retention.pass().await.unwrap();
    assert_eq!(lookups(&ben, body), 0, "the saved wait is not over");
    group.clock.advance(Duration::from_secs(1));
    ben.retention.pass().await.unwrap();
    assert_eq!((lookups(&ben, body), reads(&ben, body)), (1, 0));
    assert!(stored(&group, &object).await);
    close([ana, ben]).await;
}

/// Storage fails when it is asked about a body: nothing is deleted, and what
/// the device kept of the snapshot stays, until a later attempt gets an
/// answer.
#[tokio::test]
async fn a_failed_lookup_deletes_nothing_and_keeps_what_was_read() {
    let NamedBySnapshotsAlone { group, ana, uploader: ben, object, bodies, ordinary, _copy } =
        named_by_snapshots_alone(false).await;
    seen_by(&ben, &[&ana], "seen").await;
    let bodies = naming(&ben, &bodies, &object).await;
    for body in &bodies {
        group.storage.delete(body).await.unwrap();
    }
    ben.storage
        .set_faults(Faults {
            status_failures: bodies
                .iter()
                .map(|body| (body.clone(), StorageFailure::Network))
                .collect(),
            ..Faults::none()
        })
        .await;
    group.clock.advance(LONGEST_WAIT);
    ben.retention.pass().await.unwrap();
    assert!(stored(&group, &object).await);
    assert!(!recorded_absent(&ben, &ordinary).await);
    let kept = naming(&ben, &bodies, &object).await;
    assert_eq!(kept, bodies, "what was read stays");

    ben.storage.set_faults(Faults::none()).await;
    group.clock.advance(LONGEST_WAIT);
    ben.retention.pass().await.unwrap();
    assert!(recorded_absent(&ben, &ordinary).await);
    assert!(!stored(&group, &object).await);
    close([ana, ben]).await;
}

/// Ana can't read Ben's Gifts snapshot, which stops her deletion. Each attempt
/// of the files operation asks whether it is there, and once Ben has deleted
/// the body her next one deletes her file, having read none of the body.
#[tokio::test]
async fn a_deleted_body_nobody_here_can_read_stops_no_deletion() {
    let group = RetentionGroup::new();
    let [ana, ben] = admitted_with_files(&group).await;
    let object = stored_file_whose_row_was_deleted(&group, &ana).await;
    ben.retention.pass().await.unwrap();
    insert(ben.database(), "note", "written after the deletion").await;
    ben.retention.pass().await.unwrap();
    let gifts = ben.operations.create_circle(&ben.ids, "Gifts").await.unwrap();
    let announced = ben.operations.snapshot(Audience::Circle(gifts)).await.unwrap();
    ana.retention.pass().await.unwrap();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
    }
    let body = announced_body(&group, &ana, announced).await;
    let waiting = || async {
        let operations = ana.database().operations().await.unwrap();
        operations.into_iter().any(|record| record.kind == operation_kind::SEQUENCE_FILES)
    };
    assert!(waiting().await && stored(&group, &object).await);
    let asked = lookups(&ana, &body);
    group.clock.advance(LONGEST_WAIT);
    ana.retention.pass().await.unwrap();
    assert_eq!(lookups(&ana, &body), asked + 1, "the attempt asks");
    assert!(waiting().await && stored(&group, &object).await);

    group.storage.delete(&body).await.unwrap();
    let before = reads(&ana, &body);
    group.clock.advance(LONGEST_WAIT);
    ana.retention.pass().await.unwrap();
    assert!(!stored(&group, &object).await, "the file is deleted");
    assert!(recorded_absent(&ana, &body).await);
    assert_eq!(reads(&ana, &body), before);
    assert!(!waiting().await);
    assert!(ana.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());
    close([ana, ben]).await;
}

/// Ben abandons a reset he had announced, as Ana takes his admin role before
/// its entry lands, and deletes its body, whose announcement stays. Carol has
/// read that body, which names her file: with Ana's snapshot bodies gone too,
/// she deletes the file as she asks again, with no newer announcement and no
/// grace passed.
#[tokio::test]
async fn an_abandoned_bodys_file_goes_with_no_newer_announcement_or_grace() {
    let group = RetentionGroup::new();
    let [ana, ben] = admitted_with_files(&group).await;
    let carol = file_device(&group, 3).await;
    group.admit(&ana, &carol).await;
    ben.retention.pass().await.unwrap();
    let (file, object) = stored_recording(&group, &carol, "recording").await;
    stored_recording(&group, &carol, "other").await;
    for device in [&carol, &ana, &ben] {
        device.retention.pass().await.unwrap();
    }
    // A snapshot and the floor take away the slots that name both files. The
    // large note keeps passes from taking snapshots of their own.
    insert_large_note(ana.database(), "large").await;
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        for device in [&ana, &ben, &carol] {
            device.retention.pass().await.unwrap();
        }
    }
    // A candidate the slot of its own deletion keeps naming, so that Carol's
    // passes read the snapshots.
    delete_recording(&carol, "other").await;
    carol.retention.pass().await.unwrap();
    seen_by(&carol, &[&ana, &ben], "other").await;

    // Ben's reset announces its body, and his claim of its entry fails.
    let entry = ben.database().applied_slot().await.unwrap() + 2;
    group
        .storage
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(group.store, entry.try_into().unwrap()),
                (StorageFailure::ProviderUnavailable, 503),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    let traced = ben.storage.request_trace().len();
    assert!(ben.operations.reset(Audience::Store).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let body = ben.storage.request_trace()[traced..]
        .iter()
        .find_map(|request| match request {
            MemoryRequest::Create(path) if path.snapshot_id().is_some() => Some(path.clone()),
            _ => None,
        })
        .expect("Ben announced a body");
    carol.retention.pass().await.unwrap();
    let only = std::slice::from_ref(&body);
    assert_eq!(naming(&carol, only, &object).await, only);
    let _copy = made_device_only(&carol, file).await;

    ana.retention.pass().await.unwrap();
    ana.operations
        .administer(StoreChange::ChangeRole {
            member: ben.identity.member(),
            role: coven_format::admin::MemberRole::Member,
        })
        .await
        .unwrap();
    let operation = ben
        .database()
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == operation_kind::SEQUENCE)
        .expect("Ben's reset waits")
        .id;
    ben.retention.retry_pending_operation(operation).await.unwrap();
    assert!(!stored(&group, &body).await, "Ben deletes his body");

    let announced = carol.history.lock().await.history().announcements.len();
    let downloaded = reads(&carol, &body);
    seen_by(&carol, &[&ana, &ben], "after").await;
    for other in announced_bodies(&group, &carol).await {
        group.storage.delete(&other).await.unwrap();
    }
    group.clock.advance(LONGEST_WAIT);
    carol.retention.pass().await.unwrap();
    assert!(!stored(&group, &object).await, "Carol deletes her file");
    assert!(recorded_absent(&carol, &body).await);
    assert!(lookups(&carol, &body) > 0);
    assert_eq!(reads(&carol, &body), downloaded, "the body is not read again");
    assert_eq!(carol.history.lock().await.history().announcements.len(), announced);
    close([ana, ben, carol]).await;
}
