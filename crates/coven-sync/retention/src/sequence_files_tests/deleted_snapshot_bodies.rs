//! A snapshot counts while a load can start from it, and one prepared for a
//! raise or a reset that hasn't landed while its file is in storage (§17.10).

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

/// How many ordinary snapshots `device` wrote, by the announcements it keeps.
async fn announced_by(device: &RetentionDevice) -> usize {
    let session = device.history.lock().await;
    let newest = |announcement: &coven_format::sequence::SnapshotAnnouncement| {
        coven_format::test_utils::newest_file(announcement).device
    };
    session
        .history()
        .announcements
        .values()
        .filter(|announcement| {
            announcement.purpose() == coven_format::sequence::Purpose::Ordinary
                && newest(announcement) == device.device
        })
        .count()
}

async fn stored(group: &RetentionGroup, object: &ObjectPath) -> bool {
    group.storage.status(object).await.unwrap().is_some()
}

async fn recorded_absent(device: &RetentionDevice, body: &ObjectPath) -> bool {
    device.database().snapshot_absent(body.snapshot_file_id().unwrap()).await.unwrap()
}

/// The path of every body an announcement `device` keeps names.
async fn announced_bodies(group: &RetentionGroup, device: &RetentionDevice) -> Vec<ObjectPath> {
    let history = device.history.lock().await.history().clone();
    let bodies = history.announcements.values().map(|announcement| {
        coven_sync_objects::snapshot_object::path(
            group.store,
            &coven_format::test_utils::newest_file(announcement),
        )
        .unwrap()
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
pub(super) async fn made_device_only(device: &RetentionDevice, file: FileId) -> tempfile::TempDir {
    let folder = tempfile::tempdir().unwrap();
    let mut ends = device.files().subscribe_download_ends().unwrap();
    let work = coven_database::DownloadWork::Move {
        folder: folder.path().to_owned(),
        files: vec![(file, coven_foundation::files::RelativePath::new(["recording"]).unwrap())],
    };
    device.database().write(move |sql| sql.ask_download("recording", &work)).await.unwrap();
    let end = coven_foundation::clock::within(ends.next()).await.unwrap().unwrap();
    assert_eq!(end.end, coven_sync_files::DownloadEnded::Finished);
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

/// Another device of `device`'s member, with the app of [`file_database`].
async fn laptop_of(group: &RetentionGroup, device: &RetentionDevice) -> RetentionDevice {
    let (temp, directory) = group.directory();
    let database = file_database(directory, 1).await;
    let (ring, storage) = (Some(group.ring.clone()), group.storage.for_device());
    let laptop = group.attach(temp, device.identity.clone(), ring, storage, database).await;
    let added = StoreChange::AddDevice { name: "laptop".into(), replaces: None, keeps: None };
    laptop.operations.administer(added).await.unwrap();
    laptop
}

/// Ana's and her laptop's installations of the app of [`file_database`].
async fn ana_and_her_laptop(group: &RetentionGroup) -> [RetentionDevice; 2] {
    let ana = file_device(group, 1).await;
    group.create(&ana).await;
    let laptop = laptop_of(group, &ana).await;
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
    // Her file is whole, so it names the file in place of the raise's.
    group.age_snapshot_files();
    let ordinary = ana.operations.snapshot(Audience::Store).await.unwrap();
    let ordinary = announced_body(&group, &ana, ordinary).await;
    group.clock.advance(coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
        uploader.retention.pass().await.unwrap();
    }
    let copy = made_device_only(&uploader, file).await;
    let bodies = announced_bodies(&group, &uploader).await;
    NamedBySnapshotsAlone { group, ana, uploader, object, bodies, ordinary, _copy: copy }
}

/// The uploader's device has read the snapshot that names its file. A newer
/// one leaves the file out, and once the floor names that one, no load can
/// start from a snapshot that names the file: the device deletes it, and asks
/// storage about no snapshot. The raise's file is still in storage then, and
/// its announcement stays.
async fn a_replaced_snapshot_lets_its_file_go(raised: bool) {
    let NamedBySnapshotsAlone { group, ana, uploader, object, bodies, ordinary, _copy } =
        named_by_snapshots_alone(raised).await;
    seen_by(&uploader, &[&ana], "seen").await;
    uploader.retention.pass().await.unwrap();
    assert!(stored(&group, &object).await, "the snapshot names it");
    assert!(naming(&uploader, &bodies, &object).await.contains(&ordinary));

    group.age_snapshot_files();
    ana.operations.snapshot(Audience::Store).await.unwrap();
    for _ in 0..3 {
        uploader.retention.pass().await.unwrap();
    }
    assert!(stored(&group, &object).await, "the floor names the older snapshot");
    group.clock.advance(coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        ana.retention.pass().await.unwrap();
        uploader.retention.pass().await.unwrap();
    }
    assert!(!stored(&group, &object).await, "nothing that a load can read names it");
    // A device that writes a snapshot of its own asks how old the audience's
    // whole file is, once.
    let own = announced_by(&uploader).await;
    let asked: usize = bodies.iter().map(|body| lookups(&uploader, body)).sum();
    assert!(asked <= own, "{asked} lookups for {own} snapshots");
    if raised {
        let raise = raise_body(&group, &uploader).await;
        assert!(stored(&group, &raise).await);
        assert!(announced_bodies(&group, &uploader).await.contains(&raise));
    }
    close([ana, uploader]).await;
}

#[tokio::test]
async fn a_file_that_a_replaced_snapshot_alone_names_goes() {
    a_replaced_snapshot_lets_its_file_go(false).await;
}

#[tokio::test]
async fn a_file_that_a_past_raise_names_goes_while_the_raises_file_stays() {
    a_replaced_snapshot_lets_its_file_go(true).await;
}

/// `device` adds a device of its member and removes it. That one had stored a
/// file that no record names, and `device` lists it, so each check of its
/// files reads what may name it. Returns the file.
async fn left_by_a_removed_device(group: &RetentionGroup, device: &RetentionDevice) -> ObjectPath {
    let laptop = laptop_of(group, device).await;
    let object = coven_foundation::id_source::ObjectId(uuid::Uuid::from_u128(100));
    let left = ObjectPath::file(group.store, laptop.device, object);
    group.storage.create(&left, b"never named").await.unwrap();
    device.retention.pass().await.unwrap();
    let removed = StoreChange::RemoveDevice { device: laptop.device };
    device.operations.administer(removed).await.unwrap();
    device.retention.pass().await.unwrap();
    close([laptop]).await;
    left
}

/// Ben announces a reset of `audience`, and his claim of its entry fails.
/// Returns the file that he prepared, and his operation.
async fn open_reset(
    group: &RetentionGroup,
    ben: &RetentionDevice,
    audience: Audience,
) -> (ObjectPath, coven_database::OperationId) {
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
    assert!(ben.operations.reset(audience).await.is_err());
    group.storage.set_faults(Faults::none()).await;
    let bodies = announced_bodies(group, ben).await;
    let operations = ben.database().operations().await.unwrap();
    let operation = operations
        .into_iter()
        .find(|record| record.kind == operation_kind::SEQUENCE)
        .expect("Ben's reset waits");
    (bodies.into_iter().last().expect("Ben announced it"), operation.id)
}

/// Ben gave up a reset of the store that he had announced, as Ana took his
/// admin role before its entry landed. Carol had read the file he prepared,
/// which alone names her stored recording: the floor has deleted the slots
/// that did, and she has made the recording device-only. She doesn't know yet
/// whether his file is in storage.
struct NamedByAnAbandonedReset {
    group: RetentionGroup,
    ana: RetentionDevice,
    ben: RetentionDevice,
    carol: RetentionDevice,
    object: ObjectPath,
    /// The file that Ben prepared.
    body: ObjectPath,
    _copy: tempfile::TempDir,
}

/// Build [`NamedByAnAbandonedReset`]. With `refused`, storage refuses Ben the
/// deletion of his file.
async fn named_by_an_abandoned_reset(refused: bool) -> NamedByAnAbandonedReset {
    let group = RetentionGroup::new();
    let [ana, ben] = admitted_with_files(&group).await;
    let carol = file_device(&group, 3).await;
    group.admit(&ana, &carol).await;
    ben.retention.pass().await.unwrap();
    let (file, object) = stored_recording(&group, &carol, "recording").await;
    for device in [&carol, &ana, &ben] {
        device.retention.pass().await.unwrap();
    }
    // A snapshot and the floor take away the slots that name the recording.
    insert(ana.database(), "note", "a note").await;
    ana.operations.snapshot(Audience::Store).await.unwrap();
    group.clock.set(UNIX_EPOCH + coven_sync_base::GRACE + Duration::from_secs(1));
    for _ in 0..3 {
        for device in [&ana, &ben, &carol] {
            device.retention.pass().await.unwrap();
        }
    }
    let left = left_by_a_removed_device(&group, &carol).await;
    for (device, note) in [(&ana, "from Ana"), (&ben, "from Ben")] {
        device.retention.pass().await.unwrap();
        insert(device.database(), note, "written after the listing").await;
        device.retention.pass().await.unwrap();
    }

    // Storage lost the other snapshots, so Ben's file alone names the
    // recording. Carol reads it to delete what her laptop left.
    let others = announced_bodies(&group, &ben).await;
    let (body, operation) = open_reset(&group, &ben, Audience::Store).await;
    for other in &others {
        group.storage.delete(other).await.unwrap();
    }
    carol.retention.pass().await.unwrap();
    assert!(!stored(&group, &left).await);
    let only = std::slice::from_ref(&body);
    assert_eq!(naming(&carol, only, &object).await, only);

    let copy = made_device_only(&carol, file).await;
    ana.retention.pass().await.unwrap();
    ana.operations
        .administer(StoreChange::ChangeRole {
            member: ben.identity.member(),
            role: coven_format::admin::MemberRole::Member,
        })
        .await
        .unwrap();
    if refused {
        let refused = [(body.clone(), StorageFailure::PermissionDenied)].into();
        ben.storage.set_faults(Faults { delete_failures: refused, ..Faults::none() }).await;
    }
    ben.retention.retry_pending_operation(operation).await.unwrap();
    assert_eq!(stored(&group, &body).await, refused);
    for (device, note) in [(&ana, "Ana's last"), (&ben, "Ben's last")] {
        device.retention.pass().await.unwrap();
        insert(device.database(), note, "written after the switch").await;
        device.retention.pass().await.unwrap();
    }
    assert_eq!(lookups(&carol, &body), 0);
    NamedByAnAbandonedReset { group, ana, ben, carol, object, body, _copy: copy }
}

/// A prepared file that is in storage keeps the files it names, since its
/// owner's entry may still land. Carol asks whether it is there on the
/// schedule of §6.7, which survives a reopen and which the person's retry ends,
/// and never downloads it again.
#[tokio::test]
async fn a_prepared_file_is_asked_about_as_its_wait_ends() {
    let NamedByAnAbandonedReset { group, ana, ben, mut carol, object, body, _copy } =
        named_by_an_abandoned_reset(true).await;
    let body = &body;
    let downloaded = reads(&carol, body);
    assert!(downloaded > 0, "Carol read what it names");
    for _ in 0..3 {
        carol.retention.pass().await.unwrap();
    }
    assert_eq!(lookups(&carol, body), 1, "it asks once, then waits a second");
    group.clock.advance(Duration::from_secs(1));
    for _ in 0..3 {
        carol.retention.pass().await.unwrap();
    }
    assert_eq!(lookups(&carol, body), 2);
    group.clock.advance(Duration::from_secs(1));
    carol.retention.pass().await.unwrap();
    assert_eq!(lookups(&carol, body), 2, "the second wait is 2 seconds");
    assert_eq!(reads(&carol, body), downloaded, "it is not downloaded again");
    assert!(carol.database().pending::<coven_sync_base::PendingRecord>().await.unwrap().is_empty());

    // The person's retry ends the wait, and a network report doesn't.
    let waits = carol.inner.inner.dependencies.waits.clone();
    waits.report_network();
    waits.end_reported_waits(NetworkOwner::Connection).await.unwrap();
    carol.retention.pass().await.unwrap();
    assert_eq!(lookups(&carol, body), 2);
    drop(waits.retry_requested().await.unwrap());
    waits.end_reported_waits(NetworkOwner::Connection).await.unwrap();
    carol.retention.pass().await.unwrap();
    assert_eq!(lookups(&carol, body), 3);

    // The third wait is 4 seconds, as the retry kept the backoff.
    carol = reopened(&group, carol, 1).await;
    group.clock.advance(Duration::from_secs(3));
    carol.retention.pass().await.unwrap();
    assert_eq!(lookups(&carol, body), 0, "the saved wait is not over");
    group.clock.advance(Duration::from_secs(1));
    carol.retention.pass().await.unwrap();
    assert_eq!((lookups(&carol, body), reads(&carol, body)), (1, 0));
    assert!(stored(&group, &object).await);
    close([ana, ben, carol]).await;
}

/// Storage fails when it is asked about a prepared file: nothing is deleted,
/// and what the device kept of it stays, until a later attempt gets an answer.
#[tokio::test]
async fn a_failed_lookup_deletes_nothing_and_keeps_what_was_read() {
    let NamedByAnAbandonedReset { group, ana, ben, carol, object, body, _copy } =
        named_by_an_abandoned_reset(false).await;
    let only = std::slice::from_ref(&body);
    carol
        .storage
        .set_faults(Faults {
            status_failures: [(body.clone(), StorageFailure::Network)].into(),
            ..Faults::none()
        })
        .await;
    carol.retention.pass().await.unwrap();
    assert!(stored(&group, &object).await);
    assert!(!recorded_absent(&carol, &body).await);
    assert_eq!(naming(&carol, only, &object).await, only, "what was read stays");

    carol.storage.set_faults(Faults::none()).await;
    group.clock.advance(LONGEST_WAIT);
    carol.retention.pass().await.unwrap();
    assert!(recorded_absent(&carol, &body).await);
    assert!(!stored(&group, &object).await);
    close([ana, ben, carol]).await;
}

/// Carol learns that Ben deleted the file he prepared as she asks about it,
/// and deletes hers in the same pass, with no newer announcement. The
/// announcement of his reset stays.
#[tokio::test]
async fn an_abandoned_resets_file_names_nothing() {
    let NamedByAnAbandonedReset { group, ana, ben, carol, object, body, _copy } =
        named_by_an_abandoned_reset(false).await;
    let downloaded = reads(&carol, &body);
    carol.retention.pass().await.unwrap();
    assert!(!stored(&group, &object).await, "Carol deletes her file");
    assert!(recorded_absent(&carol, &body).await);
    assert_eq!(lookups(&carol, &body), 1);
    assert_eq!(reads(&carol, &body), downloaded, "it is not read again");
    let only = std::slice::from_ref(&body);
    assert!(naming(&carol, only, &object).await.is_empty(), "what was kept of it goes");
    assert_eq!(announced_bodies(&group, &carol).await.last(), Some(&body));
    close([ana, ben, carol]).await;
}

/// Ana announces a snapshot that covers more than Ben's abandoned reset. His
/// entry can't land any more, so his announcement names nothing: Carol deletes
/// her file in her next pass, before Ana's snapshot has passed grace, and asks
/// about Ben's file no more.
#[tokio::test]
async fn an_overtaken_resets_file_names_nothing() {
    let NamedByAnAbandonedReset { group, ana, ben, carol, object, body, _copy } =
        named_by_an_abandoned_reset(false).await;
    let only = std::slice::from_ref(&body);
    ana.operations.snapshot(Audience::Store).await.unwrap();
    assert_eq!(naming(&carol, only, &object).await, only, "Carol kept what the file names");
    carol.retention.pass().await.unwrap();
    assert!(!stored(&group, &object).await, "Carol deletes her file");
    assert_eq!(lookups(&carol, &body), 0);
    close([ana, ben, carol]).await;
}

/// Ana can't read the file that Ben prepared for a reset of Gifts, which stops
/// her deletion. Each attempt of the files operation asks whether it is there,
/// and once Ben has deleted it her next one deletes her file, having read none
/// of his.
#[tokio::test]
async fn a_deleted_prepared_file_nobody_here_can_read_stops_no_deletion() {
    let group = RetentionGroup::new();
    let [ana, ben] = admitted_with_files(&group).await;
    let object = left_by_a_removed_device(&group, &ana).await;
    ben.retention.pass().await.unwrap();
    insert(ben.database(), "note", "written after the listing").await;
    ben.retention.pass().await.unwrap();
    let gifts = ben.operations.create_circle(&ben.ids, "Gifts").await.unwrap();
    let (body, _) = open_reset(&group, &ben, Audience::Circle(gifts)).await;
    ana.retention.pass().await.unwrap();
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
