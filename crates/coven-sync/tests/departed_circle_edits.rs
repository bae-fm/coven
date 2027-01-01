//! A device whose member was removed from a circle keeps the edits it made
//! there before it read the removal, also after they have been sent (§15.8),
//! whichever way it learns that its write landed.
#![cfg(feature = "test-utils")]
use coven_database::{LostValue, RemovalRule, Replacement};
use coven_format::admin::StoreChange;
use coven_foundation::{clock::Clock, id_source::CircleId};
use coven_merge::Audience;
use coven_storage::{
    test_utils::{Faults, MemoryRequest},
    ObjectPath, Storage, StorageFailure,
};
use coven_sync::test_support::app_updates::{edit, open, raise, read, update_app, waiting};
use coven_sync::test_support::around_migrations::*;
use coven_sync::test_support::group::{private_circle, Device, Group};
use coven_sync_sequence::test_support::MadeStores;

/// Ana, on the app before the breaking migration, and Ben, who both read a
/// circle that holds one pin, titled 'FIRST'.
struct Gifts {
    group: Group,
    /// Taken while her app updates.
    ana: Option<Device>,
    circle: CircleId,
    /// Whether Ana has deleted the circle.
    deleted: bool,
}

/// The app that Ben's and Ana's devices start with.
fn old() -> App {
    App::old(Breaking::Upper)
}

/// The app that runs the breaking migration.
fn new() -> App {
    App::new(Breaking::Upper)
}

async fn gifts() -> (Gifts, Device) {
    static MADE: MadeStores<CircleId> = MadeStores::new();
    let group = Group::new();
    let ([ana, ben], circle) = MADE
        .copy_into(&group, |storage| async move {
            let group = Group::on(storage);
            let [ana, ben, carol] = three_in(&group, Breaking::Upper).await;
            // Retention keeps the slots that a rebuild of a circle below the
            // store reads, so the circles that Ana can't raise go.
            for device in [&carol, &ben] {
                let circle = private_circle(device).await;
                let delete = StoreChange::DeleteCircle { circle };
                device.sync.operations().administer(delete).await.unwrap();
                device.sync.pass().await.unwrap();
            }
            carol.database().close().await.unwrap();
            let circle = circle(&ana, &[&ben]).await;
            group.made([&ana, &ben], circle).await
        })
        .await;
    let ana = open(&group, ana.temp, ana.identity, old()).await;
    let ben = open(&group, ben.temp, ben.identity, old()).await;
    (Gifts { group, ana: Some(ana), circle, deleted: false }, ben)
}

/// How Ben's device learns that its write landed.
#[derive(Clone, Copy, PartialEq)]
enum Landing {
    /// Its claim lands and settles in one pass.
    Claim,
    /// The reply is lost, its app closes, and its next pass reads the slot.
    Reread,
    /// The reply is lost, retention deletes the slot, and its next pass reads
    /// forward from the floor.
    FloorReading,
    /// Retention deletes the slot while the pass that claimed it settles.
    FloorSettling,
}

impl Gifts {
    /// Ana removes Ben, and his device reads the removal.
    async fn remove(&self, ben: &Device) {
        let member = ben.identity.member();
        self.ana().sync.keys().remove_circle_member(self.circle, member).await.unwrap();
        ben.read_forward().await;
    }

    /// The slot that `ben` claims next.
    async fn next_slot(&self, ben: &Device) -> ObjectPath {
        let slot = ben.database().applied_slot().await.unwrap() + 1;
        ObjectPath::slot(self.group.store, slot.try_into().unwrap())
    }

    /// Run a pass of `ben`'s whose claim lands and gets no reply.
    async fn lose_reply(&self, ben: &Device) {
        let path = self.next_slot(ben).await;
        ben.storage.set_faults(Faults { lose_reply_at: [path].into(), ..Faults::none() }).await;
        assert!(ben.sync.pass().await.is_err());
        ben.storage.set_faults(Faults::none()).await;
        assert!(ben.database().current_claim().await.unwrap().is_some());
    }

    /// Ana reads the slot at `path`, snapshots what she reads and writes a
    /// floor that deletes it.
    async fn delete(&self, path: &ObjectPath) {
        self.snapshot().await;
        self.write_floor(path).await;
    }

    /// Ana reads what there is and snapshots it.
    async fn snapshot(&self) {
        let ana = self.ana();
        ana.sync.pass().await.unwrap();
        let own = private_circle(ana).await;
        let gifts = (!self.deleted).then_some(Audience::Circle(self.circle));
        for audience in gifts.into_iter().chain([Audience::Circle(own), Audience::Store]) {
            ana.sync.operations().snapshot(audience).await.unwrap();
        }
    }

    /// Ana writes the floor that the snapshots she took give, which deletes the
    /// slot at `path`. A pass would snapshot again first.
    async fn write_floor(&self, path: &ObjectPath) {
        let ana = self.ana();
        let grace = coven_sync_base::GRACE + std::time::Duration::from_secs(1);
        self.group.clock.set(self.group.clock.now() + grace);
        ana.retain_sequence().await.unwrap();
        assert!(self.group.storage.status(path).await.unwrap().is_none(), "retention kept it");
    }

    /// Send `ben`'s queue, which his device learns has landed the `way` named.
    /// Before it learns that, what `between` names happens.
    async fn land(&mut self, ben: Device, way: Landing, between: Between) -> Device {
        let ben = match way {
            Landing::Claim => {
                let ben = self.update(ben, between, None).await;
                ben.sync.pass().await.unwrap();
                ben
            }
            Landing::Reread => {
                self.lose_reply(&ben).await;
                let ben = update_app(&self.group, ben, between.app()).await;
                self.raise(between).await;
                ben.sync.pass().await.unwrap();
                ben
            }
            Landing::FloorReading => {
                let path = self.next_slot(&ben).await;
                self.lose_reply(&ben).await;
                let ben = self.update(ben, between, Some(&path)).await;
                self.delete(&path).await;
                ben.sync.pass().await.unwrap();
                ben
            }
            Landing::FloorSettling => {
                let path = self.next_slot(&ben).await;
                // An app that updates first leaves a claim that didn't land,
                // which its next pass sends.
                let ben = match between.ben {
                    Some(_) => {
                        self.fail_creation(&ben, &path).await;
                        self.update(ben, between, None).await
                    }
                    None => ben,
                };
                self.delete_while_settling(&ben, &path).await;
                ben
            }
        };
        assert!(ben.database().current_claim().await.unwrap().is_none());
        // Its passes go on, and send the captured write of a migration that ran
        // after the claim was made.
        ben.sync.pass().await.unwrap();
        assert!(waiting(&ben).await.is_empty());
        ben
    }

    /// Update Ben's app and raise Ana's store, as `between` names. `landed` is
    /// the slot that Ben's write already landed in, if it did.
    async fn update(
        &mut self,
        ben: Device,
        between: Between,
        landed: Option<&ObjectPath>,
    ) -> Device {
        let ben = match between.ben {
            Some(_) => update_app(&self.group, ben, between.app()).await,
            None => ben,
        };
        if between.ana.is_some() {
            assert!(landed.is_some(), "Ana raises after Ben's write lands");
            self.raise(between).await;
        }
        ben
    }

    /// Update Ana's app and raise the store, if `between` names a version.
    async fn raise(&mut self, between: Between) {
        let Some(version) = between.ana else { return };
        let ana = self.ana.take().expect("Ana's device");
        let ana = update_app(&self.group, ana, new().at(version)).await;
        ana.sync.pass().await.unwrap();
        raise(&ana).await;
        self.ana = Some(ana);
    }

    /// Run a pass of `ben`'s whose claim doesn't reach storage.
    async fn fail_creation(&self, ben: &Device, path: &ObjectPath) {
        let failure = (StorageFailure::Network, 503);
        let create_failures = [(path.clone(), failure)].into();
        ben.storage.set_faults(Faults { create_failures, ..Faults::none() }).await;
        assert!(ben.sync.pass().await.is_err());
        ben.storage.set_faults(Faults::none()).await;
    }

    /// Run a pass of `ben`'s, and delete the slot at `path` between its claim
    /// landing there and the floor read that settles it.
    async fn delete_while_settling(&self, ben: &Device, path: &ObjectPath) {
        let (creating, created) = tokio::sync::oneshot::channel();
        let (create, held) = tokio::sync::oneshot::channel();
        ben.storage.hold_next_request_of(MemoryRequest::Create(path.clone()), creating, held).await;
        let retention = async {
            created.await.unwrap();
            let (reading, read) = tokio::sync::oneshot::channel();
            let (answer, held) = tokio::sync::oneshot::channel();
            let floor = MemoryRequest::Read(ObjectPath::floor(self.group.store), None);
            ben.storage.hold_next_request_of(floor, reading, held).await;
            create.send(()).unwrap();
            read.await.unwrap();
            self.delete(path).await;
            answer.send(()).unwrap();
        };
        let (sent, ()) = tokio::join!(ben.sync.pass(), retention);
        sent.unwrap();
    }

    /// Ana snapshots Gifts and deletes it. A floor names a deleted circle with
    /// the last snapshot of it.
    async fn delete_circle(&mut self) {
        let ana = self.ana();
        ana.sync.pass().await.unwrap();
        ana.sync.operations().snapshot(Audience::Circle(self.circle)).await.unwrap();
        let delete = StoreChange::DeleteCircle { circle: self.circle };
        ana.sync.operations().administer(delete).await.unwrap();
        self.deleted = true;
    }

    fn ana(&self) -> &Device {
        self.ana.as_ref().expect("Ana's device")
    }
}

/// What happens after Ben's device reads the removal and before it learns that
/// its write landed.
#[derive(Clone, Copy)]
struct Between {
    /// The version that Ben's app updates to, past the breaking migration.
    ben: Option<usize>,
    /// The version that Ana's app updates to and raises the store to.
    ana: Option<usize>,
}

impl Between {
    const NOTHING: Self = Self { ben: None, ana: None };

    /// The app that Ben's device runs then.
    fn app(self) -> App {
        self.ben.map_or_else(old, |version| new().at(version))
    }
}

/// The titles that `device` shows, of the pins and then of the notes.
async fn titles(device: &Device) -> (Vec<String>, Vec<String>) {
    (read(device.database(), PINS).await, read(device.database(), TITLES).await)
}

fn strings(titles: &[&str]) -> Vec<String> {
    titles.iter().map(|title| (*title).to_string()).collect()
}

/// Ben runs `sql` and doesn't send it, Ana removes him, and his device reads
/// the removal and then learns, the `way` named, that the edit landed. It
/// shows the edit before and after, and so does Ana's.
async fn an_unsent_edit_stays(way: Landing, sql: &str, pins: &[&str], notes: &[&str]) {
    let (mut scene, ben) = gifts().await;
    edit(&ben, sql).await;
    scene.remove(&ben).await;
    let expected = (strings(pins), strings(notes));
    assert_eq!(titles(&ben).await, expected);
    let ben = scene.land(ben, way, Between::NOTHING).await;
    assert_eq!(titles(&ben).await, expected);
    scene.ana().sync.pass().await.unwrap();
    assert_eq!(titles(scene.ana()).await, expected);
}

const EDIT: &str = "UPDATE pins SET title='ben'";
const ADD: &str = "INSERT INTO pins(id,audience,title) \
    SELECT '00000000-0000-4000-8000-000000000002',audience,'added' FROM pins";
const REMOVE: &str = "DELETE FROM pins";
const BOTH: &str = "UPDATE pins SET title='ben';UPDATE notes SET title='store'";
const STORE: &str = "UPDATE notes SET title='store'";

coven_foundation::test_cases! {
    tokio::test;
    an_unsent_edit_stays;
    an_edit_stays_when_its_claim_lands(Landing::Claim, EDIT, &["ben"], &["FIRST"]);
    an_added_row_stays_when_its_claim_lands(Landing::Claim, ADD, &["FIRST", "added"], &["FIRST"]);
    a_removed_row_stays_out_when_its_claim_lands(Landing::Claim, REMOVE, &[], &["FIRST"]);
    an_edit_beside_a_store_edit_stays_when_its_claim_lands(
        Landing::Claim, BOTH, &["ben"], &["store"]
    );
    an_edit_stays_when_a_later_pass_reads_its_slot(Landing::Reread, EDIT, &["ben"], &["FIRST"]);
    an_edit_stays_when_reading_forward_loads_the_floor(
        Landing::FloorReading, EDIT, &["ben"], &["FIRST"]
    );
    an_edit_stays_when_settling_loads_the_floor(
        Landing::FloorSettling, EDIT, &["ben"], &["FIRST"]
    );
    an_added_row_stays_when_reading_forward_loads_the_floor(
        Landing::FloorReading, ADD, &["FIRST", "added"], &["FIRST"]
    );
    a_removed_row_stays_out_when_settling_loads_the_floor(
        Landing::FloorSettling, REMOVE, &[], &["FIRST"]
    );
    an_edit_beside_a_store_edit_stays_when_reading_forward_loads_the_floor(
        Landing::FloorReading, BOTH, &["ben"], &["store"]
    );
    a_store_edit_stays_when_reading_forward_loads_the_floor(
        Landing::FloorReading, STORE, &["FIRST"], &["store"]
    );
}

/// The same when Ben's app runs the breaking migrations: the edit stays, in the
/// new form.
async fn an_unsent_edit_stays_through_a_migration(
    way: Landing,
    version: usize,
    raised: Option<usize>,
    sql: &str,
    pins: &[&str],
    notes: &[&str],
) {
    let (mut scene, ben) = gifts().await;
    edit(&ben, sql).await;
    scene.remove(&ben).await;
    let between = Between { ben: Some(version), ana: raised };
    let ben = scene.land(ben, way, between).await;
    assert_eq!(titles(&ben).await, (strings(pins), strings(notes)));
}

coven_foundation::test_cases! {
    tokio::test;
    an_unsent_edit_stays_through_a_migration;
    a_migrated_edit_stays_when_its_claim_lands(
        Landing::Claim, 3, None, EDIT, &["BEN"], &["FIRST"]
    );
    a_migrated_edit_stays_when_a_later_pass_reads_its_slot(
        Landing::Reread, 3, None, EDIT, &["BEN"], &["FIRST"]
    );
    a_migrated_edit_stays_below_the_version_when_reading_forward_loads_the_floor(
        Landing::FloorReading, 3, None, EDIT, &["BEN"], &["FIRST"]
    );
    a_migrated_edit_stays_below_the_version_when_settling_loads_the_floor(
        Landing::FloorSettling, 3, None, EDIT, &["BEN"], &["FIRST"]
    );
    a_migrated_store_edit_stays_below_the_version_when_the_floor_is_loaded(
        Landing::FloorReading, 3, None, STORE, &["FIRST"], &["STORE"]
    );
    a_migrated_edit_stays_below_a_floor_raised_between(
        Landing::FloorReading, 5, Some(3), EDIT, &["BEN."], &["FIRST."]
    );
    a_migrated_store_edit_stays_below_a_floor_raised_between(
        Landing::FloorReading, 5, Some(3), STORE, &["FIRST."], &["STORE."]
    );
    a_migrated_edit_stays_when_the_floor_is_at_its_version(
        Landing::FloorReading, 3, Some(3), EDIT, &["BEN"], &["FIRST"]
    );
}

/// Gifts, with Ben's device removed from it after it ran `sql` and before it
/// sent that.
async fn removed_with_unsent(sql: &str) -> (Gifts, Device) {
    let (scene, ben) = gifts().await;
    // A reload that the app asks for starts from a store snapshot.
    scene.ana().sync.operations().snapshot(Audience::Store).await.unwrap();
    ben.sync.pass().await.unwrap();
    edit(&ben, sql).await;
    scene.remove(&ben).await;
    (scene, ben)
}

/// Ben edits a row, his claim of that edit fails, and he edits the row again:
/// each edit lands in its own slot.
#[tokio::test]
async fn two_writes_to_a_row_in_two_slots_both_stay() {
    let (scene, ben) = gifts().await;
    edit(&ben, EDIT).await;
    let path = scene.next_slot(&ben).await;
    scene.fail_creation(&ben, &path).await;
    edit(&ben, "UPDATE pins SET title=title||' again'").await;
    scene.remove(&ben).await;
    ben.sync.pass().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["ben again"]);
    assert_eq!(waiting(&ben).await.len(), 1);
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, ["ben again"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}

/// Ana resets Gifts after Ben's removal. His device didn't load the reset, so
/// it judges nothing there, in a load or in the slot of his write.
#[tokio::test]
async fn a_reset_of_the_circle_after_the_removal_judges_nothing() {
    let (scene, ben) = removed_with_unsent(EDIT).await;
    let reset = Audience::Circle(scene.circle);
    scene.ana().sync.operations().reset(reset).await.unwrap();
    ben.read_forward().await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}

/// The same when his device learns of its write from a floor that it loads.
#[tokio::test]
async fn a_reset_of_the_circle_judges_nothing_in_a_floor_load() {
    let (scene, ben) = removed_with_unsent(EDIT).await;
    let reset = Audience::Circle(scene.circle);
    scene.ana().sync.operations().reset(reset).await.unwrap();
    ben.read_forward().await;
    let path = scene.next_slot(&ben).await;
    scene.lose_reply(&ben).await;
    scene.delete(&path).await;
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}

/// Ana raises the store and Gifts after Ben's removal, with an app that drops
/// the writes made before its breaking migration. Ben's app updates, and the
/// raise of Gifts judges nothing of his queued edit.
#[tokio::test]
async fn a_raise_of_the_circle_after_the_removal_judges_nothing() {
    let (mut scene, ben) = removed_with_unsent(EDIT).await;
    let drops = || App::new(Breaking::DropOldWrites).at(3);
    let ana = scene.ana.take().expect("Ana's device");
    let ana = update_app(&scene.group, ana, drops()).await;
    ana.sync.pass().await.unwrap();
    raise(&ana).await;
    let ben = update_app(&scene.group, ben, drops()).await;
    ben.read_forward().await;
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}

/// A reload that replays the slot of a write that merged merges nothing again.
#[tokio::test]
async fn a_reload_that_replays_the_slot_leaves_the_circle_as_it_is() {
    let (scene, ben) = removed_with_unsent(ADD).await;
    let path = scene.next_slot(&ben).await;
    ben.sync.pass().await.unwrap();
    edit(scene.ana(), "UPDATE pins SET title='ana' WHERE title='FIRST'").await;
    scene.ana().sync.pass().await.unwrap();
    // The reload starts from a store snapshot that comes before the write's
    // slot, so it replays that slot. The reload reads forward first, so what it
    // selects is read here.
    ben.read_forward().await;
    let history = ben.history().await;
    let covers = history
        .announcements
        .values()
        .filter(|announcement| announcement.audience == Audience::Store)
        .map(|announcement| announcement.covers)
        .max()
        .expect("a store snapshot");
    assert!(covers < path.slot_number().expect("a slot's path").get());
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["FIRST", "added"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}

/// Another device's write to Gifts passes unopened: one of Ana's, and one of
/// Ben's second device.
#[tokio::test]
async fn other_devices_writes_to_a_left_circle_pass_unopened() {
    let (scene, ben) = gifts().await;
    let (temp, _) = scene.group.directory();
    let laptop = open(&scene.group, temp, ben.identity.clone(), old()).await;
    let add = StoreChange::AddDevice { name: "Ben's laptop".into(), replaces: None, keeps: None };
    laptop.sync.operations().administer(add).await.unwrap();
    laptop.sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    edit(&ben, EDIT).await;
    edit(&laptop, ADD).await;
    scene.remove(&ben).await;
    edit(scene.ana(), "UPDATE pins SET title='ana'").await;
    scene.ana().sync.pass().await.unwrap();
    laptop.sync.pass().await.unwrap();
    assert!(waiting(&laptop).await.is_empty());
    assert_eq!(read(laptop.database(), PINS).await, ["FIRST", "added"]);
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, ["ben"]);
}

#[tokio::test]
async fn a_member_added_again_shows_what_the_others_show() {
    let (scene, ben) = removed_with_unsent(ADD).await;
    ben.sync.pass().await.unwrap();
    add(scene.ana(), &ben, scene.circle).await;
    ben.sync.pass().await.unwrap();
    scene.ana().sync.pass().await.unwrap();
    assert_eq!(read(ben.database(), PINS).await, ["FIRST", "added"]);
    assert_eq!(read(scene.ana().database(), PINS).await, ["FIRST", "added"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
    assert_eq!(scene.ana().database().lost_values().await.unwrap(), []);
}

/// The lost values that `device` shows, one of the edited row and one of the
/// added one, each naming the circle's deletion.
async fn lost_to_the_deletion(device: &Device) -> Vec<LostValue> {
    let lost = device.database().lost_values().await.unwrap();
    assert_eq!(lost.len(), 2, "{lost:?}");
    for value in &lost {
        assert!(
            matches!(
                &value.replaced_by,
                Replacement::Rules(rules)
                    if matches!(rules[..], [RemovalRule::DeletedCircle { .. }])
            ),
            "{value:?}"
        );
    }
    lost
}

/// Ana deletes Gifts before Ben's edit and added row land, with Ben still in it
/// or removed from it before. Its rows are gone from his device, and each
/// unsent change has a lost value that names the deletion.
async fn an_unsent_change_to_a_deleted_circle_is_lost(removed: bool, way: Landing) {
    let (mut scene, ben) = gifts().await;
    edit(&ben, EDIT).await;
    edit(&ben, ADD).await;
    if removed {
        scene.remove(&ben).await;
    }
    scene.delete_circle().await;
    ben.read_forward().await;
    assert_eq!(read(ben.database(), PINS).await, Vec::<String>::new());
    let lost = lost_to_the_deletion(&ben).await;
    let ben = scene.land(ben, way, Between::NOTHING).await;
    assert_eq!(read(ben.database(), PINS).await, Vec::<String>::new());
    assert_eq!(ben.database().lost_values().await.unwrap(), lost);
}

coven_foundation::test_cases! {
    tokio::test;
    an_unsent_change_to_a_deleted_circle_is_lost;
    a_change_to_a_deleted_circle_is_lost(false, Landing::Claim);
    a_change_to_a_circle_left_and_then_deleted_is_lost(true, Landing::Claim);
}

/// Ben's edit and added row land, Ana deletes Gifts before his device knows
/// that they did, with Ben still in it or removed before, and his device learns
/// both from a floor.
async fn a_landed_change_to_a_deleted_circle_is_lost(removed: bool) {
    let (mut scene, ben) = gifts().await;
    edit(&ben, EDIT).await;
    edit(&ben, ADD).await;
    if removed {
        scene.remove(&ben).await;
    }
    let path = scene.next_slot(&ben).await;
    scene.lose_reply(&ben).await;
    scene.delete_circle().await;
    scene.delete(&path).await;
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert!(ben.database().current_claim().await.unwrap().is_none());
    assert_eq!(read(ben.database(), PINS).await, Vec::<String>::new());
    lost_to_the_deletion(&ben).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_landed_change_to_a_deleted_circle_is_lost;
    a_landed_change_to_a_deleted_circle_is_lost_in_a_floor_load(false);
    a_landed_change_to_a_circle_left_and_then_deleted_is_lost_in_a_floor_load(true);
}

/// Ben's app migrates before it sends his edit, so the edit and the captured
/// write of the migration land in one slot, which he learns from a floor.
#[tokio::test]
async fn a_captured_migration_write_that_lands_below_a_floor_merges() {
    let (mut scene, ben) = removed_with_unsent(EDIT).await;
    let ben = update_app(&scene.group, ben, new().at(3)).await;
    assert_eq!(waiting(&ben).await.len(), 2);
    scene.raise(Between { ben: Some(3), ana: Some(3) }).await;
    ben.read_forward().await;
    let path = scene.next_slot(&ben).await;
    scene.lose_reply(&ben).await;
    scene.delete(&path).await;
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert!(ben.database().current_claim().await.unwrap().is_none());
    assert_eq!(read(ben.database(), PINS).await, ["BEN"]);
}

/// Ben writes a deed that Ana writes first, so his write is refused: the row is
/// hers. Once his write has landed, his device still shows hers and keeps the
/// lost value.
#[tokio::test]
async fn a_change_that_the_merge_refuses_is_refused_once_it_landed() {
    let group = Group::new();
    group.owned.store(true, std::sync::atomic::Ordering::SeqCst);
    let (ana, ben) = group.admitted().await;
    let circle = ana.invites().create_circle("Gifts".into()).await.unwrap();
    let add = StoreChange::AddCircleMember { circle, member: ben.identity.member() };
    ana.sync.operations().administer(add).await.unwrap();
    ben.sync.pass().await.unwrap();
    let deed = |title| {
        format!("INSERT INTO deeds(id,audience,title) VALUES('{PIN}','{circle}','{title}')")
    };
    edit(&ben, deed("ben")).await;
    edit(&ana, deed("ana")).await;
    ana.sync.pass().await.unwrap();
    ben.read_forward().await;
    ana.sync.keys().remove_circle_member(circle, ben.identity.member()).await.unwrap();
    ben.read_forward().await;
    let deeds = "SELECT title FROM deeds";
    assert_eq!(read(ben.database(), deeds).await, ["ana"]);
    let lost = ben.database().lost_values().await.unwrap();
    assert!(!lost.is_empty());
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), deeds).await, ["ana"]);
    assert_eq!(ben.database().lost_values().await.unwrap(), lost);
}

/// What takes Gifts from Ben after Ana's snapshots and before her floor.
#[derive(Clone, Copy)]
enum Gone {
    Removed,
    Deleted,
}

/// Ben's edit and added row land. After the snapshots that a floor names, and
/// before the floor, Ana removes him or deletes Gifts. His device learns that
/// and that they landed in one load, whose own state still has him in Gifts.
async fn a_change_lands_before_the_circle_goes_within_a_floor(gone: Gone) {
    let (scene, ben) = gifts().await;
    edit(&ben, EDIT).await;
    edit(&ben, ADD).await;
    let path = scene.next_slot(&ben).await;
    scene.lose_reply(&ben).await;
    scene.snapshot().await;
    match gone {
        Gone::Removed => {
            let member = ben.identity.member();
            scene.ana().sync.keys().remove_circle_member(scene.circle, member).await.unwrap();
        }
        Gone::Deleted => {
            let delete = StoreChange::DeleteCircle { circle: scene.circle };
            scene.ana().sync.operations().administer(delete).await.unwrap();
        }
    }
    scene.write_floor(&path).await;
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert!(ben.database().current_claim().await.unwrap().is_none());
    match gone {
        Gone::Removed => {
            assert_eq!(read(ben.database(), PINS).await, ["ben", "added"]);
            assert_eq!(ben.database().lost_values().await.unwrap(), []);
        }
        Gone::Deleted => {
            assert_eq!(read(ben.database(), PINS).await, Vec::<String>::new());
            lost_to_the_deletion(&ben).await;
        }
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_change_lands_before_the_circle_goes_within_a_floor;
    a_change_stays_when_the_member_is_removed_past_the_loads_target(Gone::Removed);
    a_change_is_lost_when_the_circle_is_deleted_past_the_loads_target(Gone::Deleted);
}

/// Ana resets Gifts and deletes it, and Ben, who is still in it, learns both
/// slot by slot or from one floor. Either way the reset judges his unsent edit
/// and added row, which have no lost value: the one that there is, of the row
/// that the reset kept, names the deletion.
async fn a_reset_before_a_deletion_judges_the_unsent_changes(floor: bool) {
    let (mut scene, ben) = gifts().await;
    edit(&ben, EDIT).await;
    edit(&ben, ADD).await;
    let path = scene.next_slot(&ben).await;
    let reset = Audience::Circle(scene.circle);
    scene.ana().sync.operations().reset(reset).await.unwrap();
    if !floor {
        ben.read_forward().await;
    }
    scene.delete_circle().await;
    if floor {
        scene.delete(&path).await;
    }
    ben.sync.pass().await.unwrap();
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(read(ben.database(), PINS).await, Vec::<String>::new());
    let lost = ben.database().lost_values().await.unwrap();
    assert_eq!(lost.len(), 1, "{lost:?}");
    let shown = format!("{lost:?}");
    assert!(shown.contains("DeletedCircle") && shown.contains("FIRST"), "{shown}");
}

coven_foundation::test_cases! {
    tokio::test;
    a_reset_before_a_deletion_judges_the_unsent_changes;
    a_reset_of_a_circle_that_a_floor_shows_deleted_judges_as_usual(true);
    a_reset_of_a_circle_before_its_deletion_judges_the_unsent_changes(false);
}

/// Ben's migration writes a frozen lost value in Gifts, and he dismisses it.
/// His dismissal waits for a raise of Gifts, which Ana makes after she has
/// removed him, so his device never loads Gifts over what its migration wrote.
/// A reload that replays the migration's write leaves the value dismissed.
#[tokio::test]
async fn a_replayed_migration_write_brings_back_no_dismissed_value() {
    let (mut scene, ben) = gifts().await;
    edit(scene.ana(), "UPDATE pins SET color='red'").await;
    edit(&ben, "UPDATE pins SET color='blue'").await;
    scene.ana().sync.pass().await.unwrap();
    ben.sync.pass().await.unwrap();
    scene.ana().sync.pass().await.unwrap();
    let drops = || App::new(Breaking::DropColor).at(3);
    let ana = scene.ana.take().expect("Ana's device");
    let ana = update_app(&scene.group, ana, drops()).await;
    ana.sync.pass().await.unwrap();
    ana.sync.operations().raise_schema(Audience::Store, 3).await.unwrap();
    scene.ana = Some(ana);
    // His app's passes raise what its migration changed. He dismisses the value
    // before a pass, which would raise Gifts.
    let ben = update_app(&scene.group, ben, drops().raising_in_passes()).await;
    let lost = ben.database().lost_values().await.unwrap();
    assert!(!lost.is_empty() && lost.iter().all(|lost| lost.frozen), "{lost:?}");
    ben.database().write(move |sql| sql.dismiss_lost_values(&lost)).await.unwrap();
    scene.remove(&ben).await;
    let circle = Audience::Circle(scene.circle);
    scene.ana().sync.operations().raise_schema(circle, 3).await.unwrap();
    // His device sends as a pass does, without the pass's later step that would
    // snapshot the store past his migration's write. Dropping its capture of
    // Gifts lets the dismissal go.
    {
        let mut session = ben.history.lock().await;
        let sequence = ben.sync.sequence();
        let (mut ring, member) = sequence.read_and_send(&mut session).await.unwrap();
        let retention = ben.sync.retention();
        retention.publish_raises(&mut session, &mut ring, &member).await.unwrap();
        sequence.read_and_send(&mut session).await.unwrap();
    }
    assert!(waiting(&ben).await.is_empty());
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
    ben.sync.sequence().reload_from_snapshot().await.unwrap();
    assert_eq!(ben.database().lost_values().await.unwrap(), []);
}
