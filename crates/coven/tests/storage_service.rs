//! A store that a storage service keeps (§20.11), on the service's own rules
//! in memory: setting it up, the ways into it, being cut off, and a library
//! that is full, closed, or over its downloads.
#![cfg(feature = "test-utils")]
use coven::*;
use coven_builder::test_support::*;
use coven_foundation::clock::{within, FixedClock};
use coven_foundation::id_source::UuidIds;
use coven_storage::test_utils::StorageServiceFake;
use coven_storage::{PermitRefusal, StorageFailure, StorageFull, StorageLimit};
use std::sync::Arc;

#[path = "support/photo_rows.rs"]
mod photo_rows;

#[path = "support/photo_storage.rs"]
mod photo_storage;
use photo_storage::read_from_storage;

#[path = "support/elsewhere.rs"]
mod elsewhere;
use elsewhere::{installation, Elsewhere};

#[path = "support/ways_in.rs"]
mod ways_in;
use ways_in::{assert_syncs_both_ways, hears_why_it_is_cut_off, invites_ben, member, says, CutOff};

#[path = "storage_service/amounts.rs"]
mod amounts;

const GB: u64 = 1_000_000_000;

/// A day that no test reaches, as its Unix second.
const FAR: u64 = 4_000_000_000;

/// Ana's Mac, whose Household store a storage service keeps.
struct Home {
    service: StorageServiceFake,
    app: Coven,
    mac: CovenHandle,
    _root: tempfile::TempDir,
}

/// What opens the store on a device.
fn builder(app: &Coven) -> CovenBuilder {
    photo_storage::builder(app)
}

/// A storage service that begins at the real time. No time passes for it, so
/// what it limits by time doesn't depend on how fast a test runs.
async fn service() -> StorageServiceFake {
    let clock = FixedClock::new(std::time::SystemTime::now());
    StorageServiceFake::start(Arc::new(clock), Arc::new(UuidIds)).await
}

/// A storage service, and a store on Ana's Mac with no storage yet.
async fn unkept(builder: impl Fn(&Coven) -> CovenBuilder) -> Home {
    let service = service().await;
    let (app, root) = installation();
    let store = closed_store(&app).await.id();
    let mac = builder(&app).open(store, |_| ()).await.unwrap();
    Home { service, app, mac, _root: root }
}

impl Home {
    /// Have the service keep the store, with `amount` bytes of storage.
    async fn set_up(&self, amount: u64) -> Result<StorageSetup, StorageSetupError> {
        let permit = self.service.permit(self.mac.store_id(), 1, amount, FAR);
        self.mac.setup_storage_service(self.service.address().clone(), permit, |_| {}).await
    }

    /// The store, kept by the service with `amount` bytes of storage and
    /// syncing.
    async fn keeping(amount: u64) -> Self {
        let home = unkept(builder).await;
        home.set_up(amount).await.unwrap();
        home
    }

    /// Close the store, and end the service.
    async fn close(self) {
        self.mac.close().await.unwrap();
        self.service.stop().await;
    }
}

/// Ana's Mac has a service keep Household. It opens again with the access pair
/// it kept, and a handle that only reads hears a photo from the service.
#[tokio::test]
async fn a_store_kept_by_a_service_syncs_and_reopens() {
    let home = Home::keeping(GB).await;
    assert_eq!(keeping_device(&home.mac).await, None);
    let beach = photo_rows::photo(&home.mac, "beach", vec![7; 100_000]).await;
    photo_rows::stored(&home.mac, &beach).await;
    wait_for_sent(&home.mac).await;
    let used = home.mac.storage_amount().await.unwrap();
    assert_eq!((used.amount, used.ends_at), (GB, FAR));
    assert!(used.used > 100_000, "{used:?}");
    let Home { service, app, mac, _root } = home;
    let (store, location) = (mac.store_id(), mac.storage_config().await.unwrap());
    assert_eq!(
        location,
        Some(StorageConfig::StorageService { address: service.address().clone() })
    );
    mac.close().await.unwrap();

    let mac = builder(&app).open(store, |_| ()).await.unwrap();
    mac.start_sync().await.unwrap();
    passed(&mac).await;
    mac.evict_file(beach.id()).await.unwrap();
    let reader = builder(&app).open_read_only(store).await.unwrap();
    let file = mac.file_ref(beach.id()).await.unwrap();
    let lease = FileLease::for_test().await;
    assert_eq!(reader.read_file(&file, &lease).await.unwrap(), vec![7; 100_000]);
    reader.close().await.unwrap();
    Home { service, app, mac, _root }.close().await;
}

/// A permit that the service takes for no library of Ana's store.
enum Wrong {
    /// It is for another store.
    AnotherLibrary,
    /// Somebody else signed it.
    NotSigned,
}

/// The service makes no library without a permit that its owner signed for the
/// store. The setup is undone, and the store is set up with the right one.
async fn a_setup_with_a_wrong_permit_is_undone(wrong: Wrong) {
    let home = unkept(builder).await;
    let store = home.mac.store_id();
    let (permit, refusal) = match wrong {
        Wrong::AnotherLibrary => {
            let another = StoreId(uuid::Uuid::from_u128(9));
            (home.service.permit(another, 1, GB, FAR), PermitRefusal::AnotherLibrary)
        }
        Wrong::NotSigned => {
            let forger = service().await;
            let forged = forger.permit(store, 1, GB, FAR);
            forger.stop().await;
            (forged, PermitRefusal::NotSigned)
        }
    };
    let address = home.service.address().clone();
    let refused = home.mac.setup_storage_service(address, permit, |_| {}).await;
    let Err(StorageSetupError::Storage(error)) = refused else {
        panic!("the service refuses the permit: {refused:?}");
    };
    assert_eq!(error.failure(), StorageFailure::PermitRefused(refusal));
    assert_eq!(home.mac.storage_config().await.unwrap(), None);
    home.set_up(GB).await.unwrap();
    home.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_setup_with_a_wrong_permit_is_undone;
    a_setup_with_another_librarys_permit_is_undone(Wrong::AnotherLibrary);
    a_setup_with_a_forged_permit_is_undone(Wrong::NotSigned);
}

#[tokio::test]
async fn a_store_with_storage_is_not_set_up_again() {
    let home = Home::keeping(GB).await;
    let again = home.set_up(GB).await;
    assert!(matches!(again, Err(StorageSetupError::LocationChangeUnsupported)), "{again:?}");
    home.close().await;
}

/// A way into the store.
#[derive(Clone, Copy, Debug)]
enum Way {
    /// The restore code alone, which Ana wrote down.
    Restores,
    /// Ben's invite.
    Joins,
    /// A code that the Mac shows to Ana's laptop.
    Pairs,
}

impl Way {
    async fn into(self, mac: &CovenHandle) -> Elsewhere {
        match self {
            Self::Restores => Elsewhere::restored_with(mac, builder).await,
            Self::Joins => Elsewhere::joined_with(mac, builder).await,
            Self::Pairs => Elsewhere::paired_with(mac, builder).await,
        }
    }
}

/// Both devices read what the other adds.
async fn a_device_syncs_through_the_service(way: Way) {
    let home = Home::keeping(GB).await;
    let other = way.into(&home.mac).await;
    assert_syncs_both_ways(&home.mac, &other.handle).await;
    other.close().await;
    home.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_device_syncs_through_the_service;
    a_restored_device_syncs_through_the_service(Way::Restores);
    an_invited_person_syncs_through_the_service(Way::Joins);
    a_paired_device_syncs_through_the_service(Way::Pairs);
}

/// Each of Ana's devices is gone. Her code alone gets her back in, and the
/// files she stored are there.
#[tokio::test]
async fn the_restore_code_alone_brings_the_store_back() {
    let home = Home::keeping(GB).await;
    let beach = photo_rows::photo(&home.mac, "beach", vec![7; 100_000]).await;
    photo_rows::stored(&home.mac, &beach).await;
    wait_for_sent(&home.mac).await;
    let code = home.mac.restore_code().await.unwrap();
    let Home { service, app, mac, _root } = home;
    mac.close().await.unwrap();
    drop((app, _root));
    let (app, _root) = installation();
    let (opened, cancel) = (builder(&app), uncancelled());
    let handle =
        restore_from_code(opened, &code, None, "Ana’s new Mac", |_| {}, &cancel).await.unwrap();
    let restored = Elsewhere::syncing(app, _root, handle).await;
    assert_eq!(read_from_storage(&restored.handle, "beach").await, vec![7; 100_000]);
    restored.close().await;
    service.stop().await;
}

/// Ana cancels Ben's invite. His code gets him nothing from the service.
#[tokio::test]
async fn a_cancelled_invite_lets_nobody_in() {
    let home = Home::keeping(GB).await;
    let made = invites_ben(&home.mac).await;
    home.mac.cancel_invite(&made.id).await.unwrap();
    home.mac.sync_now();
    home.mac.test_invites().wait_for(|invites| invites.is_empty()).await;
    let ((app, _root), control) = (installation(), JoinControl::new());
    let (code, name) = (made.shown_code(), Some("Ben".into()));
    let ended =
        join_with_invite(builder(&app), code, name, CIRCLE, "Ben’s phone", |_| {}, &control).await;
    assert!(matches!(ended, Ok(None)), "{:?}", ended.map(drop));
    home.close().await;
}

/// The device is cut off while it is connected, or while it is closed, and the
/// service can't be reached any more once the device heard why.
async fn a_cut_off_device_hears_why(cut: CutOff, connected: bool) {
    let home = Home::keeping(GB).await;
    let silent = async || home.service.set_online(false);
    hears_why_it_is_cut_off(&home.mac, builder, cut, connected, silent).await;
    home.close().await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_cut_off_device_hears_why;
    a_connected_device_that_is_removed_hears_why(CutOff::Device, true);
    a_closed_device_that_is_removed_hears_why(CutOff::Device, false);
    a_connected_device_whose_member_is_removed_hears_why(CutOff::Member, true);
    a_closed_device_whose_member_is_removed_hears_why(CutOff::Member, false);
    a_connected_device_that_a_reset_replaced_hears_why(CutOff::Replaced, true);
    a_closed_device_that_a_reset_replaced_hears_why(CutOff::Replaced, false);
    a_connected_device_whose_members_keys_changed_hears_why(CutOff::Keys, true);
    a_closed_device_whose_members_keys_changed_hears_why(CutOff::Keys, false);
}

/// Ana makes Ben an admin. The service then lets him remove her laptop, which
/// hears it.
#[tokio::test]
async fn a_new_admin_removes_another_members_device() {
    let home = Home::keeping(GB).await;
    let ben = Way::Joins.into(&home.mac).await;
    let laptop = Way::Pairs.into(&home.mac).await;
    let person = member(&ben.handle).await;
    let promoted = home.mac.set_member_role(&person, MemberRole::Admin).await.unwrap();
    landed(&home.mac, promoted).await;
    passed(&ben.handle).await;
    let (removal, _) = ben.handle.remove_device(laptop.handle.device_id()).await.unwrap();
    landed(&ben.handle, removal).await;
    let mut status = laptop.handle.test_sync_status();
    laptop.handle.sync_now();
    within(status.wait_for(|status| says(CutOff::Device, &status.state))).await.unwrap();
    laptop.close().await;
    ben.close().await;
    home.close().await;
}

/// Ana removes her laptop while the service can't be reached: the removal stays
/// among the operations until the service has it, and then the laptop hears it.
#[tokio::test]
async fn a_removal_waits_until_the_service_has_it() {
    let home = Home::keeping(GB).await;
    let laptop = Way::Pairs.into(&home.mac).await;
    home.service.set_online(false);
    let (removal, _) = home.mac.remove_device(laptop.handle.device_id()).await.unwrap();
    let removal = removal.expect("the write journaled the removal");
    let waits = async || {
        home.mac
            .read(move |sql| {
                Ok::<_, CovenError>(sql.query_row(
                    "SELECT count(*) FROM coven_operations WHERE operation=?1 AND outcome IS NULL",
                    [removal.0],
                    |row| row.get::<_, i64>(0),
                )?)
            })
            .await
            .unwrap()
    };
    drop(home.mac.retry_now().await.unwrap().await);
    assert_eq!(waits().await, 1);
    home.service.set_online(true);
    passed(&home.mac).await;
    landed(&home.mac, Some(removal)).await;
    assert_eq!(waits().await, 0);
    let mut status = laptop.handle.test_sync_status();
    laptop.handle.sync_now();
    within(status.wait_for(|status| says(CutOff::Device, &status.state))).await.unwrap();
    laptop.close().await;
    home.close().await;
}
