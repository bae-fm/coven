//! The ways in which a person's devices and other people come to a store that a
//! computer or a storage service keeps, and how its history cuts them off.

use crate::elsewhere::{installation, Elsewhere};
use crate::photo_rows::{photo, stored};
use crate::photo_storage::read_from_storage;
use coven::*;
use coven_builder::test_support::*;
use std::time::Duration;

/// An invite for Ben from Ana's Mac.
pub(crate) async fn invites_ben(mac: &CovenHandle) -> Invite {
    invite(mac, MemberRole::Member, InviteAccess::Keeper, InviteLifetime::SevenDays).await
}

impl Elsewhere {
    /// Ben's phone, joined with an invite that Ana's Mac made and approved,
    /// where `builder` opens the store.
    pub(crate) async fn joined_with(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
    ) -> Self {
        Self::joined_after(mac, builder, async |_, _| {}).await
    }

    /// The same, where Ana's Mac approves the join once `first` ran.
    pub(crate) async fn joined_after(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
        first: impl AsyncFnOnce(&Coven, &JoinControl),
    ) -> Self {
        let made = invites_ben(mac).await;
        let (app, root) = installation();
        let control = JoinControl::new();
        let (waiting, mut waits) = tokio::sync::watch::channel(false);
        let joining = join_with_invite(
            builder(&app),
            made.shown_code(),
            Some("Ben".into()),
            CIRCLE,
            "Ben’s phone",
            |status| {
                if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                    waiting.send_replace(true);
                }
            },
            &control,
        );
        let (joined, _often) = join_with_response(joining, async {
            waits.wait_for(|waiting| *waiting).await.unwrap();
            first(&app, &control).await;
            let often = control.check_often(Duration::ZERO);
            passed(mac).await;
            approve(mac, &next_join_request(mac).await).await;
            often
        })
        .await;
        let handle = joined.unwrap().expect("the approved join opens");
        Self::syncing(app, root, handle).await
    }

    /// Ana's laptop, paired with the code that her Mac shows, where `builder`
    /// opens the store.
    pub(crate) async fn paired_with(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
    ) -> Self {
        Self::paired_after(mac, builder, async |_, _| {}).await
    }

    /// The same, where Ana's Mac approves the pairing once `first` ran.
    pub(crate) async fn paired_after(
        mac: &CovenHandle,
        builder: impl Fn(&Coven) -> CovenBuilder,
        first: impl AsyncFnOnce(&Coven, &JoinControl),
    ) -> Self {
        let pairing = mac.add_device().await.unwrap();
        let (app, root) = installation();
        let control = JoinControl::new();
        let (waiting, mut waits) = tokio::sync::watch::channel(false);
        let asking = join_with_pairing(
            builder(&app),
            &pairing.qr_code,
            None,
            "Ana’s laptop",
            |status| {
                if matches!(status, BootstrapStatus::WaitingForApproval { .. }) {
                    waiting.send_replace(true);
                }
            },
            &control,
        );
        let (paired, _often) = join_with_response(asking, async {
            waits.wait_for(|waiting| *waiting).await.unwrap();
            first(&app, &control).await;
            let often = control.check_often(Duration::ZERO);
            passed(mac).await;
            let status = mac.add_device_status(pairing.id).await.unwrap();
            let Some(AddDeviceStatus::Waiting { request: Some(request) }) = status else {
                panic!("the pass reads the request: {status:?}");
            };
            mac.approve_add_device(&request).await.unwrap();
            often
        })
        .await;
        let handle = paired.unwrap().expect("the approved pairing opens");
        Self::syncing(app, root, handle).await
    }
}

/// Ana's Mac and `other` each add a photo, and each reads the other's.
pub(crate) async fn assert_syncs_both_ways(mac: &CovenHandle, other: &CovenHandle) {
    let beach = photo(mac, "beach", vec![7; 3000]).await;
    stored(mac, &beach).await;
    wait_for_sent(mac).await;
    passed(other).await;
    assert_eq!(read_from_storage(other, "beach").await, vec![7; 3000]);
    let forest = photo(other, "forest", vec![8; 3000]).await;
    stored(other, &forest).await;
    wait_for_sent(other).await;
    passed(mac).await;
    assert_eq!(read_from_storage(mac, "forest").await, vec![8; 3000]);
}

/// How the store's history cuts Ana's phone, or Ben's, off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CutOff {
    /// Ana removes the phone.
    Device,
    /// Ana removes Ben.
    Member,
    /// A copy of the phone is reset, and its new device takes the phone's
    /// place.
    Replaced,
    /// Ana replaces her keys on the Mac.
    Keys,
}

/// This device's member.
pub(crate) async fn member(handle: &CovenHandle) -> MemberId {
    let members = handle.members().await.unwrap();
    members.into_iter().find(|member| member.is_self).expect("the device's member").id
}

/// The device of `app` opened again, with sync started.
pub(crate) async fn reopened(
    builder: impl Fn(&Coven) -> CovenBuilder,
    app: &Coven,
    store: StoreId,
) -> CovenHandle {
    let handle = builder(app).open(store, |_| ()).await.unwrap();
    handle.start_sync().await.unwrap();
    handle
}

/// Whether `state` says that `cut` stopped the device.
pub(crate) fn says(cut: CutOff, state: &SyncState) -> bool {
    match (cut, state) {
        (CutOff::Device, SyncState::Removed { removal, .. }) => *removal == Removal::Device,
        (CutOff::Member, SyncState::Removed { removal, .. }) => *removal == Removal::Member,
        (CutOff::Replaced, SyncState::NeedsReset { reason, .. }) => {
            matches!(reason, ResetReason::Replaced | ResetReason::DeviceIdInUse)
        }
        (CutOff::Keys, SyncState::NeedsReset { reason, .. }) => {
            matches!(reason, ResetReason::MemberKeysReplaced { .. })
        }
        _ => false,
    }
}

/// The phone is cut off while it is connected, or while it is closed. It
/// hears why from the store's keeper, shows it, and still shows it once that one
/// answers no more. The restore code it had before gives the same answer where the
/// member's place or pair is gone, and restores a device where it isn't.
///
/// `builder` opens the store on a device, and `silent` has the store's keeper
/// answer nobody any more.
pub(crate) async fn hears_why_it_is_cut_off(
    mac: &CovenHandle,
    builder: impl Fn(&Coven) -> CovenBuilder,
    cut: CutOff,
    connected: bool,
    silent: impl AsyncFnOnce(),
) {
    let phone = match cut {
        CutOff::Member => Elsewhere::joined_with(mac, &builder).await,
        _ => Elsewhere::restored_with(mac, &builder).await,
    };
    let Elsewhere { app, mut handle, _root } = phone;
    let store = handle.store_id();
    let code = handle.restore_code().await.unwrap();
    let (device, person) = (handle.device_id(), member(&handle).await);
    let copy = if cut == CutOff::Replaced || !connected {
        handle.close().await.unwrap();
        let copy = app.copy().await.unwrap();
        if connected {
            handle = reopened(&builder, &app, store).await;
            passed(&handle).await;
        }
        Some(copy)
    } else {
        None
    };
    match cut {
        CutOff::Device => {
            let (operation, _) = mac.remove_device(device).await.unwrap();
            landed(mac, operation).await;
        }
        CutOff::Member => {
            let operation = mac.remove_member(&person).await.unwrap();
            landed(mac, operation).await;
        }
        CutOff::Replaced => {
            let (other, _root) = installation();
            other.add_copy(&copy.expect("the phone was copied")).unwrap();
            let reset = builder(&other).reset_device(store, "Ana’s phone", |_| ()).await.unwrap();
            reset.close().await.unwrap();
        }
        CutOff::Keys => drop(mac.replace_member_keys().await.unwrap()),
    }
    if !connected {
        handle = reopened(&builder, &app, store).await;
    }
    let mut status = handle.test_sync_status();
    handle.sync_now();
    let shown = |status: &SyncStatus| says(cut, &status.state);
    coven_foundation::clock::within(status.wait_for(shown)).await.unwrap();

    let (new, _root) = installation();
    let cancel = uncancelled();
    let restored = restore_from_code(builder(&new), &code, None, "Again", |_| {}, &cancel).await;
    match (cut, restored) {
        (CutOff::Device | CutOff::Replaced, Ok(restored)) => restored.close().await.unwrap(),
        (CutOff::Member, Err(BootstrapError::Sync(SyncError::Removed(removal)))) => {
            assert_eq!(removal, Removal::Member);
        }
        (CutOff::Keys, Err(BootstrapError::Sync(SyncError::MemberKeysReplaced { .. }))) => {}
        (_, restored) => panic!("the old code: {:?}", restored.map(drop)),
    }

    silent().await;
    handle.close().await.unwrap();
    let handle = reopened(&builder, &app, store).await;
    handle.retry_now().await.unwrap().await;
    let state = handle.sync_status().await.unwrap().state;
    assert!(says(cut, &state), "{state:?}");
    handle.close().await.unwrap();
}
