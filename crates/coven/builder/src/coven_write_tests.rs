//! Coven's steps in the app's write (§4): a failed step fails the write
//! even when the app's closure goes on, and its error comes back as the
//! step's own.
use crate::tests::Network;
use crate::*;
use coven_format::MemberAccess;
use coven_merge::Slot;
use coven_storage::Storage;
use coven_storage::StorageFailure;
use coven_sync::EntryTarget;
use coven_sync::OperationRejection;

/// How many `parents` rows the device holds.
async fn parents(handle: &CovenHandle) -> i64 {
    handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row("SELECT count(*) FROM parents", [], |r| r.get(0))?)
        })
        .await
        .unwrap()
}

/// Ana's app retries an operation that has already finished, beside a row
/// of its own, and goes on when the retry is refused: the write still fails,
/// and her row is not kept.
#[tokio::test]
async fn a_failed_step_fails_the_write_even_when_the_app_goes_on() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    let result = ana
        .write(|sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES('p','first',1)", [])?;
            let refused = sql.retry_pending_operation(OperationId(-1));
            assert!(matches!(refused, Err(OperationError::NotPending(OperationId(-1)))));
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(CovenError::Database(DbError::StepFailed))), "{result:?}");
    assert_eq!(parents(ana).await, 0);
    network.close().await;
}

/// The refusal a closure passes on with `?` is the step's own error, as the
/// one-call shortcut returns it.
#[tokio::test]
async fn a_steps_refusal_comes_back_as_its_own_error() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    let result: Result<_, CovenError> = ana
        .write(|sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES('p','first',1)", [])?;
            sql.retry_pending_operation(OperationId(-1))?;
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(CovenError::Sync(SyncError::NotPending(OperationId(-1))))));
    assert!(matches!(
        ana.retry_pending_operation(OperationId(-1)).await,
        Err(OperationError::NotPending(OperationId(-1)))
    ));
    assert_eq!(parents(ana).await, 0);
    network.close().await;
}

/// The operation `coven_operations` lists, with its kind and outcome.
async fn listed(
    handle: &CovenHandle,
    operation: OperationId,
) -> Option<(OperationKind, Option<ChangeOutcome>)> {
    handle
        .read(move |sql| {
            Ok::<_, CovenError>(
                sql.query(
                    "SELECT kind,outcome FROM coven_operations WHERE operation=?1",
                    [operation.0],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?
                .pop(),
            )
        })
        .await
        .unwrap()
}

/// Stop the device's sync, so no pass runs until it starts again.
async fn stopped(device: &crate::tests::Device) {
    device.stop_sync().await;
}

/// The name of the circle with this id.
async fn circle_name(handle: &CovenHandle, id: CircleId) -> String {
    let circles = handle.circles().list().await.unwrap();
    circles.into_iter().find(|circle| circle.id == id).expect("the circle is listed").name
}

/// Ana renames Gifts with sync stopped. Her write journals the rename beside
/// her app's row, and `coven_operations` lists it running; once sync runs it
/// lands, and the write that marks her row done acknowledges it (§11.1,
/// §11.4).
#[tokio::test]
async fn an_admin_change_journals_beside_the_apps_row_and_lands_once_sync_runs() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    let gifts = crate::tests::circle(ana, "Gifts").await;
    stopped(&network.devices[0]).await;
    let rename = ana
        .write(move |sql| {
            let rename = sql.rename_circle(gifts, "Presents")?.expect("Gifts has another name");
            sql.execute(
                "INSERT INTO parents(id,label,value) VALUES('rename','running',?1)",
                [rename.0],
            )?;
            Ok::<_, CovenError>(rename)
        })
        .await
        .unwrap();
    assert_eq!(listed(ana, rename).await, Some((OperationKind::RenameCircle, None)));
    assert_eq!(circle_name(ana, gifts).await, "Gifts");
    // It has no outcome to acknowledge yet.
    let running = ana.write(move |sql| Ok(sql.acknowledge_operation(rename)?)).await;
    assert!(
        matches!(running, Err(CovenError::Database(DbError::OperationRunning(found))) if found == rename),
        "{running:?}"
    );
    ana.start_sync().await.unwrap();
    let slot = crate::tests::landed(ana, Some(rename)).await;
    assert_eq!(circle_name(ana, gifts).await, "Presents");
    assert_eq!(
        listed(ana, rename).await,
        Some((OperationKind::RenameCircle, Some(ChangeOutcome::Landed(slot))))
    );
    ana.write(move |sql| {
        sql.acknowledge_operation(rename)?;
        sql.execute("UPDATE parents SET label='done' WHERE id='rename'", [])?;
        Ok::<_, CovenError>(())
    })
    .await
    .unwrap();
    assert_eq!(listed(ana, rename).await, None);
    network.close().await;
}

/// Ben, a member, can't rename the store: the state his device has applied
/// refuses it, so his write fails with the rejection and keeps neither his
/// row nor an operation.
#[tokio::test]
async fn a_change_the_applied_state_refuses_fails_the_write() {
    let network = Network::new(2).await;
    let ben = &network.devices[1].handle;
    let result: Result<_, CovenError> = ben
        .write(|sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES('p','renaming',1)", [])?;
            sql.rename_store("Ben's")?;
            Ok(())
        })
        .await;
    assert!(matches!(
        result,
        Err(CovenError::Sync(SyncError::Rejected(OperationRejection::NotAllowed)))
    ));
    assert_eq!(parents(ben).await, 0);
    let operations: i64 = ben
        .read(|sql| {
            Ok::<_, CovenError>(sql.query_row(
                "SELECT count(*) FROM coven_operations",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(operations, 0);
    network.close().await;
}

/// Ana journals a rename of Gifts while her sync is stopped, and Ben deletes
/// Gifts meanwhile. The pass that catches Ana up rejects the rename, and the
/// rejection is listed, across reopening, until her app acknowledges it
/// (§11.2, §11.4).
#[tokio::test]
async fn a_rejection_met_in_a_pass_stays_listed_until_acknowledged() {
    let mut network = Network::new(2).await;
    let (ana, ben) = (&network.devices[0].handle, &network.devices[1].handle);
    let gifts = crate::tests::circle(ana, "Gifts").await;
    let bens = ben.members().await.unwrap().into_iter().find(|m| m.is_self).unwrap().id;
    crate::tests::landed(ana, ana.circles().add_member(gifts, &bens).await.unwrap()).await;
    network.sync(1).await;
    stopped(&network.devices[0]).await;
    let rename = ana.circles().rename(gifts, "Presents").await.unwrap();
    crate::tests::landed(ben, ben.circles().delete(gifts).await.unwrap()).await;
    let device = network.devices.remove(0);
    device.handle.close().await.unwrap();
    let ana = network.reopen(&device).open(device.store, |_| ()).await.unwrap();
    ana.start_sync().await.unwrap();
    let rejected =
        ChangeOutcome::Rejected(OperationRejection::TargetGone(EntryTarget::Circle(gifts)));
    assert_eq!(crate::tests::outcome::<ChangeOutcome>(&ana, rename).await, rejected);
    ana.close().await.unwrap();
    let ana = network.reopen(&device).open(device.store, |_| ()).await.unwrap();
    let rename = rename.unwrap();
    assert_eq!(listed(&ana, rename).await, Some((OperationKind::RenameCircle, Some(rejected))));
    ana.write(move |sql| Ok::<_, CovenError>(sql.acknowledge_operation(rename)?)).await.unwrap();
    assert_eq!(listed(&ana, rename).await, None);
    ana.close().await.unwrap();
    network.close().await;
}

/// Ana makes Gifts with sync stopped. Her write journals the circle and
/// returns its id, but a row into Gifts must wait: the write checks
/// membership against the slots her device has applied, and Gifts exists
/// once its slot applies (§15.5).
#[tokio::test]
async fn a_new_circle_takes_rows_once_its_slot_applies() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    stopped(&network.devices[0]).await;
    let note = |audience: String| {
        move |sql: CovenWrite<'_>| {
            sql.execute(
                "INSERT INTO circle_notes(id,value,audience) VALUES('00000000-0000-7000-8000-000000000100',1,?1)",
                [audience],
            )?;
            Ok(())
        }
    };
    let (gifts, created) = ana.circles().create("Gifts").await.unwrap();
    assert_eq!(listed(ana, created).await, Some((OperationKind::CreateCircle, None)));
    let early = ana.write(note(gifts.to_string())).await;
    assert!(
        matches!(early, Err(CovenError::Database(DbError::NotInCircle(circle))) if circle == gifts),
        "{early:?}"
    );
    ana.start_sync().await.unwrap();
    let made: FreshChangeOutcome = crate::tests::outcome(ana, Some(created)).await;
    assert!(matches!(made, FreshChangeOutcome::Landed(_)), "{made:?}");
    ana.write(note(gifts.to_string())).await.unwrap();
    assert!(ana.circles().list().await.unwrap().iter().any(|circle| circle.id == gifts));
    // A name that isn't one journals nothing.
    let unnamed = ana.circles().create("").await;
    assert!(matches!(unnamed, Err(SyncError::Format(_))), "{unnamed:?}");
    network.close().await;
}

/// Ana makes two invites with sync stopped, in a write beside a row of her
/// app's: both are listed at once, without codes, which a pass fixes once
/// storage is connected. She cancels one in a write of its own, and it
/// leaves her list. Once the other's lifetime has ended, cancelling it fails
/// her write, which keeps neither her row nor the cancel; coven writes that
/// invite's expiry itself (§13.2).
#[tokio::test]
async fn invites_are_made_and_ended_in_the_apps_writes_with_sync_stopped() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    stopped(&network.devices[0]).await;
    let invite = |key: &str| {
        (
            MemberRole::Member,
            InviteAccess::S3AccessKey {
                access_key_id: key.into(),
                secret_access_key: SecretText::new("secret".into()),
            },
            crate::InviteLifetime::SevenDays,
        )
    };
    let (first, second) = (invite("first"), invite("second"));
    let made = ana
        .write(move |sql| {
            let first = sql.create_invite(first.0, first.1, first.2, "Ana".into())?;
            let second = sql.create_invite(second.0, second.1, second.2, "Ana".into())?;
            sql.execute("INSERT INTO parents(id,label,value) VALUES('invite','made',1)", [])?;
            Ok::<_, CovenError>((first, second))
        })
        .await
        .unwrap();
    let ((first, _, _), (second, _, second_operation)) = made;
    let mut invites = ana.test_invites();
    let listed = invites.next().await;
    assert_eq!(listed.iter().map(|invite| invite.id).collect::<Vec<_>>(), [first, second]);
    assert!(listed.iter().all(|invite| invite.stage == InviteStage::Granting));
    assert_eq!(listed[1].operation, second_operation);
    assert_eq!(parents(ana).await, 1);
    ana.write(move |sql| {
        sql.cancel_invite(&first)?;
        sql.execute("UPDATE parents SET label='cancelled' WHERE id='invite'", [])?;
        Ok::<_, CovenError>(())
    })
    .await
    .unwrap();
    assert_eq!(invites.next().await, listed[1..]);
    network.clock.set(listed[1].expires_at);
    let result: Result<_, CovenError> = ana
        .write(move |sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES('late','too late',2)", [])?;
            sql.cancel_invite(&second)?;
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(CovenError::Sync(SyncError::InvitationChanged))), "{result:?}");
    assert_eq!(parents(ana).await, 1);
    assert!(invites.next().await.is_empty());
    network.close().await;
}

/// Resetting a circle first catches up with the sequence, which needs
/// storage: with storage unreachable the reset fails and journals nothing
/// (§2.1, §11.1).
#[tokio::test]
async fn an_operation_that_catches_up_first_fails_without_storage_and_journals_nothing() {
    let network = Network::new(1).await;
    let device = &network.devices[0];
    let gifts = crate::tests::circle(&device.handle, "Gifts").await;
    let before = operations(&device.handle).await;

    device.storage.set_online(false);
    device.app.lose_network();
    let reset = device.handle.circles().reset(gifts).await;
    assert!(
        matches!(&reset, Err(SyncError::Storage(error)) if error.failure() == StorageFailure::Network),
        "{reset:?}"
    );
    assert_eq!(operations(&device.handle).await, before);
    network.close().await;
}

/// The ids of the operations `coven_operations` lists.
async fn operations(handle: &CovenHandle) -> Vec<i64> {
    handle
        .read(|sql| {
            Ok::<_, CovenError>(sql.query(
                "SELECT operation FROM coven_operations ORDER BY operation",
                [],
                |r| r.get(0),
            )?)
        })
        .await
        .unwrap()
}

/// Ana, with no console at hand, gives Dan the S3 key her phone uses. The
/// invite reads it from her phone's custody, so her app never handles its
/// secret: her list names the key, and the code carries it (§14.3).
#[tokio::test]
async fn an_invite_carries_the_s3_key_this_device_holds() {
    let network = Network::new(1).await;
    let ana = &network.devices[0].handle;
    let invite = crate::tests::invite(
        ana,
        MemberRole::Member,
        InviteAccess::HeldS3AccessKey,
        crate::InviteLifetime::SevenDays,
    )
    .await;
    assert_eq!(invite.access, MemberAccess::S3AccessKey { access_key_id: "owner-key".into() });
    let code = coven_sync::read_invite_code(invite.shown_code()).unwrap();
    let coven_storage::InviteStorage::S3 { credentials, .. } =
        coven_storage::InviteStorage::decode(code.storage.as_bytes()).unwrap()
    else {
        panic!("an S3 invite carries a key");
    };
    assert_eq!(
        (credentials.access_key_id.as_str(), credentials.secret_access_key.as_str()),
        ("owner-key", "secret")
    );
    network.close().await;
}

/// Ana removes Ben's phone from the store. The phone keeps its copy and keeps
/// writing to it, as any device does: a write of a row the store reads and a
/// note in his circle commits after the removal applies, beside the row and
/// note it sent before and the write still queued when the removal applied.
/// Neither unsent write leaves the phone: its sync has stopped, its state
/// counts both unsent, and Ana's device reads only what it sent before
/// (§6.3, §14.1, §19.1).
#[tokio::test]
async fn a_removed_device_keeps_writing_to_its_own_copy() {
    let network = Network::new(2).await;
    let (ana, ben) = (&network.devices[0].handle, &network.devices[1].handle);
    let circle = ben
        .circles()
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|circle| circle.name == crate::tests::CIRCLE)
        .unwrap()
        .id;
    let write = |id: &'static str| {
        let audience = circle.to_string();
        move |sql: CovenWrite<'_>| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES(?1,?1,1)", [id])?;
            sql.execute(
                "INSERT INTO circle_notes(id,value,audience) VALUES(?1,1,?2)",
                [format!("00000000-0000-7000-8000-00000000{id:0>4}"), audience],
            )?;
            Ok::<_, CovenError>(())
        }
    };
    ben.write(write("1")).await.unwrap();
    network.sync(1).await;
    network.devices[1].stop_sync().await;
    ben.write(write("2")).await.unwrap();
    let (removal, _) = ana.remove_device(ben.device_id()).await.unwrap();
    crate::tests::landed(ana, removal).await;
    let mut status = ben.test_sync_status();
    ben.start_sync().await.unwrap();
    ben.sync_now();
    status.wait_for(|status| matches!(status.state, SyncState::Removed { .. })).await;

    ben.write(write("3")).await.unwrap();
    let ids =
        |rows: Vec<(String, String, i64)>| rows.into_iter().map(|row| row.0).collect::<Vec<_>>();
    let (parents, _, notes) = network.rows(1).await;
    assert_eq!(ids(parents), ["1", "2", "3"]);
    assert_eq!(
        notes.into_iter().map(|note| note.0).collect::<Vec<_>>(),
        [
            "00000000-0000-7000-8000-000000000001",
            "00000000-0000-7000-8000-000000000002",
            "00000000-0000-7000-8000-000000000003"
        ]
    );
    assert_eq!(
        ben.sync_status().await.unwrap().state,
        SyncState::Removed { removal: Removal::Device, unsent: UnsentWork { writes: 2, files: 0 } }
    );
    network.sync(0).await;
    assert_eq!(ids(network.rows(0).await.0), ["1"]);
    network.close().await;
}

/// Ana removes Ben from the store. Every other device deletes the circle he
/// alone was in, with its notes, but his phone keeps it: the circle, Ben in
/// it, the note he sent, the note still queued when the removal applied, and
/// a note he writes after it. The new write never leaves the phone, and Ana's
/// device holds only the store row Ben sent (§14.1, §15.8).
#[tokio::test]
async fn a_removed_members_own_device_keeps_their_circle_and_writes_into_it() {
    let network = Network::new(2).await;
    let (ana, ben) = (&network.devices[0].handle, &network.devices[1].handle);
    let circle = ben
        .circles()
        .list()
        .await
        .unwrap()
        .into_iter()
        .find(|circle| circle.name == crate::tests::CIRCLE)
        .unwrap()
        .id;
    let member = ben.members().await.unwrap().into_iter().find(|member| member.is_self).unwrap().id;
    let note = |id: &str| format!("00000000-0000-7000-8000-00000000{id:0>4}");
    let write = |id: &'static str| {
        let audience = circle.to_string();
        move |sql: CovenWrite<'_>| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES(?1,?1,1)", [id])?;
            sql.execute(
                "INSERT INTO circle_notes(id,value,audience) VALUES(?1,1,?2)",
                [format!("00000000-0000-7000-8000-00000000{id:0>4}"), audience],
            )?;
            Ok::<_, CovenError>(())
        }
    };
    ben.write(write("1")).await.unwrap();
    network.sync(1).await;
    network.devices[1].stop_sync().await;
    ben.write(write("2")).await.unwrap();
    let removal = ana.remove_member(&member).await.unwrap();
    crate::tests::landed(ana, removal).await;
    let mut status = ben.test_sync_status();
    ben.start_sync().await.unwrap();
    ben.sync_now();
    status.wait_for(|status| matches!(status.state, SyncState::Removed { .. })).await;

    ben.write(write("3")).await.unwrap();
    let ids =
        |rows: Vec<(String, String, i64)>| rows.into_iter().map(|row| row.0).collect::<Vec<_>>();
    let (parents, _, notes) = network.rows(1).await;
    assert_eq!(ids(parents), ["1", "2", "3"]);
    assert_eq!(
        notes.into_iter().map(|note| note.0).collect::<Vec<_>>(),
        [note("1"), note("2"), note("3")]
    );
    let kept = ben.store_state().await;
    assert!(kept.members[&member].removed);
    assert!(kept.circles[&circle].members.contains(&member));
    assert!(!kept.circle_deletions.contains_key(&circle));
    assert_eq!(
        ben.sync_status().await.unwrap().state,
        SyncState::Removed { removal: Removal::Member, unsent: UnsentWork { writes: 2, files: 0 } }
    );
    network.sync(0).await;
    let history = ana.store_state().await;
    assert!(history.circle_deletions.contains_key(&circle));
    assert!(history.circles[&circle].members.is_empty());
    assert_eq!(ids(network.rows(0).await.0), ["1"]);
    network.close().await;
}

/// Ben's write of the store row `id` and of the note `id` in `circle`.
fn row_and_note(
    circle: CircleId,
    id: &'static str,
) -> impl FnOnce(CovenWrite<'_>) -> Result<(), CovenError> + Send + 'static {
    move |sql| {
        sql.execute("INSERT INTO parents(id,label,value) VALUES(?1,?1,1)", [id])?;
        sql.execute(
            "INSERT INTO circle_notes(id,value,audience) VALUES(?1,1,?2)",
            [note(id), circle.to_string()],
        )?;
        Ok(())
    }
}

/// The id of note `id`.
fn note(id: &str) -> String {
    format!("00000000-0000-7000-8000-00000000{id:0>4}")
}

/// Ana's device writes past `removal`, Ben's removal or his member's, which
/// landed at that slot: its large row makes it snapshot what it reads, and
/// once the snapshots of every audience have passed grace, retention has
/// deleted the removal's slot (§16.2, §16.6).
async fn retain_past(network: &Network, removal: Slot) {
    let large = "x".repeat(1024 * 1024 + 1);
    network.devices[0]
        .handle
        .write(move |sql| {
            sql.execute("INSERT INTO parents(id,label,value) VALUES('after',?1,9)", [large])?;
            Ok::<_, CovenError>(())
        })
        .await
        .unwrap();
    network.sync(0).await;
    for _ in 0..2 {
        network.move_clock(std::time::Duration::from_secs(31 * 24 * 3600));
        network.sync(0).await;
        network.sync(0).await;
    }
    let device = &network.devices[0];
    let path = coven_storage::ObjectPath::slot(device.store, removal.into());
    assert!(device.storage.status(&path).await.unwrap().is_none());
}

/// Ana removes Ben's phone, or Ben, while the phone is offline, and writes
/// on, and retention deletes the removal's slot before the phone syncs
/// again. Then the phone writes once more, and a pass of it ends as
/// `ended` says. The phone holds its rows and none of Ana's later rows.
/// Returns the network, Ben's member and Gifts, in which he writes his
/// notes.
async fn removed_offline_until_retention(
    removal: Removal,
    ended: impl Fn(&SyncState) -> bool,
) -> (Network, MemberId, CircleId) {
    let network = Network::new(2).await;
    let (ana, ben) = (&network.devices[0].handle, &network.devices[1].handle);
    let member = ben.members().await.unwrap().into_iter().find(|member| member.is_self).unwrap().id;
    // Ana is in Gifts too: her device snapshots it, so retention can delete
    // its slots. Nobody snapshots a circle only Ben reads, so retention
    // never deletes slots that hold its parts.
    let gifts = crate::tests::circle(ana, "Gifts").await;
    crate::tests::landed(ana, ana.circles().add_member(gifts, &member).await.unwrap()).await;
    network.sync(1).await;
    ben.write(row_and_note(gifts, "1")).await.unwrap();
    network.sync(1).await;
    network.devices[1].stop_sync().await;
    ben.write(row_and_note(gifts, "2")).await.unwrap();
    let journaled = match removal {
        Removal::Device => ana.remove_device(ben.device_id()).await.unwrap().0,
        _ => ana.remove_member(&member).await.unwrap(),
    };
    let slot = crate::tests::landed(ana, journaled).await;
    retain_past(&network, slot).await;
    let mut status = ben.test_sync_status();
    ben.start_sync().await.unwrap();
    ben.sync_now();
    status.wait_for(|status| ended(&status.state)).await;

    ben.write(row_and_note(gifts, "3")).await.unwrap();
    assert_rows(&network).await;
    (network, member, gifts)
}

/// Ben's phone holds the rows and notes it wrote, and none of Ana's.
async fn assert_rows(network: &Network) {
    let ids =
        |rows: Vec<(String, String, i64)>| rows.into_iter().map(|row| row.0).collect::<Vec<_>>();
    let (parents, _, notes) = network.rows(1).await;
    assert_eq!(ids(parents), ["1", "2", "3"]);
    let notes: Vec<_> = notes.into_iter().map(|note| note.0).collect();
    assert_eq!(notes, ["1", "2", "3"].map(note));
}

/// Ana removes Ben's phone while it is offline, and retention deletes the
/// removal's slot before the phone syncs again. The phone reloads from the
/// floor, stops at its removal and keeps its copy, as reading the removal's
/// slot leaves it: its rows, its queued write and the device's removal,
/// none of Ana's later rows, and it keeps writing. Reopened, it stays as it
/// is (§14.1, §16.5).
#[tokio::test]
async fn a_removed_device_offline_until_retention_keeps_its_copy() {
    let (mut network, ..) = removed_offline_until_retention(Removal::Device, |state| {
        matches!(state, SyncState::Removed { .. })
    })
    .await;
    let removed =
        SyncState::Removed { removal: Removal::Device, unsent: UnsentWork { writes: 2, files: 0 } };
    assert_eq!(network.devices[1].handle.sync_status().await.unwrap().state, removed);
    let device = &network.devices[1];
    assert!(!device.handle.store_state().await.devices[&device.handle.device_id()].active());
    device.handle.close().await.unwrap();
    let handle = network.reopen(device).open(device.store, |_| ()).await.unwrap();
    handle.start_sync().await.unwrap();
    handle.sync_now();
    handle.test_sync_status().wait_for(|status| status.state == removed).await;
    network.devices[1].handle = handle;
    assert_rows(&network).await;
    network.close().await;
}

/// Ana removes Ben while his phone is offline, and retention deletes the
/// removal's slot before the phone syncs again. Ana's device replaced every
/// key Ben held, so the phone can't open the floor's snapshots, and it
/// installs nothing: it keeps its rows and its circles as they were, Ben in
/// Gifts and in the circle he alone was in, and keeps writing (§14.1,
/// §15.8).
#[tokio::test]
async fn a_removed_members_device_offline_until_retention_keeps_their_circles() {
    let (network, member, gifts) = removed_offline_until_retention(Removal::Member, |state| {
        matches!(state, SyncState::Failed(_))
    })
    .await;
    let kept = network.devices[1].handle.store_state().await;
    let own = kept.circles.iter().find(|(_, circle)| circle.name == crate::tests::CIRCLE);
    let (own, record) = own.unwrap();
    assert!(record.members.contains(&member));
    assert!(kept.circles[&gifts].members.contains(&member));
    assert!(kept.circle_deletions.is_empty());
    let history = network.devices[0].handle.store_state().await;
    assert!(history.circle_deletions.contains_key(own));
    assert!(!history.circles[&gifts].members.contains(&member));
    network.close().await;
}
