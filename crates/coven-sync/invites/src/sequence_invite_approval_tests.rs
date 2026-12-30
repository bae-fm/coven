use crate::invites_facet::sequence_invites::InviteWork;
use crate::test_support::*;
use crate::*;
use coven_database::operation_kind;
use coven_database::DbError;
use coven_format::{admin::MemberRole, MemberAccess};
use coven_merge::Audience;
use coven_storage::{ObjectPath, Storage};
use coven_sync_base::test_support::access;
use coven_sync_base::*;
use coven_sync_sequence::test_support::{insert, pin, pins, rows};

/// Ana approves Carol's checked request. One admission admits Carol with the
/// request's pair, carries her copies and registers her phone, which writes
/// without registering itself (§13.2).
#[tokio::test]
async fn an_approved_request_admits_its_pair_and_registers_its_device() {
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    insert(&ana.database, "a", "before the invite").await;
    ana.invites.pass().await.unwrap();
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Waiting
    );
    ana.invites.pass().await.unwrap();
    let checked = requests(&ana).await;
    assert_eq!(checked.len(), 1);
    assert_eq!(checked[0].member, invite.member);
    assert_eq!(checked[0].device_name, "Carol's phone");
    assert_eq!(checked[0].provider_account_email.as_deref(), Some("carol@example.org"));
    // Ana's number names the keys Carol's phone made for its request.
    assert_eq!(
        checked[0].confirmation,
        coven_crypto::ConfirmationNumber::of(
            invite.id,
            &carol.request.identity().keys().public_keys()
        )
    );
    let count = ana.storage.request_count();
    ana.invites.pass().await.unwrap();
    assert_eq!(ana.storage.request_count() - count, 2, "a checked request waits without reads");
    ana.invites.approve_join_request(&checked[0]).await.unwrap();
    assert!(no_request(&group.storage, &request_path(&invite)).await);
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Admitted
    );
    // The admission registered Carol's phone: it applies it and writes.
    carol.device.invites.pass().await.unwrap();
    let state = carol.device.database.store_state().await.unwrap();
    assert_eq!(state.devices[&carol.device.device].member, invite.member);
    assert_eq!(rows(&carol.device.database).await, rows(&ana.database).await);
    insert(&carol.device.database, "c", "from Carol").await;
    carol.device.invites.pass().await.unwrap();
    ana.invites.pass().await.unwrap();
    assert_eq!(rows(&ana.database).await.len(), 2);
    assert!(requests(&ana).await.is_empty());
    assert!(
        ana.database.provider_access("carol@example.org".into()).await.unwrap().unwrap().intended
    );
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// The admission makes the circle the request carries, with Carol its only
/// member, and its prefix carries the request's copy of the circle's key byte
/// for byte. Ana's device never holds that key; Carol's opens it from the
/// admission and holds it once her admission applies (§13.2).
#[tokio::test]
async fn the_admission_makes_the_requests_circle_and_carries_its_copy() {
    use coven_format::sealed_slot::{BoundedSlot, SlotKind};
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let checked = requests(&ana).await;
    ana.invites.approve_join_request(&checked[0]).await.unwrap();
    let asked = carol.request.circle().clone();
    assert_eq!(asked.circle.name, "Circle");
    // Exactly one slot is an admission, and its own box is the request's.
    let mut own = Vec::new();
    for number in 1..=ana.database.applied_slot().await.unwrap() {
        let path = ObjectPath::slot(group.store, number.try_into().unwrap());
        let bytes = group.storage.read(&path).await.unwrap();
        if let SlotKind::Admission { own: Some(found), .. } =
            BoundedSlot::decode(&bytes).unwrap().prefix.kind
        {
            own.push(found);
        }
    }
    assert_eq!(own, std::slice::from_ref(&asked.copy));
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Admitted
    );
    carol.device.invites.pass().await.unwrap();
    for device in [&ana.invites, &carol.device.invites] {
        let state = device.database.store_state().await.unwrap();
        let circle = &state.circles[&asked.circle.circle];
        assert_eq!(circle.members, [invite.member].into());
        assert_eq!((circle.name.as_str(), circle.base), ("Circle", 0));
    }
    // The key is Carol's alone: opened from the admission's own box.
    let held = |device: &InvitesDevice| {
        device.keys.read().unwrap().unwrap().circle_key_ids(asked.circle.circle).count()
    };
    assert_eq!(held(&ana), 0);
    assert_eq!(held(&carol.device), 1);
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Once Ana's approval has begun, its admission may already be on its way:
/// approving, declining and cancelling all fail with `InvitationChanged`,
/// and the approval finishes on retry (§13.2).
#[tokio::test]
async fn an_approval_under_way_refuses_the_apps_decisions() {
    use coven_storage::test_utils::Faults;
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let request = requests(&ana).await.remove(0);
    approve(&ana, &request).await;
    let next = ana.database.applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(group.store, next.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    ana.invites.pass().await.unwrap();
    let open = listed(&ana).await;
    assert_eq!(open.len(), 1);
    assert!(matches!(open[0].stage, InviteStage::Approving { .. }), "{:?}", open[0].stage);
    for result in [
        ana.invites.approve_join_request(&request).await,
        ana.invites.decline_join_request(&request).await,
        ana.invites.cancel_invite(invite.id).await,
    ] {
        assert!(matches!(result, Err(SyncError::InvitationChanged)), "{result:?}");
    }
    ana.storage.set_faults(Faults::none()).await;
    let operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "invite")
        .unwrap()
        .id;
    ana.invites.retry_pending_operation(operation).await.unwrap();
    assert!(listed(&ana).await.is_empty());
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Admitted
    );
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// What goes wrong once the create of the admission's slot is under way.
enum AfterClaim {
    /// The slot lands, and reading the floor to settle it fails.
    FloorUnread,
    /// Bytes no device can open take the slot first.
    SlotUnreadable,
    /// The slot lands and settles, and applying it fails.
    ApplyFails,
}

/// Ana's approval claims the admission's slot, and reading or applying that
/// slot fails. The pass fails, since the slot it claimed is taken and has not
/// applied, and the invite keeps no record of it: once the failure ends, a
/// later pass applies the slot and ends the approval (§11.4).
async fn a_claimed_slot_left_unapplied_fails_the_pass(failure: AfterClaim) {
    use coven_storage::test_utils::Faults;
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    approve(&ana, &requests(&ana).await.remove(0)).await;
    let applied = ana.database.applied_slot().await.unwrap();
    let slot = ObjectPath::slot(group.store, (applied + 1).try_into().unwrap());
    if matches!(failure, AfterClaim::ApplyFails) {
        ana.database.inspect_writer(|db, _| {
            db.batch(
                "CREATE TEMP TRIGGER fail_apply BEFORE UPDATE OF applied ON main._coven_sequence
                 BEGIN SELECT RAISE(ABORT,'injected apply failure'); END;",
            )
            .unwrap();
        });
    }
    let (posting, posted) = tokio::sync::oneshot::channel();
    let (resume, held) = tokio::sync::oneshot::channel();
    group
        .storage
        .hold_next_creation(coven_storage::ObjectPrefix::all(group.store), posting, held)
        .await;
    let (failed, ()) = tokio::join!(ana.invites.pass(), async {
        posted.await.unwrap();
        match failure {
            AfterClaim::FloorUnread => {
                ana.storage
                    .set_faults(Faults {
                        read_failures: [(
                            ObjectPath::floor(group.store),
                            coven_storage::StorageFailure::Network,
                        )]
                        .into(),
                        ..Faults::none()
                    })
                    .await;
            }
            AfterClaim::SlotUnreadable => {
                group.storage.create(&slot, b"not a slot").await.unwrap();
            }
            AfterClaim::ApplyFails => (),
        }
        resume.send(()).unwrap();
    });
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(ana.database.applied_slot().await.unwrap(), applied);
    let operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == operation_kind::INVITE)
        .unwrap()
        .id;
    assert_eq!(ana.database.operation_pending::<PendingRecord>(operation).await.unwrap(), None);
    let recovers = match failure {
        AfterClaim::FloorUnread => {
            ana.storage.set_faults(Faults::none()).await;
            true
        }
        AfterClaim::ApplyFails => {
            ana.database.inspect_writer(|db, _| db.batch("DROP TRIGGER fail_apply;").unwrap());
            true
        }
        // No later pass can apply bytes no device opens.
        AfterClaim::SlotUnreadable => false,
    };
    if recovers {
        ana.invites.pass().await.unwrap();
        assert!(listed(&ana).await.is_empty());
        assert_eq!(
            carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
            JoinOutcome::Admitted
        );
    }
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_claimed_slot_left_unapplied_fails_the_pass;
    a_claim_whose_floor_read_fails_fails_the_pass(AfterClaim::FloorUnread);
    a_claim_whose_slot_is_unreadable_fails_the_pass(AfterClaim::SlotUnreadable);
    a_claim_whose_slot_fails_to_apply_fails_the_pass(AfterClaim::ApplyFails);
}

/// Ana's approval posts one slot, the admission carrying Carol's copies.
/// While that post fails, a check finds no copy and Carol's join keeps
/// waiting; once it lands, the next check finds her copies and her admission
/// together and she is admitted. No check finds one without the other
/// (§13.2).
#[tokio::test]
async fn a_join_waits_until_its_admission_lands_whole() {
    use coven_storage::test_utils::Faults;
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    approve(&ana, &requests(&ana).await.remove(0)).await;
    let admission = ana.database.applied_slot().await.unwrap() + 1;
    ana.storage
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(group.store, admission.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    ana.invites.pass().await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
            JoinOutcome::Waiting
        );
    }
    ana.storage.set_faults(Faults::none()).await;
    let operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "invite")
        .unwrap()
        .id;
    ana.invites.retry_pending_operation(operation).await.unwrap();
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Admitted
    );
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Ana's approval hands Carol every store key, and Ben's phone syncs while
/// it is under way. Carol's keys reach her only with the entry admitting
/// her, so at no point does a key's copy name someone who isn't a member:
/// Ben's pass finds no store key exposed and rotates none (§12.2, §13.2).
#[tokio::test]
async fn no_device_rotates_the_store_key_during_an_approval() {
    use coven_storage::test_utils::Faults;
    let group = InvitesGroup::shared();
    let (ana, ben) = group.admitted().await;
    ben.invites.pass().await.unwrap();
    let store_keys = |device: &InvitesDevice| {
        let device = device.invites.clone();
        async move {
            let session = device.history.lock().await;
            let introductions = &session.history().introductions;
            introductions.iter().filter(|intro| intro.audience == Audience::Store).count()
        }
    };
    let before = store_keys(&ben).await;
    let invite = invite(&ana).await;
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    approve(&ana, &requests(&ana).await.remove(0)).await;
    // The approval's first slot lands; whatever it posts after fails.
    let second = ana.database.applied_slot().await.unwrap() + 2;
    ana.storage
        .set_faults(Faults {
            create_failures: [(
                ObjectPath::slot(group.store, second.try_into().unwrap()),
                (coven_storage::StorageFailure::Network, 500),
            )]
            .into(),
            ..Faults::none()
        })
        .await;
    ana.invites.pass().await.unwrap();
    // Ben's phone reaches storage while Ana's waits to retry.
    ana.storage.set_faults(Faults::none()).await;
    ben.invites.pass().await.unwrap();
    assert_eq!(store_keys(&ben).await, before, "Ben's pass rotated the store key");
    for device in [&ana, &ben, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Ben demotes Ana, and her phone has applied it, when her app approves
/// Carol's request. The write doesn't check the approval against the
/// applied state: it journals the binding, and the pass that catches up
/// refuses it. The refusal is the binding's outcome, and the invite ends as
/// a decline does. So an approval the app is offered is never one its write
/// refuses (§11.1, §13.2).
#[tokio::test]
async fn a_demoted_approvers_approval_is_refused_by_its_pass() {
    let group = InvitesGroup::shared();
    let (ana, ben) = group.admitted().await;
    let invite = invite(&ana).await;
    let mut carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    ben.invites.pass().await.unwrap();
    ben.invites
        .operations
        .administer(coven_format::admin::StoreChange::ChangeRole {
            member: ana.identity.member(),
            role: MemberRole::Member,
        })
        .await
        .unwrap();
    ana.invites.pass().await.unwrap();
    let request = requests(&ana).await.remove(0);
    let binding = approve(&ana, &request).await;
    assert!(matches!(listed(&ana).await[0].stage, InviteStage::Approving { .. }));
    ana.invites.pass().await.unwrap();
    assert_eq!(
        outcome(&ana, binding).await,
        Some(ChangeOutcome::Rejected(OperationRejection::NotAllowed))
    );
    assert!(listed(&ana).await.is_empty());
    assert!(ana.database.operations().await.unwrap().iter().all(|record| record.kind != "invite"));
    assert!(!ana.database.store_state().await.unwrap().members.contains_key(&invite.member));
    assert_eq!(
        carol.device.invites.join_outcome(&mut carol.request).await.unwrap(),
        JoinOutcome::Declined
    );
    for device in [&ana, &ben, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// `coven_invites` shows each invite's stage (`waiting`, `approving`), and, once a checked request arrives, the member it names
/// and the name its joiner typed, as columns an app's SQL joins and filters
/// on without decoding the invite (§13.2). An invite with no request shows
/// neither.
#[tokio::test]
async fn coven_invites_shows_the_stage_and_the_requests_member_and_joiner() {
    type Row = (i64, String, Option<String>, Option<String>);
    async fn shown(device: &InvitesDevice) -> Vec<Row> {
        device
            .database()
            .read(|sql| {
                Ok::<_, DbError>(sql.query(
                    "SELECT operation,stage,request_member,joiner_name FROM coven_invites
                     ORDER BY operation",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )?)
            })
            .await
            .unwrap()
    }
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let operation = invite.operation.0;
    // Creating the invite grants its access and shows its code in one call.
    assert_eq!(shown(&ana).await, [(operation, "waiting".to_owned(), None, None)]);
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let typed = carol_for(&read_invite_code(invite.shown_code()).unwrap());
    assert!(typed.is_some(), "an invite for a new person asks for a name");
    assert_eq!(
        shown(&ana).await,
        [(operation, "waiting".to_owned(), Some(invite.member.to_string()), typed.clone())]
    );
    let checked = requests(&ana).await;
    let ids: Vec<String> = ana
        .database()
        .read(|sql| {
            Ok::<_, DbError>(sql.query("SELECT invite_id FROM coven_invites", [], |r| r.get(0))?)
        })
        .await
        .unwrap();
    assert_eq!(ids, [invite.id.to_string()]);
    let binding = approve(&ana, &checked[0]).await;
    let rows = shown(&ana).await;
    assert_eq!(
        rows,
        [(operation, "approving".to_owned(), Some(invite.member.to_string()), typed)],
        "binding {binding:?}"
    );
    // The binding runs, so it has no outcome and no account.
    let running: Vec<(i64, Option<String>, Option<String>)> = ana
        .database()
        .read(|sql| {
            Ok::<_, DbError>(sql.query(
                "SELECT operation,outcome_kind,account FROM coven_operations ORDER BY operation",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?)
        })
        .await
        .unwrap();
    assert_eq!(running, [(binding.0, None, None)]);
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Approve the request as the app's write step does, without a pass, and
/// return the operation that binds its pair.
async fn approve(device: &InvitesDevice, request: &JoinRequest) -> coven_database::OperationId {
    let (steps, request) = (device.invites.operation_steps(), request.clone());
    device.database().write_as(move |sql| steps.approve_join_request(&sql, &request)).await.unwrap()
}

/// The operation's outcome, as `coven_operations` lists it.
async fn outcome(
    device: &InvitesDevice,
    operation: coven_database::OperationId,
) -> Option<ChangeOutcome> {
    device
        .database()
        .read(move |sql| {
            Ok::<_, DbError>(sql.query_row(
                "SELECT outcome FROM coven_operations WHERE operation=?1",
                [operation.0],
                |row| row.get::<_, Option<ChangeOutcome>>(0),
            )?)
        })
        .await
        .unwrap()
}

// §13.2, §11 and E9: an invite cannot replace a competing binding on retry.
// The approval's rejection is its binding's outcome, and the invite ends as
// a decline does; a failed deletion of the request stays the invite's work.
async fn a_replacement_invite_keeps_its_expected_pair(interrupted: bool, failed_cleanup: bool) {
    let group = InvitesGroup::shared();
    let (ana, ben) = group.admitted().await;
    let target = coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(91));
    ana.invites
        .operations
        .administer_admission(
            coven_sync_base::admitting(
                group.store,
                target,
                coven_format::test_utils::keys_from_seed(3).public_keys(),
                MemberRole::Member,
                MemberAccess::ProviderAccount("carol@example.org".into()),
                coven_foundation::id_source::DeviceId(81),
                "Carol's old phone",
                &coven_foundation::id_source::UuidIds,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let invite = key_replacement_invite(&ana, target).await;
    let carol = join(&group, invite.shown_code(), "Carol's replacement").await;
    ana.invites.pass().await.unwrap();
    let request = requests(&ana).await.remove(0);
    let operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == "invite")
        .unwrap()
        .id;
    let interrupted_binding = if interrupted {
        let next = ana.database.applied_slot().await.unwrap() + 1;
        ana.storage
            .set_faults(coven_storage::test_utils::Faults {
                create_failures: [(
                    ObjectPath::slot(group.store, next.try_into().unwrap()),
                    (coven_storage::StorageFailure::Network, 500),
                )]
                .into(),
                ..coven_storage::test_utils::Faults::none()
            })
            .await;
        let binding = approve(&ana, &request).await;
        ana.invites.pass().await.unwrap();
        // The claim that failed is the invite's to retry.
        assert_eq!(outcome(&ana, binding).await, None);
        assert!(ana
            .database()
            .operation_pending::<PendingRecord>(operation)
            .await
            .unwrap()
            .is_some());
        ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
        Some(binding)
    } else {
        None
    };
    let competing = coven_format::test_utils::keys_from_seed(4).public_keys();
    // Ben's write checks the replacement against the slots he has applied.
    ben.invites.pass().await.unwrap();
    ben.invites.replace_member_keys_for(target, competing).await.unwrap();
    if failed_cleanup {
        ana.storage
            .set_faults(coven_storage::test_utils::Faults {
                delete_failures: [(
                    request_path(&invite),
                    coven_storage::StorageFailure::PermissionDenied,
                )]
                .into(),
                ..coven_storage::test_utils::Faults::none()
            })
            .await;
    }
    let binding = match interrupted_binding {
        Some(binding) => {
            ana.invites.retry_pending_operation(operation).await.unwrap();
            binding
        }
        None => {
            let binding = approve(&ana, &request).await;
            ana.invites.pass().await.unwrap();
            binding
        }
    };
    assert_eq!(
        outcome(&ana, binding).await,
        Some(ChangeOutcome::Rejected(OperationRejection::MemberKeysChanged(target)))
    );
    if failed_cleanup {
        let pending = ana.database().operation_pending::<PendingRecord>(operation).await.unwrap();
        assert!(pending.is_some(), "the ended invite keeps its request's deletion");
        ana.storage.set_faults(coven_storage::test_utils::Faults::none()).await;
        ana.invites.retry_pending_operation(operation).await.unwrap();
    }
    assert!(
        ana.database.operation(operation).await.unwrap().is_none(),
        "rejection must finish the parent undo"
    );
    assert!(ana
        .database
        .operations()
        .await
        .unwrap()
        .iter()
        .all(|record| record.started_by != "invite"));
    assert!(no_request(&group.storage, &request_path(&invite)).await);
    ana.invites.pass().await.unwrap();
    assert_eq!(ana.database.store_state().await.unwrap().members[&target].keys, competing);
    for device in [&ana, &ben, &carol.device] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_replacement_invite_keeps_its_expected_pair;
    a_replacement_invite_keeps_its_expected_pair_across_an_interrupted_approval(true, false);
    a_replacement_invite_keeps_its_expected_pair_across_approval(false, false);
    a_replacement_invite_keeps_its_expected_pair_when_its_cleanup_fails(false, true);
    a_replacement_invite_keeps_its_expected_pair_across_both_failures(true, true);
}

/// Ana's recovery invite for Carol on S3 carries Carol's new key. The one
/// admission that recovers Carol on her new phone records that key as her
/// access, and the invite ends with it: no entry of its own follows, which a
/// removal in between could refuse after the recovery had landed (§13.2,
/// §14.3).
#[tokio::test]
async fn a_recovery_on_s3_records_the_invites_key_in_its_admission() {
    use coven_foundation::files::StoreDirAccess;
    let group = InvitesGroup::new();
    let ana = group.created().await;
    let carol = coven_crypto::MemberIdentity::new(
        coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(91)),
        coven_format::test_utils::keys_from_seed(3),
    );
    ana.invites
        .operations
        .administer_admission(
            coven_sync_base::admitting(
                group.store,
                carol.member(),
                carol.keys().public_keys(),
                MemberRole::Member,
                access("carol-old"),
                coven_foundation::id_source::DeviceId(81),
                "Carol's old phone",
                &coven_foundation::id_source::UuidIds,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let invite = ana
        .invites
        .add_device_for(
            carol.member(),
            InviteAccess::S3AccessKey {
                access_key_id: "carol-new".into(),
                secret_access_key: coven_crypto::SecretText::new("secret".into()),
            },
            InviteLifetime::SevenDays,
        )
        .await
        .unwrap();
    let code = read_invite_code(invite.shown_code()).unwrap();
    let (temp, directory) = group.directory();
    let device = directory.settings().unwrap().device_id;
    let mut request = JoiningIdentity::prepare_for_test(
        &directory,
        &code,
        device,
        "Carol's phone",
        carol_for(&code),
    )
    .unwrap();
    let phone = group.open_with(temp, request.identity(), None, group.storage.for_device()).await;
    assert!(phone.invites.submit_join(&request).await.unwrap());
    ana.invites.pass().await.unwrap();
    let checked = requests(&ana).await;
    ana.invites.approve_join_request(&checked[0]).await.unwrap();
    let state = ana.database.store_state().await.unwrap();
    assert_eq!(state.members[&carol.member()].access, Some(access("carol-new")));
    assert_eq!(state.devices[&device].member, carol.member());
    assert!(ana.database.operations().await.unwrap().is_empty());
    assert_eq!(phone.invites.join_outcome(&mut request).await.unwrap(), JoinOutcome::Admitted);
    for device in [&ana, &phone] {
        device.database.close().await.unwrap();
    }
}

/// Ana approves Carol's request, and the pass that runs the approval commits
/// a transaction at a time. A crash after any of them leaves the database as
/// it was at that commit; at each, the approval under way is listed exactly
/// while its binding's operation runs. Ending the binding apart from the
/// invite left, after a crash between the two, the binding's outcome listed
/// beside an approval still under way (§11.4, §13.2).
#[tokio::test]
async fn a_crash_between_any_two_commits_leaves_the_approval_and_its_binding_agreeing() {
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let invite = invite(&ana).await;
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let binding = approve(&ana, &requests(&ana).await.remove(0)).await;
    // Copy the installation as each commit leaves it.
    let commits = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (source, copies) = (ana._temp.path().to_owned(), commits.clone());
    ana.database()
        .test_on_write_checkpoint(move |point| {
            if point == coven_database::test_utils::WriteCheckpoint::Committed {
                let copy = tempfile::tempdir().unwrap();
                copy_committed(&source, copy.path());
                copies.lock().unwrap().push(copy);
            }
        })
        .await
        .unwrap();
    ana.invites.pass().await.unwrap();
    let commits = std::mem::take(&mut *commits.lock().unwrap());
    assert!(commits.len() > 1, "the approval commits more than once");
    for (at, copy) in commits.into_iter().enumerate() {
        let crashed = group.open(copy, ana.identity.clone()).await;
        let approving = listed(&crashed)
            .await
            .into_iter()
            .any(|listed| matches!(listed.stage, InviteStage::Approving { .. }));
        let running = crashed.database().operation(binding).await.unwrap().is_some();
        let ended = outcome(&crashed, binding).await.is_some();
        assert_eq!((approving, running, ended), (approving, approving, !approving), "commit {at}");
        crashed.database().close().await.unwrap();
    }
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Copy an open installation as its last commit left it, as a crash then
/// would: its database and write-ahead log, without the shared-memory index
/// SQLite rebuilds from the log on opening, or the lock files, which the
/// running installation holds locked and opening makes again. Windows
/// refuses to read a range another process has locked.
fn copy_committed(from: &std::path::Path, to: &std::path::Path) {
    coven_foundation::files::copy_tree_keeping(from, to, &|name| {
        !name.ends_with(".lock") && !name.ends_with("-shm")
    });
}

/// Carol's invite and the request path its code names, with the member id
/// the invite fixed for her.
async fn carol_request_slot(
    group: &InvitesGroup,
    ana: &InvitesDevice,
) -> (coven_format::codes::InviteCode, coven_foundation::id_source::MemberId) {
    let invite = invite(ana).await;
    let code = read_invite_code(invite.shown_code()).unwrap();
    let record = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == operation_kind::INVITE)
        .unwrap();
    let work: InviteWork = serde_json::from_slice(&record.data).unwrap();
    assert!(no_request(&group.storage, &code.request_path()).await);
    (code, work.member)
}

/// Publish `request` at the invite's request path, signed by `signer`.
async fn publish_request(
    group: &InvitesGroup,
    code: &coven_format::codes::InviteCode,
    request: &coven_format::objects::JoinRequest,
    signer: &coven_crypto::MemberKeys,
) {
    let path = code.request_path();
    let bytes = sealed_join_request(&code.secret, &path, request, signer).unwrap();
    group.storage.create(&path, &bytes).await.unwrap();
}

/// A request that fails one of Ana's checks, among them one naming a device
/// id history registered, a circle id history uses or a copy routed to
/// another member, published at her invite's one path, ends the
/// invite in the pass that reads it, as a decline does: no
/// attempt could pass it, and no other request can reach that path. The
/// invite leaves her list with no pending record and no binding journaled,
/// its marker takes the request's place, and the next pass takes back
/// Carol's account (§13.2).
async fn a_failed_check_ends_the_invite(check: &str) {
    let group = InvitesGroup::shared();
    let (ana, ben) = group.admitted().await;
    // A circle some entry of the history already made, before the invite
    // looks for its request.
    let used = ana.invites.create_circle("Used".into()).await.unwrap();
    let (code, member) = carol_request_slot(&group, &ana).await;
    let operation = listed(&ana).await[0].operation;
    let carol = coven_crypto::MemberKeys::generate().unwrap();
    let (keys, member, signer) = match check {
        // Signed by a pair other than the one it names.
        "signature" => (carol.public_keys(), member, ben.identity.keys()),
        // Naming another member than the invite fixed.
        "member" => (
            carol.public_keys(),
            coven_foundation::id_source::MemberId(uuid::Uuid::from_u128(99)),
            &carol,
        ),
        // Ben's pair, which history bound when he joined.
        "keys" => (ben.identity.keys().public_keys(), member, ben.identity.keys()),
        // A fresh pair naming Ben's phone, which history registered.
        _ => (carol.public_keys(), member, &carol),
    };
    let device = match check {
        "device" => ben.device,
        _ => coven_foundation::id_source::DeviceId(70),
    };
    let mut request = coven_format::objects::JoinRequest {
        invite: code.invite,
        member,
        keys,
        device,
        device_name: "Carol's phone".into(),
        joiner: carol_asks(&code, &keys.sealing),
    };
    let (coven_format::objects::Joiner::NewPerson { circle, .. }
    | coven_format::objects::Joiner::MemberKeys { circle }) = &mut request.joiner
    else {
        unreachable!("an invite's request names a circle")
    };
    match check {
        "circle" => {
            circle.circle.circle = used;
            circle.copy.routing.audience = coven_merge::Audience::Circle(used);
        }
        "copy" => circle.copy.routing.member = ben.identity.member(),
        _ => (),
    }
    publish_request(&group, &code, &request, signer).await;
    let pass = ana.invites.pass().await;
    assert!(pass.is_ok(), "{check}: {:?}", pass.err());
    assert!(listed(&ana).await.is_empty(), "{check}");
    assert_eq!(
        ana.database.operation_pending::<PendingRecord>(operation).await.unwrap(),
        None,
        "{check}"
    );
    let journaled = ana.database.operations().await.unwrap();
    assert!(
        journaled.iter().all(|record| {
            record.kind != operation_kind::INVITE && record.kind != operation_kind::SEQUENCE
        }),
        "{check}: the invite ended, and no binding was journaled"
    );
    let marker = group.storage.read(&code.request_path()).await.unwrap();
    assert!(
        coven_format::invite_end::InviteEnd::decode(&marker).is_ok(),
        "{check}: the marker takes the request's place"
    );
    ana.invites.pass().await.unwrap();
    assert!(
        !group.storage.shared_with("carol@example.org").await,
        "{check}: the account goes back"
    );
    for device in [&ana, &ben] {
        device.database.close().await.unwrap();
    }
}

coven_foundation::test_cases! {
    tokio::test;
    a_failed_check_ends_the_invite;
    a_request_signed_by_another_pair_ends_its_invite("signature");
    a_request_naming_another_member_ends_its_invite("member");
    a_request_with_a_bound_pair_ends_its_invite("keys");
    a_request_naming_a_registered_device_ends_its_invite("device");
    a_request_naming_a_used_circle_ends_its_invite("circle");
    a_request_routing_its_copy_to_another_member_ends_its_invite("copy");
}

/// Ana's phone made Carol's invite and holds its secret; her laptop, a
/// second device of hers, lists no invite and its approve, decline and
/// cancel all fail, leaving the phone's invite as it was (§13.2).
#[tokio::test]
async fn only_the_inviting_device_lists_and_decides_its_invite() {
    let group = InvitesGroup::shared();
    let phone = group.created().await;
    let laptop = group.laptop(&phone).await;
    let invite = invite(&phone).await;
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    phone.invites.pass().await.unwrap();
    laptop.invites.pass().await.unwrap();
    let [request] = requests(&phone).await.try_into().expect("the phone shows Carol's request");
    assert!(listed(&laptop).await.is_empty());
    for result in [
        laptop.invites.approve_join_request(&request).await,
        laptop.invites.decline_join_request(&request).await,
        laptop.invites.cancel_invite(invite.id).await,
    ] {
        assert!(matches!(result, Err(SyncError::InvitationChanged)), "{result:?}");
    }
    assert!(laptop.database.operations().await.unwrap().is_empty());
    assert_eq!(requests(&phone).await, [request]);
    assert!(!no_request(&group.storage, &request_path(&invite)).await);
    for device in [&phone, &laptop, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Ana's phone rotated the store key, then lost the older one from custody,
/// as when its copy has not reached the phone yet. Carol's approval needs a
/// copy of every store key in history, so it claims no copy and no entry,
/// and stays journaled with its pending record, even when retried; once the
/// phone holds the key the same approval lands (§13.2, §12.1).
#[tokio::test]
async fn an_approval_missing_a_key_it_must_copy_waits_for_it() {
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    ana.invites.keys.rotate_key(Audience::Store).await.unwrap();
    let invite = invite(&ana).await;
    let carol = join(&group, invite.shown_code(), "Carol's phone").await;
    ana.invites.pass().await.unwrap();
    let [request] = requests(&ana).await.try_into().expect("the phone shows Carol's request");
    let full = ana.keys.read().unwrap().unwrap();
    let newest = ana.history.lock().await.history().metadata_key(&full).unwrap();
    assert_eq!(full.store_key_ids().count(), 2, "the rotation leaves an older key");
    ana.keys
        .persist(&coven_crypto::StoreKeyring::new(full.store_key(newest).unwrap().clone()))
        .unwrap();
    let applied = ana.database.applied_slot().await.unwrap();
    let binding = approve(&ana, &request).await;
    let invite_operation = ana
        .database
        .operations()
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.kind == operation_kind::INVITE && record.id != binding)
        .unwrap()
        .id;
    let member = request.member;
    let enrolled =
        || async { ana.database.store_state().await.unwrap().members.contains_key(&member) };
    ana.invites.pass().await.unwrap();
    ana.invites.retry_pending_operation(invite_operation).await.unwrap();
    assert_eq!(ana.database.applied_slot().await.unwrap(), applied, "no copy, no entry");
    assert_eq!(outcome(&ana, binding).await, None);
    assert!(!enrolled().await);
    assert!(ana
        .database
        .operation_pending::<PendingRecord>(invite_operation)
        .await
        .unwrap()
        .is_some());
    ana.keys.persist(&full).unwrap();
    ana.invites.retry_pending_operation(invite_operation).await.unwrap();
    assert!(enrolled().await);
    assert!(matches!(outcome(&ana, binding).await, Some(ChangeOutcome::Landed(_))));
    for device in [&ana, &carol.device] {
        device.database.close().await.unwrap();
    }
}

/// Carol loses every device and her restore code, and Ana recovers her on a
/// new phone. Carol's old circle has her alone in it, under a sealing key no
/// device holds any more, so the recovery takes her out of it, which deletes
/// it. Her new phone stops at her pin, below the recovery, for a key no
/// member can send; its scan meets the recovery before any copy, so it
/// consumes the old circle's parts unopened and syncs past them (§12.1,
/// §13.3, §15.6, §15.8).
#[tokio::test]
async fn a_recovered_member_syncs_past_their_old_circle() {
    let group = InvitesGroup::shared();
    let ana = group.created().await;
    let carol = group.device(3).await;
    let admission = admission(&carol, MemberRole::Member, group.access("carol"), "Carol's phone");
    ana.invites.operations.administer_admission(admission).await.unwrap();
    carol.invites.pass().await.unwrap();
    let member = carol.identity.member();
    let state = carol.database.store_state().await.unwrap();
    let old = state.members[&member].joined.circle;
    pin(&carol.database, "00000000-0000-4000-8000-000000000001", old, "kept in her circle").await;
    carol.invites.pass().await.unwrap();
    carol.database.close().await.unwrap();
    ana.invites.pass().await.unwrap();

    let invite = key_replacement_invite(&ana, member).await;
    let mut phone = join(&group, invite.shown_code(), "Carol's new phone").await;
    ana.invites.pass().await.unwrap();
    let checked = requests(&ana).await;
    ana.invites.approve_join_request(&checked[0]).await.unwrap();
    assert_eq!(
        phone.device.invites.join_outcome(&mut phone.request).await.unwrap(),
        JoinOutcome::Admitted
    );
    phone.device.invites.pass().await.unwrap();
    let state = phone.device.database.store_state().await.unwrap();
    let new = phone.request.circle().circle.circle;
    assert!(state.circle_deletions.contains_key(&old), "the recovery deletes her old circle");
    assert!(!state.reads_circle(old, &member));
    assert_eq!(state.circles[&new].members, [member].into());
    assert!(pins(&phone.device.database).await.is_empty());
    for device in [&ana, &phone.device] {
        device.database.close().await.unwrap();
    }
}
