//! The requests for provider access that a store keeps and settles as operations.
use coven_crypto::SecretBytes;
use coven_database::test_support::pending::Record;
use coven_database::test_support::TestStore;
use coven_database_base::*;
use coven_database_domains::*;

fn change(intended: bool) -> ProviderAccessChange {
    ProviderAccessChange {
        account: "account@example.com".into(),
        intended,
        initially_granted: true,
        needs_invitation: false,
        operation: NewOperation {
            kind: "provider-access".into(),
            data: b"account@example.com".to_vec(),
            started_by: "coven".into(),
            pauses_writes: false,
        },
    }
}

#[tokio::test]
async fn confirmed_invitation_tokens_are_redacted() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let mut intended = change(true);
    intended.needs_invitation = true;
    db.start_operation_with_access::<Record>(
        NewOperation {
            kind: "invite".into(),
            data: vec![0],
            started_by: "test".into(),
            pauses_writes: false,
        },
        vec![intended],
    )
    .await
    .unwrap();
    let id = db
        .provider_access("account@example.com".into())
        .await
        .unwrap()
        .unwrap()
        .request
        .unwrap()
        .operation;
    db.start_provider_request::<Record>("account@example.com".into(), id).await.unwrap();
    let token = b"provider-share-token".to_vec();
    db.complete_provider_request::<Record>(
        "account@example.com".into(),
        id,
        true,
        Some(SecretBytes::new(token.clone())),
    )
    .await
    .unwrap();
    let state = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    let diagnostic = format!("{state:?}");
    assert!(
        !diagnostic.contains(&format!("{token:?}")),
        "provider invitation bytes must stay secret"
    );
    assert!(diagnostic.contains("REDACTED"));
}

async fn an_operations_start_rolls_back_whole(table: &str) {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    db.inspect_writer(|sql, _|sql.batch(&format!("CREATE TEMP TRIGGER refuse_access BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'access failed'); END;")).unwrap());
    assert!(db
        .start_operation_with_access::<Record>(change(false).operation, vec![change(false)])
        .await
        .is_err());
    db.close().await.unwrap();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    assert!(db.provider_access("account@example.com".into()).await.unwrap().is_none());
    assert!(db.operations().await.unwrap().is_empty());
    assert!(db.pending::<Record>().await.unwrap().is_empty());
    db.start_operation_with_access::<Record>(change(false).operation, vec![change(false)])
        .await
        .unwrap();
    let state = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    assert!(!state.intended);
    assert_eq!(state.granted, Some(true));
    assert_eq!(db.pending::<Record>().await.unwrap().len(), 1);
    assert_eq!(db.operations().await.unwrap()[1].id, state.request.unwrap().operation);
}

coven_foundation::test_cases! {
    tokio::test;
    an_operations_start_rolls_back_whole;
    a_refused_provider_access_record_rolls_back_the_operations_start("_coven_provider_access");
    a_refused_journal_entry_rolls_back_the_operations_start("_coven_operations");
    a_refused_pending_record_rolls_back_the_operations_start("_coven_pending");
}

async fn an_obsolete_completion_and_its_correction_are_one_commit(failed_table: &str) {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let invite = db
        .start_operation_with_access::<Record>(
            NewOperation {
                kind: "invite".into(),
                data: vec![0],
                started_by: "test".into(),
                pauses_writes: false,
            },
            vec![change(false)],
        )
        .await
        .unwrap();
    let id = db
        .provider_access("account@example.com".into())
        .await
        .unwrap()
        .unwrap()
        .request
        .unwrap()
        .operation;
    assert!(!db.start_provider_request::<Record>("account@example.com".into(), id).await.unwrap());
    assert!(db.start_provider_request::<Record>("account@example.com".into(), id).await.is_err());
    db.advance_operation_with_access::<Record>(
        OperationUpdate { id: invite, previous: 0, last_step: 1, data: vec![1] },
        vec![change(true)],
        None,
    )
    .await
    .unwrap();
    let before = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    let pending = db.pending::<Record>().await.unwrap();
    let statement = if failed_table == "_coven_pending" { "INSERT" } else { "UPDATE" };
    db.inspect_writer(|sql, _|sql.batch(&format!("CREATE TEMP TRIGGER refuse_access BEFORE {statement} ON {failed_table} BEGIN SELECT RAISE(ABORT,'confirmation failed'); END;")).unwrap());
    assert!(db
        .complete_provider_request::<Record>("account@example.com".into(), id, false, None)
        .await
        .is_err());
    db.close().await.unwrap();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let after = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    assert_eq!(after.intended, before.intended);
    assert_eq!(after.granted, before.granted);
    assert_eq!(after.request, before.request);
    assert!(
        after.invitation.as_ref().map(SecretBytes::as_bytes)
            == before.invitation.as_ref().map(SecretBytes::as_bytes)
    );
    assert_eq!(db.pending::<Record>().await.unwrap(), pending);
    assert_eq!(db.operation(id).await.unwrap().unwrap().last_step, 1);
    assert!(!db
        .complete_provider_request::<Record>("account@example.com".into(), id, false, None)
        .await
        .unwrap());
    let state = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    assert_eq!(state.granted, Some(false));
    assert_eq!(state.request.unwrap(), ProviderAccessRequest { operation: id, target: None });
    assert_eq!(db.pending::<Record>().await.unwrap(), pending);
    assert!(db.start_provider_request::<Record>("account@example.com".into(), id).await.unwrap());
    assert!(db
        .complete_provider_request::<Record>(
            "account@example.com".into(),
            id,
            true,
            Some(SecretBytes::new(vec![1]))
        )
        .await
        .unwrap());
    assert!(db.pending::<Record>().await.unwrap().is_empty());
    assert!(db.operation(id).await.unwrap().is_none());
}

coven_foundation::test_cases! {
    tokio::test;
    an_obsolete_completion_and_its_correction_are_one_commit;
    a_refused_provider_access_record_rolls_back_an_obsolete_completion("_coven_provider_access");
    a_refused_journal_entry_rolls_back_an_obsolete_completion("_coven_operations");
    a_refused_pending_record_rolls_back_an_obsolete_completion("_coven_pending");
}

/// Ana's device sends the revocation of Dan's account, and the provider
/// reports a parent folder's grant left in place. When history still means
/// to take the account back, the reply is listed as the operation's failure.
/// When an invite to Dan applied while the revocation ran, the account is
/// intended shared again: the reply queues the grant on the same pending
/// subject, and nothing tells Ana to remove grants from an account her store
/// shares (§20.9).
async fn a_grant_left_in_place_answers_a_revocation(reshared: bool) {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let invite = db
        .start_operation_with_access::<Record>(
            NewOperation {
                kind: "invite".into(),
                data: vec![0],
                started_by: "test".into(),
                pauses_writes: false,
            },
            vec![change(false)],
        )
        .await
        .unwrap();
    let id = db
        .provider_access("account@example.com".into())
        .await
        .unwrap()
        .unwrap()
        .request
        .unwrap()
        .operation;
    assert!(!db.start_provider_request::<Record>("account@example.com".into(), id).await.unwrap());
    if reshared {
        db.advance_operation_with_access::<Record>(
            OperationUpdate { id: invite, previous: 0, last_step: 1, data: vec![1] },
            vec![change(true)],
            None,
        )
        .await
        .unwrap();
    }
    let failure = coven_database::test_support::pending::failed_operation_record(id);
    let recorded = db
        .fail_provider_request::<Record>(
            "account@example.com".into(),
            id,
            b"account@example.com".to_vec(),
            failure.clone(),
        )
        .await
        .unwrap();
    assert_eq!(recorded, !reshared);
    let state = db.provider_access("account@example.com".into()).await.unwrap().unwrap();
    assert_eq!(state.intended, reshared);
    assert_eq!(state.granted, None);
    let pending = db.pending::<Record>().await.unwrap();
    if reshared {
        assert_eq!(state.request.unwrap(), ProviderAccessRequest { operation: id, target: None });
        assert_eq!(pending, vec![coven_database::test_support::pending::operation_record(id)]);
        assert!(db
            .start_provider_request::<Record>("account@example.com".into(), id)
            .await
            .unwrap());
    } else {
        assert_eq!(
            state.request.unwrap(),
            ProviderAccessRequest { operation: id, target: Some(false) }
        );
        assert_eq!(pending, vec![failure]);
        assert_eq!(
            db.operation(id).await.unwrap().unwrap().last_step,
            coven_database_domains::sending::provider_access::REQUEST_FAILED_STEP
        );
    }
    db.close().await.unwrap();
}

coven_foundation::test_cases! {
    tokio::test;
    a_grant_left_in_place_answers_a_revocation;
    a_grant_left_in_place_fails_an_intended_revocation(false);
    a_grant_left_in_place_is_queued_again_once_the_account_is_shared_again(true);
}

/// §20.9: retaking an idle, confirmed-unshared account forgets the
/// confirmation and queues a revocation; one whose request is between its
/// fixed target and its reply refuses, changing nothing.
#[tokio::test]
async fn retaking_an_account_queues_a_request_unless_one_is_running() {
    let store = TestStore::new();
    let db = store.builder(vec![], vec![]).open().await.unwrap();
    let account = "account@example.com";
    let mut taken = change(false);
    taken.initially_granted = false;
    db.start_operation_with_access::<Record>(change(false).operation, vec![taken]).await.unwrap();
    let state = db.provider_access(account.into()).await.unwrap().unwrap();
    assert_eq!((state.intended, state.granted), (false, Some(false)));
    assert!(state.request.is_none());

    let mut again = change(false);
    again.initially_granted = false;
    db.retake_provider_access::<Record>(vec![again]).await.unwrap();
    let state = db.provider_access(account.into()).await.unwrap().unwrap();
    assert_eq!(state.granted, None);
    let id = state.request.expect("a revocation is queued").operation;

    db.start_provider_request::<Record>(account.into(), id).await.unwrap();
    let mut running = change(false);
    running.initially_granted = false;
    assert!(matches!(
        db.retake_provider_access::<Record>(vec![running]).await,
        Err(DbError::ProviderRequestRunning)
    ));
    let state = db.provider_access(account.into()).await.unwrap().unwrap();
    assert_eq!(state.request.map(|request| request.target), Some(Some(false)));
    db.close().await.unwrap();
}
