use super::ReloadWork;
use crate::test_support::sequence::{insert, SequenceGroup};

/// A reload whose install committed before its history was installed in
/// memory rebuilds both from the committed state when it resumes. A read
/// that fails partway leaves the session's history and applied prefix as
/// they were, one pair, and the retried reload installs both.
#[tokio::test]
async fn a_resumed_install_that_fails_partway_leaves_history_and_prefix_together() {
    let group = SequenceGroup::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let ben = group.laptop(&ana).await;
    insert(ana.database(), "a", "applied by Ben").await;
    ana.sequence.pass().await.unwrap();
    ben.sequence.pass().await.unwrap();
    let applied = ben.database().applied_slot().await.unwrap();
    // The install committed; the session never heard of it.
    {
        let mut session = ben.sequence.history.lock().await;
        session.applied(coven_sync_objects::history::History::default(), 0);
    }
    ben.database()
        .start_operation(coven_database::NewOperation {
            kind: coven_database::operation_kind::SEQUENCE_RELOAD.to_owned(),
            data: serde_json::to_vec(&ReloadWork::Installed).unwrap(),
            started_by: "reload_from_snapshot".to_owned(),
            pauses_writes: false,
        })
        .await
        .unwrap();
    ben.database().fail_applied_slots(1).await;
    assert!(ben.sequence.reload_from_snapshot().await.is_err());
    {
        let session = ben.sequence.history.lock().await;
        assert_eq!(session.through(), 0);
        assert!(
            session.history().state.devices.is_empty(),
            "the history moved to the committed state while the prefix stayed behind"
        );
    }
    ben.sequence.reload_from_snapshot().await.unwrap();
    {
        let session = ben.sequence.history.lock().await;
        assert_eq!(session.through(), applied);
        assert!(ben.sequence.history.registered(&session));
    }
    assert!(ben.database().operations().await.unwrap().is_empty());
    ana.database().close().await.unwrap();
    ben.database().close().await.unwrap();
}
