use crate::sequence_sync::tests::Group;
use coven_sync_base::SequenceStatus;

#[tokio::test]
async fn each_part_pass_runs_to_the_end_of_the_sequence_its_part_reads() {
    let group = Group::new();
    let ana = group.device(1).await;
    group.create(&ana).await;
    let applied = ana.database().applied_slot().await.unwrap();
    let sync = &ana.sync;
    let passes = [
        sync.history().pass().await.unwrap(),
        sync.sequence().pass().await.unwrap(),
        sync.operations().pass().await.unwrap(),
        sync.keys().pass().await.unwrap(),
        sync.invites().pass().await.unwrap(),
        sync.retention().pass().await.unwrap(),
    ];
    for status in passes {
        assert!(
            matches!(status, SequenceStatus::Synced { through } if through == applied),
            "{status:?}"
        );
    }
}
