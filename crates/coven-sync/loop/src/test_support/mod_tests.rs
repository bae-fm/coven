use crate::sequence_sync::tests::Group;
use coven_sync_base::SequenceStatus;

/// Run `pass` of one part over a created store and check it reads to the
/// store's applied slot.
macro_rules! part_pass_test {
    ($name:ident, $part:ident) => {
        #[tokio::test]
        async fn $name() {
            let group = Group::new();
            let ana = group.device(1).await;
            group.create(&ana).await;
            let applied = ana.database().applied_slot().await.unwrap();
            let status = ana.sync.$part().pass().await.unwrap();
            assert!(matches!(status, SequenceStatus::Synced { through } if through == applied));
        }
    };
}

part_pass_test!(history_pass_reads_to_the_applied_slot, history);
part_pass_test!(sequence_pass_reads_to_the_applied_slot, sequence);
part_pass_test!(operations_pass_reads_to_the_applied_slot, operations);
part_pass_test!(keys_pass_reads_to_the_applied_slot, keys);
part_pass_test!(invites_pass_reads_to_the_applied_slot, invites);
part_pass_test!(retention_pass_reads_to_the_applied_slot, retention);
