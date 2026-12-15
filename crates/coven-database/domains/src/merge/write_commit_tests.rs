/// An app migration can't change the merge store's rows, or index or follow
/// them with objects of its own.
#[test]
fn app_statements_cannot_change_the_merge_store() {
    for attack in super::APP_MERGE_STORE_WRITES {
        crate::test_support::refused_as_internal(attack);
    }
}
