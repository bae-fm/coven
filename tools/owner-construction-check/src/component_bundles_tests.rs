use super::*;

#[test]
fn component_bundle_constructed_only_to_be_destructured_is_rejected() {
    let files = vec![RustFile::fixture(
        "crates/app/src/handle.rs",
        r#"
        struct ComponentBundle {
            pub(crate) first: First,
            pub(crate) second: Second,
        }

        impl ComponentBundle {
            fn new(first: First, second: Second) -> Self { Self { first, second } }
        }

        fn compose(first: First, second: Second) {
            let ComponentBundle { first, second } = ComponentBundle::new(first, second);
            use_components(first, second);
        }
        "#,
    )];

    let violations = find_component_bundle_violations(&files, &TypeIdentity::of(&files));
    assert_eq!(
        violations,
        [Finding::new(
            "crates/app/src/handle.rs",
            12,
            "ComponentBundle only bundles components to be destructured",
            "pass collaborators by name; a bundle type needs behavior or an invariant of its own",
        )]
    );
}

#[test]
fn component_value_with_behavior_is_allowed() {
    let files = vec![RustFile::fixture(
        "crates/app/src/handle.rs",
        r#"
        struct PreparedComponents {
            pub(crate) first: First,
            pub(crate) second: Second,
        }

        impl PreparedComponents {
            fn new(first: First, second: Second) -> Self { Self { first, second } }
            fn install(self) { use_components(self.first, self.second); }
        }

        fn compose(first: First, second: Second) {
            let PreparedComponents { first, second } = PreparedComponents::new(first, second);
            use_components(first, second);
        }
        "#,
    )];

    assert!(find_component_bundle_violations(&files, &TypeIdentity::of(&files)).is_empty());
}

#[test]
fn a_bundle_destructured_inside_a_macro_call_is_rejected() {
    let files = vec![RustFile::fixture(
        "crates/app/src/handle.rs",
        r#"
        struct ComponentBundle {
            pub(crate) first: First,
            pub(crate) second: Second,
        }

        impl ComponentBundle {
            fn new(first: First, second: Second) -> Self { Self { first, second } }
        }

        fn compose(first: First, second: Second) {
            run! {
                let ComponentBundle { first, second } = ComponentBundle::new(first, second);
                use_components(first, second);
            }
        }
        "#,
    )];

    assert_eq!(
        find_component_bundle_violations(&files, &TypeIdentity::of(&files)),
        [Finding::new(
            "crates/app/src/handle.rs",
            13,
            "ComponentBundle only bundles components to be destructured",
            "pass collaborators by name; a bundle type needs behavior or an invariant of its own",
        )]
    );
}
