//! A crate outside the unused-pub fixture's workspace, whose macro writes a
//! struct with a field of its own naming, as uniffi's macros write the
//! fields of a callback's table.

#[macro_export]
macro_rules! table {
    ($name:ident) => {
        pub struct $name {
            pub written_by_the_macro: u32,
        }
    };
}
