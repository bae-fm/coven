//! A crate of a second workspace, which uses an item of
//! `unused_pub_base`, from the first, that no crate of the first uses.

pub fn run() {
    unused_pub_base::used_by_another_workspace();
}

pub fn used_by_no_crate_of_either() {} // unused
