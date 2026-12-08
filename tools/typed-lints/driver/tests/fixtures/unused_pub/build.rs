//! A build script of the fixture's workspace, which uses an item of
//! `unused_pub_base` that no other code uses.

fn main() {
    unused_pub_base::used_by_a_build_script();
}
