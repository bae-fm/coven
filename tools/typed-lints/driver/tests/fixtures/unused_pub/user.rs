//! A later crate that uses some of `unused_pub_base`'s items, from its
//! production code and from its tests.

use unused_pub_base::{Reexported, Settings, Shape};

pub struct Square;

impl Shape for Square {
    fn sides(&self) -> u32 {
        4
    }
}

pub fn run() -> u32 {
    unused_pub_base::used_by_another_crate();
    let _ = Reexported;
    unused_pub_base::behind_two_reexports();
    let _ = unused_pub_base::plain();
    Settings::new().read + Square.doubled()
}

#[cfg(test)]
mod tests {
    #[test]
    fn uses_what_only_tests_use() {
        unused_pub_base::used_only_by_tests();
        unused_pub_base::fake();
    }
}
