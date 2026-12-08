//! The crate whose `pub` items the unused-pub report checks. A line whose
//! comment says `unused` declares an item no crate uses, and one whose
//! comment says `tests only` an item only test code uses: a comment that
//! ends the line, or a block comment inside it when it ends in an opening
//! brace. An item of the file the build generated for a call is at the
//! call.

mod inner {
    pub struct Reexported;

    pub fn behind_an_unused_reexport() {} // unused

    pub fn behind_two_reexports() {}
}

pub use inner::Reexported;
pub use inner::behind_an_unused_reexport; // unused
pub use inner::behind_two_reexports;

pub mod nested {
    pub use crate::inner::behind_two_reexports as renamed; // unused
}

pub fn used_by_another_crate() {
    used_inside_its_crate();
}

pub fn used_inside_its_crate() {}

pub fn used_by_a_build_script() {}

pub fn used_by_no_crate() {} // unused

pub fn used_only_by_tests() {} // tests only

pub fn called_by_the_app() {}

#[unsafe(no_mangle)]
pub extern "C" fn unused_pub_exported_symbol() {}

pub fn calls_only_itself(/* unused */ depth: u32) {
    if depth > 0 {
        calls_only_itself(depth - 1);
    }
}

pub const LIMIT: u32 = 4; // unused

pub struct Settings {
    pub read: u32,
    pub only_built: u32, // unused
}

impl Settings {
    pub fn new() -> Self {
        Settings { read: 1, only_built: 2 }
    }

    pub fn never_called(/* unused */ &self) -> u32 {
        self.read
    }
}

pub struct Unbuilt(pub u32); // unused

impl Unbuilt {
    pub fn inside(/* unused */ &self) -> u32 {
        self.0
    }
}

pub enum Mode {
    Plain,
    Never, // unused
}

pub fn plain() -> Mode {
    Mode::Plain
}

pub trait Shape {
    fn sides(&self) -> u32;

    fn doubled(&self) -> u32 {
        self.sides() * 2
    }
}

pub trait Unimplemented {} // unused

#[cfg(feature = "test-utils")]
pub fn fake() {}

#[cfg(feature = "test-utils")]
pub fn unused_fake() {} // unused

unused_pub_outside::table!(Table); // unused

pub fn used_by_another_workspace() {}

include!("generated/Generated.rs"); // unused
