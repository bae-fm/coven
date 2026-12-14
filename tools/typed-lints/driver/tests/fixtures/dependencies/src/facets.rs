// The facets of the policy of this folder, as the hand-out rules read them:
// each line that holds a finding of `clippy::owner_hands_out_dependency`
// holds a `finding` comment. facet_fields.rs marks what a facet may not keep.

use std::sync::{Arc, Mutex};

use crate::Clock;

pub struct Catalog {
    clock: Clock,
}

// A facet keeps its owner, or what the owner keeps, or a type made only of
// those, and its owner hands it out, kept or new.
pub struct App {
    catalog: Arc<Catalog>,
    clock: Clock,
    cache: Arc<Mutex<u8>>,
    albums: Arc<Albums>,
}

pub struct Group {
    catalog: Arc<Catalog>,
    clock: Clock,
}

pub struct Albums {
    catalog: Arc<Catalog>,
    clock: Clock,
    cache: Arc<Mutex<u8>>,
    group: Group,
}

pub struct Settings<'a> {
    app: &'a App,
}

impl App {
    pub fn albums(&self) -> Arc<Albums> {
        self.albums.clone()
    }

    pub fn fresh_albums(&self) -> Albums {
        Albums {
            catalog: self.catalog.clone(),
            clock: self.clock.clone(),
            cache: self.cache.clone(),
            group: Group { catalog: self.catalog.clone(), clock: self.clock.clone() },
        }
    }

    pub fn settings(&self) -> Settings<'_> {
        Settings { app: self }
    }

    pub fn browser(/* finding */ &self) -> Browser {
        Browser { catalog: self.catalog.clone() }
    }
}

// A facet hands out nothing it keeps, as its owner hands out nothing, and an
// owner that hands out a facet that does hands that out too.
pub struct Browser {
    catalog: Arc<Catalog>,
}

impl Browser {
    pub fn catalog(/* finding */ &self) -> Arc<Catalog> {
        self.catalog.clone()
    }
}

// Only the owner hands out its facet.
pub struct Window {
    app: Arc<App>,
}

impl Window {
    pub fn albums(/* finding */ &self) -> Arc<Albums> {
        self.app.albums()
    }
}
