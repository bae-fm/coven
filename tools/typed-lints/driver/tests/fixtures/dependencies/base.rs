// A crate of the workspace that the checked crate depends on: a type whose
// method returns the raw handle it holds, which the checked crate's methods
// hand out too when they return the type. Each line that holds a finding
// holds a `finding` comment.

pub struct Records {
    connection: rusqlite::Connection,
}

impl Records {
    pub fn open() -> Records {
        Records { connection: rusqlite::Connection::open_in_memory() }
    }

    pub fn connection(/* finding */ &self) -> &rusqlite::Connection {
        &self.connection
    }
}

// A handle's owner, declared in a private module, that the library holds
// behind a shared pointer, in a field of a type that only this crate names,
// and hands out to what holds the library.
mod hub {
    pub struct Hub {
        status: std::sync::Arc<std::sync::Mutex<u8>>,
    }

    pub struct HubWatch {
        status: std::sync::Arc<std::sync::Mutex<u8>>,
    }

    impl Hub {
        pub(crate) fn new() -> Hub {
            Hub { status: std::sync::Arc::new(std::sync::Mutex::new(0)) }
        }

        pub fn watch(&self) -> HubWatch {
            HubWatch { status: self.status.clone() }
        }
    }
}

pub use hub::{Hub, HubWatch};

struct Parts {
    hub: Hub,
}

#[derive(Clone)]
pub struct Library {
    parts: std::sync::Arc<Parts>,
}

impl Library {
    pub fn open() -> Library {
        Library { parts: std::sync::Arc::new(Parts { hub: Hub::new() }) }
    }

    pub fn hub(&self) -> &Hub {
        &self.parts.hub
    }
}
