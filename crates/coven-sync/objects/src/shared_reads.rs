//! Which slots each device had read of the audiences whose rows it has.

use crate::history::History;
use coven_database::PublishedRead;
use coven_foundation::id_source::DeviceId;
use std::collections::BTreeMap;

impl History {
    /// The slot through which each device had read the shared state of each
    /// audience whose rows it has, from its last published write. `published`
    /// holds what that write had read, for the devices that published one. A
    /// device has no rows of a circle its member wasn't in, so nothing it does
    /// there tells what it still shows (§17.10).
    pub fn read_by(
        &self,
        published: &BTreeMap<DeviceId, PublishedRead>,
    ) -> BTreeMap<DeviceId, u64> {
        self.state
            .devices
            .iter()
            .filter_map(|(id, device)| Some((id, device.member, published.get(id)?)))
            .map(|(id, member, read)| {
                let through = read.read_through;
                let shared = read
                    .shared
                    .iter()
                    .filter(|(audience, _)| self.belonged(audience, &member, through))
                    .map(|(_, shared)| *shared);
                (*id, shared.fold(through, u64::min))
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "shared_reads_tests.rs"]
mod tests;
