//! How much a library asks of the service: a store of requests, or of bytes,
//! that refills with time.

use serde::{Deserialize, Serialize};

/// What a library may take, and how fast it comes back.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rate {
    /// The most that a library can take at once.
    pub(crate) most: u64,
    /// What comes back in each second.
    pub(crate) each_second: u64,
}

/// What is left of a [`Rate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Meter {
    /// What the library took and has not come back.
    taken: u64,
    /// The Unix second up to which `taken` is right.
    at: u64,
}

impl Meter {
    pub(crate) fn full(now: u64) -> Self {
        Self { taken: 0, at: now }
    }

    /// Take `amount` at the Unix second `now`, if anything is left: the last
    /// one may take more than is left. Otherwise answer for how many seconds
    /// nothing is.
    pub(crate) fn take(&mut self, now: u64, amount: u64, rate: Rate) -> Result<(), u64> {
        let back = now.saturating_sub(self.at).saturating_mul(rate.each_second);
        self.taken = self.taken.saturating_sub(back);
        self.at = self.at.max(now);
        if self.taken >= rate.most {
            return Err((self.taken - rate.most + 1).div_ceil(rate.each_second));
        }
        self.taken += amount;
        Ok(())
    }
}

#[cfg(test)]
#[path = "meter_tests.rs"]
mod tests;
