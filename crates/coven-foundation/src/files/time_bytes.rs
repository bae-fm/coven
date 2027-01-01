//! A file's modification time as coven stores it, exactly, on each platform.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How many bytes a stored time has.
pub const TIME_LEN: usize = 13;

/// `time` as coven stores it: 0 from the Unix epoch on and 1 before it, then
/// the whole seconds and the nanoseconds between the time and the epoch,
/// big-endian.
pub fn time_bytes(time: SystemTime) -> [u8; TIME_LEN] {
    let (sign, elapsed) = match time.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => (0, elapsed),
        Err(before) => (1, before.duration()),
    };
    let mut bytes = [0; TIME_LEN];
    bytes[0] = sign;
    bytes[1..9].copy_from_slice(&elapsed.as_secs().to_be_bytes());
    bytes[9..].copy_from_slice(&elapsed.subsec_nanos().to_be_bytes());
    bytes
}

/// The time `time_bytes` gave `bytes`, or `None` for bytes it never gives or
/// a time this platform can't represent.
pub fn time_from_bytes(bytes: &[u8; TIME_LEN]) -> Option<SystemTime> {
    let seconds = u64::from_be_bytes(bytes[1..9].try_into().expect("eight bytes"));
    let nanos = u32::from_be_bytes(bytes[9..].try_into().expect("four bytes"));
    if nanos >= 1_000_000_000 {
        return None;
    }
    let elapsed = Duration::new(seconds, nanos);
    match bytes[0] {
        0 => UNIX_EPOCH.checked_add(elapsed),
        1 => UNIX_EPOCH.checked_sub(elapsed),
        _ => None,
    }
}
