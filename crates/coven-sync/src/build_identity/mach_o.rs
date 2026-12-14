//! The `LC_UUID` load command of a 64-bit Mach-O image, the identifier
//! Apple's linker writes into each binary it links.

use super::u32_at;

/// The size of `mach_header_64`, which the load commands follow.
pub(super) const HEADER_SIZE: usize = 32;
const MH_MAGIC_64: u32 = 0xfeed_facf;
const LC_UUID: u32 = 0x1b;

/// The size of the header and load commands of the image that `header`, a
/// `mach_header_64`, begins, if it is one.
pub(super) fn headers_size(header: &[u8]) -> Option<usize> {
    if u32_at(header, 0)? != MH_MAGIC_64 {
        return None;
    }
    HEADER_SIZE.checked_add(usize::try_from(u32_at(header, 20)?).ok()?)
}

/// The UUID of the `LC_UUID` command among `headers`: a `mach_header_64`
/// and the load commands that follow it.
pub(super) fn uuid(headers: &[u8]) -> Option<&[u8]> {
    let count = u32_at(headers, 16)?;
    let mut offset = HEADER_SIZE;
    for _ in 0..count {
        let command = u32_at(headers, offset)?;
        if command == LC_UUID {
            return headers.get(offset.checked_add(8)?..offset.checked_add(24)?);
        }
        offset =
            offset.checked_add(usize::try_from(u32_at(headers, offset.checked_add(4)?)?).ok()?)?;
    }
    None
}
