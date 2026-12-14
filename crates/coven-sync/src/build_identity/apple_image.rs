//! The Mach-O image that holds coven's code, which `dladdr` names, and its
//! `LC_UUID`.

use super::{coven_code_address, mach_o, BuildIdentityError};
use std::mem::MaybeUninit;
use std::slice;

/// The `LC_UUID` of the image that holds coven's code.
pub(super) fn identifier() -> Result<Vec<u8>, BuildIdentityError> {
    let mut info = MaybeUninit::<libc::Dl_info>::zeroed();
    // Safety: `dladdr` reads nothing at the address and writes only `info`.
    let found = unsafe { libc::dladdr(coven_code_address(), info.as_mut_ptr()) };
    // Safety: a zeroed `Dl_info`, of null pointers, is valid, and `dladdr`
    // writes only valid ones.
    let info = unsafe { info.assume_init() };
    let header = info.dli_fbase.cast::<u8>().cast_const();
    if found == 0 || header.is_null() {
        return Err(BuildIdentityError::NoImage);
    }
    // Safety: `dli_fbase` is the image's Mach-O header, which its loader
    // mapped readable.
    let fixed = unsafe { slice::from_raw_parts(header, mach_o::HEADER_SIZE) };
    let size = mach_o::headers_size(fixed).ok_or(BuildIdentityError::NoIdentifier)?;
    // Safety: the load commands follow the header in the image's first
    // segment, which the loader mapped readable whole.
    let headers = unsafe { slice::from_raw_parts(header, size) };
    mach_o::uuid(headers).map(<[u8]>::to_vec).ok_or(BuildIdentityError::NoIdentifier)
}
