//! The PE image that holds coven's code, which `GetModuleHandleExW` names,
//! and its CodeView record.

use super::{coven_code_address, pe, BuildIdentityError};
use std::slice;
use windows_sys::Win32::Foundation::HMODULE;
use windows_sys::Win32::System::LibraryLoader::{
    GetModuleHandleExW, GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS,
    GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
};

/// The GUID and age of the CodeView record of the image that holds coven's
/// code.
pub(super) fn identifier() -> Result<Vec<u8>, BuildIdentityError> {
    let mut module: HMODULE = std::ptr::null_mut();
    // Safety: with `FROM_ADDRESS` the name is an address in the module, and
    // with `UNCHANGED_REFCOUNT` the call takes no reference to release. It
    // writes only `module`.
    let found = unsafe {
        GetModuleHandleExW(
            GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
            coven_code_address().cast(),
            &mut module,
        )
    };
    if found == 0 || module.is_null() {
        return Err(BuildIdentityError::NoImage);
    }
    let base = module.cast::<u8>().cast_const();
    // Safety: a module's handle is its base address, where the loader mapped
    // its headers readable, the DOS header first.
    let dos = unsafe { slice::from_raw_parts(base, pe::DOS_HEADER_SIZE) };
    let pe_headers = pe::pe_headers(dos).ok_or(BuildIdentityError::NoIdentifier)?;
    let headers_end = pe_headers.end().ok_or(BuildIdentityError::NoIdentifier)?;
    // Safety: the PE headers lie in the same mapped header pages.
    let headers = unsafe { slice::from_raw_parts(base, headers_end) };
    let optional = pe_headers.optional_header(headers).ok_or(BuildIdentityError::NoIdentifier)?;
    let size = optional.image_size(headers).ok_or(BuildIdentityError::NoIdentifier)?;
    // Safety: the loader maps the image's `SizeOfImage` bytes from its base,
    // its sections readable.
    let image = unsafe { slice::from_raw_parts(base, size) };
    optional.codeview(image).map(<[u8]>::to_vec).ok_or(BuildIdentityError::NoIdentifier)
}
