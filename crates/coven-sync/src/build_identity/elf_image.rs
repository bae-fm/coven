//! The ELF image that holds coven's code, found among the loaded images with
//! `dl_iterate_phdr`, and its `NT_GNU_BUILD_ID` note.

use super::{coven_code_address, elf, BuildIdentityError};
use std::ffi::{c_int, c_void};
use std::slice;

/// The address to find, and what the search found for it.
struct Search {
    address: usize,
    identifier: Result<Vec<u8>, BuildIdentityError>,
}

/// The `NT_GNU_BUILD_ID` note's description of the image that holds coven's
/// code.
pub(super) fn identifier() -> Result<Vec<u8>, BuildIdentityError> {
    let mut search = Search {
        address: coven_code_address() as usize,
        identifier: Err(BuildIdentityError::NoImage),
    };
    // Safety: `visit` reads `search` as its data, and only while this call
    // runs.
    unsafe { libc::dl_iterate_phdr(Some(visit), (&raw mut search).cast()) };
    search.identifier
}

/// When the image that `info` describes holds the search's address, records
/// the image's build id in the search and ends the iteration.
unsafe extern "C" fn visit(
    info: *mut libc::dl_phdr_info,
    _size: usize,
    data: *mut c_void,
) -> c_int {
    // Safety: `data` is the `Search` that `identifier` passed, and `info` the
    // loader's description of a loaded image, valid while this call runs.
    let (search, info) = unsafe { (&mut *data.cast::<Search>(), &*info) };
    if info.dlpi_phdr.is_null() {
        return 0;
    }
    // Safety: `dlpi_phdr` points at the image's `dlpi_phnum` program headers.
    let headers = unsafe { slice::from_raw_parts(info.dlpi_phdr, usize::from(info.dlpi_phnum)) };
    let base = info.dlpi_addr as usize;
    let holds = headers.iter().any(|header| {
        let start = base.wrapping_add(header.p_vaddr as usize);
        header.p_type == libc::PT_LOAD
            && (start..start.wrapping_add(header.p_memsz as usize)).contains(&search.address)
    });
    if !holds {
        return 0;
    }
    let identifier =
        headers.iter().filter(|header| header.p_type == libc::PT_NOTE).find_map(|header| {
            let start = base.wrapping_add(header.p_vaddr as usize) as *const u8;
            // Safety: the image's notes lie in one of its loaded segments, which
            // the loader mapped readable.
            let notes = unsafe { slice::from_raw_parts(start, header.p_memsz as usize) };
            elf::gnu_build_id(notes, header.p_align as usize).map(<[u8]>::to_vec)
        });
    search.identifier = identifier.ok_or(BuildIdentityError::NoIdentifier);
    1
}
