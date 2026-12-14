//! The `NT_GNU_BUILD_ID` note of an ELF image, the identifier a linker
//! writes into each binary it links with `--build-id`.

use super::u32_at;

const NT_GNU_BUILD_ID: u32 = 3;
const GNU: &[u8] = b"GNU\0";

/// The description of the `NT_GNU_BUILD_ID` note among `notes`, the bytes
/// of a `PT_NOTE` segment whose alignment is `align`. Each note is its name's
/// size, its description's size and its type, then its name and its
/// description, each padded to 8 bytes in a segment aligned to 8 and to 4 in
/// any other.
pub(super) fn gnu_build_id(notes: &[u8], align: usize) -> Option<&[u8]> {
    let align = if align == 8 { 8 } else { 4 };
    let mut offset = 0;
    while offset < notes.len() {
        let name_size = usize::try_from(u32_at(notes, offset)?).ok()?;
        let description_size = usize::try_from(u32_at(notes, offset.checked_add(4)?)?).ok()?;
        let kind = u32_at(notes, offset.checked_add(8)?)?;
        let name = offset.checked_add(12)?;
        let description = name.checked_add(name_size.checked_next_multiple_of(align)?)?;
        if kind == NT_GNU_BUILD_ID && notes.get(name..name.checked_add(name_size)?)? == GNU {
            return notes.get(description..description.checked_add(description_size)?);
        }
        offset = description.checked_add(description_size.checked_next_multiple_of(align)?)?;
    }
    None
}
