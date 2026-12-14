//! The `NT_GNU_BUILD_ID` note of an ELF image, the identifier a linker
//! writes into each binary it links with `--build-id`.

use super::u32_at;

const NT_GNU_BUILD_ID: u32 = 3;
const GNU: &[u8] = b"GNU\0";
/// The size of a note's header: its name's size, its description's size and
/// its type.
const NOTE_HEADER_SIZE: usize = 12;

/// The description of the `NT_GNU_BUILD_ID` note among `notes`, the bytes
/// of a `PT_NOTE` segment whose alignment is `align`. Each note is a header
/// and then its name, and its description starts where the header and the
/// name end, rounded up to the alignment: 8 in a segment aligned to 8 and 4
/// in any other. The next note starts where the description ends, rounded up
/// the same way.
pub(super) fn gnu_build_id(notes: &[u8], align: usize) -> Option<&[u8]> {
    let align = if align == 8 { 8 } else { 4 };
    let mut offset = 0;
    while offset < notes.len() {
        let name_size = usize::try_from(u32_at(notes, offset)?).ok()?;
        let description_size = usize::try_from(u32_at(notes, offset.checked_add(4)?)?).ok()?;
        let kind = u32_at(notes, offset.checked_add(8)?)?;
        let name = offset.checked_add(NOTE_HEADER_SIZE)?;
        let name_end = name.checked_add(name_size)?;
        let description = name_end.checked_next_multiple_of(align)?;
        let description_end = description.checked_add(description_size)?;
        if kind == NT_GNU_BUILD_ID && notes.get(name..name_end)? == GNU {
            return notes.get(description..description_end);
        }
        offset = description_end.checked_next_multiple_of(align)?;
    }
    None
}
