//! The CodeView record of a 64-bit PE image: the GUID and age that name the
//! PDB the linker wrote beside the binary, with `/DEBUG`.

use super::u32_at;

/// The size of the DOS header, which ends with the offset of the PE headers.
pub(super) const DOS_HEADER_SIZE: usize = 64;
const PE_OFFSET: usize = 0x3c;
/// The PE signature and the COFF file header before the optional header.
const BEFORE_OPTIONAL_HEADER: usize = 4 + 20;
const PE32_PLUS_MAGIC: [u8; 2] = [0x0b, 0x02];
/// Offsets in the PE32+ optional header.
const SIZE_OF_IMAGE: usize = 56;
const NUMBER_OF_RVA_AND_SIZES: usize = 108;
const DATA_DIRECTORIES: usize = 112;
const DEBUG_DIRECTORY: usize = 6;
const DEBUG_ENTRY_SIZE: usize = 28;
const IMAGE_DEBUG_TYPE_CODEVIEW: u32 = 2;

/// How many bytes from the image's start hold its headers through the
/// optional header's `SizeOfImage`, from `dos`, its DOS header.
pub(super) fn headers_end(dos: &[u8]) -> Option<usize> {
    if dos.get(..2)? != b"MZ" {
        return None;
    }
    let optional =
        usize::try_from(u32_at(dos, PE_OFFSET)?).ok()?.checked_add(BEFORE_OPTIONAL_HEADER)?;
    optional.checked_add(SIZE_OF_IMAGE + 4)
}

/// The size of the image as its loader maps it, from `headers`, its bytes
/// through `SizeOfImage`.
pub(super) fn image_size(headers: &[u8]) -> Option<usize> {
    usize::try_from(u32_at(headers, optional_header(headers)?.checked_add(SIZE_OF_IMAGE)?)?).ok()
}

/// The GUID and age of the CodeView record of the image whose mapped bytes
/// are `image`.
pub(super) fn codeview(image: &[u8]) -> Option<&[u8]> {
    let optional = optional_header(image)?;
    let directories =
        usize::try_from(u32_at(image, optional.checked_add(NUMBER_OF_RVA_AND_SIZES)?)?).ok()?;
    if directories <= DEBUG_DIRECTORY {
        return None;
    }
    let directory = optional.checked_add(DATA_DIRECTORIES + DEBUG_DIRECTORY * 8)?;
    let entries = usize::try_from(u32_at(image, directory)?).ok()?;
    let size = usize::try_from(u32_at(image, directory.checked_add(4)?)?).ok()?;
    (0..size / DEBUG_ENTRY_SIZE).find_map(|index| {
        let entry = entries.checked_add(index.checked_mul(DEBUG_ENTRY_SIZE)?)?;
        if u32_at(image, entry.checked_add(12)?)? != IMAGE_DEBUG_TYPE_CODEVIEW {
            return None;
        }
        let length = usize::try_from(u32_at(image, entry.checked_add(16)?)?).ok()?;
        let start = usize::try_from(u32_at(image, entry.checked_add(20)?)?).ok()?;
        let record = image.get(start..start.checked_add(length)?)?;
        // An RSDS record: its signature, the GUID and the age, then the
        // PDB's path.
        if record.get(..4)? != b"RSDS" {
            return None;
        }
        record.get(4..24)
    })
}

/// Where the PE32+ optional header of `image` starts.
fn optional_header(image: &[u8]) -> Option<usize> {
    if image.get(..2)? != b"MZ" {
        return None;
    }
    let signature = usize::try_from(u32_at(image, PE_OFFSET)?).ok()?;
    if image.get(signature..signature.checked_add(4)?)? != b"PE\0\0" {
        return None;
    }
    let optional = signature.checked_add(BEFORE_OPTIONAL_HEADER)?;
    (image.get(optional..optional.checked_add(2)?)? == PE32_PLUS_MAGIC).then_some(optional)
}
