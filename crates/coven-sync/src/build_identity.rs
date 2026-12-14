//! This build of coven, read from the identifier the linker wrote into the
//! binary that holds coven's code (§19.1).

use coven_database::BuildId;

// The parsers of each binary format, which the tests run on every platform.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
mod elf;
#[cfg(any(test, target_vendor = "apple"))]
mod mach_o;
#[cfg(any(test, windows))]
mod pe;

// The lookup of the image that holds coven's code, one per platform.
#[cfg(target_vendor = "apple")]
#[path = "build_identity/apple_image.rs"]
mod image;
#[cfg(any(target_os = "linux", target_os = "android"))]
#[path = "build_identity/elf_image.rs"]
mod image;
#[cfg(windows)]
#[path = "build_identity/windows_image.rs"]
mod image;

/// Why coven can't name the build it runs as (§19.1). The linker of every
/// platform coven ships on writes an identifier, so either failure means the
/// binary was linked without what coven requires, which no retry changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BuildIdentityError {
    /// The system's loader named no image that holds coven's code.
    #[error("the system's loader names no image that holds coven's code")]
    NoImage,
    /// The image that holds coven's code has no identifier from its linker:
    /// it was linked without one, or coven reads none on this platform.
    #[error("the binary that holds coven's code has no identifier from its linker")]
    NoIdentifier,
}

/// This build of coven, which the store opens with and every pending record
/// names (§19.1): the first 16 bytes of the SHA-256 of the identifier that
/// the linker wrote into the binary that holds coven's code. That is the
/// Mach-O `LC_UUID` on Apple's systems, the ELF `NT_GNU_BUILD_ID` note on
/// Linux and Android, and the CodeView GUID and age on Windows. Each read of
/// one binary gives the same build, and a binary whose code changed has
/// another identifier, so a refusal that a since-fixed bug made is rechecked.
pub fn this_build() -> Result<BuildId, BuildIdentityError> {
    Ok(build_of(&linker_identifier()?))
}

/// The build that a binary with the linker's `identifier` is.
fn build_of(identifier: &[u8]) -> BuildId {
    let digest = coven_crypto::build_digest(identifier);
    let mut first = [0; 16];
    first.copy_from_slice(&digest[..16]);
    BuildId(u128::from_be_bytes(first))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android", windows))]
fn linker_identifier() -> Result<Vec<u8>, BuildIdentityError> {
    image::identifier()
}

/// Elsewhere, as on the BSDs, coven reads no linker identifier.
#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android", windows)))]
fn linker_identifier() -> Result<Vec<u8>, BuildIdentityError> {
    Err(BuildIdentityError::NoIdentifier)
}

/// The address of a function of coven's, which lies in the image that holds
/// coven's code: on Android that is the app's shared library, not the main
/// executable.
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android", windows))]
fn coven_code_address() -> *const std::ffi::c_void {
    this_build as fn() -> Result<BuildId, BuildIdentityError> as *const std::ffi::c_void
}

/// The little-endian `u32` at `offset` of `bytes`, if they hold it.
#[cfg(any(test, target_vendor = "apple", target_os = "linux", target_os = "android", windows))]
fn u32_at(bytes: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    Some(u32::from_le_bytes(bytes.get(offset..end)?.try_into().ok()?))
}

#[cfg(test)]
#[path = "build_identity_tests.rs"]
mod tests;
