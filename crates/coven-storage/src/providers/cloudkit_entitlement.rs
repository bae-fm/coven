//! Whether this program's entitlements let it use CloudKit.
//!
//! CloudKit ends a process that lacks the iCloud entitlement inside
//! `CKContainer containerWithIdentifier`, with a trap that no caller can
//! catch, so coven reads the entitlement before it makes that call.

use crate::{StorageError, StorageFailure};
use objc2_core_foundation::{CFArray, CFError, CFRetained, CFString, CFType};
use objc2_security::SecTask;
use std::ptr::NonNull;

/// The entitlement that lists the iCloud services a program uses.
const SERVICES: &str = "com.apple.developer.icloud-services";

/// Refuse a program whose entitlements don't list CloudKit.
pub(super) fn check() -> Result<(), StorageError> {
    allows_cloudkit(services()?.as_deref())
}

/// This program's value of [`SERVICES`], or `None` without the entitlement.
fn services() -> Result<Option<CFRetained<CFType>>, StorageError> {
    let unreadable = |cause: String| {
        StorageFailure::InvalidConfiguration
            .with_source(format!("coven can't read this program's {SERVICES} entitlement: {cause}"))
    };
    // SAFETY: A null allocator is the default one.
    let task = unsafe { SecTask::from_self(None) }
        .ok_or_else(|| unreadable("SecTaskCreateFromSelf returned no task".to_owned()))?;
    let mut error: *mut CFError = std::ptr::null_mut();
    // SAFETY: `error` is a valid place for the call to put its error.
    let value =
        unsafe { task.value_for_entitlement(&CFString::from_static_str(SERVICES), &mut error) };
    // The call reports an absent entitlement as no value and no error.
    match NonNull::new(error) {
        // SAFETY: The caller releases the error the call returns.
        Some(error) => Err(unreadable(unsafe { CFRetained::from_raw(error) }.to_string())),
        None => Ok(value),
    }
}

/// CloudKit's service is an array that lists `CloudKit`. The other services
/// Apple documents don't count: `CloudDocuments` is iCloud Drive's, and only
/// an App Clip can have `CloudKit-Anonymous`, which macOS doesn't run and
/// which reaches no private or shared database.
fn allows_cloudkit(services: Option<&CFType>) -> Result<(), StorageError> {
    let listed = services.and_then(|value| value.downcast_ref::<CFArray>()).is_some_and(|array| {
        // SAFETY: An entitlement's array holds Core Foundation objects.
        let services = unsafe { array.cast_unchecked::<CFType>() };
        services.iter().any(|service| {
            service.downcast_ref::<CFString>().is_some_and(|name| name.to_string() == "CloudKit")
        })
    });
    if listed {
        Ok(())
    } else {
        Err(StorageFailure::InvalidConfiguration.with_source(format!(
            "this program lacks the {SERVICES} entitlement with an array that lists CloudKit"
        )))
    }
}

#[cfg(test)]
#[path = "cloudkit_entitlement_tests.rs"]
mod tests;
