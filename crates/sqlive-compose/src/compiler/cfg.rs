//! Whether a schema's builds compile a call, by the `cfg` attributes on it and
//! on the modules around it (`SPEC.md`, section 10).
//!
//! The schema's builds decide some `cfg` names and leave the others open,
//! such as `test` or a feature, so a predicate is true, false or open, and
//! only a false one leaves a call out.

use std::collections::BTreeMap;

use syn::punctuated::Punctuated;
use syn::{Attribute, Meta, Token};

/// Whether builds that set the `cfg` names of `decided` as it says may compile
/// an item that carries `attributes`.
pub(crate) fn may_compile<'a>(
    decided: &BTreeMap<String, bool>,
    attributes: impl IntoIterator<Item = &'a Attribute>,
) -> bool {
    attributes.into_iter().all(|attribute| {
        // rustc refuses a `cfg` that holds no predicate, so it decides nothing here.
        attribute
            .parse_args::<Meta>()
            .map_or(true, |predicate| holds(decided, &predicate) != Some(false))
    })
}

/// The name under which `may_compile`'s `decided` has the crate feature `name`.
pub(crate) fn feature(name: &str) -> String {
    format!("feature = {name:?}")
}

/// What `predicate` is in those builds: `None` where an open name leaves it
/// open.
fn holds(decided: &BTreeMap<String, bool>, predicate: &Meta) -> Option<bool> {
    match predicate {
        Meta::Path(path) => decided.get(&path.get_ident()?.to_string()).copied(),
        Meta::NameValue(pair) => {
            let syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(value), .. }) = &pair.value else {
                return None;
            };
            let named = pair.path.is_ident("feature").then(|| feature(&value.value()))?;
            decided.get(&named).copied()
        }
        Meta::List(list) => {
            let members: Vec<Option<bool>> = list
                .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                .ok()?
                .iter()
                .map(|member| holds(decided, member))
                .collect();
            // `all` is false as soon as one member is, and `any` true as soon
            // as one is; otherwise an open member leaves either open.
            let settled_by = |settling: bool| {
                if members.contains(&Some(settling)) {
                    Some(settling)
                } else if members.contains(&None) {
                    None
                } else {
                    Some(!settling)
                }
            };
            if list.path.is_ident("all") {
                settled_by(false)
            } else if list.path.is_ident("any") {
                settled_by(true)
            } else if list.path.is_ident("not") {
                match members[..] {
                    [member] => member.map(|value| !value),
                    _ => None,
                }
            } else {
                None
            }
        }
    }
}

#[cfg(test)]
#[path = "cfg_tests.rs"]
mod tests;
