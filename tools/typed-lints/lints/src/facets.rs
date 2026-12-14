//! `clippy::facet_keeps_more_than_its_owner` (part of the policy's
//! `owner-dependencies`, Appendix F.3): a facet, which the policy's `facets`
//! names with its owner, keeps only what that owner keeps.
//!
//! The lint knows what a value keeps by its type. A field of a facet may hold
//! the owner or what one of the owner's fields holds, by itself, through a
//! shared pointer or by reference, or a struct or enum of the workspace made
//! only of those, which adds nothing of its own. A lock held by value is the
//! facet's own state whatever the owner keeps. Types can't tell one value of a
//! type from another, so a facet that holds a second value of a type its owner
//! keeps passes: the handle rule states that a facet keeps its owner's.
//!
//! The compile of the owner's crate checks each facet, since it alone sees
//! both: the owner returns the facet, so it depends on the facet's crate.
//! Test code answers to none of this.

use rustc_data_structures::fx::FxHashSet;
use rustc_hir::def_id::DefId;
use rustc_lint::{LateContext, declare_tool_lint};
use rustc_middle::ty::{self, Ty, TyCtxt, TypingEnv, Unnormalized};

use crate::finding::Finding;
use crate::owners::{Owners, Part};

declare_tool_lint! {
    /// A facet that keeps something its owner does not keep.
    pub clippy::FACET_KEEPS_MORE_THAN_ITS_OWNER,
    Warn,
    "a facet keeps something its owner does not keep",
    report_in_external_macro: true
}

const HELP: &str = "a facet keeps only what its owner keeps: keep it in the owner, or give the \
                    facet the owner or a part the owner keeps";

/// Reports each field of a facet of one of the crate's types that keeps what
/// that owner does not.
pub(crate) fn check<'tcx>(owners: &Owners<'tcx>, cx: &LateContext<'tcx>) {
    let tcx = cx.tcx;
    let mut facets = owners.rows.facets.iter().collect::<Vec<_>>();
    facets.sort_by_key(|&(&facet, _)| tcx.def_path_str(facet));
    for (&facet, listed) in facets {
        for &owner in listed.types.iter().filter(|owner| owner.is_local()) {
            if owners.workspace.is_test_definition(tcx, owner) {
                continue;
            }
            check_facet(owners, cx, facet, owner);
        }
    }
}

fn check_facet<'tcx>(owners: &Owners<'tcx>, cx: &LateContext<'tcx>, facet: DefId, owner: DefId) {
    let tcx = cx.tcx;
    let mut kept = FxHashSet::default();
    kept.insert(pointee(owners, tcx, identity_type(tcx, owner)).0);
    kept.extend(
        fields(owners, tcx, owner, identity_type(tcx, owner))
            .map(|(_, field)| pointee(owners, tcx, field).0),
    );
    for (field, ty) in fields(owners, tcx, facet, identity_type(tcx, facet)) {
        if keeps_only(owners, tcx, facet, &kept, ty, &mut FxHashSet::default()) {
            continue;
        }
        // The facet's field, or the owner when an earlier crate declares the
        // facet, where this compile can mark nothing.
        let at = field.as_local().unwrap_or_else(|| owner.expect_local());
        tcx.emit_node_span_lint(
            FACET_KEEPS_MORE_THAN_ITS_OWNER,
            tcx.local_def_id_to_hir_id(at),
            tcx.def_span(at),
            Finding {
                message: format!(
                    "facet `{}` keeps `{ty}` in `{}`, which its owner `{}` does not keep",
                    tcx.def_path_str(facet),
                    tcx.item_name(field),
                    tcx.def_path_str(owner)
                ),
                help: HELP,
            },
        );
    }
}

/// The type `id` declares, with its own parameters.
fn identity_type(tcx: TyCtxt<'_>, id: DefId) -> Ty<'_> {
    tcx.type_of(id).instantiate_identity().skip_norm_wip()
}

/// Each field of a struct, enum or union `ty`, with its normalized type, but
/// its test-only fields. `ty` names the type parameters of `scope`, whose
/// bounds normalize the fields. A field that fails to normalize stops the
/// compile.
fn fields<'a, 'tcx>(
    owners: &'a Owners<'tcx>,
    tcx: TyCtxt<'tcx>,
    scope: DefId,
    ty: Ty<'tcx>,
) -> impl Iterator<Item = (DefId, Ty<'tcx>)> + 'a {
    let adt = match *ty.kind() {
        ty::Adt(adt, args) => Some((adt, args)),
        _ => None,
    };
    adt.into_iter().flat_map(move |(adt, args)| {
        adt.all_fields()
            .filter(move |field| !owners.workspace.is_test_definition(tcx, field.did))
            .map(move |field| {
                let declared: Unnormalized<'tcx, Ty<'tcx>> = field.ty(tcx, args);
                let normalized = tcx
                    .try_normalize_erasing_regions(TypingEnv::post_analysis(tcx, scope), declared)
                    .unwrap_or_else(|error| {
                        tcx.dcx().fatal(format!(
                            "typed lints: the type of the field {} failed to normalize: {error:?}",
                            tcx.def_path_str(field.did)
                        ))
                    });
                (field.did, normalized)
            })
    })
}

/// What `ty` points at through references and the policy's shared pointers,
/// and whether it holds that by value, through none.
fn pointee<'tcx>(owners: &Owners<'tcx>, tcx: TyCtxt<'tcx>, ty: Ty<'tcx>) -> (Ty<'tcx>, bool) {
    let mut ty = tcx.erase_and_anonymize_regions(ty);
    let mut by_value = true;
    loop {
        ty = match *ty.kind() {
            ty::Ref(_, inner, _) => inner,
            ty::Adt(adt, args) if owners.rows.pointers.has(tcx, adt.did(), Some(args)) => {
                match args.types().next() {
                    Some(inner) => inner,
                    None => return (ty, by_value),
                }
            }
            _ => return (ty, by_value),
        };
        by_value = false;
    }
}

/// Whether a value of `ty`, a type a field of `facet` names, keeps nothing
/// but what `kept` holds.
fn keeps_only<'tcx>(
    owners: &Owners<'tcx>,
    tcx: TyCtxt<'tcx>,
    facet: DefId,
    kept: &FxHashSet<Ty<'tcx>>,
    ty: Ty<'tcx>,
    seen: &mut FxHashSet<Ty<'tcx>>,
) -> bool {
    let (ty, by_value) = pointee(owners, tcx, ty);
    let ty::Adt(adt, args) = *ty.kind() else {
        return kept.contains(&ty);
    };
    let part = Part { id: adt.did(), args: Some(args), shared: !by_value, borrowed: false };
    if by_value && owners.rows.private_state.holds(tcx, &part) {
        return false;
    }
    if kept.contains(&ty) {
        return true;
    }
    // A struct or enum of the workspace with fields, and no capability or
    // state of its own by the policy, only groups what its fields hold. A
    // type that holds itself answers by what else it holds.
    if adt.is_union()
        || !owners.is_workspace_item(adt.did())
        || owners.rows.held_capability(tcx, &part)
        || owners.rows.construction_only.holds(tcx, &part)
    {
        return false;
    }
    if !seen.insert(ty) {
        return true;
    }
    let held = fields(owners, tcx, facet, ty).map(|(_, field)| field).collect::<Vec<_>>();
    !held.is_empty()
        && held.into_iter().all(|field| keeps_only(owners, tcx, facet, kept, field, seen))
}
