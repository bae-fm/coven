//! The unused-pub check's record of the crate being compiled (the
//! `unused-pub` crate's `Record`): the crate's items that other crates can
//! reach, and the workspace's items its code uses, which the report after
//! the workspace's compiles reads.
//!
//! The items are those rustc's dead-code lint takes for used because
//! other crates can reach them: each function, inherent method and
//! associated constant, type, trait, field with a name, variant, constant,
//! static and re-export that the crate's public API reaches. A trait's own
//! methods go with the trait, and an impl's with the trait it implements or
//! the type it is for. A compile of the crate's tests lists none: the
//! crate's own compile lists them.
//!
//! A use is a path in code, a type or a pattern that names the item, a
//! method call or a type's associated function that resolves to it, a field
//! read or matched by name, a call of a trait's method or an impl of the
//! trait, which uses the trait, and a path through a re-export, which uses
//! the re-export. Building a value names its fields and reads none, as
//! rustc's dead-code lint counts them. An import uses the re-exports its
//! path takes, and the code that names what it imports uses that: a
//! re-export uses nothing, so an item that only its re-export names is
//! unused, and so is the re-export. A glob import uses every re-export of
//! the module it imports, since the compile keeps no record of which names
//! came through it. What a macro or a derive writes is code like any other.
//! Code that only defines the item is no use of it: its own body, a type's
//! impls, a trait's own methods. Each use is production code's or test
//! code's, as the policy counts test code.

use clippy_utils::paths::{PathNS, lookup_path_str};
use rustc_data_structures::fx::FxHashSet;
use rustc_hir::def::{CtorKind, DefKind, Res};
use rustc_hir::def_id::{DefId, DefIndex, LOCAL_CRATE, LocalDefId};
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{
    BodyId, Expr, ExprKind, HirId, ItemKind, OwnerId, OwnerNode, Pat, PatKind, Path, PathSegment,
    QPath, UseKind, UseTree,
};
use rustc_lint::{LateContext, LateLintPass, impl_lint_pass};
use rustc_middle::hir::nested_filter::OnlyBodies;
use rustc_middle::ty::{Ty, TyCtxt, TypeckResults};
use rustc_session::config::{OutFileName, OutputType};
use rustc_span::{Span, Symbol};
use rustc_structures::CrateType;
use unused_pub::{Item, Record, record_file};

use crate::owner_rules::implemented_type;
use crate::workspace_policy::{WorkspaceCrates, WorkspacePolicy, resolve_row};

/// The pass, which writes the crate's record once the crate is checked.
pub(crate) struct UnusedPub<'w> {
    workspace: Option<&'w WorkspacePolicy>,
}

impl_lint_pass!(UnusedPub<'_> => []);

impl<'w> UnusedPub<'w> {
    pub(crate) fn new(workspace: Option<&'w WorkspacePolicy>) -> Self {
        Self { workspace }
    }
}

impl<'tcx> LateLintPass<'tcx> for UnusedPub<'_> {
    fn check_crate_post(&mut self, cx: &LateContext<'tcx>) {
        let Some(workspace) = self.workspace else {
            return;
        };
        let tcx = cx.tcx;
        let tests = tcx.sess.is_test_crate();
        let mut uses = Uses {
            tcx,
            workspace,
            crates: WorkspaceCrates::new(workspace),
            tests,
            owner_is_test: false,
            own: FxHashSet::default(),
            typeck: None,
            record: Record {
                crate_name: tcx.crate_name(LOCAL_CRATE).to_string(),
                items: Vec::new(),
                entry_points: Default::default(),
                uses: Default::default(),
                test_uses: Default::default(),
            },
        };
        let items = tcx.hir_crate_items(());
        for owner in items.owners() {
            uses.visit_owner(owner);
        }
        if !tests && !tcx.crate_types().contains(&CrateType::ProcMacro) {
            uses.record.items = reachable_items(tcx, workspace);
            uses.record.entry_points = entry_points(tcx, workspace);
        }
        write(tcx, &uses.record);
    }
}

/// The item a use of `id` uses: a constructor's struct or variant, a
/// trait's method's trait, an impl's method's trait, or `id` itself when it
/// can be an item; none for anything else, such as a module or a generic
/// parameter.
fn item_of(tcx: TyCtxt<'_>, id: DefId) -> Option<DefId> {
    match tcx.def_kind(id) {
        DefKind::Ctor(..) => item_of(tcx, tcx.parent(id)),
        DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy => {
            let container = tcx.parent(id);
            match tcx.def_kind(container) {
                DefKind::Trait => Some(container),
                DefKind::Impl { of_trait: true } => Some(tcx.impl_trait_id(container)),
                DefKind::Impl { of_trait: false } => {
                    (!matches!(tcx.def_kind(id), DefKind::AssocTy)).then_some(id)
                }
                _ => None,
            }
        }
        DefKind::Struct
        | DefKind::Enum
        | DefKind::Union
        | DefKind::Variant
        | DefKind::Field
        | DefKind::TyAlias
        | DefKind::Trait
        | DefKind::TraitAlias
        | DefKind::Fn
        | DefKind::Const
        | DefKind::Static { .. }
        | DefKind::Use => Some(id),
        _ => None,
    }
}

/// How every record names the item `id`: what it is and its path from its
/// crate's root, by its definition, never by a re-export.
fn key(tcx: TyCtxt<'_>, id: DefId) -> String {
    format!("{} {}", tcx.def_descr(id), path(tcx, id))
}

/// The path that defines `id`, from its crate's name, as every crate that
/// sees `id` names it: by its definition, whatever path printing would take
/// from the crate that prints it, such as `builder::CovenBuilder` in its
/// own crate and `coven::builder::CovenBuilder` in another. An inherent
/// impl's item goes by its type's path, `coven::builder::CovenBuilder::open`,
/// and not by the impl's place among its module's impls, which a compile of
/// the crate's tests can number otherwise.
fn path(tcx: TyCtxt<'_>, id: DefId) -> String {
    if let Some(holder) = tcx.opt_parent(id)
        && tcx.def_kind(holder) == (DefKind::Impl { of_trait: false })
        && let Some(implemented) = implemented_type(tcx, holder)
    {
        return format!("{}::{}", path(tcx, implemented), tcx.item_name(id));
    }
    format!("{}{}", tcx.crate_name(id.krate), tcx.def_path(id).to_string_no_crate_verbose())
}

/// Where `span` starts, as the report names it: the file relative to the
/// workspace's root, or as rustc names it when no file of the workspace
/// holds it, and the line.
fn place(tcx: TyCtxt<'_>, workspace: &WorkspacePolicy, span: Span) -> (String, usize) {
    let source_map = tcx.sess.source_map();
    let span = span.source_callsite();
    let line = source_map.lookup_char_pos(span.lo()).line;
    let file = workspace.relative_path(tcx, span).unwrap_or_else(|| {
        source_map.span_to_filename(span).prefer_local_unconditionally().to_string()
    });
    (file, line)
}

/// The crate's items that other crates can reach, each with its key and
/// where it is: the re-exports among them by the `use` item that makes each.
fn reachable_items(tcx: TyCtxt<'_>, workspace: &WorkspacePolicy) -> Vec<Item> {
    let visibilities = tcx.effective_visibilities(());
    let crates = WorkspaceCrates::new(workspace);
    let item = |id: LocalDefId, name: String| {
        let (file, line) = place(tcx, workspace, tcx.def_span(id));
        Item {
            key: key(tcx, id.to_def_id()),
            name,
            file,
            line,
            test_support: workspace.is_test_code(tcx, tcx.local_def_id_to_hir_id(id)),
        }
    };
    let mut items = Vec::new();
    let mut modules = Vec::new();
    for id in local_definitions(tcx) {
        if !visibilities.is_reachable(id) {
            continue;
        }
        if tcx.def_kind(id) == DefKind::Mod {
            modules.push(id);
            continue;
        }
        let is_item = item_of(tcx, id.to_def_id()) == Some(id.to_def_id())
            && tcx.def_kind(id) != DefKind::Use
            && !is_positional_field(tcx, id)
            && !named_outside_workspace(tcx, &crates, id);
        if is_item {
            let name = format!("{} {}", tcx.def_descr(id.to_def_id()), path(tcx, id.to_def_id()));
            items.push(item(id, name));
        }
    }
    let mut reexports = FxHashSet::default();
    for module in modules {
        for child in tcx.module_children_local(module) {
            if !child.vis.is_public() {
                continue;
            }
            let Some(local) = child.reexport_chain.first().and_then(|reexport| reexport.id())
            else {
                continue;
            };
            let Some(local) = local.as_local() else { continue };
            if reexports.insert(local) {
                let name = format!(
                    "re-export `{}` in {}",
                    tcx.sess.source_map().span_to_snippet(tcx.def_span(local)).unwrap_or_else(
                        |error| tcx.dcx().fatal(format!(
                            "typed lints: the unused-pub check could not read the re-export {}: \
                             {error:?}",
                            path(tcx, local.to_def_id())
                        ))
                    ),
                    path(tcx, module.to_def_id())
                );
                items.push(item(local, name));
            }
        }
    }
    items
}

/// Every definition of the crate, fields and variants among them, which
/// the crate's items (`hir_crate_items`) leave out. `TyCtxt::iter_local_def_id`
/// waits for the crate's analysis, which runs the lints, so it would wait
/// for itself.
fn local_definitions(tcx: TyCtxt<'_>) -> impl Iterator<Item = LocalDefId> {
    let count = tcx.definitions_untracked().num_definitions();
    (0..count).map(|index| LocalDefId { local_def_index: DefIndex::from_usize(index) })
}

/// Whether a macro that no crate of the workspace defines wrote the name of
/// `id`, as uniffi's `export` writes the fields of a callback's table: the
/// workspace has nothing to remove. A name someone wrote in a macro's call,
/// such as a static's in `thread_local!`, is the workspace's.
fn named_outside_workspace(tcx: TyCtxt<'_>, crates: &WorkspaceCrates<'_>, id: LocalDefId) -> bool {
    let Some(name) = tcx.def_ident_span(id) else { return false };
    name.from_expansion()
        && name
            .ctxt()
            .outer_expn_data()
            .macro_def_id
            .is_some_and(|definer| !crates.declares(tcx, definer))
}

/// Whether `id` is a field with no name, of a tuple struct or variant: a
/// constructor call and a pattern take it by its place, which names no
/// field.
fn is_positional_field(tcx: TyCtxt<'_>, id: LocalDefId) -> bool {
    if tcx.def_kind(id) != DefKind::Field {
        return false;
    }
    let holder = tcx.local_parent(id).to_def_id();
    let variant = match tcx.def_kind(holder) {
        DefKind::Variant => tcx.adt_def(tcx.parent(holder)).variant_with_id(holder),
        _ => tcx.adt_def(holder).non_enum_variant(),
    };
    variant.ctor_kind() == Some(CtorKind::Fn)
}

/// The keys of the crate's items that other programs call: a function or
/// static that keeps its symbol's name (`#[no_mangle]`, `#[export_name]`),
/// the binary's `main`, and the items the policy's `entry_points` names in
/// this crate. A row that names nothing stops the compile (`resolve_row`).
fn entry_points(
    tcx: TyCtxt<'_>,
    workspace: &WorkspacePolicy,
) -> std::collections::BTreeSet<String> {
    let mut entries = local_definitions(tcx)
        .filter(|&id| {
            matches!(tcx.def_kind(id), DefKind::Fn | DefKind::AssocFn | DefKind::Static { .. })
                && tcx.codegen_fn_attrs(id).contains_extern_indicator()
        })
        .map(LocalDefId::to_def_id)
        .chain(tcx.entry_fn(()).map(|(main, _)| main))
        .collect::<Vec<_>>();
    for row in &workspace.policy.entry_points {
        let mut found = lookup_path_str(tcx, PathNS::Type, row);
        found.extend(lookup_path_str(tcx, PathNS::Value, row));
        if found.is_empty() {
            found = resolve_row(tcx, "entry_points", row, PathNS::Value);
        }
        entries.extend(found.into_iter().filter(|id| id.is_local()));
    }
    entries.into_iter().filter_map(|id| item_of(tcx, id)).map(|id| key(tcx, id)).collect()
}

/// Writes the record beside the metadata the compile writes.
fn write(tcx: TyCtxt<'_>, record: &Record) {
    let OutFileName::Real(metadata) = tcx.output_filenames(()).path(OutputType::Metadata) else {
        tcx.dcx().fatal(
            "typed lints: the unused-pub check writes the crate's record beside its metadata \
             file, and this compile writes its metadata to the standard output",
        );
    };
    let file = record_file(&metadata);
    if let Err(error) = record.write(&file) {
        tcx.dcx().fatal(format!(
            "typed lints: the unused-pub check could not write the crate's record {}: {error}",
            file.display()
        ));
    }
}

/// The walk over the crate's code that records the workspace's items it
/// uses, one owner (an item, an impl's or a trait's item, a foreign item)
/// at a time.
struct Uses<'w, 'tcx> {
    tcx: TyCtxt<'tcx>,
    workspace: &'w WorkspacePolicy,
    crates: WorkspaceCrates<'w>,
    /// Whether this is a compile of the crate's tests.
    tests: bool,
    /// Whether the owner the walk is in is test code.
    owner_is_test: bool,
    /// The items the owner the walk is in defines: itself, what holds it,
    /// and the type of each impl among them.
    own: FxHashSet<DefId>,
    /// The type-check results of the body the walk is in.
    typeck: Option<&'tcx TypeckResults<'tcx>>,
    record: Record,
}

impl<'tcx> Uses<'_, 'tcx> {
    /// Records what the owner `owner` uses.
    fn visit_owner(&mut self, owner: OwnerId) {
        let tcx = self.tcx;
        let id = owner.def_id;
        self.owner_is_test = self.workspace.is_test_code(tcx, tcx.local_def_id_to_hir_id(id));
        self.own = std::iter::successors(Some(id.to_def_id()), |&inner| tcx.opt_parent(inner))
            .flat_map(|holder| {
                let implemented = matches!(tcx.def_kind(holder), DefKind::Impl { .. })
                    .then(|| implemented_type(tcx, holder))
                    .flatten();
                std::iter::once(holder).chain(implemented)
            })
            .collect();
        match tcx.hir_owner_node(owner) {
            OwnerNode::Item(item) => match item.kind {
                ItemKind::Use(tree) => self.import(&tree, &[]),
                _ => self.visit_item(item),
            },
            OwnerNode::ImplItem(item) => self.visit_impl_item(item),
            OwnerNode::TraitItem(item) => self.visit_trait_item(item),
            OwnerNode::ForeignItem(item) => self.visit_foreign_item(item),
            OwnerNode::Crate(_) | OwnerNode::Synthetic => {}
        }
    }

    /// Records the use of `id`, when it is an item of the workspace that the
    /// owner the walk is in does not define.
    fn uses(&mut self, id: DefId) {
        let Some(item) = item_of(self.tcx, id) else { return };
        if self.own.contains(&item) || !self.crates.declares(self.tcx, item) {
            return;
        }
        // A compile of the crate's tests numbers its `use` items by its own
        // code, cfg(test) imports among them, so its keys of the crate's own
        // re-exports could name another one.
        if self.tests && item.is_local() && self.tcx.def_kind(item) == DefKind::Use {
            return;
        }
        let key = key(self.tcx, item);
        if self.owner_is_test {
            self.record.test_uses.insert(key);
        } else {
            self.record.uses.insert(key);
        }
    }

    /// Records the re-exports the import `tree` takes, under the segments
    /// `outer` of the trees that hold it: a nested tree's path starts where
    /// its holder's ends. An import uses nothing else: the code that names
    /// what it imports does.
    fn import(&mut self, tree: &UseTree<'tcx>, outer: &[PathSegment<'tcx>]) {
        let segments = outer.iter().chain(tree.prefix.segments).copied().collect::<Vec<_>>();
        self.through_modules(&segments);
        match tree.kind {
            UseKind::Single(_) => {}
            UseKind::Glob => {
                if let Some(Res::Def(DefKind::Mod, module)) = tree.prefix.res.type_ns {
                    self.glob_import(module);
                }
            }
            UseKind::Nested { items } => {
                for (inner, _, _) in items {
                    self.import(inner, &segments);
                }
            }
        }
    }

    /// Records the uses of the re-exports a path of `segments` takes: each
    /// segment that follows one naming a module of the workspace.
    fn through_modules(&mut self, segments: &[PathSegment<'tcx>]) {
        for pair in segments.windows(2) {
            if let Res::Def(DefKind::Mod, module) = pair[0].res
                && self.crates.declares(self.tcx, module)
            {
                self.through(module, pair[1].ident.name);
            }
        }
    }

    /// Records the uses of the re-exports a path takes through `module` to
    /// its child `name`: each `use` item on the way from the child's
    /// definition.
    fn through(&mut self, module: DefId, name: Symbol) {
        let tcx = self.tcx;
        let children = match module.as_local() {
            Some(local) => tcx.module_children_local(local),
            None => tcx.module_children(module),
        };
        let reexports = children
            .iter()
            .filter(|child| child.ident.name == name)
            .flat_map(|child| child.reexport_chain.iter().filter_map(|reexport| reexport.id()))
            .collect::<Vec<_>>();
        for reexport in reexports {
            self.uses(reexport);
        }
    }

    /// Records the uses of every re-export of `module`, which a glob import
    /// brings in whole.
    fn glob_import(&mut self, module: DefId) {
        if !self.crates.declares(self.tcx, module) {
            return;
        }
        let tcx = self.tcx;
        let children = match module.as_local() {
            Some(local) => tcx.module_children_local(local),
            None => tcx.module_children(module),
        };
        let names = children.iter().map(|child| child.ident.name).collect::<Vec<_>>();
        for name in names {
            self.through(module, name);
        }
    }

    /// Records the field that the node `id` reads or matches, of the enum
    /// variant `variant` of `ty`, or of the struct or union `ty`, through
    /// any references.
    fn field(
        &mut self,
        typeck: &TypeckResults<'tcx>,
        id: HirId,
        variant: Option<DefId>,
        ty: Ty<'tcx>,
    ) {
        let Some(index) = typeck.opt_field_index(id) else { return };
        let Some(adt) = ty.peel_refs().ty_adt_def() else { return };
        let variant = match variant {
            Some(variant) => adt.variant_with_id(variant),
            None => adt.non_enum_variant(),
        };
        self.uses(variant.fields[index].did);
    }
}

impl<'tcx> Visitor<'tcx> for Uses<'_, 'tcx> {
    type NestedFilter = OnlyBodies;

    fn maybe_tcx(&mut self) -> TyCtxt<'tcx> {
        self.tcx
    }

    fn visit_nested_body(&mut self, body: BodyId) {
        let outer = self.typeck.replace(self.tcx.typeck_body(body));
        self.visit_body(self.tcx.hir_body(body));
        self.typeck = outer;
    }

    fn visit_path(&mut self, path: &Path<'tcx>, _: HirId) {
        for segment in path.segments {
            if let Res::Def(_, id) = segment.res {
                self.uses(id);
            }
        }
        self.through_modules(path.segments);
        intravisit::walk_path(self, path);
    }

    fn visit_qpath(&mut self, qpath: &'tcx QPath<'tcx>, id: HirId, _: Span) {
        if let QPath::TypeRelative(..) = qpath
            && let Some(typeck) = self.typeck
            && let Some((_, used)) = typeck.type_dependent_def(id)
        {
            self.uses(used);
        }
        intravisit::walk_qpath(self, qpath, id);
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        if let Some(typeck) = self.typeck {
            match expr.kind {
                ExprKind::MethodCall(..) => {
                    if let Some(method) = typeck.type_dependent_def_id(expr.hir_id) {
                        self.uses(method);
                    }
                }
                ExprKind::Field(base, _) => {
                    self.field(typeck, expr.hir_id, None, typeck.expr_ty_adjusted(base));
                }
                _ => {}
            }
        }
        intravisit::walk_expr(self, expr);
    }

    fn visit_pat(&mut self, pat: &'tcx Pat<'tcx>) {
        if let Some(typeck) = self.typeck
            && let PatKind::Struct(qpath, fields, _) = pat.kind
        {
            let variant = variant_of(typeck.qpath_res(&qpath, pat.hir_id));
            for field in fields {
                self.field(typeck, field.hir_id, variant, typeck.pat_ty(pat));
            }
        }
        intravisit::walk_pat(self, pat);
    }
}

/// The enum variant a struct pattern's path names, if it names one.
fn variant_of(res: Res) -> Option<DefId> {
    match res {
        Res::Def(DefKind::Variant, variant) => Some(variant),
        _ => None,
    }
}
