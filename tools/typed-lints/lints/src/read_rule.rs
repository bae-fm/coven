//! The read rule's typed lints: a read does no work SQL does. Each shape of
//! such work is a lint of its own, so a mark names the shape it keeps, and a
//! mark covers every finding of its shape in the item it sits on.
//!
//! Read code, from the policy's `read_shapes` rows:
//!
//! - every function or closure whose inputs name a read type, through
//!   references, wrappers and a generic's bounds, but not through a
//!   callback, which receives nothing: `impl Fn(&SqlReadContext)` is a
//!   callback given one. A live query counts only in a method of a type that
//!   holds one, through its fields at any depth: elsewhere code wraps or
//!   passes the query on and reads nothing;
//! - every method taking `self` of a type that holds a live query;
//! - every closure or function code passes to a method of a read type, a
//!   live query or a type that holds one, and every one it passes to a call
//!   beside a value whose type names a read type or a live query
//!   (`detail_read(query, resolve)`);
//! - every function of the crate that read code calls or passes on.
//!
//! Test code and the files the policy lists in `plumbing` are no read code.
//! A closure inside read code is part of it. What only a live query's
//! `process` runs, the closures and functions code passes to it and what
//! they reach, and no other read code reaches, may sort, filter, group,
//! count and pick among the one result `process` passes it, for display: the
//! lints find nothing there. A function other crates can call is never
//! counted so, since this compile can't see their calls.
//!
//! A function other crates can call is read code for them when their read
//! code calls or passes it on: its crate records what the lints would find
//! through it, and the later crate reports that at the call
//! (`read_rule/records.rs`). Its crate records too what the lints find on
//! what a later crate passes its parameters, which the later crate reports
//! at a call that passes a read's rows.
//!
//! The shapes of row work in read code are in `read_rule/row_work.rs`, the
//! statements read code runs in `read_rule/statements.rs`, what rows are in
//! `read_rule/rows.rs`, where a read's rows go in the crate in
//! `read_rule/row_flow.rs`, and what flows from a source in one body in
//! `read_rule/flow.rs`.

mod cutoffs;
mod flow;
mod kept_state;
mod records;
mod request_bumps;
mod row_flow;
mod row_work;
mod rows;
mod statements;

use clippy_utils::paths::PathNS;
use rustc_data_structures::fx::{FxHashMap, FxHashSet};
use rustc_hir::def::{DefKind, Res};
use rustc_hir::def_id::{DefId, LocalDefId};
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{Expr, ExprKind, HirId};
use rustc_lint::{LateContext, LateLintPass, Lint, LintId, declare_tool_lint, impl_lint_pass};
use rustc_middle::ty::{self, Instance, InstanceKind, Ty, TyCtxt, TypingEnv};

use crate::owner_rules::impl_type;
use crate::owners::TypeSet;
use crate::workspace_bodies::earlier_definitions;
use crate::workspace_policy::{WorkspaceCrates, WorkspacePolicy, resolve_row};
use flow::Origin;
use owner_construction_policy::ReadShapes;
use records::{RecordedFunction, Records, Reporter};
use row_flow::RowFlow;
use rows::{Mappers, RowTypes};

/// The crates whose functions do work SQL does, and pass on what they are
/// given.
const LIBRARIES: [&str; 5] = ["core", "alloc", "std", "itertools", "indexmap"];

/// Whether `id` is defined in the standard library, itertools or indexmap.
fn is_library(tcx: TyCtxt<'_>, id: DefId) -> bool {
    LIBRARIES.contains(&tcx.crate_name(id.krate).as_str())
}

/// The typeck results of the body the node `node` is in. A nested constant,
/// such as an array length, is a body with results of its own, so a check asks
/// for them where it reads a node and keeps none for the bodies it walks.
fn typeck_at<'tcx>(tcx: TyCtxt<'tcx>, node: HirId) -> &'tcx ty::TypeckResults<'tcx> {
    tcx.typeck(tcx.hir_enclosing_body_owner(node))
}

/// The function a call or a method call runs, when the compile resolves it.
fn callee(tcx: TyCtxt<'_>, expr: &Expr<'_>) -> Option<DefId> {
    let typeck = typeck_at(tcx, expr.hir_id);
    match expr.kind {
        ExprKind::Call(function, _) => match function.kind {
            ExprKind::Path(ref qpath) => typeck.qpath_res(qpath, function.hir_id).opt_def_id(),
            _ => None,
        },
        ExprKind::MethodCall(..) => typeck.type_dependent_def_id(expr.hir_id),
        _ => None,
    }
}

/// The function or method a call runs: `callee`, without the constructors of
/// tuple structs and variants.
fn called_function(tcx: TyCtxt<'_>, expr: &Expr<'_>) -> Option<DefId> {
    callee(tcx, expr).filter(|&id| matches!(tcx.def_kind(id), DefKind::Fn | DefKind::AssocFn))
}

/// The function a call of `callee`, with the generic arguments of the node
/// `args_of`, runs: a trait method's impl when the arguments say which.
fn resolve_callee<'tcx>(
    tcx: TyCtxt<'tcx>,
    typing_env: TypingEnv<'tcx>,
    callee: DefId,
    args_of: HirId,
) -> DefId {
    let args = typeck_at(tcx, args_of).node_args(args_of);
    if tcx.trait_of_assoc(callee).is_some()
        && args.len() == tcx.generics_of(callee).count()
        && let Ok(Some(instance)) = Instance::try_resolve(tcx, typing_env, callee, args)
        && let InstanceKind::Item(implemented) = instance.def
    {
        return implemented;
    }
    callee
}

/// The method of the standard library, itertools or indexmap that the
/// method call `expr` runs.
fn library_method(tcx: TyCtxt<'_>, expr: &Expr<'_>) -> Option<DefId> {
    typeck_at(tcx, expr.hir_id)
        .type_dependent_def_id(expr.hir_id)
        .filter(|&callee| is_library(tcx, callee))
}

/// Whether `ty` is, or holds through its type arguments, references,
/// pointers, slices, arrays or tuples, a struct, enum or union that `test`
/// picks: no callback, which holds none of what it is given.
fn names_adt(ty: Ty<'_>, test: &impl Fn(DefId) -> bool) -> bool {
    match ty.kind() {
        ty::Adt(adt, args) => test(adt.did()) || args.types().any(|inner| names_adt(inner, test)),
        ty::Ref(_, inner, _) | ty::RawPtr(inner, _) | ty::Slice(inner) | ty::Array(inner, _) => {
            names_adt(*inner, test)
        }
        ty::Tuple(items) => items.iter().any(|inner| names_adt(inner, test)),
        _ => false,
    }
}

/// The help a finding gives: the rule, and `what` it asks.
fn help(rows: &ReadShapes, what: &str) -> &'static str {
    Box::leak(format!("{}: {what}", rows.rule).into_boxed_str())
}

/// The closure or function an argument is, when it is code a callee may run:
/// a closure, or the path of a function.
fn callback(tcx: TyCtxt<'_>, argument: &Expr<'_>) -> Option<DefId> {
    match argument.kind {
        ExprKind::Closure(closure) => Some(closure.def_id.to_def_id()),
        ExprKind::AddrOf(_, _, inner) => callback(tcx, inner),
        ExprKind::Path(ref qpath) => {
            match typeck_at(tcx, argument.hir_id).qpath_res(qpath, argument.hir_id) {
                Res::Def(DefKind::Fn | DefKind::AssocFn, id) => Some(id),
                _ => None,
            }
        }
        _ => None,
    }
}

macro_rules! shape_lints {
    ($($lint:ident, $what:literal;)*) => {
        $(
            declare_tool_lint! {
                #[doc = $what]
                pub clippy::$lint,
                Warn,
                $what,
                report_in_external_macro: true
            }
        )*

        /// The read rule's lints, one for each shape.
        pub(crate) const READ_RULE_LINTS: &[&rustc_lint::Lint] = &[$($lint),*];
    };
}

shape_lints! {
    READ_SORT, "read code sorts a read's rows";
    READ_FILTER, "read code filters a read's rows";
    READ_GROUP, "read code groups a read's rows";
    READ_AGGREGATE, "read code counts, sums or picks the greatest of a read's rows";
    READ_PICK, "read code picks among a read's rows";
    READ_JOIN, "read code joins a read's rows to another's by a key or place";
    READ_LENGTH_BRANCH, "read code branches on how many rows a read returned";
    READ_DROP_ROW, "read code drops a row when an optional column is empty";
    READ_QUERY_PER_ROW, "read code runs a statement once for each row";
    READ_KEYED_STATEMENT, "read code runs a statement keyed by what an earlier one returned";
    READ_KEPT_STATE, "read code keeps state between reads";
    READ_CUTOFF, "read code picks between two paths by comparing against a limit";
    READ_REQUEST_BUMP, "code adds one to a live query's request to run the query again";
}

/// The lint's pass: the policy's read rule, when the workspace has one.
pub(crate) enum ReadRule {
    /// The crate's workspace has no policy, or one that states no read rule:
    /// the crate's compile writes an empty record.
    Unstated,
    /// The crate is checked against the workspace's read rule.
    Checked(Box<Setup>),
}

impl_lint_pass!(ReadRule => [
    READ_SORT, READ_FILTER, READ_GROUP, READ_AGGREGATE, READ_PICK, READ_JOIN,
    READ_LENGTH_BRANCH, READ_DROP_ROW, READ_QUERY_PER_ROW, READ_KEYED_STATEMENT, READ_KEPT_STATE,
    READ_CUTOFF, READ_REQUEST_BUMP
]);

/// The read rule's rows, resolved in the compile.
pub(crate) struct Setup {
    workspace: &'static WorkspacePolicy,
    rows: &'static ReadShapes,
    /// The help a row work finding gives: the rule, and what to do instead.
    row_work_help: &'static str,
    /// The help a statement's finding gives.
    statement_help: &'static str,
    /// The help a kept-state finding gives.
    kept_help: &'static str,
    /// The help a cutoff's finding gives.
    cutoff_help: &'static str,
    /// The help a request bump's finding gives.
    bump_help: &'static str,
    read_types: FxHashSet<DefId>,
    live_types: FxHashSet<DefId>,
    statement_rows: FxHashSet<DefId>,
    column_values: FxHashSet<DefId>,
    value_streams: FxHashSet<DefId>,
    request_queries: FxHashSet<DefId>,
}

impl ReadRule {
    pub(crate) fn new(tcx: TyCtxt<'_>, workspace: Option<&'static WorkspacePolicy>) -> Self {
        let Some((workspace, rows)) = workspace
            .and_then(|workspace| Some((workspace, workspace.policy.read_shapes.as_ref()?)))
        else {
            return Self::Unstated;
        };
        let resolve = |row: &str, paths: &std::collections::BTreeSet<String>| {
            paths
                .iter()
                .flat_map(|path| resolve_row(tcx, row, path, PathNS::Type))
                .collect::<FxHashSet<_>>()
        };
        let live_types = resolve("read_shapes.live_query_types", &rows.live_query_types);
        let mut read_types = resolve("read_shapes.read_types", &rows.read_types);
        read_types.extend(live_types.iter().copied());
        Self::Checked(Box::new(Setup {
            workspace,
            rows,
            row_work_help: help(
                rows,
                "the statement filters, sorts, joins, groups, counts and sums, in the same \
                 query or its own live query beside it; a read returns what the screen shows",
            ),
            statement_help: help(
                rows,
                "one statement reads what the read needs, with a join or a subquery, instead \
                 of a statement for each row or for each key an earlier statement returned",
            ),
            kept_help: help(
                rows,
                "a read starts from the database every time; it keeps nothing between reads",
            ),
            cutoff_help: help(
                rows,
                "a read has one path; the statement picks what it returns, with no limit \
                 that picks between two",
            ),
            bump_help: help(
                rows,
                "a live query runs again when what it read changes; nothing counts up to \
                 make it run",
            ),
            read_types,
            live_types,
            statement_rows: resolve("read_shapes.statement_rows", &rows.statement_rows),
            column_values: resolve("read_shapes.column_values", &rows.column_values),
            value_streams: resolve("read_shapes.value_stream_types", &rows.value_stream_types),
            request_queries: resolve("read_shapes.request_query_types", &rows.request_query_types),
        }))
    }
}

impl Setup {
    /// The help a finding of `lint` gives: the rule, and what to do instead.
    fn help(&self, lint: &'static Lint) -> &'static str {
        let lint = LintId::of(lint);
        if lint == LintId::of(READ_QUERY_PER_ROW) || lint == LintId::of(READ_KEYED_STATEMENT) {
            self.statement_help
        } else if lint == LintId::of(READ_KEPT_STATE) {
            self.kept_help
        } else if lint == LintId::of(READ_CUTOFF) {
            self.cutoff_help
        } else if lint == LintId::of(READ_REQUEST_BUMP) {
            self.bump_help
        } else {
            self.row_work_help
        }
    }
}

impl<'tcx> LateLintPass<'tcx> for ReadRule {
    fn check_crate(&mut self, cx: &LateContext<'tcx>) {
        let tcx = cx.tcx;
        let setup = match self {
            Self::Unstated => return records::write(tcx, &[]),
            Self::Checked(setup) => setup,
        };
        let mappers = Mappers {
            tcx,
            statement_rows: &setup.statement_rows,
            column_values: &setup.column_values,
        };
        let rows = RowTypes::of(
            &mappers,
            &WorkspaceCrates::new(setup.workspace),
            tcx.hir_body_owners()
                .map(LocalDefId::to_def_id)
                .chain(earlier_definitions(setup.workspace, tcx, "clippy::read_sort"))
                .filter(|&id| !setup.workspace.is_test_definition(tcx, id)),
        );
        let search = Search::new(setup, tcx);
        let code = search.read_code();
        let kept_types =
            TypeSet::resolve(tcx, "read_shapes.kept_state_types", &setup.rows.kept_state_types);
        let kept = kept_state::Kept::new(&search, &kept_types, &setup.value_streams);
        let records = Records::new(tcx);
        let row_flow = RowFlow::of(&search, &records, &code.exported);
        // Checks the unit, but the closures of `passed_over` in it, and the
        // closures of `reported` for kept state: what only a live query's
        // `process` runs may work on the rows, but keeps no state.
        let check_unit = |unit: LocalDefId,
                          passed_over: &FxHashSet<LocalDefId>,
                          reported: &FxHashSet<LocalDefId>| {
            let reporter = Reporter::keep(tcx, setup);
            let root = tcx.typeck_root_def_id(unit.to_def_id()).expect_local();
            row_flow.in_body(root, |flow| {
                row_work::check(tcx, &rows, &mappers, flow, unit, passed_over, &reporter);
                records::check_calls(&search, &records, flow, unit, passed_over, &reporter);
            });
            statements::check(&search, &mappers, unit, passed_over, &reporter);
            cutoffs::check(&search, unit, passed_over, &reporter);
            kept.read_code(unit, reported, &reporter);
            reporter.into_found()
        };
        let diagnostics = Reporter::diagnostics(tcx, setup);
        kept.holders(&diagnostics);
        // What read code does to what a read returned is the crate's to
        // report; what it does to what a later crate passes a parameter is
        // that crate's, at its call.
        let mut found = Vec::new();
        for &unit in &code.top {
            let unit_found = check_unit(unit, &code.process_only, &FxHashSet::default());
            for finding in unit_found.iter().filter(|finding| finding.origins.has(Origin::Read)) {
                diagnostics.emit(finding);
            }
            found.extend(
                unit_found.into_iter().filter(|finding| !finding.origins.has(Origin::Read)),
            );
        }
        for &closure in &code.kept_by_live_queries {
            kept.captures(closure, &diagnostics);
        }
        request_bumps::check(&search, &setup.request_queries, &diagnostics);

        let helper_found = code
            .helper_top
            .iter()
            .map(|&unit| (unit, check_unit(unit, &code.helper_passed_over, &code.read)))
            .collect::<FxHashMap<_, _>>();
        let helpers = code.helpers.iter().cloned().collect::<FxHashMap<_, _>>();
        let functions = code
            .exported
            .iter()
            .filter_map(|&function| {
                let reached = helpers.get(&function).into_iter().flatten();
                let mut findings = reached
                    .flat_map(|unit| &helper_found[unit])
                    .chain(&found)
                    .chain(
                        helper_found
                            .values()
                            .flatten()
                            .filter(|finding| !finding.origins.has(Origin::Read)),
                    )
                    .flat_map(|finding| finding.recorded_for(function))
                    .collect::<Vec<_>>();
                findings.sort();
                findings.dedup();
                let returns_rows = row_flow.returns(function);
                (returns_rows || !findings.is_empty())
                    .then_some((function, RecordedFunction { returns_rows, findings }))
            })
            .collect::<Vec<_>>();
        records::write(tcx, &functions);
    }
}

/// The crate's read code: the units to check, none inside another, and the
/// closures and functions only a live query's `process` runs; and the code
/// that is read code only for the later crates whose read code calls it.
struct ReadCode {
    /// Every unit of read code.
    read: FxHashSet<LocalDefId>,
    top: Vec<LocalDefId>,
    process_only: FxHashSet<LocalDefId>,
    /// The closures code passes to a method of a live query, which keeps
    /// them between reads.
    kept_by_live_queries: Vec<LocalDefId>,
    /// Each function other crates can call that no read code of the crate
    /// reaches, with the units of `helper_top` it reaches.
    helpers: Vec<(LocalDefId, Vec<LocalDefId>)>,
    /// The units, none inside another or inside read code, that those
    /// functions reach and no read code of the crate reaches.
    helper_top: Vec<LocalDefId>,
    /// The closures the checks of `helper_top` pass over: those only a live
    /// query's `process` runs when those functions are read code, and those
    /// that are read code of the crate, which the crate checks as read code.
    helper_passed_over: FxHashSet<LocalDefId>,
    /// Every function other crates can call, read code or not.
    exported: Vec<LocalDefId>,
}

/// What the search for read code knows of the crate.
struct Search<'s, 'tcx> {
    setup: &'s Setup,
    tcx: TyCtxt<'tcx>,
    /// The functions and closures that may be read code: production code
    /// outside the plumbing.
    candidates: FxHashSet<LocalDefId>,
    /// The types that hold a live query, by definition, as found so far.
    holders: std::cell::RefCell<FxHashMap<DefId, bool>>,
    workspace_crates: WorkspaceCrates<'s>,
}

impl<'s, 'tcx> Search<'s, 'tcx> {
    fn new(setup: &'s Setup, tcx: TyCtxt<'tcx>) -> Self {
        let candidates = tcx
            .hir_body_owners()
            .filter(|&id| {
                matches!(tcx.def_kind(id), DefKind::Fn | DefKind::AssocFn | DefKind::Closure)
            })
            .collect::<Vec<_>>();
        let mut search = Self {
            setup,
            tcx,
            candidates: FxHashSet::default(),
            holders: std::cell::RefCell::default(),
            workspace_crates: WorkspaceCrates::new(setup.workspace),
        };
        search.candidates = candidates.into_iter().filter(|&id| search.is_production(id)).collect();
        search
    }

    fn read_code(&self) -> ReadCode {
        let tcx = self.tcx;
        let mut seeds = Vec::new();
        let mut process_seeds = Vec::new();
        let mut kept_by_live_queries = Vec::new();
        let mut edges: FxHashMap<LocalDefId, Vec<LocalDefId>> = FxHashMap::default();
        for &body in &self.candidates {
            if self.takes_read(body) || self.is_holder_method(body) {
                seeds.push(body);
            }
            let found = self.walk(body);
            seeds.extend(found.passed);
            process_seeds.extend(found.processed);
            kept_by_live_queries
                .extend(found.kept.into_iter().filter(|closure| self.candidates.contains(closure)));
            edges.insert(body, found.reached);
        }
        let mut children: FxHashMap<LocalDefId, Vec<LocalDefId>> = FxHashMap::default();
        for &body in &self.candidates {
            if tcx.def_kind(body) == DefKind::Closure {
                children.entry(tcx.local_parent(body)).or_default().push(body);
            }
        }
        let reach = |from: Vec<LocalDefId>| {
            let mut reached = FxHashSet::default();
            let mut pending = from;
            while let Some(unit) = pending.pop() {
                if !self.candidates.contains(&unit) || !reached.insert(unit) {
                    continue;
                }
                let mut inside = vec![unit];
                while let Some(body) = inside.pop() {
                    pending.extend(edges.get(&body).into_iter().flatten().copied());
                    inside.extend(children.get(&body).into_iter().flatten().copied());
                }
            }
            reached
        };
        let general = reach(seeds);
        let processed = reach(process_seeds);
        let exported = tcx.effective_visibilities(());
        let process_only = processed
            .into_iter()
            .filter(|unit| !general.contains(unit) && !exported.is_exported(*unit))
            .collect::<FxHashSet<_>>();
        let inside = |unit: LocalDefId, units: &FxHashSet<LocalDefId>| {
            std::iter::successors(tcx.opt_local_parent(unit), |&item| tcx.opt_local_parent(item))
                .any(|item| units.contains(&item))
        };
        let mut top =
            general.iter().copied().filter(|&unit| !inside(unit, &general)).collect::<Vec<_>>();
        top.sort_by_key(|unit| tcx.def_span(*unit));

        let mut every_exported = self
            .candidates
            .iter()
            .copied()
            .filter(|&unit| {
                matches!(tcx.def_kind(unit), DefKind::Fn | DefKind::AssocFn)
                    && exported.is_reachable(unit)
            })
            .collect::<Vec<_>>();
        every_exported.sort_by_key(|unit| tcx.def_span(*unit));
        let reached = every_exported
            .iter()
            .copied()
            .filter(|unit| !general.contains(unit))
            .map(|function| {
                let units = reach(vec![function])
                    .into_iter()
                    .filter(|unit| !general.contains(unit) && !inside(*unit, &general))
                    .collect::<FxHashSet<_>>();
                (function, units)
            })
            .collect::<Vec<_>>();
        let helper_units = reached.iter().flat_map(|(_, units)| units.iter().copied()).collect();
        let mut helper_top = reached
            .iter()
            .flat_map(|(_, units)| units.iter().copied())
            .filter(|&unit| !inside(unit, &helper_units))
            .collect::<FxHashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        helper_top.sort_by_key(|unit| tcx.def_span(*unit));
        let helpers = reached
            .into_iter()
            .map(|(function, units)| {
                let reached_top =
                    helper_top.iter().copied().filter(|unit| units.contains(unit)).collect();
                (function, reached_top)
            })
            .collect();
        let helper_passed_over = process_only
            .iter()
            .copied()
            .filter(|unit| !helper_units.contains(unit))
            .chain(general.iter().copied())
            .collect();
        ReadCode {
            read: general,
            top,
            process_only,
            kept_by_live_queries,
            helpers,
            helper_top,
            helper_passed_over,
            exported: every_exported,
        }
    }

    /// Whether a function or closure takes a read value: its inputs name a
    /// read type, or a live query in a method of a type that holds one.
    fn takes_read(&self, body: LocalDefId) -> bool {
        let tcx = self.tcx;
        let Some((inputs, _)) = rows::signature(tcx, body.to_def_id()) else {
            return false;
        };
        let root = tcx.typeck_root_def_id(body.to_def_id());
        let bounds = tcx.param_env(root);
        let holder_method = tcx
            .opt_associated_item(root)
            .and_then(|_| impl_type(tcx, root))
            .is_some_and(|owner| self.holds_live(owner));
        inputs.into_iter().any(|input| {
            let (read, live) = self.names_read(input, bounds);
            read || (live && holder_method)
        })
    }

    /// Whether `ty` names a read type that is no live query, and whether it
    /// names a live query, through references, wrappers, trait objects and
    /// the bounds of a generic, but not through a callback.
    fn names_read(&self, ty: Ty<'tcx>, bounds: ty::ParamEnv<'tcx>) -> (bool, bool) {
        let tcx = self.tcx;
        let setup = self.setup;
        let named = |id: DefId| {
            (
                setup.read_types.contains(&id) && !setup.live_types.contains(&id),
                setup.live_types.contains(&id),
            )
        };
        let or = |a: (bool, bool), b: (bool, bool)| (a.0 || b.0, a.1 || b.1);
        match ty.kind() {
            ty::Adt(adt, args) => args
                .types()
                .map(|inner| self.names_read(inner, bounds))
                .fold(named(adt.did()), or),
            ty::Ref(_, inner, _) | ty::RawPtr(inner, _) | ty::Slice(inner) | ty::Array(inner, _) => {
                self.names_read(*inner, bounds)
            }
            ty::Tuple(items) => {
                items.iter().map(|inner| self.names_read(inner, bounds)).fold((false, false), or)
            }
            ty::Dynamic(predicates, ..) => {
                predicates.principal_def_id().map_or((false, false), |principal| {
                    if tcx.fn_trait_kind_from_def_id(principal).is_some() {
                        (false, false)
                    } else {
                        named(principal)
                    }
                })
            }
            ty::Param(param) => bounds
                .caller_bounds()
                .filter_map(|clause| clause.as_trait_clause())
                .filter(|clause| {
                    matches!(clause.self_ty().skip_binder().kind(), ty::Param(bound) if bound == param)
                })
                .map(|clause| named(clause.def_id()))
                .fold((false, false), or),
            _ => (false, false),
        }
    }

    /// Whether `ty` names a read type or a live query, under `bounds`.
    fn names_read_value(&self, ty: Ty<'tcx>, bounds: ty::ParamEnv<'tcx>) -> bool {
        let (read, live) = self.names_read(ty, bounds);
        read || live
    }

    /// Whether a function is a method taking `self` of a type that holds a
    /// live query.
    fn is_holder_method(&self, body: LocalDefId) -> bool {
        let tcx = self.tcx;
        tcx.opt_associated_item(body.to_def_id()).is_some_and(|item| item.is_method())
            && impl_type(tcx, body.to_def_id()).is_some_and(|owner| self.holds_live(owner))
    }

    /// Whether the type `adt` is a live query or holds one, through its
    /// fields at any depth through the workspace's types.
    fn holds_live(&self, adt: DefId) -> bool {
        self.holds(adt, &|id| self.setup.live_types.contains(&id), &self.holders)
    }

    /// Whether the type `adt` is one `target` picks or holds one, through its
    /// fields at any depth through the workspace's types, with what is found
    /// so far in `known`.
    fn holds(
        &self,
        adt: DefId,
        target: &dyn Fn(DefId) -> bool,
        known: &std::cell::RefCell<FxHashMap<DefId, bool>>,
    ) -> bool {
        if target(adt) {
            return true;
        }
        if let Some(&found) = known.borrow().get(&adt) {
            return found;
        }
        if !self.is_workspace(adt)
            || !matches!(self.tcx.def_kind(adt), DefKind::Struct | DefKind::Enum | DefKind::Union)
        {
            return false;
        }
        known.borrow_mut().insert(adt, false);
        let tcx = self.tcx;
        let identity = ty::GenericArgs::identity_for_item(tcx, adt);
        let holds = tcx.adt_def(adt).all_fields().any(|field| {
            names_adt(field.ty(tcx, identity).skip_norm_wip(), &|inner| {
                self.holds(inner, target, known)
            })
        });
        known.borrow_mut().insert(adt, holds);
        holds
    }

    /// Whether `item`, a definition of the crate, is production code outside
    /// the read plumbing.
    fn is_production(&self, item: LocalDefId) -> bool {
        let tcx = self.tcx;
        !self.setup.workspace.is_test_code(tcx, tcx.local_def_id_to_hir_id(item))
            && self
                .setup
                .workspace
                .relative_path(tcx, tcx.def_span(item))
                .is_some_and(|path| !self.setup.rows.is_plumbing(&path))
    }

    /// Whether a value of `ty` is a read value or holds a live query: what a
    /// method's callbacks read through.
    fn reads_through(&self, ty: Ty<'tcx>) -> bool {
        let ty = ty.peel_refs();
        match ty.kind() {
            ty::Adt(adt, args) => {
                self.setup.read_types.contains(&adt.did())
                    || self.holds_live(adt.did())
                    || (self.tcx.is_lang_item(adt.did(), rustc_attr_ir::LangItem::OwnedBox)
                        || matches!(
                            self.tcx.get_diagnostic_name(adt.did()),
                            Some(rustc_span::sym::Arc | rustc_span::sym::Rc)
                        ))
                        && self.reads_through(args.type_at(0))
            }
            ty::Dynamic(predicates, ..) => predicates
                .principal_def_id()
                .is_some_and(|principal| self.setup.read_types.contains(&principal)),
            _ => false,
        }
    }

    /// Whether the definition is the workspace's.
    fn is_workspace(&self, id: DefId) -> bool {
        self.workspace_crates.declares(self.tcx, id)
    }

    /// What one body's own code passes and calls: its nested closures are
    /// bodies of their own.
    fn walk(&self, body: LocalDefId) -> Walked {
        let tcx = self.tcx;
        let root = tcx.typeck_root_def_id(body.to_def_id());
        let mut walker = Walker {
            search: self,
            typing_env: TypingEnv::post_analysis(tcx, root),
            bounds: tcx.param_env(root),
            found: Walked::default(),
        };
        walker.visit_expr(tcx.hir_body_owned_by(body).value);
        walker.found
    }
}

/// What a body passes and calls.
#[derive(Default)]
struct Walked {
    /// The closures and functions it passes to read code's places.
    passed: Vec<LocalDefId>,
    /// The ones it passes to a live query's `process`.
    processed: Vec<LocalDefId>,
    /// The closures it passes to a method of a live query.
    kept: Vec<LocalDefId>,
    /// The functions of the crate it calls or passes on.
    reached: Vec<LocalDefId>,
}

struct Walker<'w, 's, 'tcx> {
    search: &'w Search<'s, 'tcx>,
    typing_env: TypingEnv<'tcx>,
    /// The bounds of the generics the body sees.
    bounds: ty::ParamEnv<'tcx>,
    found: Walked,
}

impl<'tcx> Walker<'_, '_, 'tcx> {
    /// The closure or crate function an argument is, when it is code a callee
    /// may run.
    fn code(&self, argument: &Expr<'tcx>) -> Option<LocalDefId> {
        callback(self.search.tcx, argument).and_then(DefId::as_local)
    }

    /// The crate function a call runs, resolving a trait's implementation
    /// with the call's generic arguments.
    fn resolved(&self, expr: &Expr<'tcx>) -> Option<LocalDefId> {
        let id = callee(self.search.tcx, expr)?;
        if !matches!(self.search.tcx.def_kind(id), DefKind::Fn | DefKind::AssocFn) {
            return None;
        }
        let args_of = match expr.kind {
            ExprKind::Call(function, _) => function.hir_id,
            _ => expr.hir_id,
        };
        resolve_callee(self.search.tcx, self.typing_env, id, args_of).as_local()
    }
}

impl<'tcx> Visitor<'tcx> for Walker<'_, '_, 'tcx> {
    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        match expr.kind {
            ExprKind::MethodCall(segment, receiver, arguments, _) => {
                let typeck = typeck_at(self.search.tcx, expr.hir_id);
                let through = self.search.reads_through(typeck.expr_ty(receiver));
                let live = typeck
                    .expr_ty(receiver)
                    .peel_refs()
                    .ty_adt_def()
                    .is_some_and(|adt| self.search.setup.live_types.contains(&adt.did()));
                let process = live && segment.ident.name.as_str() == "process";
                let beside = arguments
                    .iter()
                    .chain([receiver])
                    .any(|value| self.names_read_value(typeck.expr_ty(value)));
                for argument in arguments {
                    if live && let ExprKind::Closure(closure) = argument.kind {
                        self.found.kept.push(closure.def_id);
                    }
                    if let Some(code) = self.code(argument) {
                        if process {
                            self.found.processed.push(code);
                        } else if through || beside {
                            self.found.passed.push(code);
                        }
                        self.found.reached.push(code);
                    }
                }
            }
            ExprKind::Call(_, arguments) => {
                let typeck = typeck_at(self.search.tcx, expr.hir_id);
                let beside =
                    arguments.iter().any(|value| self.names_read_value(typeck.expr_ty(value)));
                for argument in arguments {
                    if let Some(code) = self.code(argument) {
                        if beside {
                            self.found.passed.push(code);
                        }
                        self.found.reached.push(code);
                    }
                }
            }
            ExprKind::Path(_) => {
                if let Some(code) = self.code(expr) {
                    self.found.reached.push(code);
                }
            }
            _ => {}
        }
        if let Some(local) = self.resolved(expr) {
            self.found.reached.push(local);
        }
        intravisit::walk_expr(self, expr);
    }
}

impl<'tcx> Walker<'_, '_, 'tcx> {
    /// Whether a value of `ty` is a read value or a live query, which a
    /// callback passed beside it runs on.
    fn names_read_value(&self, ty: Ty<'tcx>) -> bool {
        self.search.names_read_value(ty, self.bounds)
    }
}
