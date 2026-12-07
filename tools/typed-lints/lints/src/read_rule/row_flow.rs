//! Where what a read returns goes in the crate, so that a value holds a
//! read's rows only when it came from what a read returned (`rows.rs`).
//!
//! A body's sources are the calls that read: a call of a function that takes
//! a read value or a live query and returns none, and a call of a function
//! that returns what a read returned, of the crate or, by its record, of an
//! earlier crate (`records.rs`). The parameters of a closure that code passes
//! beside a read value or a live query, or to one's method, receive what it
//! read. What a source returns spreads as `Spread::Made` says, so a value
//! made of a read's rows, such as what a function parses from a JSON column
//! of a row, carries them too.
//!
//! Across the crate, to a fixed point:
//!
//! - a parameter of a function holds what the crate's calls pass it, so a
//!   helper given a read's rows works on them, and a function a caller asks
//!   with keys of its own does not;
//! - a function whose result carries what a read returned returns a read's
//!   rows, so its call is a source;
//! - a parameter of a function other crates can call also holds what those
//!   crates pass it, as the origin `Origin::Parameter`: a finding that comes
//!   from it is the later crate's, at a call that passes it a read's rows
//!   (`records.rs`).

use rustc_data_structures::fx::{FxHashMap, FxHashSet};
use rustc_hir::def::DefKind;
use rustc_hir::def_id::{DefId, LocalDefId};
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{Expr, ExprKind, HirId};
use rustc_middle::hir::nested_filter::OnlyBodies;
use rustc_middle::ty::{self, TyCtxt, TypeckResults, TypingEnv};

use super::flow::{Flow, Origin, Origins, Spread};
use super::records::Records;
use super::{Search, callback, callee, resolve_callee};

/// Where a read's rows go in the crate.
pub(super) struct RowFlow<'a, 's, 'tcx> {
    search: &'a Search<'s, 'tcx>,
    records: &'a Records<'tcx>,
    /// What each parameter of the crate's functions holds, by the function
    /// and the parameter's place among its inputs.
    parameters: FxHashMap<(LocalDefId, usize), Origins>,
    /// The functions of the crate that return what a read returned.
    returns: FxHashSet<LocalDefId>,
}

impl<'a, 's, 'tcx> RowFlow<'a, 's, 'tcx> {
    /// Where a read's rows go among the crate's production functions, with
    /// the parameters of `exported`, which other crates can call, holding
    /// what those crates pass them.
    pub(super) fn of(
        search: &'a Search<'s, 'tcx>,
        records: &'a Records<'tcx>,
        exported: &[LocalDefId],
    ) -> Self {
        let tcx = search.tcx;
        let mut parameters = FxHashMap::default();
        for &function in exported {
            let count = tcx.hir_body_owned_by(function).params.len();
            for place in 0..count {
                parameters
                    .insert((function, place), Origins::of(Origin::Parameter(function, place)));
            }
        }
        let mut flow = Self { search, records, parameters, returns: FxHashSet::default() };
        let mut functions = search
            .candidates
            .iter()
            .copied()
            .filter(|&body| matches!(tcx.def_kind(body), DefKind::Fn | DefKind::AssocFn))
            .collect::<Vec<_>>();
        functions.sort_by_key(|body| tcx.def_span(*body));
        loop {
            let mut changed = false;
            for &function in &functions {
                let (passed, returns) = flow.in_body(function, |body| {
                    let typeck = tcx.typeck(function);
                    let mut passes = Passes {
                        flow: &flow,
                        body,
                        typeck,
                        typing_env: TypingEnv::post_analysis(tcx, function),
                        bounds: tcx.param_env(function),
                        passed: Vec::new(),
                    };
                    let value = tcx.hir_body_owned_by(function).value;
                    passes.visit_expr(value);
                    let returns = returned(tcx, function)
                        .into_iter()
                        .any(|value| body.origins(value).has(Origin::Read));
                    (passes.passed, returns)
                });
                for (parameter, origins) in passed {
                    changed |= flow.parameters.entry(parameter).or_default().add(&origins);
                }
                if returns {
                    changed |= flow.returns.insert(function);
                }
            }
            if !changed {
                return flow;
            }
        }
    }

    /// Whether the crate's function returns what a read returned.
    pub(super) fn returns(&self, function: LocalDefId) -> bool {
        self.returns.contains(&function)
    }

    /// Runs `then` on the flow of what a read returns in the body of `root`,
    /// a function or another body that is no closure, its closures included.
    pub(super) fn in_body<R>(
        &self,
        root: LocalDefId,
        then: impl FnOnce(&Flow<'_, 'tcx>) -> R,
    ) -> R {
        let tcx = self.search.tcx;
        let typeck = tcx.typeck(root);
        let bounds = tcx.param_env(root);
        let body = tcx.hir_body_owned_by(root);
        let mut held: FxHashMap<HirId, Origins> = FxHashMap::default();
        for (place, parameter) in body.params.iter().enumerate() {
            if let Some(origins) = self.parameters.get(&(root, place)) {
                parameter.pat.each_binding(|_, local, _, _| {
                    held.entry(local).or_default().add(origins);
                });
            }
        }
        let mut given = Given { search: self.search, typeck, bounds, held: &mut held };
        given.visit_expr(body.value);
        let typing_env = TypingEnv::post_analysis(tcx, root);
        let source = |expr: &Expr<'tcx>| self.source(typeck, typing_env, bounds, expr);
        let flow = Flow::from_locals(tcx, typeck, body.value, Spread::Made, &source, held);
        then(&flow)
    }

    /// What a read returned, when the expression is a call that reads.
    fn source(
        &self,
        typeck: &'tcx TypeckResults<'tcx>,
        typing_env: TypingEnv<'tcx>,
        bounds: ty::ParamEnv<'tcx>,
        expr: &Expr<'tcx>,
    ) -> Origins {
        let tcx = self.search.tcx;
        let Some(called) = callee(typeck, expr) else { return Origins::default() };
        if !matches!(tcx.def_kind(called), DefKind::Fn | DefKind::AssocFn) {
            return Origins::default();
        }
        let resolved = resolve_callee(tcx, typeck, typing_env, called, args_of(expr));
        let reads =
            self.takes_read(called) && !self.search.names_read_value(typeck.expr_ty(expr), bounds);
        let returns = match resolved.as_local() {
            Some(local) => self.returns.contains(&local),
            None => {
                self.search.is_workspace(resolved)
                    && self.records.of(resolved).is_some_and(|record| record.returns_rows)
            }
        };
        if reads || returns { Origins::read() } else { Origins::default() }
    }

    /// Whether the function's inputs name a read type or a live query.
    fn takes_read(&self, function: DefId) -> bool {
        let tcx = self.search.tcx;
        let bounds = tcx.param_env(function);
        tcx.fn_sig(function)
            .instantiate_identity()
            .skip_norm_wip()
            .skip_binder()
            .inputs()
            .iter()
            .any(|&input| self.search.names_read_value(input, bounds))
    }
}

/// The values a function returns: its body's value, the value of the body an
/// `async fn` returns, and each `return`'s value outside closures.
fn returned<'tcx>(tcx: TyCtxt<'tcx>, function: LocalDefId) -> Vec<&'tcx Expr<'tcx>> {
    let mut value = tcx.hir_body_owned_by(function).value;
    if let ExprKind::Closure(closure) = value.kind
        && tcx.asyncness(function).is_async()
    {
        value = tcx.hir_body(closure.body).value;
    }
    let mut returns = Returns { found: vec![value] };
    returns.visit_expr(value);
    returns.found
}

/// The values of the `return`s of a body, outside its closures.
struct Returns<'tcx> {
    found: Vec<&'tcx Expr<'tcx>>,
}

impl<'tcx> Visitor<'tcx> for Returns<'tcx> {
    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        match expr.kind {
            ExprKind::Closure(_) => {}
            ExprKind::Ret(Some(value)) => {
                self.found.push(value);
                intravisit::walk_expr(self, expr);
            }
            _ => intravisit::walk_expr(self, expr),
        }
    }
}

/// Whether a call's receiver or an argument is a read value or holds a live
/// query: what a closure or function passed to it runs on.
fn beside_read<'tcx>(
    search: &Search<'_, 'tcx>,
    typeck: &TypeckResults<'tcx>,
    bounds: ty::ParamEnv<'tcx>,
    values: &[&Expr<'tcx>],
) -> bool {
    values.iter().any(|value| {
        let ty = typeck.expr_ty(value);
        search.names_read_value(ty, bounds) || search.reads_through(ty)
    })
}

/// What a function passed on in a call given `values`, whose origins are
/// `origins`, runs on: what a read returned when a read value or a live
/// query is among them, else what they carry.
pub(super) fn passed_on<'tcx>(
    search: &Search<'_, 'tcx>,
    typeck: &TypeckResults<'tcx>,
    bounds: ty::ParamEnv<'tcx>,
    values: &[&Expr<'tcx>],
    origins: &[Origins],
) -> Origins {
    if beside_read(search, typeck, bounds, values) {
        Origins::read()
    } else {
        origins.iter().fold(Origins::default(), |found, given| found.with(given))
    }
}

/// The node whose generic arguments say which function a call runs: the
/// path of a call, or the method call itself.
pub(super) fn args_of(expr: &Expr<'_>) -> HirId {
    match expr.kind {
        ExprKind::Call(function, _) => function.hir_id,
        _ => expr.hir_id,
    }
}

/// The values a call is given: its receiver first, for a method call.
pub(super) fn given<'tcx>(expr: &'tcx Expr<'tcx>) -> Vec<&'tcx Expr<'tcx>> {
    match expr.kind {
        ExprKind::MethodCall(_, receiver, arguments, _) => {
            std::iter::once(receiver).chain(arguments).collect()
        }
        ExprKind::Call(_, arguments) => arguments.iter().collect(),
        _ => Vec::new(),
    }
}

/// Binds the parameters of each closure a body passes beside a read value or
/// a live query to what a read returned.
struct Given<'a, 's, 'tcx> {
    search: &'a Search<'s, 'tcx>,
    typeck: &'tcx TypeckResults<'tcx>,
    bounds: ty::ParamEnv<'tcx>,
    held: &'a mut FxHashMap<HirId, Origins>,
}

impl<'tcx> Visitor<'tcx> for Given<'_, '_, 'tcx> {
    type NestedFilter = OnlyBodies;

    fn maybe_tcx(&mut self) -> TyCtxt<'tcx> {
        self.search.tcx
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        let values = given(expr);
        if !values.is_empty() && beside_read(self.search, self.typeck, self.bounds, &values) {
            for value in &values {
                if let ExprKind::Closure(closure) = value.kind {
                    for parameter in self.search.tcx.hir_body(closure.body).params {
                        parameter.pat.each_binding(|_, local, _, _| {
                            self.held.entry(local).or_default().add(&Origins::read());
                        });
                    }
                }
            }
        }
        intravisit::walk_expr(self, expr);
    }
}

/// What a body's calls pass the parameters of the crate's functions.
struct Passes<'a, 'f, 's, 'tcx> {
    flow: &'a RowFlow<'a, 's, 'tcx>,
    body: &'a Flow<'f, 'tcx>,
    typeck: &'tcx TypeckResults<'tcx>,
    typing_env: TypingEnv<'tcx>,
    bounds: ty::ParamEnv<'tcx>,
    passed: Vec<((LocalDefId, usize), Origins)>,
}

impl<'tcx> Passes<'_, '_, '_, 'tcx> {
    /// The crate's function a call of `called`, with the generic arguments of
    /// the node `args_of`, runs.
    fn local(&self, called: DefId, args_of: HirId) -> Option<LocalDefId> {
        resolve_callee(self.flow.search.tcx, self.typeck, self.typing_env, called, args_of)
            .as_local()
    }

    fn pass(&mut self, function: LocalDefId, place: usize, origins: Origins) {
        if !origins.is_empty() {
            self.passed.push(((function, place), origins));
        }
    }
}

impl<'tcx> Visitor<'tcx> for Passes<'_, '_, '_, 'tcx> {
    type NestedFilter = OnlyBodies;

    fn maybe_tcx(&mut self) -> TyCtxt<'tcx> {
        self.flow.search.tcx
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        let values = given(expr);
        if !values.is_empty() {
            let called = callee(self.typeck, expr)
                .filter(|&called| {
                    matches!(self.flow.search.tcx.def_kind(called), DefKind::Fn | DefKind::AssocFn)
                })
                .and_then(|called| self.local(called, args_of(expr)));
            let origins = values.iter().map(|value| self.body.origins(value)).collect::<Vec<_>>();
            if let Some(called) = called {
                for (place, given) in origins.iter().enumerate() {
                    self.pass(called, place, given.clone());
                }
            }
            // A function passed on runs on what the call is given beside it.
            let beside = passed_on(self.flow.search, self.typeck, self.bounds, &values, &origins);
            for value in &values {
                if let Some(passed) = callback(self.typeck, value).and_then(DefId::as_local)
                    && matches!(
                        self.flow.search.tcx.def_kind(passed),
                        DefKind::Fn | DefKind::AssocFn
                    )
                {
                    let count = self
                        .flow
                        .search
                        .tcx
                        .fn_sig(passed)
                        .skip_binder()
                        .inputs()
                        .skip_binder()
                        .len();
                    for place in 0..count {
                        self.pass(passed, place, beside.clone());
                    }
                }
            }
        }
        intravisit::walk_expr(self, expr);
    }
}
