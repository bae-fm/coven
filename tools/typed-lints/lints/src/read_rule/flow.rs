//! What flows from a body's sources in one body: the locals that hold it, and
//! the expressions whose value carries it, each with the origins it came
//! from. A `let`, an assignment, an `if let` and a `match` arm bind what
//! their value carries, and so do the parameters of a closure given to a
//! library method called on such a value, as `head.cover.map(|cover| ..)`
//! binds `cover`: to a fixed point over the body and its closures. How a
//! value carries it is the flow's `Spread`. A flow may start from locals
//! that already hold what came from an origin, such as the parameters a
//! caller passes a read's rows.

use rustc_data_structures::fx::{FxHashMap, FxHashSet};
use rustc_hir::def::Res;
use rustc_hir::def_id::LocalDefId;
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{
    Closure, Expr, ExprKind, HirId, LetStmt, MatchSource, Mutability, Node, Pat, QPath,
    StructTailExpr,
};
use rustc_middle::hir::nested_filter::OnlyBodies;
use rustc_middle::ty::{self, TyCtxt, TypeckResults};

use super::{is_library, library_method};

/// Where what a value carries came from.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(super) enum Origin {
    /// What a read returned.
    Read,
    /// What a caller passes the function's parameter, by the parameter's
    /// place among the function's inputs.
    Parameter(LocalDefId, usize),
}

/// The origins of what a value carries: none when it carries nothing.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub(super) struct Origins(FxHashSet<Origin>);

impl Origins {
    pub(super) fn of(origin: Origin) -> Self {
        Self(std::iter::once(origin).collect())
    }

    /// What a read returned.
    pub(super) fn read() -> Self {
        Self::of(Origin::Read)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn has(&self, origin: Origin) -> bool {
        self.0.contains(&origin)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = Origin> + '_ {
        self.0.iter().copied()
    }

    /// Adds `other`'s origins, and says whether any was new.
    pub(super) fn add(&mut self, other: &Self) -> bool {
        let before = self.0.len();
        self.0.extend(other.0.iter().copied());
        self.0.len() != before
    }

    /// These origins and `other`'s.
    pub(super) fn with(mut self, other: &Self) -> Self {
        self.add(other);
        self
    }
}

/// How a value carries what flows from a source.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Spread {
    /// The value is the source's own: what a source returned, what a local
    /// holding it holds, what a method called on it returns, what a
    /// function of the standard library or itertools given it returns (`?`
    /// and `for` call one), and what a block, `if`, `match`, reference,
    /// field or index around it yields. What a closure or a workspace
    /// function makes of it carries nothing.
    Value,
    /// The expression names a source or a local holding what one returned,
    /// anywhere outside a closure: a value computed from it.
    Mention,
    /// The value is made of the source's: as for `Value`, and what any
    /// function or method given it returns, a struct, tuple or array literal
    /// with a part made of it, and what `.await` on it yields. A method
    /// given it that takes its receiver by `&mut` fills the local it is
    /// called on, as `push` does, a call given it fills each local it is
    /// lent mutably, and a call given it hands it to the parameters of the
    /// closures it is given or runs.
    Made,
}

/// The locals of one body that hold what flows from its sources.
pub(super) struct Flow<'s, 'tcx> {
    tcx: TyCtxt<'tcx>,
    typeck: &'tcx TypeckResults<'tcx>,
    spread: Spread,
    /// The origins of an expression's value when it is a source.
    source: &'s dyn Fn(&Expr<'tcx>) -> Origins,
    locals: FxHashMap<HirId, Origins>,
}

impl<'s, 'tcx> Flow<'s, 'tcx> {
    /// What flows from `source` in `body`, its closures included: every
    /// binding, to a fixed point, so a loop's later assignment counts.
    pub(super) fn of(
        tcx: TyCtxt<'tcx>,
        typeck: &'tcx TypeckResults<'tcx>,
        body: &'tcx Expr<'tcx>,
        spread: Spread,
        source: &'s dyn Fn(&Expr<'tcx>) -> Origins,
    ) -> Self {
        Self::from_locals(tcx, typeck, body, spread, source, FxHashMap::default())
    }

    /// What flows in `body` from `source` and from the locals of `held`,
    /// which hold what came from their origins.
    pub(super) fn from_locals(
        tcx: TyCtxt<'tcx>,
        typeck: &'tcx TypeckResults<'tcx>,
        body: &'tcx Expr<'tcx>,
        spread: Spread,
        source: &'s dyn Fn(&Expr<'tcx>) -> Origins,
        held: FxHashMap<HirId, Origins>,
    ) -> Self {
        let mut flow = Self { tcx, typeck, spread, source, locals: held };
        loop {
            let mut binder = Binder { flow: &mut flow, changed: false };
            binder.visit_expr(body);
            if !binder.changed {
                return flow;
            }
        }
    }

    /// Whether the expression's value carries what flows from a source.
    pub(super) fn carries(&self, expr: &'tcx Expr<'tcx>) -> bool {
        !self.origins(expr).is_empty()
    }

    /// The origins of what the expression's value carries.
    pub(super) fn origins(&self, expr: &'tcx Expr<'tcx>) -> Origins {
        match self.spread {
            Spread::Value | Spread::Made => self.carried(expr),
            Spread::Mention => {
                let mut mention = Mention { flow: self, found: Origins::default() };
                mention.visit_expr(expr);
                mention.found
            }
        }
    }

    /// The origins of what the local `local` holds.
    pub(super) fn held(&self, local: HirId) -> Origins {
        self.locals.get(&local).cloned().unwrap_or_default()
    }

    /// The origins of the expression when it names a source, or a local
    /// holding what flows from one.
    fn named(&self, expr: &Expr<'tcx>) -> Origins {
        let mut found = (self.source)(expr);
        if let ExprKind::Path(QPath::Resolved(None, path)) = expr.kind
            && let Res::Local(local) = path.res
            && let Some(held) = self.locals.get(&local)
        {
            found.add(held);
        }
        found
    }

    fn carried(&self, expr: &Expr<'tcx>) -> Origins {
        let made = self.spread == Spread::Made;
        let mut found = self.named(expr);
        let carried = |inner: &Expr<'tcx>| self.carried(inner);
        let any = |items: &mut dyn Iterator<Item = &Expr<'tcx>>| {
            items.fold(Origins::default(), |found, item| found.with(&carried(item)))
        };
        let inner = match expr.kind {
            ExprKind::MethodCall(_, receiver, arguments, _) => {
                let on = carried(receiver);
                if made { on.with(&any(&mut arguments.iter())) } else { on }
            }
            ExprKind::Call(function, arguments) => {
                let library = match function.kind {
                    ExprKind::Path(ref qpath) => self
                        .typeck
                        .qpath_res(qpath, function.hir_id)
                        .opt_def_id()
                        .is_some_and(|callee| is_library(self.tcx, callee)),
                    _ => false,
                };
                if made || library { any(&mut arguments.iter()) } else { Origins::default() }
            }
            ExprKind::Tup(items) | ExprKind::Array(items) if made => any(&mut items.iter()),
            ExprKind::Struct(_, fields, tail) if made => {
                let parts = any(&mut fields.iter().map(|field| field.expr));
                match tail {
                    StructTailExpr::Base(base) => parts.with(&carried(base)),
                    _ => parts,
                }
            }
            ExprKind::Match(scrutinee, _, MatchSource::AwaitDesugar) if made => carried(scrutinee),
            ExprKind::Match(_, arms, _) => any(&mut arms.iter().map(|arm| arm.body)),
            ExprKind::If(_, then, otherwise) => {
                carried(then).with(&otherwise.map(carried).unwrap_or_default())
            }
            ExprKind::Block(block, _) => block.expr.map(carried).unwrap_or_default(),
            ExprKind::AddrOf(_, _, inner)
            | ExprKind::DropTemps(inner)
            | ExprKind::Field(inner, _)
            | ExprKind::Index(inner, _, _)
            | ExprKind::Unary(_, inner)
            | ExprKind::Cast(inner, _)
            | ExprKind::Type(inner, _) => carried(inner),
            _ => Origins::default(),
        };
        found.add(&inner);
        found
    }
}

/// Finds, in an expression outside its closures, the sources and the locals
/// that hold what flows from one.
struct Mention<'f, 's, 'tcx> {
    flow: &'f Flow<'s, 'tcx>,
    found: Origins,
}

impl<'tcx> Visitor<'tcx> for Mention<'_, '_, 'tcx> {
    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        if matches!(expr.kind, ExprKind::Closure(_)) {
            return;
        }
        let named = self.flow.named(expr);
        if !named.is_empty() {
            self.found.add(&named);
            return;
        }
        intravisit::walk_expr(self, expr);
    }
}

/// Binds what each `let`, assignment, `if let` and `match` arm takes from a
/// value that carries a source, and notes whether a pass bound anything new.
struct Binder<'f, 's, 'tcx> {
    flow: &'f mut Flow<'s, 'tcx>,
    changed: bool,
}

impl<'tcx> Binder<'_, '_, 'tcx> {
    fn bind(&mut self, pat: &Pat<'_>, origins: &Origins) {
        if origins.is_empty() {
            return;
        }
        pat.each_binding(|_, local, _, _| {
            self.changed |= self.flow.locals.entry(local).or_default().add(origins);
        });
    }

    fn bind_local(&mut self, local: HirId, origins: &Origins) {
        if !origins.is_empty() {
            self.changed |= self.flow.locals.entry(local).or_default().add(origins);
        }
    }

    /// Binds the parameters of each closure among `arguments` to `origins`.
    fn bind_closures(&mut self, arguments: &[Expr<'tcx>], origins: &Origins) {
        for argument in arguments {
            if let ExprKind::Closure(closure) = argument.kind {
                for parameter in self.flow.tcx.hir_body(closure.body).params {
                    self.bind(parameter.pat, origins);
                }
            }
        }
    }

    /// Binds the local of each place among `arguments` that a call is lent
    /// mutably (`&mut place`) to `origins`, what the call may fill it with.
    fn bind_lent(&mut self, arguments: &[Expr<'tcx>], origins: &Origins) {
        for argument in arguments {
            if let ExprKind::AddrOf(_, Mutability::Mut, place) = argument.kind
                && let Some(local) = place_local(place)
            {
                self.bind_local(local, origins);
            }
        }
    }

    /// Whether the method call `expr` takes its receiver by `&mut`, so the
    /// method may fill it.
    fn lends_receiver(&self, expr: &Expr<'tcx>) -> bool {
        let tcx = self.flow.tcx;
        self.flow.typeck.type_dependent_def_id(expr.hir_id).is_some_and(|method| {
            tcx.fn_sig(method)
                .skip_binder()
                .skip_binder()
                .inputs()
                .first()
                .is_some_and(|receiver| matches!(receiver.kind(), ty::Ref(_, _, Mutability::Mut)))
        })
    }

    /// The closure a call runs: a closure written in place, or the one a
    /// local holds from its `let`.
    fn called_closure(&self, function: &Expr<'tcx>) -> Option<&'tcx Closure<'tcx>> {
        let tcx = self.flow.tcx;
        match function.kind {
            ExprKind::Closure(closure) => Some(closure),
            ExprKind::Path(QPath::Resolved(None, path)) => {
                let Res::Local(local) = path.res else { return None };
                let Node::LetStmt(binding) = tcx.parent_hir_node(local) else { return None };
                match binding.init?.kind {
                    ExprKind::Closure(closure) => Some(closure),
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

/// The local a place expression is in: `x`, `x.f`, `x[i]`, `*x`, `&mut x`.
fn place_local(expr: &Expr<'_>) -> Option<HirId> {
    match expr.kind {
        ExprKind::Path(QPath::Resolved(None, path)) => match path.res {
            Res::Local(local) => Some(local),
            _ => None,
        },
        ExprKind::Field(inner, _)
        | ExprKind::Index(inner, _, _)
        | ExprKind::Unary(_, inner)
        | ExprKind::AddrOf(_, _, inner) => place_local(inner),
        _ => None,
    }
}

impl<'tcx> Visitor<'tcx> for Binder<'_, '_, 'tcx> {
    type NestedFilter = OnlyBodies;

    fn maybe_tcx(&mut self) -> TyCtxt<'tcx> {
        self.flow.tcx
    }

    fn visit_local(&mut self, local: &'tcx LetStmt<'tcx>) {
        if let Some(init) = local.init {
            let origins = self.flow.origins(init);
            self.bind(local.pat, &origins);
        }
        intravisit::walk_local(self, local);
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        let made = self.flow.spread == Spread::Made;
        match expr.kind {
            ExprKind::Let(binding) => {
                let origins = self.flow.origins(binding.init);
                self.bind(binding.pat, &origins);
            }
            ExprKind::Match(scrutinee, arms, _) => {
                let origins = self.flow.origins(scrutinee);
                for arm in arms {
                    self.bind(arm.pat, &origins);
                }
            }
            ExprKind::MethodCall(_, receiver, arguments, _) => {
                let on = self.flow.origins(receiver);
                if made {
                    let given = arguments.iter().fold(Origins::default(), |found, item| {
                        found.with(&self.flow.origins(item))
                    });
                    if self.lends_receiver(expr)
                        && let Some(local) = place_local(receiver)
                    {
                        self.bind_local(local, &given);
                    }
                    let given = on.with(&given);
                    self.bind_lent(arguments, &given);
                    self.bind_closures(arguments, &given);
                } else if library_method(self.flow.tcx, self.flow.typeck, expr).is_some() {
                    self.bind_closures(arguments, &on);
                }
            }
            ExprKind::Call(function, arguments) if made => {
                let given = arguments
                    .iter()
                    .fold(Origins::default(), |found, item| found.with(&self.flow.origins(item)));
                self.bind_closures(arguments, &given);
                self.bind_lent(arguments, &given);
                if let Some(closure) = self.called_closure(function) {
                    let parameters = self.flow.tcx.hir_body(closure.body).params;
                    for (parameter, argument) in parameters.iter().zip(arguments) {
                        let origins = self.flow.origins(argument);
                        self.bind(parameter.pat, &origins);
                    }
                }
            }
            ExprKind::Assign(target, value, _) => {
                if let ExprKind::Path(QPath::Resolved(None, path)) = target.kind
                    && let Res::Local(local) = path.res
                {
                    let origins = self.flow.origins(value);
                    self.bind_local(local, &origins);
                }
            }
            _ => {}
        }
        intravisit::walk_expr(self, expr);
    }
}
