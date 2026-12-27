import SqliveNarrowing.FootprintBuilder
import SqliveNarrowing.WellFormed

/-! What the footprint builder's state keeps however it reads the conditions: it holds
an ON narrowing back only for an item a LEFT JOIN adds, and once it releases
one, as it makes the item an inner join's, it never holds one back again. So
an item the built state still holds an ON narrowing back for is one a LEFT
JOIN adds (`footprint_leftOn`), which the restriction's `hLeft` takes. Each edge
the footprint builder passes into a derived item's arms comes from an edge the derived
item holds, through the result column the arm passes the target's column on
to, and makes its target an inner join's (`footprint_pushed`): so a row of the
derived item that passes the derived item's edge makes the target's row in
the arm's binding pass the pushed edge. Each step keeps the memberships and
pushed edges it found (`PState.Keeps`). The footprint builder places each item once,
and every item of every core (`footprint_order`), which `Footprint.scopes_eq`
takes. An edge to a subquery's source has its partner in an arm of some
core's subquery (`footprint_nestedOK`), and each item's memberships and kept ORs
take values from items placed before it (`footprint_placedBefore`). -/
namespace SqliveNarrowing

/-- Where a pushed edge comes from, in the state `st`: its member is an
inner join's, and an arm of a derived item's query, which keeps every row
and makes a row of each binding, or groups its rows by the member's column,
passes the member's column on unchanged as a result column, of which the
derived item holds an edge, as a membership or as an edge pushed into it,
with the same partner, partner value and NULL matching. -/
def PState.PushedFrom (s : Statement) (st : PState) (e : Edge) : Prop :=
  (st.items e.member).leftOn = none ∧ e.pushed = true ∧
  ∃ d q v k rename, (s.item d).kind = .derived q v ∧ (s.query q).limit = none ∧
    (s.query q).offset = none ∧ k ∈ (s.query q).arms ∧
    (s.core k).windowed = false ∧ (s.item e.member).core = k ∧
    (∀ c c', rename c = some c' →
      ((s.core k).aggregated = false ∨ (s.core k).groupBy.contains (.col e.member c') = true) ∧
      (s.core k).output[c]? = some (.expr (.col e.member c'))) ∧
    ∃ e0, (e0 ∈ (st.items d).memberships ∨ (e0 ∈ st.pushed ∧ e0.member = d)) ∧
      e0.memberValue.passed e0.member e.member rename = some e.memberValue ∧
      e0.partner = e.partner ∧ e0.value = e.value ∧ e0.nulls = e.nulls

/-- `st'` holds an ON narrowing back only for items `st` holds one back for,
and keeps each membership and pushed edge `st` holds. -/
def PState.Grows (st st' : PState) : Prop :=
  (∀ i, (st'.items i).leftOn.isSome → (st.items i).leftOn.isSome) ∧
  (∀ i, ∀ m ∈ (st.items i).memberships, m ∈ (st'.items i).memberships) ∧
  (∀ e ∈ st.pushed, e ∈ st'.pushed)

theorem PState.Grows.trans {a b c : PState} (hab : a.Grows b) (hbc : b.Grows c) : a.Grows c :=
  ⟨fun i h => hab.1 i (hbc.1 i h), fun i m h => hbc.2.1 i m (hab.2.1 i m h),
    fun e h => hbc.2.2 e (hab.2.2 e h)⟩

/-- `st'` grows from `st`, and each edge it pushed since comes from where
`PushedFrom` says. -/
def PState.Keeps (s : Statement) (st st' : PState) : Prop :=
  st.Grows st' ∧ ∀ e ∈ st'.pushed, e ∈ st.pushed ∨ PState.PushedFrom s st' e

/-- A state that grows from `st` keeps where its pushed edges come from. -/
theorem PState.PushedFrom.mono {s : Statement} {st st' : PState} (h : st.Grows st')
    {e : Edge} (he : PState.PushedFrom s st e) : PState.PushedFrom s st' e := by
  obtain ⟨hleft, hpushed, d, q, v, k, rename, hd, hl, ho, hk, hwin, hcore, hout, e0, he0, hrest⟩ := he
  refine ⟨?_, hpushed, d, q, v, k, rename, hd, hl, ho, hk, hwin, hcore, hout, e0, ?_, hrest⟩
  · cases h' : (st'.items e.member).leftOn with
    | none => rfl
    | some _ =>
      have := h.1 e.member (by simp [h'])
      rw [hleft] at this
      cases this
  · rcases he0 with he0 | ⟨he0, hm⟩
    · exact Or.inl (h.2.1 d e0 he0)
    · exact Or.inr ⟨h.2.2 e0 he0, hm⟩

theorem PState.Keeps.refl (s : Statement) (st : PState) : PState.Keeps s st st :=
  ⟨⟨fun _ h => h, fun _ _ h => h, fun _ h => h⟩, fun _ h => Or.inl h⟩

theorem PState.Keeps.trans {s : Statement} {a b c : PState} (hab : PState.Keeps s a b)
    (hbc : PState.Keeps s b c) : PState.Keeps s a c := by
  refine ⟨hab.1.trans hbc.1, fun e h => ?_⟩
  rcases hbc.2 e h with h | h
  · rcases hab.2 e h with h | h
    · exact Or.inl h
    · exact Or.inr (h.mono hbc.1)
  · exact Or.inr h

/-- A fold each of whose steps keeps, from a state that keeps what `base`
holds, keeps it. -/
theorem PState.Keeps.foldl_from {s : Statement} {α : Type} {g : PState → α → PState} {base : PState}
    {l : List α} (hg : ∀ st x, x ∈ l → PState.Keeps s base st → PState.Keeps s st (g st x)) :
    ∀ st, PState.Keeps s base st → PState.Keeps s base (l.foldl g st) := by
  induction l with
  | nil => exact fun st h => h
  | cons x l ih =>
    intro st h
    exact ih (fun st' y hy hb => hg st' y (List.mem_cons_of_mem x hy) hb) _
      (h.trans (hg st x List.mem_cons_self h))

/-- A fold whose every step keeps keeps. -/
theorem PState.Keeps.foldl {s : Statement} {α : Type} {g : PState → α → PState}
    (hg : ∀ (st : PState) (x : α), PState.Keeps s st (g st x)) :
    ∀ (l : List α) (st : PState), PState.Keeps s st (l.foldl g st)
  | [], st => PState.Keeps.refl s st
  | x :: l, st => (hg st x).trans (PState.Keeps.foldl hg l (g st x))

/-- An update that keeps or drops an item's held narrowing and keeps its
memberships keeps. -/
theorem PState.update_keeps {s : Statement} {st : PState} {i : Nat} {f : PItem → PItem}
    (hf : (f (st.items i)).leftOn.isSome → (st.items i).leftOn.isSome)
    (hm : ∀ m ∈ (st.items i).memberships, m ∈ (f (st.items i)).memberships) :
    PState.Keeps s st (st.update i f) := by
  refine ⟨⟨fun j h => ?_, fun j m h => ?_, fun _ h => h⟩, fun _ h => Or.inl h⟩
  · simp only [PState.update] at h
    split at h
    · rename_i hji
      subst hji
      exact hf h
    · exact h
  · simp only [PState.update]
    split
    · rename_i hji
      subst hji
      exact hm m h
    · exact h

/-- A state with other edges keeps. -/
theorem PState.edges_keeps (s : Statement) (st : PState) (edges : List Edge) :
    PState.Keeps s st { st with edges } :=
  ⟨⟨fun _ h => h, fun _ _ h => h, fun _ h => h⟩, fun _ h => Or.inl h⟩

theorem PState.addTerm_keeps (s : Statement) (st : PState) (i : Nat) (t : STerm) :
    PState.Keeps s st (st.addTerm i t) := by
  unfold PState.addTerm
  exact PState.update_keeps (fun h => h) (fun _ h => h)

theorem PState.add_keeps (s : Statement) (st : PState) (n : Narrowing) : PState.Keeps s st (st.add n).1 := by
  simp only [PState.add]
  have hors := PState.Keeps.foldl (s := s) (g := fun st (d : Disjunction) =>
    st.update d.item fun p => { p with ors := p.ors ++ [d.sides] })
    (fun st d => PState.update_keeps (fun h => h) (fun _ h => h)) n.ors
    (n.terms.foldl (fun st (i, t) => st.addTerm i t) st)
  have hterms := PState.Keeps.foldl (s := s) (g := fun st (x : Nat × STerm) => st.addTerm x.1 x.2)
    (fun st x => PState.addTerm_keeps s st x.1 x.2) n.terms st
  exact (hterms.trans hors).trans (PState.edges_keeps s _ _)

theorem PState.narrow_keeps (s : Statement) : ∀ (fuel : Nat) (st : PState) (n : Narrowing),
    PState.Keeps s st (PState.narrow fuel st n)
  | 0, st, _ => PState.Keeps.refl s st
  | fuel + 1, st, n => by
    simp only [PState.narrow]
    refine (PState.add_keeps s st _).trans (PState.Keeps.foldl (fun st' i => ?_) _ _)
    split
    · exact (PState.update_keeps (by simp) (fun _ h => h)).trans (PState.narrow_keeps s fuel _ _)
    · exact PState.Keeps.refl s _

theorem PState.joinInner_keeps (s : Statement) (fuel : Nat) (st : PState) (i : Nat) :
    PState.Keeps s st (st.joinInner fuel i) := by
  unfold PState.joinInner
  split
  · exact (PState.update_keeps (by simp) (fun _ h => h)).trans (PState.narrow_keeps s fuel _ _)
  · exact PState.Keeps.refl s _

/-- Making an item an inner join's leaves it holding no ON narrowing back. -/
theorem PState.joinInner_leftOn (fuel : Nat) (st : PState) (i : Nat) :
    ((st.joinInner fuel i).items i).leftOn = none := by
  unfold PState.joinInner
  cases hi : (st.items i).leftOn with
  | none => simp [hi]
  | some held =>
    simp only
    cases h : ((PState.narrow fuel (st.update i fun p => { p with leftOn := none }) held).items i).leftOn with
    | none => rfl
    | some _ =>
      have := (PState.narrow_keeps default fuel (st.update i fun p => { p with leftOn := none })
        held).1.1 i (by simp [h])
      simp [PState.update] at this

theorem PState.narrowOn_keeps (s : Statement) (fuel : Nat) (st : PState) (i : Nat) (n : Narrowing) :
    PState.Keeps s st (st.narrowOn fuel i n) := by
  unfold PState.narrowOn
  generalize n.split i = x
  obtain ⟨own, others⟩ := x
  simp only
  refine (PState.add_keeps s st own).trans ?_
  split
  · rename_i held hheld
    exact PState.update_keeps (by simp [hheld]) (fun _ h => h)
  · exact PState.narrow_keeps s fuel _ _

theorem Transfer.carry_keeps (s : Statement) (st : PState) (k : Nat) :
    PState.Keeps s st (Transfer.carry s st k) :=
  PState.Keeps.foldl (fun st (x : Nat × STerm) => by
    unfold Transfer.addCarried
    exact PState.update_keeps (fun h => h) (fun _ h => h)) _ st

/-- The edges `pushDown` passes into `item`'s arms: memberships of `item`, or
edges pushed into it. -/
def PState.Passes (st : PState) (item : Nat) (edges : List Edge) : Prop :=
  ∀ e ∈ edges, e ∈ (st.items item).memberships ∨ (e ∈ st.pushed ∧ e.member = item)

theorem PState.Passes.mono {st st' : PState} (h : st.Grows st')
    {item : Nat} {edges : List Edge} (hp : st.Passes item edges) : st'.Passes item edges := by
  intro e he
  rcases hp e he with hm | ⟨hm, hi⟩
  · exact Or.inl (h.2.1 item e hm)
  · exact Or.inr ⟨h.2.2 e hm, hi⟩

/-- An arm `pushDown` passes conditions into: an arm of a derived item's
query with no LIMIT and no OFFSET that calls no window function, passing on
each result column that is a bare column of its own item and, when the arm
groups its rows, one its GROUP BY lists. -/
theorem PushDown.mem_arms {s : Statement} {item : Nat} {found : List (List (Option (Nat × Nat)))}
    (h : PushDown.arms s item = some found) {arm : List (Option (Nat × Nat))} (harm : arm ∈ found) :
    ∃ q v k, (s.item item).kind = .derived q v ∧ (s.query q).limit = none ∧
      (s.query q).offset = none ∧ k ∈ (s.query q).arms ∧
      (s.core k).windowed = false ∧ ∀ (c t c' : Nat), (arm[c]?).join = some (t, c') →
        (s.item t).core = k ∧
        ((s.core k).aggregated = false ∨ (s.core k).groupBy.contains (.col t c') = true) ∧
        (s.core k).output[c]? = some (OutCol.expr (Expr.col t c')) := by
  unfold PushDown.arms at h
  dsimp only at h
  split at h
  · cases h
  · rename_i q v hkind
    split at h
    · cases h
      cases harm
    · rename_i hcut
      cases h
      obtain ⟨k, hk, rfl⟩ := List.mem_map.mp harm
      simp only [List.mem_filter, Bool.not_eq_true'] at hk
      simp only [Bool.or_eq_true, Option.isSome_iff_ne_none, ne_eq, not_or, Decidable.not_not] at hcut
      refine ⟨q, v, k, hkind, hcut.1, hcut.2, hk.1, hk.2, fun c t c' hc => ?_⟩
      simp only [List.getElem?_map] at hc
      cases ho : (s.core k).output[c]? with
      | none => simp [ho] at hc
      | some o =>
        simp only [ho, Option.map_some, Option.join_some] at hc
        split at hc
        · rename_i j c'' 
          split at hc
          · rename_i hj
            cases hc
            simp only [Bool.and_eq_true, decide_eq_true_eq, Bool.or_eq_true, Bool.not_eq_true'] at hj
            exact ⟨hj.1, hj.2, rfl⟩
          · cases hc
        · cases hc

/-- An edge `pushDown` passes to a target comes from one of the edges it
was given, its member value passed to the target. -/
theorem PushDown.mem_passed {s : Statement} {left : Bool} {target : Nat}
    {rename : Nat → Option Nat} {edges : List Edge} {e : Edge}
    (he : e ∈ PushDown.passedInto s left target rename edges) :
    ∃ e0 ∈ edges, ∃ value, e0.memberValue.passed e0.member target rename = some value ∧
      e = { e0 with member := target, memberValue := value, pushed := true } := by
  obtain ⟨e0, he0, hmap⟩ := List.mem_filterMap.mp he
  obtain ⟨value, hvalue, rfl⟩ := Option.map_eq_some_iff.mp hmap
  exact ⟨e0, (List.mem_filter.mp he0).1, value, hvalue, rfl⟩

/-- An edge `pushDown` passes comes from an edge that is no `IS` edge where
the target stays a LEFT JOIN's right side, and whose member value is strict
where a LEFT JOIN adds the target. -/
theorem PushDown.mem_passed_kept {s : Statement} {left : Bool} {target : Nat}
    {rename : Nat → Option Nat} {edges : List Edge} {e : Edge}
    (he : e ∈ PushDown.passedInto s left target rename edges) :
    ∃ e0 ∈ edges, ∃ value, e0.memberValue.passed e0.member target rename = some value ∧
      e = { e0 with member := target, memberValue := value, pushed := true } ∧
      (left = true → e0.nulls = false) ∧
      (s.alwaysBound target = true ∨ e0.memberValue.strict = true) := by
  obtain ⟨e0, he0, hmap⟩ := List.mem_filterMap.mp he
  obtain ⟨value, hvalue, rfl⟩ := Option.map_eq_some_iff.mp hmap
  obtain ⟨he0, hkeep⟩ := List.mem_filter.mp he0
  simp only [Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true'] at hkeep
  refine ⟨e0, he0, value, hvalue, rfl, fun hl => ?_, hkeep.2⟩
  simpa [hl] using hkeep.1

/-- The column `renameInto` gives is the one the arm passes on to the
target. -/
theorem PushDown.renameInto_some {arm : List (Option (Nat × Nat))} {target c c' : Nat}
    (h : PushDown.renameInto arm target c = some c') : (arm[c]?).join = some (target, c') := by
  unfold PushDown.renameInto at h
  split at h
  · rename_i t c'' ht
    split at h
    · rename_i htt
      subst htt
      cases h
      exact ht
    · cases h
  · cases h

/-- A target `pushDown` passes into is an item the arm passes a column of. -/
theorem PushDown.mem_targets {arm : List (Option (Nat × Nat))} {reached : List Nat} {target : Nat}
    (h : target ∈ (reached.filterMap fun c => ((arm[c]?).join).map (·.1)).eraseDups) :
    ∃ (c c' : Nat), (arm[c]?).join = some (target, c') := by
  obtain ⟨c, _, hc⟩ := List.mem_filterMap.mp (List.mem_eraseDups.mp h)
  obtain ⟨⟨t, c'⟩, hc', ht⟩ := Option.map_eq_some_iff.mp hc
  simp only at ht
  subst ht
  exact ⟨c, c', hc'⟩

/-- One target's step of `pushDown` keeps, when each edge it passes comes
from where `PushedFrom` says once its target is an inner join's. -/
theorem PushDown.step_keeps {s : Statement} {narrowFuel fuel : Nat} {st1 : PState} {target : Nat}
    {renamed : Option STerm} {passed : List Edge}
    (hpassed : ∀ e ∈ passed, e.member = target ∧
      ∀ st', st1.Grows st' → (st'.items target).leftOn = none → PState.PushedFrom s st' e)
    (ih : ∀ st', st'.Passes target passed →
      PState.Keeps s st' (PushDown.pushDown s narrowFuel fuel st' target renamed passed)) :
    PState.Keeps s st1 (PushDown.pushDown s narrowFuel fuel
      (if renamed.isSome || !passed.isEmpty then
        PState.joinInner narrowFuel
          { (match renamed with
              | some r => st1.addTerm target r
              | none => st1) with
            edges := addOnce (match renamed with
              | some r => st1.addTerm target r
              | none => st1).edges passed,
            pushed := (match renamed with
              | some r => st1.addTerm target r
              | none => st1).pushed ++ passed } target
      else
        { (match renamed with
            | some r => st1.addTerm target r
            | none => st1) with
          edges := addOnce (match renamed with
            | some r => st1.addTerm target r
            | none => st1).edges passed,
          pushed := (match renamed with
            | some r => st1.addTerm target r
            | none => st1).pushed ++ passed })
      target renamed passed) := by
  generalize hst2 : (match renamed with
    | some r => st1.addTerm target r
    | none => st1) = st2
  have h12 : PState.Keeps s st1 st2 := by
    subst hst2
    cases renamed
    · exact PState.Keeps.refl s st1
    · exact PState.addTerm_keeps s st1 target _
  generalize hst3 : ({ st2 with edges := addOnce st2.edges passed, pushed := st2.pushed ++ passed } :
    PState) = st3
  have h23 : st2.Grows st3 := by
    subst hst3
    exact ⟨fun _ h => h, fun _ _ h => h, fun _ h => List.mem_append_left _ h⟩
  have hpushed3 : ∀ e ∈ st3.pushed, e ∈ st2.pushed ∨ e ∈ passed := by
    subst hst3
    intro e he
    exact List.mem_append.mp he
  generalize hst4 : (if renamed.isSome || !passed.isEmpty then st3.joinInner narrowFuel target else st3) = st4
  have h34 : PState.Keeps s st3 st4 := by
    subst hst4
    split
    · exact PState.joinInner_keeps s narrowFuel st3 target
    · exact PState.Keeps.refl s st3
  have hgrow : st1.Grows st4 := (h12.1.trans h23).trans h34.1
  have h14 : PState.Keeps s st1 st4 := by
    refine ⟨hgrow, fun e he => ?_⟩
    rcases h34.2 e he with he3 | hpf
    · rcases hpushed3 e he3 with he2 | hpass
      · rcases h12.2 e he2 with he1 | hpf
        · exact Or.inl he1
        · exact Or.inr (hpf.mono (h23.trans h34.1))
      · have hne : passed.isEmpty = false := by
          cases passed with
          | nil => cases hpass
          | cons _ _ => rfl
        have hjoin : st4 = st3.joinInner narrowFuel target := by
          rw [← hst4, hne]
          simp
        obtain ⟨hmem, hfrom⟩ := hpassed e hpass
        refine Or.inr (hfrom st4 hgrow ?_)
        rw [hjoin]
        exact PState.joinInner_leftOn narrowFuel st3 target
    · exact Or.inr hpf
  refine h14.trans (ih st4 fun e he => Or.inr ⟨h34.1.2.2 e ?_, (hpassed e he).1⟩)
  rw [← hst3]
  exact List.mem_append_right _ he

/-! Passing a derived item's ORs into its arms only adds ORs to items. -/

/-- A fold each of whose steps keeps a property keeps it. -/
theorem foldl_invariant {α β : Type} {P : β → Prop} {g : β → α → β} :
    ∀ (l : List α), (∀ b x, x ∈ l → P b → P (g b x)) → ∀ b, P b → P (l.foldl g b)
  | [], _, _, h => h
  | x :: l, hg, b, h =>
    foldl_invariant l (fun b' y hy => hg b' y (List.mem_cons_of_mem x hy)) _ (hg b x (by simp) h)

/-- A step of `PushDown.pushOrs` gives its target the OR, or changes
nothing. -/
theorem PushDown.passOr_cases (s : Statement) (target : Nat) (rename : Nat → Option Nat)
    (sides : List Side) (st : PState) :
    PushDown.passOr s target rename sides st = st ∨
      (sides ≠ [] ∧ (st.items target).leftOn = none ∧
        PushDown.passOr s target rename sides st =
          { st.update target fun p => { p with ors := p.ors ++ [sides.map (PushDown.sideInto s target rename)] } with
            pushedOrs := st.pushedOrs ++ [(target, sides.map (PushDown.sideInto s target rename))] }) := by
  unfold PushDown.passOr
  simp only
  split
  · rename_i h
    simp only [Bool.and_eq_true, Bool.not_eq_true', List.isEmpty_eq_false_iff,
      Option.isNone_iff_eq_none] at h
    exact Or.inr ⟨h.1.1.1, h.1.2, rfl⟩
  · exact Or.inl rfl

/-- What holds of a state and of each state a step of `PushDown.pushOrs` gives
from one it holds of holds of the state `pushOrs` gives. -/
theorem PushDown.pushOrs_induct {s : Statement} {P : PState → Prop} {st : PState} {item : Nat}
    {ors : List (List Side)} (h : P st)
    (step : ∀ found, PushDown.arms s item = some found → ∀ arm ∈ found, ∀ sides ∈ ors, ∀ target,
      target ∈ ((PushDown.sideColumns sides).filterMap fun c => (arm[c]?).join.map (·.1)).eraseDups →
      ∀ x, P x → P (PushDown.passOr s target (PushDown.renameInto arm target) sides x)) :
    P (PushDown.pushOrs s st item ors) := by
  unfold PushDown.pushOrs
  split
  · exact h
  · rename_i found hfound
    refine foldl_invariant _ (fun st0 arm harm h0 => ?_) _ h
    refine foldl_invariant _ (fun st1 sides hsides h1 => ?_) _ h0
    exact foldl_invariant _ (fun st2 target htarget h2 => step found hfound arm harm sides hsides target htarget st2 h2) _ h1

/-- `st'` is `st` with more ORs on some items. -/
def PState.AddsOrs (st st' : PState) : Prop :=
  st'.edges = st.edges ∧ st'.pushed = st.pushed ∧
    (∀ i, ∃ more, st'.items i = { st.items i with ors := (st.items i).ors ++ more }) ∧
    ∀ x ∈ st.pushedOrs, x ∈ st'.pushedOrs

theorem PState.AddsOrs.refl (st : PState) : st.AddsOrs st :=
  ⟨rfl, rfl, fun _ => ⟨[], by simp⟩, fun _ h => h⟩

theorem PushDown.pushOrs_adds (s : Statement) (st : PState) (item : Nat) (ors : List (List Side)) :
    st.AddsOrs (PushDown.pushOrs s st item ors) := by
  refine PushDown.pushOrs_induct (P := st.AddsOrs) (PState.AddsOrs.refl st)
    (fun _ _ arm _ sides _ target _ x hx => ?_)
  rcases PushDown.passOr_cases s target (PushDown.renameInto arm target) sides x with h | ⟨_, _, h⟩
  · rw [h]; exact hx
  · rw [h]
    refine ⟨hx.1, hx.2.1, fun i => ?_, fun y hy => List.mem_append_left _ (hx.2.2.2 y hy)⟩
    obtain ⟨more, hmore⟩ := hx.2.2.1 i
    simp only [PState.update]
    split
    · rename_i hi
      subst hi
      exact ⟨more ++ [sides.map (PushDown.sideInto s i (PushDown.renameInto arm i))],
        by rw [hmore]; simp⟩
    · exact ⟨more, hmore⟩

theorem PState.AddsOrs.field {α : Type} {st st' : PState} (h : st.AddsOrs st') (get : PItem → α)
    (hget : ∀ (p : PItem) (ors : List (List Side)), get { p with ors } = get p) (i : Nat) :
    get (st'.items i) = get (st.items i) := by
  obtain ⟨more, hmore⟩ := h.2.2.1 i
  rw [hmore, hget]

theorem PushDown.pushOrs_grows (s : Statement) (st : PState) (item : Nat) (ors : List (List Side)) :
    st.Grows (PushDown.pushOrs s st item ors) := by
  have h := PushDown.pushOrs_adds s st item ors
  refine ⟨fun i hl => ?_, fun i m hm => ?_, fun e he => by rw [h.2.1]; exact he⟩
  · rwa [h.field (·.leftOn) (fun _ _ => rfl)] at hl
  · rwa [h.field (·.memberships) (fun _ _ => rfl)]

theorem PushDown.pushOrs_keeps (s : Statement) (st : PState) (item : Nat) (ors : List (List Side)) :
    PState.Keeps s st (PushDown.pushOrs s st item ors) :=
  ⟨PushDown.pushOrs_grows s st item ors,
    fun e he => Or.inl (by rwa [(PushDown.pushOrs_adds s st item ors).2.1] at he)⟩

/-! Passing what the edges carry into a derived item's arms only changes what
the edges carry to items. -/

/-- What holds of a state and of each state that gives an item no ON narrowing
is held back for a carried term, from one it holds of, holds of the state
`Transfer.pushCarried` gives. -/
theorem Transfer.pushCarried_induct {s : Statement} {P : PState → Prop}
    (step : ∀ x target renamed, (x.items target).leftOn = none → P x →
      P (Transfer.addCarried x target renamed)) :
    ∀ (fuel : Nat) (st : PState) (item : Nat) (term : Option STerm), P st →
      P (Transfer.pushCarried s fuel st item term)
  | 0, _, _, _, h => h
  | fuel + 1, st, item, term, h => by
    simp only [Transfer.pushCarried]
    split
    · refine foldl_invariant _ (fun st0 arm _ h0 => ?_) _ h
      refine foldl_invariant _ (fun st1 target _ h1 => ?_) _ h0
      unfold Transfer.passCarried
      split
      · split
        · rename_i hc
          simp only [Bool.and_eq_true, Option.isNone_iff_eq_none] at hc
          exact Transfer.pushCarried_induct step fuel _ _ _ (step _ _ _ hc.2 h1)
        · exact h1
      · exact h1
    · exact h

/-- `st'` is `st` with other carried terms on some items it holds no ON
narrowing back for. -/
def PState.ChangesCarried (st st' : PState) : Prop :=
  st'.edges = st.edges ∧ st'.pushed = st.pushed ∧ st'.pushedOrs = st.pushedOrs ∧
    ∀ i, (∃ c, st'.items i = { st.items i with carried := c }) ∧
      ((st.items i).leftOn.isSome = true → st'.items i = st.items i)

theorem Transfer.pushCarried_changes (s : Statement) (fuel : Nat) (st : PState) (item : Nat)
    (term : Option STerm) : st.ChangesCarried (Transfer.pushCarried s fuel st item term) := by
  refine Transfer.pushCarried_induct (P := st.ChangesCarried) (fun x target renamed hleft hx => ?_)
    fuel st item term ⟨rfl, rfl, rfl, fun _ => ⟨⟨_, rfl⟩, fun _ => rfl⟩⟩
  refine ⟨hx.1, hx.2.1, hx.2.2.1, fun i => ?_⟩
  obtain ⟨⟨c, hc⟩, hkeep⟩ := hx.2.2.2 i
  simp only [Transfer.addCarried, PState.update]
  split
  · rename_i hi
    subst hi
    refine ⟨⟨_, by rw [hc]⟩, fun hs => ?_⟩
    rw [← hkeep hs, hleft] at hs
    cases hs
  · exact ⟨⟨c, hc⟩, hkeep⟩

theorem PState.ChangesCarried.field {α : Type} {st st' : PState} (h : st.ChangesCarried st')
    (get : PItem → α) (hget : ∀ (p : PItem) (c : Option STerm), get { p with carried := c } = get p)
    (i : Nat) : get (st'.items i) = get (st.items i) := by
  obtain ⟨c, hc⟩ := (h.2.2.2 i).1
  rw [hc, hget]

theorem Transfer.pushCarried_keeps (s : Statement) (fuel : Nat) (st : PState) (item : Nat)
    (term : Option STerm) : PState.Keeps s st (Transfer.pushCarried s fuel st item term) := by
  have h := Transfer.pushCarried_changes s fuel st item term
  refine ⟨⟨fun i hl => ?_, fun i m hm => ?_, fun e he => by rw [h.2.1]; exact he⟩,
    fun e he => Or.inl (by rwa [h.2.1] at he)⟩
  · rwa [h.field (·.leftOn) (fun _ _ => rfl)] at hl
  · rwa [h.field (·.memberships) (fun _ _ => rfl)]

theorem PushDown.pushDown_keeps (s : Statement) (narrowFuel : Nat) :
    ∀ (fuel : Nat) (st : PState) (item : Nat) (term : Option STerm) (edges : List Edge),
      st.Passes item edges → PState.Keeps s st (PushDown.pushDown s narrowFuel fuel st item term edges)
  | 0, st, _, _, _, _ => PState.Keeps.refl s st
  | fuel + 1, st, item, term, edges, hpass => by
    simp only [PushDown.pushDown]
    split
    · exact PState.Keeps.refl s st
    · rename_i found hfound
      split
      · exact PState.Keeps.refl s st
      · refine PState.Keeps.foldl_from (base := st) (fun st0 arm harm hst0 => ?_) st
          (PState.Keeps.refl s st)
        obtain ⟨q, v, k, hkind, hlim, hoff, hk, hwin, hthrough⟩ := PushDown.mem_arms hfound harm
        have hpass0 := hpass.mono hst0.1
        refine PState.Keeps.foldl_from (base := st0) (fun st1 target htarget hst1 => ?_) st0
          (PState.Keeps.refl s st0)
        have hpass1 := hpass0.mono hst1.1
        obtain ⟨ct, ct', hct⟩ := PushDown.mem_targets htarget
        refine PushDown.step_keeps (fun e he => ?_)
          (fun st' h => PushDown.pushDown_keeps s narrowFuel fuel st' target _ _ h)
        obtain ⟨e0, he0, value, hvalue, rfl⟩ := PushDown.mem_passed he
        have hcore : (s.item target).core = k := (hthrough ct target ct' hct).1
        refine ⟨rfl, fun st' hgrow hleft => ⟨hleft, rfl, item, q, v, k,
          PushDown.renameInto arm target, hkind, hlim, hoff, hk, hwin, hcore,
          fun c c' hc =>
            ⟨(hthrough c target c' (PushDown.renameInto_some hc)).2.1,
              (hthrough c target c' (PushDown.renameInto_some hc)).2.2⟩,
          e0, ?_, hvalue, rfl, rfl, rfl⟩⟩
        rcases hpass1 e0 he0 with hm | ⟨hm, hi⟩
        · exact Or.inl (hgrow.2.1 item e0 hm)
        · exact Or.inr ⟨hgrow.2.2 e0 hm, hi⟩
theorem readCore_keeps (s : Statement) (st : PState) (k : Nat) :
    PState.Keeps s st (readCore s st k) := by
  unfold readCore
  simp only
  refine PState.Keeps.trans ?_ (PState.Keeps.foldl
    (fun st i => Transfer.pushCarried_keeps s _ st i _) _ _)
  refine PState.Keeps.trans ?_ (PState.Keeps.foldl
    (fun st i => PushDown.pushDown_keeps s _ _ st i _ _ (fun _ h => by cases h)) _ _)
  refine PState.Keeps.trans ?_ (Transfer.carry_keeps s _ k)
  refine PState.Keeps.foldl (fun st x => ?_) _ st
  obtain ⟨n, p⟩ := x
  cases p
  · exact PState.narrow_keeps s _ _ _
  · exact PState.narrowOn_keeps s _ _ _ _

theorem ordered_keeps (s : Statement) :
    ∀ (fuel : Nat) (all : List Nat) (st : PState) (order waited : List Nat),
      PState.Keeps s st (ordered.go s fuel all st order waited).1
  | 0, _, st, _, _ => PState.Keeps.refl s st
  | fuel + 1, all, st, order, waited => by
    simp only [ordered.go]
    split
    · exact PState.Keeps.refl s st
    · refine PState.Keeps.trans ?_ (ordered_keeps s fuel _ _ _ _)
      refine PState.Keeps.trans ?_ (PushDown.pushOrs_keeps s _ _ _)
      refine PState.Keeps.trans (PState.update_keeps (fun h => h)
        (fun _ h => List.mem_append_left _ h)) (PushDown.pushDown_keeps s _ _ _ _ _ _ ?_)
      intro e he
      left
      simp only [PState.update, ite_true]
      exact List.mem_append_right _ he

/-- The footprint builder's state from the initial one to the built one keeps. -/
theorem footprint_keeps (s : Statement) : PState.Keeps s (PState.initial s) (footprint s).state := by
  unfold footprint ordered
  simp only
  exact (PState.Keeps.foldl (fun st k => readCore_keeps s st k) s.readOrder (PState.initial s)).trans
    (ordered_keeps s _ _ _ [] [])

/-- The built state holds an ON narrowing back only for an item a LEFT JOIN
adds. -/
theorem footprint_leftOn (s : Statement) {i : Nat} (h : ((footprint s).state.items i).leftOn.isSome) :
    s.alwaysBound i = false := by
  have h0 := (footprint_keeps s).1.1 i h
  simp only [PState.initial] at h0
  simp only [Statement.alwaysBound]
  revert h0
  cases (s.item i).left <;> simp

/-- Each edge the footprint builder pushes into a derived item's arms comes from an
edge the derived item holds, through the result column an arm passes the
edge's member's column on to, and its member is an inner join's. -/
theorem footprint_pushed (s : Statement) {e : Edge} (he : e ∈ (footprint s).state.pushed) :
    PState.PushedFrom s (footprint s).state e := by
  rcases (footprint_keeps s).2 e he with h | h
  · simp [PState.initial] at h
  · exact h

/-- The first of three searches of `l` that finds an item, or `first`, is in
any list holding `l` and `first`. -/
theorem getD_find_mem {l : List Nat} {p1 p2 p3 p4 : Nat → Bool} {first : Nat} {S : List Nat}
    (hl : ∀ x ∈ l, x ∈ S) (hfirst : first ∈ S) :
    (((((l.find? p1).orElse fun _ => l.find? p2).orElse fun _ => l.find? p3).orElse
      fun _ => l.find? p4).getD first) ∈ S := by
  cases h1 : l.find? p1 with
  | some x => simpa [h1] using hl x (List.mem_of_find?_eq_some h1)
  | none =>
    cases h2 : l.find? p2 with
    | some x => simpa [h1, h2] using hl x (List.mem_of_find?_eq_some h2)
    | none =>
      cases h3 : l.find? p3 with
      | some x => simpa [h1, h2, h3] using hl x (List.mem_of_find?_eq_some h3)
      | none =>
        cases h4 : l.find? p4 with
        | some x => simpa [h1, h2, h3, h4] using hl x (List.mem_of_find?_eq_some h4)
        | none => simpa [h1, h2, h3, h4] using hfirst

/-- The state after `ordered` places `next` with the items `order` placed
before it. -/
def ordered.placed (s : Statement) (st : PState) (order : List Nat) (next : Nat) : PState :=
  let taken := st.edges.filter fun e => e.member == next && e.placedIn order
  let either := (st.items next).ors.filter fun sides =>
    sides.all fun side => side.edges.all fun e => e.placedIn order
  let st := st.update next fun p => { p with memberships := p.memberships ++ taken, either }
  PushDown.pushOrs s (PushDown.pushDown s s.fuel s.fuel st next none taken) next either

/-- The first item of `l` that `p` takes, or else `l`'s first, is one of
`l`'s. -/
theorem find_orElse_head_mem {l : List Nat} {p : Nat → Bool} {x : Nat}
    (h : (l.find? p).orElse (fun _ => l.head?) = some x) : x ∈ l := by
  cases hf : l.find? p with
  | some y =>
    rw [hf] at h
    simp only [Option.orElse_some, Option.some.injEq] at h
    subst h
    exact List.mem_of_find?_eq_some hf
  | none =>
    rw [hf] at h
    simp only [Option.orElse_none] at h
    exact List.mem_of_mem_head? h

/-- The item placed in another's turn is that one or one of the free items. -/
theorem valuesBefore_mem {s : Statement} {st : PState} {free S : List Nat} {next : Nat}
    (hfree : ∀ x ∈ free, x ∈ S) (hnext : next ∈ S) : valuesBefore s st free next ∈ S := by
  unfold valuesBefore
  split
  · exact hnext
  · simp only
    generalize hf : List.find? _ _ = found
    cases found with
    | none => exact hnext
    | some p =>
      have := List.find?_some hf
      simp only [Bool.and_eq_true] at this
      exact hfree p (List.contains_iff_mem.mp this.1)

/-- A step of placing items finds none left, or places one of those left. -/
theorem ordered_go_place (s : Statement) (fuel : Nat) (all : List Nat) (st : PState) (order waited : List Nat) :
    (all.filter (fun i => !order.contains i) = [] ∧ ordered.go s (fuel + 1) all st order waited = (st, order)) ∨
    ∃ next waited', next ∈ all.filter (fun i => !order.contains i) ∧
      ordered.go s (fuel + 1) all st order waited =
        ordered.go s fuel all (ordered.placed s st order next) (order ++ [next]) waited' := by
  simp only [ordered.go]
  generalize hR : List.filter (fun i => !order.contains i) all = R
  cases R with
  | nil => exact Or.inl ⟨rfl, rfl⟩
  | cons r tail =>
    refine Or.inr ⟨_, _, valuesBefore_mem (fun x hx => (List.mem_filter.mp hx).1) ?_, rfl⟩
    split
    · rename_i i _ hfind
      exact (List.mem_filter.mp (find_orElse_head_mem hfind)).1
    · rename_i first tail' _ hfree
      have hsub : ∀ x ∈ List.filter (fun i => !(waiting s st order (r :: tail)).contains i) (r :: tail),
          x ∈ r :: tail := fun x hx => (List.mem_filter.mp hx).1
      have hfirst : first ∈ r :: tail := hsub first (by rw [hfree]; simp)
      exact getD_find_mem (fun x hx => hsub x (List.mem_filter.mp hx).1) hfirst
    · exact List.mem_cons_self

/-- Placing an item leaves fewer to place. -/
theorem remaining_shrinks {all order : List Nat} {next : Nat}
    (h : next ∈ all.filter (fun i => !order.contains i)) :
    (all.filter (fun i => !(order ++ [next]).contains i)).length <
      (all.filter (fun i => !order.contains i)).length := by
  have heq : all.filter (fun i => !(order ++ [next]).contains i) =
      (all.filter (fun i => !order.contains i)).filter (fun i => i != next) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro i _
    simp only [List.contains_append, List.contains_cons, List.contains_nil, Bool.or_false,
      Bool.not_or]
    cases order.contains i <;> cases hi : (i == next) <;> simp_all [bne]
  rw [heq, List.length_filter_lt_length_iff_exists]
  exact ⟨next, h, by simp⟩

/-- With a step for each item not yet found, a closure takes every item it
takes given what it found. -/
theorem closure_closed (items : List Nat) (adds : List Nat → Nat → Bool) :
    ∀ (fuel : Nat) (found : List Nat),
      (items.filter fun i => !found.contains i).length ≤ fuel →
      ∀ i ∈ items, adds (closure items adds fuel found) i = true →
        i ∈ closure items adds fuel found
  | 0, found, hlen, i, hi, _ => by
    have hnil : items.filter (fun i => !found.contains i) = [] :=
      List.eq_nil_of_length_eq_zero (by omega)
    have := List.filter_eq_nil_iff.mp hnil i hi
    simpa [closure] using this
  | fuel + 1, found, hlen, i, hi, hadds => by
    unfold closure at hadds ⊢
    cases hfind : items.find? (fun i => !found.contains i && adds found i) with
    | none =>
      simp only [hfind] at hadds ⊢
      have := List.find?_eq_none.mp hfind i hi
      cases hc : found.contains i with
      | true => simpa using hc
      | false =>
        rw [hc, hadds] at this
        exact absurd rfl this
    | some j =>
      simp only [hfind] at hadds ⊢
      have hj := List.mem_of_find?_eq_some hfind
      have hnew : found.contains j = false := by
        have := List.find?_some hfind
        simp only [Bool.and_eq_true, Bool.not_eq_true'] at this
        exact this.1
      have hshrink := remaining_shrinks (all := items) (order := found) (next := j)
        (List.mem_filter.mpr ⟨hj, by rw [hnew]; rfl⟩)
      exact closure_closed items adds fuel _ (by omega) i hi hadds

/-- An item that a waiting derived item could pass edges into waits too, so
the footprint builder places it after that item, which then passes them into it. -/
theorem waiting_receivers (s : Statement) (st : PState) (order remaining : List Nat) {d i : Nat}
    (hd : d ∈ waiting s st order remaining) (hi : i ∈ receivers s st d) (hr : i ∈ remaining) :
    i ∈ waiting s st order remaining := by
  unfold waiting at hd ⊢
  refine closure_closed _ _ _ _ (List.length_filter_le _ _) i hr ?_
  simp only [received, Bool.or_eq_true, List.any_eq_true]
  exact Or.inr ⟨d, hd, by simpa using hi⟩

/-- Placing items from `all` after `order` adds each item once, and with fuel
for every item left, places them all. -/
theorem ordered_go_order (s : Statement) : ∀ (fuel : Nat) (all : List Nat) (st : PState)
    (order waited : List Nat), order.Nodup →
    ((ordered.go s fuel all st order waited).2).Nodup ∧
      ((all.filter (fun i => !order.contains i)).length ≤ fuel →
        ∀ i ∈ all, i ∈ (ordered.go s fuel all st order waited).2)
  | 0, all, st, order, waited, hnd => by
    refine ⟨hnd, fun hlen i hi => ?_⟩
    have hnil : all.filter (fun i => !order.contains i) = [] := List.eq_nil_of_length_eq_zero (by omega)
    have := List.filter_eq_nil_iff.mp hnil i hi
    simpa [ordered.go] using this
  | fuel + 1, all, st, order, waited, hnd => by
    rcases ordered_go_place s fuel all st order waited with ⟨hnil, heq⟩ | ⟨next, waited', hnext, heq⟩
    · rw [heq]
      refine ⟨hnd, fun _ i hi => ?_⟩
      have := List.filter_eq_nil_iff.mp hnil i hi
      simpa using this
    · rw [heq]
      have hnin : next ∉ order := by
        have := (List.mem_filter.mp hnext).2
        simpa using this
      have hnd' : (order ++ [next]).Nodup :=
        List.nodup_append.mpr ⟨hnd, (by simp), fun a ha b hb => by
          simp only [List.mem_singleton] at hb
          subst hb
          exact fun e => hnin (e ▸ ha)⟩
      obtain ⟨h1, h2⟩ := ordered_go_order s fuel all _ (order ++ [next]) waited' hnd'
      exact ⟨h1, fun hlen => h2 (by have := remaining_shrinks hnext; omega)⟩

/-- The footprint builder places each item once, and every item of every core. -/
theorem footprint_order (s : Statement) : (footprint s).order.Nodup ∧
    ∀ k, k < s.cores.length → ∀ i ∈ (s.core k).items, i ∈ (footprint s).order := by
  unfold footprint ordered
  simp only
  obtain ⟨hnd, hall⟩ := ordered_go_order s _ ((List.range s.cores.length).flatMap fun k =>
    (s.core k).items) (s.readOrder.foldl (readCore s) (PState.initial s)) [] [] List.nodup_nil
  refine ⟨hnd, fun k hk i hi => hall (List.length_filter_le _ _) i ?_⟩
  exact List.mem_flatMap.mpr ⟨k, List.mem_range.mpr hk, hi⟩


/-! Edges to a subquery's source. A condition's reader promises that such an
edge's partner sits in an arm of one of the condition's subqueries
(`Edge.NestedIn`), and the footprint builder moves an edge's member only, so every
edge of the built state to a subquery's source has a partner in an arm of
some core's subquery (`footprint_nestedOK`): never an item of the statement's own
core, which sits in no core. -/

/-- Whether an edge to a subquery's source, or to the source a derived
item passes a column on from, has its partner in an arm of a query some core
reads. -/
def Edge.NestedOK (s : Statement) (e : Edge) : Prop :=
  e.nested = true → ∃ k, ∃ q ∈ s.nestedQueries k, (s.item e.partner).core ∈ (s.query q).arms

/-- Whether every edge of the narrowing keeps `Edge.NestedOK`. -/
def Narrowing.NestedOK (s : Statement) (n : Narrowing) : Prop := ∀ e ∈ n.edges, e.NestedOK s

/-- Whether every edge, membership and held edge of the state keeps
`Edge.NestedOK`, and each item's memberships are edges from it. -/
def PState.NestedOK (s : Statement) (st : PState) : Prop :=
  (∀ e ∈ st.edges, e.NestedOK s) ∧ (∀ i, ∀ m ∈ (st.items i).memberships, m.member = i ∧ m.NestedOK s) ∧
    ∀ i n, (st.items i).leftOn = some n → n.NestedOK s

theorem PState.NestedOK.update {s : Statement} {st : PState} (h : st.NestedOK s) {i : Nat}
    {f : PItem → PItem} (hm : ∀ m ∈ (f (st.items i)).memberships, m.member = i ∧ m.NestedOK s)
    (hl : ∀ n, (f (st.items i)).leftOn = some n → n.NestedOK s) : (st.update i f).NestedOK s := by
  refine ⟨h.1, fun j m hmj => ?_, fun j n hn => ?_⟩
  · simp only [PState.update] at hmj
    split at hmj
    · rename_i hji; subst hji; exact hm m hmj
    · exact h.2.1 j m hmj
  · simp only [PState.update] at hn
    split at hn
    · rename_i hji; subst hji; exact hl n hn
    · exact h.2.2 j n hn

/-- An update that keeps an item's memberships and keeps or drops its held
narrowing keeps the edges. -/
theorem PState.NestedOK.update_same {s : Statement} {st : PState} (h : st.NestedOK s) {i : Nat}
    {f : PItem → PItem} (hm : (f (st.items i)).memberships = (st.items i).memberships)
    (hl : ∀ n, (f (st.items i)).leftOn = some n → (st.items i).leftOn = some n) :
    (st.update i f).NestedOK s :=
  h.update (fun m hmem => h.2.1 i m (hm ▸ hmem)) (fun n hn => h.2.2 i n (hl n hn))

theorem PState.NestedOK.addTerm {s : Statement} {st : PState} (h : st.NestedOK s) (i : Nat) (t : STerm) :
    (st.addTerm i t).NestedOK s :=
  h.update_same rfl (fun _ hn => hn)

theorem PState.NestedOK.add {s : Statement} {st : PState} (h : st.NestedOK s) {n : Narrowing}
    (hn : n.NestedOK s) : (st.add n).1.NestedOK s := by
  simp only [PState.add]
  have hterms := foldl_invariant (P := PState.NestedOK s) (g := fun st (x : Nat × STerm) => st.addTerm x.1 x.2)
    n.terms (fun st x _ hst => hst.addTerm x.1 x.2) st h
  have hors := foldl_invariant (P := PState.NestedOK s) (g := fun st (d : Disjunction) =>
    st.update d.item fun p => { p with ors := p.ors ++ [d.sides] })
    n.ors (fun st d _ hst => hst.update_same rfl (fun _ hl => hl)) _ hterms
  refine ⟨fun e he => ?_, hors.2.1, hors.2.2⟩
  rcases List.mem_append.mp (mem_addOnce.mp he) with he | he
  · exact hors.1 e he
  · exact hn e he

theorem PState.NestedOK.narrow {s : Statement} :
    ∀ (fuel : Nat) {st : PState} {n : Narrowing}, st.NestedOK s → n.NestedOK s →
      (PState.narrow fuel st n).NestedOK s
  | 0, _, _, h, _ => h
  | fuel + 1, st, n, h, hn => by
    simp only [PState.narrow]
    refine foldl_invariant _ (fun st' i _ hst' => ?_) _ (h.add (fun e he => hn e (List.mem_filter.mp he).1))
    split
    · rename_i held hheld
      exact PState.NestedOK.narrow fuel (hst'.update_same rfl (by simp))
        (hst'.2.2 i held hheld)
    · exact hst'

theorem PState.NestedOK.joinInner {s : Statement} {st : PState} (h : st.NestedOK s) (fuel i : Nat) :
    (st.joinInner fuel i).NestedOK s := by
  unfold PState.joinInner
  split
  · rename_i held hheld
    exact PState.NestedOK.narrow fuel (h.update_same rfl (by simp)) (h.2.2 i held hheld)
  · exact h

theorem PState.NestedOK.narrowOn {s : Statement} {st : PState} (h : st.NestedOK s) (fuel i : Nat)
    {n : Narrowing} (hn : n.NestedOK s) : (st.narrowOn fuel i n).NestedOK s := by
  unfold PState.narrowOn
  simp only [Narrowing.split]
  have hown := h.add (n := ⟨n.terms.filter (·.1 == i), n.edges.filter (Edge.ownOn i),
    n.ors.filter (Disjunction.ownOn i)⟩) (fun e he => hn e (List.mem_filter.mp he).1)
  have hothers : Narrowing.NestedOK s ⟨n.terms.filter (·.1 != i), n.edges.filter (!Edge.ownOn i ·),
      n.ors.filter (!Disjunction.ownOn i ·)⟩ := fun e he => hn e (List.mem_filter.mp he).1
  split
  · rename_i held hheld
    refine hown.update (fun m hm => hown.2.1 i m hm) ?_
    intro n' hn'
    simp only [Option.some.injEq] at hn'
    subst hn'
    intro e he
    rcases List.mem_append.mp he with he | he
    · exact hown.2.2 i held hheld e he
    · exact hothers e he
  · exact PState.NestedOK.narrow fuel hown hothers

theorem PState.NestedOK.carry {s : Statement} {st : PState} (h : st.NestedOK s) (k : Nat) :
    (Transfer.carry s st k).NestedOK s :=
  foldl_invariant _ (fun st x _ hst => by
    unfold Transfer.addCarried
    exact hst.update_same rfl (fun _ hl => hl)) _ h

/-- An edge `pushDown` passes into an arm keeps its partner, partner value,
NULL matching and whether the partner is a subquery's source. -/
theorem Edge.NestedOK.moved {s : Statement} {e : Edge} (h : e.NestedOK s) (m : Nat)
    (value : PValue) : Edge.NestedOK s { e with member := m, memberValue := value, pushed := true } :=
  h

theorem PState.NestedOK.pushDown {s : Statement} (narrowFuel : Nat) :
    ∀ (fuel : Nat) {st : PState} (item : Nat) (term : Option STerm) {edges : List Edge},
      st.NestedOK s → (∀ e ∈ edges, e.NestedOK s) →
      (PushDown.pushDown s narrowFuel fuel st item term edges).NestedOK s
  | 0, _, _, _, _, h, _ => h
  | fuel + 1, st, item, term, edges, h, hedges => by
    simp only [PushDown.pushDown]
    split
    · exact h
    · split
      · exact h
      · refine foldl_invariant _ (fun st0 arm _ hst0 => ?_) _ h
        refine foldl_invariant _ (fun st1 target _ hst1 => ?_) _ hst0
        apply PState.NestedOK.pushDown narrowFuel fuel
        · have hpassed : ∀ e ∈ PushDown.passedInto s (st1.items target).leftOn.isSome target
              (PushDown.renameInto arm target) edges, e.NestedOK s := by
            intro e he
            obtain ⟨e0, he0, value, _, rfl⟩ := PushDown.mem_passed he
            exact (hedges e0 he0).moved target value
          have hst2 : ∀ (renamed : Option STerm), (match renamed with
              | some r => st1.addTerm target r
              | none => st1).NestedOK s := by
            intro renamed
            cases renamed
            · exact hst1
            · exact hst1.addTerm target _
          split
          · apply PState.NestedOK.joinInner
            exact ⟨fun e he => (List.mem_append.mp (mem_addOnce.mp he)).elim ((hst2 _).1 e) (hpassed e),
              (hst2 _).2.1, (hst2 _).2.2⟩
          · exact ⟨fun e he => (List.mem_append.mp (mem_addOnce.mp he)).elim ((hst2 _).1 e) (hpassed e),
              (hst2 _).2.1, (hst2 _).2.2⟩
        · intro e he
          obtain ⟨e0, he0, value, _, rfl⟩ := PushDown.mem_passed he
          exact (hedges e0 he0).moved target value

/-- The subqueries of a core's conditions are the core's subqueries. -/
theorem Core.cond_queries {c : Core} {cd : Cond} {p : Place} (hcd : (cd, p) ∈ c.conds) {q : Nat}
    (hq : q ∈ cd.queries) : q ∈ c.subqueries := by
  unfold Core.subqueries
  exact List.mem_eraseDups.mpr (List.mem_append_left _ (List.mem_append_right _
    (List.mem_flatMap.mpr ⟨(cd, p), hcd, hq⟩)))

theorem PState.NestedOK.pushCarried {s : Statement} {st : PState} (h : st.NestedOK s) (fuel item : Nat)
    (term : Option STerm) : (Transfer.pushCarried s fuel st item term).NestedOK s := by
  have hc := Transfer.pushCarried_changes s fuel st item term
  refine ⟨by rw [hc.1]; exact h.1, fun i m hm => ?_, fun i n hn => ?_⟩
  · rw [hc.field (·.memberships) (fun _ _ => rfl)] at hm
    exact h.2.1 i m hm
  · rw [hc.field (·.leftOn) (fun _ _ => rfl)] at hn
    exact h.2.2 i n hn

theorem PState.NestedOK.readCore {s : Statement} {st : PState} (h : st.NestedOK s) (k : Nat) :
    (SqliveNarrowing.readCore s st k).NestedOK s := by
  unfold SqliveNarrowing.readCore
  simp only
  refine foldl_invariant (P := PState.NestedOK s) _
    (fun st i _ hst => PState.NestedOK.pushCarried hst s.fuel i (st.items i).carried) _ ?_
  refine foldl_invariant _ (fun st i _ hst => PState.NestedOK.pushDown _ _ i _ hst (by simp)) _ ?_
  refine PState.NestedOK.carry ?_ k
  refine foldl_invariant _ (fun st x hx hst => ?_) _ h
  obtain ⟨n, p⟩ := x
  have hread : ∀ x ∈ (s.core k).conds.map fun (cd, p) => (readCondition s k cd, p),
      x.1.NestedOK s := by
    intro x hx e he
    obtain ⟨⟨cd, p'⟩, hcd, rfl⟩ := List.mem_map.mp hx
    intro hnest
    have hin := (readCondition_sound s k cd).2.1 e he |>.2.2.2.2.2.1
    cases hv : e.via with
    | none =>
      obtain ⟨q, hq, harm⟩ := hin.1 hnest hv
      exact ⟨k, q, List.mem_append_right _ (Core.cond_queries hcd hq), harm⟩
    | some dp =>
      obtain ⟨⟨_, _, _, ⟨c, c', hc⟩, hrename, _⟩, _⟩ := (hin.2 dp.1 dp.2 hv).1 hnest
      have hps := hrename c c' hc
      obtain ⟨qd, v, a, hkind, harms, _, _, _, hd, _, hxa, _⟩ := Passed.passedSource_facts hps
      exact ⟨(s.item dp.1).core, qd,
        List.mem_append_left _ (List.mem_filterMap.mpr ⟨dp.1, hd, by simp [hkind]⟩),
        by rw [hxa, harms]; simp⟩
  have hn : n.NestedOK s := by
    rcases List.mem_append.mp hx with hx | hx
    · exact hread _ (List.mem_filter.mp hx).1
    · exact hread _ (List.mem_filter.mp hx).1
  cases p
  · exact PState.NestedOK.narrow _ hst hn
  · exact hst.narrowOn _ _ hn

theorem PState.NestedOK.pushOrs {s : Statement} {st : PState} (h : st.NestedOK s) (item : Nat)
    (ors : List (List Side)) : (PushDown.pushOrs s st item ors).NestedOK s := by
  have hadds := PushDown.pushOrs_adds s st item ors
  refine ⟨by rw [hadds.1]; exact h.1, fun i m hm => ?_, fun i n hn => ?_⟩
  · rw [hadds.field (·.memberships) (fun _ _ => rfl)] at hm
    exact h.2.1 i m hm
  · rw [hadds.field (·.leftOn) (fun _ _ => rfl)] at hn
    exact h.2.2 i n hn

theorem PState.NestedOK.ordered {s : Statement} :
    ∀ (fuel : Nat) (all : List Nat) {st : PState} (order waited : List Nat), st.NestedOK s →
      (SqliveNarrowing.ordered.go s fuel all st order waited).1.NestedOK s
  | 0, _, _, _, _, h => h
  | fuel + 1, all, st, order, waited, h => by
    simp only [SqliveNarrowing.ordered.go]
    split
    · exact h
    · apply PState.NestedOK.ordered fuel
      refine PState.NestedOK.pushOrs ?_ _ _
      refine PState.NestedOK.pushDown _ _ _ _ (h.update ?_ ?_) ?_
      · intro m hm
        rcases List.mem_append.mp hm with hm | hm
        · exact h.2.1 _ m hm
        · have := List.mem_filter.mp hm
          simp only [Bool.and_eq_true, beq_iff_eq] at this
          exact ⟨this.2.1, h.1 m this.1⟩
      · exact h.2.2 _
      · exact fun e he => h.1 e (List.mem_filter.mp he).1

/-- Every edge, membership and held edge of the built state to a
subquery's source has its partner in an arm of a subquery of some core, and
each item's memberships are edges from it. -/
theorem footprint_nestedOK (s : Statement) : (footprint s).state.NestedOK s := by
  unfold footprint ordered
  simp only
  refine PState.NestedOK.ordered _ _ _ _ ?_
  refine foldl_invariant _ (fun st k _ hst => hst.readCore k) _ ?_
  refine ⟨fun e he => by simp [PState.initial] at he, fun i m hm => by simp [PState.initial] at hm,
    fun i n hn => ?_⟩
  simp only [PState.initial] at hn
  split at hn
  · cases hn; intro e he; cases he
  · cases hn


/-! What each item takes values from. The footprint builder sets an item's
memberships and the ORs it keeps only as it places the item, from edges and
sides whose partners it placed before (`footprint_placedBefore`); no other step
changes them. -/

/-- `st'` holds the memberships and kept ORs `st` holds, and the same pushed
ORs. -/
def PState.SameLinks (st st' : PState) : Prop :=
  ∀ i, (st'.items i).memberships = (st.items i).memberships ∧
    (st'.items i).either = (st.items i).either ∧ st'.pushedOrs = st.pushedOrs

theorem PState.SameLinks.refl (st : PState) : st.SameLinks st := fun _ => ⟨rfl, rfl, rfl⟩

theorem PState.SameLinks.trans {a b c : PState} (hab : a.SameLinks b) (hbc : b.SameLinks c) :
    a.SameLinks c := fun i => ⟨(hbc i).1.trans (hab i).1, (hbc i).2.1.trans (hab i).2.1,
      (hbc i).2.2.trans (hab i).2.2⟩

theorem PState.SameLinks.foldl {α : Type} {g : PState → α → PState}
    (hg : ∀ (st : PState) (x : α), st.SameLinks (g st x)) :
    ∀ (l : List α) (st : PState), st.SameLinks (l.foldl g st)
  | [], st => PState.SameLinks.refl st
  | x :: l, st => (hg st x).trans (PState.SameLinks.foldl hg l (g st x))

theorem PState.sameLinks_update {st : PState} {i : Nat} {f : PItem → PItem}
    (hm : (f (st.items i)).memberships = (st.items i).memberships)
    (he : (f (st.items i)).either = (st.items i).either) : st.SameLinks (st.update i f) := by
  intro j
  simp only [PState.update]
  split
  · rename_i hji; subst hji; exact ⟨hm, he, trivial⟩
  · exact ⟨rfl, rfl, trivial⟩

theorem PState.sameLinks_addTerm (st : PState) (i : Nat) (t : STerm) : st.SameLinks (st.addTerm i t) :=
  PState.sameLinks_update rfl rfl

theorem PState.sameLinks_add (st : PState) (n : Narrowing) : st.SameLinks (st.add n).1 := by
  simp only [PState.add]
  exact (PState.SameLinks.foldl (fun st (x : Nat × STerm) => PState.sameLinks_addTerm st x.1 x.2) _ _).trans
    ((PState.SameLinks.foldl (g := fun st (d : Disjunction) =>
      st.update d.item fun p => { p with ors := p.ors ++ [d.sides] })
      (fun st d => PState.sameLinks_update rfl rfl) _ _).trans (fun _ => ⟨rfl, rfl, rfl⟩))

theorem PState.sameLinks_narrow : ∀ (fuel : Nat) (st : PState) (n : Narrowing),
    st.SameLinks (PState.narrow fuel st n)
  | 0, st, _ => PState.SameLinks.refl st
  | fuel + 1, st, n => by
    simp only [PState.narrow]
    refine (PState.sameLinks_add st _).trans (PState.SameLinks.foldl (fun st' i => ?_) _ _)
    split
    · exact (PState.sameLinks_update rfl rfl).trans (PState.sameLinks_narrow fuel _ _)
    · exact PState.SameLinks.refl _

theorem PState.sameLinks_joinInner (fuel : Nat) (st : PState) (i : Nat) :
    st.SameLinks (st.joinInner fuel i) := by
  unfold PState.joinInner
  split
  · exact (PState.sameLinks_update rfl rfl).trans (PState.sameLinks_narrow fuel _ _)
  · exact PState.SameLinks.refl _

theorem PState.sameLinks_narrowOn (fuel : Nat) (st : PState) (i : Nat) (n : Narrowing) :
    st.SameLinks (st.narrowOn fuel i n) := by
  unfold PState.narrowOn
  generalize n.split i = x
  obtain ⟨own, others⟩ := x
  simp only
  refine (PState.sameLinks_add st own).trans ?_
  split
  · exact PState.sameLinks_update rfl rfl
  · exact PState.sameLinks_narrow fuel _ _

theorem Transfer.sameLinks_carry (s : Statement) (st : PState) (k : Nat) :
    st.SameLinks (Transfer.carry s st k) :=
  PState.SameLinks.foldl (fun st (x : Nat × STerm) => by
    unfold Transfer.addCarried
    exact PState.sameLinks_update rfl rfl) _ st

theorem PushDown.sameLinks_pushDown (s : Statement) (narrowFuel : Nat) :
    ∀ (fuel : Nat) (st : PState) (item : Nat) (term : Option STerm) (edges : List Edge),
      st.SameLinks (PushDown.pushDown s narrowFuel fuel st item term edges)
  | 0, st, _, _, _ => PState.SameLinks.refl st
  | fuel + 1, st, item, term, edges => by
    simp only [PushDown.pushDown]
    split
    · exact PState.SameLinks.refl st
    · split
      · exact PState.SameLinks.refl st
      · refine PState.SameLinks.foldl (fun st0 arm => ?_) _ st
        refine PState.SameLinks.foldl (fun st1 target => ?_) _ st0
        refine PState.SameLinks.trans ?_ (PushDown.sameLinks_pushDown s narrowFuel fuel _ _ _ _)
        have h2 : ∀ (renamed : Option STerm), st1.SameLinks (match renamed with
            | some r => st1.addTerm target r
            | none => st1) := by
          intro renamed
          cases renamed
          · exact PState.SameLinks.refl st1
          · exact PState.sameLinks_addTerm st1 target _
        have hrec : ∀ (st2 : PState) (passed : List Edge),
            st2.SameLinks { st2 with edges := addOnce st2.edges passed, pushed := st2.pushed ++ passed } :=
          fun _ _ _ => ⟨rfl, rfl, rfl⟩
        split
        · exact (h2 _).trans ((hrec _ _).trans (PState.sameLinks_joinInner _ _ _))
        · exact (h2 _).trans (hrec _ _)

theorem Transfer.sameLinks_pushCarried (s : Statement) (fuel : Nat) (st : PState) (item : Nat)
    (term : Option STerm) : st.SameLinks (Transfer.pushCarried s fuel st item term) := by
  have hc := Transfer.pushCarried_changes s fuel st item term
  exact fun i => ⟨hc.field (·.memberships) (fun _ _ => rfl) i, hc.field (·.either) (fun _ _ => rfl) i,
    hc.2.2.1⟩

theorem sameLinks_readCore (s : Statement) (st : PState) (k : Nat) :
    st.SameLinks (readCore s st k) := by
  unfold readCore
  simp only
  refine PState.SameLinks.trans ?_ (PState.SameLinks.foldl
    (fun st i => Transfer.sameLinks_pushCarried s _ st i _) _ _)
  refine PState.SameLinks.trans ?_ (PState.SameLinks.foldl
    (fun st i => PushDown.sameLinks_pushDown s _ _ st i _ _) _ _)
  refine PState.SameLinks.trans ?_ (Transfer.sameLinks_carry s _ k)
  refine PState.SameLinks.foldl (fun st x => ?_) _ st
  obtain ⟨n, p⟩ := x
  cases p
  · exact PState.sameLinks_narrow _ _ _
  · exact PState.sameLinks_narrowOn _ _ _ _

/-- Whether `pre` holds an edge's partner and the derived item it reads
through, if any. -/
def Edge.Before (pre : List Nat) (e : Edge) : Prop :=
  e.partner ∈ pre ∧ ∀ d pc, e.via = some (d, pc) → e.nested = true → d ∈ pre

theorem Edge.before_of_placedIn {order : List Nat} {e : Edge} (h : e.placedIn order = true) :
    e.Before order := by
  unfold Edge.placedIn at h
  simp only [Bool.and_eq_true, List.contains_iff_mem] at h
  refine ⟨h.1, fun d pc hv hn => ?_⟩
  have := h.2
  rw [hv] at this
  simpa [hn] using this

/-- Whether each item placed in `order` takes its memberships' values and
its kept ORs' sides' values from items placed before it, through derived
items placed before it, and each item not placed has no membership and keeps
no OR. -/
def PState.PlacedLinks (st : PState) (order : List Nat) : Prop :=
  ∀ i, (i ∉ order → (st.items i).memberships = [] ∧ (st.items i).either = []) ∧
    (∀ m ∈ (st.items i).memberships, ∃ pre post, order = pre ++ i :: post ∧ m.Before pre) ∧
    ∀ sides ∈ (st.items i).either, ∀ side ∈ sides, ∀ e ∈ side.edges,
      ∃ pre post, order = pre ++ i :: post ∧ e.Before pre

theorem PState.PlacedLinks.placed {s : Statement} {st : PState} {order : List Nat}
    (h : st.PlacedLinks order) {next : Nat} (hnext : next ∉ order) :
    (ordered.placed s st order next).PlacedLinks (order ++ [next]) := by
  unfold ordered.placed
  simp only
  generalize hst' : st.update next _ = st'
  have hsame := PushDown.sameLinks_pushDown s s.fuel s.fuel st' next none
    (st.edges.filter fun e => e.member == next && e.placedIn order)
  generalize PushDown.pushDown s s.fuel s.fuel st' next none _ = st'' at hsame
  have hext : ∀ {i : Nat} {x : Edge}, (∃ pre post, order = pre ++ i :: post ∧ x.Before pre) →
      ∃ pre post, order ++ [next] = pre ++ i :: post ∧ x.Before pre := by
    rintro i x ⟨pre, post, heq, hx⟩
    exact ⟨pre, post ++ [next], by simp [heq], hx⟩
  intro i
  have hadds := PushDown.pushOrs_adds s st'' next ((st.items next).ors.filter fun sides =>
    sides.all fun side => side.edges.all fun e => e.placedIn order)
  rw [hadds.field (·.memberships) (fun _ _ => rfl), hadds.field (·.either) (fun _ _ => rfl),
    (hsame i).1, (hsame i).2.1]
  subst hst'
  simp only [PState.update]
  split
  · rename_i hi
    subst hi
    obtain ⟨hm0, he0⟩ := (h i).1 hnext
    refine ⟨fun hn => absurd (List.mem_append_right _ (List.mem_singleton_self i)) hn, ?_, ?_⟩
    · intro m hm
      simp only [hm0, List.nil_append, List.mem_filter, Bool.and_eq_true, beq_iff_eq] at hm
      exact ⟨order, [], rfl, Edge.before_of_placedIn hm.2.2⟩
    · intro sides hsides side hside e he
      simp only [List.mem_filter, List.all_eq_true] at hsides
      exact ⟨order, [], rfl, Edge.before_of_placedIn (hsides.2 side hside e he)⟩
  · rename_i hi
    refine ⟨fun hn => (h i).1 (fun ho => hn (List.mem_append_left _ ho)),
      fun m hm => hext ((h i).2.1 m hm), fun sides hs side hside e he => hext ((h i).2.2 sides hs side hside e he)⟩

theorem ordered_go_placedLinks (s : Statement) : ∀ (fuel : Nat) (all : List Nat) (st : PState)
    (order waited : List Nat), st.PlacedLinks order →
    (ordered.go s fuel all st order waited).1.PlacedLinks (ordered.go s fuel all st order waited).2
  | 0, _, _, _, _, h => h
  | fuel + 1, all, st, order, waited, h => by
    rcases ordered_go_place s fuel all st order waited with ⟨_, heq⟩ | ⟨next, waited', hnext, heq⟩
    · rw [heq]; exact h
    · rw [heq]
      have hnin : next ∉ order := by
        have := (List.mem_filter.mp hnext).2
        simpa using this
      exact ordered_go_placedLinks s fuel all _ _ _ (h.placed hnin)

/-- Each item's memberships, and the sides of each OR it keeps, take values
from items the footprint builder placed before it, through derived items it placed
before it. -/
theorem footprint_before (s : Statement) (i : Nat) :
    (∀ m ∈ ((footprint s).state.items i).memberships,
      ∃ pre post, (footprint s).order = pre ++ i :: post ∧ m.Before pre) ∧
    ∀ sides ∈ ((footprint s).state.items i).either, ∀ side ∈ sides, ∀ e ∈ side.edges,
      ∃ pre post, (footprint s).order = pre ++ i :: post ∧ e.Before pre := by
  unfold footprint ordered
  simp only
  refine (ordered_go_placedLinks s _ _ _ [] [] (fun j => ?_) i).2
  have hsame := PState.SameLinks.foldl (fun st k => sameLinks_readCore s st k) s.readOrder (PState.initial s) j
  rw [hsame.1, hsame.2.1]
  simp [PState.initial]

/-- Each item's memberships, and the sides of each OR it keeps, take values
from items the footprint builder placed before it. -/
theorem footprint_placedBefore (s : Statement) (i : Nat) :
    (∀ m ∈ ((footprint s).state.items i).memberships,
      ∃ pre post, (footprint s).order = pre ++ i :: post ∧ m.partner ∈ pre) ∧
    ∀ sides ∈ ((footprint s).state.items i).either, ∀ side ∈ sides, ∀ e ∈ side.edges,
      ∃ pre post, (footprint s).order = pre ++ i :: post ∧ e.partner ∈ pre :=
  ⟨fun m hm => by
    obtain ⟨pre, post, h, hb⟩ := (footprint_before s i).1 m hm
    exact ⟨pre, post, h, hb.1⟩,
  fun sides hs side hside e he => by
    obtain ⟨pre, post, h, hb⟩ := (footprint_before s i).2 sides hs side hside e he
    exact ⟨pre, post, h, hb.1⟩⟩

/-! Where a pushed OR comes from. -/

/-- Where a pushed OR, given to `target`, comes from: an arm of a derived
item's query, which has no LIMIT and no OFFSET and calls no window function,
passes columns of `target` on, and the derived item, placed in `order`, keeps
an OR whose sides, each as it says of `target`, are the pushed OR's. -/
def PState.PushedOrFrom (s : Statement) (st : PState) (order : List Nat) (target : Nat)
    (sides : List Side) : Prop :=
  ∃ d q v k rename sides0, (s.item d).kind = .derived q v ∧ (s.query q).limit = none ∧
    (s.query q).offset = none ∧ k ∈ (s.query q).arms ∧ (s.core k).windowed = false ∧
    (s.item target).core = k ∧ sides0 ≠ [] ∧
    (∀ c c', rename c = some c' →
      ((s.core k).aggregated = false ∨ (s.core k).groupBy.contains (.col target c') = true) ∧
      (s.core k).output[c]? = some (.expr (.col target c'))) ∧
    d ∈ order ∧ sides0 ∈ (st.items d).either ∧ sides = sides0.map (PushDown.sideInto s target rename)

def PState.OrsFrom (s : Statement) (st : PState) (order : List Nat) : Prop :=
  ∀ x ∈ st.pushedOrs, PState.PushedOrFrom s st order x.1 x.2

theorem PState.OrsFrom.placed {s : Statement} {st : PState} {order : List Nat}
    (h : st.OrsFrom s order) {next : Nat} (hnext : next ∉ order) :
    (ordered.placed s st order next).OrsFrom s (order ++ [next]) := by
  unfold ordered.placed
  simp only
  generalize hE : (st.items next).ors.filter (fun sides =>
    sides.all fun side => side.edges.all fun e => e.placedIn order) = either
  generalize hst' : st.update next _ = st'
  have hsame := PushDown.sameLinks_pushDown s s.fuel s.fuel st' next none
    (st.edges.filter fun e => e.member == next && e.placedIn order)
  generalize PushDown.pushDown s s.fuel s.fuel st' next none _ = st'' at hsame
  have heither : ∀ i, (st''.items i).either = if i = next then either else (st.items i).either := by
    intro i
    rw [(hsame i).2.1]
    subst hst'
    simp only [PState.update]
    split <;> rfl
  have hpushed : st''.pushedOrs = st.pushedOrs := by
    rw [(hsame 0).2.2]
    subst hst'
    rfl
  have hfinal : ∀ i, ((PushDown.pushOrs s st'' next either).items i).either = (st''.items i).either :=
    fun i => (PushDown.pushOrs_adds s st'' next either).field (·.either) (fun _ _ => rfl) i
  let P := fun x : PState => (∀ i, (x.items i).either = (st''.items i).either) ∧
    ∀ y ∈ x.pushedOrs, y ∈ st''.pushedOrs ∨
      ∀ z : PState, (∀ i, (z.items i).either = (st''.items i).either) →
        PState.PushedOrFrom s z (order ++ [next]) y.1 y.2
  have hall : P (PushDown.pushOrs s st'' next either) := by
    refine PushDown.pushOrs_induct (P := P) ⟨fun _ => rfl, fun y hy => Or.inl hy⟩
      (fun found hfound arm harm sides hsides target htarget x hx => ?_)
    rcases PushDown.passOr_cases s target (PushDown.renameInto arm target) sides x with h | ⟨hne, _, h⟩
    · rw [h]; exact hx
    · rw [h]
      refine ⟨fun i => ?_, fun y hy => ?_⟩
      · simp only [PState.update]
        split
        · rename_i hi; subst hi; exact hx.1 i
        · exact hx.1 i
      · rcases List.mem_append.mp hy with hy | hy
        · exact hx.2 y hy
        · simp only [List.mem_singleton] at hy
          subst hy
          refine Or.inr fun z hz => ?_
          obtain ⟨q, v, k, hkind, hlim, hoff, hk, hwin, hthrough⟩ := PushDown.mem_arms hfound harm
          obtain ⟨c0, _, hc0⟩ := List.mem_filterMap.mp (List.mem_eraseDups.mp htarget)
          obtain ⟨⟨t0, c0'⟩, hc0', ht0⟩ := Option.map_eq_some_iff.mp hc0
          simp only at ht0
          subst ht0
          refine ⟨next, q, v, k, PushDown.renameInto arm t0, sides, hkind, hlim, hoff, hk, hwin,
            (hthrough c0 t0 c0' hc0').1, hne, fun c c' hc => ?_,
            List.mem_append_right _ (List.mem_singleton_self _), ?_, rfl⟩
          · exact (hthrough c t0 c' (PushDown.renameInto_some hc)).2
          · rw [hz, heither]
            simpa using hsides
  intro y hy
  rcases hall.2 y hy with hold | hnew
  · obtain ⟨d, q, v, k, rename, sides0, hkind, hlim, hoff, hk, hwin, hcore, hne, hcols, hd, hs0,
      heq⟩ := h y (hpushed ▸ hold)
    have hdn : d ≠ next := fun hd' => hnext (hd' ▸ hd)
    refine ⟨d, q, v, k, rename, sides0, hkind, hlim, hoff, hk, hwin, hcore, hne, hcols,
      List.mem_append_left _ hd, ?_, heq⟩
    rw [hfinal, heither]
    simpa [hdn] using hs0
  · exact hnew _ hfinal

theorem ordered_go_orsFrom (s : Statement) : ∀ (fuel : Nat) (all : List Nat) (st : PState)
    (order waited : List Nat), st.OrsFrom s order →
    (ordered.go s fuel all st order waited).1.OrsFrom s (ordered.go s fuel all st order waited).2
  | 0, _, _, _, _, h => h
  | fuel + 1, all, st, order, waited, h => by
    rcases ordered_go_place s fuel all st order waited with ⟨_, heq⟩ | ⟨next, waited', hnext, heq⟩
    · rw [heq]; exact h
    · rw [heq]
      have hnin : next ∉ order := by
        have := (List.mem_filter.mp hnext).2
        simpa using this
      exact ordered_go_orsFrom s fuel all _ _ _ (h.placed hnin)

/-- Each OR the footprint builder passes into a derived item's arms comes from an OR
the derived item keeps. -/
theorem footprint_pushedOrs (s : Statement) :
    (footprint s).state.OrsFrom s (footprint s).order := by
  unfold footprint ordered
  simp only
  refine ordered_go_orsFrom s _ _ _ [] [] (fun x hx => ?_)
  have hsame := PState.SameLinks.foldl (fun st k => sameLinks_readCore s st k) s.readOrder
    (PState.initial s) 0
  rw [hsame.2.2] at hx
  simp [PState.initial] at hx

/-! The footprint builder holds each edge once. -/

/-- A step that keeps the edges free of repeats. -/
def PState.KeepsOnce (st st' : PState) : Prop := st.edges.Nodup → st'.edges.Nodup

theorem PState.KeepsOnce.foldl {α : Type} {g : PState → α → PState}
    (hg : ∀ (st : PState) (x : α), st.KeepsOnce (g st x)) (l : List α) (st : PState) :
    st.KeepsOnce (l.foldl g st) := fun h =>
  foldl_invariant (P := fun st => st.edges.Nodup) l (fun st x _ hst => hg st x hst) st h

theorem PState.keepsOnce_add (st : PState) (n : Narrowing) : st.KeepsOnce (st.add n).1 := by
  intro h
  simp only [PState.add]
  refine nodup_addOnce ?_
  refine PState.KeepsOnce.foldl ?_ n.ors _ (PState.KeepsOnce.foldl ?_ n.terms st h)
  · exact fun _ _ h => h
  · exact fun _ _ h => h

theorem PState.keepsOnce_narrow : ∀ (fuel : Nat) (st : PState) (n : Narrowing),
    st.KeepsOnce (PState.narrow fuel st n)
  | 0, _, _ => id
  | fuel + 1, st, n => fun h => by
    simp only [PState.narrow]
    refine PState.KeepsOnce.foldl (fun st i h => ?_) _ _ (PState.keepsOnce_add st _ h)
    split
    · exact PState.keepsOnce_narrow fuel _ _ h
    · exact h

theorem PState.keepsOnce_joinInner (fuel : Nat) (st : PState) (i : Nat) :
    st.KeepsOnce (st.joinInner fuel i) := by
  intro h
  unfold PState.joinInner
  split
  · exact PState.keepsOnce_narrow fuel _ _ h
  · exact h

theorem PState.keepsOnce_narrowOn (fuel : Nat) (st : PState) (i : Nat) (n : Narrowing) :
    st.KeepsOnce (st.narrowOn fuel i n) := by
  intro h
  unfold PState.narrowOn
  simp only
  split
  · exact PState.keepsOnce_add st _ h
  · exact PState.keepsOnce_narrow fuel _ _ (PState.keepsOnce_add st _ h)

theorem PushDown.keepsOnce_pushDown (s : Statement) (narrowFuel : Nat) :
    ∀ (fuel : Nat) (st : PState) (item : Nat) (term : Option STerm) (edges : List Edge),
      st.KeepsOnce (PushDown.pushDown s narrowFuel fuel st item term edges)
  | 0, _, _, _, _ => id
  | fuel + 1, st, item, term, edges => by
    simp only [PushDown.pushDown]
    split
    · exact id
    · split
      · exact id
      · refine PState.KeepsOnce.foldl (fun st0 arm => ?_) _ st
        refine PState.KeepsOnce.foldl (fun st1 target h => ?_) _ st0
        refine PushDown.keepsOnce_pushDown s narrowFuel fuel _ _ _ _ ?_
        have h2 : ∀ (renamed : Option STerm), (match renamed with
            | some r => st1.addTerm target r
            | none => st1).edges.Nodup := by
          intro renamed
          cases renamed <;> exact h
        split
        · exact PState.keepsOnce_joinInner _ _ _ (nodup_addOnce (h2 _))
        · exact nodup_addOnce (h2 _)

theorem keepsOnce_readCore (s : Statement) (st : PState) (k : Nat) :
    st.KeepsOnce (readCore s st k) := by
  intro h
  unfold readCore
  simp only
  refine PState.KeepsOnce.foldl (fun st i h => by
    rw [(Transfer.pushCarried_changes s _ st i _).1]; exact h) _ _ ?_
  refine PState.KeepsOnce.foldl
    (fun st i => PushDown.keepsOnce_pushDown s _ _ st i _ _) _ _ ?_
  have hcarry : ∀ st : PState, st.KeepsOnce (Transfer.carry s st k) := fun st =>
    PState.KeepsOnce.foldl (fun st (x : Nat × STerm) h => by
      unfold Transfer.addCarried
      exact h) _ st
  refine hcarry _ (PState.KeepsOnce.foldl (fun st x => ?_) _ st h)
  obtain ⟨n, p⟩ := x
  cases p
  · exact PState.keepsOnce_narrow _ _ _
  · exact PState.keepsOnce_narrowOn _ _ _ _

theorem ordered_go_keepsOnce (s : Statement) : ∀ (fuel : Nat) (all : List Nat) (st : PState)
    (order waited : List Nat), st.KeepsOnce (ordered.go s fuel all st order waited).1
  | 0, _, _, _, _ => id
  | fuel + 1, all, st, order, waited => fun h => by
    rcases ordered_go_place s fuel all st order waited with ⟨_, heq⟩ | ⟨next, waited', _, heq⟩
    · rw [heq]; exact h
    · rw [heq]
      refine ordered_go_keepsOnce s fuel all _ _ _ ?_
      unfold ordered.placed
      simp only
      rw [(PushDown.pushOrs_adds s _ _ _).1]
      exact PushDown.keepsOnce_pushDown s _ _ _ _ _ _ h

/-- The built state holds each edge once, however many columns of a derived
item an equality reached a column through. -/
theorem footprint_edges_once (s : Statement) : (footprint s).state.edges.Nodup := by
  unfold footprint ordered
  simp only
  refine ordered_go_keepsOnce s _ _ _ _ _ ?_
  exact PState.KeepsOnce.foldl (fun st k => keepsOnce_readCore s st k) s.readOrder
    (PState.initial s) (by simp [PState.initial])

/-- No item of `st` has a membership twice. -/
def PState.Once (st : PState) : Prop := ∀ i, (st.items i).memberships.Nodup

theorem PState.Once.placed {s : Statement} {st : PState} {order : List Nat} (h : st.Once)
    (he : st.edges.Nodup) (hl : st.PlacedLinks order) {next : Nat} (hnext : next ∉ order) :
    (ordered.placed s st order next).Once := by
  unfold ordered.placed
  simp only
  generalize hst' : st.update next _ = st'
  have hsame := PushDown.sameLinks_pushDown s s.fuel s.fuel st' next none
    (st.edges.filter fun e => e.member == next && e.placedIn order)
  generalize PushDown.pushDown s s.fuel s.fuel st' next none _ = st'' at hsame
  intro i
  rw [(PushDown.pushOrs_adds s _ _ _).field (·.memberships) (fun _ _ => rfl), (hsame i).1]
  subst hst'
  simp only [PState.update]
  split
  · rename_i hi
    subst hi
    simp only [((hl i).1 hnext).1, List.nil_append]
    exact List.Pairwise.filter _ he
  · exact h i

theorem ordered_go_once (s : Statement) : ∀ (fuel : Nat) (all : List Nat) (st : PState)
    (order waited : List Nat), st.edges.Nodup → st.PlacedLinks order → st.Once →
    (ordered.go s fuel all st order waited).1.Once
  | 0, _, _, _, _, _, _, h => h
  | fuel + 1, all, st, order, waited, he, hl, h => by
    rcases ordered_go_place s fuel all st order waited with ⟨_, heq⟩ | ⟨next, waited', hnext, heq⟩
    · rw [heq]; exact h
    · rw [heq]
      have hnin : next ∉ order := by
        have := (List.mem_filter.mp hnext).2
        simpa using this
      refine ordered_go_once s fuel all _ _ _ ?_ (hl.placed hnin) (h.placed he hl hnin)
      unfold ordered.placed
      simp only
      rw [(PushDown.pushOrs_adds s _ _ _).1]
      exact PushDown.keepsOnce_pushDown s _ _ _ _ _ _ he

/-- No item of the built state has a membership twice. -/
theorem footprint_once (s : Statement) (i : Nat) : ((footprint s).state.items i).memberships.Nodup := by
  have hsame := fun j => PState.SameLinks.foldl (fun st k => sameLinks_readCore s st k) s.readOrder
    (PState.initial s) j
  have he := PState.KeepsOnce.foldl (fun st k => keepsOnce_readCore s st k) s.readOrder
    (PState.initial s) (by simp [PState.initial])
  unfold footprint ordered
  simp only
  refine ordered_go_once s _ _ _ [] [] he (fun j => ?_) (fun j => ?_) i
  · rw [(hsame j).1, (hsame j).2.1]
    simp [PState.initial]
  · rw [(hsame j).1]
    simp [PState.initial]

end SqliveNarrowing
