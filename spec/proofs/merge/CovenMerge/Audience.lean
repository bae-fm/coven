import CovenMerge.Removal

/-!
# Audiences (§15)

A row is one table, key and audience, with generations of its own (§15.4).
A write's row changes are split into parts by audience, each change in the
part of its row's audience; a device applies the parts it can read and counts
the rest as applied (§15.6).

* `project`: the writes as a device that reads some audiences sees them.
* `audience_converges`: devices that read the same audiences and applied the
  same writes hold the same merged state.
* `fold_atRow`, `audiences_agree`: a row's merged state depends only on the
  changes to that row, so devices that read different audiences agree on
  every row both read.
* `restrict`, `removal_local`, `pass1_local`: removal agrees on a set of rows
  both devices have, closed under parents and rivals, at each step.
* `removal_unreached`: a change reaches no row outside a set that is closed
  under what differs.
* `fresh_rows_shown`: rows a local write adds, with no rival and no row
  outside them pointing at them, all show, and removal outside them is as on
  a device without them.
* `rivals_closed`: when every unique claim includes the audience, unique
  rivals share an audience (§15.2).
* `Moved.agree`, `Moved.store_wins`: Ana moves note 1 into her circle while
  Ben re-adds it in the store; devices in and out of the circle agree on the
  store's note 1, which wins over the circle's.
-/

namespace CovenMerge

section
variable {W Row Col A : Type} [DecidableEq W]

/-- The writes as a device that reads the audiences `reads` sees them: the
change to row `r` sits in the part of `r`'s audience `aud r`. -/
def project (M : Writes W Row Col) (aud : Row → A) (reads : A → Bool) : Writes W Row Col where
  ts := M.ts
  past := M.past
  chg w r := if reads (aud r) then M.chg w r else none

theorem causalOrder_project {M : Writes W Row Col} {aud : Row → A} {reads : A → Bool}
    {L : List W} (h : CausalOrder M L) : CausalOrder (project M aud reads) L := by
  induction h with
  | nil => exact CausalOrder.nil
  | snoc _ hwL hpw ih => exact CausalOrder.snoc ih hwL hpw

/-- The writes as a device sees them still meet the assumptions of the merge:
a change's generation was reached by a change to the same row, in the same
audience. -/
theorem valid_project {M : Writes W Row Col} (hV : Valid M) (aud : Row → A) (reads : A → Bool) :
    Valid (project M aud reads) where
  ts_inj := hV.ts_inj
  past_ts := hV.past_ts
  gen_seen w r ch h := by
    simp only [project] at h ⊢
    by_cases hr : reads (aud r) = true
    · rw [ite_pos'' hr] at h
      rcases hV.gen_seen w r ch h with h0 | ⟨x, ch', hp, hx, h1, h2⟩
      · exact Or.inl h0
      · exact Or.inr ⟨x, ch', hp, by rw [ite_pos'' hr]; exact hx, h1, h2⟩
    · rw [ite_neg'' hr] at h; cases h
  parity w r ch h := by
    simp only [project] at h
    by_cases hr : reads (aud r) = true
    · rw [ite_pos'' hr] at h; exact hV.parity w r ch h
    · rw [ite_neg'' hr] at h; cases h

/-- **Same audiences, same merged state.** -/
theorem audience_converges {M : Writes W Row Col} (hV : Valid M) (aud : Row → A)
    (reads : A → Bool) {L₁ L₂ : List W} (h₁ : CausalOrder M L₁) (h₂ : CausalOrder M L₂)
    (hset : ∀ x, x ∈ L₁ ↔ x ∈ L₂) :
    L₁.foldl (step (project M aud reads)) St.init =
      L₂.foldl (step (project M aud reads)) (St.init : St W Row Col) :=
  merge_converges (valid_project hV aud reads) (causalOrder_project h₁) (causalOrder_project h₂) hset

/-- A state's part for row `r`. -/
def atRow (st : St W Row Col) (r : Row) :=
  (st.gen r, st.genWrite r, st.cell r, st.lost r)

/-- The step's per-row functions read a write set only through `ts` and
`past`. -/
theorem steps_congr {M₁ M₂ : Writes W Row Col} (hts : M₁.ts = M₂.ts) (hp : M₁.past = M₂.past) :
    genWriteStep M₁ = genWriteStep M₂ ∧ cellStep M₁ = cellStep M₂ ∧ lostStep M₁ = lostStep M₂ := by
  cases M₁
  cases M₂
  simp only at hts hp
  subst hts hp
  exact ⟨rfl, rfl, rfl⟩

theorem step_atRow {M₁ M₂ : Writes W Row Col} (hts : M₁.ts = M₂.ts) (hp : M₁.past = M₂.past)
    {r : Row} (hc : ∀ w, M₁.chg w r = M₂.chg w r) {s₁ s₂ : St W Row Col}
    (h : atRow s₁ r = atRow s₂ r) (w : W) : atRow (step M₁ s₁ w) r = atRow (step M₂ s₂ w) r := by
  simp only [atRow, Prod.mk.injEq] at h ⊢
  obtain ⟨hg, hgw, hcell, hl⟩ := h
  obtain ⟨e1, e2, e3⟩ := steps_congr hts hp
  simp only [step, hc w, hg, hgw, hcell, hl, e1, e2, e3]
  exact ⟨trivial, trivial, trivial, trivial⟩

/-- **A row's merged state depends only on the changes to that row.** -/
theorem fold_atRow {M₁ M₂ : Writes W Row Col} (hts : M₁.ts = M₂.ts) (hp : M₁.past = M₂.past)
    {r : Row} (hc : ∀ w, M₁.chg w r = M₂.chg w r) :
    ∀ (L : List W) (s₁ s₂ : St W Row Col), atRow s₁ r = atRow s₂ r →
      atRow (L.foldl (step M₁) s₁) r = atRow (L.foldl (step M₂) s₂) r := by
  intro L
  induction L with
  | nil => intro s₁ s₂ h; exact h
  | cons w L ih =>
    intro s₁ s₂ h
    exact ih _ _ (step_atRow hts hp hc h w)

/-- **Devices that read different audiences agree on every row both read.** -/
theorem audiences_agree (M : Writes W Row Col) (aud : Row → A) (readsA readsB : A → Bool)
    (L : List W) {r : Row} (hA : readsA (aud r) = true) (hB : readsB (aud r) = true) :
    atRow (L.foldl (step (project M aud readsA)) St.init) r =
      atRow (L.foldl (step (project M aud readsB)) St.init) r :=
  fold_atRow (M₁ := project M aud readsA) (M₂ := project M aud readsB)
    rfl rfl (fun w => by simp only [project, hA, hB, ite_true]) L St.init St.init rfl

end

/-! ## Removal on devices that have different rows -/

section
variable {Row K : Type} [DecidableEq Row] [DecidableEq K]

/-- The rules' inputs on a device that has only the rows `vis`. -/
def restrict (G : Inputs Row K) (vis : Row → Bool) : Inputs Row K :=
  { G with rows := G.rows.filter vis, present := fun x => vis x && G.present x }

/-- A set of rows `R` both devices have, closed under what the rules read
for them. -/
structure Closure (G : Inputs Row K) (visA visB R : Row → Bool) : Prop where
  visible : ∀ x, R x = true → visA x = true ∧ visB x = true
  parents : ∀ x, R x = true → ∀ r ∈ G.refs x, R r.parent = true
  rivals : ∀ x, R x = true → ∀ y ∈ G.rows, rivalBefore G y x = true → R y = true

theorem present_restrict {G : Inputs Row K} {vis : Row → Bool} {x : Row} (h : vis x = true) :
    (restrict G vis).present x = G.present x := by simp [restrict, h]

theorem fires_restrict_eq {G : Inputs Row K} {visA visB R : Row → Bool}
    (hc : Closure G visA visB R) {D D' : Row → Bool} (hD : ∀ y, R y = true → D y = D' y)
    {x : Row} (hx : R x = true) :
    fires (restrict G visA) D x = fires (restrict G visB) D' x := by
  have hfk : fkFires (restrict G visA) D x = fkFires (restrict G visB) D' x := by
    unfold fkFires
    apply any_congr_mem
    intro r hr
    rw [hD _ (hc.parents x hx r hr)]
  unfold fires
  rw [hfk]
  rfl

theorem rivals_restrict_eq {G : Inputs Row K} {visA visB R : Row → Bool}
    (hc : Closure G visA visB R) {D D' : Row → Bool} (hD : ∀ y, R y = true → D y = D' y)
    {x : Row} (hx : R x = true) :
    ((restrict G visA).rows.any fun y => rivalBefore (restrict G visA) y x && !D y) =
      ((restrict G visB).rows.any fun y => rivalBefore (restrict G visB) y x && !D' y) := by
  rw [show rivalBefore (restrict G visA) = rivalBefore G from rfl,
    show rivalBefore (restrict G visB) = rivalBefore G from rfl]
  simp only [restrict, List.any_filter]
  apply any_congr_mem
  intro y hy
  cases hr : rivalBefore G y x
  · simp
  · have hyR := hc.rivals x hx y hy hr
    have hv := hc.visible y hyR
    simp [hv.1, hv.2, hD y hyR]

/-- **Removal is local.** Two devices that have different rows of the same
merged state end with the same removals on any set of rows both have that is
closed under parents and rivals. -/
theorem removal_local {G : Inputs Row K} {visA visB R : Row → Bool}
    (hc : Closure G visA visB R) :
    ∀ x, R x = true → removal (restrict G visA) x = removal (restrict G visB) x := by
  have hA : AgreeOn R (FiresP (fires (restrict G visA))) (FiresP (fires (restrict G visB))) := by
    intro D D' x hx hD
    simp only [FiresP]
    rw [fires_restrict_eq hc hD hx]
  have hrows : ∀ x, R x = true →
      (x ∈ (restrict G visA).rows ↔ x ∈ (restrict G visB).rows) := by
    intro x hx
    have hv := hc.visible x hx
    simp [restrict, List.mem_filter, hv.1, hv.2]
  have h0 : ∀ x, R x = true → start (restrict G visA) x = start (restrict G visB) x := by
    intro x hx
    have hv := hc.visible x hx
    simp [start, present_restrict hv.1, present_restrict hv.2]
  exact stratified_local (fires_monotone _) (fires_monotone _) hA hrows
    (fun D D' x hx hD => rivals_restrict_eq hc hD hx) h0
    (removal_stratified _) (removal_stratified _)

/-- **The rules cover the tables the app declares.** A device keeps records of
a table that its app stopped declaring (§15.9). No row of a declared table
references one of its rows or claims a value against one, so running the rules
over the declared tables' rows alone takes out the same ones among them as
running the rules over both. -/
theorem removal_declared {G : Inputs Row K} {declared : Row → Bool}
    (parents : ∀ x, declared x = true → ∀ r ∈ G.refs x, declared r.parent = true)
    (rivals : ∀ x, declared x = true → ∀ y ∈ G.rows,
      rivalBefore G y x = true → declared y = true) :
    ∀ x, declared x = true → removal (restrict G declared) x = removal G x := by
  have hc : Closure G declared (fun _ => true) declared :=
    { visible := fun x hx => ⟨hx, rfl⟩, parents := parents, rivals := rivals }
  have hall : restrict G (fun _ => true) = G := by
    cases G
    simp [restrict]
  intro x hx
  have := removal_local hc x hx
  rwa [hall] at this

/-- Step 1 is local too: a set closed under parents and rivals is enough to
tell which of its rows a unique claim is judged among. -/
theorem pass1_local {G : Inputs Row K} {visA visB R : Row → Bool}
    (hc : Closure G visA visB R) :
    ∀ x, R x = true → pass1 (restrict G visA) x = pass1 (restrict G visB) x := by
  have hA : AgreeOn R (FiresP (fires (restrict G visA))) (FiresP (fires (restrict G visB))) := by
    intro D D' x hx hD
    simp only [FiresP]
    rw [fires_restrict_eq hc hD hx]
  have hrows : ∀ x, R x = true →
      (x ∈ (restrict G visA).rows ↔ x ∈ (restrict G visB).rows) := by
    intro x hx
    have hv := hc.visible x hx
    simp [restrict, List.mem_filter, hv.1, hv.2]
  have h0 : ∀ x, R x = true → start (restrict G visA) x = start (restrict G visB) x := by
    intro x hx
    have hv := hc.visible x hx
    simp [start, present_restrict hv.1, present_restrict hv.2]
  exact lfp_local (fires_monotone _) (fires_monotone _) hA hrows h0
    (close_star _ _ _) (close_normal _ _ _) (close_star _ _ _) (close_normal _ _ _)

/-! ## Which rows a change can reach

A write turns the inputs `G` into `G'`. coven judges again a set `S` of rows
and keeps what it stored for every other row. `removal_unreached` says what `S`
must contain for that. -/

/-- What row `x` reads of itself is the same in `G` and `G'`. A reference
carries whether its parent's generation was deleted since, so a row differs
here when its parent's generation changed. -/
structure SameOwn (G G' : Inputs Row K) (x : Row) : Prop where
  present : G.present x = G'.present x
  refs : G.refs x = G'.refs x
  schemaFails : G.schemaFails x = G'.schemaFails x
  inDeletedCircle : G.inDeletedCircle x = G'.inDeletedCircle x
  claims : G.claims x = G'.claims x
  rank : G.rank x = G'.rank x

/-- Outside `S`, `G` and `G'` agree on each row's own inputs and on what that
row reads of the rows in `S`: whether step 1 and the last step took each parent
out, and which rivals still claim before it after step 1. -/
structure Unreached (G G' : Inputs Row K) (S : Row → Bool) : Prop where
  rows : G.rows = G'.rows
  own : ∀ x, S x = false → SameOwn G G' x
  parents : ∀ x, S x = false → ∀ r ∈ G.refs x, S r.parent = true →
    pass1 G r.parent = pass1 G' r.parent ∧ removal G r.parent = removal G' r.parent
  rivals : ∀ x, S x = false → ∀ y ∈ G.rows, S y = true → ∀ other,
    (rivalOf G other y x && !pass1 G y) = (rivalOf G' other y x && !pass1 G' y)

theorem Unreached.symm {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S) :
    Unreached G' G S where
  rows := h.rows.symm
  own x hx :=
    have o := h.own x hx
    ⟨o.present.symm, o.refs.symm, o.schemaFails.symm, o.inDeletedCircle.symm, o.claims.symm,
      o.rank.symm⟩
  parents x hx r hr hS := by
    rw [← (h.own x hx).refs] at hr
    have := h.parents x hx r hr hS
    exact ⟨this.1.symm, this.2.symm⟩
  rivals x hx y hy hS other := (h.rivals x hx y (h.rows ▸ hy) hS other).symm

/-- A rule that fires in `G'` for a row outside `S` fires in `G`, when each
parent that `D` has out is out in `E` too. -/
theorem fires_unreached {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S)
    {D E : Row → Bool} {x : Row} (hx : S x = false)
    (hp : ∀ r ∈ G.refs x, D r.parent = true → E r.parent = true)
    (hf : fires G' D x = true) : fires G E x = true := by
  have o := h.own x hx
  unfold fires fkFires at hf ⊢
  rw [o.schemaFails, o.inDeletedCircle, o.refs]
  rw [o.refs] at hp
  simp only [Bool.or_eq_true, List.any_eq_true] at hf ⊢
  rcases hf with (hc | ⟨r, hr, hs | hd⟩) | hc
  · exact Or.inl (Or.inl hc)
  · exact Or.inl (Or.inr ⟨r, hr, Or.inl hs⟩)
  · exact Or.inl (Or.inr ⟨r, hr, Or.inr (hp r hr hd)⟩)
  · exact Or.inr hc

theorem pass1_unreached_sub {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S) :
    ∀ x, S x = false → pass1 G' x = true → pass1 G x = true := by
  let D : Row → Bool := fun y => pass1 G' y && (S y || pass1 G y)
  have hD : ∀ y, D y = true → pass1 G' y = true := fun y hy => by
    simp only [D, Bool.and_eq_true] at hy
    exact hy.1
  have hclosed : ClosedUnder G'.rows (FiresP (fires G')) D := by
    intro x hrows hf
    have h' : pass1 G' x = true :=
      normal_closed (close_normal _ _ _) x hrows (fires_monotone G' D (pass1 G') x hD hf)
    cases hx : S x
    · have hG : fires G (pass1 G) x = true := by
        refine fires_unreached h hx (fun r hr hd => ?_) hf
        simp only [D, Bool.and_eq_true, Bool.or_eq_true] at hd
        rcases hd.2 with hS | hp
        · rw [(h.parents x hx r hr hS).1]; exact hd.1
        · exact hp
      have := normal_closed (close_normal G.rows (fires G) (start G)) x (h.rows ▸ hrows) hG
      simp only [D, Bool.and_eq_true, Bool.or_eq_true]
      exact ⟨h', Or.inr this⟩
    · simp [D, h', hx]
  have hstart : ∀ y, start G' y = true → D y = true := by
    intro y hy
    have h' : pass1 G' y = true := star_grow (close_star _ _ _) y hy
    cases hS : S y
    · have : start G y = true := by
        unfold start at hy ⊢
        rw [(h.own y hS).present]
        exact hy
      have : pass1 G y = true := star_grow (close_star _ _ _) y this
      simp [D, h', this]
    · simp [D, h', hS]
  intro x hx h'
  have := (normal_least (fires_monotone G') (close_star _ _ _) (close_normal _ _ _)).2.2 D
    hclosed hstart x h'
  simpa [D, hx, h'] using this

theorem pass1_unreached {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S) :
    ∀ x, S x = false → pass1 G x = pass1 G' x := by
  intro x hx
  cases a : pass1 G x
  · cases b : pass1 G' x
    · rfl
    · rw [pass1_unreached_sub h x hx b] at a; cases a
  · exact (pass1_unreached_sub h.symm x hx a).symm

/-- A rival claims before a row outside `S` in `G` exactly when it does in
`G'`. -/
theorem rival_unreached {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S)
    {x : Row} (hx : S x = false) {y : Row} (hy : y ∈ G.rows) (other : Bool) :
    (rivalOf G other y x && !pass1 G y) = (rivalOf G' other y x && !pass1 G' y) := by
  cases hS : S y
  · have e : rivalOf G other y x = rivalOf G' other y x := by
      unfold rivalOf
      rw [(h.own x hx).claims, (h.own x hx).rank, (h.own y hS).claims, (h.own y hS).rank]
    rw [e, pass1_unreached h y hS]
  · exact h.rivals x hx y hy hS other

theorem removal_unreached_sub {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S) :
    ∀ x, S x = false → removal G' x = true → removal G x = true := by
  let D : Row → Bool := fun y => removal G' y && (S y || removal G y)
  have hD : ∀ y, D y = true → removal G' y = true := fun y hy => by
    simp only [D, Bool.and_eq_true] at hy
    exact hy.1
  have hclosed : ClosedUnder G'.rows (FiresP (fires G')) D := by
    intro x hrows hf
    have h' : removal G' x = true :=
      normal_closed (close_normal _ _ _) x hrows (fires_monotone G' D (removal G') x hD hf)
    cases hx : S x
    · have hG : fires G (removal G) x = true := by
        refine fires_unreached h hx (fun r hr hd => ?_) hf
        simp only [D, Bool.and_eq_true, Bool.or_eq_true] at hd
        rcases hd.2 with hS | hp
        · rw [(h.parents x hx r hr hS).2]; exact hd.1
        · exact hp
      have : removal G x = true :=
        normal_closed (close_normal _ _ _) x (h.rows ▸ hrows) hG
      simp only [D, Bool.and_eq_true, Bool.or_eq_true]
      exact ⟨h', Or.inr this⟩
    · simp [D, h', hx]
  have hstart : ∀ y, uniqueLosers G'.rows (rivalBefore G') (pass1 G') y = true → D y = true := by
    intro y hy
    have h' : removal G' y = true := star_grow (close_star _ _ _) y hy
    cases hS : S y
    · have : uniqueLosers G.rows (rivalBefore G) (pass1 G) y = true := by
        simp only [uniqueLosers, Bool.or_eq_true, List.any_eq_true] at hy ⊢
        rcases hy with hp | ⟨z, hz, hr⟩
        · exact Or.inl (by rw [pass1_unreached h y hS]; exact hp)
        · rw [← h.rows] at hz
          refine Or.inr ⟨z, hz, ?_⟩
          have a := rival_unreached h hS hz false
          have b := rival_unreached h hS hz true
          unfold rivalBefore at hr ⊢
          rw [Bool.and_or_distrib_right] at hr ⊢
          rw [a, b]
          exact hr
      have : removal G y = true := star_grow (close_star _ _ _) y this
      simp [D, h', this]
    · simp [D, h', hS]
  intro x hx h'
  have := (normal_least (fires_monotone G') (close_star _ _ _) (close_normal _ _ _)).2.2 D
    hclosed hstart x h'
  simpa [D, hx, h'] using this

/-- **A change reaches no row outside `S`.** When the rows outside `S` read the
same of themselves, of their parents and of their rivals, each of them is taken
out in `G'` exactly when it was in `G`, at each step, and names the same rules.
So coven judges a row's children again when whether step 1 or the last step
takes it out differs, or its generation (which its children's `SameOwn` reads),
and its rivals when what it claims among step 1's survivors differs. -/
theorem removal_unreached {G G' : Inputs Row K} {S : Row → Bool} (h : Unreached G G' S) :
    ∀ x, S x = false →
      pass1 G x = pass1 G' x ∧ removal G x = removal G' x ∧ rulesOf G x = rulesOf G' x := by
  have hrem : ∀ x, S x = false → removal G x = removal G' x := by
    intro x hx
    cases a : removal G x
    · cases b : removal G' x
      · rfl
      · rw [removal_unreached_sub h x hx b] at a; cases a
    · exact (removal_unreached_sub h.symm x hx a).symm
  intro x hx
  refine ⟨pass1_unreached h x hx, hrem x hx, ?_⟩
  have o := h.own x hx
  have hfk : fkFires G (removal G) x = fkFires G' (removal G') x := by
    unfold fkFires
    rw [← o.refs]
    apply any_congr_mem
    intro r hr
    cases hS : S r.parent
    · rw [hrem _ hS]
    · rw [(h.parents x hx r hr hS).2]
  have hlost : ∀ other, lostIn2 G other x = lostIn2 G' other x := by
    intro other
    unfold lostIn2
    rw [pass1_unreached h x hx, ← h.rows]
    congr 1
    apply any_congr_mem
    intro y hy
    exact rival_unreached h hx hy other
  unfold rulesOf
  simp only [hfk, hlost, o.schemaFails, o.inDeletedCircle]

/-- **Rows a local write adds show.** The rows `E` are present, fail no part of
their schema, are outside deleted circles and have no rival in either direction; no
row outside `E` points at one of them; and each of their references is fresh,
to another row of `E` or to a row shown without `E`. Then every row of `E` is
kept, and every other row is removed or shown as it is on a device without `E`
(`removal_local` on the rows outside `E`). -/
theorem fresh_rows_shown {G : Inputs Row K} {E : Row → Bool}
    (present : ∀ x, E x = true → G.present x = true)
    (check : ∀ x, E x = true → G.schemaFails x = false)
    (circle : ∀ x, E x = true → G.inDeletedCircle x = false)
    (unrivalled : ∀ x y, E x = true →
      rivalBefore G y x = false ∧ rivalBefore G x y = false)
    (unpointed : ∀ y, E y = false → ∀ r ∈ G.refs y, E r.parent = false)
    (fresh : ∀ x, E x = true → ∀ r ∈ G.refs x, r.stale = false ∧
      (E r.parent = true ∨ (view (restrict G (fun y => !E y))).shown r.parent = true)) :
    (∀ x, E x = true → removal G x = false) ∧
    (∀ x, E x = false → removal G x = removal (restrict G (fun y => !E y)) x) := by
  have hall : restrict G (fun _ => true) = G := by
    cases G
    simp [restrict]
  have hloc : ∀ x, E x = false → removal G x = removal (restrict G (fun y => !E y)) x := by
    intro x hx
    have hc : Closure G (fun _ => true) (fun y => !E y) (fun y => !E y) :=
      { visible := fun y hy => ⟨rfl, hy⟩
        parents := fun y hy r hr => by
          have := unpointed y (by simpa using hy) r hr
          simpa using this
        rivals := fun y hy z _ hz => by
          cases hEz : E z
          · rfl
          · rw [(unrivalled z y hEz).2] at hz
            cases hz }
    have := removal_local hc x (by simpa using hx)
    rwa [hall] at this
  refine ⟨?_, hloc⟩
  obtain ⟨D₁, a, b, c, d⟩ := removal_stratified G
  -- The rows outside `E` that `G` removes are closed under the rules, and
  -- hold the start and the unique losers, so they contain the end state.
  let D' : Row → Bool := fun y => !E y && removal G y
  have hclosed : ClosedUnder G.rows (FiresP (fires G)) D' := by
    intro y hrows hf
    by_cases hy : E y = true
    · exfalso
      have hf' : fires G D' y = true := hf
      simp only [fires, check y hy, circle y hy, Bool.or_false, Bool.false_or] at hf'
      unfold fkFires at hf'
      simp only [List.any_eq_true, Bool.or_eq_true] at hf'
      obtain ⟨r, hr, hs | hd⟩ := hf'
      · rw [(fresh y hy r hr).1] at hs; cases hs
      · simp only [D', Bool.and_eq_true, Bool.not_eq_true'] at hd
        obtain ⟨hEp, hrem⟩ := hd
        rcases (fresh y hy r hr).2 with h | h
        · rw [h] at hEp; cases hEp
        · simp only [view, Bool.and_eq_true, Bool.not_eq_true'] at h
          rw [hloc _ hEp, h.2] at hrem
          cases hrem
    · have hEy : E y = false := by simpa using hy
      have hmono : FiresP (fires G) (removal G) y :=
        fires_monotone G D' (removal G) y
          (fun z hz => by simp only [D', Bool.and_eq_true] at hz; exact hz.2) hf
      have := normal_closed d y hrows hmono
      simp [D', hEy, this]
  have hD1 : ∀ y, D₁ y = true → removal G y = true := fun y hy =>
    star_grow c y (by simp [uniqueLosers, hy])
  have h1 : ∀ y, D₁ y = true → D' y = true := by
    refine (normal_least (fires_monotone G) a b).2.2 D' hclosed ?_
    intro y hy
    by_cases hE : E y = true
    · have := present y hE
      simp [start, this] at hy
    · have hEy : E y = false := by simpa using hE
      have := hD1 y ((normal_least (fires_monotone G) a b).2.1 y hy)
      simp [D', hEy, this]
  have h2 : ∀ y, removal G y = true → D' y = true := by
    refine (normal_least (fires_monotone G) c d).2.2 D' hclosed ?_
    intro y hy
    by_cases hE : E y = true
    · exfalso
      simp only [uniqueLosers, Bool.or_eq_true, List.any_eq_true, Bool.and_eq_true] at hy
      rcases hy with h | ⟨z, _, hz, _⟩
      · have := h1 y h
        simp [D', hE] at this
      · rw [(unrivalled y z hE).1] at hz
        cases hz
    · have hEy : E y = false := by simpa using hE
      simp [D', hEy, star_grow c y hy]
  intro x hx
  cases h : removal G x
  · rfl
  · have := h2 x h
    simp [D', hx] at this

/-- When every unique claim includes the claiming row's audience, as §15.2
requires, a row's unique rivals share its audience. -/
theorem rivals_closed {A V : Type} [DecidableEq A] [DecidableEq V] (G : Inputs Row (A × V))
    (aud : Row → A) (hkey : ∀ x, ∀ c ∈ G.claims x, c.other = false → c.key.1 = aud x) {x y : Row}
    (h : rivalOf G false y x = true) : aud y = aud x := by
  unfold rivalOf at h
  simp only [Bool.and_eq_true, List.any_eq_true, decide_eq_true_eq] at h
  obtain ⟨_, c, hc, hco, c', hc', ⟨⟨⟨hco', _⟩, hk⟩, _⟩⟩ := h
  rw [← hkey y c' hc' hco', ← hkey x c hc hco, hk]


end

/-! ## Ana moves a note into her circle while Ben re-adds it in the store

Rows are one table, key and audience: row 1 is the store's note 1, row 2 the
circle's note 1. Cell 0 is the body.

* write 1, Ana, stamp 1: insert the store's note 1.
* write 2, Ana, stamp 20: move it into her circle: delete row 1, insert row 2.
* write 4, Ben, stamp 30, had read writes 1 and 2: re-add the store's note 1.
* write 5, Carol, in the circle, stamp 40, had read writes 1 and 2: edit the
  circle's note 1. -/

namespace Moved

def M : Writes Nat Nat Nat where
  ts w := if w = 1 then 1 else if w = 2 then 20 else if w = 4 then 30 else 40
  past w a := (w = 2 && a = 1) || (w = 4 && (a = 1 || a = 2)) || (w = 5 && (a = 1 || a = 2))
  chg w r :=
    if w = 1 ∧ r = 1 then some ⟨.ins, 0, fun c => c = 0⟩
    else if w = 2 ∧ r = 1 then some ⟨.del, 1, fun _ => false⟩
    else if w = 2 ∧ r = 2 then some ⟨.ins, 0, fun c => c = 0⟩
    else if w = 4 ∧ r = 1 then some ⟨.ins, 2, fun c => c = 0⟩
    else if w = 5 ∧ r = 2 then some ⟨.upd, 1, fun c => c = 0⟩
    else none

/-- Row 2 is in the circle. -/
def inCircle (r : Nat) : Bool := r = 2

def carol : St Nat Nat Nat := [1, 2, 4, 5].foldl (step (project M inCircle (fun _ => true))) St.init
def dan : St Nat Nat Nat :=
  [1, 2, 4, 5].foldl (step (project M inCircle (fun c => !c))) St.init

/-- Carol and Dan agree on the store's note 1: generation 3, Ben's body.
Carol also has the circle's note 1, with her own body. -/
theorem agree :
    atRow carol 1 = atRow dan 1 ∧ carol.gen 1 = 3 ∧ carol.cell 1 0 = some 4 ∧
    carol.gen 2 = 1 ∧ carol.cell 2 0 = some 5 ∧ dan.gen 2 = 0 :=
  ⟨audiences_agree M inCircle _ _ _ (by decide) (by decide), by decide, by decide, by decide,
    by decide, by decide⟩

/-- On Carol's device, note 1 is present in the store and in the circle. The
store's wins, and the circle's is removed like a unique loser (§15.4). -/
def carolInputs : Inputs Nat Nat where
  rows := [1, 2]
  present _ := true
  refs _ := []
  schemaFails _ := false
  inDeletedCircle _ := false
  claims r := if r = 1 then [⟨⟨[], none⟩, 1, 0, true⟩] else [⟨⟨[], none⟩, 1, 20, true⟩]
  rank r := r

theorem store_wins : (view carolInputs).shown 1 = true ∧ (view carolInputs).removed 2 = true ∧
    (view carolInputs).rules 2 = [Rule.otherAudience] := by decide

end Moved

end CovenMerge
