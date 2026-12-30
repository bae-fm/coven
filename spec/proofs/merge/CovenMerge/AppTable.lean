import CovenMerge.Fixpoint

/-!
# Changing the app's tables one statement at a time (§8.4)

SQLite checks a key, a unique value and a CHECK as each statement runs, and a
foreign key at the commit once coven defers it. It also evaluates each
generated column and index expression as it stores a row, and refuses values
for which one fails. Coven changes one row in each
statement. So a set of rows can be valid, and the next set too, with no order
of the rows' own changes between them that SQLite takes (`Trade.direct_refused`).

* `Table`, `Rules`, `Valid`: the rows the app's tables show, what the schema
  says of them, and when they satisfy it.
* `exec`, `run`: what SQLite does with a statement and with a transaction, or
  `none` where it refuses.
* `Step`: the statements coven may run next. A row takes its final values once
  no other row shows one of its unique values. A row is deleted once only rows
  that are deleted too go with it. A row that waits for another one *stands
  aside*: it takes its place in the table with values that no row claims.
* `steps_run`: SQLite refuses none of these statements, in any order. A row
  stands aside only with values that SQLite stores, since ignoring CHECKs
  doesn't skip a generated column or an index.
* `progress`: another statement exists until the tables are the target, unless a
  row that has to stand aside has no values to stand aside with.
* `reaches`: from any valid tables to any valid tables. A row with no such
  values leaves with the rows below it, and they come back.
* `kept_shown`, `child_follows`: a row that both tables show is never deleted,
  and a child that names one of its values follows it.
-/

namespace CovenMerge
namespace AppTable

/-- What a foreign key does to a child as its parent is deleted. RESTRICT and
NO ACTION leave the child to the check at the commit, once the keys are
deferred. -/
inductive OnDelete where
  | cascade | setNull | keep
  deriving DecidableEq, Repr

/-- What the schema says of a row. A row's key names its table and its primary
key.
* `claims`: the row's complete unique values, each with its constraint;
* `stores`: SQLite stores its values: every generated column and index
  expression evaluates, and each generated column takes what it gives. SQLite
  judges this whether or not it ignores CHECKs;
* `passes`: its values pass every CHECK;
* `refs`: the rows its foreign keys name, with each key's delete action. -/
structure Rules (Key Row Claim : Type) where
  claims : Key → Row → List Claim
  stores : Key → Row → Bool
  passes : Key → Row → Bool
  refs : Row → List (Key × OnDelete)

/-- The rows the app's tables show, by key: SQLite has one row for a key,
whichever audience it is in. -/
abbrev Table (Key Row : Type) := Key → Option Row

section
variable {Key Row Claim : Type} [DecidableEq Key] [DecidableEq Claim]
variable (R : Rules Key Row Claim)

/-- No two rows claim one unique value. -/
def Unique (S : Table Key Row) : Prop :=
  ∀ k k' r r', S k = some r → S k' = some r' → k ≠ k' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r'

/-- Every reference of a shown row names a shown row. -/
def Refers (S : Table Key Row) : Prop :=
  ∀ k r, S k = some r → ∀ p ∈ R.refs r, S p.1 ≠ none

/-- The rows satisfy the schema. -/
structure Valid (S : Table Key Row) : Prop where
  unique : Unique R S
  stores : ∀ k r, S k = some r → R.stores k r = true
  passes : ∀ k r, S k = some r → R.passes k r = true
  refers : Refers R S

theorem valid_empty : Valid R (fun _ => none) :=
  ⟨fun _ _ _ _ h => by simp at h, fun _ _ h => by simp at h, fun _ _ h => by simp at h,
    fun _ _ h => by simp at h⟩

/-- Rows `T` that a plan can reach from the rows `S`: SQLite stores each, their
unique values differ, and none names a row of `S` that goes. Valid rows are such a target. -/
structure Target (S T : Table Key Row) : Prop where
  unique : Unique R T
  stores : ∀ k r, T k = some r → R.stores k r = true
  refers : ∀ k r, T k = some r → ∀ p ∈ R.refs r, S p.1 ≠ none → T p.1 ≠ none

variable {R} in
theorem Valid.target {T : Table Key Row} (h : Valid R T) (S : Table Key Row) : Target R S T :=
  ⟨h.unique, h.stores, fun k r hk p hp _ => h.refers k r hk p hp⟩

/-! ## Statements -/

/-- One statement on one row.
* `put k r checked`: insert row `k`, or update it, with the values `r`. With
  `checked` false, SQLite runs it with CHECKs ignored; it refuses values it
  doesn't store either way;
* `delete k`. -/
inductive Stmt (Key Row : Type) where
  | put (k : Key) (r : Row) (checked : Bool)
  | delete (k : Key)

/-- `S` with row `k` set. -/
def set (S : Table Key Row) (k : Key) (r : Row) : Table Key Row :=
  fun x => if x = k then some r else S x

/-- `S` without the rows `D`. -/
def without (S : Table Key Row) (D : Key → Bool) : Table Key Row :=
  fun x => if D x then none else S x

/-- Row `x` names one of the rows `D` through a key with the action `a`. -/
def names (S : Table Key Row) (a : OnDelete) (D : Key → Bool) (x : Key) : Bool :=
  match S x with
  | none => false
  | some r => (R.refs r).any fun p => decide (p.2 = a) && D p.1

/-- The rows SQLite deletes with row `k`: those whose cascading keys lead to
it. `keys` lists the tables' keys. -/
def falls (keys : List Key) (S : Table Key Row) (k : Key) : Key → Bool :=
  close keys (names R S .cascade) (fun x => decide (x = k))

/-- Row `x` shows a unique value of the values `r`. -/
def clashes (S : Table Key Row) (k : Key) (r : Row) (x : Key) : Bool :=
  match S x with
  | none => false
  | some r' => decide (x ≠ k) && (R.claims k r).any fun c => decide (c ∈ R.claims x r')

/-- What SQLite does with a statement; `none` where it refuses. A delete runs
its cascades. A delete that would set a reference to NULL counts as refused,
since SQLite then checks the values it leaves; the plan runs none. -/
def exec (keys : List Key) (S : Table Key Row) : Stmt Key Row → Option (Table Key Row)
  | .put k r checked =>
    if !R.stores k r || (checked && !R.passes k r) || keys.any (clashes R S k r) then none
    else some (set S k r)
  | .delete k =>
    let D := falls R keys S k
    if keys.any (fun x => decide (x ≠ k) && names R S .setNull D x) then none
    else some (without S D)

/-- A transaction's statements, one after the other. -/
def exec' (keys : List Key) : Table Key Row → List (Stmt Key Row) → Option (Table Key Row)
  | S, [] => some S
  | S, s :: rest => (exec R keys S s).bind fun S' => exec' keys S' rest

theorem exec'_append (keys : List Key) (S : Table Key Row) (a b : List (Stmt Key Row)) :
    exec' R keys S (a ++ b) = (exec' R keys S a).bind fun S' => exec' R keys S' b := by
  induction a generalizing S with
  | nil => rfl
  | cons s a ih =>
    simp only [List.cons_append, exec']
    cases exec R keys S s with
    | none => rfl
    | some S' => simpa using ih S'

/-- The statements commit from `S` with the tables `T`: SQLite refuses none,
and every foreign key holds at the commit. -/
def Commits (keys : List Key) (S : Table Key Row) (stmts : List (Stmt Key Row))
    (T : Table Key Row) : Prop :=
  exec' R keys S stmts = some T ∧ Refers R T

/-! ## The plan -/

/-- The rows deleted with row `k`. -/
inductive Falls (S : Table Key Row) (k : Key) : Key → Prop where
  | self : Falls S k k
  | child {p x : Key} {r : Row} : Falls S k p → S x = some r →
      (p, OnDelete.cascade) ∈ R.refs r → Falls S k x

/-- The values `r` let row `k` stand aside: SQLite stores them, no other row
claims one of its unique values as the tables are, nor, where the row stays, as they will be. It
names no row that goes, or, where the row goes too, none whose delete would set
the reference to NULL. -/
structure StandsAside (S T : Table Key Row) (k : Key) (r : Row) : Prop where
  stores : R.stores k r = true
  free : ∀ k' r', k' ≠ k → S k' = some r' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r'
  later : T k ≠ none → ∀ k' r', k' ≠ k → T k' = some r' →
    ∀ c ∈ R.claims k r, c ∉ R.claims k' r'
  stays : ∀ p ∈ R.refs r, T k ≠ none ∨ p.2 = .setNull → S p.1 ≠ none → T p.1 ≠ none

/-- The tables during a plan, and the rows that stood aside. -/
structure State (Key Row : Type) where
  shown : Table Key Row
  aside : Key → Bool

/-- The statements coven may run next, on the way to the tables `T`. -/
inductive Step (T : Table Key Row) : State Key Row → Stmt Key Row → State Key Row → Prop where
  /-- A row takes its final values once no other row shows one of its unique
  values. SQLite stores the target's rows and checks their CHECKs, which they
  pass. -/
  | finish {s : State Key Row} {k : Key} {r : Row} : T k = some r → R.stores k r = true →
      s.shown k ≠ some r →
      (∀ k' r', k' ≠ k → s.shown k' = some r' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r') →
      Step T s (.put k r (R.passes k r)) ⟨set s.shown k r, s.aside⟩
  /-- A row goes once every row that goes with it goes anyway, and no other
  row would lose a reference to one of them. -/
  | remove {s : State Key Row} {k : Key} {D : Key → Bool} : s.shown k ≠ none → T k = none →
      (∀ x, D x = true ↔ Falls R s.shown k x) → (∀ x, D x = true → T x = none) →
      (∀ x r, x ≠ k → s.shown x = some r → ∀ p, D p = true → (p, OnDelete.setNull) ∉ R.refs r) →
      Step T s (.delete k) ⟨without s.shown D, s.aside⟩
  /-- A row that changes or goes stands aside, once. -/
  | aside {s : State Key Row} {k : Key} {r : Row} : s.shown k ≠ none → s.shown k ≠ T k →
      s.aside k = false → StandsAside R s.shown T k r →
      Step T s (.put k r false) ⟨set s.shown k r, kill s.aside k⟩

/-- Some of the plan's statements, in order. -/
inductive Steps (T : Table Key Row) :
    State Key Row → List (Stmt Key Row) → State Key Row → Prop where
  | done (s : State Key Row) : Steps T s [] s
  | next {s t u : State Key Row} {q : Stmt Key Row} {rest : List (Stmt Key Row)} :
      Step R T s q t → Steps T t rest u → Steps T s (q :: rest) u

variable {R}

theorem Steps.append {T : Table Key Row} {s t u : State Key Row} {a b : List (Stmt Key Row)}
    (h₁ : Steps R T s a t) (h₂ : Steps R T t b u) : Steps R T s (a ++ b) u := by
  induction h₁ with
  | done => exact h₂
  | next hs _ ih => exact .next hs (ih h₂)

/-! ## SQLite refuses none of the plan's statements -/

theorem names_iff {S : Table Key Row} {a : OnDelete} {D : Key → Bool} {x : Key} :
    names R S a D x = true ↔ ∃ r p, S x = some r ∧ (p, a) ∈ R.refs r ∧ D p = true := by
  unfold names
  cases h : S x with
  | none => simp
  | some r =>
    simp only [List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq, Option.some.injEq]
    constructor
    · rintro ⟨⟨p, b⟩, hm, hb, hD⟩
      simp only at hb hD
      subst hb
      exact ⟨r, p, rfl, hm, hD⟩
    · rintro ⟨r', p, rfl, hm, hD⟩
      exact ⟨(p, a), hm, rfl, hD⟩

theorem falls_mono (S : Table Key Row) : MonotoneRules (FiresP (names R S .cascade)) := by
  intro D D' x h hf
  obtain ⟨r, p, hx, hm, hD⟩ := names_iff.1 hf
  exact names_iff.2 ⟨r, p, hx, hm, h p hD⟩

/-- The rows the cascades reach are the ones whose cascading keys lead to the
deleted row. -/
theorem falls_iff {keys : List Key} {S : Table Key Row} (hkeys : ∀ x, S x ≠ none → x ∈ keys)
    {k x : Key} : falls R keys S k x = true ↔ Falls R S k x := by
  constructor
  · have star := close_star keys (names R S .cascade) (fun x => decide (x = k))
    intro h
    have : ∀ {A B : Key → Bool}, Star (KillStep keys (FiresP (names R S .cascade))) A B →
        (∀ y, A y = true → Falls R S k y) → ∀ y, B y = true → Falls R S k y := by
      intro A B hs
      induction hs with
      | refl => exact id
      | head hab _ ih =>
        intro hA
        apply ih
        obtain ⟨z, _, _, hf, rfl⟩ := hab
        intro y hy
        unfold kill at hy
        by_cases hyz : y = z
        · subst hyz
          obtain ⟨r, p, hr, hm, hp⟩ := names_iff.1 hf
          exact .child (hA p hp) hr hm
        · rw [ite_neg'' hyz] at hy; exact hA y hy
    refine this star (fun y hy => ?_) x h
    have : y = k := by simpa using hy
    exact this ▸ .self
  · intro h
    have closed := normal_closed (close_normal keys (names R S .cascade) (fun x => decide (x = k)))
    induction h with
    | self => exact star_grow (close_star keys (names R S .cascade) _) k (by simp)
    | child _ hr hm ih =>
      exact closed _ (hkeys _ (by simp [hr])) (names_iff.2 ⟨_, _, hr, hm, ih⟩)

theorem clashes_iff {S : Table Key Row} {k x : Key} {r : Row} :
    clashes R S k r x = true ↔
      ∃ r', S x = some r' ∧ x ≠ k ∧ ∃ c ∈ R.claims k r, c ∈ R.claims x r' := by
  unfold clashes
  cases S x with
  | none => simp
  | some r' => simp

theorem exec_put {keys : List Key} {S : Table Key Row} {k : Key} {r : Row} {checked : Bool}
    (hs : R.stores k r = true)
    (hc : checked = true → R.passes k r = true)
    (h : ∀ k' r', k' ≠ k → S k' = some r' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r') :
    exec R keys S (.put k r checked) = some (set S k r) := by
  have h1 : (checked && !R.passes k r) = false := by
    cases checked with
    | false => rfl
    | true => simp [hc rfl]
  have h2 : keys.any (clashes R S k r) = false := by
    rw [List.any_eq_false]
    intro x _ hx
    obtain ⟨r', hr', hne, c, hm, hm'⟩ := clashes_iff.1 hx
    exact h x r' hne hr' c hm hm'
  simp [exec, hs, h1, h2]

/-- The tables' keys are among `keys`. -/
def Within (keys : List Key) (S : Table Key Row) : Prop := ∀ x, S x ≠ none → x ∈ keys

theorem within_set {keys : List Key} {S : Table Key Row} {k : Key} {r : Row}
    (h : Within keys S) (hk : k ∈ keys) : Within keys (set S k r) := by
  intro x hx
  unfold set at hx
  by_cases hxk : x = k
  · exact hxk ▸ hk
  · rw [ite_neg'' hxk] at hx; exact h x hx

theorem within_without {keys : List Key} {S : Table Key Row} {D : Key → Bool}
    (h : Within keys S) : Within keys (without S D) := by
  intro x hx
  unfold without at hx
  by_cases hD : D x = true
  · rw [ite_pos'' hD] at hx; exact absurd rfl hx
  · rw [ite_neg'' hD] at hx; exact h x hx

/-- **SQLite runs each statement of the plan**, and it leaves what the plan
says. -/
theorem step_runs {keys : List Key} {T : Table Key Row} {s t : State Key Row} {q : Stmt Key Row}
    (hs : Within keys s.shown) (h : Step R T s q t) :
    exec R keys s.shown q = some t.shown := by
  cases h with
  | finish _ hstores _ hfree => exact exec_put hstores id hfree
  | @remove k D _ _ hD _ hnull =>
    have e : falls R keys s.shown k = D := by
      funext x
      rw [Bool.eq_iff_iff, falls_iff hs, hD]
    have hn : keys.any (fun x => decide (x ≠ k) && names R s.shown .setNull D x) = false := by
      rw [List.any_eq_false]
      intro x _ hx
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hx
      obtain ⟨r, p, hr, hm, hp⟩ := names_iff.1 hx.2
      exact hnull x r hx.1 hr p hp hm
    simp only [exec, e, hn]
    rfl
  | aside _ _ _ hr =>
    exact exec_put hr.stores (fun h => by simp at h) hr.free

theorem step_within {keys : List Key} {T : Table Key Row} {s t : State Key Row} {q : Stmt Key Row}
    (hT : Within keys T) (hs : Within keys s.shown) (h : Step R T s q t) :
    Within keys t.shown := by
  cases h with
  | finish hk => exact within_set hs (hT _ (by simp [hk]))
  | remove => exact within_without hs
  | aside hk => exact within_set hs (hs _ hk)

/-- **SQLite refuses none of the plan's statements, in whichever order the plan
runs them.** -/
theorem steps_run {keys : List Key} {T : Table Key Row} {s t : State Key Row}
    {stmts : List (Stmt Key Row)} (hk : Within keys T)
    (hs : Within keys s.shown) (h : Steps R T s stmts t) :
    exec' R keys s.shown stmts = some t.shown := by
  induction h with
  | done => rfl
  | next h _ ih =>
    simp only [exec', step_runs hs h, Option.bind_some]
    exact ih (step_within hk hs h)

/-! ## What holds during a plan -/

/-- What holds of the tables `s` between `S₀` and `T`: a row is as it was, as it
will be, or standing aside. -/
structure Midway (R : Rules Key Row Claim) (S₀ T : Table Key Row) (s : State Key Row) : Prop where
  unique : Unique R s.shown
  row : ∀ k, s.aside k = false → s.shown k = S₀ k ∨ s.shown k = T k
  aside : ∀ k r, s.aside k = true → s.shown k = some r → T k = some r ∨
    ((T k ≠ none → ∀ k' r', k' ≠ k → T k' = some r' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r') ∧
      ∀ p ∈ R.refs r, T k ≠ none ∨ p.2 = .setNull → s.shown p.1 ≠ none → T p.1 ≠ none)
  gone : ∀ k, s.shown k = none → S₀ k = none ∨ T k = none
  known : ∀ k, s.shown k ≠ none → S₀ k ≠ none ∨ T k ≠ none

theorem midway_start {S₀ T : Table Key Row} (h : Unique R S₀) :
    Midway R S₀ T ⟨S₀, fun _ => false⟩ :=
  ⟨h, fun _ _ => Or.inl rfl, fun _ _ h => by simp at h, fun _ h => Or.inl h, fun _ h => Or.inl h⟩

theorem unique_set {S : Table Key Row} {k : Key} {r : Row} (h : Unique R S)
    (hr : ∀ k' r', k' ≠ k → S k' = some r' → ∀ c ∈ R.claims k r, c ∉ R.claims k' r') :
    Unique R (set S k r) := by
  intro a b ra rb ha hb hab c hc hc'
  unfold set at ha hb
  by_cases hak : a = k
  · by_cases hbk : b = k
    · exact hab (hak.trans hbk.symm)
    · rw [ite_pos'' hak] at ha
      rw [ite_neg'' hbk] at hb
      cases ha
      subst hak
      exact hr b rb hbk hb c hc hc'
  · rw [ite_neg'' hak] at ha
    by_cases hbk : b = k
    · rw [ite_pos'' hbk] at hb
      cases hb
      subst hbk
      exact hr a ra hak ha c hc' hc
    · rw [ite_neg'' hbk] at hb
      exact h a b ra rb ha hb hab c hc hc'

theorem without_some {S : Table Key Row} {D : Key → Bool} {x : Key} {r : Row}
    (h : without S D x = some r) : S x = some r := by
  unfold without at h
  by_cases hD : D x = true
  · rw [ite_pos'' hD] at h; cases h
  · rwa [ite_neg'' hD] at h

theorem midway_step {S₀ T : Table Key Row} {s t : State Key Row} {q : Stmt Key Row}
    (m : Midway R S₀ T s) (h : Step R T s q t) : Midway R S₀ T t := by
  cases h with
  | @finish k r hk _ _ hfree =>
    refine ⟨unique_set m.unique hfree, ?_, ?_, ?_, ?_⟩
    · intro x hx
      by_cases hxk : x = k
      · exact Or.inr (by simp [set, hxk, hk])
      · simpa [set, hxk] using m.row x hx
    · intro x rx hx hr
      by_cases hxk : x = k
      · simp only [set, hxk, ite_true] at hr
        exact Or.inl (by rw [hxk, hk, hr])
      · simp only [set, hxk, ite_false] at hr
        rcases m.aside x rx hx hr with h | ⟨h1, h2⟩
        · exact Or.inl h
        · refine Or.inr ⟨h1, fun p hp hg hs => ?_⟩
          by_cases hpk : p.1 = k
          · simp [hpk, hk]
          · exact h2 p hp hg (by simpa [set, hpk] using hs)
    · intro x hx
      by_cases hxk : x = k
      · simp [set, hxk] at hx
      · exact m.gone x (by simpa [set, hxk] using hx)
    · intro x hx
      by_cases hxk : x = k
      · exact Or.inr (by simp [hxk, hk])
      · exact m.known x (by simpa [set, hxk] using hx)
  | @remove k D _ _ _ hgo _ =>
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · intro a b ra rb ha hb
      exact m.unique a b ra rb (without_some ha) (without_some hb)
    · intro x hx
      by_cases hD : D x = true
      · exact Or.inr (by simp [without, hD, hgo x hD])
      · simpa [without, hD] using m.row x hx
    · intro x rx hx hr
      rcases m.aside x rx hx (without_some hr) with h | ⟨h1, h2⟩
      · exact Or.inl h
      · refine Or.inr ⟨h1, fun p hp hg hs => h2 p hp hg ?_⟩
        intro hn
        exact hs (by simp [without, hn])
    · intro x hx
      by_cases hD : D x = true
      · exact Or.inr (hgo x hD)
      · exact m.gone x (by simpa [without, hD] using hx)
    · intro x hx
      refine m.known x fun hn => hx ?_
      simp [without, hn]
  | @aside k r hk hne _ hr =>
    refine ⟨unique_set m.unique hr.free, ?_, ?_, ?_, ?_⟩
    · intro x hx
      by_cases hxk : x = k
      · simp [kill, hxk] at hx
      · simp only [kill, hxk, ite_false] at hx
        simpa [set, hxk] using m.row x hx
    · intro x rx hx hrx
      by_cases hxk : x = k
      · subst hxk
        simp only [set, ite_true, Option.some.injEq] at hrx
        subst hrx
        refine Or.inr ⟨hr.later, fun p hp hg hs => ?_⟩
        by_cases hpx : p.1 = x
        · exact hr.stays p hp hg (hpx ▸ hk)
        · exact hr.stays p hp hg (by simpa [set, hpx] using hs)
      · simp only [kill, hxk, ite_false] at hx
        simp only [set, hxk, ite_false] at hrx
        rcases m.aside x rx hx hrx with h | ⟨h1, h2⟩
        · exact Or.inl h
        · refine Or.inr ⟨h1, fun p hp hg hs => h2 p hp hg ?_⟩
          by_cases hpk : p.1 = k
          · exact hpk ▸ hk
          · simpa [set, hpk] using hs
    · intro x hx
      by_cases hxk : x = k
      · simp [set, hxk] at hx
      · exact m.gone x (by simpa [set, hxk] using hx)
    · intro x hx
      by_cases hxk : x = k
      · exact m.known x (hxk ▸ hk)
      · exact m.known x (by simpa [set, hxk] using hx)

theorem midway_steps {S₀ T : Table Key Row} {s t : State Key Row} {stmts : List (Stmt Key Row)}
    (m : Midway R S₀ T s) (h : Steps R T s stmts t) : Midway R S₀ T t := by
  induction h with
  | done => exact m
  | next h _ ih => exact ih (midway_step m h)

/-- **A row that both tables show is shown throughout**: the plan deletes no
such row, and no cascade reaches it, so its children stay. -/
theorem kept_shown {S₀ T : Table Key Row} {t : State Key Row} {stmts : List (Stmt Key Row)}
    (h₀ : Unique R S₀) (h : Steps R T ⟨S₀, fun _ => false⟩ stmts t) {k : Key}
    (hS : S₀ k ≠ none) (hk : T k ≠ none) : t.shown k ≠ none := by
  intro hn
  rcases (midway_steps (midway_start h₀) h).gone k hn with h | h
  · exact hS h
  · exact hk h

/-! ## The plan goes on until the tables are the target -/

/-- A row that has to stand aside when it waits: one that stays, or one whose
reference a delete would set to NULL. -/
def Waits (R : Rules Key Row Claim) (S T : Table Key Row) (k : Key) : Prop :=
  ∃ r, S k = some r ∧ (T k ≠ none ∨ ∃ p, (p, OnDelete.setNull) ∈ R.refs r)

/-- **Another statement exists until the tables are the target**, unless a row
that has to stand aside has no values to do it with. -/
theorem progress {S₀ T : Table Key Row} {s : State Key Row} (hT : Target R S₀ T)
    (m : Midway R S₀ T s) (hne : s.shown ≠ T) :
    (∃ q t, Step R T s q t) ∨
    ∃ k, s.shown k ≠ T k ∧ s.aside k = false ∧ Waits R s.shown T k ∧
      ¬ ∃ r, StandsAside R s.shown T k r := by
  classical
  -- A row that can stand aside does.
  by_cases ha : ∃ k, s.shown k ≠ T k ∧ s.aside k = false ∧ Waits R s.shown T k
  · obtain ⟨k, hk, hka, hw⟩ := ha
    by_cases hr : ∃ r, StandsAside R s.shown T k r
    · obtain ⟨r, hr⟩ := hr
      obtain ⟨r₀, h₀, _⟩ := hw
      exact Or.inl ⟨_, _, .aside (by simp [h₀]) hk hka hr⟩
    · exact Or.inr ⟨k, hk, hka, hw, hr⟩
  have settled : ∀ x, s.aside x = false → Waits R s.shown T x → s.shown x = T x := by
    intro x hx hw
    refine Classical.byContradiction fun h => ha ⟨x, h, hx, hw⟩
  have was : ∀ x, T x = none → s.shown x ≠ none → S₀ x ≠ none := fun x hTx hx =>
    (m.known x hx).resolve_right (fun h => h hTx)
  left
  -- Every row that changes stands aside, is absent, or goes with no reference
  -- to set to NULL.
  by_cases hd : ∃ k, s.shown k ≠ none ∧ T k = none
  · obtain ⟨k, hk, hTk⟩ := hd
    have low : ∀ x, Falls R s.shown k x → T x = none ∧ s.shown x ≠ none := by
      intro x hx
      induction hx with
      | self => exact ⟨hTk, hk⟩
      | @child p x r _ hr hm ih =>
        refine ⟨Classical.byContradiction fun hTx => ?_, by simp [hr]⟩
        have hsame : s.shown x = T x ∨ s.aside x = true := by
          cases hax : s.aside x
          · exact Or.inl (settled x hax ⟨r, hr, Or.inl hTx⟩)
          · exact Or.inr rfl
        rcases hsame with h | h
        · exact hT.refers x r (h ▸ hr) _ hm (was p ih.1 ih.2) ih.1
        · rcases m.aside x r h hr with h | ⟨_, h⟩
          · exact hT.refers x r h _ hm (was p ih.1 ih.2) ih.1
          · exact h _ hm (Or.inl hTx) ih.2 ih.1
    refine ⟨_, _, .remove (D := fun x => decide (Falls R s.shown k x)) hk hTk (by simp)
      (fun x hx => (low x (by simpa using hx)).1) ?_⟩
    intro x r _ hr p hp hm
    have hp := low p (by simpa using hp)
    have hsame : s.shown x = T x ∨ s.aside x = true := by
      cases hax : s.aside x
      · exact Or.inl (settled x hax ⟨r, hr, Or.inr ⟨p, hm⟩⟩)
      · exact Or.inr rfl
    rcases hsame with h | h
    · exact hT.refers x r (h ▸ hr) _ hm (was p hp.1 hp.2) hp.1
    · rcases m.aside x r h hr with h | ⟨_, h⟩
      · exact hT.refers x r h _ hm (was p hp.1 hp.2) hp.1
      · exact h _ hm (Or.inr rfl) hp.2 hp.1
  · have hk : ∃ k, s.shown k ≠ T k :=
      Classical.byContradiction fun h => hne (funext fun k =>
        Classical.byContradiction fun hk => h ⟨k, hk⟩)
    obtain ⟨k, hk⟩ := hk
    cases hTk : T k with
    | none =>
      exact absurd ⟨k, fun h => hk (h.trans hTk.symm), hTk⟩ hd
    | some r =>
      refine ⟨_, _, .finish hTk (hT.stores k r hTk) (fun h => hk (h.trans hTk.symm)) ?_⟩
      intro x rx hxk hx c hc hc'
      have hTx : T x ≠ none := fun h => hd ⟨x, by simp [hx], h⟩
      cases hax : s.aside x
      · have := settled x hax ⟨rx, hx, Or.inl hTx⟩
        exact hT.unique k x r rx hTk (this ▸ hx) (Ne.symm hxk) c hc hc'
      · rcases m.aside x rx hax hx with h | ⟨h, _⟩
        · exact hT.unique k x r rx hTk h (Ne.symm hxk) c hc hc'
        · exact h hTx k r (Ne.symm hxk) hTk c hc' hc

/-- What is left of a plan: the rows that aren't final, and those that have
not stood aside. -/
noncomputable def left (keys : List Key) (T : Table Key Row) (s : State Key Row) : Nat :=
  open Classical in
  keys.countP (fun k => decide (s.shown k ≠ T k)) + keys.countP (fun k => !s.aside k)

/-- **Every statement brings the plan nearer its end**, so a plan is finite. -/
theorem step_left {keys : List Key} {T : Table Key Row} {s t : State Key Row} {q : Stmt Key Row}
    (hT : Within keys T) (hs : Within keys s.shown) (h : Step R T s q t) :
    left keys T t < left keys T s := by
  classical
  unfold left
  cases h with
  | @finish k r hk _ hne =>
    have : keys.countP (fun x => decide (set s.shown k r x ≠ T x)) <
        keys.countP (fun x => decide (s.shown x ≠ T x)) := by
      refine countP_lt_of (x := k) (fun x hx => ?_) (hT k (by simp [hk])) ?_ ?_
      · by_cases hxk : x = k
        · simp [set, hxk, hk] at hx
        · simpa [set, hxk] using hx
      · simpa [hk] using hne
      · simp [set, hk]
    simp only at this ⊢
    omega
  | @remove k D hk hTk hD hgo =>
    have : keys.countP (fun x => decide (without s.shown D x ≠ T x)) <
        keys.countP (fun x => decide (s.shown x ≠ T x)) := by
      have hDk : D k = true := (hD k).2 .self
      refine countP_lt_of (x := k) (fun x hx => ?_) (hs k hk) ?_ ?_
      · by_cases hDx : D x = true
        · simp [without, hDx, hgo x hDx] at hx
        · simpa [without, hDx] using hx
      · simpa [hTk] using hk
      · simp [without, hDk, hTk]
    simp only at this ⊢
    omega
  | @aside k r hk hne ha hr =>
    have h1 : keys.countP (fun x => decide (set s.shown k r x ≠ T x)) ≤
        keys.countP (fun x => decide (s.shown x ≠ T x)) := by
      refine countP_le_of fun x hx => ?_
      by_cases hxk : x = k
      · simpa [hxk] using hne
      · simpa [set, hxk] using hx
    have h2 := count_kill_lt (hs k hk) ha
    simp only at h1 h2 ⊢
    omega

/-- A plan that no row stops reaches the target. -/
theorem steps_reach {keys : List Key} {S₀ T : Table Key Row} (hT : Target R S₀ T)
    (hkT : Within keys T)
    (hstand : ∀ s : State Key Row, Midway R S₀ T s → Within keys s.shown → ∀ k, s.shown k ≠ T k → s.aside k = false →
      Waits R s.shown T k → ∃ r, StandsAside R s.shown T k r) :
    ∀ s : State Key Row, Midway R S₀ T s → Within keys s.shown →
      ∃ stmts t, Steps R T s stmts t ∧ t.shown = T := by
  suffices h : ∀ n (s : State Key Row), left keys T s ≤ n → Midway R S₀ T s →
      Within keys s.shown → ∃ stmts t, Steps R T s stmts t ∧ t.shown = T from
    fun s => h _ s (Nat.le_refl _)
  intro n
  induction n with
  | zero =>
    intro s hn m hs
    by_cases hne : s.shown = T
    · exact ⟨[], s, .done s, hne⟩
    · rcases progress hT m hne with ⟨q, t, h⟩ | ⟨k, hk, ha, hw, hno⟩
      · have := step_left hkT hs h; omega
      · exact absurd (hstand s m hs k hk ha hw) hno
  | succ n ih =>
    intro s hn m hs
    by_cases hne : s.shown = T
    · exact ⟨[], s, .done s, hne⟩
    · rcases progress hT m hne with ⟨q, t, h⟩ | ⟨k, hk, ha, hw, hno⟩
      · have := step_left hkT hs h
        obtain ⟨rest, u, hu, hue⟩ := ih t (by omega) (midway_step m h) (step_within hkT hs h)
        exact ⟨q :: rest, u, .next h hu, hue⟩
      · exact absurd (hstand s m hs k hk ha hw) hno

/-! ## Rows with no values to stand aside with -/

/-- The rows `L` hold every row that names one of them. -/
def Below (R : Rules Key Row Claim) (S : Table Key Row) (L : Key → Bool) : Prop :=
  ∀ x r, S x = some r → ∀ p ∈ R.refs r, L p.1 = true → L x = true

/-- A plan can take some rows out with every row below them. -/
theorem target_without {S : Table Key Row} {L : Key → Bool} (h : Unique R S)
    (hst : ∀ k r, S k = some r → R.stores k r = true) (hL : Below R S L) :
    Target R S (without S L) := by
  refine ⟨fun a b ra rb ha hb => h a b ra rb (without_some ha) (without_some hb),
    fun k r hk => hst k r (without_some hk), fun k r hk p hp hS => ?_⟩
  have hLk : L k ≠ true := by
    intro hLk
    simp [without, hLk] at hk
  have hLp : L p.1 ≠ true := fun h => hLk (hL k r (without_some hk) p hp h)
  simpa [without, hLp] using hS

/-- Each row of `S₀` that goes, and whose reference another delete would set to
NULL, can stand aside among rows with different unique values. A foreign key's
columns can name a row that no table shows, so its own values with such a
reference do, unless a unique index reads the reference through an expression
with few values. -/
def Detachable (R : Rules Key Row Claim) (keys : List Key) (S₀ : Table Key Row) : Prop :=
  ∀ S T : Table Key Row, Within keys S → Within keys T → Unique R S →
    ∀ k r p, S₀ k = some r → S k = some r → T k = none →
      (p, OnDelete.setNull) ∈ R.refs r → ∃ r', StandsAside R S T k r'

/-- The rows `L` leave, and then every row takes its final values: the rows
outside `L` that change can stand aside. The rows `S₀` have different unique
values, as they do between any two statements, so the rows `L` can leave in the
middle of a plan. -/
theorem reaches_through {keys : List Key} {S₀ T : Table Key Row} (h₀ : Unique R S₀)
    (hs₀ : ∀ k r, S₀ k = some r → R.stores k r = true) (hT : Valid R T) (hk₀ : Within keys S₀) (hkT : Within keys T) (hD : Detachable R keys S₀)
    {L : Key → Bool} (hL : Below R S₀ L)
    (hstand : ∀ S : Table Key Row, Within keys S → ∀ k, L k = false → S₀ k ≠ none → T k ≠ none → S₀ k ≠ T k →
      ∃ r, StandsAside R S T k r) :
    ∃ leave change, exec' R keys S₀ leave = some (without S₀ L) ∧
      Commits R keys (without S₀ L) change T ∧ Commits R keys S₀ (leave ++ change) T := by
  have hv := target_without h₀ hs₀ hL
  have hkv : Within keys (without S₀ L) := within_without hk₀
  -- The rows that leave: each goes, so only a reference to set to NULL waits.
  obtain ⟨leave, a, ha, hae⟩ := steps_reach (keys := keys) hv hkv
    (fun s m hw' k hne haside hw => by
      obtain ⟨r, hr, hw⟩ := hw
      have hs : s.shown k = S₀ k := (m.row k haside).resolve_right hne
      rcases hw with hw | ⟨p, hp⟩
      · refine absurd ?_ hne
        have : L k ≠ true := fun h => hw (by simp [without, h])
        simp [hs, without, this]
      · have hgone : without S₀ L k = none := by
          cases h : L k with
          | true => simp [without, h]
          | false => exact absurd (by simp [hs, without, h]) hne
        exact hD _ _ hw' hkv m.unique k r p (hs ▸ hr) hr hgone hp)
    ⟨S₀, fun _ => false⟩ (midway_start h₀) hk₀
  obtain ⟨change, b, hb, hbe⟩ := steps_reach (keys := keys) (hT.target _) hkT
    (fun s m hw' k hne haside hw => by
      obtain ⟨r, hr, hw⟩ := hw
      have hs : s.shown k = without S₀ L k := (m.row k haside).resolve_right hne
      have hS : S₀ k = some r := without_some (hs ▸ hr)
      have hLk : L k = false := by
        cases h : L k with
        | false => rfl
        | true => rw [hs] at hr; simp [without, h] at hr
      have hstays : T k ≠ none → ∃ r, StandsAside R s.shown T k r := fun hw => by
        refine hstand _ hw' k hLk (by simp [hS]) hw ?_
        intro h
        exact hne (by rw [hs, ← h]; simp [without, hLk])
      rcases hw with hw | ⟨p, hp⟩
      · exact hstays hw
      · by_cases hT : T k = none
        · exact hD _ _ hw' hkT m.unique k r p hS hr hT hp
        · exact hstays hT)
    ⟨without S₀ L, fun _ => false⟩ (midway_start hv.unique) hkv
  have ra := steps_run hkv hk₀ ha
  have rb := steps_run hkT hkv hb
  rw [hae] at ra
  rw [hbe] at rb
  refine ⟨leave, change, ra, ⟨rb, hT.refers⟩, ?_, hT.refers⟩
  rw [exec'_append]
  simp only at ra rb
  rw [ra]
  exact rb

/-- **From any valid tables to any valid tables.** Coven's statements reach the
target, SQLite refuses none of them, and every foreign key holds at the commit.
A row that changes and has no values to stand aside with leaves, with every row
below it, and comes back. -/
theorem reaches {keys : List Key} {S₀ T : Table Key Row} (h₀ : Unique R S₀)
    (hs₀ : ∀ k r, S₀ k = some r → R.stores k r = true) (hT : Valid R T)
    (hk₀ : Within keys S₀) (hkT : Within keys T) (hD : Detachable R keys S₀) :
    ∃ stmts, Commits R keys S₀ stmts T := by
  classical
  -- Every row that names a row of the set, and so on down.
  let named : (Key → Bool) → Key → Bool := fun D x => match S₀ x with
    | none => false
    | some r => (R.refs r).any fun p => D p.1
  let stuck : Key → Prop := fun k => ∃ S : Table Key Row,
    Within keys S ∧ S₀ k ≠ none ∧ T k ≠ none ∧ S₀ k ≠ T k ∧ ¬ ∃ r, StandsAside R S T k r
  let L := close keys named (fun k => decide (stuck k))
  have hL : Below R S₀ L := by
    intro x r hx p hp hLp
    refine normal_closed (close_normal keys named _) x (hk₀ x (by simp [hx])) ?_
    show named L x = true
    simp only [named, hx, List.any_eq_true]
    exact ⟨p, hp, hLp⟩
  have hfree : ∀ k, L k = false → ¬ stuck k := by
    intro k hLk h
    have : L k = true := star_grow (close_star keys named _) k (decide_eq_true h)
    rw [hLk] at this
    cases this
  obtain ⟨leave, change, _, _, h⟩ := reaches_through h₀ hs₀ hT hk₀ hkT hD hL
    (fun S hS k hLk h1 h2 h3 => Classical.byContradiction fun hno =>
      hfree k hLk ⟨S, hS, h1, h2, h3, hno⟩)
  exact ⟨_, h⟩

/-! ## Children that name a value of their row -/

section
variable {V : Type} [DecidableEq V]

/-- The value a child names after a statement: ON UPDATE CASCADE gives it the
new value of the row that showed the old one. -/
def follow (value : Row → V) (S : Table Key Row) (v : V) : Stmt Key Row → V
  | .put k r _ => match S k with
    | some old => if value old = v then value r else v
    | none => v
  | .delete _ => v

/-- The value after a plan's statements. -/
def followAll (keys : List Key) (R : Rules Key Row Claim) (value : Row → V) :
    Table Key Row → V → List (Stmt Key Row) → V
  | _, v, [] => v
  | S, v, q :: rest => match exec R keys S q with
    | some S' => followAll keys R value S' (follow value S v q) rest
    | none => v

/-- **A child follows its row through a plan.** The parent column is unique, so
no two rows show one value. A child that names the value of row `k`, which both
tables show, ends naming the value `k` ends with, as after one direct update. -/
theorem child_follows {keys : List Key} {S₀ T : Table Key Row} {t : State Key Row}
    {stmts : List (Stmt Key Row)} {value : Row → V} {claim : Key → V → Claim}
    (hclaim : ∀ k k' v, claim k v = claim k' v)
    (hvalue : ∀ k r, claim k (value r) ∈ R.claims k r)
    (h₀ : Unique R S₀) (hk₀ : Within keys S₀) (hkT : Within keys T)
    (h : Steps R T ⟨S₀, fun _ => false⟩ stmts t) {k : Key} {r r' : Row}
    (hr : S₀ k = some r) (hT' : T k ≠ none) (hr' : t.shown k = some r') :
    followAll keys R value S₀ (value r) stmts = value r' := by
  suffices H : ∀ {s : State Key Row}, Steps R T s stmts t → Midway R S₀ T s →
      Within keys s.shown → ∀ {r : Row}, s.shown k = some r →
      followAll keys R value s.shown (value r) stmts = value r' from H h (midway_start h₀) hk₀ hr
  intro s hs
  clear h hr
  induction hs with
  | done s => intro _ _ r hr; rw [hr] at hr'; cases hr'; rfl
  | @next s u w q rest hq _ ih =>
    intro m hw r hr
    have mu := midway_step m hq
    obtain ⟨r₁, hr₁⟩ : ∃ r₁, u.shown k = some r₁ := by
      cases hu : u.shown k with
      | some r₁ => exact ⟨r₁, rfl⟩
      | none =>
        exfalso
        have onSet : ∀ x rx, u.shown = set s.shown x rx → False := by
          intro x rx h
          rw [h] at hu
          unfold set at hu
          by_cases hkx : k = x
          · rw [ite_pos'' hkx] at hu; cases hu
          · rw [ite_neg'' hkx, hr] at hu; cases hu
        cases hq with
        | finish => exact onSet _ _ rfl
        | @remove x D _ _ _ hgo _ =>
          by_cases hDk : D k = true
          · exact hT' (hgo k hDk)
          · simp [without, hDk, hr] at hu
        | aside => exact onSet _ _ rfl
    have step : follow value s.shown (value r) q = value r₁ := by
      have put : ∀ x rx checked, u.shown = set s.shown x rx →
          follow value s.shown (value r) (.put x rx checked) = value r₁ := by
        intro x rx _ hu
        rw [hu] at hr₁
        simp only [follow]
        by_cases hx : k = x
        · subst hx
          simp only [set, ite_true, Option.some.injEq] at hr₁
          simp [hr, hr₁]
        · simp only [set, hx, ite_false] at hr₁
          rw [hr] at hr₁
          cases hr₁
          cases hsx : s.shown x with
          | none => rfl
          | some old =>
            have : value old ≠ value r := by
              intro he
              refine m.unique x k old r hsx hr (Ne.symm hx) _ (hvalue x old) ?_
              rw [he, hclaim x k]
              exact hvalue k r
            simp [this]
      cases hq with
      | finish => exact put _ _ _ rfl
      | remove =>
        have := without_some hr₁
        rw [hr] at this
        cases this
        rfl
      | aside => exact put _ _ _ rfl
    simp only [followAll, step_runs hw hq, step]
    exact ih hr' mu (step_within hkT hw hq) hr₁

end

/-! ## One slot after another -/

/-- The slots' statements, one transaction for each. -/
inductive Applies (R : Rules Key Row Claim) (keys : List Key) :
    Table Key Row → List (Table Key Row) → Prop where
  | none (S : Table Key Row) : Applies R keys S []
  | slot {S T : Table Key Row} {rest : List (Table Key Row)} {stmts : List (Stmt Key Row)} :
      Commits R keys S stmts T → Applies R keys T rest → Applies R keys S (T :: rest)

/-- **A device applies each next slot.** It starts from any valid tables, such
as a new store's empty ones or tables with its own unsent writes, and each slot
leaves it valid tables. -/
theorem slots_apply {keys : List Key} {targets : List (Table Key Row)} :
    ∀ {S : Table Key Row}, Valid R S → Within keys S → Detachable R keys S →
      (∀ T ∈ targets, Valid R T ∧ Within keys T ∧ Detachable R keys T) → Applies R keys S targets := by
  induction targets with
  | nil => intro S _ _ _ _; exact .none S
  | cons T rest ih =>
    intro S hS hk hD h
    obtain ⟨hT, hkT, hDT⟩ := h T List.mem_cons_self
    obtain ⟨stmts, hs⟩ := reaches hS.unique hS.stores hT hk hkT hD
    exact .slot hs (ih hT hkT hDT fun U hU => h U (List.mem_cons_of_mem _ hU))

end

/-! ## Checked examples -/

/-- A row of a table with one unique column and one reference to the table
itself, for the examples and the differential test: its unique value and the row
it names, if any. -/
structure ExampleRow where
  value : Nat
  parent : Option Nat
  deriving DecidableEq, Repr

/-- That table's rules: its reference's delete action, a generated NOT NULL
column that is NULL for the value `unstored`, and a CHECK that its values are
below `limit`. -/
def exampleRules (action : OnDelete) (limit unstored : Nat) : Rules Nat ExampleRow Nat where
  claims _ r := [r.value]
  stores _ r := decide (r.value ≠ unstored)
  passes _ r := decide (r.value < limit)
  refs r := match r.parent with
    | some p => [(p, action)]
    | none => []

/-- The rows 0, 1 and 2 after some statements, or `none` where SQLite refuses
one. -/
def result (action : OnDelete) (S : Table Nat ExampleRow) (stmts : List (Stmt Nat ExampleRow)) :
    Option (List (Option ExampleRow)) :=
  (exec' (exampleRules action 9 8) [0, 1, 2] S stmts).map fun T => [T 0, T 1, T 2]

namespace Trade

/-- Rows 0 and 1 show the values 1 and 2, and trade them. -/
def before : Table Nat ExampleRow
  | 0 => some ⟨1, none⟩
  | 1 => some ⟨2, none⟩
  | _ => none

/-- **No order of the rows' own changes works**: SQLite refuses the first
update, whichever it is. -/
theorem direct_refused :
    result .keep before [.put 0 ⟨2, none⟩ true, .put 1 ⟨1, none⟩ true] = none ∧
    result .keep before [.put 1 ⟨1, none⟩ true, .put 0 ⟨2, none⟩ true] = none := by decide

/-- Row 0 stands aside with the value 9, which fails the CHECK and which no
row claims. -/
theorem aside_applies :
    result .keep before [.put 0 ⟨9, none⟩ false, .put 1 ⟨1, none⟩ true, .put 0 ⟨2, none⟩ true] =
      some [some ⟨2, none⟩, some ⟨1, none⟩, none] := by decide

/-- Row 0 can't stand aside with the value 8, which makes its generated column
NULL: ignoring CHECKs doesn't skip it. -/
theorem unstored_refused : result .keep before [.put 0 ⟨8, none⟩ false] = none := by decide

end Trade

namespace TakesParentsName

/-- Row 1 is under row 0. It leaves row 0, which is deleted, and takes its
value. -/
def before : Table Nat ExampleRow
  | 0 => some ⟨1, none⟩
  | 1 => some ⟨2, some 0⟩
  | _ => none

/-- Row 1 can't take the value first, and row 0's delete takes row 1 with it:
the update that follows finds no row, and an insert has lost row 1's children. -/
theorem direct_refused :
    result .cascade before [.put 1 ⟨1, none⟩ true, .delete 0] = none ∧
    result .cascade before [.delete 0] = some [none, none, none] := by decide

theorem aside_applies :
    result .cascade before [.put 1 ⟨9, none⟩ false, .delete 0, .put 1 ⟨1, none⟩ true] =
      some [none, some ⟨1, none⟩, none] := by decide

end TakesParentsName

end AppTable
end CovenMerge
