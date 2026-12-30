import CovenMerge.Removal
import CovenMerge.AppTable

/-!
# A valid update applies on each device (§2, §8.4, §9.3)

`failing_refused`: SQLite refuses to store a row that fails its table's schema,
so the rules have to take each such row out: a CHECK, a generated column or an
index that breaks or gives no answer.

`shown_valid`: the rows that the removal rules leave shown satisfy the app's
schema, in the tables SQLite has: one row for a key, whichever audience the
row is in, and one row for a unique value.

`valid_updates_apply`: a device applies one slot after another. It starts from
any valid tables. After each slot it has a merged state, the removal rules say
which rows it shows, and `AppTable.reaches` gives the statements.

`Merged` states what the rules read about the rows the device has. Each row
fails as its table's schema judges its merged values (`RowSchema.fails`), by
itself. SQLite's NOT NULL and types of a stored column are not in it: a merged
row's stored columns come from the rows that valid writes made. A generated
column's value doesn't, so the schema judges it.
-/

namespace CovenMerge
namespace AppTable

section
variable {Row Key Val Claim K : Type} [DecidableEq Row] [DecidableEq Key] [DecidableEq Claim]
  [DecidableEq K]

/-- The rules of the app's tables under `S`, with each row's unique values and
references. -/
def schemaRules (S : RowSchema Key Val) (claims : Key → Val → List Claim)
    (refs : Val → List (Key × OnDelete)) : Rules Key Val Claim :=
  { claims, stores := S.stores, passes := S.passes, refs }

/-- **SQLite refuses a row that fails its schema.** -/
theorem failing_refused {S : RowSchema Key Val} {claims : Key → Val → List Claim}
    {refs : Val → List (Key × OnDelete)} {keys : List Key} {T : Table Key Val} {k : Key}
    {v : Val} (h : S.fails k v = true) :
    exec (schemaRules S claims refs) keys T (.put k v true) = none := by
  have : (!S.stores k v || !S.passes k v) = true := by
    simpa [RowSchema.fails, Bool.not_and] using h
  simp only [exec, schemaRules, Bool.true_and, this, Bool.true_or, if_true]

/-! ## Rows that two valid writes make fail -/

namespace Coalesced

/-- `g AS (coalesce(a, b)) NOT NULL`: a row's values are its `a` and `b`. -/
def schema : RowSchema Nat (Option Nat × Option Nat) where
  checks := []
  computed := [fun _ v => if v.1.isNone && v.2.isNone then .breaks else .holds]

/-- Ana clears `a` while Ben clears `b`: each write's row is stored, and the
merged row isn't. -/
theorem merged_fails : schema.fails 0 (none, some 1) = false ∧
    schema.fails 0 (some 0, none) = false ∧ schema.fails 0 (none, none) = true := by decide

end Coalesced

namespace Json

/-- `CHECK(CASE kind WHEN 'json' THEN json_extract(data,'$.a')=1 ELSE 1 END)`: a
row's values are whether its kind is `json` and whether its data is JSON. -/
def schema : RowSchema Nat (Bool × Bool) where
  checks := [fun _ v => if v.1 && !v.2 then .raises else .holds]
  computed := []

/-- Ana sets the kind while Ben sets the data to plain text: each write's row is
stored, and the CHECK has no answer for the merged one. -/
theorem merged_fails : schema.fails 0 (true, true) = false ∧
    schema.fails 0 (false, false) = false ∧ schema.fails 0 (true, false) = true := by decide

end Json

/-- What the rules read about the device's rows is what the schema says of
their merged values. `app` is a row's table and primary key, without its
audience, and `value` its merged values.
* `listed`: the rules see each present row;
* `judged`: a row the rules don't find failing is one that doesn't fail `S`;
* `claimed`: each unique value of a present row is one of its claims (§9.2);
* `keyed`: two present rows with one key, in two audiences, each claim it
  (§15.4);
* `ordered`: two claims on one value have an order: claims of one rank belong
  to rows of different keys (§9.2);
* `referred`: each reference of a present row's values is one of its
  references (§9.1). -/
structure Merged (S : RowSchema Key Val) (claims : Key → Val → List Claim)
    (refs : Val → List (Key × OnDelete)) (I : Inputs Row K) (app : Row → Key)
    (value : Row → Val) (enc : Claim → UniqueConstraint × K) : Prop where
  listed : ∀ x, I.present x = true → x ∈ I.rows
  judged : ∀ x, I.schemaFails x = false → S.fails (app x) (value x) = false
  claimed : ∀ x, I.present x = true → ∀ c ∈ claims (app x) (value x),
    ∃ d ∈ I.claims x, d.other = false ∧ (d.con, d.key) = enc c
  keyed : ∀ x y, I.present x = true → I.present y = true → x ≠ y → app x = app y →
    ∃ d ∈ I.claims x, ∃ d' ∈ I.claims y, d.other = true ∧ d'.other = true ∧
      d.con = d'.con ∧ d.key = d'.key
  ordered : ∀ x y, x ≠ y → ∀ d ∈ I.claims x, ∀ d' ∈ I.claims y, d.other = d'.other →
    d.con = d'.con → d.key = d'.key → d.ts = d'.ts → I.rank x ≠ I.rank y
  referred : ∀ x, I.present x = true → ∀ p ∈ refs (value x), ∃ f ∈ I.refs x, app f.parent = p.1

/-- The app's tables: for each key, the values of the row shown under it. -/
def shownTable (I : Inputs Row K) (app : Row → Key) (value : Row → Val) : Table Key Val :=
  fun k => (I.rows.find? fun x => (view I).shown x && decide (app x = k)).map value

variable {I : Inputs Row K} {app : Row → Key} {value : Row → Val}

theorem shown_iff {x : Row} :
    (view I).shown x = true ↔ I.present x = true ∧ removal I x = false := by
  simp [view]

theorem pass1_out {x : Row} (h : removal I x = false) : pass1 I x = false := by
  cases hp : pass1 I x with
  | false => rfl
  | true =>
    have : removal I x = true :=
      star_grow (close_star I.rows (fires I) (uniqueLosers I.rows (rivalBefore I) (pass1 I))) x
        (by simp [uniqueLosers, hp])
    rw [h] at this
    cases this

/-- A shown row has no earlier rival that is shown. -/
theorem no_shown_rival {x y : Row} (hy : y ∈ I.rows) (hsx : (view I).shown x = true)
    (hsy : (view I).shown y = true) : rivalBefore I y x = false := by
  cases hr : rivalBefore I y x with
  | false => rfl
  | true =>
    have : removal I x = true :=
      star_grow (close_star I.rows (fires I) (uniqueLosers I.rows (rivalBefore I) (pass1 I))) x (by
        simp only [uniqueLosers, Bool.or_eq_true, List.any_eq_true, Bool.and_eq_true]
        exact Or.inr ⟨y, hy, hr, by simp [pass1_out (shown_iff.1 hsy).2]⟩)
    rw [(shown_iff.1 hsx).2] at this
    cases this

theorem rival_of_claims {x y : Row} (hne : y ≠ x) {d d' : CovenMerge.Claim K}
    (hd : d ∈ I.claims x) (hd' : d' ∈ I.claims y) (ho : d'.other = d.other)
    (hc : d'.con = d.con) (hk : d'.key = d.key)
    (hlt : d'.ts < d.ts ∨ (d'.ts = d.ts ∧ I.rank y < I.rank x)) : rivalBefore I y x = true := by
  have h : rivalOf I d.other y x = true := by
    unfold rivalOf
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.any_eq_true, Bool.or_eq_true]
    exact ⟨hne, d, hd, rfl, d', hd', ⟨⟨ho, hc⟩, hk⟩, hlt⟩
  unfold rivalBefore
  cases hod : d.other <;> rw [hod] at h <;> simp [h]

/-- **Two shown rows never claim one value.** -/
theorem shown_claims {S : RowSchema Key Val} {claims : Key → Val → List Claim}
    {refs : Val → List (Key × OnDelete)} {enc : Claim → UniqueConstraint × K}
    (m : Merged S claims refs I app value enc) {x y : Row} (hne : x ≠ y) (hsx : (view I).shown x = true)
    (hsy : (view I).shown y = true) {d d' : CovenMerge.Claim K} (hd : d ∈ I.claims x)
    (hd' : d' ∈ I.claims y) (ho : d.other = d'.other) (hc : d.con = d'.con)
    (hk : d.key = d'.key) : False := by
  have hx := m.listed x (shown_iff.1 hsx).1
  have hy := m.listed y (shown_iff.1 hsy).1
  have hyx := no_shown_rival hy hsx hsy
  have hxy := no_shown_rival hx hsy hsx
  have hrank := m.ordered x y hne d hd d' hd' ho hc hk
  by_cases h : d'.ts < d.ts ∨ (d'.ts = d.ts ∧ I.rank y < I.rank x)
  · rw [rival_of_claims (Ne.symm hne) hd hd' ho.symm hc.symm hk.symm h] at hyx
    cases hyx
  · have h' : d.ts < d'.ts ∨ (d.ts = d'.ts ∧ I.rank x < I.rank y) := by omega
    rw [rival_of_claims hne hd' hd ho hc hk h'] at hxy
    cases hxy

theorem shownTable_some {k : Key} {v : Val} (h : shownTable I app value k = some v) :
    ∃ x ∈ I.rows, (view I).shown x = true ∧ app x = k ∧ value x = v := by
  unfold shownTable at h
  rw [Option.map_eq_some_iff] at h
  obtain ⟨x, hx, hv⟩ := h
  have := List.find?_some hx
  simp only [Bool.and_eq_true, decide_eq_true_eq] at this
  exact ⟨x, List.mem_of_find?_eq_some hx, this.1, this.2, hv⟩

/-- **Each shown row is in the app's table with its merged values**, though a
key has one row there. -/
theorem shownTable_of {S : RowSchema Key Val} {claims : Key → Val → List Claim}
    {refs : Val → List (Key × OnDelete)} {enc : Claim → UniqueConstraint × K}
    (m : Merged S claims refs I app value enc) {x : Row} (hs : (view I).shown x = true) :
    shownTable I app value (app x) = some (value x) := by
  cases h : shownTable I app value (app x) with
  | none =>
    unfold shownTable at h
    rw [Option.map_eq_none_iff, List.find?_eq_none] at h
    exact absurd (by simp [hs]) (h x (m.listed x (shown_iff.1 hs).1))
  | some v =>
    obtain ⟨y, _, hsy, happ, hv⟩ := shownTable_some h
    by_cases hyx : y = x
    · rw [← hv, hyx]
    · obtain ⟨d, hd, d', hd', ho, ho', hc, hk⟩ :=
        m.keyed y x (shown_iff.1 hsy).1 (shown_iff.1 hs).1 hyx happ
      exact (shown_claims m hyx hsy hs hd hd' (ho.trans ho'.symm) hc hk).elim

/-- **The rows a device shows satisfy the app's schema**: no two share a key or
a unique value in any of the audiences it reads, SQLite stores each, each
passes its CHECKs, and each reference names a shown row. -/
theorem shown_valid {S : RowSchema Key Val} {claims : Key → Val → List Claim}
    {refs : Val → List (Key × OnDelete)} {enc : Claim → UniqueConstraint × K}
    (m : Merged S claims refs I app value enc) :
    Valid (schemaRules S claims refs) (shownTable I app value) := by
  have settled : ∀ x, (view I).shown x = true → fires I (removal I) x = false := by
    intro x hs
    cases hf : fires I (removal I) x with
    | false => rfl
    | true =>
      have := normal_closed (close_normal I.rows (fires I)
        (uniqueLosers I.rows (rivalBefore I) (pass1 I))) x (m.listed x (shown_iff.1 hs).1) hf
      rw [show close I.rows (fires I) _ x = removal I x from rfl, (shown_iff.1 hs).2] at this
      cases this
  have judged : ∀ x, (view I).shown x = true →
      S.stores (app x) (value x) = true ∧ S.passes (app x) (value x) = true := by
    intro x hs
    have := settled x hs
    unfold fires at this
    simp only [Bool.or_eq_false_iff] at this
    exact RowSchema.not_fails S (m.judged x this.1.1)
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro k k' r r' hk hk' hne c hc hc'
    obtain ⟨x, _, hsx, rfl, rfl⟩ := shownTable_some hk
    obtain ⟨y, _, hsy, rfl, rfl⟩ := shownTable_some hk'
    obtain ⟨d, hd, ho, he⟩ := m.claimed x (shown_iff.1 hsx).1 c hc
    obtain ⟨d', hd', ho', he'⟩ := m.claimed y (shown_iff.1 hsy).1 c hc'
    have e := he.trans he'.symm
    simp only [Prod.mk.injEq] at e
    exact shown_claims m (fun h : x = y => hne (congrArg app h)) hsx hsy hd hd' (ho.trans ho'.symm) e.1 e.2
  · intro k r hk
    obtain ⟨x, _, hsx, rfl, rfl⟩ := shownTable_some hk
    exact (judged x hsx).1
  · intro k r hk
    obtain ⟨x, _, hsx, rfl, rfl⟩ := shownTable_some hk
    exact (judged x hsx).2
  · intro k r hk p hp
    obtain ⟨x, _, hsx, rfl, rfl⟩ := shownTable_some hk
    obtain ⟨f, hf, happ⟩ := m.referred x (shown_iff.1 hsx).1 p hp
    have := settled x hsx
    unfold fires fkFires at this
    simp only [Bool.or_eq_false_iff, List.any_eq_false, Bool.or_eq_true, not_or,
      Bool.not_eq_true] at this
    have hD := (this.1.2 f hf).2
    have hpres : I.present f.parent = true := by
      cases hpr : I.present f.parent with
      | true => rfl
      | false =>
        have h1 : pass1 I f.parent = true :=
          star_grow (close_star I.rows (fires I) (start I)) _ (by simp [start, hpr])
        rw [pass1_out hD] at h1
        cases h1
    rw [← happ, shownTable_of m (shown_iff.2 ⟨hpres, hD⟩)]
    simp

/-- The tables' keys are those of the device's rows. -/
theorem shown_within {keys : List Key} (h : ∀ x ∈ I.rows, app x ∈ keys) :
    Within keys (shownTable I app value) := by
  intro k hk
  cases hv : shownTable I app value k with
  | none => exact absurd hv hk
  | some v =>
    obtain ⟨x, hx, _, rfl, _⟩ := shownTable_some hv
    exact h x hx

/-- What a device has once it has applied one more slot: the rows it merged,
with the values each has. -/
structure MergedState (Row Val K : Type) where
  inputs : Inputs Row K
  value : Row → Val

/-- **A device applies each valid update.** From any valid tables, SQLite runs
the statements of each slot in turn, refuses none, and commits the rows that
slot's merged state shows. A merged row may break its table's schema, or give
no answer for a part of it, in any of `S`'s parts: the rules take it out. -/
theorem valid_updates_apply {S : RowSchema Key Val} {claims : Key → Val → List Claim}
    {refs : Val → List (Key × OnDelete)} {enc : Claim → UniqueConstraint × K}
    {keys : List Key} {T₀ : Table Key Val} {slots : List (MergedState Row Val K)}
    (hS : Valid (schemaRules S claims refs) T₀) (hk : Within keys T₀)
    (hD : Detachable (schemaRules S claims refs) keys T₀)
    (h : ∀ g ∈ slots, Merged S claims refs g.inputs app g.value enc ∧
      (∀ x ∈ g.inputs.rows, app x ∈ keys) ∧
      Detachable (schemaRules S claims refs) keys (shownTable g.inputs app g.value)) :
    Applies (schemaRules S claims refs) keys T₀
      (slots.map fun g => shownTable g.inputs app g.value) := by
  refine slots_apply hS hk hD fun T hT => ?_
  obtain ⟨g, hg, rfl⟩ := List.mem_map.1 hT
  obtain ⟨m, hkeys, hd⟩ := h g hg
  exact ⟨shown_valid m, shown_within hkeys, hd⟩

end
end AppTable
end CovenMerge
