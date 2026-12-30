import CovenMerge.Fixpoint
import CovenMerge.Converge

/-!
# §8.4's removal rules

What the rules read from the merged state is collected in `Inputs`: which
rows are present, each row's references, whether its merged values fail its
table's schema, whether it is in a deleted circle, and its claims. `Inputs` is computed
from the merged state and the applied sequence; nothing in it depends on which rows
the rules remove.

* `RowSchema`, `RowSchema.fails`: the parts of a table's schema that a row's values
  must satisfy, each judged by itself. A part holds, breaks or gives no answer,
  and a row fails where one doesn't hold (§9.3).
* `fires`: the rules other than the unique ones: foreign keys, the schema, and
  deleted circles (§8.4, §9.1, §9.3, §15.9).
* `fires_monotone`: each keeps firing when more rows are removed.
* `removal`: §8.4's three steps, run executably; `removal_stratified` shows
  it is one of the orders `Stratified` allows, so by `any_order_removal`
  every order of applying the rules gives it.
* `view`: what the app sees: rows shown, rows removed, and the rules
  recorded for each removed row.
* `removed_has_rule`: every removed row has a rule recorded.
* `device_converges`: two devices that applied the same writes in causal
  orders hold the same merged state, the same view, and the same loss records
  for displaced cells and removed rows.
* `unique_with_others`: run as one more rule among the others, the unique
  rule can end two ways from one state; the reason it is judged once.
-/

namespace CovenMerge

/-- What SQLite answers as coven evaluates one part of a table's schema on a
row's merged values: a CHECK, a generated column, or an index's terms and
condition. -/
inductive Answer where
  /-- SQLite takes the row. -/
  | holds
  /-- A CHECK is false, a generated NOT NULL column is NULL, or a generated
  column of a STRICT table has another type. -/
  | breaks
  /-- The part fails with an SQL error, such as `json_extract` of text that
  isn't JSON, or a value an app function refuses: it has no answer. -/
  | raises
  deriving DecidableEq, Repr

/-- The parts of the synced schema that a row's values must satisfy, by the
row's table and key.
* `checks`: the CHECKs, which `PRAGMA ignore_check_constraints` skips;
* `computed`: the generated columns and the indexes, which SQLite evaluates as
  it stores any row. -/
structure RowSchema (Key Val : Type) where
  checks : List (Key → Val → Answer)
  computed : List (Key → Val → Answer)

namespace RowSchema
variable {Key Val : Type} (S : RowSchema Key Val)

/-- Every CHECK holds. -/
def passes (k : Key) (v : Val) : Bool := S.checks.all fun part => decide (part k v = .holds)

/-- SQLite stores the values: every generated column and index holds. -/
def stores (k : Key) (v : Val) : Bool := S.computed.all fun part => decide (part k v = .holds)

/-- The row fails: some part breaks or gives no answer. -/
def fails (k : Key) (v : Val) : Bool := !(S.stores k v && S.passes k v)

/-- **A row that doesn't fail is one SQLite stores, whose CHECKs pass.** -/
theorem not_fails {k : Key} {v : Val} (h : S.fails k v = false) :
    S.stores k v = true ∧ S.passes k v = true := by
  simpa [fails] using h

end RowSchema

/-- One reference, as the merged state has it.
* `parent`: the row it points at;
* `stale`: the parent's generation it carries was deleted since (§9.1).

A reference under set null whose parent's generation was deleted holds null
in the merged state, so it is no reference here. Where the row would fail its
schema with null there, the reference stays here, stale, and the row is taken
out as under restrict (§9.1). -/
structure Ref (Row : Type) where
  parent : Row
  stale : Bool

/-- A unique constraint's ordered column/expression terms and partial predicate. -/
structure UniqueConstraint where
  terms : List String
  predicate : Option String
  deriving DecidableEq, Repr

/-- One claim: the constraint, the value claimed, the claim's order rank, and
whether it is a key present in two audiences (§9.2, §15.4). -/
structure Claim (K : Type) where
  con : UniqueConstraint
  key : K
  /-- Unique claims use slot/write order; other-audience claims use the order of
  the generation's first write, then the circle id (§15.4), never a clock. -/
  ts : Nat
  other : Bool

/-- What the removal rules read, computed from the merged state and the applied
sequence.
* `rows`: the synced rows the device has;
* `present`: the row's generation is odd;
* `refs`: its references;
* `schemaFails`: its merged values fail its table's schema (`RowSchema.fails`,
  §9.3);
* `inDeletedCircle`: its audience is a circle the applied sequence has deleted
  (§15.9);
* `claims`: its claims (§9.2, §15.4);
* `rank`: its primary key's order, which breaks ties between claims. -/
structure RemovalInputs (Row K Deletion : Type) where
  rows : List Row
  present : Row → Bool
  refs : Row → List (Ref Row)
  schemaFails : Row → Bool
  inDeletedCircle : Row → Deletion
  claims : Row → List (Claim K)
  rank : Row → Nat

/-- Boolean deletion inputs used by the Rust differential runner. Entry-aware inputs use `RemovalInputs`
with `Option Nat` (§15.9). -/
abbrev Inputs (Row K : Type) := RemovalInputs Row K Bool

section
variable {Row K : Type} [DecidableEq Row] [DecidableEq K] (I : Inputs Row K)

/-- Foreign keys: a reference whose parent's generation was deleted since,
or whose parent is absent or taken out (§8.4, §9.1). -/
def fkFires (D : Row → Bool) (x : Row) : Bool :=
  (I.refs x).any (fun r => r.stale || D r.parent)

/-- Every rule but the unique ones. -/
def fires (D : Row → Bool) (x : Row) : Bool :=
  I.schemaFails x || fkFires I D x || I.inDeletedCircle x

/-- Row `y`'s claim of kind `other` comes before row `x`'s: same constraint,
same value, earlier rank, or equal ranks and smaller key. -/
def rivalOf (other : Bool) (y x : Row) : Bool :=
  decide (y ≠ x) && (I.claims x).any (fun c => decide (c.other = other) && (I.claims y).any (fun c' =>
    decide (c'.other = other) && decide (c'.con = c.con) && decide (c'.key = c.key) &&
      (decide (c'.ts < c.ts) || (decide (c'.ts = c.ts) && decide (I.rank y < I.rank x)))))

/-- Row `y`'s claim comes before row `x`'s, of either kind. -/
def rivalBefore (y x : Row) : Bool := rivalOf I false y x || rivalOf I true y x

/-- Rows absent by their own generation. In `D`, absent and removed rows
alike are "out". -/
def start : Row → Bool := fun x => !I.present x

/-- §8.4's step 1: the other rules until none fires. -/
def pass1 : Row → Bool := close I.rows (fires I) (start I)

/-- §8.4's steps 2 and 3: unique values and keys in two audiences judged among
`pass1`'s survivors, then the other rules again. The result: every absent or
removed row. -/
def removal : Row → Bool := close I.rows (fires I) (uniqueLosers I.rows (rivalBefore I) (pass1 I))

/-- **Every rule but the unique ones keeps firing when more rows are
removed.** -/
theorem fires_monotone : MonotoneRules (FiresP (fires I)) := by
  intro D D' x h hf
  unfold FiresP fires at *
  simp only [Bool.or_eq_true] at hf ⊢
  rcases hf with (h1 | h1) | h1
  · exact Or.inl (Or.inl h1)
  · refine Or.inl (Or.inr ?_)
    unfold fkFires at *
    simp only [List.any_eq_true, Bool.or_eq_true] at h1 ⊢
    obtain ⟨r, hr, hg⟩ := h1
    exact ⟨r, hr, hg.elim Or.inl (fun hd => Or.inr (h _ hd))⟩
  · exact Or.inr h1

theorem removal_stratified :
    Stratified I.rows (FiresP (fires I)) (rivalBefore I) (start I) (removal I) :=
  ⟨pass1 I, close_star _ _ _, close_normal _ _ _, close_star _ _ _, close_normal _ _ _⟩

/-- **Any order of applying the rules gives `removal`.** -/
theorem any_order_removal {D : Row → Bool}
    (h : Stratified I.rows (FiresP (fires I)) (rivalBefore I) (start I) D) : D = removal I :=
  stratified_unique (fires_monotone I) h (removal_stratified I)

/-- A rule a removed row's `_coven_lost` row names (§8.4, Appendix B.3, format.md D7.2). -/
inductive Rule where
  | foreignKey
  | schema
  | deletedCircle
  | deletedCircleEntry (entry : Nat)
  | otherAudience
  | unique
  deriving DecidableEq, Repr

/-- Lost in step 2 to a claim of kind `other`. -/
def lostIn2 (other : Bool) (x : Row) : Bool :=
  !pass1 I x && I.rows.any (fun y => rivalOf I other y x && !pass1 I y)

/-- The rules for a removed row: every rule that holds for it once the rules
have run, and a unique rule from the step that judged it. -/
def rulesOf (x : Row) : List Rule :=
  let D := removal I
  (if fkFires I D x then [Rule.foreignKey] else []) ++
  (if I.schemaFails x then [Rule.schema] else []) ++
  (if I.inDeletedCircle x then [Rule.deletedCircle] else []) ++
  (if lostIn2 I true x then [Rule.otherAudience] else []) ++
  (if lostIn2 I false x then [Rule.unique] else [])

/-- What the app sees.
* `shown`: in the app's table;
* `removed`: present in the merged state, taken out by a rule;
* `rules`: the rules recorded for a removed row. -/
structure View (Row : Type) where
  shown : Row → Bool
  removed : Row → Bool
  rules : Row → List Rule

def view : View Row where
  shown x := I.present x && !removal I x
  removed x := I.present x && removal I x
  rules x := if I.present x && removal I x then rulesOf I x else []

/-- **Every removed row has a rule recorded.** -/
theorem removed_has_rule {x : Row} (h : (view I).removed x = true) : (view I).rules x ≠ [] := by
  simp only [view] at h ⊢
  rw [ite_pos'' h]
  simp only [Bool.and_eq_true] at h
  obtain ⟨hp, hx⟩ := h
  have h0 : start I x = false := by simp [start, hp]
  by_cases hu : uniqueLosers I.rows (rivalBefore I) (pass1 I) x = true
  · by_cases h1 : pass1 I x = true
    · have hf := star_fires (fires_monotone I) (close_star I.rows (fires I) (start I)) x h1 h0
      have hf' : fires I (removal I) x = true :=
        fires_monotone I _ _ x (fun y hy => star_grow (close_star _ _ _) y
          (by
            show uniqueLosers I.rows (rivalBefore I) (pass1 I) y = true
            simp only [uniqueLosers, Bool.or_eq_true]
            exact Or.inl hy)) hf
      unfold rulesOf
      unfold fires at hf'
      simp only [Bool.or_eq_true] at hf'
      rcases hf' with (a | a) | a <;> simp [a]
    · have hr : (I.rows.any fun y => rivalBefore I y x && !pass1 I y) = true := by
        simpa [uniqueLosers, h1] using hu
      have h1' : pass1 I x = false := by simpa using h1
      simp only [List.any_eq_true, Bool.and_eq_true, Bool.not_eq_true', rivalBefore,
        Bool.or_eq_true] at hr
      obtain ⟨y, hy, hk | hk, hpy⟩ := hr
      · have : lostIn2 I false x = true := by
          simp only [lostIn2, h1', Bool.not_false, Bool.true_and, List.any_eq_true,
            Bool.and_eq_true, Bool.not_eq_true']
          exact ⟨y, hy, hk, hpy⟩
        unfold rulesOf
        simp [this]
      · have : lostIn2 I true x = true := by
          simp only [lostIn2, h1', Bool.not_false, Bool.true_and, List.any_eq_true,
            Bool.and_eq_true, Bool.not_eq_true']
          exact ⟨y, hy, hk, hpy⟩
        unfold rulesOf
        simp [this]
  · have hf0 := star_fires (fires_monotone I) (close_star I.rows (fires I) _) x hx
      (by simpa using hu)
    have hf : fires I (removal I) x = true := hf0
    unfold rulesOf
    simp only [fires, Bool.or_eq_true] at hf
    rcases hf with (a | a) | a <;> simp [a]

end

/-! ## End to end -/

/-- Loss causes (Appendix B.3, §18.6). The schema cause identifies the migration or
excluded write as well as the breaking version (format D7). -/
inductive LossCause (W : Type) where
  | write (setter : W)
  | rules (reasons : List Rule)
  | schemaChange (version : Nat) (write : W)
  | dependency (write : W) (sources : List W)
  deriving DecidableEq, Repr

/-- One loss record. Values are identified with their setters, as in `St`:
a cell names its column; a whole row has no column. -/
structure LossRecord (W Row Col : Type) (Reason : Type := LossCause W) where
  row : Row
  generation : Nat
  column : Option Col
  values : Col → Option W
  cause : Reason

/-- A device's merged state, view and common records for active losses. -/
structure Device (W Row Col : Type) where
  merged : St W Row Col
  view : View Row
  losses : Row → Option (Col × W) → Option (LossRecord W Row Col)

section
variable {W Row Col K : Type} [DecidableEq W] [DecidableEq Row] [DecidableEq Col] [DecidableEq K]

/-- Project a lost cell or removed row into the same record shape. -/
def lossRecord (st : St W Row Col) (v : View Row) (r : Row) :
    Option (Col × W) → Option (LossRecord W Row Col)
  | some (c, w) => (st.lost r c w).map fun (g, x) =>
      ⟨r, g, some c, (fun col => if col = c then some w else none), .write x⟩
  | none => if v.removed r then some ⟨r, st.gen r, none, st.cell r, .rules (v.rules r)⟩ else none

/-- The device a list of writes, applied in order, gives, with the removal
rules reading `inputs` of the merged state. -/
def device (M : Writes W Row Col) (inputs : St W Row Col → Inputs Row K) (L : List W) :
    Device W Row Col :=
  let st := L.foldl (step M) St.init
  let v := view (inputs st)
  { merged := st, view := v, losses := lossRecord st v }

/-- **Convergence, end to end.** Two devices that applied the same writes,
each in an order that respects causality, hold the same merged state, show
the same rows, remove the same rows, and hold the same `_coven_lost` rows,
lost values and removed rows alike. -/
theorem device_converges {M : Writes W Row Col} (hV : Valid M)
    (inputs : St W Row Col → Inputs Row K) {L₁ L₂ : List W}
    (h₁ : CausalOrder M L₁) (h₂ : CausalOrder M L₂) (hset : ∀ x, x ∈ L₁ ↔ x ∈ L₂) :
    device M inputs L₁ = device M inputs L₂ := by
  unfold device
  rw [merge_converges hV h₁ h₂ hset]

/-- And whatever order each device applies the rules in, it removes the same
rows. -/
theorem rule_order_converges {M : Writes W Row Col} (hV : Valid M)
    (inputs : St W Row Col → Inputs Row K) {L₁ L₂ : List W}
    (h₁ : CausalOrder M L₁) (h₂ : CausalOrder M L₂) (hset : ∀ x, x ∈ L₁ ↔ x ∈ L₂)
    {D₁ D₂ : Row → Bool}
    (hD₁ : let I := inputs (L₁.foldl (step M) St.init)
      Stratified I.rows (FiresP (fires I)) (rivalBefore I) (start I) D₁)
    (hD₂ : let I := inputs (L₂.foldl (step M) St.init)
      Stratified I.rows (FiresP (fires I)) (rivalBefore I) (start I) D₂) : D₁ = D₂ := by
  simp only at hD₁ hD₂
  rw [any_order_removal _ hD₁, any_order_removal _ hD₂, merge_converges hV h₁ h₂ hset]

end

/-! ## Why the unique rule is judged once

Folder 0 is deleted. Note 1 is in it, through a cascade key; note 2 is not.
Both claim one title, note 1's claim first. Run as one more rule among the
others, the unique rule can end two ways. -/

namespace UniqueOnce

def I : Inputs Nat Nat where
  rows := [0, 1, 2]
  present x := x != 0
  refs x := if x = 1 then [⟨0, false⟩] else []
  schemaFails _ := false
  inDeletedCircle _ := false
  claims x := if x = 1 then [⟨⟨["title"], none⟩, 7, 10, false⟩] else if x = 2 then [⟨⟨["title"], none⟩, 7, 11, false⟩] else []
  rank x := x

/-- The unique rule as one more rule: a row is removed while a present row
claims its value first. -/
def withUnique (D : Nat → Bool) (x : Nat) : Bool :=
  fires I D x || I.rows.any (fun y => rivalBefore I y x && !D y)

theorem end1_normal : Normal (KillStep I.rows (FiresP withUnique)) (kill (start I) 1) := by
  rintro ⟨D', x, hx, hDx, hf, _⟩
  simp only [I, List.mem_cons, List.mem_nil_iff, or_false] at hx
  rcases hx with rfl | rfl | rfl <;> revert hDx hf <;> decide

theorem end2_normal :
    Normal (KillStep I.rows (FiresP withUnique)) (kill (kill (start I) 2) 1) := by
  rintro ⟨D', x, hx, hDx, hf, _⟩
  simp only [I, List.mem_cons, List.mem_nil_iff, or_false] at hx
  rcases hx with rfl | rfl | rfl <;> revert hDx hf <;> decide

/-- Cascade first keeps note 2; unique first removes note 2, then cascade
removes note 1. Both end states are final, and they differ. -/
theorem unique_with_others :
    Star (KillStep I.rows (FiresP withUnique)) (start I) (kill (start I) 1) ∧
    Star (KillStep I.rows (FiresP withUnique)) (start I) (kill (kill (start I) 2) 1) ∧
    Normal (KillStep I.rows (FiresP withUnique)) (kill (start I) 1) ∧
    Normal (KillStep I.rows (FiresP withUnique)) (kill (kill (start I) 2) 1) ∧
    kill (start I) 1 ≠ kill (kill (start I) 2) 1 := by
  refine ⟨Star.single ⟨1, by decide, by decide, by decide, rfl⟩,
    Star.head ⟨2, by decide, by decide, by decide, rfl⟩
      (Star.single ⟨1, by decide, by decide, by decide, rfl⟩),
    end1_normal, end2_normal, fun h => ?_⟩
  have := congrFun h 2
  revert this
  decide

/-- §8.4's three steps: step 1 removes note 1 in the deleted folder, so note 2
keeps the title. -/
theorem judged_once : (view I).shown 2 = true ∧ (view I).removed 1 = true := by decide

end UniqueOnce

end CovenMerge
