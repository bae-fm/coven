/-!
# A snapshot made of files

A file covers the slots after `after` through `through`, and has, for each key
whose record changed in them, the record at `through`. A snapshot is a set of
files that together cover each slot through its coverage. The files may overlap,
and any devices may have written them, in any order. A load takes each key's
record from the file that reaches furthest.

`state s` is the records after slot `s`, within one epoch: `state 0` is the
epoch's empty start. In an epoch that a raise or reset began, the state stays
empty through the slot before the coverage of the raise's snapshot.

`Same` says when two records of a key count as one. This model assumes that they
do when they differ only in entries that no later write can name.
-/

namespace CovenSequence.SnapshotFiles

variable {Key Rec : Type}

structure File (Key Rec : Type) where
  after : Nat
  through : Nat
  recs : Key → Option Rec

/-- What a device writes from its own tables when it has applied `through`. -/
structure Honest (Same : Rec → Rec → Prop) (state : Nat → Key → Rec) (f : File Key Rec) :
    Prop where
  has : ∀ k x, f.recs k = some x → Same x (state f.through k)
  leaves : ∀ k, f.recs k = none →
    ∀ s, f.after ≤ s → s < f.through → Same (state s k) (state (s + 1) k)

/-- The files cover each slot through `n`, and none reaches past it. -/
def Covers (fs : List (File Key Rec)) (n : Nat) : Prop :=
  (∀ f ∈ fs, f.through ≤ n) ∧ ∀ s, s < n → ∃ f ∈ fs, f.after ≤ s ∧ s < f.through

/-- `f` has `x` for `k`, and no file with a record of `k` reaches further. -/
def Furthest (fs : List (File Key Rec)) (k : Key) (f : File Key Rec) (x : Rec) : Prop :=
  f ∈ fs ∧ f.recs k = some x ∧ ∀ g ∈ fs, g.recs k ≠ none → g.through ≤ f.through

variable {Same : Rec → Rec → Prop} {state : Nat → Key → Rec}

/-- A key's record stays as it is after the last file that has the key. -/
theorem quiet_after (refl : ∀ x, Same x x)
    (trans : ∀ {x y z}, Same x y → Same y z → Same x z) {fs : List (File Key Rec)}
    (honest : ∀ f ∈ fs, Honest Same state f) {n : Nat} (covers : Covers fs n) (k : Key) (m : Nat)
    (above : ∀ g ∈ fs, g.recs k ≠ none → g.through ≤ m) :
    ∀ t, m ≤ t → t ≤ n → Same (state m k) (state t k) := by
  intro t
  induction t with
  | zero =>
    intro le _
    have : m = 0 := by omega
    subst this
    exact refl _
  | succ t ih =>
    intro le tn
    by_cases eq : m = t + 1
    · subst eq; exact refl _
    · obtain ⟨g, mem, ga, gb⟩ := covers.2 t (by omega)
      have absent : g.recs k = none := by
        cases h : g.recs k with
        | none => rfl
        | some _ => have := above g mem (by simp [h]); omega
      exact trans (ih (by omega) (by omega)) ((honest g mem).leaves k absent t ga gb)

/-- **A load gives each key its record at the snapshot's coverage**, for any set
of files that covers its slots. -/
theorem load_is_state (refl : ∀ x, Same x x)
    (trans : ∀ {x y z}, Same x y → Same y z → Same x z) {fs : List (File Key Rec)}
    (honest : ∀ f ∈ fs, Honest Same state f) {n : Nat} (covers : Covers fs n) {k : Key}
    {f : File Key Rec} {x : Rec} (pick : Furthest fs k f x) : Same x (state n k) :=
  trans ((honest f pick.1).has k x pick.2.1)
    (quiet_after refl trans honest covers k f.through pick.2.2 n (covers.1 f pick.1)
      (Nat.le_refl n))

/-- A key that no file has is as it was at the epoch's start. -/
theorem absent_is_start (refl : ∀ x, Same x x)
    (trans : ∀ {x y z}, Same x y → Same y z → Same x z) {fs : List (File Key Rec)}
    (honest : ∀ f ∈ fs, Honest Same state f) {n : Nat} (covers : Covers fs n) {k : Key}
    (absent : ∀ f ∈ fs, f.recs k = none) : Same (state 0 k) (state n k) :=
  quiet_after refl trans honest covers k 0 (fun g mem h => absurd (absent g mem) h) n
    (Nat.zero_le n) (Nat.le_refl n)

end CovenSequence.SnapshotFiles
