import CovenSequence.SnapshotNames

/-!
# Which snapshots still name an app's file

An approved storage design that coven doesn't implement yet.

A file of a snapshot that is older than a deletion can still have a name that no
load gives, since a later file of the same snapshot has the row without it. So a
device that decides whether to delete a stored app file takes some
announcements as naming none of its candidates, without reading their files
(`covered_drops`).

The device's own state lost the name at a slot `since`. That speaks of the shared
state only where the two are one. They differ while the audience waits: for this
device's own raise, or for a reload or a rebuild. Each such wait ends with a
load, and a load makes every candidate count from the slot it loads through
(`Lost.joined`).
-/

namespace CovenSequence.SnapshotAppFiles

open Announcements SnapshotNames

/-- What a device knows of a name that it has lost. `own s` says that its own
state named the file once it had applied `s`, and `shared s` that the shared state
did. `waits s` says that the audience waited then. -/
structure Lost (own shared waits : Nat → Prop) (since through : Nat) : Prop where
  gone : ∀ s, since ≤ s → s ≤ through → ¬ own s
  same : ∀ s, ¬ waits s → (own s ↔ shared s)
  /-- A wait ends with a load, at or before `since`. -/
  joined : ∀ s, s < through → waits s → ¬ waits (s + 1) → s + 1 ≤ since
  now : ¬ waits through

/-- Since the name was lost, the audience waited for nothing. -/
theorem settled {own shared waits : Nat → Prop} {since through : Nat}
    (lost : Lost own shared waits since through) {s : Nat} (ge : since ≤ s) (le : s ≤ through) :
    ¬ waits s := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le le
  induction d generalizing s with
  | zero => exact lost.now
  | succ d ih =>
    intro wait
    have next : ¬ waits (s + 1) := by
      have : s + (d + 1) = s + 1 + d := by omega
      rw [this] at lost
      exact ih (by omega) lost (by omega)
    have := lost.joined s (by omega) wait next
    omega

theorem shared_lacks {own shared waits : Nat → Prop} {since through : Nat}
    (lost : Lost own shared waits since through) {s : Nat} (ge : since ≤ s) (le : s ≤ through) :
    ¬ shared s :=
  fun has => lost.gone s ge le ((lost.same s (settled lost ge le)).mpr has)

variable {Aud : Type} [DecidableEq Aud] {Key Rec : Type} {N : Naming Aud} {C : Checks Aud}
  {Same : Rec → Rec → Prop} {state : Aud → Nat → Nat → Key → Rec}
  {recs : FileName → Key → Option Rec} {names : Rec → Prop}

/-- **No load of the announcement gives a record with the lost name.** `n` is an
ordinary announcement that covers the slot where the device lost it, and the audience's last raise or
reset entry, and the audience waits for nothing on this device. `names x` says
that the record `x` has the name. -/
theorem covered_drops (refl : ∀ x, Same x x)
    (trans : ∀ {x y z}, Same x y → Same y z → Same x z)
    (alike : ∀ {x y}, Same x y → names x → names y) {h : History Aud}
    (all : AllComplete Same state recs N h) {n : Announcement Aud} (mem : n ∈ h.anns)
    (ordinary : n.purpose = .ordinary) (current : boundsAtMost h.bounds n.aud n.covers = true)
    {own waits : Nat → Prop} {since through : Nat}
    (lost : Lost own (fun s => ∃ k, names (state n.aud (epoch h.bounds n.aud s) s k)) waits
      since through)
    (covers : since ≤ n.covers) (read : n.covers ≤ through) {k : Key}
    {f : SnapshotFiles.File Key Rec} {x : Rec}
    (pick : SnapshotFiles.Furthest ((N.files n).map (stored recs)) k f x) : ¬ names x := by
  obtain ⟨sp, honest⟩ := (all n mem).2 ordinary current
  obtain ⟨top, cover⟩ := spans_iff.mp sp
  have honest' : ∀ f ∈ (N.files n).map (stored recs),
      SnapshotFiles.Honest Same (state n.aud (epoch h.bounds n.aud n.covers)) f := by
    intro f m
    obtain ⟨g, mg, rfl⟩ := List.mem_map.mp m
    exact honest g mg
  have spanned : SnapshotFiles.Covers ((N.files n).map (stored recs)) n.covers := by
    refine ⟨fun f m => ?_, fun s lt => ?_⟩
    · obtain ⟨g, mg, rfl⟩ := List.mem_map.mp m
      exact top g mg
    · obtain ⟨g, mg, x⟩ := cover s lt
      exact ⟨stored recs g, List.mem_map_of_mem mg, x⟩
  intro has
  exact shared_lacks lost covers read
    ⟨k, alike (SnapshotFiles.load_is_state refl trans honest' spanned pick) has⟩

/-- Ana's own state lost photo P at slot 30. A write that had read slot 28 lands
in slot 45 and makes a second record over P's bytes. -/
def ana (s : Nat) : Prop := s < 30
def everyone (s : Nat) : Prop := s < 30 ∨ 45 ≤ s

/-- **Counterexample: a device whose raise waits.** Ana migrated at slot 20, and her
state leaves the late write out. A snapshot that covers slot 50 is past the slot
where she lost the name, and it names P. Nothing but the wait itself tells her. -/
theorem waiting_raise_misses :
    (∀ s, 30 ≤ s → s ≤ 50 → ¬ ana s) ∧
      (∀ s, ¬ (20 ≤ s) → (ana s ↔ everyone s)) ∧
      (∀ s, s < 50 → 20 ≤ s → ¬ (20 ≤ s + 1) → s + 1 ≤ 30) ∧ everyone 50 := by
  refine ⟨fun s ge _ has => ?_, fun s no => ?_, fun s _ ge no => ?_, .inr (by decide)⟩
  · exact absurd has (by simp only [ana]; omega)
  · simp only [ana, everyone]; omega
  · omega

end CovenSequence.SnapshotAppFiles
