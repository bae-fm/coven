import CovenSequence.CopyOrder
import CovenSequence.JoinScan

/-!
# What the copies of the floor's key say of a member (§13.1, §16.4)

A restore or an unlock holds no store key while it scans for one. Each copy's
routing still names its key, its member and the pair it is sealed to, in the
clear. The call meets the copies of the floor's key that the
floor captured through its writer's applied slot `capturedAt`, and those in the
kept slots from `first` on that its scan reads, through `last` (`Named`).

In a history that follows §12.1's order through the slot the scan ends at, a
member in the store there has a copy of the floor's key, sealed to the current
pair, among them (`active_member_named`). So a member whom the history the
installation applied has, and whom no such copy names, was removed
(`unnamed_member_left`), and a pair that none is sealed to is not its member's
current one (`pair_without_floor_key_left`).

Each condition is needed: a copy of an older key still names a removed member
(`older_copy_names_removed_member`), a person not yet admitted has no copy
either (`unapplied_member_unnamed`), and a scan that stops short of the end, or
does not read the floor again, meets no copy for a member who is in the store
(`short_scan_misses_member`).

Signatures, box opening and the reader's history are outside this model, as in
`CopyOrder`.
-/
namespace CovenSequence.FloorCopies
open Keys CopyOrder

variable {Aud Mem : Type} [DecidableEq Aud] [DecidableEq Mem]

/-- Whether slot `t` carries a copy of `key` that names `m`, with whichever
pair. -/
def names (store : Aud) (seq : Nat → CopyOrder.Slot Aud Mem) (key : Key Aud) (m : Mem)
    (t : Nat) : Bool :=
  (carriedAt store seq t).any fun r => decide (r.key = key ∧ r.member = m)

/-- A copy of `key` names `m` among those a call meets: the floor's, captured
through `capturedAt`, and the kept slots' from `first` through `last`. -/
def Named (store : Aud) (seq : Nat → CopyOrder.Slot Aud Mem) (key : Key Aud) (m : Mem)
    (first capturedAt last : Nat) : Prop :=
  JoinScan.capture (names store seq key m) capturedAt ≠ [] ∨
    ∃ t, first ≤ t ∧ t ≤ last ∧ names store seq key m t = true

theorem names_of_copy {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem} {key : Key Aud} {m : Mem}
    {c t : Nat} (copy : (⟨key, m, c⟩ : Route Aud Mem) ∈ carriedAt store seq t) :
    names store seq key m t = true := by
  simp only [names, List.any_eq_true]
  exact ⟨_, copy, by simp⟩

/-- A copy of the floor's key sealed to the current pair of each member in the
store at `n` is in some slot through `n`, where `key` was introduced by
`capturedAt`. -/
theorem current_pair_has_copy {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem} {n capturedAt : Nat}
    (hf : Follows store seq n) {key : Key Aud} (audience : key.audience = store)
    (known : introduced (keysAt store seq capturedAt) key = true) (within : capturedAt ≤ n)
    {m : Mem} {c : Nat} (member : (rosterAt store seq n).current store m = some c) :
    ∃ t, 0 < t ∧ t ≤ n ∧ (⟨key, m, c⟩ : Route Aud Mem) ∈ carriedAt store seq t := by
  have positive : 0 < capturedAt := by
    cases capturedAt with
    | zero => simp [keysAt, introduced] at known
    | succ => omega
  have done := audience_complete hf store (store_inside hf) n (by omega) (Nat.le_refl n)
  have later := introduced_mono within known
  simp only [introduced, List.any_eq_true, decide_eq_true_eq] at later
  obtain ⟨i, hi, hk⟩ := later
  have sent := done i hi (by rw [hk]; exact audience) m c member
  rw [hk] at sent
  exact (copy_carried store seq _ n).mp sent

/-- **A member in the store is named among the copies a call meets** (§13.1).
The floor is sealed with `key`, a store key introduced by `capturedAt`, and
keeps no slot later than the one after it (`first ≤ capturedAt + 1`, §16.4).
The scan reads through `n`, the end of the history. -/
theorem active_member_named {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem}
    {n first capturedAt : Nat} (hf : Follows store seq n) {key : Key Aud}
    (audience : key.audience = store)
    (known : introduced (keysAt store seq capturedAt) key = true) (within : capturedAt ≤ n)
    (covered : first ≤ capturedAt + 1) {m : Mem} {c : Nat}
    (member : (rosterAt store seq n).current store m = some c) :
    Named store seq key m first capturedAt n ∧
      ∃ t, 0 < t ∧ (t ≤ capturedAt ∨ first ≤ t ∧ t ≤ n) ∧
        (⟨key, m, c⟩ : Route Aud Mem) ∈ carriedAt store seq t := by
  obtain ⟨t, positive, below, copy⟩ := current_pair_has_copy hf audience known within member
  have met : t ≤ capturedAt ∨ first ≤ t ∧ t ≤ n := by
    by_cases floor : t ≤ capturedAt
    · exact .inl floor
    · exact .inr ⟨by omega, below⟩
  refine ⟨?_, t, positive, met, copy⟩
  have named := names_of_copy copy
  rcases met with floor | kept
  · exact .inl (List.ne_nil_of_mem ((JoinScan.captured_iff _ _ _).mpr ⟨positive, floor, named⟩))
  · exact .inr ⟨t, kept.1, kept.2, named⟩

/-- A slot that followed the rules takes a member out of the store only by
removing them. -/
theorem store_seat_left {store : Aud} {h : History Aud Mem} {r : Roster Aud Mem}
    {x : CopyOrder.Slot Aud Mem} {m : Mem} {c : Nat} (yes : legal store h r x = true)
    (had : r.current store m = some c) (gone : (r.after store x).current store m = none) :
    ∃ author outer, x = .entry author outer (.removeMember m) := by
  cases x with
  | copy => simp [Roster.after, had] at gone
  | writes => simp [Roster.after, had] at gone
  | entry author outer change =>
    have allow := (legal_entry yes).1
    simp only [Roster.after] at gone
    cases change with
    | create => simp [allowed] at allow
    | admit target admin pair key hash =>
      simp only [Roster.apply, seat_current] at gone
      split at gone
      · cases gone
      split at gone
      · cases gone
      · rw [had] at gone; cases gone
    | removeMember target =>
      simp only [Roster.apply] at gone
      split at gone
      · rename_i same
        exact ⟨author, outer, by rw [same]⟩
      · rw [had] at gone; cases gone
    | replaceKeys target pair =>
      simp only [Roster.apply] at gone
      split at gone <;> simp [had] at gone
    | recover target pair key hash =>
      simp only [Roster.apply, seat_current] at gone
      split at gone
      · cases gone
      split at gone
      · simp [Roster.alone, had] at gone
      · rw [had] at gone; cases gone
    | createCircle key hash =>
      simp only [allowed, Bool.and_eq_true, decide_eq_true_eq] at allow
      have other : store ≠ key.audience := fun same => allow.1.1.2 same.symm
      simp [Roster.apply, seat_current, other, had] at gone
    | addToCircle circle target =>
      simp only [allowed, Bool.and_eq_true, decide_eq_true_eq] at allow
      have other : store ≠ circle := fun same => allow.1.1 same.symm
      simp [Roster.apply, seat_current, other, had] at gone
    | leaveCircle circle target key hash =>
      simp only [allowed, Bool.and_eq_true, decide_eq_true_eq] at allow
      have other : store ≠ circle := fun same => allow.1.1.1 same.symm
      simp [Roster.apply, seat_current, other, had] at gone
    | rotate key hash => simp [Roster.apply, had] at gone

/-- A member in the store at slot `applied` and not at `n` was removed by a
slot between them. -/
theorem removed_between {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem} {n applied : Nat}
    (hf : Follows store seq n) (within : applied ≤ n) {m : Mem} {c : Nat}
    (had : (rosterAt store seq applied).current store m = some c)
    (gone : (rosterAt store seq n).current store m = none) :
    ∃ t author outer, applied < t ∧ t ≤ n ∧ seq t = .entry author outer (.removeMember m) := by
  have positive : 0 < applied := by
    cases applied with
    | zero => simp [rosterAt] at had
    | succ => omega
  have walk : ∀ d, applied + d ≤ n →
      (rosterAt store seq (applied + d)).current store m = none →
      ∃ t author outer, applied < t ∧ t ≤ applied + d ∧
        seq t = .entry author outer (.removeMember m) := by
    intro d
    induction d with
    | zero => intro _ none; rw [Nat.add_zero, had] at none; cases none
    | succ d ih =>
      intro bound none
      cases here : (rosterAt store seq (applied + d)).current store m with
      | none =>
        obtain ⟨t, author, outer, above, below, at_⟩ := ih (by omega) here
        exact ⟨t, author, outer, above, by omega, at_⟩
      | some pair =>
        have yes := hf.2 (applied + d + 1) (by omega) (by omega)
        simp only [Nat.add_sub_cancel] at yes
        obtain ⟨author, outer, removal⟩ := store_seat_left yes here
          (by rw [← Nat.add_assoc, rosterAt] at none; exact none)
        exact ⟨applied + d + 1, author, outer, by omega, by omega, removal⟩
  obtain ⟨d, sum⟩ := Nat.exists_eq_add_of_le within
  subst sum
  exact walk d (Nat.le_refl _) gone

/-- **A member the applied history has, whom no copy of the floor's key that a
call meets names, was removed** (§13.1): they are not in the store at the end
the scan reads, and a slot above the applied ones removed them. -/
theorem unnamed_member_left {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem}
    {n first capturedAt applied : Nat} (hf : Follows store seq n) {key : Key Aud}
    (audience : key.audience = store)
    (known : introduced (keysAt store seq capturedAt) key = true) (within : capturedAt ≤ n)
    (covered : first ≤ capturedAt + 1) (read : applied ≤ n) {m : Mem} {c : Nat}
    (had : (rosterAt store seq applied).current store m = some c)
    (unnamed : ¬Named store seq key m first capturedAt n) :
    (rosterAt store seq n).current store m = none ∧
      ∃ t author outer, applied < t ∧ t ≤ n ∧ seq t = .entry author outer (.removeMember m) := by
  have gone : (rosterAt store seq n).current store m = none := by
    cases here : (rosterAt store seq n).current store m with
    | none => rfl
    | some pair =>
      exact absurd (active_member_named hf audience known within covered here).1 unnamed
  exact ⟨gone, removed_between hf read had gone⟩

/-- **A pair that no copy of the floor's key is sealed to is not its member's
current pair** (§13.1). So where a copy of that key names the member with
another pair, the call's pair is replaced, or the member left after they
replaced it. -/
theorem pair_without_floor_key_left {store : Aud} {seq : Nat → CopyOrder.Slot Aud Mem}
    {n first capturedAt : Nat} (hf : Follows store seq n) {key : Key Aud}
    (audience : key.audience = store)
    (known : introduced (keysAt store seq capturedAt) key = true) (within : capturedAt ≤ n)
    (covered : first ≤ capturedAt + 1) {m : Mem} {c : Nat}
    (without : ∀ t, t ≤ capturedAt ∨ first ≤ t ∧ t ≤ n →
      (⟨key, m, c⟩ : Route Aud Mem) ∉ carriedAt store seq t) :
    (rosterAt store seq n).current store m ≠ some c := by
  intro member
  obtain ⟨_, t, _, met, copy⟩ := active_member_named hf audience known within covered member
  exact without t met copy

/-! ## Each condition is needed -/

/-- The store's audience. -/
def household : Nat := 0

def ana : Nat := 1
def ben : Nat := 2

def firstKey : Key Nat := ⟨household, 1⟩
def nextKey : Key Nat := ⟨household, 2⟩
def benCircleKey : Key Nat := ⟨2, 3⟩

/-- Ana admits Ben, removes him, and rotates the store key, which seals the
floor. -/
def removal : Nat → CopyOrder.Slot Nat Nat
  | 1 => .entry ana firstKey (.create firstKey 100 10 [])
  | 2 => .entry ana firstKey (.admit ben false 20 benCircleKey 300)
  | 3 => .entry ana firstKey (.removeMember ben)
  | 4 => .copy ana firstKey ⟨nextKey, ana, 10⟩
  | 5 => .entry ana nextKey (.rotate nextKey 101)
  | _ => .writes nextKey []

theorem removal_follows : Follows household removal 5 := by
  refine ⟨⟨ana, firstKey, 100, 10, [], rfl, rfl⟩, ?_⟩
  have all : ∀ k, k < 6 → 2 ≤ k → legal household (keysAt household removal (k - 1))
      (rosterAt household removal (k - 1)) (removal k) = true := by decide +kernel
  exact fun k two below => all k (by omega) two

/-- **A copy of an older key names a removed member.** The floor keeps every
slot, so Ben's admission still carries his copy of the first key: a scan that
asks for some store key learns nothing of the removal. No copy of the floor's
key names him. -/
theorem older_copy_names_removed_member :
    Follows household removal 5 ∧ (rosterAt household removal 5).current household ben = none ∧
      Named household removal firstKey ben 1 5 5 ∧
      ¬Named household removal nextKey ben 1 5 5 := by
  refine ⟨removal_follows, by decide +kernel, .inr ⟨2, by omega, by omega, by decide +kernel⟩, ?_⟩
  have none : ∀ t, t < 6 → names household removal nextKey ben t = false := by decide +kernel
  have floor : JoinScan.capture (names household removal nextKey ben) 5 = [] := by
    decide +kernel
  rintro (some_ | ⟨t, _, below, named⟩)
  · exact some_ floor
  · rw [none t (by omega)] at named
    cases named

/-- The store key rotates, and Ana admits Ben. -/
def admission : Nat → CopyOrder.Slot Nat Nat
  | 1 => .entry ana firstKey (.create firstKey 100 10 [])
  | 2 => .copy ana firstKey ⟨nextKey, ana, 10⟩
  | 3 => .entry ana nextKey (.rotate nextKey 101)
  | 4 => .entry ana nextKey (.admit ben false 20 benCircleKey 300)
  | _ => .writes nextKey []

theorem admission_follows : Follows household admission 4 := by
  refine ⟨⟨ana, firstKey, 100, 10, [], rfl, rfl⟩, ?_⟩
  have all : ∀ k, k < 5 → 2 ≤ k → legal household (keysAt household admission (k - 1))
      (rosterAt household admission (k - 1)) (admission k) = true := by decide +kernel
  exact fun k two below => all k (by omega) two

/-- **A person not yet admitted has no copy either.** At slot 3 no copy of the
floor's key names Ben, and his admission follows: the applied history must name
a member before a missing copy says they were removed. -/
theorem unapplied_member_unnamed :
    Follows household admission 4 ∧ ¬Named household admission nextKey ben 1 3 3 ∧
      (rosterAt household admission 3).current household ben = none ∧
      (rosterAt household admission 4).current household ben = some 20 := by
  refine ⟨admission_follows, ?_, by decide +kernel, by decide +kernel⟩
  have none : ∀ t, t < 4 → names household admission nextKey ben t = false := by decide +kernel
  have floor : JoinScan.capture (names household admission nextKey ben) 3 = [] := by
    decide +kernel
  rintro (some_ | ⟨t, _, below, named⟩)
  · exact some_ floor
  · rw [none t (by omega)] at named
    cases named

/-- Ana admits Ben after the floor her device wrote at slot 2. -/
def later : Nat → CopyOrder.Slot Nat Nat
  | 1 => .entry ana firstKey (.create firstKey 100 10 [])
  | 2 => .copy ana firstKey ⟨firstKey, ana, 10⟩
  | 3 => .entry ana firstKey (.admit ben false 20 benCircleKey 300)
  | _ => .writes firstKey []

theorem later_follows : Follows household later 3 := by
  refine ⟨⟨ana, firstKey, 100, 10, [], rfl, rfl⟩, ?_⟩
  have all : ∀ k, k < 4 → 2 ≤ k → legal household (keysAt household later (k - 1))
      (rosterAt household later (k - 1)) (later k) = true := by decide +kernel
  exact fun k two below => all k (by omega) two

/-- **A scan cut short misses a member who is in the store.** Ben's admission
is at slot 3, above the floor captured through slot 2. A scan that stops at
slot 2 meets no copy for him. Retention then moves `first` to 4 and the floor
it writes, captured through slot 3, carries his copy: a scan that keeps the
floor it read before and goes on from the new `first` meets none. -/
theorem short_scan_misses_member :
    Follows household later 3 ∧ (rosterAt household later 3).current household ben = some 20 ∧
      ¬Named household later firstKey ben 1 2 2 ∧
      ¬Named household later firstKey ben 4 2 3 ∧
      Named household later firstKey ben 4 3 3 := by
  have none : ∀ t, t < 3 → names household later firstKey ben t = false := by decide +kernel
  have floor : JoinScan.capture (names household later firstKey ben) 2 = [] := by
    decide +kernel
  refine ⟨later_follows, by decide +kernel, ?_, ?_, ?_⟩
  · rintro (some_ | ⟨t, _, below, named⟩)
    · exact some_ floor
    · rw [none t (by omega)] at named
      cases named
  · rintro (some_ | ⟨t, above, below, _⟩)
    · exact some_ floor
    · omega
  · exact .inl (by decide +kernel)

end CovenSequence.FloorCopies
