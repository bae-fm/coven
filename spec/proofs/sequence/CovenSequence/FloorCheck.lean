import CovenSequence.Membership
import CovenSequence.ReloadFloor

/-!
# Checking a floor from the history a device holds (§5.2, §16.4, §16.6)

A device that has applied the slots through `through` reads a floor another
device wrote. The floor names each audience's snapshot by the slot that
announced it, at or before its `at`; checking the floor needs the history
through `at` (`Settle.FloorAnnounced`).

While the floor's first kept slot is at most `through + 1`, the slots after
`through` through `at` are kept: the device reads them into a copy of its
history (`Settle.settle_reads_through_floor`). Once the floor's first kept slot
has passed `through + 1`, the slots after `through` below it may be deleted.
The device starts instead from the history in the floor's store snapshot, which
covers at least `first - 1`, and reads the kept slots after that coverage
through `at`. A settling claim whose slot the floor passed does this (§5.3), as
does a pass that reloads from the floor (§6.1), and so retention settling a lost
reply (§16.6).

`checkFrom` is the slot the history the floor is checked against starts from.
Every slot the check reads is kept (`check_reads_kept`), so in storage in good
order it is present, and an honest floor is accepted (`check_from_floor`).
Reading forward from `through` instead, past a first kept slot beyond
`through + 1`, needs a deleted slot (`history_needs_deleted_slot`).

`check` is the floor check as the JSON runner runs it, with a missing slot
reported where the check meets it; in storage in good order it accepts an
honest floor (`honest_floor_accepted`).

The checks above prove that a floor belongs to a history, not that the history
is the one the device applied. A device therefore also compares the history that
it read with its own, at each admin and key-copy slot through a bound that its
applied slot limits (`Continues`). A history that passes has the device's
membership there (`passing_history_keeps_membership`), and a removal that the
device applied stays (`passing_history_keeps_removals`). In storage in good
order an honest history passes (`honest_history_passes`). Without the
comparison a floor takes back a removal (`unchecked_floor_takes_back_removal`),
and so does a floor under a comparison that ends at its snapshot's coverage
(`coverage_comparison_takes_back_removal`). Signatures stay outside the model.
-/
namespace CovenSequence.FloorCheck

open Settle

/-- The slot through which the history a floor is checked against holds the
sequence before the kept slots are read: the device's own `through`, or, once
the floor's first kept slot has passed `through + 1`, the coverage `covers` of
the floor's store snapshot. -/
def checkFrom (through covers first : Nat) : Nat :=
  if through + 1 < first then covers else through

/-- **The slots a floor check reads are kept.** With the floor's store snapshot
covering at least `first - 1`, every slot after `checkFrom` is at or after the
floor's first kept slot. -/
theorem check_reads_kept {through covers first a : Nat} (hcov : first ≤ covers + 1)
    (after : checkFrom through covers first < a) : first ≤ a := by
  unfold checkFrom at after
  split at after <;> omega

section Store
variable {S : Sig} (R : Rules S)

/-- **A floor check needs no deleted slot and accepts an honest floor.** In
storage in good order, with `store` the audience whose floor snapshot the device
starts from, every slot the check reads, after `checkFrom` through the floor's
`at` (`reach`), is present and genuine, and the history the check holds names
every snapshot the floor names. The history through `checkFrom` is the device's
own, or the floor's store snapshot's, whose body is honest (`Good.floor_body`). -/
theorem check_from_floor {seq : Nat → Slot S} {st : Store S} (g : Good R st seq) (store : S.Aud)
    {through reach : Nat} (hat : reach ≤ st.head)
    (hnamed : ∀ A, st.floor.covers A = 0 ∨ ∃ a au w, 1 ≤ a ∧ a ≤ reach ∧
      seq a = .snapshot au A (st.floor.covers A) w (st.floor.path A)) :
    let start := checkFrom through (st.floor.covers store) st.floor.start
    (∀ a, start < a → a ≤ reach → st.slot a = some (seq a)) ∧
    FloorAnnounced (heldAt st seq start (max start reach)) st := by
  intro start
  have hcov := g.start_le store
  refine ⟨fun a after within => ?_, ?_⟩
  · have kept := check_reads_kept hcov after
    rw [g.kept_genuine a kept, g.first_genuine a (by omega) (by omega)]
  · have hstart : st.floor.start ≤ start + 1 := by
      simp only [start, checkFrom]
      split <;> omega
    exact settle_reads_through_floor R g hstart hat hnamed

end Store

/-! ## Reading forward past a moved floor

Slot 1 renames the store; slot 2 announces `false`'s snapshot covering 1, and
slot 3 its snapshot covering 2. The floor names the one at 3, with `at` 3 and
first kept slot 3: slots 1 and 2 are deleted. A device has applied slot 1. -/

open CovenSequence in
def compactSeq : Nat → Slot adminSig
  | 1 => .admin true (.renameStore "Family")
  | 2 => .snapshot false () 1 0 ()
  | 3 => .snapshot false () 2 0 ()
  | _ => .admin false (.other ())

open CovenSequence in
/-- Slots 1 and 2 deleted; the floor's first kept slot is 3, its snapshot covers 2. -/
def compactStore : Store adminSig where
  slot := fun i => if i = 3 then some (compactSeq 3) else none
  first := fun i => if 1 ≤ i ∧ i ≤ 3 then some (compactSeq i) else none
  head := 3
  floor := ⟨3, fun _ => 2, fun _ => ()⟩
  body := fun _ => some (stateAt adminRules compactSeq () 2)

open CovenSequence in
theorem compactStore_good : Good adminRules compactStore compactSeq where
  first_genuine i h1 h2 := by
    have h2 : i ≤ 3 := h2
    simp [compactStore, h1, h2]
  first_out i h := by
    have h : i = 0 ∨ 3 < i := h
    rcases h with h | h <;> simp [compactStore] <;> omega
  slot_out i h := by
    have h : i = 0 ∨ 3 < i := h
    rcases h with h | h <;> simp [compactStore] <;> omega
  kept_genuine i h := by
    have h : 3 ≤ i := h
    by_cases h3 : i = 3
    · subst h3; rfl
    · simp [compactStore, h3]; omega
  start_le A := by cases A; decide
  covers_le A := by cases A; decide
  floor_body _ := rfl
  floor_announced A := by
    cases A
    exact Or.inr ⟨3, false, 0, by decide, by decide, rfl, by unfold AppliedTo; exact ⟨by decide, by decide⟩⟩
  boundary_body _ r au v c p h1 h2 hs := by
    have h2 : r ≤ 3 := h2
    have : r = 1 ∨ r = 2 ∨ r = 3 := by omega
    rcases this with rfl | rfl | rfl <;> simp [compactSeq] at hs
  rebuild_kept := rebuildKept_of_only_store _ _ _ _ _ fun A => by cases A; rfl

/-- **Counterexample: reading forward from the device's history past a moved
floor.** In a store in good order, a device that has applied slot 1 reads the
floor, whose first kept slot 3 has passed slot 2. Checked against the slots it
holds, the floor is refused. Reading forward from slot 1 through the floor's
`at` needs slot 2, which is deleted. The check from the floor's store snapshot
starts after its coverage, 2, reads only kept slot 3, and accepts the floor. -/
theorem history_needs_deleted_slot :
    Good adminRules compactStore compactSeq ∧ 1 + 1 < compactStore.floor.start ∧
    compactStore.slot 2 = none ∧
    ¬ FloorAnnounced (heldAt compactStore compactSeq 1 1) compactStore ∧
    checkFrom 1 (compactStore.floor.covers ()) compactStore.floor.start = 2 ∧
    compactStore.slot 3 = some (compactSeq 3) ∧
    FloorAnnounced (heldAt compactStore compactSeq 2 (max 2 3)) compactStore := by
  refine ⟨compactStore_good, by decide, rfl, ?_, by decide, rfl, ?_⟩
  · refine settle_held_refuses_floor () (by decide) fun a au w h => ?_
    revert h
    match a with
    | 0 => simp [compactSeq]
    | 1 => simp [compactSeq]
    | 2 => simp [compactSeq]
    | n + 3 => intro _; omega
  · exact (check_from_floor adminRules compactStore_good () (through := 1) (reach := 3)
      (by decide) fun A => by cases A; exact Or.inr ⟨3, false, 0, by decide, by decide, rfl⟩).2

/-! ## The check, as the runner runs it

`check` reads the slots after `checkFrom` through the floor's `at` in order. The
first one missing stops it, reported at that slot; otherwise `announced n`, the
floor's check against the history through `n`, accepts or refuses the floor.
A claim settling against a floor (§5.3) does this, with `through` the slot
before its claim's. -/

/-- What checking a floor does. -/
inductive Outcome where
  /-- The floor checks. -/
  | accepted
  /-- A slot the check reads is missing. -/
  | stops (slot : Nat)
  /-- The history through the floor's `at` lacks an announcement it names. -/
  | floorDamaged
  deriving DecidableEq

/-- The slots after `start` through `reach`, in order. -/
def reads (start reach : Nat) : List Nat := (List.range (reach - start)).map (start + 1 + ·)

theorem mem_reads {start reach a : Nat} : a ∈ reads start reach ↔ start < a ∧ a ≤ reach := by
  simp only [reads, List.mem_map, List.mem_range]
  constructor
  · rintro ⟨k, hk, rfl⟩; omega
  · intro h; exact ⟨a - start - 1, by omega, by omega⟩

/-- Check the floor `f`, whose store snapshot covers `covers`, from the slots
through `through`. -/
def check (present announced : Nat → Bool) (through covers : Nat) (f : ReadPass.FloorView) :
    Outcome :=
  let start := checkFrom through covers f.first
  match (reads start f.reach).find? (fun a => !present a) with
  | some a => .stops a
  | none => if announced (max start f.reach) then .accepted else .floorDamaged

section Store
variable {S : Sig} (R : Rules S)

/-- **An honest floor is accepted.** In storage in good order, with `present`
what storage holds and `announced` the floor's check `Settle.FloorAnnounced`
against the history the check holds, a floor whose named snapshots were
announced through its `at` is accepted: no slot it reads is missing. -/
theorem honest_floor_accepted {seq : Nat → Slot S} {st : Store S} (g : Good R st seq)
    (store : S.Aud) {through reach : Nat} (announced : Nat → Bool)
    (hcheck : ∀ n, announced n = true ↔ FloorAnnounced
      (heldAt st seq (checkFrom through (st.floor.covers store) st.floor.start) n) st)
    (hat : reach ≤ st.head)
    (hnamed : ∀ A, st.floor.covers A = 0 ∨ ∃ a au w, 1 ≤ a ∧ a ≤ reach ∧
      seq a = .snapshot au A (st.floor.covers A) w (st.floor.path A)) :
    check (fun a => (st.slot a).isSome) announced through (st.floor.covers store)
      ⟨st.floor.start, reach⟩ = .accepted := by
  obtain ⟨present, accepted⟩ := check_from_floor R g store (through := through) hat hnamed
  have hnone : (reads (checkFrom through (st.floor.covers store) st.floor.start) reach).find?
      (fun a => !(st.slot a).isSome) = none := by
    rw [List.find?_eq_none]
    intro a ha
    obtain ⟨h1, h2⟩ := mem_reads.mp ha
    simp [present a h1 h2]
  simp only [check, hnone, (hcheck _).2 accepted, ite_true]

end Store

/-! ## A history goes on from the applied one

The device applied `seq`. The history that a floor, a load or a rebuild reads is
`read`: what it has at each slot number, which can be nothing. A floor's store
snapshot has no writes slot, and lacks each announcement that its writer forgot
or refused, so an honest history lacks slots that the device has. -/

/-- The slots that two histories are compared by: the admin entries, a raise or
reset among them, and the key copies. An announcement is left out, since a
device doesn't keep a refused one and devices forget the others at different
times (coven.md §16.8). A device keeps no original of a writes slot. -/
def compared {S : Sig} : Slot S → Bool
  | .admin .. | .boundary .. | .keyCopy .. => true
  | .writes .. | .snapshot .. | .prepare .. => false

/-- The history that has each slot of `seq`. -/
def history {S : Sig} (seq : Nat → Slot S) : Nat → Option (Slot S) := fun a => some (seq a)

/-- The slot that `held` has at `a` and is compared by, if it has one. -/
def original {S : Sig} (held : Nat → Option (Slot S)) (a : Nat) : Option (Slot S) :=
  (held a).filter compared

/-- **The comparison.** Through `bound`, `read` has a compared slot exactly
where `applied` has one, and the two are equal. -/
def Continues {S : Sig} (applied read : Nat → Option (Slot S)) (bound : Nat) : Prop :=
  ∀ a, 1 ≤ a → a ≤ bound → original read a = original applied a

/-- A history that passes has each admin and key-copy slot that the device
applied through the bound. -/
theorem passing_history_has_applied {S : Sig} {seq : Nat → Slot S} {read : Nat → Option (Slot S)}
    {bound a : Nat} (passes : Continues (history seq) read bound) (h1 : 1 ≤ a) (h2 : a ≤ bound)
    (kept : compared (seq a) = true) : read a = some (seq a) := by
  have same := passes a h1 h2
  simp only [original, history, Option.filter, kept, ite_true] at same
  match hr : read a with
  | none => simp [hr] at same
  | some x =>
    simp only [hr] at same
    split at same
    · exact same
    · cases same

section History
variable {S : Sig} (R : Rules S)

/-- The ledger that the slots `held` has through `k` make. -/
def ledgerOf (held : Nat → Option (Slot S)) : Nat → Ledger S
  | 0 => R.ledger0
  | k + 1 =>
    match held (k + 1) with
    | some x => ledgerStep R (ledgerOf held k) (k + 1) x
    | none => ledgerOf held k

/-- A ledger without what each slot records of its claim: the members, roles,
devices, key generations and other admin state. -/
def adminState (L : Ledger S) : Ledger S :=
  { L with claims := fun _ => none, writeHistory := fun _ => none }

/-- A store's rules judge an admin entry and a key copy by the admin state, not
by the claims that slots record. -/
structure AdminAuthority : Prop where
  authorized : ∀ L d e, R.authorized (adminState L) d e = R.authorized L d e
  copyOk : ∀ L d m g, R.copyOk (adminState L) d m g = R.copyOk L d m g

/-- A slot's admin state follows from the admin state before it. -/
theorem adminState_step (auth : AdminAuthority R) (L : Ledger S) (k : Nat) (x : Slot S) :
    adminState (ledgerStep R L k x) = adminState (ledgerStep R (adminState L) k x) := by
  have valid : ledgerValid R (adminState L) x = ledgerValid R L x := by
    cases x with
    | admin d e =>
      show (adminAuthor L d e && R.authorized (adminState L) d e && structural L d e) =
        (adminAuthor L d e && R.authorized L d e && structural L d e)
      rw [auth.authorized]
    | keyCopy d m g =>
      show (active L d && R.copyOk (adminState L) d m g) = (active L d && R.copyOk L d m g)
      rw [auth.copyOk]
    | _ => rfl
  unfold ledgerStep
  rw [valid]
  split
  · cases x with
    | admin d e => cases e <;> rfl
    | _ => rfl
  · rfl

/-- A slot that isn't compared changes no admin state. -/
theorem uncompared_adminState (L : Ledger S) (k : Nat) (x : Slot S) (left : compared x = false) :
    adminState (ledgerStep R L k x) = adminState L := by
  cases x with
  | admin => cases left
  | boundary => cases left
  | keyCopy => cases left
  | _ => rfl

/-- **A history that passes has the device's admin state** through the bound:
the same members, roles, devices and key generations. -/
theorem passing_history_keeps_admin_state (auth : AdminAuthority R) {seq : Nat → Slot S}
    {read : Nat → Option (Slot S)} {bound : Nat} (passes : Continues (history seq) read bound) :
    ∀ k, k ≤ bound → adminState (ledgerOf R read k) = adminState (ledgerAt R seq k)
  | 0, _ => rfl
  | k + 1, within => by
    have before := passing_history_keeps_admin_state auth passes k (by omega)
    cases kept : compared (seq (k + 1))
    · have same := passes (k + 1) (by omega) within
      simp only [original, history, Option.filter, kept, Bool.false_eq_true, ite_false] at same
      rw [ledgerAt_succ, uncompared_adminState R _ _ _ kept, ← before]
      match hr : read (k + 1) with
      | none => simp [ledgerOf, hr]
      | some x =>
        have left : compared x = false := by
          cases hx : compared x
          · rfl
          · simp [hr, hx] at same
        simp only [ledgerOf, hr]
        exact uncompared_adminState R _ _ _ left
    · have has := passing_history_has_applied passes (a := k + 1) (by omega) within kept
      simp only [ledgerOf, has, ledgerAt_succ]
      rw [adminState_step R auth, before, ← adminState_step R auth]

/-- The membership at the bound is the device's. -/
theorem passing_history_keeps_membership (auth : AdminAuthority R) {seq : Nat → Slot S}
    {read : Nat → Option (Slot S)} {bound : Nat} (passes : Continues (history seq) read bound) :
    (ledgerOf R read bound).member = (ledgerAt R seq bound).member ∧
    (ledgerOf R read bound).retired = (ledgerAt R seq bound).retired ∧
    (ledgerOf R read bound).role = (ledgerAt R seq bound).role ∧
    (ledgerOf R read bound).deviceOf = (ledgerAt R seq bound).deviceOf ∧
    (ledgerOf R read bound).removed = (ledgerAt R seq bound).removed ∧
    (ledgerOf R read bound).keyGen = (ledgerAt R seq bound).keyGen := by
  have same := passing_history_keeps_admin_state R auth passes bound (Nat.le_refl _)
  exact ⟨(congrArg Ledger.member same :), (congrArg Ledger.retired same :),
    (congrArg Ledger.role same :), (congrArg Ledger.deviceOf same :),
    (congrArg Ledger.removed same :), (congrArg Ledger.keyGen same :)⟩

/-- **A removal that the device applied stays.** A member it had removed by the
bound is absent at every later prefix of a history that passes, whatever that
history has after the bound. -/
theorem passing_history_keeps_removals (auth : AdminAuthority R) {seq : Nat → Slot S}
    {read : Nat → Option (Slot S)} {bound : Nat} (passes : Continues (history seq) read bound)
    (m : S.Mem) (retired : (ledgerAt R seq bound).retired m = true)
    (absent : (ledgerAt R seq bound).member m = false) :
    ∀ k, bound ≤ k → (ledgerOf R read k).retired m = true ∧ (ledgerOf R read k).member m = false
  | k, later => by
    induction k with
    | zero =>
      have same : bound = 0 := by omega
      subst same
      exact ⟨retired, absent⟩
    | succ k ih =>
      by_cases same : bound = k + 1
      · have at_bound := passing_history_keeps_membership R auth passes
        rw [← same, at_bound.1, at_bound.2.1]
        exact ⟨retired, absent⟩
      · have prior := ih (by omega)
        cases hr : read (k + 1) with
        | none => simpa [ledgerOf, hr] using prior
        | some x =>
          simp only [ledgerOf, hr]
          exact step_retired_member R _ _ _ m prior.1 prior.2

/-- What a snapshot that covers the slots through `covers` has of `seq`: each
compared slot. Of the others it can lack any. -/
def SnapshotHas (seq : Nat → Slot S) (read : Nat → Option (Slot S)) (covers : Nat) : Prop :=
  ∀ a, 1 ≤ a → a ≤ covers → read a = some (seq a) ∨ (read a = none ∧ compared (seq a) = false)

/-- **An honest history passes.** In storage in good order, take a history made
of a snapshot that covers at least the slot before the first kept slot, and of
the slots that storage has after its coverage: it passes the comparison through
any bound up to the last slot read. The history of an honest floor is one, and
so are the slots that a load or a rebuild reads again. -/
theorem honest_history_passes {seq : Nat → Slot S} {st : Store S} (g : Good R st seq)
    {read : Nat → Option (Slot S)} {covers reach bound : Nat}
    (hcov : st.floor.start ≤ covers + 1) (hsnapshot : SnapshotHas seq read covers)
    (hslots : ∀ a, covers < a → a ≤ reach → read a = st.slot a)
    (hreach : reach ≤ st.head) (hbound : bound ≤ reach) :
    Continues (history seq) read bound := by
  intro a h1 h2
  by_cases within : a ≤ covers
  · rcases hsnapshot a h1 within with has | ⟨lacks, left⟩
    · simp [original, history, has]
    · simp [original, history, lacks, Option.filter, left]
  · have genuine : read a = some (seq a) := by
      rw [hslots a (by omega) (by omega), g.kept_genuine a (by omega),
        g.first_genuine a h1 (by omega)]
    simp [original, history, genuine]

end History

/-! ## Floors from another branch

A member removed from the store goes on from the sequence before the removal,
and puts its slots and floor in the place of the store's. Its floor belongs to
its history, so the checks above accept it. -/

/-- The store's own sequence: slot 1 removes device `false`. -/
def removalSeq : Nat → Slot adminSig
  | 1 => .admin true (.removeDevice false)
  | _ => .admin true (.other ())

/-- The removed device's sequence: two writes slots where the removal was, and
an announcement of a snapshot covering them. -/
def branchSeq : Nat → Slot adminSig
  | 1 => .writes false 0 fun _ => none
  | 2 => .writes false 0 fun _ => none
  | 3 => .snapshot false () 2 0 ()
  | _ => .admin true (.other ())

open CovenSequence in
/-- Its storage, with slots 1 and 2 deleted: the floor's first kept slot is 3
and its snapshot covers 2. -/
def branchStore : Store adminSig where
  slot := fun i => if i = 3 then some (branchSeq 3) else none
  first := fun i => if 1 ≤ i ∧ i ≤ 3 then some (branchSeq i) else none
  head := 3
  floor := ⟨3, fun _ => 2, fun _ => ()⟩
  body := fun _ => some (stateAt adminRules branchSeq () 2)

open CovenSequence in
theorem branchStore_good : Good adminRules branchStore branchSeq where
  first_genuine i h1 h2 := by
    have h2 : i ≤ 3 := h2
    simp [branchStore, h1, h2]
  first_out i h := by
    have h : i = 0 ∨ 3 < i := h
    rcases h with h | h <;> simp [branchStore] <;> omega
  slot_out i h := by
    have h : i = 0 ∨ 3 < i := h
    rcases h with h | h <;> simp [branchStore] <;> omega
  kept_genuine i h := by
    have h : 3 ≤ i := h
    by_cases h3 : i = 3
    · subst h3; rfl
    · simp [branchStore, h3]; omega
  start_le A := by cases A; decide
  covers_le A := by cases A; decide
  floor_body _ := rfl
  floor_announced A := by
    cases A
    exact Or.inr ⟨3, false, 0, by decide, by decide, rfl, by unfold AppliedTo; exact ⟨by decide, by decide⟩⟩
  boundary_body _ r au v c p h1 h2 hs := by
    have h2 : r ≤ 3 := h2
    have : r = 1 ∨ r = 2 ∨ r = 3 := by omega
    rcases this with rfl | rfl | rfl <;> simp [branchSeq] at hs
  rebuild_kept := rebuildKept_of_only_store _ _ _ _ _ fun A => by cases A; rfl

/-- **Counterexample: without the comparison, a floor takes back a removal.** A
device applied slot 1, which removes device `false`. The planted storage is in
good order for the other sequence, and the floor's check accepts its floor from
the floor's own snapshot, whose coverage passed the device's next slot. That
history has device `false` still in the store. The comparison refuses it at
slot 1. -/
theorem unchecked_floor_takes_back_removal :
    Good adminRules branchStore branchSeq ∧ 1 + 1 < branchStore.floor.start ∧
    FloorAnnounced (heldAt branchStore branchSeq
      (checkFrom 1 (branchStore.floor.covers ()) branchStore.floor.start) 3) branchStore ∧
    (ledgerAt adminRules removalSeq 1).removed false = true ∧
    (ledgerAt adminRules branchSeq 3).removed false = false ∧
    ¬ Continues (history removalSeq) (history branchSeq) 1 := by
  refine ⟨branchStore_good, by decide, ?_, by decide, by decide, fun passes => ?_⟩
  · exact (check_from_floor adminRules branchStore_good () (through := 1) (reach := 3)
      (by decide) fun A => by cases A; exact Or.inr ⟨3, false, 0, by decide, by decide, rfl⟩).2
  · have same := passes 1 (by decide) (by decide)
    simp [original, history, Option.filter, removalSeq, branchSeq, compared] at same

/-- The store's sequence with a snapshot announced before the removal: slot 1
renames the store, slot 2 announces a snapshot covering it, and slot 3 removes
device `false`. -/
def snapshottedSeq : Nat → Slot adminSig
  | 1 => .admin true (.renameStore "Family")
  | 2 => .snapshot true () 1 0 ()
  | 3 => .admin true (.removeDevice false)
  | _ => .admin true (.other ())

/-- The removed device's sequence: the same through that announcement, and
writes slots from the removal on. -/
def laterBranchSeq : Nat → Slot adminSig
  | 1 => .admin true (.renameStore "Family")
  | 2 => .snapshot true () 1 0 ()
  | _ => .writes false 0 fun _ => none

open CovenSequence in
/-- Its storage, with slot 1 deleted: the floor names the store's own snapshot,
which covers 1, and its first kept slot is 2. -/
def laterBranchStore : Store adminSig where
  slot := fun i => if 2 ≤ i ∧ i ≤ 4 then some (laterBranchSeq i) else none
  first := fun i => if 1 ≤ i ∧ i ≤ 4 then some (laterBranchSeq i) else none
  head := 4
  floor := ⟨2, fun _ => 1, fun _ => ()⟩
  body := fun _ => some (stateAt adminRules laterBranchSeq () 1)

open CovenSequence in
theorem laterBranchStore_good : Good adminRules laterBranchStore laterBranchSeq where
  first_genuine i h1 h2 := by
    have h2 : i ≤ 4 := h2
    simp [laterBranchStore, h1, h2]
  first_out i h := by
    have h : i = 0 ∨ 4 < i := h
    rcases h with h | h <;> simp [laterBranchStore] <;> omega
  slot_out i h := by
    have h : i = 0 ∨ 4 < i := h
    rcases h with h | h <;> simp [laterBranchStore] <;> omega
  kept_genuine i h := by
    have h : 2 ≤ i := h
    by_cases h4 : i ≤ 4
    · have h1 : 1 ≤ i := by omega
      simp [laterBranchStore, h, h1, h4]
    · simp [laterBranchStore, h4]
  start_le A := by cases A; decide
  covers_le A := by cases A; decide
  floor_body _ := rfl
  floor_announced A := by
    cases A
    exact Or.inr ⟨2, true, 0, by decide, by decide, rfl, by unfold AppliedTo; exact ⟨by decide, by decide⟩⟩
  boundary_body _ r au v c p h1 h2 hs := by
    have h2 : r ≤ 4 := h2
    have : r = 1 ∨ r = 2 ∨ r = 3 ∨ r = 4 := by omega
    rcases this with rfl | rfl | rfl | rfl <;> simp [laterBranchSeq] at hs
  rebuild_kept := rebuildKept_of_only_store _ _ _ _ _ fun A => by cases A; rfl

/-- **Counterexample: a comparison through the snapshot's coverage alone.** A
device applied slot 3, a removal. The floor names a snapshot that the store's
own sequence announced before it, so the two histories are the same through its
coverage, and the floor's check accepts. The slots after the coverage have no
removal. The comparison through the applied slot refuses the floor. -/
theorem coverage_comparison_takes_back_removal :
    Good adminRules laterBranchStore laterBranchSeq ∧
    Continues (history snapshottedSeq) (history laterBranchSeq)
      (laterBranchStore.floor.covers ()) ∧
    FloorAnnounced (heldAt laterBranchStore laterBranchSeq
      (checkFrom 3 (laterBranchStore.floor.covers ()) laterBranchStore.floor.start) 4)
      laterBranchStore ∧
    (ledgerAt adminRules snapshottedSeq 3).removed false = true ∧
    (ledgerAt adminRules laterBranchSeq 4).removed false = false ∧
    ¬ Continues (history snapshottedSeq) (history laterBranchSeq) (min 4 3) := by
  refine ⟨laterBranchStore_good, fun a h1 h2 => ?_, ?_, by decide, by decide, fun passes => ?_⟩
  · have h2 : a ≤ 1 := h2
    have : a = 1 := by omega
    subst this; rfl
  · refine fun A => Or.inr ⟨2, true, 0, ?_⟩
    cases A
    rfl
  · have same := passes 3 (by decide) (by decide)
    simp [original, history, Option.filter, snapshottedSeq, laterBranchSeq, compared] at same

end CovenSequence.FloorCheck
