/-!
# Whom the computer that keeps a store lets in (§14.2, §20.2)

A device connects to the keeping computer with a statement signed by its
member's pair. The computer judges the statement by the slots it has applied
(`verdict`). When these don't know the pair, it looks at the request's path,
reads forward to the end of the sequence, and judges again (`answer`).

* `served_is_in_or_code`: a request reads or changes data only when the applied
  slots let its device in, or when it is for its code's own paths.
* `stop_is_final`, `registered_stop_never_changes`, `after_a_stop_nothing_else`:
  a stop stays one through each later slot, so the computer tells it at once and
  serves nothing else to that device.
* `admitted_gets_in`: a person whose admission landed is let in, also when their
  invite ended long ago.
* `ended_was_never_admitted`: an invite that an approval ended is never told as
  ended without an admission. `forward_first_declines_admitted` is the
  counterexample for reading forward before the look at the path.
* `relayed_as_socket`: a stream that a relay opened gets the answers that a
  socket gets. `silent_ends`, `presented_outlasts_window`: one that presents
  nothing ends, and one that presented a statement in time doesn't end by its
  age.
* `replacing_device_keeps_its_way_in`: a device that replaced its member's keys
  and lost the reply is told that its keys are old, not that it is stopped, and
  its kept candidate is let in.
* `keeper_never_removed`: no entry removes the device that keeps the store, or
  its member.
* `told_outcome_true`: a device that is told of its stop, behind the slots it
  can no longer read, reports nothing false of its own operations.
-/
namespace CovenSequence.ComputerAccess

/-- What stopped a device (§14.1). -/
inductive Kind
  | device | member | replaced | keys
  deriving DecidableEq, Repr

/-- The entries that the computer's answer depends on. Members, pairs and
devices are numbers. -/
inductive Entry
  /-- An admission binds a pair to a new member, and registers their device. -/
  | admit (m p d : Nat)
  /-- A device registers itself, in the place of another one or of none.
  `keeps` says that it proved it has the computer's private key. -/
  | register (m d : Nat) (replaces : Option Nat) (keeps : Bool)
  | removeDevice (d : Nat)
  | removeMember (m : Nat)
  /-- `author` replaces the pair of member `m` with `p`. -/
  | replaceKeys (m p author : Nat)
  /-- Any other slot. -/
  | other
  deriving DecidableEq, Repr

/-- What the applied slots say. Each slot is a number, the next one `next`. -/
structure State where
  next : Nat
  /-- A member's current pair. -/
  pair : Nat → Option Nat
  /-- The slot that replaced a pair of a member. -/
  retired : Nat → Nat → Option Nat
  /-- The slot that removed a member. -/
  removed : Nat → Option Nat
  /-- A registered device's member, and the slot that registered it. -/
  owner : Nat → Option (Nat × Nat)
  /-- The first entry that stopped a device. -/
  stop : Nat → Option (Kind × Nat)
  /-- The device that keeps the store. -/
  keeper : Option Nat

def State.start : State :=
  ⟨1, fun _ => none, fun _ _ => none, fun _ => none, fun _ => none, fun _ => none, none⟩

/-- A member that history has and that nobody removed. -/
def State.active (s : State) (m : Nat) : Bool := (s.pair m).isSome && (s.removed m).isNone

/-- Whether member `m` is the one whose device keeps the store. -/
def State.keepsStore (s : State) (m : Nat) : Bool :=
  match s.keeper with
  | some d => (s.owner d).any (fun o => o.1 == m)
  | none => false

/-- `first old new` keeps the first stop. -/
def first (old new : Option (Kind × Nat)) : Option (Kind × Nat) := old.or new

/-- Whether an entry counts against the state before its slot. A refused entry
consumes its slot and changes nothing (§10.2). -/
def State.counts (s : State) : Entry → Bool
  | .admit m _ d => (s.pair m).isNone && (s.removed m).isNone && (s.owner d).isNone
  -- Only a device that proves it has the private key takes the place of the
  -- device that keeps the store.
  | .register m d replaces keeps =>
      s.active m && (s.owner d).isNone && (keeps || s.keeper.isNone || replaces != s.keeper)
  | .removeDevice d => (s.owner d).isSome && s.keeper != some d
  | .removeMember m => s.active m && !s.keepsStore m
  | .replaceKeys m p author =>
      s.active m && (s.retired m p).isNone && s.pair m != some p && (s.stop author).isNone
  | .other => true

/-- The effect of an entry that counts. -/
def State.effect (s : State) : Entry → State
  | .admit m p d =>
      { s with
        pair := fun x => if x = m then some p else s.pair x
        owner := fun x => if x = d then some (m, s.next) else s.owner x }
  | .register m d replaces keeps =>
      { s with
        owner := fun x => if x = d then some (m, s.next) else s.owner x
        stop := fun x =>
          if replaces = some x ∧ (s.owner x).any (fun o => o.1 == m)
          then first (s.stop x) (some (.replaced, s.next)) else s.stop x
        keeper := if keeps then some d else s.keeper }
  | .removeDevice d =>
      { s with stop := fun x =>
          if x = d then first (s.stop x) (some (.device, s.next)) else s.stop x }
  | .removeMember m =>
      { s with
        removed := fun x => if x = m then some s.next else s.removed x
        stop := fun x =>
          if (s.owner x).any (fun o => o.1 == m)
          then first (s.stop x) (some (.member, s.next)) else s.stop x }
  | .replaceKeys m p author =>
      { s with
        pair := fun x => if x = m then some p else s.pair x
        retired := fun x q =>
          if x = m ∧ s.pair m = some q then some s.next else s.retired x q
        stop := fun x =>
          if (s.owner x).any (fun o => o.1 == m) ∧ x ≠ author
          then first (s.stop x) (some (.keys, s.next)) else s.stop x }
  | .other => s

/-- Apply the entry of the next slot. -/
def State.apply (s : State) (e : Entry) : State :=
  { (if s.counts e then s.effect e else s) with next := s.next + 1 }

def State.run (s : State) (log : List Entry) : State := log.foldl State.apply s

/-- The state that a log leaves. -/
def after (log : List Entry) : State := State.start.run log

/-- What a device presents: its member, the pair that signed, and its id. The
signature is checked before (`Statement` in Rust). -/
structure Statement where
  member : Nat
  pair : Nat
  device : Nat
  deriving DecidableEq, Repr

inductive Verdict
  | inside
  | stopped (kind : Kind) (slot : Nat)
  /-- The device that replaced the pair, which signed with the one before. -/
  | oldKeys
  /-- These slots don't know the pair, or the device is another member's. -/
  | unknown
  deriving DecidableEq, Repr

/-- Whether the slots know the pair as one of the member's, and give the device
to no other member. -/
def State.knows (s : State) (t : Statement) : Bool :=
  (s.pair t.member == some t.pair || (s.retired t.member t.pair).isSome) &&
    (s.owner t.device).all (fun o => o.1 == t.member)

/-- The answer that the applied slots give at once. -/
def State.verdict (s : State) (t : Statement) : Verdict :=
  if s.knows t then
    match s.stop t.device, s.removed t.member, s.retired t.member t.pair with
    | some (k, n), _, _ => .stopped k n
    | none, some n, _ => .stopped .member n
    | none, none, none => .inside
    | none, none, some n =>
        -- The device that wrote the replacement was registered before it, and
        -- the replacement stopped each other device.
        if (s.owner t.device).any (fun o => o.2 < n) then .oldKeys else .stopped .keys n
  else .unknown

/-! ## What each reachable state keeps -/

structure Good (s : State) : Prop where
  /-- A replaced pair is of a member that has a later pair. -/
  retiredKnown : ∀ m p n, s.retired m p = some n → (s.pair m).isSome ∧ n < s.next
  /-- The current pair was never replaced. -/
  currentFresh : ∀ m p, s.pair m = some p → s.retired m p = none
  /-- The removed members are in history. -/
  removedKnown : ∀ m n, s.removed m = some n → (s.pair m).isSome
  /-- A registered device was registered in a slot before the next. -/
  addedBefore : ∀ d o, s.owner d = some o → o.2 < s.next
  /-- Only a registered device is stopped. -/
  stopOwned : ∀ d k, s.stop d = some k → (s.owner d).isSome
  /-- The device that keeps the store is registered. -/
  keeperOwned : ∀ d, s.keeper = some d → (s.owner d).isSome

theorem good_start : Good State.start := by
  constructor <;> simp [State.start]

theorem good_apply {s : State} (g : Good s) (e : Entry) : Good (s.apply e) := by
  obtain ⟨g1, g2, g3, g4, g5, g6⟩ := g
  unfold State.apply
  by_cases c : s.counts e = true
  case neg =>
    rw [ite_eq_right c]
    exact ⟨fun m p n h => ⟨(g1 m p n h).1, Nat.lt_succ_of_lt (g1 m p n h).2⟩, g2, g3,
      fun d o h => Nat.lt_succ_of_lt (g4 d o h), g5, g6⟩
  rw [ite_eq_left c]
  cases e with
  | admit m p d =>
    simp only [State.counts, Bool.and_eq_true, Option.isNone_iff_eq_none] at c
    obtain ⟨⟨c1, c2⟩, c3⟩ := c
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> simp only [State.effect]
    · intro m' p' n h
      have := g1 m' p' n h
      exact ⟨by split <;> simp_all, by omega⟩
    · intro m' p' h
      split at h
      · rename_i e; subst e
        cases r : s.retired m' p' with
        | none => rfl
        | some n => have := (g1 _ _ _ r).1; simp [c1] at this
      · exact g2 m' p' h
    · intro m' n h; have := g3 m' n h; split <;> simp_all
    · intro d' o h
      split at h
      · cases h; simp
      · have := g4 d' o h; omega
    · intro d' k h; have := g5 d' k h; split <;> simp_all
    · intro d' h; have := g6 d' h; split <;> simp_all
  | register m d replaces keeps =>
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> simp only [State.effect]
    · intro m' p' n h; have := g1 m' p' n h; exact ⟨this.1, by omega⟩
    · exact g2
    · exact g3
    · intro d' o h
      split at h
      · cases h; simp
      · have := g4 d' o h; omega
    · intro d' k h
      split
      · simp
      · split at h
        · rename_i a
          cases o : s.owner d' with
          | none => simp [o] at a
          | some _ => rfl
        · exact g5 d' k h
    · intro d' h
      split
      · simp
      · rename_i ne
        split at h
        · cases h; exact absurd rfl ne
        · exact g6 d' h
  | removeDevice d =>
    simp only [State.counts, Bool.and_eq_true] at c
    refine ⟨?_, g2, g3, ?_, ?_, g6⟩ <;> simp only [State.effect]
    · intro m' p' n h; have := g1 m' p' n h; exact ⟨this.1, by omega⟩
    · intro d' o h; have := g4 d' o h; omega
    · intro d' k h
      split at h
      · rename_i e; subst e; exact c.1
      · exact g5 d' k h
  | removeMember m =>
    simp only [State.counts, State.active, Bool.and_eq_true] at c
    refine ⟨?_, g2, ?_, ?_, ?_, g6⟩ <;> simp only [State.effect]
    · intro m' p' n h; have := g1 m' p' n h; exact ⟨this.1, by omega⟩
    · intro m' n h
      split at h
      · rename_i e; subst e; exact c.1.1
      · exact g3 m' n h
    · intro d' o h; have := g4 d' o h; omega
    · intro d' k h
      split at h
      · rename_i a
        cases o : s.owner d' with
        | none => simp [o] at a
        | some _ => rfl
      · exact g5 d' k h
  | replaceKeys m p author =>
    simp only [State.counts, State.active, Bool.and_eq_true, Option.isNone_iff_eq_none,
      bne_iff_ne] at c
    obtain ⟨⟨⟨⟨c1, c2⟩, c3⟩, c4⟩, c5⟩ := c
    refine ⟨?_, ?_, ?_, ?_, ?_, g6⟩ <;> simp only [State.effect]
    · intro m' p' n h
      split at h
      · rename_i a; cases h; exact ⟨by simp [a.1], by omega⟩
      · have := g1 m' p' n h; exact ⟨by split <;> simp_all, by omega⟩
    · intro m' p' h
      split at h
      · rename_i e; subst e; cases h
        rw [ite_eq_right (by rintro ⟨_, h⟩; exact c4 h)]; exact c3
      · rename_i ne; rw [ite_eq_right (by rintro ⟨h, _⟩; exact ne h)]; exact g2 m' p' h
    · intro m' n h; have := g3 m' n h; split <;> simp_all
    · intro d' o h; have := g4 d' o h; omega
    · intro d' k h
      split at h
      · rename_i a
        cases o : s.owner d' with
        | none => simp [o] at a
        | some _ => rfl
      · exact g5 d' k h
  | other =>
    exact ⟨fun m p n h => ⟨(g1 m p n h).1, Nat.lt_succ_of_lt (g1 m p n h).2⟩, g2, g3,
      fun d o h => Nat.lt_succ_of_lt (g4 d o h), g5, g6⟩

theorem good_run {s : State} (g : Good s) (log : List Entry) : Good (s.run log) := by
  induction log generalizing s with
  | nil => exact g
  | cons e _ ih => exact ih (good_apply g e)

theorem good_after (log : List Entry) : Good (after log) := good_run good_start log

/-! ## What a later slot can't take back -/

theorem owner_kept {s : State} {d : Nat} {o : Nat × Nat} (h : s.owner d = some o) (e : Entry) :
    (s.apply e).owner d = some o := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e <;> simp only [State.effect, State.counts, Bool.and_eq_true] at c ⊢
    all_goals first
      | exact h
      | (split
         · rename_i e; subst e; simp [h] at c
         · exact h)
  · rw [ite_eq_right c]; exact h

theorem stop_kept {s : State} {d : Nat} {k : Kind × Nat} (h : s.stop d = some k) (e : Entry) :
    (s.apply e).stop d = some k := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e <;> simp only [State.effect] <;> first | exact h | (split <;> simp [first, h])
  · rw [ite_eq_right c]; exact h

theorem removed_kept {s : State} {m n : Nat} (h : s.removed m = some n) (e : Entry) :
    (s.apply e).removed m = some n := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e with
    | removeMember m' =>
      simp only [State.counts, State.active, Bool.and_eq_true] at c
      simp only [State.effect]
      split
      · rename_i e; subst e; simp [h] at c
      · exact h
    | _ => exact h
  · rw [ite_eq_right c]; exact h

theorem retired_kept {s : State} (g : Good s) {m p n : Nat} (h : s.retired m p = some n)
    (e : Entry) : (s.apply e).retired m p = some n := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e with
    | replaceKeys m' p' author =>
      simp only [State.effect]
      split
      · rename_i a
        have := g.currentFresh m p (a.1 ▸ a.2)
        simp [this] at h
      · exact h
    | _ => exact h
  · rw [ite_eq_right c]; exact h

/-- A pair that a slot bound to a member stays one of theirs. -/
theorem pair_kept {s : State} {m p : Nat} (h : s.pair m = some p) (e : Entry) :
    (s.apply e).pair m = some p ∨ ((s.apply e).retired m p).isSome := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e with
    | admit m' p' d =>
      simp only [State.counts, Bool.and_eq_true] at c
      simp only [State.effect]
      left
      split
      · rename_i e; subst e; simp [h] at c
      · exact h
    | replaceKeys m' p' author =>
      simp only [State.effect]
      by_cases e : m = m'
      · subst e; right; simp [h]
      · left; simp [e, h]
    | _ => exact Or.inl h
  · rw [ite_eq_right c]; exact Or.inl h

/-- A registration names a device that no history has, so a device that a
restore only named is registered later than each slot applied before. -/
theorem owner_later {s : State} {d : Nat} (h : s.owner d = none) (e : Entry) :
    (s.apply e).owner d = none ∨ ∃ m, (s.apply e).owner d = some (m, s.next) := by
  unfold State.apply
  by_cases c : s.counts e = true
  · rw [ite_eq_left c]
    cases e <;> simp only [State.effect] <;>
      first | exact Or.inl h | (split; exact Or.inr ⟨_, rfl⟩; exact Or.inl h)
  · rw [ite_eq_right c]; exact Or.inl h

/-! ## The answers -/

/-- The verdict that a registered device's stop gives never changes. -/
theorem registered_stop_never_changes {s : State} (g : Good s) {t : Statement}
    {k : Kind} {n : Nat} (known : s.knows t = true) (stop : s.stop t.device = some (k, n))
    (log : List Entry) : (s.run log).verdict t = .stopped k n := by
  induction log generalizing s with
  | nil => simp [State.run, State.verdict, known, stop]
  | cons e rest ih =>
    refine ih (good_apply g e) ?_ (stop_kept stop e)
    simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at known ⊢
    refine ⟨?_, ?_⟩
    · rcases known.1 with h | h
      · exact pair_kept h e
      · obtain ⟨n, h⟩ := Option.isSome_iff_exists.mp h
        exact Or.inr (by simp [retired_kept g h e])
    · obtain ⟨o, h⟩ := Option.isSome_iff_exists.mp (g.stopOwned _ _ stop)
      rw [owner_kept h e]; rw [h] at known; exact known.2

/-- What makes a verdict a stop, kept by each later slot unless another member
registers the device id. -/
structure Halted (s : State) (t : Statement) : Prop where
  known : s.pair t.member = some t.pair ∨ (s.retired t.member t.pair).isSome
  owned : ∀ o, s.owner t.device = some o → o.1 = t.member
  why : (s.stop t.device).isSome ∨ (s.removed t.member).isSome ∨
    ∃ n, s.retired t.member t.pair = some n ∧ ∀ o, s.owner t.device = some o → n ≤ o.2

theorem halted_of_stopped {s : State} {t : Statement} {k : Kind} {n : Nat}
    (h : s.verdict t = .stopped k n) : Halted s t := by
  unfold State.verdict at h
  split at h
  case isFalse => cases h
  rename_i known
  simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at known
  refine ⟨known.1, ?_, ?_⟩
  · intro o ho; have := known.2; simp [ho] at this; exact this
  · split at h
    · rename_i e; exact Or.inl (by simp [e])
    · exact Or.inr (Or.inl (by simp_all))
    · cases h
    · rename_i n' _ _ r
      split at h
      · cases h
      · rename_i late
        refine Or.inr (Or.inr ⟨n', r, ?_⟩)
        intro o ho; simp [ho] at late; exact late

theorem stopped_of_halted {s : State} {t : Statement} (h : Halted s t) :
    ∃ k n, s.verdict t = .stopped k n := by
  obtain ⟨known, owned, why⟩ := h
  have knows : s.knows t = true := by
    simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq]
    refine ⟨known, ?_⟩
    cases o : s.owner t.device with
    | none => rfl
    | some o' => simp [owned o' o]
  unfold State.verdict
  rw [ite_eq_left knows]
  cases st : s.stop t.device with
  | some k => exact ⟨k.1, k.2, rfl⟩
  | none =>
    cases rm : s.removed t.member with
    | some n => exact ⟨.member, n, rfl⟩
    | none =>
      rcases why with w | w | ⟨n, r, late⟩
      · simp [st] at w
      · simp [rm] at w
      · refine ⟨.keys, n, ?_⟩
        rw [r]
        simp only
        rw [ite_eq_right]
        cases o : s.owner t.device with
        | none => simp
        | some o' => have := late o' o; simp; omega

/-- **A stop is final.** Once the applied slots stop the device that a statement
names, each longer log stops it too: no later slot lets it in, so the computer
needs to read nothing before it says so. -/
theorem stop_is_final {s : State} (g : Good s) {t : Statement} {k : Kind} {n : Nat}
    (h : s.verdict t = .stopped k n) (log : List Entry)
    (mine : ∀ rest, ∀ o, (s.run rest).owner t.device = some o → o.1 = t.member) :
    ∃ k' n', (s.run log).verdict t = .stopped k' n' := by
  have halted := halted_of_stopped h
  clear h
  induction log generalizing s with
  | nil => exact stopped_of_halted halted
  | cons e rest ih =>
    refine ih (good_apply g e) (fun r => mine (e :: r)) ?_
    refine ⟨?_, mine [e], ?_⟩
    · rcases halted.known with p | r
      · exact pair_kept p e
      · obtain ⟨n, r⟩ := Option.isSome_iff_exists.mp r
        exact Or.inr (by simp [retired_kept g r e])
    · rcases halted.why with w | w | ⟨n, r, late⟩
      · obtain ⟨k, w⟩ := Option.isSome_iff_exists.mp w
        exact Or.inl (by simp [stop_kept w e])
      · obtain ⟨n, w⟩ := Option.isSome_iff_exists.mp w
        exact Or.inr (Or.inl (by simp [removed_kept w e]))
      · refine Or.inr (Or.inr ⟨n, retired_kept g r e, ?_⟩)
        intro o ho
        cases b : s.owner t.device with
        | some o' => rw [owner_kept b e] at ho; cases ho; exact late _ b
        | none =>
          rcases owner_later b e with h | ⟨m, h⟩
          · rw [h] at ho; cases ho
          · rw [h] at ho; cases ho
            exact Nat.le_of_lt (g.retiredKnown _ _ _ r).2

/-! ## The request -/

/-- What the computer finds for an invite or a pairing. `marker` is the ended
marker at its path, or the gone marker of the device that made it. -/
inductive Place
  | empty | request | marker
  deriving DecidableEq, Repr

/-- Whether an invite has ended, as the computer tells it: its marker is there.
The expiry ends nothing here. It stops a first request from being created, and
a request that was there before it may still be approved. -/
def Place.ended : Place → Bool
  | .marker => true
  | .request | .empty => false

/-- What a connection asks for: a path of its valid code, or any other. -/
inductive Asked
  | codePath | elsewhere
  deriving DecidableEq, Repr

inductive Answer
  | served
  | stopped (kind : Kind) (slot : Nat)
  | oldKeys
  | notAdmitted (ended : Bool)
  | cantTell
  deriving DecidableEq, Repr

/-- The answer of a verdict that needs no more slots. -/
def Verdict.atOnce : Verdict → Option Answer
  | .inside => some .served
  | .stopped k n => some (.stopped k n)
  | .oldKeys => some .oldKeys
  | .unknown => none

/-- The computer's answer. `applied` is what its store has applied. When that
doesn't know the pair, the computer looks at the code's path (`place`), and
then reads forward: `forward` is the state at the end of the sequence, or none
when reading fails. -/
def answer (applied : State) (t : Statement) (asked : Asked) (place : Place)
    (forward : Option State) : Answer :=
  match (applied.verdict t).atOnce with
  | some known => known
  | none =>
    match asked, forward with
    | .codePath, _ => .served
    | .elsewhere, none => .cantTell
    | .elsewhere, some later =>
        ((later.verdict t).atOnce).getD (.notAdmitted (place.ended))

/-- **Data moves for a device that is in, or on a code's own paths.** -/
theorem served_is_in_or_code {applied : State} {t : Statement} {asked : Asked} {place : Place}
    {forward : Option State}
    (h : answer applied t asked place forward = .served) :
    applied.verdict t = .inside ∨ asked = .codePath ∨
      ∃ later, forward = some later ∧ later.verdict t = .inside := by
  unfold answer at h
  cases v : applied.verdict t <;> simp only [v, Verdict.atOnce] at h
  · exact Or.inl rfl
  · cases h
  · cases h
  · cases asked with
    | codePath => exact Or.inr (Or.inl rfl)
    | elsewhere =>
      cases forward with
      | none => cases h
      | some later =>
        refine Or.inr (Or.inr ⟨later, rfl, ?_⟩)
        cases w : later.verdict t <;> simp [w] at h ⊢

/-- **After a stop applies, the device's requests get that answer and nothing
else,** on a code's own paths too. -/
theorem after_a_stop_nothing_else {applied : State} {t : Statement} {k : Kind} {n : Nat}
    (h : applied.verdict t = .stopped k n) (asked : Asked) (place : Place)
    (forward : Option State) :
    answer applied t asked place forward = .stopped k n := by
  simp [answer, h, Verdict.atOnce]

/-- **An admitted person gets in after their invite ended,** whatever is at the
request's path. -/
theorem admitted_gets_in {applied later : State} {t : Statement} {place : Place}
    (unread : applied.verdict t = .unknown)
    (landed : later.verdict t = .inside) :
    answer applied t .elsewhere place (some later) = .served := by
  simp [answer, unread, landed, Verdict.atOnce]

/-- Failing to read forward is never told as a refusal: a join that heard that
its invite ended would delete keys that an approval may have admitted. -/
theorem unread_is_no_refusal {applied : State} {t : Statement} {place : Place}
    (unread : applied.verdict t = .unknown) :
    answer applied t .elsewhere place none = .cantTell := by
  simp [answer, unread, Verdict.atOnce]

/-! ## The way a connection comes

A device connects to the computer itself, or through a relay, which opens a
stream for whoever knows the computer's key. -/

/-- How a device's bytes reach the computer. -/
inductive Via
  | socket | relay
  deriving DecidableEq, Repr

/-- How many seconds a connection has to present a statement. -/
def Via.window : Via → Nat
  | .socket => 10
  | .relay => 30

/-- What a connection stands at. -/
inductive Standing
  | waiting
  /-- The computer ended it, as it presented nothing in time. -/
  | ended
  | answered (a : Answer)
  deriving DecidableEq, Repr

/-- What a connection stands at when it is `age` seconds old. `presented` is when
it presented a statement, with the computer's answer to that, which
`answer` gives and which doesn't depend on the way. -/
def standing (via : Via) (presented : Option (Nat × Answer)) (age : Nat) : Standing :=
  match presented with
  | some (at_, a) =>
      if at_ < via.window then (if at_ ≤ age then .answered a else .waiting)
      else if age < via.window then .waiting else .ended
  | none => if age < via.window then .waiting else .ended

/-- **A stream from a relay gets the answers that a socket gets,** at each
moment, for a statement that a socket takes. -/
theorem relayed_as_socket {at_ : Nat} (a : Answer) (soon : at_ < Via.socket.window) (age : Nat) :
    standing .relay (some (at_, a)) age = standing .socket (some (at_, a)) age := by
  have later : at_ < Via.relay.window := Nat.lt_of_lt_of_le soon (by decide)
  simp [standing, soon, later]

/-- **A stream that presents nothing ends,** so a stranger who knows the
computer's key takes none of the relay's few streams for long. -/
theorem silent_ends (via : Via) {age : Nat} (old : via.window ≤ age) :
    standing via none age = .ended := by
  simp [standing, Nat.not_lt.mpr old]

/-- **A stream that presented a statement in time doesn't end by its age,** so a
pairing and a join wait for a person's approval through the relay as they do on a
socket. -/
theorem presented_outlasts_window {via : Via} {at_ age : Nat} (a : Answer)
    (soon : at_ < via.window) (since : at_ ≤ age) :
    standing via (some (at_, a)) age = .answered a := by
  simp [standing, soon, since]

/-- A pair that a log binds to the statement's member is known from then on,
while no other member registers the statement's device. -/
theorem known_stays {s : State} (g : Good s) {t : Statement} (known : s.knows t = true)
    (log : List Entry)
    (mine : ∀ o, (s.run log).owner t.device = some o → o.1 = t.member) :
    (s.run log).verdict t ≠ .unknown := by
  have pairs : (s.run log).pair t.member = some t.pair ∨
      ((s.run log).retired t.member t.pair).isSome := by
    simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at known
    have base := known.1
    clear mine known
    induction log generalizing s with
    | nil => exact base
    | cons e rest ih =>
      refine ih (good_apply g e) ?_
      rcases base with p | r
      · exact pair_kept p e
      · obtain ⟨n, r⟩ := Option.isSome_iff_exists.mp r
        exact Or.inr (by simp [retired_kept g r e])
  have knows : (s.run log).knows t = true := by
    simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq]
    refine ⟨pairs, ?_⟩
    cases o : (s.run log).owner t.device with
    | none => rfl
    | some o' => simp [mine o' o]
  unfold State.verdict
  rw [ite_eq_left knows]
  split <;> try simp
  split <;> simp

/-- **An approved invite is never told as ended without an admission.** The
approving device lands the admission before it takes the request from the path
and puts the marker there. The computer looks at the path when the sequence is
`log`, and reads forward after, when it is `log ++ more`. If an approval changed
what it saw there, `log` has the admission, and the answer says what became of
it. -/
theorem ended_was_never_admitted {applied : State} {t : Statement} (log more : List Entry)
    (approved : (after log).knows t = true)
    (mine : ∀ o, (after (log ++ more)).owner t.device = some o → o.1 = t.member)
    (place : Place) (ended : Bool) :
    answer applied t .elsewhere place (some (after (log ++ more))) ≠ .notAdmitted ended := by
  have run : after (log ++ more) = (after log).run more := by
    simp [after, State.run, List.foldl_append]
  have never := known_stays (good_after log) approved more (run ▸ mine)
  rw [← run] at never
  unfold answer
  cases v : applied.verdict t <;> simp only [Verdict.atOnce] <;> try simp
  cases w : (after (log ++ more)).verdict t <;> simp [w] at never ⊢

/-- The order the computer doesn't use: read forward, then look at the path. -/
def forwardFirst (forward : State) (t : Statement) (placeAfter : Place) : Answer :=
  ((forward.verdict t).atOnce).getD (.notAdmitted (placeAfter == .marker))

/-- **Counterexample: read forward, then look.** Dan's admission lands, and the
marker with it, after the computer read to the end and before it looked at the
path. It tells his phone that the invite ended. The phone deletes the keys that
the admission let in. -/
theorem forward_first_declines_admitted :
    let before := [Entry.admit 1 10 100]
    let dan : Statement := ⟨2, 20, 200⟩
    forwardFirst (after before) dan .marker = .notAdmitted true ∧
      (after (before ++ [.admit 2 20 200])).verdict dan = .inside := by
  decide

/-! ## A member's replaced keys -/

/-- **A lost reply shuts nobody out.** Device `d` replaces its member's pair `p`
with `q`, which it kept, and hears nothing back. Its statement under `p` is told
that the keys are old, which records no stop, and the one under `q` is let in. -/
theorem replacing_device_keeps_its_way_in {s : State} (g : Good s) {m p q d : Nat} {o : Nat}
    (current : s.verdict ⟨m, p, d⟩ = .inside) (registered : s.owner d = some (m, o))
    (counts : s.counts (.replaceKeys m q d) = true) :
    (s.apply (.replaceKeys m q d)).verdict ⟨m, p, d⟩ = .oldKeys ∧
      (s.apply (.replaceKeys m q d)).verdict ⟨m, q, d⟩ = .inside := by
  have before := g.addedBefore d _ registered
  unfold State.verdict at current
  split at current
  case isFalse => cases current
  rename_i known
  simp only [State.knows, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at known
  split at current <;> try cases current
  · rename_i st rm rt
    have cur : s.pair m = some p := by
      rcases known.1 with h | h
      · exact h
      · simp only at h rt; simp [rt] at h
    simp only at st rm
    simp only [State.counts, State.active, Bool.and_eq_true, Option.isNone_iff_eq_none,
      bne_iff_ne] at counts
    have c : s.counts (.replaceKeys m q d) = true := by
      simp [State.counts, State.active, counts]
    have ne : ¬ p = q := by
      intro h; exact counts.1.2 (h ▸ cur)
    constructor
    · simp [State.verdict, State.knows, State.apply, c, State.effect, cur, registered, st, rm,
        before]
    · simp [State.verdict, State.knows, State.apply, c, State.effect, cur, registered, st, rm, ne,
        counts.1.1.2]
  · split at current <;> cases current

/-! ## The device that keeps the store -/

/-- The device that keeps the store is stopped by its member's new keys, or not
at all. -/
def KeeperStays (s : State) : Prop :=
  ∀ d, s.keeper = some d →
    (∀ k n, s.stop d = some (k, n) → k = .keys) ∧
      ∀ o, s.owner d = some o → s.removed o.1 = none

theorem keeper_stays_apply {s : State} (g : Good s) (h : KeeperStays s) (e : Entry) :
    KeeperStays (s.apply e) := by
  unfold State.apply
  by_cases c : s.counts e = true
  case neg => rw [ite_eq_right c]; exact h
  rw [ite_eq_left c]
  intro d keeps
  cases e with
  | other => exact h d keeps
  | admit m p d' =>
    simp only [State.counts, Bool.and_eq_true, Option.isNone_iff_eq_none] at c
    refine ⟨(h d keeps).1, ?_⟩
    intro o ho
    simp only [State.effect] at ho
    split at ho
    · cases ho; exact c.1.2
    · exact (h d keeps).2 o ho
  | register m d' replaces keeps' =>
    simp only [State.counts, State.active, Bool.and_eq_true, Option.isNone_iff_eq_none] at c
    simp only [State.effect] at keeps ⊢
    by_cases e : d = d'
    · subst e
      have none_ : s.stop d = none := by
        cases st : s.stop d with
        | none => rfl
        | some k => have := g.stopOwned d k st; simp [c.1.2] at this
      refine ⟨?_, ?_⟩
      · intro k n st; simp [c.1.2, none_] at st
      · intro o ho; simp at ho; subst ho; exact c.1.1.2
    · have other : keeps' = false ∧ s.keeper = some d := by
        cases k : keeps' with
        | true => simp [k] at keeps; exact absurd keeps.symm e
        | false => simp [k] at keeps; exact ⟨rfl, keeps⟩
      have kept := other.2
      have named : ¬ replaces = some d := by
        intro r; have := c.2; simp [other.1, kept, r] at this
      refine ⟨?_, ?_⟩
      · intro k n st
        split at st
        · unfold first at st
          cases b : s.stop d with
          | some k' => simp [b] at st; exact (h d kept).1 k n (by rw [b, st])
          | none => rename_i a; exact absurd a.1 named
        · exact (h d kept).1 k n st
      · intro o ho; rw [ite_eq_right e] at ho; exact (h d kept).2 o ho
  | removeDevice d' =>
    simp only [State.counts, Bool.and_eq_true, bne_iff_ne] at c
    have ne : ¬ d = d' := fun e => c.2 (e ▸ keeps)
    refine ⟨?_, (h d keeps).2⟩
    intro k n st
    simp only [State.effect, ite_eq_right ne] at st
    exact (h d keeps).1 k n st
  | removeMember m =>
    simp only [State.counts, State.keepsStore, Bool.and_eq_true] at c
    have keeps' : s.keeper = some d := keeps
    have other : ∀ o, s.owner d = some o → ¬ o.1 = m := by
      intro o ho e; have := c.2; simp [keeps', ho, e] at this
    refine ⟨?_, ?_⟩
    · intro k n st
      simp only [State.effect] at st
      split at st
      · rename_i a
        cases ow : s.owner d with
        | none => simp [ow] at a
        | some o => simp [ow] at a; exact absurd a (other o ow)
      · exact (h d keeps).1 k n st
    · intro o ho
      simp only [State.effect]
      rw [ite_eq_right (other o ho)]
      exact (h d keeps).2 o ho
  | replaceKeys m p author =>
    refine ⟨?_, (h d keeps).2⟩
    intro k n st
    simp only [State.effect] at st
    split at st
    · unfold first at st
      cases b : s.stop d with
      | some k' => simp [b] at st; exact (h d keeps).1 k n (by rw [b, st])
      | none => simp [b] at st; exact st.1.symm
    · exact (h d keeps).1 k n st

theorem keeper_stays (log : List Entry) : KeeperStays (after log) := by
  suffices ∀ s, Good s → KeeperStays s → KeeperStays (s.run log) from
    this _ good_start (by intro d h; simp [State.start] at h)
  induction log with
  | nil => intro s _ h; exact h
  | cons e _ ih => intro s g h; exact ih _ (good_apply g e) (keeper_stays_apply g h e)

/-- **Nobody removes the device that keeps the store, or its member.** In each
history the keeping device is stopped by its member's new keys, or not at all,
and its member is active. A reset or a restore there registers a new device id,
which keeps the store from then on. -/
theorem keeper_never_removed (log : List Entry) {d : Nat} (keeps : (after log).keeper = some d) :
    (∀ k n, (after log).stop d = some (k, n) → k = .keys) ∧
      ∀ o, (after log).owner d = some o → (after log).removed o.1 = none :=
  keeper_stays log d keeps

/-! ## A device that is told of its stop -/

/-- What the device's journal knows of the operation's claim. -/
inductive Claimed
  /-- It sent none, or each one it sent is settled as lost. -/
  | none
  /-- The claim is settled as landed at this slot. -/
  | landed (slot : Nat)
  /-- It sent one at this slot, past what it applied, and never settled it. -/
  | open (slot : Nat)
  deriving DecidableEq, Repr

inductive Outcome
  | landed (slot : Nat)
  /-- Nothing of it landed. -/
  | stopped
  /-- It may have landed in a slot that the device didn't read. -/
  | unread
  deriving DecidableEq, Repr

/-- How the device ends an operation of its own when it is told of its stop. -/
def told : Claimed → Outcome
  | .none => .stopped
  | .landed n => .landed n
  | .open _ => .unread

/-- What is true of the operation in storage: the slot that has it, if one
does. A journal never loses a claim it sent (`ClaimJournal`). -/
def Truthful (c : Claimed) (stored : Option Nat) : Prop :=
  match c with
  | .none => stored = Option.none
  | .landed n => stored = some n
  | .open n => stored = Option.none ∨ stored = some n

/-- What an outcome says of storage. -/
def Outcome.says : Outcome → Option Nat → Prop
  | .landed n, stored => stored = some n
  | .stopped, stored => stored = none
  | .unread, _ => True

/-- **The outcome of a told stop is true,** whatever the unread slots have. -/
theorem told_outcome_true {c : Claimed} {stored : Option Nat} (h : Truthful c stored) :
    (told c).says stored := by
  cases c <;> simp_all [Truthful, told, Outcome.says]

/-- **Counterexample: ending each as stopped.** An open claim that landed in an
unread slot would be reported as one of which nothing landed. -/
theorem stopped_for_open_claim_is_false :
    ∃ c stored, Truthful c stored ∧ ¬ Outcome.stopped.says stored :=
  ⟨.open 41, some 41, Or.inr rfl, by simp [Outcome.says]⟩

end CovenSequence.ComputerAccess
