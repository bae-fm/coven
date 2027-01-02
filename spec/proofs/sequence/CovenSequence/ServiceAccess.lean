import CovenSequence.ComputerAccess
/-!
# Whom a storage service lets in (§14.2, §20.11)

A storage service can't read an entry of the store's sequence. The device that
creates a slot tells it what the slot's entry changes of who belongs to the
store. The service applies that to its roster in the step that creates the slot.

A slot below the floor gets deleted, and its path is empty from then on. A
request that the network kept can still arrive. So the service keeps the number
of the last slot that was ever created, and creates the next one or none.

* `roster_is_history`: the roster is the one that the entries of the slots give,
  each applied once and in order, as each device of the store applies them.
* `what_was_read_is_in_the_log`: a slot that a device read keeps its entry in
  that history, also after the slot is deleted.
* `late_copy_makes_an_admin_again`: the counterexample for a service that
  creates a slot wherever the path is empty.
* `removal_stops_at_once`: the step that creates a removal's slot stops the
  device. `ComputerAccess.registered_stop_never_changes` says that it stays
  stopped.
* `both_pairs_keep_the_way_in`: a device that replaces its member's keys, and
  signs with the old pair and the new one, is in before and after.
-/
namespace CovenSequence.ServiceAccess

open ComputerAccess (Entry State Statement Verdict Good)

/-- What the creating device tells of a slot's entry: whom it admits,
registers, removes or gives keys, and the role it gives a member. -/
structure Change where
  entry : Entry
  role : Option (Nat × Bool)
  deriving DecidableEq, Repr

/-- Who belongs to the store, and which members are admins. -/
structure Roster where
  access : State
  admin : Nat → Bool

def Roster.start : Roster := ⟨State.start, fun _ => false⟩

/-- Apply the change of the next slot. One that history refuses changes
nothing. -/
def Roster.apply (r : Roster) (c : Change) : Roster :=
  { access := r.access.apply c.entry
    admin := fun m =>
      match c.role with
      | some (n, admin) =>
          if r.access.counts c.entry ∧ m = n then admin else r.admin m
      | none => r.admin m }

/-- The roster that each device computes from the entries it reads. -/
def history (log : List Change) : Roster := log.foldl Roster.apply Roster.start

/-- A request that reaches the service. A copy of one that it answered can come
at each later time. -/
inductive Request
  | create (slot : Nat) (c : Change)
  | delete (slot : Nat)
  deriving DecidableEq, Repr

structure Service where
  roster : Roster
  /-- The number of the last slot that was ever created. -/
  last : Nat
  /-- The slots in storage. -/
  stored : Nat → Option Change
  /-- Each slot that was created, in order. The service doesn't keep it: it is
  here for what the theorems say. -/
  log : List Change

def Service.start : Service := ⟨Roster.start, 0, fun _ => none, []⟩

def Service.put (s : Service) (n : Nat) (c : Change) : Service :=
  { roster := s.roster.apply c
    last := n
    stored := fun x => if x = n then some c else s.stored x
    log := s.log ++ [c] }

def Service.remove (s : Service) (n : Nat) : Service :=
  { s with stored := fun x => if x = n then none else s.stored x }

/-- The service's step: it creates the slot after the last one. -/
def Service.take (s : Service) : Request → Service
  | .create n c => if n = s.last + 1 then s.put n c else s
  | .delete n => s.remove n

def Service.run (s : Service) (requests : List Request) : Service :=
  requests.foldl Service.take s

/-- What each reachable state keeps. -/
structure Kept (s : Service) : Prop where
  roster : s.roster = history s.log
  last : s.last = s.log.length
  stored : ∀ n c, s.stored n = some c → 0 < n ∧ s.log[n - 1]? = some c

theorem kept_start : Kept Service.start :=
  ⟨rfl, rfl, by intro n c h; simp [Service.start] at h⟩

theorem kept_take {s : Service} (k : Kept s) (r : Request) : Kept (s.take r) := by
  cases r with
  | delete n =>
    refine ⟨k.roster, k.last, ?_⟩
    intro x c h
    simp only [Service.take, Service.remove] at h ⊢
    split at h
    · cases h
    · exact k.stored x c h
  | create n c =>
    unfold Service.take
    by_cases next : n = s.last + 1
    · simp only [next, ite_true]
      refine ⟨?_, ?_, ?_⟩
      · simp [Service.put, history, List.foldl_append, k.roster]
      · simp [Service.put, k.last]
      · intro x c' h
        simp only [Service.put] at h ⊢
        split at h
        · rename_i e; subst e; cases h
          exact ⟨by omega, by simp [k.last]⟩
        · have ⟨pos, old⟩ := k.stored x c' h
          refine ⟨pos, ?_⟩
          have short := (List.getElem?_eq_some_iff.mp old).1
          rw [List.getElem?_append_left short]; exact old
    · simp only [next, ite_false]; exact k

theorem kept_run {s : Service} (k : Kept s) (rs : List Request) : Kept (s.run rs) := by
  induction rs generalizing s with
  | nil => exact k
  | cons r _ ih => exact ih (kept_take k r)

/-- **The roster is the history's.** Whichever requests arrive, in whichever
order and however often, the service's roster is the one that the entries of the
created slots give, each applied once. -/
theorem roster_is_history (rs : List Request) :
    (Service.start.run rs).roster = history (Service.start.run rs).log :=
  (kept_run kept_start rs).roster

theorem log_grows (s : Service) (rs : List Request) : s.log <+: (s.run rs).log := by
  induction rs generalizing s with
  | nil => exact List.prefix_refl _
  | cons r _ ih =>
    refine List.IsPrefix.trans ?_ (ih (s.take r))
    cases r with
    | delete n => exact List.prefix_refl _
    | create n c =>
      unfold Service.take
      by_cases next : n = s.last + 1
      · simp only [next, ite_true]; exact List.prefix_append _ _
      · simp only [next, ite_false]; exact List.prefix_refl _

/-- **What a device read stays the history.** The entry that a device read from
slot `n` is the `n`th of the log from then on, whatever arrives later. -/
theorem what_was_read_is_in_the_log (rs more : List Request) {n : Nat} {c : Change}
    (read : (Service.start.run rs).stored n = some c) :
    ((Service.start.run rs).run more).log[n - 1]? = some c := by
  have old := ((kept_run kept_start rs).stored n c read).2
  obtain ⟨rest, grown⟩ := log_grows (Service.start.run rs) more
  have short := (List.getElem?_eq_some_iff.mp old).1
  rw [← grown, List.getElem?_append_left short]; exact old

/-- The step that the service doesn't take: it creates a slot wherever the path
is empty. -/
def Service.takeEmpty (s : Service) : Request → Service
  | .create n c => if (s.stored n).isNone then s.put n c else s
  | .delete n => s.remove n

/-- **Counterexample: an empty path is enough.** Slot 3 makes Ben an admin, and
slot 4 takes the role back. Slot 3 is below the floor and gets deleted. A late
copy of the request that created it arrives, and makes Ben an admin again at the
service, which then lets him remove each other member. -/
theorem late_copy_makes_an_admin_again :
    let ana : Change := ⟨.admit 1 10 100, some (1, true)⟩
    let ben : Change := ⟨.admit 2 20 200, some (2, false)⟩
    let promote : Change := ⟨.other, some (2, true)⟩
    let demote : Change := ⟨.other, some (2, false)⟩
    let requests : List Request :=
      [.create 1 ana, .create 2 ben, .create 3 promote, .create 4 demote, .delete 3,
        .create 3 promote]
    (requests.foldl Service.takeEmpty Service.start).roster.admin 2 = true ∧
      (history [ana, ben, promote, demote]).admin 2 = false ∧
      (Service.start.run requests).roster.admin 2 = false := by
  decide

/-- **A removal stops its device in the step that creates its slot.** -/
theorem removal_stops_at_once {s : Service} {t : Statement} (c : Change)
    (removes : c.entry = .removeDevice t.device)
    (known : s.roster.access.knows t = true)
    (registered : (s.roster.access.owner t.device).isSome)
    (going : s.roster.access.stop t.device = none)
    (kept : s.roster.access.keeper = none) :
    (s.take (.create (s.last + 1) c)).roster.access.verdict t =
      .stopped .device s.roster.access.next := by
  have counts : s.roster.access.counts (.removeDevice t.device) = true := by
    simp [State.counts, registered, kept]
  have knows : (s.roster.access.apply (.removeDevice t.device)).knows t = true := by
    simpa [State.apply, counts, State.effect, State.knows] using known
  have stop : (s.roster.access.apply (.removeDevice t.device)).stop t.device =
      some (.device, s.roster.access.next) := by
    simp [State.apply, counts, State.effect, going, ComputerAccess.first]
  simp [Service.take, Service.put, Roster.apply, removes, State.verdict, knows, stop]

/-- What the service says of a device that signs with more than one pair: it is
in if one of them lets it in. -/
def inside (s : State) (statements : List Statement) : Bool :=
  statements.any (fun t => s.verdict t == .inside)

/-- **A device that replaces its member's keys keeps its way in.** It saves the
new pair first, and signs with both until the replacement is confirmed. Before
the slot is created the old pair lets it in, and after it the new one does, so a
lost reply shuts it out in neither case. -/
theorem both_pairs_keep_the_way_in {s : State} (g : Good s) {m p q d : Nat} {o : Nat}
    (current : s.verdict ⟨m, p, d⟩ = .inside) (registered : s.owner d = some (m, o))
    (counts : s.counts (.replaceKeys m q d) = true) :
    inside s [⟨m, p, d⟩, ⟨m, q, d⟩] = true ∧
      inside (s.apply (.replaceKeys m q d)) [⟨m, p, d⟩, ⟨m, q, d⟩] = true := by
  have after := ComputerAccess.replacing_device_keeps_its_way_in g current registered counts
  simp [inside, current, after.1, after.2]

end CovenSequence.ServiceAccess
