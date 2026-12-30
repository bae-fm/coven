import CovenStorage.Files

namespace CovenStorage.UnreferencedFiles

open CovenStorage.Files

/-! §17.2: the list a device keeps of the files whose records its own write
is to delete. An unnamed record is one that no row references.

Proved here: a list that equals the unnamed records still equals them after
each transaction, and after each run of transactions, where a transaction adds
the files whose last reference went and the files whose record arrived;
without the files whose record arrived it doesn't; and a device that settles
from such a list has no unnamed record left in the audiences that take its
write. -/

/-- A device's records and references, as the file model holds them, and its
list. -/
structure Device where
  files : State
  list : List Nat

/-- `id`'s record is here and no row references it. -/
def Unnamed (s : State) (id : Nat) : Prop := s.known id = true ∧ s.referenced id = false

/-- The list holds the unnamed records of this device and no other file. -/
def Listed (d : Device) : Prop := ∀ id, id ∈ d.list ↔ Unnamed d.files id

/-- One transaction: it replaces the records and the references with those of
`after`, adds `added` to the list, and then removes each file that a reference
names or whose record is gone. -/
def commit (d : Device) (after : State) (added : List Nat) : Device :=
  ⟨after, (added ++ d.list).filter fun id => after.known id && !after.referenced id⟩

/-- The files whose last reference went. -/
def released (before after : State) : List Nat :=
  (before.refs.map (·.2)).filter fun id => !after.referenced id

/-- The files whose record arrived. -/
def arrived (before after : State) : List Nat :=
  (after.records.map (·.id)).filter fun id => !before.known id

/-- §17.2: each transaction that installs records or changes references,
whether a slot's, a load's or a migration's. -/
def transaction (d : Device) (after : State) : Device :=
  commit d after (released d.files after ++ arrived d.files after)

def run (d : Device) (afters : List State) : Device := afters.foldl transaction d

theorem listed_transaction (d : Device) (after : State) (h : Listed d) :
    Listed (transaction d after) := by
  intro id
  simp only [transaction, commit, Unnamed, List.mem_filter, List.mem_append,
    Bool.and_eq_true, Bool.not_eq_true']
  constructor
  · exact fun hin => hin.2
  · rintro ⟨hknown, hnone⟩
    refine ⟨?_, hknown, hnone⟩
    cases hbefore : d.files.known id with
    | false =>
      refine Or.inl (Or.inr ?_)
      obtain ⟨rec, hrec, hid⟩ := List.any_eq_true.mp hknown
      exact List.mem_filter.mpr
        ⟨List.mem_map.mpr ⟨rec, hrec, beq_iff_eq.mp hid⟩, by simp [hbefore]⟩
    | true =>
      cases href : d.files.referenced id with
      | false => exact Or.inr ((h id).mpr ⟨hbefore, href⟩)
      | true =>
        refine Or.inl (Or.inl ?_)
        obtain ⟨pair, hpair, hid⟩ := List.any_eq_true.mp href
        exact List.mem_filter.mpr
          ⟨List.mem_map.mpr ⟨pair, hpair, beq_iff_eq.mp hid⟩, by simp [hnone]⟩

theorem listed_run (d : Device) (afters : List State) (h : Listed d) :
    Listed (run d afters) := by
  induction afters generalizing d with
  | nil => exact h
  | cons after rest ih => exact ih (transaction d after) (listed_transaction d after h)

/-- A new device, with no record, and a load that gives it record 1 and no
reference to it. -/
def newDevice : State := ⟨0, [], [], [], [], [], [], 0⟩

def loaded : State := { newDevice with records := [⟨1, 5, none, .device 1⟩] }

/-- Adding only the files whose last reference went leaves the loaded record
out of the list. -/
theorem arrived_record_needed :
    Listed ⟨newDevice, []⟩ ∧
      ¬ Listed (commit ⟨newDevice, []⟩ loaded (released newDevice loaded)) := by
  constructor
  · intro id
    simp [Unnamed, State.known, newDevice]
  · intro h
    have hin := (h 1).mpr ⟨by decide, by decide⟩
    exact absurd hin (by decide)

/-- §17.2: the write that settles this device's list, in the audiences that
take it: `accepted` is the records of those audiences. -/
def settleListed (d : Device) (accepted : List Nat) : State :=
  settle d.files (d.list.filter accepted.contains)

theorem drop_all_refs (ids : List Nat) (s : State) : (ids.foldl drop s).refs = s.refs := by
  induction ids generalizing s with
  | nil => rfl
  | cons id rest ih => exact (ih (drop s id)).trans (drop_parts s id).2.2.2.1

theorem settle_refs (s : State) (accepted : List Nat) : (settle s accepted).refs = s.refs := by
  unfold settle
  split
  · rfl
  · exact drop_all_refs _ s

theorem settle_records_sub (s : State) (accepted : List Nat) (rec : Record)
    (h : rec ∈ (settle s accepted).records) : rec ∈ s.records := by
  unfold settle at h
  split at h
  · exact h
  · exact ((drop_all_records _ s rec).mp h).1

theorem settling_leaves_none_unnamed (d : Device) (h : Listed d) (accepted : List Nat)
    (id : Nat) (haccepted : id ∈ accepted) : ¬ Unnamed (settleListed d accepted) id := by
  rintro ⟨hknown, hnone⟩
  unfold settleListed at hknown hnone
  have hnone' : d.files.referenced id = false := by
    simpa only [State.referenced, settle_refs] using hnone
  have hknown' : d.files.known id = true := by
    obtain ⟨rec, hrec, hid⟩ := List.any_eq_true.mp hknown
    exact List.any_eq_true.mpr ⟨rec, settle_records_sub _ _ rec hrec, hid⟩
  have hlisted : id ∈ d.list.filter accepted.contains :=
    List.mem_filter.mpr
      ⟨(h id).mpr ⟨hknown', hnone'⟩, List.contains_iff_mem.mpr haccepted⟩
  rw [settle_deletes_unreferenced d.files _ id hlisted hnone'] at hknown
  exact Bool.false_ne_true hknown

end CovenStorage.UnreferencedFiles
