/-!
# What devices rewrite in the saved restore code (coven.md §13.1)

A person's saved restore code carries two things that change while the code's
member keys stay, and each of their devices rewrites both:

- **The store's name**, with the slot that set it: slot 1 for the name chosen
  at creation, or a rename's slot. A device rewrites the name as it opens the
  store or applies a rename, but only when its own slot is later than the
  entry's (`follow_name`).
- **The addresses of the computer that keeps the store**, with the list's
  number, which rises with each change the computer makes, and whether the list
  is full: a code with too little room leaves some addresses out. A device
  rewrites the list as the computer tells it one and as it opens the store, but
  only when its list has a higher number, or is the full one of the entry's
  number (`follow_addresses`). A device's own record takes a told list by the
  same rule (`later`), since two connections can deliver lists out of order.

A rewrite never creates an absent entry, and keeps the code the entry holds;
only setup, joining, restoring, resetting and member-key replacement save a code
over a readable one. Devices fall behind and write in any order.

`saved_latest`: however many devices write, in whatever order, the entry ends
with the latest slot any of them saw and that slot's name, so it never goes
back to a name a device has moved past (`never_back`). `told_latest`: a record,
and so an entry (`addresses_latest`), ends with the highest list any device
wrote, a full one before an incomplete one of its number
(`incomplete_keeps_full`). A computer whose folder was restored from a backup
has an earlier number again, so a device says which list it has, and the computer
goes above that number (`outnumber_heard`). `rewrites_keep_code`: both kinds of rewrites, mixed
in any order, leave the code the entry started with. `absent_stays`: a forgotten
entry stays forgotten. `slotless_puts_back` is the counterexample: without the
slot, a device that opens while behind puts back the old name, and
`unnumbered_puts_back` says the same of a list without its number.
`overwrite_puts_back_code` is the other: a rewrite that saves the device's own
code puts back a code the person's other device has replaced.
-/
namespace CovenSequence.SavedName

variable {Name Code Places : Type}

/-! ## A computer's list of addresses -/

/-- What a computer told of its addresses: the list's number, whether the list
is full, and the addresses themselves. -/
structure Told (Places : Type) where
  number : Nat
  full : Bool
  places : Places
  deriving DecidableEq

/-- The order of lists: by number, and a full one after an incomplete one of
its number. -/
def Told.rank (told : Told Places) : Nat := 2 * told.number + told.full.toNat

/-- A device that has `old` hears `new`, and keeps the later of them. -/
def later (old new : Told Places) : Told Places := if old.rank < new.rank then new else old

/-- **A list replaces another by a higher number, or as the full list of a
number whose incomplete one is there, and no other way.** -/
theorem replaces_iff (old new : Told Places) :
    old.rank < new.rank ↔
      old.number < new.number ∨ (old.number = new.number ∧ old.full = false ∧ new.full = true) := by
  unfold Told.rank
  cases old.full <;> cases new.full <;> simp <;> omega

/-- **An incomplete list never replaces the full one of its number.** -/
theorem incomplete_keeps_full (old new : Told Places) (same : old.number = new.number)
    (full : old.full = true) : later old new = old := by
  have : ¬ old.rank < new.rank := by rw [replaces_iff]; simp [same, full]
  simp [later, this]

/-- **The full list replaces an incomplete one of its number.** -/
theorem full_replaces_incomplete (old new : Told Places) (same : old.number = new.number)
    (incomplete : old.full = false) (full : new.full = true) : later old new = new := by
  have : old.rank < new.rank := by rw [replaces_iff]; simp [same, incomplete, full]
  simp [later, this]

theorem later_rank (old new : Told Places) : (later old new).rank = max old.rank new.rank := by
  unfold later; split <;> omega

/-- **Lists heard in any order end at the highest.** The record's rank is the
highest of those heard, and the record is one of them, or the one it began
with. -/
theorem told_latest (start : Told Places) : ∀ heard : List (Told Places),
    (heard.foldl later start).rank = (heard.map Told.rank).foldl max start.rank ∧
      heard.foldl later start ∈ start :: heard := by
  intro heard
  induction heard generalizing start with
  | nil => simp
  | cons new rest ih =>
    obtain ⟨rank, among⟩ := ih (later start new)
    refine ⟨by simpa [later_rank] using rank, ?_⟩
    simp only [List.foldl_cons]
    rcases List.mem_cons.mp among with same | among
    · rw [same]; unfold later; split <;> simp
    · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ among)

/-- The computer that tells `told` hears from a device that the device has
`known`, as it does after its folder went back to a backup. It keeps its own
list where the device has that one or takes it, and otherwise gives its
addresses the number after the device's. -/
def outnumber [DecidableEq Places] (told known : Told Places) : Told Places :=
  if known = told ∨ known.rank < told.rank then told else { told with number := known.number + 1 }

/-- **A device that says which list it has ends with the computer's addresses**,
whatever its list and its number are. -/
theorem outnumber_heard [DecidableEq Places] (told known : Told Places) :
    later known (outnumber told known) = outnumber told known ∧
      (outnumber told known).places = told.places := by
  unfold outnumber
  split
  · rename_i has
    rcases has with same | less
    · simp [later, same]
    · simp [later, less]
  · have : known.rank < ({ told with number := known.number + 1 } : Told Places).rank := by
      unfold Told.rank; cases known.full <;> cases told.full <;> simp <;> omega
    simp [later, this]

/-- **The computer's list never goes back by this**: a device that has its
earlier list takes the new one. -/
theorem outnumber_rises [DecidableEq Places] (told known : Told Places) :
    outnumber told known = told ∨ told.rank < (outnumber told known).rank := by
  unfold outnumber
  split
  · exact Or.inl rfl
  · rename_i neither
    right
    have : ¬ known.rank < told.rank := fun less => neither (Or.inr less)
    unfold Told.rank at *
    revert this
    cases known.full <;> cases told.full <;> simp <;> omega

/-- Without this, a computer whose folder went back tells its new addresses as
list 2, and a device that has list 3 from before keeps the old ones. -/
theorem restored_computer_unheard :
    later (⟨3, true, "before"⟩ : Told String) ⟨2, true, "now"⟩ = ⟨3, true, "before"⟩ := by
  decide

/-! ## The entry -/

/-- A saved entry: the store's name, the slot that set it, the restore code with
its member keys, and the addresses in the code, if it has any. -/
structure Entry (Name Code Places : Type) where
  slot : Nat
  name : Name
  code : Code
  told : Option (Told Places)
  deriving DecidableEq

/-- A device that has applied through the slot setting `name` rewrites the
entry: only a later slot replaces it, and an absent entry stays absent. It
writes the name and slot and keeps the rest of the entry. -/
def rewrite : Option (Entry Name Code Places) → Nat → Name → Option (Entry Name Code Places)
  | none, _, _ => none
  | some e, slot, name => if e.slot < slot then some { e with slot, name } else some e

/-- A device rewrites the addresses in the entry's code to `told`, which is its
list cut to the entry's room, and so incomplete where some were left out. An
absent entry stays absent, and the rest of the entry stays. -/
def readdress : Option (Entry Name Code Places) → Told Places → Option (Entry Name Code Places)
  | none, _ => none
  | some e, told => some { e with told := some ((e.told.map (later · told)).getD told) }

theorem absent_stays (slot : Nat) (name : Name) (told : Told Places) :
    rewrite (none : Option (Entry Name Code Places)) slot name = none ∧
      readdress (none : Option (Entry Name Code Places)) told = none := ⟨rfl, rfl⟩

theorem never_back (e : Entry Name Code Places) (slot : Nat) (name : Name) :
    ∃ e', rewrite (some e) slot name = some e' ∧ e.slot ≤ e'.slot := by
  by_cases h : e.slot < slot
  · exact ⟨{ e with slot, name }, by simp [rewrite, h], by dsimp only; omega⟩
  · exact ⟨e, by simp [rewrite, h], Nat.le_refl _⟩

/-- **A name rewrite keeps the code the entry holds, and its addresses.** -/
theorem rewrite_keeps_code (e : Entry Name Code Places) (slot : Nat) (name : Name) :
    (rewrite (some e) slot name).map (fun e => (e.code, e.told)) = some (e.code, e.told) := by
  by_cases h : e.slot < slot <;> simp [rewrite, h]

/-- **A rewrite of the addresses keeps the entry's member keys, its name and the
name's slot.** -/
theorem readdress_keeps_code (e : Entry Name Code Places) (told : Told Places) :
    (readdress (some e) told).map (fun e => (e.code, e.slot, e.name)) =
      some (e.code, e.slot, e.name) := rfl

/-- Devices' rewrites in order, each with the slot it had reached; the name a
slot set is `nameAt` that slot. -/
def rewrites (nameAt : Nat → Name) (start : Option (Entry Name Code Places)) (slots : List Nat) :
    Option (Entry Name Code Places) :=
  slots.foldl (fun e s => rewrite e s (nameAt s)) start

/-- **The entry keeps the latest name.** Starting from an entry set at slot
`s0`, rewrites in any order leave the latest slot among them and its name. -/
theorem saved_latest (nameAt : Nat → Name) (code : Code) (told : Option (Told Places))
    (s0 : Nat) : ∀ slots : List Nat, rewrites nameAt (some ⟨s0, nameAt s0, code, told⟩) slots =
      some ⟨slots.foldl max s0, nameAt (slots.foldl max s0), code, told⟩ := by
  intro slots
  induction slots generalizing s0 with
  | nil => rfl
  | cons s rest ih =>
    simp only [rewrites, List.foldl_cons]
    by_cases h : s0 < s
    · have : rewrite (some ⟨s0, nameAt s0, code, told⟩) s (nameAt s) =
          some ⟨s, nameAt s, code, told⟩ := by simp [rewrite, h]
      rw [this, show max s0 s = s by omega]
      exact ih s
    · have : rewrite (some ⟨s0, nameAt s0, code, told⟩) s (nameAt s) =
          some ⟨s0, nameAt s0, code, told⟩ := by simp [rewrite, h]
      rw [this, show max s0 s = s0 by omega]
      exact ih s0

/-- **The entry keeps the highest list.** Starting from an entry with the list
`start`, rewrites in any order leave what a record that heard the same lists
has (`told_latest`). -/
theorem addresses_latest (e : Entry Name Code Places) (start : Told Places) :
    ∀ lists : List (Told Places), lists.foldl readdress (some { e with told := some start }) =
      some { e with told := some (lists.foldl later start) } := by
  intro lists
  induction lists generalizing start with
  | nil => rfl
  | cons told rest ih => simpa [readdress] using ih (later start told)

/-- One device's rewrite: of the name, or of the addresses. -/
inductive Write (Name Places : Type) where
  | name (slot : Nat) (name : Name)
  | addresses (told : Told Places)

def apply (e : Option (Entry Name Code Places)) : Write Name Places → Option (Entry Name Code Places)
  | .name slot name => rewrite e slot name
  | .addresses told => readdress e told

/-- **However many devices rewrite the name and the addresses, in whatever order,
the entry keeps the code it started with.** -/
theorem rewrites_keep_code (e : Entry Name Code Places) :
    ∀ writes : List (Write Name Places),
      (writes.foldl apply (some e)).map (·.code) = some e.code := by
  intro writes
  induction writes generalizing e with
  | nil => rfl
  | cons write rest ih =>
    simp only [List.foldl_cons]
    cases write with
    | addresses told => exact ih _
    | name slot name =>
      by_cases h : e.slot < slot
      · simpa [apply, rewrite, h] using ih { e with slot, name }
      · simpa [apply, rewrite, h] using ih e

/-! ## Counterexamples -/

/-- Rewriting without the slot: whichever device writes last wins. -/
def overwrite (_ : Option (Entry Name Code Places)) (slot : Nat) (name : Name) (code : Code)
    (told : Option (Told Places)) : Option (Entry Name Code Places) :=
  some ⟨slot, name, code, told⟩

/-- **Counterexample: no slot.** Ana's laptop saves Family, from Ben's rename at
slot 41. Her phone, still behind at slot 1, then opens Household. Overwriting
puts Household back; comparing slots keeps Family. -/
theorem slotless_puts_back :
    let nameAt := fun s => if s = 41 then "Family" else "Household"
    let start : Option (Entry String Nat String) := some ⟨1, "Household", 0, none⟩
    ((overwrite (overwrite start 41 (nameAt 41) 0 none) 1 (nameAt 1) 0 none).map (·.name)) =
      some "Household" ∧
    ((rewrite (rewrite start 41 (nameAt 41)) 1 (nameAt 1)).map (·.name)) = some "Family" := by
  decide

/-- **Counterexample: no number.** Ana's computer moved from .20 to .31, list 5.
Her laptop heard so and saved it. Her phone, away since list 4, then opens the
store. Saving whatever a device has puts .20 back; comparing numbers keeps
.31. -/
theorem unnumbered_puts_back :
    let start : Option (Entry String Nat String) :=
      some ⟨1, "Household", 0, some ⟨4, true, ".20"⟩⟩
    let moved : Told String := ⟨5, true, ".31"⟩
    let behind : Told String := ⟨4, true, ".20"⟩
    ((overwrite (readdress start moved) 1 "Household" 0 (some behind)).bind (·.told)).map
      (·.places) = some ".20" ∧
    ((readdress (readdress start moved) behind).bind (·.told)).map (·.places) = some ".31" := by
  decide

/-- **Counterexample: a rewrite that saves the device's own code.** Ana's phone
replaced her member keys and saved code 2. Her laptop, still holding code 1,
then hears of a rename and of a moved computer, and rewrites the entry. Writing
its own code puts code 1 back; rewriting the name or the addresses keeps
code 2. -/
theorem overwrite_puts_back_code :
    let start : Option (Entry String Nat String) := some ⟨1, "Household", 2, none⟩
    ((overwrite start 41 "Family" 1 none).map (·.code)) = some 1 ∧
    ((rewrite start 41 "Family").map (·.code)) = some 2 ∧
    ((readdress start ⟨5, true, ".31"⟩).map (·.code)) = some 2 := by
  decide

end CovenSequence.SavedName
