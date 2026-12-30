import CovenMerge.ForgetEdits

/-!
# Judging a source from the row's record

A device judges each source a write names (§9.5): it counts when its change
was accepted, and hadn't stopped being current within what the write's author
had read. This file proves that the row's own record decides this, with no
stored copy of the change:

* a write *holds* something of the row while it sets one of its cells or
  supplies its generation, which the row says itself;
* an accepted change that holds nothing any more has one *entry*: the write,
  and the slot at which it ended.

One function, `Record.next`, changes a record. It is told the write, whether
the write's change was accepted, who holds something afterwards, and the slot
that ends made now are dated at. The theorems ask one thing of an operation,
`Fits`: who holds something afterwards held it before, or the operation brings
it. A merge of a write is such an operation (`step_fits`), and so is a migration
that drops columns (`columns_drop_fits`), though it takes cells from their
setters in a way no merge does. A migration that sets cells brings its own write.

**A schema raise dates ends late.** A device that migrates changes its rows
before its raise has a slot. Every end in its converted state, whether the
migration made it or a slot read after it, is dated at the slot where the
raise lands. Until then it has no date, and counts as later than anything a
write has read (`redated_counts`). So one history covers both sides of a
raise: the slots the raiser had applied before it migrated, dated as they
landed; the migration and each slot after it up to the raise, dated at the
raise, the slots the raise covers included; and the rest as they land.

* `counts_accepted`: whatever counts was accepted, for a forged write too.
* `genuine_counts`: a genuine source counts exactly when it was accepted, in
  one schema version and across a raise.
* `ended_stays`, `one_entry`: a write with an entry never holds anything again,
  and has no second entry, as long as each change lands once.
* `forget_run`: entries at or below a slot that every write still to be judged
  has read past can go, and no verdict changes.
* `queue_lands`: an author judges its unsent writes as every device judges them
  when they land one after another.
* `tracks_counts`, `tracks_next`: over merges of writes, the verdicts are those
  of `ForgetEdits.counts`, which keeps a record of each accepted change with the
  slot where it stopped. The theorems of `ForgetEdits` are about merges alone, so
  they don't cover a change that a migration or a reset ends. `tracks_next` doesn't
  cover a row whose setter is a migration write although this device refused that
  write's change of the row: the row says that the write counts, and its record
  says that it doesn't.
-/

namespace CovenMerge.RowRecord

variable {W : Type}

/-- What a device stores of one row to judge the sources named for it. -/
structure Record (W : Type) where
  /-- The write sets one of the row's cells or supplies its generation. -/
  holds : W → Prop
  /-- The write's accepted change holds nothing, and ended at this slot. -/
  past : W → Nat → Prop

/-- One change to a row: a write merged into it, or a migration. -/
structure Op (W : Type) where
  writer : W
  accepted : Prop
  /-- Who holds something of the row afterwards. -/
  after : W → Prop
  /-- The slot that ends made now are dated at. -/
  date : Nat
  /-- This device's migration write while it has no slot. It shows in the rows
  before it lands, and other writes may take a value from it and give it back.
  What hasn't landed can't end. -/
  unlanded : Option W := none

/-- `a` can hold something of the row from this operation on: it is the
operation's own accepted change, or this device's migration write. -/
def Op.Brings (op : Op W) (a : W) : Prop :=
  (a = op.writer ∧ op.accepted) ∨ op.unlanded = some a

/-- **The one function that changes a record.** Each write that held something
and no longer does gets an entry, and so does the operation's own accepted
change when it holds nothing. A change that wasn't accepted gets none. -/
def Record.next (r : Record W) (op : Op W) : Record W where
  holds := op.after
  past a d := r.past a d ∨ (d = op.date ∧ ¬ op.after a ∧ op.unlanded ≠ some a ∧
    (r.holds a ∨ (a = op.writer ∧ op.accepted)))

/-- A record after some operations, oldest first. -/
def run (r : Record W) (ops : List (Op W)) : Record W := ops.foldl Record.next r

/-- Who holds something afterwards held it before, or the operation brings it.
An operation for a refused change brings nothing. -/
def Fits (r : Record W) (op : Op W) : Prop := ∀ a, op.after a → r.holds a ∨ op.Brings a

def Valid : Record W → List (Op W) → Prop
  | _, [] => True
  | r, op :: ops => Fits r op ∧ Valid (r.next op) ops

theorem run_append (r : Record W) (a b : List (Op W)) : run r (a ++ b) = run (run r a) b := by
  simp [run, List.foldl_append]

theorem valid_append {r : Record W} {a b : List (Op W)} :
    Valid r (a ++ b) ↔ Valid r a ∧ Valid (run r a) b := by
  induction a generalizing r with
  | nil => simp [Valid, run]
  | cons op a ih => simp only [List.cons_append, Valid, ih, run, List.foldl_cons, and_assoc]

/-- **The verdict on a source**, for a write that read through `rt`: it counts
when it holds something of the row, or ended at a slot the write hadn't read. -/
def Counts (r : Record W) (rt : Nat) (a : W) : Prop := r.holds a ∨ ∃ d, rt < d ∧ r.past a d

/-- The history accepted `a`'s change: the record it began with knows it, or
an operation since brings it. -/
def Accepted (r : Record W) (ops : List (Op W)) (a : W) : Prop :=
  r.holds a ∨ (∃ d, r.past a d) ∨ ∃ op ∈ ops, op.Brings a

/-! ## What counts was accepted -/

theorem run_accepted {ops : List (Op W)} {a : W} : ∀ {r : Record W}, Valid r ops →
    ((run r ops).holds a ∨ ∃ d, (run r ops).past a d) → Accepted r ops a := by
  induction ops with
  | nil =>
    intro r _ h
    rcases h with h | h
    · exact .inl h
    · exact .inr (.inl h)
  | cons op ops ih =>
    intro r valid h
    have own : op.Brings a → Accepted r (op :: ops) a := fun w =>
      .inr (.inr ⟨op, List.mem_cons_self, w⟩)
    rcases ih (r := r.next op) valid.2 h with held | ⟨d, past⟩ | ⟨x, mem, w⟩
    · rcases valid.1 a held with before | w
      · exact .inl before
      · exact own w
    · rcases past with old | ⟨_, _, _, before | w⟩
      · exact .inr (.inl ⟨d, old⟩)
      · exact .inl before
      · exact own (.inl w)
    · exact .inr (.inr ⟨x, List.mem_cons_of_mem _ mem, w⟩)

/-- **Whatever counts was accepted**, whoever names it and whatever they claim
to have read. A device that lacks an entry drops an edit, and never builds on a
change that no device accepted. -/
theorem counts_accepted {r : Record W} {ops : List (Op W)} (valid : Valid r ops) {rt : Nat} {a : W}
    (h : Counts (run r ops) rt a) : Accepted r ops a :=
  run_accepted valid (h.imp id fun ⟨d, _, past⟩ => ⟨d, past⟩)

/-! ## An accepted source counts -/

theorem past_run {a : W} {d : Nat} (ops : List (Op W)) : ∀ {r : Record W}, r.past a d →
    (run r ops).past a d := by
  induction ops with
  | nil => exact id
  | cons op ops ih => exact fun h => ih (r := Record.next _ op) (.inl h)

/-- If `a` is this device's migration write, still without a slot during some of
these operations, a later one of them is where it lands. -/
def Lands (a : W) : List (Op W) → Prop
  | [] => True
  | op :: ops => (op.unlanded = some a → ∃ x ∈ ops, a = x.writer ∧ x.accepted) ∧ Lands a ops

/-- A write that holds something, or that one of these operations accepts,
holds something after them or has an entry dated by one of them. -/
theorem kept_run {a : W} {ops : List (Op W)} (lands : Lands a ops) : ∀ {r : Record W},
    (r.holds a ∨ ∃ op ∈ ops, a = op.writer ∧ op.accepted) →
      (run r ops).holds a ∨ ∃ op ∈ ops, (run r ops).past a op.date := by
  induction ops with
  | nil =>
    rintro r (h | ⟨_, mem, _⟩)
    · exact .inl h
    · cases mem
  | cons op ops ih =>
    intro r h
    have wider : ((r.next op).holds a ∨ ∃ x ∈ ops, a = x.writer ∧ x.accepted) →
        (run r (op :: ops)).holds a ∨ ∃ x ∈ op :: ops, (run r (op :: ops)).past a x.date := by
      intro x
      rcases ih lands.2 (r := r.next op) x with h | ⟨y, m, past⟩
      · exact .inl h
      · exact .inr ⟨y, List.mem_cons_of_mem _ m, past⟩
    have here : (r.holds a ∨ (a = op.writer ∧ op.accepted)) →
        (run r (op :: ops)).holds a ∨ ∃ x ∈ op :: ops, (run r (op :: ops)).past a x.date := by
      intro from_
      by_cases unlanded : op.unlanded = some a
      · exact wider (.inr (lands.1 unlanded))
      · by_cases now : op.after a
        · exact wider (.inl now)
        · exact .inr ⟨op, List.mem_cons_self, past_run ops (r := r.next op)
            (.inr ⟨rfl, now, unlanded, from_⟩)⟩
    rcases h with held | ⟨x, mem, w⟩
    · exact here (.inl held)
    · rcases List.mem_cons.mp mem with rfl | later
      · exact here (.inr w)
      · exact wider (.inr ⟨x, later, w⟩)

/-- What one of these operations brings, one of them accepts. -/
theorem brought_lands {a : W} {ops : List (Op W)} (lands : Lands a ops) {op : Op W} (mem : op ∈ ops)
    (brings : op.Brings a) : ∃ x ∈ ops, a = x.writer ∧ x.accepted := by
  induction ops with
  | nil => cases mem
  | cons y ops ih =>
    have wider : (∃ x ∈ ops, a = x.writer ∧ x.accepted) → ∃ x ∈ y :: ops, a = x.writer ∧ x.accepted :=
      fun ⟨x, m, w⟩ => ⟨x, List.mem_cons_of_mem _ m, w⟩
    rcases List.mem_cons.mp mem with rfl | later
    · rcases brings with w | unlanded
      · exact ⟨op, List.mem_cons_self, w⟩
      · exact wider (lands.1 unlanded)
    · exact wider (ih lands.2 later)

/-- What an author's rows hold comes from the record they began with or from
an operation on them. -/
theorem holds_run {a : W} {ops : List (Op W)} : ∀ {r : Record W}, Valid r ops →
    (run r ops).holds a → r.holds a ∨ ∃ op ∈ ops, op.Brings a := by
  induction ops with
  | nil => exact fun _ h => .inl h
  | cons op ops ih =>
    intro r valid h
    rcases ih (r := r.next op) valid.2 h with now | ⟨x, mem, w⟩
    · rcases valid.1 a now with before | w
      · exact .inl before
      · exact .inr ⟨op, List.mem_cons_self, w⟩
    · exact .inr ⟨x, List.mem_cons_of_mem _ mem, w⟩

/-- **What a genuine write can name.** Its author's rows are what the slots
`pre` left, changed since by `view`: slots the author read under another
schema than the one the raise established, and its own writes that hadn't
landed. So a source either holds something of the row after `pre`, or `pre`
hadn't accepted it. -/
theorem author_names {r : Record W} {pre view : List (Op W)} (valid : Valid (run r pre) view)
    {a : W} (later : ∀ op ∈ view, op.Brings a → ¬ Accepted r pre a)
    (named : (run (run r pre) view).holds a) : (run r pre).holds a ∨ ¬ Accepted r pre a := by
  rcases holds_run valid named with held | ⟨op, mem, brings⟩
  · exact .inl held
  · exact .inr (later op mem brings)

/-- **A genuine source counts exactly when it was accepted.** `pre` is what
the shared history has in common with the author's rows, and every end since
is dated above what the author read: at the slots after `rt`, or, for a write
made before a raise and landing after it, at the raise. -/
theorem genuine_counts {r : Record W} {pre post : List (Op W)} (valid : Valid r (pre ++ post))
    {rt : Nat} (above : ∀ op ∈ post, rt < op.date) {a : W}
    (lands : Lands a post)
    (named : (run r pre).holds a ∨ ¬ Accepted r pre a) :
    Counts (run r (pre ++ post)) rt a ↔ Accepted r (pre ++ post) a := by
  refine ⟨counts_accepted valid, fun accepted => ?_⟩
  have kept : ((run (run r pre) post).holds a ∨ ∃ op ∈ post, (run (run r pre) post).past a op.date) →
      Counts (run r (pre ++ post)) rt a := by
    rw [run_append]
    rintro (h | ⟨op, mem, past⟩)
    · exact .inl h
    · exact .inr ⟨op.date, above op mem, past⟩
  rcases named with held | unknown
  · exact kept (kept_run lands (.inl held))
  · rcases accepted with h | h | ⟨op, mem, brings⟩
    · exact absurd (.inl h) unknown
    · exact absurd (.inr (.inl h)) unknown
    · rcases List.mem_append.mp mem with early | late
      · exact absurd (.inr (.inr ⟨op, early, brings⟩)) unknown
      · exact kept (kept_run lands (.inr (brought_lands lands late brings)))

/-! ## An entry is final -/

/-- What an operation brings has no entry yet: each change lands once, and a
migration write has no entry before it lands. -/
def New : Record W → List (Op W) → Prop
  | _, [] => True
  | r, op :: ops => (∀ a, op.Brings a → ∀ d, ¬ r.past a d) ∧ New (r.next op) ops

/-- Every entry is of a write that holds nothing. -/
def Ended (r : Record W) : Prop := ∀ a d, r.past a d → ¬ r.holds a

theorem next_ended {r : Record W} {op : Op W} (ended : Ended r) (fits : Fits r op)
    (new : ∀ a, op.Brings a → ∀ d, ¬ r.past a d) : Ended (r.next op) := by
  rintro a d (old | ⟨_, now, _⟩) held
  · rcases fits a held with before | brings
    · exact ended a d old before
    · exact new a brings d old
  · exact now held

/-- **A write with an entry never holds anything of the row again.** -/
theorem ended_stays {ops : List (Op W)} : ∀ {r : Record W}, Ended r → Valid r ops → New r ops →
    Ended (run r ops) := by
  induction ops with
  | nil => exact fun h _ _ => h
  | cons op ops ih =>
    exact fun ended valid new => ih (next_ended ended valid.1 new.1) valid.2 new.2

/-- A write has at most one entry. -/
def Single (r : Record W) : Prop := ∀ a d e, r.past a d → r.past a e → d = e

theorem one_entry {ops : List (Op W)} : ∀ {r : Record W}, Ended r → Single r → Valid r ops →
    New r ops → Single (run r ops) := by
  induction ops with
  | nil => exact fun _ h _ _ => h
  | cons op ops ih =>
    intro r ended single valid new
    refine ih (r := r.next op) (next_ended ended valid.1 new.1) ?_ valid.2 new.2
    have apart : ∀ a d, r.past a d → ¬ (r.holds a ∨ (a = op.writer ∧ op.accepted)) := by
      rintro a d old (held | w)
      · exact ended a d old held
      · exact new.1 a (.inl w) d old
    rintro a d e (x | ⟨dx, _, _, x⟩) (y | ⟨dy, _, _, y⟩)
    · exact single a d e x y
    · exact absurd y (apart a d x)
    · exact absurd x (apart a e y)
    · exact dx.trans dy.symm

/-! ## Forgetting entries, and entries with no date yet -/

/-- Two records give a write that read through `rt` the same verdicts. -/
def Agree (rt : Nat) (r s : Record W) : Prop :=
  (∀ a, r.holds a ↔ s.holds a) ∧ ∀ a, (∃ d, rt < d ∧ r.past a d) ↔ ∃ d, rt < d ∧ s.past a d

theorem Agree.counts {rt : Nat} {r s : Record W} (h : Agree rt r s) (a : W) :
    Counts r rt a ↔ Counts s rt a := or_congr (h.1 a) (h.2 a)

/-- The operation, with its ends dated at `date`. -/
def Op.dated (op : Op W) (date : Nat) : Op W := { op with date }

theorem agree_next {rt : Nat} {r s : Record W} (h : Agree rt r s) (op : Op W) {date : Nat}
    (same : rt < op.date ↔ rt < date) : Agree rt (r.next op) (s.next (op.dated date)) := by
  refine ⟨fun _ => Iff.rfl, fun a => ⟨?_, ?_⟩⟩
  · rintro ⟨d, above, old | ⟨rfl, now, begun, from_⟩⟩
    · obtain ⟨e, lt, past⟩ := (h.2 a).mp ⟨d, above, old⟩
      exact ⟨e, lt, .inl past⟩
    · exact ⟨date, same.mp above, .inr ⟨rfl, now, begun, from_.imp (h.1 a).mp id⟩⟩
  · rintro ⟨d, above, old | ⟨rfl, now, begun, from_⟩⟩
    · obtain ⟨e, lt, past⟩ := (h.2 a).mpr ⟨d, above, old⟩
      exact ⟨e, lt, .inl past⟩
    · exact ⟨op.date, same.mpr above, .inr ⟨rfl, now, begun, from_.imp (h.1 a).mpr id⟩⟩

/-- **An end without a slot.** A migrated device judges a write before its
raise lands, and another device after it. They agree on a write that hadn't
read the raise, whatever later slot each dates the ends at: `date` may be any
slot above what the write read. -/
theorem redated_counts {rt : Nat} (date : Op W → Nat) {ops : List (Op W)}
    (above : ∀ op ∈ ops, rt < op.date ↔ rt < date op) : ∀ {r s : Record W}, Agree rt r s →
      Agree rt (run r ops) (run s (ops.map fun op => op.dated (date op))) := by
  induction ops with
  | nil => exact fun h => h
  | cons op ops ih =>
    exact fun h => ih (fun x m => above x (List.mem_cons_of_mem _ m))
      (agree_next h op (above op List.mem_cons_self))

/-- The record without the entries at or below slot `through`. -/
def Record.forget (r : Record W) (through : Nat) : Record W :=
  { r with past := fun a d => r.past a d ∧ through < d }

theorem forget_agree (r : Record W) {through rt : Nat} (read : through ≤ rt) :
    Agree rt (r.forget through) r :=
  ⟨fun _ => Iff.rfl, fun _ =>
    ⟨fun ⟨d, above, past, _⟩ => ⟨d, above, past⟩,
     fun ⟨d, above, past⟩ => ⟨d, above, past, Nat.lt_of_le_of_lt read above⟩⟩⟩

/-- **Forgetting changes no verdict**, forged writes included: a device that
forgot the entries at or below `through` judges every write that read through
it as one that keeps them does, then and after any operations since. -/
theorem forget_run (r : Record W) {through rt : Nat} (read : through ≤ rt) (ops : List (Op W)) (a : W) :
    Counts (run (r.forget through) ops) rt a ↔ Counts (run r ops) rt a := by
  have h := redated_counts (rt := rt) Op.date (ops := ops) (fun _ _ => Iff.rfl) (forget_agree r read)
  have same : (ops.map fun op => op.dated op.date) = ops := by
    rw [show (fun op : Op W => op.dated op.date) = id from rfl, List.map_id]
  rw [same] at h
  exact h.counts a

/-! ## Unsent writes

An author applies its unsent writes over the landed rows, and judges each one
against the rows just before it. Their ends have no slot, so they are dated
above what any of these writes read. When the writes land, in the same order,
each end has a slot instead, and that slot is above what they read too. -/

/-- An unsent write, as a device judges and merges it. It can change several
rows, and the verdict on one change can rest on the verdicts on others. -/
structure Unsent (S Row W : Type) where
  writer : W
  /-- What it had read of the shared state. -/
  readThrough : Nat
  /-- The rows where its change is accepted, from all rows and from which sources
  count on each: its own sources, its author's permission, the references it
  replaced, and its other changes. A row it doesn't change isn't among them. -/
  accept : S → (Row → W → Prop) → Row → Prop
  /-- All rows, once the changes to these ones are merged. -/
  merged : S → (Row → Prop) → S
  /-- This device's migration write, while it waits behind this write. -/
  unlanded : Option W := none

section Unsent
variable {S Row : Type} (holdsOf : S → Row → W → Prop)

/-- The rows where `e`'s change is accepted, by the rows' records `r`. -/
def Unsent.verdict (e : Unsent S Row W) (st : S) (r : Row → Record W) : Row → Prop :=
  e.accept st fun row => Counts (r row) e.readThrough

/-- `e` as an operation on each row's record. -/
def Unsent.op (e : Unsent S Row W) (st : S) (r : Row → Record W) (date : Nat) (row : Row) : Op W where
  writer := e.writer
  accepted := e.verdict st r row
  after := holdsOf (e.merged st (e.verdict st r)) row
  date := date
  unlanded := e.unlanded

/-- The verdicts on some writes in their order, each with the date of its ends. -/
def verdicts : S → (Row → Record W) → List (Unsent S Row W × Nat) → List (Row → Prop)
  | _, _, [] => []
  | st, r, (e, date) :: rest =>
      e.verdict st r :: verdicts (e.merged st (e.verdict st r))
        (fun row => (r row).next (e.op holdsOf st r date row)) rest

/-- **An author's verdicts on its unsent writes are those they get when they
land**, with no other write between: `pending` dates the ends in the queue, and
`slot` dates them once landed. Each is above what every one of the writes read. -/
theorem queue_lands (pending slot : Unsent S Row W → Nat) {queue : List (Unsent S Row W)} :
    ∀ {st : S} {r s : Row → Record W},
    (∀ e ∈ queue, ∀ row, Agree e.readThrough (r row) (s row)) →
    (∀ e ∈ queue, ∀ x ∈ queue, x.readThrough < pending e ∧ x.readThrough < slot e) →
      verdicts holdsOf st r (queue.map fun e => (e, pending e)) =
        verdicts holdsOf st s (queue.map fun e => (e, slot e)) := by
  induction queue with
  | nil => exact fun _ _ => rfl
  | cons e queue ih =>
    intro st r s agree above
    have verdict : e.verdict st r = e.verdict st s := by
      unfold Unsent.verdict
      exact congrArg _ (funext fun row => funext fun a =>
        propext ((agree e List.mem_cons_self row).counts a))
    have op : ∀ row, (e.op holdsOf st r (pending e) row).dated (slot e) =
        e.op holdsOf st s (slot e) row := by
      intro row
      simp only [Unsent.op, Op.dated, verdict]
    simp only [List.map_cons, verdicts, verdict, List.cons.injEq, true_and]
    refine ih (fun x mem row => ?_) fun x mx y my =>
      above x (List.mem_cons_of_mem _ mx) y (List.mem_cons_of_mem _ my)
    have dates := above e List.mem_cons_self x (List.mem_cons_of_mem _ mem)
    have next := agree_next (agree x (List.mem_cons_of_mem _ mem) row)
      (e.op holdsOf st r (pending e) row) (date := slot e) ⟨fun _ => dates.2, fun _ => dates.1⟩
    rwa [op row] at next

end Unsent

/-! ## The verdicts of a record for each accepted change -/

open ForgetEdits (Kept counts)

/-- The records `view` and the row's record state the same changes: one
that holds something has a record with no stop slot, and one with an entry has a
record with that stop slot. `view` also has the changes that weren't accepted. -/
def Tracks (view : W → Option Kept) (r : Record W) : Prop :=
  ∀ a, (r.holds a ↔ view a = some ⟨true, none⟩) ∧
    ∀ d, r.past a d ↔ view a = some ⟨true, some d⟩

/-- **The row's record gives the verdict that a record for each accepted change
gives.** -/
theorem tracks_counts {view : W → Option Kept} {r : Record W} (h : Tracks view r) (rt : Nat) (a : W) :
    counts view rt a = true ↔ Counts r rt a := by
  unfold Counts
  rw [(h a).1]
  simp only [(h a).2, counts]
  cases view a with
  | none => simp
  | some kept =>
    obtain ⟨retained, stop⟩ := kept
    cases retained <;> cases stop <;> simp

open Classical in
/-- The records of accepted changes after a merge: the arriving change's own
record, and a stop slot on each record whose change no longer holds anything. A
change that wasn't accepted never held anything, and keeps the slot it has. -/
noncomputable def keep (view : W → Option Kept) (op : Op W) (a : W) : Option Kept :=
  if a = op.writer then
    some ⟨decide op.accepted, if op.after a then none else some op.date⟩
  else match view a with
    | some ⟨true, none⟩ => if op.after a then some ⟨true, none⟩ else some ⟨true, some op.date⟩
    | other => other

/-- Merging a write that hadn't landed keeps the two in step. -/
theorem tracks_next {view : W → Option Kept} {r : Record W} (h : Tracks view r) {op : Op W}
    (fits : Fits r op) (new : view op.writer = none) (landed : op.unlanded = none) :
    Tracks (keep view op) (r.next op) := by
  have unheld : ¬ r.holds op.writer := fun x => by have := (h _).1.mp x; simp [new] at this
  have unended : ∀ d, ¬ r.past op.writer d := fun d x => by
    have := ((h _).2 d).mp x; simp [new] at this
  intro a
  by_cases own : a = op.writer
  · subst own
    constructor
    · constructor
      · intro held
        have held : op.after op.writer := held
        rcases fits _ held with x | ⟨_, accepted⟩ | x
        · exact absurd x unheld
        · simp [keep, held, accepted]
        · simp [landed] at x
      · intro same
        by_cases held : op.after op.writer
        · exact held
        · simp [keep, held] at same
    · intro d
      constructor
      · rintro (old | ⟨rfl, now, _, x | ⟨_, accepted⟩⟩)
        · exact absurd old (unended d)
        · exact absurd x unheld
        · simp [keep, now, accepted]
      · intro same
        by_cases held : op.after op.writer
        · simp [keep, held] at same
        · simp only [keep, held, ite_true, ite_false, Option.some.injEq, Kept.mk.injEq,
            decide_eq_true_eq] at same
          exact .inr ⟨same.2.symm, held, by simp [landed], .inr ⟨rfl, same.1⟩⟩
  · have before : op.after a → r.holds a := fun x => (fits a x).resolve_right fun y => y.elim (own ·.1) (by simp [landed])
    obtain ⟨holds_iff, past_iff⟩ := h a
    constructor
    · constructor
      · intro held
        have held : op.after a := held
        simp [keep, own, holds_iff.mp (before held), held]
      · intro same
        by_cases held : op.after a
        · exact held
        · exfalso
          revert same
          simp only [keep, own, ite_false]
          cases view a with
          | none => simp
          | some kept => obtain ⟨k, stop⟩ := kept; cases k <;> cases stop <;> simp [held]
    · intro d
      constructor
      · rintro (old | ⟨rfl, now, _, x | y⟩)
        · simp [keep, own, (past_iff d).mp old]
        · simp [keep, own, holds_iff.mp x, now]
        · exact absurd y.1 own
      · intro same
        cases seen : view a with
        | none => simp [keep, own, seen] at same
        | some kept =>
          obtain ⟨k, stop⟩ := kept
          cases stop with
          | some e =>
            cases k <;> simp only [keep, own, ite_false, seen] at same
            · simp at same
            · exact .inl ((past_iff d).mpr (seen.trans same))
          | none =>
            cases k with
            | false => simp [keep, own, seen] at same
            | true =>
              by_cases held : op.after a
              · simp [keep, own, seen, held] at same
              · simp [keep, own, seen, held] at same
                exact .inr ⟨same.symm, held, by simp [landed], .inl (holds_iff.mpr seen)⟩

/-! ## The merge is such an operation -/

section Merge
open ForgetEdits (GenBound step_genBound genStep_ge minBy_cases)
variable {Row Col : Type} [DecidableEq W] (M : Writes W Row Col)

/-- `a` sets one of row `r`'s cells or supplies its generation. -/
def Holds (st : St W Row Col) (r : Row) (a : W) : Prop :=
  (∃ c, st.cell r c = some a) ∨ st.genWrite r (st.gen r) = some a

/-- Merging `w` into row `r`. `M` has the accepted changes alone. -/
def merging (st : St W Row Col) (r : Row) (w : W) (date : Nat) : Op W where
  writer := w
  accepted := (M.chg w r).isSome
  after := Holds (step M st w) r
  date := date

/-- The rows after a migration drops the columns `dropped`. -/
def without (st : St W Row Col) (dropped : Col → Bool) : St W Row Col :=
  { st with cell := fun r c => if dropped c then none else st.cell r c }

/-- **A migration that drops columns fits**: it takes cells from their setters,
and gives none. The setters of the other cells and the generation's write stay. -/
theorem columns_drop_fits (st : St W Row Col) (dropped : Col → Bool) (r : Row) (marker : W)
    (date : Nat) (past : W → Nat → Prop) :
    Fits ⟨Holds st r, past⟩
      { writer := marker, accepted := False, after := Holds (without st dropped) r, date } := by
  rintro a (⟨c, cell⟩ | gen)
  · simp only [without] at cell
    split at cell
    · cases cell
    · exact .inl (.inl ⟨c, cell⟩)
  · exact .inl (.inr gen)

/-- **A merge fits**: who holds something of a row after it held it before, or
is the write, with an accepted change to that row. -/
theorem step_fits {st : St W Row Col} (gb : GenBound st) (r : Row) (w : W) (date : Nat)
    (past : W → Nat → Prop) : Fits ⟨Holds st r, past⟩ (merging M st r w date) := by
  intro a held
  have back : ∀ n, st.gen r ≤ n → st.genWrite r n = some a → Holds st r a := by
    intro n le x
    rcases Nat.lt_or_eq_of_le le with lt | eq
    · rw [gb r n lt] at x; cases x
    · exact .inr (eq ▸ x)
  rcases held with ⟨c, x⟩ | x
  · rcases ReferenceSetters.cell_after_step M st w x with old | ⟨rfl, ch, changed, _⟩
    · exact .inl (.inl ⟨c, old⟩)
    · exact .inr (.inl ⟨rfl, by simp [merging, changed]⟩)
  · simp only [step] at x
    have ge := genStep_ge (st.gen r) (M.chg w r)
    cases hch : M.chg w r with
    | none => rw [hch] at x ge; exact .inl (back _ ge x)
    | some ch =>
      have accepted : (merging M st r w date).accepted := by simp [merging, hch]
      rw [hch] at x ge
      simp only [genWriteStep] at x
      split at x
      · rcases minBy_cases M.ts (st.genWrite r (genStep (st.gen r) (some ch))) w with
          picked | ⟨y, old, picked⟩
        · rw [picked] at x
          exact .inr (.inl ⟨(Option.some.inj x).symm, accepted⟩)
        · rw [picked] at x; cases x
          exact .inl (back _ ge old)
      · exact .inl (back _ ge x)

/-- The merges of `log`, each write with the slot its ends are dated at. -/
def merges (r : Row) : St W Row Col → List (W × Nat) → List (Op W)
  | _, [] => []
  | st, (w, date) :: log => merging M st r w date :: merges r (step M st w) log

/-- Over any log, the record's holders are the merged row's, and its
operations fit. So every theorem above is about coven's merge. -/
theorem merges_run (r : Row) (log : List (W × Nat)) : ∀ {st : St W Row Col}, GenBound st →
    ∀ past, Valid ⟨Holds st r, past⟩ (merges M r st log) ∧
      (run ⟨Holds st r, past⟩ (merges M r st log)).holds =
        Holds (ForgetEdits.run M st (log.map Prod.fst)) r := by
  induction log with
  | nil => exact fun _ _ => ⟨trivial, rfl⟩
  | cons e log ih =>
    obtain ⟨w, date⟩ := e
    intro st gb past
    have h := ih (step_genBound M gb w)
      (Record.next ⟨Holds st r, past⟩ (merging M st r w date)).past
    exact ⟨⟨step_fits M gb r w date past, h.1⟩, h.2⟩

end Merge

end CovenMerge.RowRecord
