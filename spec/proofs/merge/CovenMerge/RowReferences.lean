import CovenMerge.RowRecord

/-!
# Reading a reference that a write replaced

A receiver recomputes a write's foreign-key actions (§9.6). For that it reads
each reference the write replaced as its setter wrote it, though the row may
have another value by then, or none.

A reference column has a record of its own, of the same shape as the row's
(`RowRecord.Record`): the setter of its cell *holds* it, and each accepted
change that set the column and holds it no more has one entry, with the value it
wrote. A converter can't change a reference's value (api.md E13), and a
migration that does becomes the cell's setter, so while a change holds the
column the cell has the value that change wrote.

A record is for one incarnation of the row. A receiver judges a change of
incarnation `g` by the references set in `g`, and an entry has the incarnation it
was set in.

So the theorems of `RowRecord` are about references as they stand, for each
column and incarnation apart:

* `reference_fits`, `reference_run`: coven's merge of one column is such an
  operation, so `genuine_counts`, `forget_run` and `redated_counts` apply. A
  genuine write finds each reference it replaced whose setter counts.
* `read_was_written`, `dropped_was_written`: whatever setter a write names,
  forged or not, a receiver reads a value only when an accepted change of that
  write set that column of that row, in the incarnation being changed. This holds
  before and after a migration drops the foreign key. A receiver uses such values
  to decide whether a foreign-key action may change another member's row.
* `drop_fits`: a migration that drops the column is such an operation too.
* `dropped_key_counts`: a late write finds the reference of a foreign key that a
  migration dropped, though the cell it was in stays.
* `read_iff_counts`, `cell_first_loses`: a receiver reads a setter's entry before
  the row's cell. The other order loses a reference that counts.
* `named_reference_read`: entries for the columns that a change's own schema had
  as references are enough, for each reference that a genuine write names.
-/

namespace CovenMerge.RowReferences
open RowRecord
open ForgetEdits (GenBound)

variable {W Row Col : Type} [DecidableEq W] (M : Writes W Row Col)

/-- `a` set the cell that row `r` has in column `c`, and the row is in its
incarnation `g`. A delete clears the cells, and so does creating the row again. -/
def Holds (st : St W Row Col) (r : Row) (c : Col) (g : Nat) (a : W) : Prop :=
  st.cell r c = some a ∧ st.gen r = g

/-- `w`'s accepted change to `r` sets `c` in incarnation `g`. `M` has the
accepted changes alone. -/
def Sets (r : Row) (c : Col) (g : Nat) (w : W) : Prop := ∃ ch, M.chg w r = some ch ∧ ch.sets c = true ∧ ch.inc = g

/-- Merging `w` into column `c` of row `r`. -/
def merging (st : St W Row Col) (r : Row) (c : Col) (g : Nat) (w : W) (date : Nat) : Op W where
  writer := w
  accepted := Sets M r c g w
  after := Holds (step M st w) r c g
  date := date

theorem reference_fits (st : St W Row Col) (r : Row) (c : Col) (g : Nat) (w : W) (date : Nat)
    (past : W → Nat → Prop) : Fits ⟨Holds st r c g, past⟩ (merging M st r c g w date) := by
  rintro a ⟨cell, gen⟩
  simp only [step] at cell gen
  cases hch : M.chg w r with
  | none =>
    rw [hch] at cell gen
    exact .inl ⟨cell, gen⟩
  | some ch =>
    rw [hch] at cell gen
    simp only [cellStep, genStep] at cell gen
    split at cell
    · next moved =>
      rw [if_pos moved] at gen
      split at cell
      · next own =>
        exact .inr (.inl ⟨(Option.some.inj cell).symm, ch, hch, own.2, by simp [Change.inc, own.1, gen]⟩)
      · cases cell
    · next still =>
      rw [if_neg still] at gen
      split at cell
      · next own =>
        have written : Sets M r c g w := ⟨ch, hch, own.2.1, own.2.2.trans gen⟩
        cases old : st.cell r c with
        | none =>
          rw [old] at cell
          exact .inr (.inl ⟨(Option.some.inj cell).symm, written⟩)
        | some y =>
          rw [old] at cell
          simp only [maxBy] at cell
          split at cell
          · exact .inr (.inl ⟨(Option.some.inj cell).symm, written⟩)
          · exact .inl ⟨old.trans cell, gen⟩
      · exact .inl ⟨cell, gen⟩

/-- The merges of `log` into the column, each with the slot its ends are dated at. -/
def merges (r : Row) (c : Col) (g : Nat) : St W Row Col → List (W × Nat) → List (Op W)
  | _, [] => []
  | st, (w, date) :: log => merging M st r c g w date :: merges r c g (step M st w) log

theorem reference_run (r : Row) (c : Col) (g : Nat) (log : List (W × Nat)) : ∀ (st : St W Row Col)
    (past : W → Nat → Prop), RowRecord.Valid ⟨Holds st r c g, past⟩ (merges M r c g st log) ∧
      (run ⟨Holds st r c g, past⟩ (merges M r c g st log)).holds =
        Holds (ForgetEdits.run M st (log.map Prod.fst)) r c g := by
  induction log with
  | nil => exact fun _ _ => ⟨trivial, rfl⟩
  | cons e log ih =>
    obtain ⟨w, date⟩ := e
    intro st past
    have h := ih (step M st w) (Record.next ⟨Holds st r c g, past⟩ (merging M st r c g w date)).past
    exact ⟨⟨reference_fits M st r c g w date past, h.1⟩, h.2⟩

theorem brought {r : Row} {c : Col} {g : Nat} {a : W} {log : List (W × Nat)} : ∀ {st : St W Row Col} {op},
    op ∈ merges M r c g st log → op.Brings a → a ∈ log.map Prod.fst ∧ Sets M r c g a := by
  induction log with
  | nil => intro _ _ mem; cases mem
  | cons e log ih =>
    obtain ⟨w, date⟩ := e
    intro st op mem brings
    rcases List.mem_cons.mp mem with rfl | later
    · rcases brings with ⟨rfl, sets⟩ | none
      · exact ⟨by simp, sets⟩
      · simp [merging] at none
    · obtain ⟨inLog, sets⟩ := ih later brings
      exact ⟨by simp only [List.map_cons, List.mem_cons]; exact .inr inLog, sets⟩

/-- **A read reference was written.** Whatever write `a` a received write
names as the setter of `c`, and whatever `read_through` it claims, the record
gives a value for the row's incarnation `g` only when `a` landed with an accepted
change that set `c` in that incarnation. So a forged write can't use a reference
from before the row was deleted and created again. -/
theorem read_was_written {r : Row} {c : Col} {g : Nat} {log : List (W × Nat)} {rt : Nat} {a : W}
    (counts : Counts (run ⟨Holds St.init r c g, fun _ _ => False⟩ (merges M r c g St.init log)) rt a) :
    a ∈ log.map Prod.fst ∧ Sets M r c g a := by
  rcases counts_accepted (reference_run M r c g log St.init _).1 counts with held | ⟨_, old⟩ | ⟨_, mem, brings⟩
  · simp [Holds, St.init] at held
  · exact old.elim
  · exact brought M mem brings

/-- A migration that drops the column leaves no holder. -/
def drop (marker : W) (date : Nat) : Op W where
  writer := marker
  accepted := False
  after _ := False
  date := date

theorem drop_fits (rec : Record W) (marker : W) (date : Nat) : Fits rec (drop marker date) :=
  fun _ held => held.elim

/-- After a migration drops the column, each setter it had is read still, by
a write that hadn't read the slot which dates the migration. -/
theorem dropped_read (rec : Record W) (marker : W) {date rt : Nat} (late : rt < date) {a : W}
    (held : rec.holds a) : Counts (rec.next (drop marker date)) rt a :=
  .inr ⟨date, late, .inr ⟨rfl, id, by simp [drop], .inl held⟩⟩

/-! ## Foreign keys that share a column, and one of them dropped

A migration can drop a foreign key and keep its column. The change that set the
cell sets it still, but the cell no longer has the parent that the change named
for that key. So each foreign key of a column has a record of its own, and a
change holds the reference while it sets the cell *and* the schema has the key.
Dropping the key is `drop`. A write of the old schema that lands later is `late`:
it can set the cell, and never holds the dropped key's reference. -/

/-- Merging `w`, whose schema has the foreign key, where the key is dropped. -/
def late (r : Row) (c : Col) (g : Nat) (w : W) (date : Nat) : Op W where
  writer := w
  accepted := Sets M r c g w
  after _ := False
  date := date

/-- A foreign key's operations: the merges `before` its drop, the drop, and the
merges of `after` it. -/
def dropping (r : Row) (c : Col) (g : Nat) (st : St W Row Col) (before : List (W × Nat)) (marker : W)
    (raise : Nat) (after : List (W × Nat)) : List (Op W) :=
  merges M r c g st before ++ drop marker raise :: after.map fun e => late M r c g e.1 e.2

theorem lates_valid (r : Row) (c : Col) (g : Nat) (after : List (W × Nat)) : ∀ rec : Record W,
    RowRecord.Valid rec (after.map fun e => late M r c g e.1 e.2) := by
  induction after with
  | nil => exact fun _ => trivial
  | cons e after ih => exact fun rec => ⟨fun _ held => held.elim, ih _⟩

theorem dropping_valid (r : Row) (c : Col) (g : Nat) (st : St W Row Col) (past : W → Nat → Prop)
    (before : List (W × Nat)) (marker : W) (raise : Nat) (after : List (W × Nat)) :
    RowRecord.Valid ⟨Holds st r c g, past⟩ (dropping M r c g st before marker raise after) :=
  valid_append.mpr ⟨(reference_run M r c g before st past).1,
    drop_fits _ marker raise, lates_valid M r c g after _⟩

theorem lands_landed {a : W} {ops : List (Op W)} (landed : ∀ op ∈ ops, op.unlanded = none) :
    Lands a ops := by
  induction ops with
  | nil => trivial
  | cons op ops ih =>
    refine ⟨fun h => ?_, ih fun x m => landed x (List.mem_cons_of_mem _ m)⟩
    rw [landed op List.mem_cons_self] at h
    cases h

theorem merges_landed (r : Row) (c : Col) (g : Nat) (log : List (W × Nat)) : ∀ st : St W Row Col,
    ∀ op ∈ merges M r c g st log, op.unlanded = none ∧ op.date ∈ log.map Prod.snd := by
  induction log with
  | nil => intro _ _ mem; cases mem
  | cons e log ih =>
    obtain ⟨w, date⟩ := e
    intro st op mem
    rcases List.mem_cons.mp mem with rfl | later
    · exact ⟨rfl, by simp [merging]⟩
    · obtain ⟨landed, dated⟩ := ih _ op later
      exact ⟨landed, by simp only [List.map_cons, List.mem_cons]; exact .inr dated⟩

theorem merges_append (r : Row) (c : Col) (g : Nat) (a b : List (W × Nat)) : ∀ st : St W Row Col,
    merges M r c g st (a ++ b) =
      merges M r c g st a ++ merges M r c g (ForgetEdits.run M st (a.map Prod.fst)) b := by
  induction a with
  | nil => exact fun _ => rfl
  | cons e a ih =>
    obtain ⟨w, date⟩ := e
    intro st
    simp only [List.cons_append, merges, ih]
    rfl

/-- **A late write finds the reference of a dropped foreign key.** The write's
author had read `read`, and neither `unread` nor the raise. A source that the
author's row shows for the key, or that `read` hadn't accepted, counts exactly
when it was accepted. -/
theorem dropped_key_counts (r : Row) (c : Col) (g : Nat) (read unread : List (W × Nat)) (marker : W)
    {raise rt : Nat} (after : List (W × Nat))
    (above : ∀ e ∈ unread ++ after, rt < e.2) (raised : rt < raise) {a : W}
    (named : (run ⟨Holds St.init r c g, fun _ _ => False⟩ (merges M r c g St.init read)).holds a ∨
      ¬ Accepted ⟨Holds St.init r c g, fun _ _ => False⟩ (merges M r c g St.init read) a) :
    Counts (run ⟨Holds St.init r c g, fun _ _ => False⟩
        (dropping M r c g St.init (read ++ unread) marker raise after)) rt a ↔
      Accepted ⟨Holds St.init r c g, fun _ _ => False⟩
        (dropping M r c g St.init (read ++ unread) marker raise after) a := by
  have valid := dropping_valid M r c g St.init (fun _ _ => False) (read ++ unread) marker raise after
  have facts : ∀ op ∈ merges M r c g (ForgetEdits.run M St.init (read.map Prod.fst)) unread ++
      drop marker raise :: after.map (fun e => late M r c g e.1 e.2),
      rt < op.date ∧ op.unlanded = none := by
    intro op mem
    rcases List.mem_append.mp mem with early | rest
    · obtain ⟨landed, dated⟩ := merges_landed M r c g unread _ op early
      obtain ⟨e, inUnread, same⟩ := List.mem_map.mp dated
      exact ⟨same ▸ above e (List.mem_append_left _ inUnread), landed⟩
    · rcases List.mem_cons.mp rest with rfl | later
      · exact ⟨raised, rfl⟩
      · obtain ⟨e, inAfter, rfl⟩ := List.mem_map.mp later
        exact ⟨above e (List.mem_append_right _ inAfter), rfl⟩
  unfold dropping at valid ⊢
  rw [merges_append, List.append_assoc] at valid ⊢
  exact genuine_counts valid (fun op mem => (facts op mem).1)
    (lands_landed fun op mem => (facts op mem).2) named

/-- **A reference read after its foreign key was dropped was written too.**
`read_was_written`, over a history in which a migration drops the key, and
whatever the judged write claims to have read. -/
theorem dropped_was_written {r : Row} {c : Col} {g : Nat} {before after : List (W × Nat)}
    {marker : W} {raise rt : Nat} {a : W}
    (counts : Counts (run ⟨Holds St.init r c g, fun _ _ => False⟩
      (dropping M r c g St.init before marker raise after)) rt a) :
    a ∈ (before ++ after).map Prod.fst ∧ Sets M r c g a := by
  rw [List.map_append]
  rcases counts_accepted (dropping_valid M r c g St.init _ before marker raise after) counts with
    held | ⟨_, old⟩ | ⟨op, mem, brings⟩
  · simp [Holds, St.init] at held
  · exact old.elim
  · rcases List.mem_append.mp mem with early | rest
    · obtain ⟨inLog, sets⟩ := brought M early brings
      exact ⟨List.mem_append_left _ inLog, sets⟩
    · rcases List.mem_cons.mp rest with rfl | later
      · simp [Op.Brings, drop] at brings
      · obtain ⟨e, inAfter, rfl⟩ := List.mem_map.mp later
        rcases brings with ⟨rfl, sets⟩ | none
        · exact ⟨List.mem_append_right _ (List.mem_map_of_mem inAfter), sets⟩
        · simp [late] at none

section Reading
open Classical
variable {P : Type}

/-- The parent that a receiver reads for the setter `a` of a foreign key's
column: from `a`'s entry when it has one that counts, else from the cell when
`a` sets it. `shown` is the parent that the cell has for the key, if any. -/
noncomputable def read (rec : Record W) (rt : Nat) (wrote : W → P) (a : W) (sets : Prop)
    (shown : Option P) : Option P :=
  if ∃ d, rt < d ∧ rec.past a d then some (wrote a) else if sets then shown else none

/-- The other order: the cell first, and the entry only when `a` doesn't set it. -/
noncomputable def readCellFirst (rec : Record W) (rt : Nat) (wrote : W → P) (a : W) (sets : Prop)
    (shown : Option P) : Option P :=
  if sets then shown else if ∃ d, rt < d ∧ rec.past a d then some (wrote a) else none

/-- **Reading the entry first gives the parent that `a` wrote exactly when `a`
counts**, and otherwise none. A cell shows the parent that its setter wrote while
the setter holds the reference, and none when the key is dropped. -/
theorem read_iff_counts {rec : Record W} {rt : Nat} {wrote : W → P} {a : W} {sets : Prop}
    {shown : Option P} (held : rec.holds a → sets ∧ shown = some (wrote a))
    (dropped : sets → ¬ rec.holds a → shown = none) :
    read rec rt wrote a sets shown = if Counts rec rt a then some (wrote a) else none := by
  unfold read Counts
  by_cases entry : ∃ d, rt < d ∧ rec.past a d
  · simp only [entry, or_true, ite_true]
  · by_cases holds : rec.holds a
    · obtain ⟨s, eq⟩ := held holds
      simp only [entry, holds, s, eq, or_false, ite_true, ite_false]
    · by_cases s : sets
      · simp only [entry, holds, s, dropped s holds, or_false, ite_true, ite_false]
      · simp only [entry, holds, s, or_false, ite_false]

/-- The entries that a device makes: a change has one for a column that was a
reference under the schema its write was made with. -/
def written (S : ReferenceSetters.Schemas Row Col) (version : W → Nat) (r : Row) (c : Col)
    (rec : Record W) : Record W where
  holds := rec.holds
  past a d := rec.past a d ∧ S.ref (version a) r c = true

/-- **A receiver finds each reference that a genuine write names.** The write's
author had the state `st` at schema version `v`, where `a` set the cell of `c`,
and `v` reads `c` as a reference. Then the entries that a device makes give the
parent that `a` wrote exactly when `a` counts, whatever the receiver's row shows
by then. -/
theorem named_reference_read {S : ReferenceSetters.Schemas Row Col} {version : W → Nat} {v : Nat}
    {st : St W Row Col} (kept : ReferenceSetters.Kept S version v st) {r : Row} {c : Col} {a : W}
    (named : st.cell r c = some a) (reference : S.ref v r c = true)
    {rec : Record W} {rt : Nat} {wrote : W → P} {sets : Prop} {shown : Option P}
    (held : rec.holds a → sets ∧ shown = some (wrote a))
    (dropped : sets → ¬ rec.holds a → shown = none) :
    read (written S version r c rec) rt wrote a sets shown =
      if Counts rec rt a then some (wrote a) else none := by
  have wasReference := kept r c a named reference
  have same : read (written S version r c rec) rt wrote a sets shown =
      read rec rt wrote a sets shown := by
    simp only [read, written, wasReference, and_true]
  exact same.trans (read_iff_counts held dropped)

/-- **Reading the cell first loses a reference that counts.** The key was
dropped at slot 5, `0` sets the cell still, and a write had read slot 3. -/
theorem cell_first_loses {ended : Record Nat}
    (is : ended = ⟨fun _ => False, fun a d => a = 0 ∧ d = 5⟩) :
    Counts ended 3 0 ∧ read ended 3 (fun _ => ()) 0 True none = some () ∧
      readCellFirst ended 3 (fun _ => ()) 0 True none = none := by
  subst is
  have entry : ∃ d, 3 < d ∧ (0 : Nat) = 0 ∧ d = 5 := ⟨5, by decide, rfl, rfl⟩
  exact ⟨.inr entry, if_pos entry, if_pos trivial⟩

end Reading

end CovenMerge.RowReferences
