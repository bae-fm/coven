import CovenStorage.Files

namespace CovenStorage.Evidence
open CovenStorage.Files

/-! §17.10: what the snapshots and slots a device keeps say about stored files.
The names are in coven's own file records, whose columns no app migration
changes, so each authenticated object states its names by itself, whatever
schema version it was written at. The app's version is in no rule here: a load
needs it, to build the app's rows, and naming files builds none.

Proved here: a file a kept object names stays (`named_stays`), and so does
every file while a kept object can't be read whole (`unread_leaves`); a file
that every object is read for and none names goes (`unnamed_goes`); changing
the versions the objects were written at changes nothing
(`version_holds_nothing`); and a lost value that isn't frozen names nothing
(`unfrozen_lost_names_nothing`). `own_version_reading_keeps_every_file` shows
why the reading takes no version: a device that read only objects of its own
version would keep every file while one older object remained, though that
object names none. The model takes each object as authenticated, and takes
its records and lost values as decoded: that a load's further checks only
refuse an object, and add no name, is argued in §17.10, not proved.

A device keeps what it read of an object and reuses it, while a snapshot's
owner can delete its body. So what was kept counts only while the body is in
storage. A pass over a file asks storage about each object that holds the
file back, where it may ask by then (§6.7), and forgets one with no body
(`afterAsking`). Whatever it may ask, a file that a stored object holds back
stays (`stored_holds`, `names_hold`). Once it has asked each object that holds
the file back, it decides as the stored objects alone do
(`asked_counts_stored`), so it asks about no other. Asking again changes
nothing (`asking_twice`). `unasked_deleted_keeps_file` shows why it asks: the
kept names of a deleted body would keep the file for good. The model takes a
deleted body as gone for good, since no snapshot's number is used again. -/

/-- A lost value an object carries: whether it is frozen, and the stored files
its values name. -/
structure Lost where
  frozen : Bool
  names : List Reference
  deriving Repr

/-- One authenticated object a device keeps, a snapshot or a slot's write: the
app schema version it was written at, the keys its parts are sealed under,
whether its opened bytes decode, the coordinates of its file records, and its
lost values. Bytes with a file record that lacks its coordinates don't decode:
passing over the record would hide a name. -/
structure Object where
  version : Nat
  keys : List Nat
  decodes : Bool
  records : List Coordinates
  lost : List Lost
  deriving Repr

/-- The files an object names: the stored locations of its file records, and
those its frozen lost values name. -/
def Object.names (o : Object) : List Reference :=
  o.records.filterMap Coordinates.stored ++ (o.lost.filter (·.frozen)).flatMap Lost.names

/-- What an object states to a device holding the keys `held`: the files it
names, or nothing where a part stays sealed or its bytes don't decode. -/
def Object.states (held : Nat → Bool) (o : Object) : Option (List Reference) :=
  if o.keys.all held && o.decodes then some o.names else none

/-- Whether the kept objects let `r` go: each states its names, and none names
it. -/
def unnamed (held : Nat → Bool) (kept : List Object) (r : Reference) : Bool :=
  kept.all fun o => (o.states held).any fun names => !names.contains r

theorem named_stays (held : Nat → Bool) (kept : List Object) (r : Reference) (o : Object)
    (mem : o ∈ kept) (names : r ∈ o.names) : unnamed held kept r = false := by
  unfold unnamed
  rw [List.all_eq_false]
  refine ⟨o, mem, ?_⟩
  unfold Object.states
  split <;> simp [names]

theorem unread_leaves (held : Nat → Bool) (kept : List Object) (r : Reference) (o : Object)
    (mem : o ∈ kept) (unread : (o.keys.all held && o.decodes) = false) :
    unnamed held kept r = false := by
  unfold unnamed
  rw [List.all_eq_false]
  exact ⟨o, mem, by simp [Object.states, unread]⟩

theorem unnamed_goes (held : Nat → Bool) (kept : List Object) (r : Reference)
    (read : ∀ o ∈ kept, (o.keys.all held && o.decodes) = true ∧ r ∉ o.names) :
    unnamed held kept r = true := by
  unfold unnamed
  rw [List.all_eq_true]
  intro o mem
  simp [Object.states, (read o mem).1, (read o mem).2]

theorem version_holds_nothing (held : Nat → Bool) (kept : List Object) (r : Reference)
    (versions : Object → Nat) :
    unnamed held (kept.map fun o => { o with version := versions o }) r = unnamed held kept r := by
  unfold unnamed
  rw [List.all_map]
  rfl

theorem unfrozen_lost_names_nothing (o : Object) (names : List Reference) :
    ({ o with lost := ⟨false, names⟩ :: o.lost } : Object).names = o.names := by
  simp [Object.names]

/-- An older snapshot that names nothing: read at its own version alone, it
states nothing to an updated device, and would keep `r`; read for coven's
records, it lets `r` go. -/
theorem own_version_reading_keeps_every_file (r : Reference) :
    let old : Object := ⟨2, [], true, [], []⟩
    [old].all (fun o => o.version == 3 && unnamed (fun _ => true) [o] r) = false ∧
      unnamed (fun _ => true) [old] r = true := by
  simp [unnamed, Object.states, Object.names]

/-- Whether what `o` states keeps `r` in storage: it names it, or it states
nothing. -/
def Object.holds (held : Nat → Bool) (o : Object) (r : Reference) : Bool :=
  !(o.states held).any fun names => !names.contains r

/-- The objects a device keeps after a pass over `r`: it asked storage about
each one that holds `r` back, where `asks` lets it, and forgot each with no
body. -/
def afterAsking (held : Nat → Bool) (stored asks : Object → Bool) (kept : List Object)
    (r : Reference) : List Object :=
  kept.filter fun o => !(o.holds held r && asks o && !stored o)

theorem unnamed_holds_nothing (held : Nat → Bool) (kept : List Object) (r : Reference) :
    unnamed held kept r = kept.all fun o => !o.holds held r := by
  unfold unnamed Object.holds
  simp

theorem names_hold (held : Nat → Bool) (o : Object) (r : Reference) (names : r ∈ o.names) :
    o.holds held r = true := by
  unfold Object.holds Object.states
  split <;> simp [names]

theorem stored_holds (held : Nat → Bool) (stored asks : Object → Bool) (kept : List Object)
    (r : Reference) (o : Object) (mem : o ∈ kept) (present : stored o = true)
    (holds : o.holds held r = true) :
    unnamed held (afterAsking held stored asks kept r) r = false := by
  rw [unnamed_holds_nothing, List.all_eq_false]
  refine ⟨o, ?_, by simp [holds]⟩
  simp [afterAsking, mem, present]

theorem asked_counts_stored (held : Nat → Bool) (stored asks : Object → Bool)
    (kept : List Object) (r : Reference)
    (asked : ∀ o ∈ kept, o.holds held r = true → asks o = true) :
    unnamed held (afterAsking held stored asks kept r) r = unnamed held (kept.filter stored) r := by
  rw [unnamed_holds_nothing, unnamed_holds_nothing, Bool.eq_iff_iff, List.all_eq_true,
    List.all_eq_true]
  constructor
  · intro all o mem
    rw [List.mem_filter] at mem
    exact all o (by simp [afterAsking, mem.1, mem.2])
  · intro all o mem
    rw [afterAsking, List.mem_filter] at mem
    cases holds : o.holds held r
    · rfl
    · have present : stored o = true := by
        have kept := mem.2
        simp [holds, asked o mem.1 holds] at kept
        exact kept
      have := all o (List.mem_filter.mpr ⟨mem.1, present⟩)
      rw [holds] at this
      exact this

theorem asking_twice (held : Nat → Bool) (stored asks : Object → Bool) (kept : List Object)
    (r : Reference) :
    afterAsking held stored asks (afterAsking held stored asks kept r) r =
      afterAsking held stored asks kept r := by
  simp [afterAsking, List.filter_filter]

/-- A snapshot that names `r`, its body deleted: unasked, what the device kept
of it keeps `r`; asked about, it lets `r` go. -/
theorem unasked_deleted_keeps_file (r : Reference) :
    let deleted : Object := ⟨1, [], true, [], [⟨true, [r]⟩]⟩
    let gone : Object → Bool := fun _ => false
    unnamed (fun _ => true) (afterAsking (fun _ => true) gone (fun _ => false) [deleted] r) r = false ∧
      unnamed (fun _ => true) (afterAsking (fun _ => true) gone (fun _ => true) [deleted] r) r =
        true := by
  simp [afterAsking, unnamed, Object.holds, Object.states, Object.names]

end CovenStorage.Evidence
