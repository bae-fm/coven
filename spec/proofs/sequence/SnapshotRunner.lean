import Std.Data.HashSet

/-!
# A search over snapshots made of files

A running model of one audience's log, its snapshot files and its floor, for the
rules that `CovenSequence.SnapshotNames` proves and the load of
`CovenSequence.SnapshotFiles`. Devices write rows, cut files,
announce them, raise, forget, delete, move the floor and load. Each event is one
step that can happen alone, so the search can put any other between an upload,
its announcement, its refusal and the next announcement.

A raise stands for a reset too, since both apply by the same checks
(`Announcements.activates`). The model has no circle beside the audience, so it
covers no rebuild of one.

Each rule is a switch of `Rules`. With the defaults the search finds no failure;
with a switch turned, it finds the sequence that the rule is for.
-/

namespace SnapshotSearch

/-- A file's name: the device that wrote it and that device's number for it. -/
abbrev Name := Nat × Nat

/-- An announcement: a preparation begins an epoch when a raise or reset entry
names it, and any other is ordinary. -/
structure Ann where
  slot : Nat
  author : Nat
  covers : Nat
  prep : Bool
  names : List Name
  deriving BEq, Hashable, Inhabited, Repr

/-- An applied raise or reset. -/
structure Bound where
  entry : Nat
  named : Ann
  deriving BEq, Hashable, Repr

/-- What a file or a device records about a slot of history. -/
inductive Note where
  | accepted (a : Ann)
  | entry (slot named : Nat) (applied : Option Ann)
  deriving BEq, Hashable, Repr

def Note.slot : Note → Nat
  | .accepted a => a.slot
  | .entry s _ _ => s

/-- A row's record: the epoch it belongs to (the file that began it), the slot of
its last change, and the slot of the last edit of it that was refused, which left
a lost value alone. -/
structure Rec where
  epoch : Option Name := none
  slot : Nat := 0
  refused : Nat := 0
  deriving BEq, Hashable, Repr

abbrev Rows := List (Nat × Rec)

/-- A stored file: it covers the slots after `a`, through `b`. -/
structure File where
  name : Name
  whole : Bool
  a : Nat
  b : Nat
  rows : Rows
  notes : List Note
  last : List Name
  deriving BEq, Hashable, Repr

inductive Entry where
  | write (key : Nat)
  /-- A write whose edit of the row each device refuses. -/
  | refused (key : Nat)
  | announce (author covers : Nat) (prep : Bool) (names : List Name)
  | raise (named : Nat)
  | remove (device : Nat)
  deriving BEq, Hashable, Repr

/-- Which file outside the newest announcement an announcement may name. -/
inductive NewRule where
  /-- A file that the announcing device wrote. -/
  | own
  /-- A file that no announcement the device still keeps names. -/
  | unseen
  /-- A file numbered above its writer's last accepted one. -/
  | numbered
  /-- Any file. -/
  | any
  deriving BEq

structure Rules where
  new : NewRule := .own
  /-- A new ordinary file reaches the epoch's entry or further. -/
  inEpoch : Bool := true
  /-- Compare with the newest usable announcement, not the newest one. -/
  usable : Bool := true
  /-- A loader takes each raise's answer from the files, and doesn't judge it
  again from the announcements that they still have. -/
  answers : Bool := true
  /-- A listing spares the files that this device's open operations name. -/
  spareOpen : Bool := true
  /-- An ordinary announcement's new files are no preparation's. -/
  apart : Bool := true
  /-- A refused edit marks its row, as an applied one does. -/
  markRefused : Bool := true

/-- An operation that writes files and announces them. `own` is the files it
uploaded. -/
inductive Op where
  | uploaded (own : List Name)
  /-- Announced under names chosen earlier; `sent` once it is in the log. -/
  | announced (own : List Name) (covers : Nat) (names : List Name) (sent : Bool)
  /-- An accepted preparation that waits for its entry. -/
  | ready (file : Name) (slot : Nat)
  deriving BEq, Hashable, Repr

def Op.names : Op → List Name
  | .uploaded own => own
  | .ready f _ => [f]
  | .announced own _ names _ => own ++ names

structure Floor where
  first : Nat := 1
  name : Option Ann := none
  version : Nat := 0
  deriving BEq, Hashable, Repr

structure Device where
  applied : Nat := 0
  /-- The coverage of the snapshot the device last loaded. -/
  loaded : Nat := 0
  rows : Rows := []
  /-- The slot of the last change of each row past `base`
  (`CovenSequence.ChangedRows`). -/
  marks : List (Nat × Nat) := []
  /-- The end of the newest whole file, below which no mark is kept. -/
  base : Nat := 0
  anns : List Ann := []
  bounds : List Bound := []
  notes : List Note := []
  /-- Each writer's last accepted number, for `NewRule.numbered`. -/
  last : List Name := []
  removed : List Nat := []
  next : Nat := 0
  part : Option Op := none
  prep : Option Op := none
  capture : Option Floor := none
  deriving BEq, Hashable, Repr, Inhabited

structure World where
  log : List Entry := []
  files : List File := []
  deleted : List Name := []
  floor : Floor := {}
  devices : List Device
  bad : Option String := none
  deriving BEq, Hashable

/-! ## Judging announcements and entries -/

def lastBound (d : Device) : Option Bound := d.bounds.head?

def usable (d : Device) (a : Ann) : Bool :=
  if a.prep then (lastBound d).any (·.named.slot == a.slot)
  else d.bounds.all (·.entry ≤ a.covers)

def newest (R : Rules) (d : Device) : Option Ann :=
  if R.usable then d.anns.find? (usable d) else d.anns.head?

def World.file (W : World) (n : Name) : Option File := W.files.find? (·.name == n)

def spans (W : World) (names : List Name) (covers : Nat) : Bool :=
  let fs := names.filterMap W.file
  fs.all (·.b ≤ covers) && (List.range covers).all fun s => fs.any fun f => f.a ≤ s && s < f.b

def lastOf (d : Device) (writer : Nat) : Nat :=
  ((d.last.find? (·.1 == writer)).map (·.2)).getD 0

def fresh (R : Rules) (W : World) (d : Device) (a : Ann) (n : Name) : Bool :=
  let entry := ((lastBound d).map (·.entry)).getD 0
  let known := match R.new with
    | .own => n.1 == a.author
    | .unseen => d.anns.all fun p => !p.names.contains n
    | .numbered => lastOf d n.1 < n.2
    | .any => true
  known && (W.file n).any fun f =>
    (!R.apart || f.whole == a.prep) && (a.prep || !R.inEpoch || entry ≤ f.b)

/-- Today's checks of an announcement. -/
def passes (d : Device) (a : Ann) : Bool :=
  a.covers < a.slot && d.anns.all (·.covers ≤ a.covers) && d.bounds.all (·.entry ≤ a.covers) &&
    !d.removed.contains a.author

/-- The rule of the files: together they cover the snapshot's slots, and each is
in the newest announcement or new. -/
def fits (R : Rules) (W : World) (d : Device) (a : Ann) : Bool :=
  let now := if a.prep then [] else ((newest R d).map (·.names)).getD []
  spans W a.names a.covers && a.names.all fun n => now.contains n || fresh R W d a n

/-- The announcement a raise or reset entry applies, if it does. -/
def applies (anns : List Ann) (bounds : List Bound) (named : Nat) : Option Ann :=
  (anns.find? (·.slot == named)).filter fun r =>
    r.prep && anns.all (·.covers ≤ r.covers) && bounds.all (·.entry ≤ r.covers)

/-! ## Rows -/

def setRow (rows : Rows) (key : Nat) (r : Rec) : Rows :=
  let rest := rows.filter (·.1 != key)
  rest.takeWhile (·.1 < key) ++ (key, r) :: rest.dropWhile (·.1 < key)

def recordOf (rows : Rows) (key : Nat) : Rec :=
  ((rows.find? (·.1 == key)).map (·.2)).getD {}

def setMark (marks : List (Nat × Nat)) (key slot : Nat) : List (Nat × Nat) :=
  let rest := marks.filter (·.1 != key)
  rest.takeWhile (·.1 < key) ++ (key, slot) :: rest.dropWhile (·.1 < key)

/-- Forgets the marks through the end of a newer whole file. -/
def dropMarks (d : Device) (base : Nat) : Device :=
  let base := max d.base base
  { d with base, marks := d.marks.filter (base < ·.2) }

def epochOf (d : Device) : Option Name := (lastBound d).bind (·.named.names.head?)

/-- The rows a raise gives: its file's, and the writes after its coverage. -/
def raised (W : World) (r : Ann) (entry : Nat) : Rows :=
  let base := ((r.names.head?.bind W.file).map (·.rows)).getD []
  (List.range entry).foldl (init := base) fun rows i =>
    if r.covers < i + 1 then
      match W.log[i]? with
      | some (.write key) =>
        setRow rows key { recordOf rows key with epoch := r.names.head?, slot := i + 1 }
      | some (.refused key) => setRow rows key { recordOf rows key with refused := i + 1 }
      | _ => rows
    else rows

/-! ## Applying a slot -/

def noteLast (d : Device) (names : List Name) : List Name :=
  names.foldl (init := d.last) fun last n =>
    if ((last.find? (·.1 == n.1)).map (·.2)).getD 0 < n.2 then
      let rest := last.filter (·.1 != n.1)
      rest.takeWhile (·.1 < n.1) ++ n :: rest.dropWhile (·.1 < n.1)
    else last

/-- Applies the slot after `d.applied`. `me` is the device, when it is one that
has operations. -/
def apply (R : Rules) (W : World) (me : Option Nat) (d : Device) (e : Entry) : Device :=
  let s := d.applied + 1
  let d := { d with applied := s }
  match e with
  | .write key =>
    { d with rows := setRow d.rows key { recordOf d.rows key with epoch := epochOf d, slot := s }
             marks := setMark d.marks key s }
  | .refused key =>
    { d with rows := setRow d.rows key { recordOf d.rows key with refused := s }
             marks := if R.markRefused then setMark d.marks key s else d.marks }
  | .remove who => { d with removed := who :: d.removed }
  | .announce author covers prep names =>
    let a : Ann := ⟨s, author, covers, prep, names⟩
    let ok := passes d a && fits R W d a
    let settle (op : Option Op) : Option Op := op.map fun
      | .announced own c ns true =>
        if c != covers || ns != names then .announced own c ns true
        else match own with
          | [f] => if ok && prep then .ready f s else .uploaded own
          | _ => .uploaded own
      | op => op
    let d := if me == some author then
        if prep then { d with prep := settle d.prep }
        else
          let part := settle d.part
          { d with part := if ok && part != d.part then none else part }
      else d
    if ok then
      let d := { d with anns := a :: d.anns, notes := .accepted a :: d.notes, last := noteLast d names }
      let ends := (names.filterMap W.file).filterMap fun f => if f.a == 0 then some f.b else none
      if prep then d else dropMarks d (ends.foldl max 0)
    else d
  | .raise named =>
    match applies d.anns d.bounds named with
    | some r =>
      dropMarks { d with bounds := ⟨s, r⟩ :: d.bounds, rows := raised W r s,
                         notes := .entry s named (some r) :: d.notes } r.covers
    | none => { d with notes := .entry s named none :: d.notes }

/-! ## Loading -/

def missing : String := "The floor's snapshot names a deleted file."
def raiseGone : String := "A device applies a raise whose file was deleted."

/-- The history the notes give. With `answers` each raise keeps the answer its
writer got; without it, the loader judges it again. -/
def history (R : Rules) (notes : List Note) : List Ann × List Bound :=
  notes.reverse.foldl (init := ([], [])) fun (anns, bounds) n =>
    match n with
    | .accepted a => (a :: anns, bounds)
    | .entry s named applied =>
      match if R.answers then applied else applies anns bounds named with
      | some r => (anns, ⟨s, r⟩ :: bounds)
      | none => (anns, bounds)

def insertNote (n : Note) : List Note → List Note
  | [] => [n]
  | m :: rest => if m.slot < n.slot then n :: m :: rest
      else if m.slot == n.slot then m :: rest else m :: insertNote n rest

/-- An operation of device `who` after a load. When the load covers its
announcement, the loaded history says whether that was accepted. When it was
refused, or a file's writer forgot it, the device announces its files again. -/
def settled (W : World) (who : Nat) (d : Device) (prep : Bool) : Option Op → Option Op
  | some (.announced own covers names true) =>
    let sent := Entry.announce who covers prep names
    if !(W.log.take d.applied).contains sent then some (.announced own covers names true)
    else match d.anns.find? fun a => a.author == who && a.prep == prep &&
        a.covers == covers && a.names == names with
      | some a => if prep then own.head?.map (.ready · a.slot) else none
      | none => some (.uploaded own)
  | op => op

/-- Loads the snapshot the floor names, or starts at slot 1 when there is none.
`who` is the device, with what it had before. -/
def load (R : Rules) (W : World) (who : Nat) (old : Device) : Except String Device := do
  let kept (d : Device) : Device :=
    { d with next := old.next, part := settled W who d false old.part
             prep := settled W who d true old.prep }
  match W.floor.name with
  | none => return kept {}
  | some a =>
    let mut fs : List File := []
    for n in a.names do
      if W.deleted.contains n then throw missing
      let some f := W.file n | throw missing
      fs := f :: fs
    if !spans W a.names a.covers then throw "The floor's snapshot has no file for some slot."
    let mut rows : Rows := []
    let mut marks : List (Nat × Nat) := []
    for f in fs do
      for (key, _) in f.rows do
        let reach := fs.filter fun g => g.rows.any (·.1 == key)
        let best := reach.foldl (init := f) fun g h => if g.b < h.b then h else g
        if let some (_, r) := best.rows.find? (·.1 == key) then
          rows := setRow rows key r
          if best.a != 0 then marks := setMark marks key best.b
    let notes := fs.foldl (init := []) fun ns f => f.notes.foldl (init := ns) fun ns n => insertNote n ns
    let (anns, bounds) := history R notes
    let last := fs.foldl (init := []) fun l f => noteLast { last := l } f.last
    let removed := (W.log.take a.covers).filterMap fun
      | Entry.remove who => some who
      | _ => none
    let base := fs.foldl (init := 0) fun n f => if f.a == 0 then max n f.b else n
    return kept { applied := a.covers, loaded := a.covers, rows, marks, base, anns, bounds, notes
                  last, removed }

/-- Reads every kept slot after `d.applied`, through `through`. -/
def readOn (R : Rules) (W : World) (d : Device) (through : Nat) : Except String Device := do
  let mut d := d
  for _ in List.range (through - d.applied) do
    if d.applied + 1 < W.floor.first then throw "A loading device needs a deleted slot."
    if let some e := W.log[d.applied]? then
      let before := d.bounds.length
      d := apply R W none d e
      if d.bounds.length > before then
        if let some b := lastBound d then
          if b.named.names.any W.deleted.contains then throw raiseGone
          if b.named.covers < d.loaded then throw "A raise needs slots that the loaded snapshot covers."
  return d

/-! ## Files -/

/-- The file a device writes from its own rows. One that starts at slot 1 has
each row, and any other has the rows with a mark after slot `a`. -/
def cut (d : Device) (who a : Nat) (whole : Bool) : File :=
  let name := (who, d.next + 1)
  let rows := if whole then d.rows.map fun (k, r) => (k, { r with epoch := some name })
    else d.rows.filter fun (k, _) => a == 0 || d.marks.any fun (key, slot) => key == k && a < slot
  { name, whole, a, b := d.applied, rows, notes := d.notes.filter (a < ·.slot), last := d.last }

def forgettable (first : Nat) (d : Device) (r : Ann) : Bool :=
  d.bounds.all (·.named.slot != r.slot) &&
    d.anns.any (r.covers < ·.covers) && r.slot < first &&
    d.anns.any (fun o => !o.prep && r.slot < o.slot) &&
    d.capture.all (·.name.all (·.slot != r.slot))

/-- The files of `whose` folder that no kept announcement names and no open
operation of the listing device does. -/
def listed (R : Rules) (W : World) (d : Device) (whose : Nat) : List Name :=
  let opens := if R.spareOpen then (d.part.toList ++ d.prep.toList).flatMap Op.names else []
  (W.files.map (·.name)).filter fun n =>
    n.1 == whose && !W.deleted.contains n && d.anns.all (!·.names.contains n) && !opens.contains n

/-! ## Events -/

inductive Event where
  | write (key : Nat)
  | refused (key : Nat)
  | read (d : Nat)
  /-- Write and upload a file that starts at the `from_`-th possible slot. -/
  | cut (d from_ : Nat)
  | prepare (d : Nat)
  /-- Choose the names of an ordinary announcement, or of a preparation. -/
  | choose (d : Nat) (prep : Bool)
  | send (d : Nat) (prep : Bool)
  | raise (d : Nat)
  /-- A faulty device names its preparation's file in an ordinary announcement. -/
  | borrow (d : Nat)
  | abandon (d : Nat) (prep : Bool)
  | forget (d : Nat)
  | list (d whose : Nat)
  /-- Journal a floor write; `first` follows the `past`-th usable announcement. -/
  | capture (d past : Nat)
  | land (d : Nat)
  | remove (d : Nat)
  deriving Repr

def World.set (W : World) (d : Nat) (x : Device) : World := { W with devices := W.devices.set d x }

/-- The slots an ordinary file may start after: none, or the end of a file that
stays named, which the marks reach back to. -/
def starts (R : Rules) (W : World) (d : Device) : List Nat :=
  let now := newest R d
  let fs := ((now.map (·.names)).getD []).filterMap W.file
  (0 :: ((now.map (·.covers)).toList ++ fs.map (·.b)).filter (d.base ≤ ·)).eraseDups

/-- The names a device announces with the files it uploaded: the newest
announcement's files that these don't replace. -/
def choice (R : Rules) (d : Device) (files own : List File) : Nat × List Name :=
  let now := newest R d
  let others := ((now.map (·.names)).getD []).filterMap fun n => files.find? (·.name == n)
  let left := others.filter fun g => own.all fun f => !(f.a ≤ g.a && g.b ≤ f.b)
  (own.foldl (init := (now.map (·.covers)).getD 0) fun n f => max n f.b,
    own.map (·.name) ++ left.map (·.name))

/-- The files a device announces: those it uploaded, and one more for the slots
after them when an accepted preparation or a raise is past them. -/
def toAnnounce (R : Rules) (W : World) (d : Device) (who : Nat) (own : List Name) : List File :=
  let files := own.filterMap W.file
  let covers := (choice R d W.files files).1
  if d.anns.all (·.covers ≤ covers) && d.bounds.all (·.entry ≤ covers) then files else cut d who covers false :: files

def step (R : Rules) (W : World) (e : Event) : Option World := do
  let append (W : World) (x : Entry) : World := { W with log := W.log ++ [x] }
  let gone (d : Nat) : Bool := W.log.contains (.remove d)
  match e with
  | .write key => some (append W (.write key))
  | .refused key => some (append W (.refused key))
  | .remove d => if gone d then none else some (append W (.remove d))
  | .read d =>
    let x ← W.devices[d]?
    guard (x.applied < W.log.length)
    if x.applied + 1 < W.floor.first then
      match load R W d x with
      | .ok x => some (W.set d x)
      | .error why => some { W with bad := some why }
    else
      let e ← W.log[x.applied]?
      let y := apply R W (some d) x e
      let lost := y.bounds.length > x.bounds.length &&
        (lastBound y).any fun b => b.named.names.any W.deleted.contains
      let W := W.set d y
      some (if lost then { W with bad := some raiseGone } else W)
  | .cut d from_ =>
    let x ← W.devices[d]?
    guard (x.part.isNone && !gone d && 0 < x.applied)
    let a ← (starts R W x)[from_]?
    guard (a < x.applied && x.bounds.all (·.entry ≤ x.applied))
    let f := cut x d a false
    some { W.set d { x with next := x.next + 1, part := some (.uploaded [f.name]) } with files := f :: W.files }
  | .prepare d =>
    let x ← W.devices[d]?
    guard (x.prep.isNone && !gone d && 0 < x.applied)
    let f := cut x d 0 true
    some { W.set d { x with next := x.next + 1, prep := some (.uploaded [f.name]) } with files := f :: W.files }
  | .choose d prep =>
    let x ← W.devices[d]?
    let .uploaded own ← (if prep then x.prep else x.part) | none
    if prep then
      let f ← own.head?.bind W.file
      guard (x.anns.all (·.covers ≤ f.b) && x.bounds.all (·.entry ≤ f.b))
      some (W.set d { x with prep := some (.announced own f.b own false) })
    else
      let own := toAnnounce R W x d own
      guard (!R.inEpoch || own.all fun f => x.bounds.all (·.entry ≤ f.b))
      let more := own.filter fun f => (W.file f.name).isNone
      let W := { W with files := more ++ W.files }
      let (covers, names) := choice R x W.files own
      guard (spans W names covers)
      some (W.set d { x with next := x.next + more.length
                             part := some (.announced (own.map (·.name)) covers names false) })
  | .borrow d =>
    let x ← W.devices[d]?
    let .ready name _ ← x.prep | none
    let f ← W.file name
    some (append W (.announce d f.b false [name]))
  | .send d prep =>
    let x ← W.devices[d]?
    let .announced own covers names false ← (if prep then x.prep else x.part) | none
    let op := some (Op.announced own covers names true)
    let W := append W (.announce d covers prep names)
    some (W.set d (if prep then { x with prep := op } else { x with part := op }))
  | .raise d =>
    let x ← W.devices[d]?
    let .ready _ slot ← x.prep | none
    some ((append W (.raise slot)).set d { x with prep := none })
  | .abandon d prep =>
    let x ← W.devices[d]?
    let op ← if prep then x.prep else x.part
    match op with
    | .announced _ _ _ true => none
    | _ => some (W.set d (if prep then { x with prep := none } else { x with part := none }))
  | .forget d =>
    let x ← W.devices[d]?
    let out := x.anns.filter (forgettable W.floor.first x)
    guard (!out.isEmpty)
    some (W.set d { x with
      anns := x.anns.filter (!out.contains ·)
      notes := x.notes.filter fun
        | .accepted a => !out.contains a
        | _ => true })
  | .list d whose =>
    let x ← W.devices[d]?
    guard (d == whose || (x.removed.contains whose && !gone d))
    let out := listed R W x whose
    guard (!out.isEmpty)
    some { W with deleted := W.deleted ++ out }
  | .capture d past =>
    let x ← W.devices[d]?
    guard (x.capture.isNone && !gone d && W.floor.first ≤ x.applied + 1)
    let able := x.anns.filter fun a => !a.prep && usable x a
    let name ← able.head?
    guard ((W.floor.name.map (·.covers)).getD 0 ≤ name.covers)
    let firsts := (W.floor.first :: able.map (·.covers + 1)).filter (W.floor.first ≤ ·)
    let first ← firsts[past]?
    some (W.set d { x with capture := some ⟨first, some name, W.floor.version⟩ })
  | .land d =>
    let x ← W.devices[d]?
    let c ← x.capture
    let W := W.set d { x with capture := none }
    some (if c.version == W.floor.version then { W with floor := { c with version := c.version + 1 } } else W)

/-! ## What has to hold -/

/-- A device that read the whole log and forgot nothing. -/
def truth (R : Rules) (W : World) (through : Nat) : Device :=
  (W.log.take through).foldl (apply { R with answers := true } W none) {}

/-- What `d` has that isn't as `t`, which forgot nothing, has it. -/
def differs (d t : Device) : Option String :=
  if d.bounds != t.bounds then some "raises and resets"
  else if d.rows != t.rows then some "rows"
  else if d.anns.find? (usable d) != t.anns.find? (usable t) then some "newest usable announcement"
  else if d.anns.any (!t.anns.contains ·) then some "accepted announcements"
  else none

/-- The first broken promise, if there is one. -/
def verdict (R : Rules) (W : World) : Option String := Id.run do
  if let some why := W.bad then return some why
  let all := truth R W W.log.length
  -- Promise 1: a new device loads the floor's snapshot and reads on.
  match load R W W.devices.length {} with
  | .error why => return some why
  | .ok d =>
    match readOn R W d W.log.length with
    | .error why => return some why
    | .ok d => if let some what := differs d all then
        return some s!"A new device that loads and reads on differs from the log in its {what}."
  -- Promise 2: the newest usable announcement and the latest raise can be loaded.
  if let some a := all.anns.find? (usable all) then
    if a.names.any W.deleted.contains then return some "The newest usable announcement names a deleted file."
  if let some b := lastBound all then
    if b.named.names.any W.deleted.contains then return some "The last raise names a deleted file."
  -- Promise 3: each device answers as one that forgot nothing.
  for d in W.devices do
    if let some what := differs d (truth R W d.applied) then
      return some s!"A device differs from one that forgot nothing in its {what}."
  -- Promise 4: a device that has read the log can announce the files it uploaded
  -- that reach the last raise.
  for (d, who) in W.devices.zipIdx do
    if d.applied == W.log.length && !all.removed.contains who then
      if let some (.uploaded own) := d.part then
        let own := toAnnounce R W d who own
        if own.all fun f => d.bounds.all (·.entry ≤ f.b) then
          let V := { W with files := own.filter (fun f => (W.file f.name).isNone) ++ W.files }
          let (covers, names) := choice R d V.files own
          let a : Ann := ⟨W.log.length + 1, who, covers, false, names⟩
          if !(passes all a && fits R V all a) then return some "A device can't announce a file that it uploaded."
  return none

/-! ## The search -/

structure Config where
  devs : Nat := 3
  keys : Nat := 2
  /-- The most slots a sequence writes. -/
  slots : Nat := 14
  raises : Bool := true
  removes : Bool := false
  /-- What happened before each sequence. -/
  before : List Event := []

def Config.events (c : Config) (W : World) : List Event :=
  let more := W.log.length < c.slots
  (if more then (List.range c.keys).map .write ++ (List.range c.keys).map .refused else []) ++
  (if c.removes && more then [.remove (c.devs - 1)] else []) ++
  (List.range c.devs).flatMap fun d =>
    [.read d, .read d, .read d, .cut d 0, .cut d 1, .cut d 2, .choose d false, .choose d false,
      .abandon d false, .forget d, .forget d, .list d d, .list d d,
      .capture d 0, .capture d 1, .capture d 2, .land d, .land d] ++
    (if more then [.send d false, .send d false] else []) ++
    (if c.raises then [.prepare d, .choose d true, .choose d true, .abandon d true] ++
      (if more then [.send d true, .send d true, .borrow d, .raise d, .raise d, .raise d, .raise d] else [])
      else []) ++
    (if c.removes then [.list d (c.devs - 1)] else [])

def words : Event → String
  | .write key => s!"a device writes row {key}"
  | .refused key => s!"an edit of row {key} is refused"
  | .read d => s!"device {d} reads"
  | .cut d i => s!"device {d} uploads a file (start {i})"
  | .prepare d => s!"device {d} uploads a raise's snapshot"
  | .choose d p => s!"device {d} journals its {if p then "raise's " else ""}announcement"
  | .send d p => s!"device {d} sends its {if p then "raise's " else ""}announcement"
  | .borrow d => s!"device {d} announces its raise's file as an ordinary one"
  | .raise d => s!"device {d} sends its raise"
  | .abandon d p => s!"device {d} abandons its {if p then "raise" else "snapshot"}"
  | .forget d => s!"device {d} forgets announcements"
  | .list d w => s!"device {d} deletes device {w}'s unnamed files"
  | .capture d i => s!"device {d} journals a floor (first {i})"
  | .land d => s!"device {d}'s floor lands"
  | .remove d => s!"a device removes device {d}"

def play (R : Rules) (W : World) (es : List Event) : World :=
  es.foldl (fun W e => (step R W e).getD W) W

def start (c : Config) : World := play {} { devices := List.replicate c.devs {} } c.before

/-- Device 0 sends a raise that is refused, because its own ordinary
announcement, sent after the raise's, covers more. -/
def refusedRaise : List Event :=
  [.write 0, .read 0, .prepare 0, .choose 0 true, .send 0 true, .read 0,
    .cut 0 0, .choose 0 false, .send 0 false, .read 0, .raise 0, .read 0]

/-- Leaves out each event that the failure doesn't need. -/
partial def shrink (R : Rules) (W : World) (why : String) (es : List Event) : List Event := Id.run do
  let mut es := es
  let mut i := 0
  while i < es.length do
    let fewer := es.eraseIdx i
    if verdict R (play R W fewer) == some why then es := fewer; i := 0 else i := i + 1
  return es

/-- Random sequences. Prints each kind of failure once, made short, and returns
how many sequences failed. -/
def walks (R : Rules) (c : Config) (count len seed : Nat) : IO Nat := do
  let mut x := seed
  let mut found : List String := []
  let mut bad := 0
  let mut raised := 0
  let mut floors := 0
  let mut deleted := 0
  let mut several := 0
  for _ in List.range count do
    let mut W := start c
    let mut path := []
    let mut failed := false
    for _ in List.range len do
      if failed then break
      let es := c.events W
      -- Draws until an event can happen, so that each one that can is as likely.
      let mut picked := none
      for _ in List.range 200 do
        x := (x * 6364136223846793005 + 1442695040888963407) % (2 ^ 64)
        if let some e := es[(x / 2 ^ 33) % es.length]? then
          if let some X := step R W e then
            picked := some (e, X)
            break
      if let some (e, X) := picked then
        W := X
        path := e :: path
        if let some why := verdict R W then
          failed := true
          bad := bad + 1
          if !found.contains why then
            found := why :: found
            IO.println s!"  {why}"
            for e in shrink R (start c) why path.reverse do IO.println s!"      {words e}"
            (← IO.getStdout).flush
    if W.devices.any (!·.bounds.isEmpty) then raised := raised + 1
    if 1 < W.floor.first then floors := floors + 1
    if !W.deleted.isEmpty then deleted := deleted + 1
    if W.floor.name.any (1 < ·.names.length) then several := several + 1
  IO.println s!"  {count} sequences ({raised} with an applied raise, {floors} with deleted slots, {deleted} with deleted files, {several} with a floor of several files): {bad} fail"
  (← IO.getStdout).flush
  return bad

/-- Each sequence through a depth, on few devices. -/
def each (R : Rules) (c : Config) (depth : Nat) : IO Nat := do
  let mut seen : Std.HashSet UInt64 := {}
  let mut level : Array (World × List Event) := #[(start c, [])]
  let mut bad := 0
  for n in List.range depth do
    let mut next : Array (World × List Event) := #[]
    for (W, path) in level do
      for e in c.events W do
        if let some X := step R W e then
          let h := hash X
          if !seen.contains h then
            seen := seen.insert h
            match verdict R X with
            | some why =>
              if bad == 0 then
                IO.println s!"  {why}"
                for e in (e :: path).reverse do IO.println s!"      {words e}"
              bad := bad + 1
            | none => next := next.push (X, e :: path)
    IO.println s!"  {n + 1} events: {next.size} new states, {bad} bad so far"
    (← IO.getStdout).flush
    level := next
  return bad

/-- Runs one part. A part named after a rule turns that rule off and has to
find a failure; any other has to find none. -/
def main (args : List String) : IO UInt32 := do
  let arg (i d : Nat) := ((args[i]?).bind (·.toNat?)).getD d
  let count := arg 1 2000
  let seed := arg 2 7
  let all : Config := {}
  let few (n : Nat) : Config := { devs := n, keys := 1 }
  let refused (n : Nat) : Config := { few n with raises := false, before := refusedRaise }
  let holds (R : Rules) (c : Config) : IO UInt32 := do
    return if (← walks R c count 70 seed) == 0 then 0 else 1
  let fails (R : Rules) (c : Config) : IO UInt32 := do
    if (← walks R c count 70 seed) == 0 then
      IO.println "  the rule is off, and no sequence fails"
      return 1
    return 0
  match args[0]?.getD "raises" with
  | "raises" => holds {} all
  | "ordinary" => holds {} { all with raises := false }
  | "removed" => holds {} { all with removes := true }
  | "one" => holds {} (few 1)
  | "refused" => holds {} (refused 2)
  | "two" => holds {} (few 2)
  | "each" => return if (← each {} { all with devs := 2, keys := 1 } (arg 1 6)) == 0 then 0 else 1
  | "anyFile" => fails { new := .any } { few 2 with raises := false }
  | "unseen" => fails { new := .unseen } { few 2 with raises := false }
  | "numbered" => fails { new := .numbered } all
  | "oldEpoch" => fails { inEpoch := false } (few 2)
  | "newestOfAll" => fails { usable := false } all
  | "judgeAgain" => fails { answers := false } (refused 1)
  | "listOpen" => fails { spareOpen := false } all
  | "mixed" => fails { apart := false } all
  | "unmarked" => fails { markRefused := false } { few 1 with raises := false }
  | other => IO.println s!"no part {other}"; return 1

end SnapshotSearch

def main (args : List String) : IO UInt32 := SnapshotSearch.main args
