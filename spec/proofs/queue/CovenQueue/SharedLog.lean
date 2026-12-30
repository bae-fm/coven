import CovenQueue.AudienceState

/-!
# One log and whole devices

A running model of coven's sync: one shared log of slots, devices that read it,
write over what they show, migrate, raise, rebuild, load and forget, and a list
of events that moves them. `SharedLogRunner` runs each short sequence of events
and long random ones, and checks after each that the promises of `verdict` hold.

`landed` state comes from slots alone. What the app sees is the queue laid over
it (`shown`), made whole again each time. The app's edits, their sources and a
migration read that.

Each rule under test is a field of `Rules`, so that the search shows what fails
without it.

Left out: foreign-key actions, permissions, merge losses, files, clocks that
disagree, resets, crashes, floors that delete slots, and a captured edit that
is refused when it lands.
-/

namespace CovenQueue.SharedLog

/-- A migration of the app, from the version before it. -/
structure Migration where
  breaking : Bool := true
  /-- `OldWrites::Drop`: a late old write is kept as lost. Otherwise a
  converter reads it. -/
  drops : Bool := false
  /-- The converter leaves `note` out, though the table keeps it. -/
  omits : Bool := false
  /-- It rewrites each title. -/
  rewrites : Bool := true
  deriving Repr, Inhabited

/-- The app's migrations to versions 2, 3 and so on. -/
abbrev App := List Migration

/-- The newest breaking version at or below `v`: 1 when there is none. -/
def breakingAt (app : App) (v : Nat) : Nat :=
  ((app.zipIdx 2).filter fun (m, n) => m.breaking && decide (n ≤ v)).foldl (fun _ (_, n) => n) 1

/-- The rules under test. -/
structure Rules where
  /-- An end in an own state is pending until a raise lands. -/
  pendingEnds : Bool := true
  /-- A load replaces the audience's records whole. -/
  replaceKept : Bool := true
  /-- A part of this device's is read as its migration read it while the
  audience is in the own state that captured it, and by the converters after.
  Without it, one captured prefix covers each audience for good. -/
  capturedByState : Bool := true
  /-- What hasn't landed can't stop. -/
  landedEnds : Bool := true
  /-- What a write had read is worked out by `Facts.sharedRead`. -/
  sharedRead : Bool := true
  /-- Not a rule: forget a pending end once each device has read some slot. -/
  forgetPending : Bool := false
  /-- A device counts its own landed writes, as the other devices do, when it
  decides what to forget. -/
  countsItself : Bool := true
  /-- An end caused by a slot that a load reads again below the raise is dated
  at the raise. -/
  replayAtRaise : Bool := true
  /-- A rebuilt state captured its marker and no other write. -/
  rebuildCapturesMarker : Bool := true
  /-- A captured part goes through the converters up to the version that the
  rows had when the migration read it. Without it, it is read as written. -/
  capturedAsRead : Bool := true
  /-- A device that isn't registered queues no marker: the audiences that wait
  for their rebuild get one in the commit that applies its registration. -/
  markerAwaitsRegistration : Bool := true
  deriving Repr, Inhabited

inductive Slot where
  | writes (ws : List Write)
  | raise (dev aud ver covers : Nat) (body : AState)
  | snapshot (dev aud ver covers : Nat) (body : AState)
  | delete (aud : Nat)
  /-- The registration of a device that the store didn't begin with: the
  admission of one that joins by invite, which loads after it, or the entry that
  a restored one claims once it has loaded. -/
  | join (dev : Nat)
  /-- The circle `aud`, made by `dev`'s member at the version `base`. -/
  | make (dev aud base : Nat)
  /-- `dev`'s member joins the circle `aud`. -/
  | admit (dev aud : Nat)
  deriving BEq, Hashable, Repr, Inhabited

/-- What makes an audience's state a device's own. -/
structure Own where
  /-- The number of the migration write that made it. -/
  marker : Nat
  /-- What each migration of it read of this device's queue: the writes through
  this number, shown in rows of this breaking version. A rebuild read none. -/
  read : List (Nat × Nat)
  deriving BEq, Hashable, Repr, Inhabited

inductive Held where
  /-- The device doesn't read the audience. -/
  | unread
  | state (s : AState) (own : Option Own)
  /-- The audience waits for its rebuild under this marker (§18.3). -/
  | waiting (marker : Nat)
  /-- The audience waits for its rebuild, and its device, which isn't
  registered, has queued no marker (§18.3). -/
  | unmarked
  deriving BEq, Hashable, Repr, Inhabited

/-- What a device still has to raise. -/
structure Capture where
  aud : Nat
  ver : Nat
  through : Nat
  deriving BEq, Hashable, Repr, Inhabited

structure Device where
  dev : Nat
  app : Nat := 1
  applied : Nat := 0
  next : Nat := 1
  queue : List Write := []
  held : List Held
  captures : List Capture := []
  /-- Its migration writes, with the changes that their slots don't carry. -/
  markers : List Write := []
  /-- A raise's snapshot that was taken: audience, version, coverage, body. -/
  taken : List (Nat × Nat × Nat × AState) := []
  /-- A circle that its member prepared at this version. -/
  making : Option Nat := none
  /-- It hasn't joined the store, nor begun to restore it. -/
  away : Bool := false
  /-- Its program lied about what it had read. Its own state follows no rule
  then, so no promise covers it, and it announces nothing. -/
  lied : Bool := false
  /-- Why it can't go on. -/
  broken : Option String := none
  deriving BEq, Hashable, Repr, Inhabited

structure World where
  log : List Slot := []
  devs : List Device
  clock : Nat := 1
  edits : Nat := 0
  deriving BEq, Hashable, Repr, Inhabited

/-- What a promise is checked under. -/
structure Setting where
  rules : Rules := {}
  app : App := [{}]
  /-- Audience 1 is a circle: device 0 makes it in slot 1, and these devices
  join it in the slots after. With `none`, an event makes it. -/
  circle : Option (List Nat) := none
  devs : Nat := 2
  /-- How many of them, the last ones, aren't there from the start. -/
  late : Nat := 0
  /-- Whether those also restore: load first and register after, as well as
  join by invite. -/
  restores : Bool := false
  auds : Nat := 1
  deriving Repr, Inhabited

def w0 : WId := ⟨0, 0⟩
def noRow (shape : Nat) : AState := { shape }
/-- The store as it begins: one note, which each device has read. -/
def firstRow : AState :=
  let c : Cell := ⟨⟨w0, 1⟩, w0, 0⟩
  { shape := 1, gen := 1, supply := some (w0, 0), title := some c, color := some c, note := some c,
    kept := [⟨w0, true, .current⟩], accepted := [w0] }

/-! ## Facts of the log -/

def slotsIn (log : List Slot) (after through : Nat) : List (Nat × Slot) :=
  ((log.take through).zipIdx 1).filterMap fun (s, i) => if after < i then some (i, s) else none

def landedIn (log : List Slot) (k : Nat) : List (Nat × Write) :=
  (slotsIn log 0 k).flatMap fun (i, s) => match s with
    | .writes ws => ws.map (i, ·)
    | _ => []

/-- The version that audience `a` had reached at slot `k`: 0 for a circle that
nobody had made. A circle is made at the later of the version its creation
recorded and the store's at that slot (§15.5). -/
def reached (log : List Slot) (a k : Nat) : Nat :=
  ((log.take k).foldl (init := (if a == 0 then 1 else 0, 1)) fun (v, store) s => match s with
    | .make _ b base => (if a == b then max base store else v, store)
    | .raise _ b ver _ _ =>
      (if a == b then max v ver else v, if b == 0 then max store ver else store)
    | _ => (v, store)).1

def deleted (log : List Slot) (k a : Nat) : Bool :=
  (log.take k).any fun | .delete b => a == b | _ => false

def reads (log : List Slot) (k d a : Nat) : Bool :=
  a == 0 || (log.take k).any fun
    | .make e b _ => e == d && a == b
    | .admit e b => e == d && a == b
    | _ => false

/-- The newest raise of `a` in the first `k` slots. -/
def lastRaise (log : List Slot) (k a : Nat) : Option (Nat × Nat × Nat × AState) :=
  (slotsIn log 0 k).foldl (init := none) fun r (i, s) => match s with
    | .raise _ b ver covers body => if a == b then some (i, ver, covers, body) else r
    | _ => r

def facts (app : App) (log : List Slot) (a : Nat) (queue : List Write) : Facts where
  reached := reached log a
  breaking := breakingAt app
  markers := ((landedIn log log.length).map (·.2) ++ queue).filter (·.marker)

def before (log : List Slot) (k : Nat) (extra : List Write) (x : WId) : Bool :=
  x == w0 || (landedIn log k).any (fun (_, w) => w.id.dev == x.dev && x.num ≤ w.id.num) ||
    extra.any fun w => w.id.dev == x.dev && x.num ≤ w.id.num

/-! ## Reading a part -/

/-- The form that the migrations in `(old, new]` give a title, if one of them
rewrites it. -/
def rewritten (app : App) (old new : Nat) : Option Nat :=
  ((app.zipIdx 2).filter fun (m, n) =>
    m.breaking && m.rewrites && decide (old < n) && decide (n ≤ new)).getLast?.map (·.2)

/-- The form that titles have in rows of version `v`. -/
def formAt (app : App) (v : Nat) : Nat := (rewritten app 1 v).getD 1

/-- What the converters of the migrations in `(old, new]` make of a part. -/
def convert (app : App) (old new : Nat) (sets : List (Col × Val)) : Reading :=
  let crossed := (app.zipIdx 2).filter fun (m, n) => m.breaking && decide (old < n) && decide (n ≤ new)
  let form (n : Nat) := ((crossed.filter (·.1.rewrites)).getLast?.map (·.2)).getD n
  if crossed.any (·.1.drops) then .excluded
  else if crossed.isEmpty then .asWritten
  else .converted ((sets.filter fun (c, _) => c != .color && !(c == .note && crossed.any (·.1.omits))).map
    fun (c, v) => if c == .title then (c, { v with form := form v.form }) else (c, v))

/-- Whose eyes read the log: a device, or nobody's, as a new device's load. -/
structure Reader where
  dev : Option Nat := none
  markers : List Write := []
  queue : List Write := []
  /-- The one captured prefix that covers each audience for good, for the
  search without `capturedByState`. -/
  prefix_ : Option Nat := none

def Reader.of (dv : Device) : Reader :=
  ⟨some dv.dev, dv.markers, dv.queue, (dv.markers.map (·.id.num)).max?⟩

/-- When this device's own state shows `w`: the version of the rows in which the
migration that captured it read it. A migration write is read in the state that
it made or changed, and in no other. -/
def capturedIn (R : Rules) (reader : Reader) (s : AState) (own : Option Own) (w : Write) : Option Nat :=
  if reader.dev != some w.id.dev then none
  else if R.capturedByState then own.bind fun o =>
    if w.marker then if o.marker ≤ w.id.num then some s.shape else none
    else (o.read.find? fun (n, _) => decide (w.id.num ≤ n)).map (·.2)
  else match reader.prefix_ with
    | some n => if w.id.num ≤ n then some 1 else none
    | none => none

/-- Apply `w` to audience `a` as slot `k`, or with `slot` none as a write that
waits in the reader's queue. `seen` are the writes that landed before it or
wait before it, and `date` is the slot its ends would have. -/
def applyTo (S : Setting) (log : List Slot) (reader : Reader) (a : Nat) (s : AState) (own : Option Own)
    (w : Write) (k : Nat) (seen : WId → Bool) (date : Option Nat) : Except String AState := do
  let captured := capturedIn S.rules reader s own w
  -- a marker's changes are on its own device, and count in the state it made
  let w := if w.marker && captured.isSome then ((reader.markers.find? (·.id == w.id)).getD w) else w
  let some p := w.parts.find? (·.aud == a) | return s
  -- no device opens a deleted circle's part; its author has its own record
  if deleted log k a && reader.dev != some w.id.dev then return s
  for x in p.srcs do
    if !seen x then throw s!"source {x.dev}.{x.num} hasn't landed"
  let made := breakingAt S.app w.ver
  let read := match captured with
    | some shape => if w.marker || !S.rules.capturedAsRead then .asWritten else convert S.app made shape p.sets
    | none => if made > s.shape then .excluded else convert S.app made s.shape p.sets
  let e := match date with
    | some n => if S.rules.pendingEnds && own.isSome then .pending else Stop.at n
    | none => .pending
  let rt := if S.rules.sharedRead then (facts S.app log a reader.queue).sharedRead w else w.rt
  let unlanded := if S.rules.landedEnds
    then (reader.markers.map (·.id)).filter fun m => m != w.id && !before log (k - if date.isSome then 1 else 0) [] m
    else []
  -- the promise on a genuine write's sources (`OwnState.genuine_counts`)
  if !w.forged && read != .excluded then
    for x in p.srcs do
      if s.counts rt x != s.accepted.contains x then
        throw s!"{w.id.dev}.{w.id.num} names {x.dev}.{x.num}, accepted {s.accepted.contains x}, counts {s.counts rt x}"
  let after := s.applyPart w p read rt e unlanded
  if w.marker && after.lost.contains w.id then throw "a migration write is refused"
  return after

/-- The queue over the landed state, as the app sees it. -/
def shown (S : Setting) (log : List Slot) (dv : Device) (a : Nat) (s : AState) (own : Option Own) :
    Except String AState := do
  let mut s := s
  let mut done := []
  for w in dv.queue do
    s ← applyTo S log (.of dv) a s own w dv.applied (before log dv.applied done) none
    done := done ++ [w]
  return s

/-- Apply the writes of the slots after `after` through `through`, dating their
ends at `floor` or later. -/
def replay (S : Setting) (log : List Slot) (reader : Reader) (a : Nat) (s : AState) (own : Option Own)
    (after through floor : Nat) : Except String AState := do
  let mut s := s
  for (i, slot) in slotsIn log after through do
    if let .writes ws := slot then
      let mut done := []
      for w in ws do
        let date := if S.rules.replayAtRaise then max i floor else i
        s ← applyTo S log reader a s own w i (before log (i - 1) done) (some date)
        done := done ++ [w]
  return s

/-- The shared state of `a` at slot `k`, read from the audience's beginning or
its newest raise: what a device that begins to read it loads. -/
def sharedAt (S : Setting) (log : List Slot) (a k : Nat) : Except String AState :=
  match lastRaise log k a with
  | some (r, _, covers, body) => do
    let s ← replay S log {} a (body.dated r) none covers r r
    replay S log {} a s none r k 0
  | none => replay S log {} a (if a == 0 then firstRow else noRow (breakingAt S.app (reached log a k))) none 0 k 0

/-! ## A device -/

/-- Install the shared state `body` of `a`, which covers slot `covers`, and read
on through slot `k`. Whatever state the device had of it ends. -/
def install (S : Setting) (log : List Slot) (dv : Device) (a ver covers k : Nat) (body : AState)
    (raise : Option Nat) : Except String Device := do
  let old := match dv.held[a]! with | .state s _ => s.kept | _ => []
  let s := match raise with | some r => body.dated r | none => body
  if s.kept.any (·.stop == .pending) then throw "a shared state has a pending end"
  let s := if S.rules.replaceKept then s else
    { s with kept := s.kept ++ old.filter fun k => !s.kept.any (·.w == k.w) &&
        !dv.markers.any (·.id == k.w) }
  -- a marker's changes are in the body, or in no history
  let dv := { dv with
    captures := dv.captures.filter fun c => !(c.aud == a && c.ver ≤ ver)
    taken := dv.taken.filter (·.1 != a)
    markers := dv.markers.map fun m => { m with parts := m.parts.filter (·.aud != a) } }
  let s ← replay S log (.of dv) a s none covers k (raise.getD 0)
  return { dv with held := dv.held.set a (.state s none) }

/-- The slot at which `d` joined, for one that wasn't there from the start. -/
def joinedAt (log : List Slot) (k d : Nat) : Option Nat :=
  ((slotsIn log 0 k).find? fun | (_, .join e) => e == d | _ => false).map (·.1)

def joined (S : Setting) (log : List Slot) (k d : Nat) : Bool :=
  decide (d + S.late < S.devs) || (joinedAt log k d).isSome

/-- Queue one migration write, read through slot `k`, for the rebuilds of the
audiences that have none. A waiting raise's prefix moves to it. -/
def mark (dv : Device) (k ts : Nat) : Device :=
  if !dv.held.contains .unmarked then dv else
  let m : Write := { id := ⟨dv.dev, dv.next⟩, ts, rt := k, ver := dv.app, marker := true, parts := [] }
  { dv with
    next := dv.next + 1, queue := dv.queue ++ [m], markers := dv.markers ++ [m]
    held := dv.held.map fun h => if h == .unmarked then .waiting m.id.num else h
    captures := dv.captures.map ({ · with through := m.id.num }) }

/-- Let the audiences `auds` wait for their rebuild from slot `k`: under a
marker once the device is registered, and with none before. -/
def wait (S : Setting) (log : List Slot) (dv : Device) (auds : List Nat) (k ts : Nat) : Device :=
  let dv := { dv with
    held := dv.held.zipIdx.map fun (h, a) => if auds.contains a then .unmarked else h
    captures := dv.captures.filter fun c => !auds.contains c.aud
    taken := dv.taken.filter fun t => !auds.contains t.1 }
  if S.rules.markerAwaitsRegistration && !joined S log k dv.dev then dv else mark dv k ts

/-- Apply slot `k`. A marker that it queues gets the timestamp `ts`. -/
def applySlot (S : Setting) (log : List Slot) (dv : Device) (k ts : Nat) (slot : Slot) :
    Except String Device := do
  let dv := { dv with applied := k }
  let d := dv.dev
  let breaking := breakingAt S.app dv.app
  match slot with
  | .writes ws =>
    -- a write reads at least the slot that registered its device (§7.1)
    if ws.any fun w => decide (w.rt < (joinedAt log k w.id.dev).getD 0) then
      throw "a write read less than the slot that registered its device"
    let mut held := dv.held
    for a in List.range held.length do
      if let .state s own := held[a]! then
        held := held.set a (.state (← replay S log (.of dv) a s own (k - 1) k 0) own)
    return { dv with held, queue := dv.queue.filter fun q => !ws.any (·.id == q.id) }
  | .raise _ a ver covers body =>
    if !reads log k d a || deleted log k a then return dv
    if ver < breaking then return wait S log dv [a] k ts
    install S log dv a ver covers k body (some k)
  | .delete a => return { dv with
      captures := dv.captures.filter (·.aud != a), taken := dv.taken.filter (·.1 != a)
      held := match dv.held[a]! with | .waiting _ | .unmarked => dv.held.set a .unread | _ => dv.held }
  | .make e a _ =>
    if e != d then return dv
    let made := reached log a k
    -- a circle prepared before this device's migration applies before the
    -- store's raise: the circle has no rows yet, so its state at the newer
    -- version is the device's
    if made < breaking then
      let through := ((dv.captures.map (·.through)).max?).getD (dv.next - 1)
      return { dv with
        held := dv.held.set a (.state (noRow breaking) (some ⟨dv.next, []⟩))
        captures := dv.captures ++ [⟨a, dv.app, through⟩] }
    return { dv with held := dv.held.set a (.state (noRow (breakingAt S.app made)) none) }
  | .admit e a =>
    if e != d || deleted log k a then return dv
    if breakingAt S.app (reached log a k) < breaking then return wait S log dv [a] k ts
    return { dv with held := dv.held.set a (.state (← sharedAt S log a k) none) }
  | .join e => return if e == d then mark dv k ts else dv
  | .snapshot .. => return dv

/-- Forget what no write that is still to be judged can name (§16.7): each
device's writes from now on had read at least what its last landed one had
(`OwnState.sharedRead_mono`). This device counts as the others do, since its
snapshots reach devices that will judge its writes. An audience is looked at
apart. -/
def forget (S : Setting) (log : List Slot) (n : Nat) (dv : Device) : Device :=
  let k := dv.applied
  let landed := (landedIn log k).map (·.2)
  let read (a : Nat) (w : Write) : Nat :=
    if S.rules.sharedRead then (facts S.app (log.take k) a dv.queue).sharedRead w else w.rt
  let queued (a : Nat) := dv.queue.map (read a)
  let through (a : Nat) : Nat :=
    -- in a deleted circle, this device judges its own queued writes and no other
    if deleted log k a then (queued a).foldl min k else
    let devs := (List.range n).filter fun d => (S.rules.countsItself || d != dv.dev) && joined S log k d
    let last := devs.map fun e =>
      ((landed.filter (·.id.dev == e)).map (read a)).foldl max ((joinedAt log k e).getD 0)
    (last ++ if S.rules.countsItself then [] else queued a).foldl min k
  { dv with held := dv.held.zipIdx.map fun (h, a) => match h with
      | .state s own =>
        let s := s.forget (through a)
        .state (if S.rules.forgetPending && through a != 0 then
          { s with kept := s.kept.filter (·.stop != .pending) } else s) own
      | h => h }

/-- A slot that a device on an older app can't apply (§18.2, §18.3). -/
def needsUpdate (dv : Device) : Slot → Bool
  | .writes ws => ws.any (·.ver > dv.app)
  | .raise _ _ ver _ _ | .snapshot _ _ ver _ _ => ver > dv.app
  | .make _ _ base => base > dv.app
  | .delete _ | .admit _ _ | .join _ => false

/-- **Rebuild** each audience whose marker has a slot (§18.3): convert its
shared rows as of the slot that the marker had read, then read on as a device
that held it would. -/
def rebuild (S : Setting) (log : List Slot) (dv : Device) : Except String Device := do
  let mut dv := dv
  for a in List.range dv.held.length do
    if let .waiting n := dv.held[a]! then
      let some m := dv.markers.find? (·.id.num == n) | throw "a rebuild has no marker"
      if before log dv.applied [] m.id then
        let input ← sharedAt S log a m.rt
        let shape := breakingAt S.app m.ver
        let form := rewritten S.app input.shape shape
        let s := input.convertRow shape form m.id m.ts [m.id]
        let part : List Part := ((s.title.filter fun _ => form.isSome).map fun t =>
          ⟨a, .update, s.gen, [(.title, t.val)],
            (input.supply.map (·.1)).toList ++ (input.title.map (·.setter)).toList⟩).toList
        let own : Own := ⟨n, if S.rules.rebuildCapturesMarker then [] else [(n, input.shape)]⟩
        let next := { dv with
          markers := dv.markers.map fun x => if x.id == m.id then { x with parts := x.parts ++ part } else x
          captures := dv.captures ++ [⟨a, dv.app, n⟩] }
        let s ← replay S log (.of next) a s (some own) m.rt dv.applied 0
        dv := { next with held := next.held.set a (.state s (some own)) }
  return dv

/-- Read every slot there is, up to one that needs a newer app. -/
def readOn (S : Setting) (log : List Slot) (n : Nat) (dv : Device) (clock : Nat) : Device × Nat := Id.run do
  let mut dv := dv
  let mut clock := clock
  for (k, slot) in slotsIn log dv.applied log.length do
    if dv.applied < k && dv.broken.isNone then
      if needsUpdate dv slot then return (dv, clock)
      match applySlot S log dv k clock slot with
      | .ok next => dv := forget S log n next
      | .error e => dv := { dv with broken := some s!"slot {k}: {e}" }
      clock := clock + 1
  if dv.broken.isNone then
    match rebuild S log dv with
    | .ok next => dv := next
    | .error e => dv := { dv with broken := some s!"its rebuild: {e}" }
  return (dv, clock)

/-- The snapshots a device may load of `a`: each ordinary one since the last
raise, the newest first, then the raise's own. -/
def starts (log : List Slot) (k a : Nat) : List (Nat × Nat × AState × Option Nat) :=
  let raise := lastRaise log k a
  let from_ := match raise with | some (r, _) => r | none => 0
  ((slotsIn log 0 k).filterMap fun
    | (_, .snapshot _ b ver covers body) =>
      if a == b && from_ ≤ covers then some (ver, covers, body, none) else none
    | _ => none).reverse ++ match raise with
      | some (r, ver, covers, body) => [(ver, covers, body, some r)]
      | none => []

/-- Load each audience anew, as a device does whose next slots were deleted. -/
def reload (S : Setting) (log : List Slot) (n : Nat) (dv : Device) (clock : Nat) :
    Option (Device × Nat) := do
  let k := log.length
  if dv.applied ≥ k || (log.drop dv.applied).any (needsUpdate dv) then none
  let mut dv := { dv with applied := k }
  let mut waits := []
  for a in List.range dv.held.length do
    if !reads log k dv.dev a then continue
    if deleted log k a then
      -- the deletion is what a device that held the circle needs
      let .ok next := applySlot S log dv k 0 (.delete a) | none
      dv := next
    else
      let (ver, covers, body, raise) ← (starts log k a).head?
      if ver < breakingAt S.app dv.app then waits := a :: waits
      else match install S log dv a ver covers k body raise with
        | .ok next => dv := next
        | .error e => return ({ dv with broken := some s!"its load: {e}" }, clock)
  if !waits.isEmpty then dv := wait S log dv waits k clock
  return (forget S log n dv, clock + 1)

/-! ## Events -/

inductive Event where
  | edit (d a : Nat) (cols : List Col)
  /-- One write that changes the row of each audience. -/
  | editBoth (d : Nat)
  | insert (d a : Nat)
  | remove (d a : Nat)
  | read (d : Nat)
  /-- Read on, then send what waits, in one slot. -/
  | pass (d : Nat)
  | update (d ver : Nat)
  | take (d a : Nat)
  | raise (d a : Nat)
  | snapshot (d a : Nat)
  | reload (d : Nat)
  /-- A new device joins by invite on version `ver`: its registration lands,
  and it loads the newest snapshots. -/
  | join (d ver : Nat)
  /-- A new device restores on version `ver`, registered by no slot yet: it
  loads the newest snapshots, or with no `floor` applies the slots from the
  first. -/
  | restore (d ver : Nat) (floor : Bool)
  /-- A restored device reads on and registers. -/
  | register (d : Nat)
  | delete (d a : Nat)
  /-- The member prepares a circle, whose entry `make` lands. -/
  | prepare (d : Nat)
  | make (d : Nat)
  | admit (d e a : Nat)
  /-- An edit of the title that names `src` as what it replaced, whatever its
  author shows, and claims to have read what its author had, or no more than its
  last write had. -/
  | forge (d a : Nat) (src : WId) (old : Bool)
  deriving Repr, BEq, Inhabited

/-- What a device may send: while a raise waits, through the writes that it
captured (§18.5). -/
def sendable (dv : Device) : List Write :=
  match (dv.captures.map (·.through)).max? with
  | some n => dv.queue.takeWhile fun w => decide (w.id.num ≤ n)
  | none => dv.queue

def author (S : Setting) (W : World) (dv : Device) (parts : List (Nat × Kind × List Col)) : Option World := do
  let id : WId := ⟨dv.dev, dv.next⟩
  let mut ps := []
  for (a, kind, cols) in parts do
    let .state s own := dv.held[a]! | none
    if deleted W.log dv.applied a then none
    let s ← (shown S W.log dv a s own).toOption
    if s.present == (kind == .insert) then none
    let cols := cols.filter fun c => c != .color || s.shape == 1
    if cols.isEmpty && kind == .update then none
    let cell (c : Col) : Option Cell := match c with
      | .title => s.title | .color => s.color | .note => s.note
    let setter (c : Col) : List WId := ((cell c).map (·.setter)).toList
    let replaced := match kind with
      | .insert => []
      | .update => cols.flatMap setter
      | .delete => [Col.title, .color, .note].flatMap setter
    ps := ps ++ [{ aud := a, kind, gen := s.gen, sets := cols.map (·, ⟨id, formAt S.app s.shape⟩),
                   srcs := (s.supply.map (·.1)).toList ++ replaced }]
  -- what a device shows after it lied differs from what the others have
  let w : Write := { id, ts := W.clock, rt := dv.applied, ver := dv.app, parts := ps, forged := dv.lied }
  let dv := { dv with next := dv.next + 1, queue := dv.queue ++ [w] }
  return { W with devs := W.devs.set dv.dev dv, clock := W.clock + 1, edits := W.edits + 1 }

/-- Update the app to `ver`. A run with a breaking migration converts what the
app shows, under one migration write, and captures each audience held. One that
only adds moves the raises that wait (§18.5). -/
def migrate (S : Setting) (W : World) (dv : Device) (ver : Nat) : Option World := do
  if ver ≤ dv.app || ver > S.app.length + 1 then none
  let newest := dv.next - 1
  let shape := breakingAt S.app ver
  if shape ≤ dv.app then
    let dv := { dv with app := ver, captures := dv.captures.map ({ · with ver, through := newest }) }
    return { W with devs := W.devs.set dv.dev dv }
  -- an app update before the registration makes no marker: what the device
  -- loaded below the new app waits for its rebuild
  if S.rules.markerAwaitsRegistration && !joined S W.log dv.applied dv.dev then
    let held := dv.held.zipIdx.map fun (h, a) => match h with
      | .state .. =>
        if !deleted W.log dv.applied a && reached W.log a dv.applied < shape then .unmarked else h
      | h => h
    return { W with devs := W.devs.set dv.dev { dv with app := ver, held } }
  let id : WId := ⟨dv.dev, dv.next⟩
  let unlanded := id :: (dv.markers.map (·.id)).filter fun m => !before W.log dv.applied [] m
  let mut parts : List Part := []
  let mut held := dv.held
  let mut captures : List Capture := []
  for a in List.range held.length do
    match held[a]! with
    | .unread => pure ()
    | .waiting _ => held := held.set a (.waiting id.num)
    | .unmarked => pure ()
    | .state s own =>
      let now ← (shown S W.log dv a s own).toOption
      let form := rewritten S.app s.shape shape
      if let (some t, some form) := (now.title, form) then
        parts := parts ++ [⟨a, .update, now.gen, [(.title, { t.val with form })],
          (now.supply.map (·.1)).toList ++ [t.setter]⟩]
      let own := match own with
        | some o => ⟨o.marker, o.read ++ [(newest, s.shape)]⟩
        | none => ⟨id.num, [(newest, s.shape)]⟩
      let s := s.convertRow shape form id W.clock (if S.rules.landedEnds then unlanded else [])
      let s := if form.isSome && now.title.isSome && s.title.isNone then s.record id true else s
      let s := if S.rules.pendingEnds then s else s.dated dv.applied
      held := held.set a (.state s (some own))
      if !deleted W.log dv.applied a then captures := captures ++ [⟨a, ver, id.num⟩]
  let m : Write := { id, ts := W.clock, rt := dv.applied, ver, marker := true, parts := [] }
  let dv := { dv with
    app := ver, next := dv.next + 1, held, captures, taken := []
    markers := dv.markers ++ [{ m with parts := parts }], queue := dv.queue ++ [m] }
  return { W with devs := W.devs.set dv.dev dv, clock := W.clock + 1 }

/-- Read on; none when the device then stops short of the log's end. -/
def current (S : Setting) (W : World) (d : Nat) : Option (Device × Nat) := do
  let dv ← W.devs[d]?
  if dv.broken.isSome || dv.away then none
  let (dv, clock) := readOn S W.log W.devs.length dv W.clock
  if dv.broken.isSome || dv.applied != W.log.length || !joined S W.log dv.applied d then none
  return (dv, clock)

/-- Land `slot`, which `dv` made after it had read the whole log. -/
def land (S : Setting) (W : World) (dv : Device) (clock : Nat) (slot : Slot) : World :=
  let log := W.log ++ [slot]
  let (dv, clock) := readOn S log W.devs.length dv clock
  { W with log, clock, devs := W.devs.set dv.dev dv }

def step (S : Setting) (W : World) (e : Event) : Option World := do
  let on (d : Nat) : Option Device := do
    let dv ← W.devs[d]?
    if dv.broken.isSome || dv.away then none else some dv
  -- a device that isn't registered writes nothing (§13.4)
  let registered (d : Nat) : Option Device := do
    let dv ← on d
    if joined S W.log dv.applied d then some dv else none
  match e with
  | .edit d a cols => author S W (← registered d) [(a, .update, cols)]
  | .editBoth d => author S W (← registered d) [(0, .update, [.title]), (1, .update, [.title])]
  | .insert d a => author S W (← registered d) [(a, .insert, [.title, .color, .note])]
  | .remove d a => author S W (← registered d) [(a, .delete, [])]
  | .read d =>
    let dv ← on d
    let (next, clock) := readOn S W.log W.devs.length dv W.clock
    if next == dv then none else some { W with devs := W.devs.set d next, clock }
  | .pass d =>
    let (dv, clock) ← current S W d
    let ws := sendable dv
    if ws.isEmpty then none
    let after := land S W dv clock (.writes ws)
    let mine := after.devs[d]!
    if mine.broken.isSome then return after
    -- a queue's verdicts are those that its writes get in the next slot
    for a in List.range dv.held.length do
      if let (.state s own, .state t _) := (dv.held[a]!, mine.held[a]!) then
        let sent (s : AState) := s.lost.filter fun x => ws.any (·.id == x)
        match shown S W.log dv a s own with
        | .error e => return { after with devs := after.devs.set d { mine with broken := some s!"its queue: {e}" } }
        | .ok s =>
          if !((sent s).all t.lost.contains && (sent t).all s.lost.contains) then
            return { after with devs := after.devs.set d { mine with broken := some "its queue was judged otherwise than its slot" } }
    return after
  | .update d ver => migrate S W (← on d) ver
  | .take d a =>
    let (dv, clock) ← current S W d
    let c ← dv.captures.find? (·.aud == a)
    if dv.lied || dv.taken.any (·.1 == a) || dv.queue.any (·.id.num ≤ c.through) then none
    let .state s _ := dv.held[a]! | none
    some { W with clock, devs := W.devs.set d { dv with taken := (a, c.ver, dv.applied, s) :: dv.taken } }
  | .raise d a =>
    let (dv, clock) ← current S W d
    if dv.lied then none
    let (_, ver, covers, body) ← dv.taken.find? (·.1 == a)
    if ver ≤ reached W.log a W.log.length then none
    some (land S W dv clock (.raise d a ver covers body))
  | .snapshot d a =>
    let (dv, clock) ← current S W d
    let .state s none := dv.held[a]! | none
    if dv.lied then none
    if deleted W.log dv.applied a then none
    some (land S W dv clock (.snapshot d a (reached W.log a W.log.length) dv.applied s))
  | .reload d =>
    let (dv, clock) ← reload S W.log W.devs.length (← on d) W.clock
    some { W with clock, devs := W.devs.set d dv }
  | .join d ver =>
    let dv ← W.devs[d]?
    if !dv.away || ver > S.app.length + 1 then none
    let log := W.log ++ [.join d]
    let (dv, clock) ← reload S log W.devs.length { dv with away := false, app := ver } W.clock
    some { W with log, clock, devs := W.devs.set d dv }
  | .restore d ver floor =>
    let dv ← W.devs[d]?
    if !dv.away || ver > S.app.length + 1 then none
    let dv := { dv with away := false, app := ver }
    if floor then
      let (dv, clock) ← reload S W.log W.devs.length dv W.clock
      some { W with clock, devs := W.devs.set d dv }
    else
      -- with no floor, it applies each slot from the first; the store begins
      -- at version 1
      let store := if 1 < breakingAt S.app ver then .unmarked else .state firstRow none
      some { W with devs := W.devs.set d { dv with held := dv.held.set 0 store } }
  | .register d =>
    let dv ← on d
    if joined S W.log W.log.length d then none
    let (dv, clock) := readOn S W.log W.devs.length dv W.clock
    if dv.broken.isSome || dv.applied != W.log.length then none
    some (land S W dv clock (.join d))
  | .delete d a =>
    let (dv, clock) ← current S W d
    if a == 0 || reached W.log a W.log.length == 0 || !reads W.log dv.applied d a || deleted W.log dv.applied a then none
    some (land S W dv clock (.delete a))
  | .prepare d =>
    let dv ← registered d
    if S.auds < 2 || S.circle.isSome || W.devs.any (·.making.isSome) then none
    some { W with devs := W.devs.set d { dv with making := some dv.app } }
  | .make d =>
    let (dv, clock) ← current S W d
    let base ← dv.making
    if reached W.log 1 W.log.length != 0 then none
    some (land S W dv clock (.make d 1 base))
  | .admit d e a =>
    let (dv, clock) ← current S W d
    if a == 0 || d == e || e ≥ W.devs.length || !reads W.log dv.applied d a || reads W.log dv.applied e a then none
    if deleted W.log dv.applied a then none
    some (land S W dv clock (.admit e a))
  | .forge d a src old =>
    let dv ← registered d
    let .state s own := dv.held[a]! | none
    if deleted W.log dv.applied a || !before W.log dv.applied [] src then none
    let mine := ((landedIn W.log dv.applied).map (·.2) ++ dv.queue).filter (·.id.dev == d)
    -- a write that had read less than its device's last, or than the slot that
    -- added its device, is refused (§7.1)
    let rt := if old then (mine.map (·.rt)).foldl max ((joinedAt W.log dv.applied d).getD 0) else dv.applied
    let s ← (shown S W.log dv a s own).toOption
    let id : WId := ⟨d, dv.next⟩
    let w : Write := { id, ts := W.clock, rt, ver := dv.app, forged := true, parts :=
      [⟨a, .update, if s.present then s.gen else s.gen - 1, [(.title, ⟨id, formAt S.app s.shape⟩)], [src]⟩] }
    some { W with devs := W.devs.set d { dv with next := dv.next + 1, queue := dv.queue ++ [w], lied := dv.lied || old },
                  clock := W.clock + 1, edits := W.edits + 1 }

/-! ## The promises -/

/-- Each device updates to the newest app, reads, sends and raises until nothing
is left to do. -/
def settle (S : Setting) (W : World) : World := Id.run do
  let mut W := W
  let go (W : World) (e : Event) := (step S W e).getD W
  for d in List.range W.devs.length do
    W := go W (.read d)
    W := go W (.update d (S.app.length + 1))
    W := go W (.register d)
  for _ in List.range 8 do
    for d in List.range W.devs.length do
      W := go W (.read d)
      W := go W (.pass d)
      for a in List.range S.auds do
        W := go W (.take d a)
        W := go W (.raise d a)
  for d in List.range W.devs.length do W := go W (.read d)
  return W

/-- What two devices have to agree on. -/
def AState.view (s : AState) : Nat × Option Val × Option Val × Option Val :=
  (s.gen, s.title.map (·.val), s.color.map (·.val), s.note.map (·.val))

def sameLost (s t : AState) : Bool := s.lost.all t.lost.contains && t.lost.all s.lost.contains

/-- Which promise fails in the settled world, if one does:

1. each device that reads an audience shows the same row, and the same changes
   didn't count;
2. a genuine write's source counts exactly when the state accepted it, on each
   device, for landed writes and queued ones (checked in `applyTo`);
3. no device stops, and each sends all of its writes;
4. a new device that starts from any usable snapshot ends the same;
5. each title has the form of the version that its audience reached. -/
def verdict (S : Setting) (W : World) : Option String := Id.run do
  for dv in W.devs do
    if dv.lied || dv.away then continue
    if let some e := dv.broken then return some s!"2-3: device {dv.dev} stops, {e}"
  let W := settle S W
  let k := W.log.length
  -- an audience that only such devices could raise stays below their version
  if W.devs.any (·.lied) && W.devs.any fun dv => !dv.lied && !dv.captures.isEmpty then return none
  for dv in W.devs do
    if dv.lied || dv.away then continue
    if let some e := dv.broken then return some s!"2-3: device {dv.dev} stops, {e}"
    if !dv.queue.isEmpty then return some s!"3: device {dv.dev} never sends {dv.queue.length} writes"
    if dv.applied != k then return some s!"3: device {dv.dev} stays at slot {dv.applied}"
  for a in List.range S.auds do
    if deleted W.log k a || reached W.log a k == 0 then continue
    match sharedAt S W.log a k with
    | .error e => return some s!"4: a new device stops, {e}"
    | .ok fresh =>
      if let some t := fresh.title then
        if t.val.form != formAt S.app (reached W.log a k) then
          return some s!"5: audience {a}: the title of {t.val.typed.dev}.{t.val.typed.num} has the form of version {t.val.form}"
      for dv in W.devs do
        if dv.lied || dv.away || !reads W.log k dv.dev a then continue
        let .state s own := dv.held[a]! | return some s!"3: device {dv.dev} still waits for audience {a}"
        if own.isSome then return some s!"3: device {dv.dev} stays in its own state of audience {a}"
        if s.view != fresh.view then
          return some s!"1: audience {a}: device {dv.dev} shows {repr s.view}, a new one {repr fresh.view}"
        if !sameLost s fresh then
          return some s!"1: audience {a}: device {dv.dev} has the lost edits {repr s.lost}, a new one {repr fresh.lost}"
      for (_, covers, body, raise) in starts W.log k a do
        let s := match raise with | some r => body.dated r | none => body
        match replay S W.log {} a s none covers k (raise.getD 0) with
        | .error e => return some s!"4: a device that starts from a snapshot stops, {e}"
        | .ok s =>
          if s.view != fresh.view || !sameLost s fresh then
            return some s!"4: a device that starts from a snapshot shows {repr s.view}, the others {repr fresh.view}"
  return none

/-- The world as it begins. -/
def begins (S : Setting) : World :=
  let log := match S.circle with
    | some members => Slot.make 0 1 1 :: members.map (Slot.admit · 1)
    | none => []
  { log, devs := (List.range S.devs).map fun d =>
      let away := !joined S log 0 d
      { dev := d, away, held := (List.range S.auds).map fun a =>
          if a == 0 && !away then .state firstRow none else .unread } }

end CovenQueue.SharedLog
