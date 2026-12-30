import CovenQueue.DeviceSteps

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

Left out: foreign-key actions, owners, merge losses, files, clocks that
disagree, resets, crashes, and floors that delete slots.
-/

namespace CovenQueue.SharedLog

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
  /-- An admin makes `e`'s member an admin, or a plain member. -/
  | role (d e : Nat) (admin : Bool)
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
    if S.limited && a == 0 && !isAdmin W.log dv.applied dv.dev then none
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
    let made := s.supply.map (·.1)
    ps := ps ++ [{ aud := a, kind, gen := s.gen, sets := cols.map (·, ⟨id, formAt S.app s.shape⟩),
                   srcs := made.toList ++ replaced, made }]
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
    let held := dv.held.map fun | .waiting w => Held.waiting { w with failed := none } | h => h
    let dv := { dv with app := ver, held, captures := dv.captures.map ({ · with ver, through := newest }) }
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
  let mut store : Option AState := none
  let mut seen : List (Nat × WId) := []
  for a in List.range held.length do
    match held[a]! with
    | .unread => pure ()
    | .unmarked => pure ()
    | .waiting w =>
      -- the migration changes the rows that the app still reads there too
      let rows ← match w.rows with
        | some r => (runMigrations S.app a r store ver id W.clock unlanded).map some
        | none => some none
      if a == 0 then store := rows
      held := held.set a (.waiting { w with failed := none, rows })
      if w.keeps then captures := captures ++ [⟨a, ver, id.num⟩]
    | .state s own =>
      let now ← (shown S W.log dv a s own).toOption
      let after ← runMigrations S.app a now store ver id W.clock unlanded
      let part := changes a now after id
      parts := parts ++ part
      seen := seen ++ (now.lost.filter fun x => x.dev == dv.dev &&
        (dv.queue.any (·.id == x) || leftOut S W.log dv now x)).map (a, ·)
      let own : Own := match own with
        | some o => { o with read := o.read ++ [(newest, s.shape)], refused := seen }
        | none => { marker := id.num, read := [(newest, s.shape)], refused := seen }
      let u := if S.rules.landedEnds then unlanded else []
      let form := rewritten S.app s.shape shape
      -- the landed rows take the changes that the migration made of the shown ones
      let landed := { s.convertRow shape (if part.isEmpty then none else form) id W.clock u with
        read := after.read, did := after.did }
      let landed := match part.head? with
        | some p => ((landed.merge id W.clock p.kind p.gen p.sets).record id true).close .pending u
        | none => landed
      let landed := if S.rules.pendingEnds then landed else landed.dated dv.applied
      held := held.set a (.state landed (some own))
      if a == 0 then store := some after
      if !deleted W.log dv.applied a then captures := captures ++ [⟨a, ver, id.num⟩]
  let m : Write := { id, ts := W.clock, rt := dv.applied, ver, marker := true, parts := [] }
  let dv := { dv with
    app := ver, next := dv.next + 1, held, captures
    taken := if S.rules.migrationEndsRaise then [] else dv.taken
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
    if S.rules.storeFirst && a != 0 && !(dv.held[0]! matches .state _ none) then none
    -- the promise on this device's edits of the store that a circle's rows read
    if let .state store none := dv.held[0]! then
      if let some (_, x) := s.read.find? fun (b, x) => b == 0 && a != 0 && x.dev == dv.dev &&
          leftOut S W.log dv store x && !((landedIn W.log dv.applied).any fun (_, w) => w.id == x && w.forged) then
        return { W with clock, devs := W.devs.set d { dv with
          broken := some s!"its raise of {a} has {x.dev}.{x.num}, which the store lost" } }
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
  | .role d e admin =>
    let (dv, clock) ← current S W d
    let k := W.log.length
    if !S.limited || d == e || e ≥ W.devs.length || !isAdmin W.log k d || isAdmin W.log k e == admin then none
    some (land S W dv clock (.role e admin))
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
      [⟨a, .update, if s.present then s.gen else s.gen - 1, [(.title, ⟨id, formAt S.app s.shape⟩)], [src], none⟩] }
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
    if !S.old.contains d then W := go W (.update d (S.app.length + 1))
    W := go W (.register d)
  for _ in List.range 12 do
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
5. each title has the form of the version that its audience reached;
6. no migration of the rows had read a change that the log refused, other than a
   forged one, which an own state may judge otherwise than the shared one: its
   author could have written that value openly;
7. a migration has read each accepted write that it replaces unrecorded (checked
   in `applyTo`);
8. a rebuild loses none of the device's edits after its first marker, when nothing
   refused the edit and no source of it is lost (checked in `rebuilt`);
9. a rebuild of a circle reads each of the device's edits of the store that is at a
   version that the circle has reached, when the store accepted it (checked in
   `rebuilt`);
10. a device's raise of a circle has read none of the edits of the store that its
   migrations captured and that the store lost, refused or left out by a `Drop`
   migration (checked in `step`).

An audience may wait for good while the app's migration can't run over its landed
rows. -/
def verdict (S : Setting) (W : World) : Option String := Id.run do
  for dv in W.devs do
    if dv.lied || dv.away then continue
    if let some e := dv.broken then return some s!"2-3: device {dv.dev} stops, {e}"
  let W := settle S W
  let k := W.log.length
  -- an audience that only such devices could raise stays below their version
  if W.devs.any (·.lied) && W.devs.any fun dv => !dv.lied && !dv.captures.isEmpty then return none
  -- an app whose migration can't run over what it shows doesn't open
  if W.devs.any fun dv => !dv.away && !S.old.contains dv.dev && dv.app ≤ S.app.length then return none
  -- a migration that can't run over an audience's landed rows holds back the
  -- raise, and each write that waits for it
  let stuck (a : Nat) : Bool := match sharedAt S W.log 0 k, sharedAt S W.log a k with
    | .ok store, .ok s => (runMigrations S.app 0 store none (S.app.length + 1) w0 0 []).isNone ||
      (runMigrations S.app a s (some store) (S.app.length + 1) w0 0 []).isNone
    | _, _ => false
  let held := (List.range S.auds).any fun a => reached W.log a k != 0 && !deleted W.log k a && stuck a
  for dv in W.devs do
    if dv.lied || dv.away || S.old.contains dv.dev then continue
    if let some e := dv.broken then return some s!"2-3: device {dv.dev} stops, {e}"
    if !held && !dv.queue.isEmpty then return some s!"3: device {dv.dev} never sends {dv.queue.length} writes"
    if dv.applied != k then return some s!"3: device {dv.dev} stays at slot {dv.applied}"
  for a in List.range S.auds do
    if deleted W.log k a || reached W.log a k == 0 then continue
    match sharedAt S W.log a k with
    | .error e => return some s!"4: a new device stops, {e}"
    | .ok fresh =>
      let refused (b : Nat) : List WId := if b == a then fresh.refused else
        ((sharedAt S W.log b k).toOption.map (·.refused)).getD []
      if let some (b, x) := fresh.read.find? fun (b, x) =>
          (refused b).contains x && !((landedIn W.log k).any fun (_, w) => w.id == x && w.forged) then
        return some s!"6: audience {a}: its migration read {x.dev}.{x.num}, which audience {b} refused"
      if let some t := fresh.title then
        if t.val.form != formAt S.app (reached W.log a k) then
          return some s!"5: audience {a}: the title of {t.val.typed.dev}.{t.val.typed.num} has the form of version {t.val.form}"
      for dv in W.devs do
        if dv.lied || dv.away || S.old.contains dv.dev || !reads W.log k dv.dev a then continue
        if stuck a then continue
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
