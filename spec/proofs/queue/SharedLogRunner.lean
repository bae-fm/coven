import CovenQueue.SharedLog
import Std.Data.HashSet
open CovenQueue.SharedLog

/-!
Searches the running model of `CovenQueue.SharedLog` for a sequence of events
after which a promise fails: `each` runs every sequence up to a length, and
`walks` runs long random ones. The first argument names a scenario, and the
others are the number of sequences or their length, and the seed.
-/

structure Search where
  setting : Setting
  /-- How many writes the sequences make at most. -/
  edits : Nat := 8
  forge : Bool := true
  cols : List (List Col) := [[.title], [.color], [.color, .title], [.note, .title], [.note]]
  deriving Inhabited

/-- The events to try next, by kind, and how often a random sequence picks each
kind. -/
def Search.kinds (c : Search) (W : World) : List (Nat × List Event) :=
  let devs := List.range c.setting.devs
  let auds := List.range c.setting.auds
  let landed := w0 :: (landedIn W.log W.log.length).map (·.2.id)
  let each (f : Nat → Nat → List Event) := devs.flatMap fun d => auds.flatMap (f d)
  let writes : List (Nat × List Event) := if W.edits < c.edits then
    [(6, each fun d a => c.cols.map (Event.edit d a)), (2, each fun d a => [.insert d a, .remove d a]),
     (if auds.length > 1 then 1 else 0, devs.map .editBoth),
     (if c.forge then 1 else 0, each fun d a => landed.flatMap fun x => [.forge d a x false, .forge d a x true])]
    else []
  writes ++
    [(2, devs.map .read), (4, devs.map .pass), (4, each fun d a => [.take d a, .raise d a]),
     (2, devs.flatMap fun d => ((List.range (c.setting.app.length + 2)).filter fun v => v > W.devs[d]!.app && !c.setting.old.contains d).map (.update d)),
     (1, each fun d a => [.snapshot d a]), (1, devs.map .reload),
     (if c.setting.limited then 3 else 0, devs.flatMap fun d => devs.flatMap fun e => [.role d e false, .role d e true]),
     (if c.setting.late > 0 then 2 else 0, (devs.drop (c.setting.devs - c.setting.late)).flatMap fun d =>
       (List.range (c.setting.app.length + 1)).map (.join d <| · + 1)),
     (if c.setting.restores then 2 else 0, (devs.drop (c.setting.devs - c.setting.late)).flatMap fun d =>
       .register d :: (List.range (c.setting.app.length + 1)).flatMap fun v =>
         [.restore d (v + 1) true, .restore d (v + 1) false])] ++
    if auds.length > 1 then
      [(1, devs.map (.delete · 1)), (4, devs.flatMap fun d => [.prepare d, .make d]),
       (2, devs.flatMap fun d => devs.map (.admit d · 1))]
    else []

/-- What kind of failure a message is. -/
def kind (s : String) : String :=
  let known := ["had", "is ahead", "which nothing refused", "its migration read", "counts", "is refused", "judged otherwise", "hasn't landed", "pending end", "its rebuild", "which the store lost", "never sends",
    "stays at", "still waits", "own state", "new device stops", "from a snapshot", "has the form", "lost edits", "shows"]
  (known.find? fun k => (s.splitOn k).length > 1).getD s

def play (S : Setting) (W : World) (es : List Event) : World :=
  es.foldl (fun W e => (step S W e).getD W) W

/-- Leave out each event that the failure doesn't need. -/
partial def shrink (S : Setting) (k : String) (es : List Event) : List Event := Id.run do
  let mut es := es
  let mut again := true
  while again do
    again := false
    for i in (List.range es.length).reverse do
      let fewer := es.eraseIdx i
      if (verdict S (play S (begins S) fewer)).map kind == some k then
        es := fewer
        again := true
  return es

def report (S : Setting) (es : List Event) (why : String) : IO Unit := do
  IO.println s!"  FAILS: promise {(verdict S (play S (begins S) es)).getD why}"
  for e in es do IO.println s!"      {repr e}"
  (← IO.getStdout).flush

/-- Every sequence of up to `depth` events, each state once. -/
partial def each (c : Search) (depth : Nat) : IO Nat := do
  let S := c.setting
  let mut seen : Std.HashSet UInt64 := Std.HashSet.ofList [hash (begins S)]
  let mut found : List String := []
  let mut level : Array (World × List Event) := #[(begins S, [])]
  let mut bad := 0
  for n in List.range depth do
    let mut next := #[]
    for (W, path) in level do
      for e in (c.kinds W).flatMap fun (n, es) => if n == 0 then [] else es do
        if let some X := step S W e then
          let h := hash X
          if !seen.contains h then
            seen := seen.insert h
            if let some why := verdict S X then
              bad := bad + 1
              if !found.contains (kind why) then
                found := kind why :: found
                report S (e :: path).reverse why
            next := next.push (X, e :: path)
    IO.println s!"  {n + 1} events: {next.size} new states, {bad} bad so far"
    (← IO.getStdout).flush
    level := next
  return bad

/-- Random sequences of `len` events; each kind of failure once, made short. -/
def walks (c : Search) (count len seed : Nat) : IO Nat := do
  let S := c.setting
  let mut x := seed
  let mut found : List String := []
  let mut bad := 0
  let mut raised := 0
  for _ in List.range count do
    let mut W := begins S
    let mut path := []
    -- three tries in four can't happen where the sequence is
    for _ in List.range (4 * len) do
      if path.length < len then
        let kinds := (c.kinds W).flatMap fun (n, es) => if es.isEmpty then [] else List.replicate n es
        x := (x * 6364136223846793005 + 1442695040888963407) % (2 ^ 64)
        let es := kinds[(x / 2 ^ 33) % kinds.length]!
        x := (x * 6364136223846793005 + 1442695040888963407) % (2 ^ 64)
        let e := es[(x / 2 ^ 33) % es.length]!
        if let some X := step S W e then
          W := X
          path := e :: path
    if W.log.any (fun | .raise .. => true | _ => false) then raised := raised + 1
    if let some why := verdict S W then
      bad := bad + 1
      if !found.contains (kind why) then
        found := kind why :: found
        report S (shrink S (kind why) path.reverse) why
  IO.println s!"  {count} random sequences, {raised} with a raise before they settle: {bad} fail; kinds {found}"
  (← IO.getStdout).flush
  return bad

/-- What the migrations do, and which audiences there are. -/
def scenarios : List (String × Setting) :=
  let one : Setting := { devs := 3 }
  let circle : Setting := { devs := 3, auds := 2, circle := some [1] }
  let made : Setting := { devs := 3, auds := 2 }
  let joins : Setting := { devs := 4, late := 1 }
  let restores : Setting := { joins with restores := true }
  let restoresCircle : Setting := { restores with devs := 3, auds := 2, circle := some [1, 2] }
  let dropped : Migration := { drops := true }
  let omitted : Migration := { omits := true }
  let adds : Migration := { breaking := false }
  [("converts", one), ("drops", { one with app := [dropped] }), ("omits", { one with app := [omitted] }),
   ("twice", { one with app := [{}, {}] }), ("twiceDrops", { one with app := [omitted, dropped] }),
   ("adds", { one with app := [{}, adds] }), ("addsDrops", { one with app := [dropped, adds, {}] }),
   ("quiet", { one with app := [{}, { rewrites := false }] }), ("quietDrops", { one with app := [{ rewrites := false }, dropped] }),
   ("joins", { joins with app := [omitted] }), ("joinsDrops", { joins with app := [dropped, adds, {}] }),
   ("circle", circle), ("circleDrops", { circle with app := [dropped] }),
   ("circleTwice", { circle with app := [omitted, {}] }), ("circleAdds", { circle with app := [dropped, adds] }),
   ("made", made), ("madeDrops", { made with app := [dropped, adds, {}] }),
   ("restores", { restores with app := [omitted] }), ("restoresDrops", { restores with app := [dropped, adds, {}] }),
   ("restoresCircle", { restoresCircle with app := [dropped] })] ++
  -- each with an admins' row in the store
  let roles : Setting := { devs := 3, limited := true }
  let both : Setting := { circle with limited := true }
  let labels : Migration := { labels := true }
  let fills : Migration := { fills := true }
  [("roles", roles), ("rolesTwice", { roles with app := [labels, {}] }), ("rolesDrops", { roles with app := [dropped, adds, labels] }),
   ("labels", { roles with app := [labels] }), ("labelsQuiet", { roles with app := [{ labels := true, rewrites := false }] }),
   ("deletesFirst", { roles with app := [{ deletes := some true }] }),
   ("deletesOther", { roles with app := [{ deletes := some false }] }),
   ("creates", { roles with app := [{ creates := true }] }),
   ("createsLabels", { roles with app := [{ creates := true, labels := true }] }),
   ("deletesLabels", { roles with app := [{ deletes := some true, labels := true }] }),
   ("fills", { both with app := [fills] }), ("fillsTwice", { both with app := [fills, fills] }),
   ("fillsMade", { made with limited := true, app := [fills, fills] }),
   ("fillsDrops", { both with app := [{ fills := true, drops := true }] }),
   ("fillsTwiceDrops", { both with app := [{ fills := true, drops := true }, fills] }),
   ("fails", { roles with app := [{ fails := true }] }), ("failsTwice", { roles with app := [{ fails := true }, labels] }),
   ("failsAlone", { roles with old := [1, 2], app := [{ fails := true }] }),
   ("failsFills", { both with app := [{ fails := true, fills := true }] })]

/-- Each rule on, and each rule off alone. -/
def rules : List (String × Rules) :=
  [("on", {}),
   ("pendingEnds", { pendingEnds := false }), ("replaceKept", { replaceKept := false }),
   ("capturedByState", { capturedByState := false }), ("landedEnds", { landedEnds := false }),
   ("sharedRead", { sharedRead := false }), ("forgetPending", { forgetPending := true }),
   ("countsItself", { countsItself := false }), ("replayAtRaise", { replayAtRaise := false }),
   ("capturedAsRead", { capturedAsRead := false }),
   ("rebuildAtMarker", { rebuildAtMarker := false }), ("rebuildInSlot", { rebuildInSlot := false }),
   ("refusalWaits", { refusalWaits := false }), ("acceptanceWaits", { acceptanceWaits := false }),
   ("storeCounts", { storeCounts := false }), ("storeFirst", { storeFirst := false }), ("capturedFirst", { capturedFirst := false }), ("storeVerdicts", { storeVerdicts := false }),
   ("missingGeneration", { missingGeneration := false }), ("madeBase", { madeBase := false }),
   ("storeSteps", { storeSteps := false }), ("migrationEndsRaise", { migrationEndsRaise := false }),
   ("markersStay", { markersStay := false }),
   ("markerAwaitsRegistration", { markerAwaitsRegistration := false })]

/-- For each rule, a short sequence that needs it: every promise is kept after
it with each rule on, and one fails without that rule. The search found each
and made it short. -/
def examples : List (String × String × List Event) :=
  -- A device updates again before its older raise lands. A device that has the
  -- newer marker then rebuilds under it, and stops at a genuine edit.
  [("migrationEndsRaise", "madeDrops",
     [.update 2 2, .remove 0 0, .update 0 2, .pass 2, .pass 0, .take 2 0, .update 2 4, .update 0 4, .pass 0,
      .raise 2 0, .pass 2, .edit 2 0 [.note]]),
  -- A change that stopped in an own state stops where the raise lands, which no
  -- write of that state had read.
   ("pendingEnds", "converts",
     [.edit 0 0 [.color, .title], .pass 0]),
  -- A load takes the records of the snapshot whole, and none of its own state.
   ("replaceKept", "converts",
     [.update 1 2, .edit 0 0 [.color], .update 2 2, .update 0 2, .pass 1, .take 1 0, .pass 0, .raise 1 0,
      .snapshot 1 0, .reload 2]),
  -- Which writes a raise captured is counted for each audience.
   ("capturedByState", "drops",
     [.edit 2 0 [.note, .title], .edit 1 0 [.note], .pass 1]),
  -- A change that hasn't landed can't stop yet.
   ("landedEnds", "converts",
     [.remove 1 0, .insert 1 0, .update 1 2, .pass 1, .update 2 2, .take 1 0, .raise 1 0, .pass 2,
      .edit 2 0 [.color, .title]]),
  -- A write made in an own state had read the shared one where that state left it.
   ("sharedRead", "twiceDrops",
     [.remove 0 0, .pass 0, .update 1 3, .read 1, .edit 1 0 [.note]]),
  -- A device keeps the changes whose stop has no slot yet.
   ("forgetPending", "converts",
     [.remove 1 0, .remove 0 0, .snapshot 1 0, .pass 0, .update 1 2, .read 2, .update 2 2, .pass 2,
      .update 0 2, .pass 1, .insert 0 0]),
  -- A device whose snapshot forgot a change can claim that it hadn't read past it.
   ("countsItself", "converts",
     [.edit 0 0 [.color, .title], .remove 2 0, .pass 2, .pass 0, .read 1, .update 1 2, .update 0 2,
      .update 2 2, .pass 1, .pass 0, .pass 2, .take 1 0, .raise 1 0, .snapshot 2 0, .forge 2 0 ⟨0, 1⟩ true]),
  -- The slots below a raise that a loading device reads stop changes at the raise.
  -- A device that joins on the new app may have read one of them in the old state.
   ("replayAtRaise", "joins",
     [.snapshot 0 0, .edit 2 0 [.note], .update 1 2, .pass 1, .take 1 0, .update 2 2, .pass 2, .join 3 2,
      .pass 3, .edit 3 0 [.note], .raise 1 0, .pass 3]),
  -- A rebuild migrates what landed before its marker, and not what the marker had
  -- read, or the device's own unsent edit is gone.
   ("rebuildAtMarker", "twice",
     [.update 1 2, .edit 2 0 [.color, .title], .pass 1, .take 1 0, .raise 1 0, .update 2 3, .pass 2]),
  -- The edit and the marker land in one slot.
   ("rebuildInSlot", "roles",
     [.snapshot 0 0, .edit 1 0 [.title], .update 1 2, .reload 1, .pass 1]),
  -- The log refuses an edit that the migration had read.
   ("refusalWaits", "roles",
     [.remove 2 0, .update 2 2, .role 0 2 false, .pass 2, .take 2 0, .raise 2 0]),
  -- It accepts one that the migration had seen refused.
   ("acceptanceWaits", "roles",
     [.edit 1 0 [.color, .title], .role 0 1 false, .read 1, .role 2 1 true, .update 1 2, .pass 1]),
  -- A circle's rows took a value that the store then refuses.
   ("storeCounts", "fills",
     [.update 1 2, .update 2 2, .pass 2, .edit 0 0 [.color, .title], .role 1 0 false]),
  -- Another device's raise of the store refuses it after the circle's raise.
   ("storeFirst", "fillsMade",
     [.prepare 0, .make 0, .admit 0 1 1, .update 1 2, .pass 1, .edit 1 0 [.title], .update 1 3, .pass 1,
      .take 1 1, .raise 1 1]),
  -- A circle's migration read an edit of the store that a `Drop` migration leaves
  -- out once the store is raised.
   ("capturedFirst", "fillsTwiceDrops",
     [.edit 1 0 [.color, .title], .update 1 3, .update 0 3, .pass 1, .pass 0, .take 0 0, .raise 0 0, .take 1 1]),
  -- The circle's rebuild reads the store's rows, without what the store refused.
   ("storeVerdicts", "fillsTwice",
     [.read 0, .update 0 2, .edit 0 0 [.note, .title], .update 0 3, .update 1 3, .pass 1, .pass 0, .take 1 0,
      .raise 1 0]),
  -- The rebuilt migration doesn't make the row that a later edit changes.
   ("missingGeneration", "creates",
     [.remove 0 0, .update 0 2, .edit 0 0 [.note, .title], .update 1 2, .role 2 0 false, .pass 0, .role 1 0 true]),
  -- A circle ahead of the store: the device's edit of the store came after its
  -- marker of the circle's version.
   ("storeSteps", "fillsMade",
     [.update 1 2, .edit 1 0 [.note], .update 2 2, .update 1 3, .prepare 2, .update 2 3, .pass 1, .make 2,
      .admit 2 1 1]),
  -- A row that the device made in its own new circle.
   ("madeBase", "fillsMade",
     [.prepare 1, .update 1 2, .make 1, .edit 1 0 [.title], .insert 1 1]),
  -- An edit made after the marker, when a load at the older version follows.
   ("markersStay", "rolesTwice",
     [.remove 1 0, .update 1 3, .snapshot 2 0, .insert 1 0, .reload 1, .pass 1]),
  -- A captured write takes the converters that its migration gave it.
   ("capturedAsRead", "quiet",
     [.update 1 2, .edit 0 0 [.note, .title], .pass 1, .take 1 0, .raise 1 0, .update 0 2]),
  -- A load below the app, before the registration, queues no marker: one that
  -- had read less than the registration would be refused.
   ("markerAwaitsRegistration", "restores",
     [.snapshot 0 0, .restore 3 2 true, .register 3, .pass 3])]

/-- Whether `rule`'s sequence keeps each promise with each rule on, and breaks
one without `rule`. -/
def checkExample (rule : String) : IO UInt32 := do
  let some (scenario, es) := examples.lookup rule | throw <| IO.userError s!"no sequence for {rule}"
  let some setting := scenarios.lookup scenario | throw <| IO.userError s!"no scenario {scenario}"
  let some R := rules.lookup rule | throw <| IO.userError s!"no rule {rule}"
  let after (R : Rules) := let S := { setting with rules := R }; verdict S (play S (begins S) es)
  let kept := after {}
  let broken := after R
  match kept with
  | some why => IO.println s!"{scenario}, each rule on: FAILS promise {why}"
  | none => IO.println s!"{scenario}, each rule on: each promise is kept"
  match broken with
  | some why => IO.println s!"{scenario}, without {rule}: promise {why}"
  | none => IO.println s!"{scenario}, without {rule}: NO PROMISE FAILS"
  return if kept.isNone && broken.isSome then 0 else 1

/-- `example <rule>`, or `<scenario> <rule left out, or on> <each|walks> <length or
count> <seed>`. With a rule left out, the search has to fail. -/
def main (args : List String) : IO UInt32 := do
  if let ["example", rule] := args then return ← checkExample rule
  let [scenario, rule, how, n, seed] := args | throw <| IO.userError "five arguments"
  let some setting := scenarios.lookup scenario | throw <| IO.userError s!"no scenario {scenario}"
  let some R := rules.lookup rule | throw <| IO.userError s!"no rule {rule}"
  let (some n, some seed) := (n.toNat?, seed.toNat?) | throw <| IO.userError "two numbers"
  let c : Search := { setting := { setting with rules := R } }
  IO.println s!"== {scenario}, {if rule == "on" then "each rule on" else s!"without {rule}"}"
  let bad ← if how == "each" then
      each { c with setting := { c.setting with devs := 2, circle := c.setting.circle.map fun _ => [] }, edits := 4 } n
    else walks c n 30 seed
  return if (rule == "on") == (bad == 0) then 0 else 1
