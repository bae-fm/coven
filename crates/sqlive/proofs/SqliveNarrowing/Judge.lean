import SqliveNarrowing.FootprintBuilder

/-! Whether a write reruns a live query, with the scopes sqlive's footprint builder
gives each table, or every row of each table for a statement it reads
whole. -/
namespace SqliveNarrowing

/-- The scope of each table for a run on `db`, or `none` when the statement
is read whole. -/
def Statement.tableScopes (s : Statement) (db : Db) : Option (Nat → Option RScope) :=
  if Whole.readsWhole s then none
  else
    let built := footprint s
    let last := built.sorted.bind fun sorted => Limit.lastValues sorted (s.result db)
    some (tableScope s (built.itemScopes last))

/-- Whether sqlive's narrowing, as the model states it, reruns the statement
whose last run read `db`, for a write whose `changes` leave `db'`. -/
def Statement.reruns (s : Statement) (db : Db) (changes : List Change) (db' : Db) : Bool :=
  SqliveNarrowing.reruns s ((s.tableScopes db).getD fun _ => none) s.reads changes db'

/-- Whether a write asks SQLite the condition about a changed row: a lookup, a
window, or a condition on the row that sqlive doesn't compare itself. sqlive
tests any other condition with no question. -/
def RScope.asked : RScope → Bool
  | .row .. | .ordered .. | .joined .. | .joinedAll .. | .window .. => true
  | _ => false

/-- Whether row `r` passes, as sqlive tests it when it stops the questions that
`stops` names at its step limit (`LOOKUP_STEPS`): sqlive can't tell whether the
row passes a question that stopped, so it counts the row as passing it
(`Answers::passes`). A side of an AND that fails still rules the row out. -/
def RScope.passesLimited (stops : RScope → Bool) (rowsOf : Nat → List Row) (r : Row) :
    RScope → Bool
  | .and l t => l.passesLimited stops rowsOf r && t.passesLimited stops rowsOf r
  | .or l t => l.passesLimited stops rowsOf r || t.passesLimited stops rowsOf r
  | sc => (sc.asked && stops sc) || sc.passes rowsOf r

/-- Whether sqlive reruns the statement for a write, given the questions about
each changed row that it stops at its step limit. Which questions stop depends
on the plan SQLite picks for them, which the model doesn't state, so the
theorems here hold for every `stops`. -/
def Statement.rerunsLimited (s : Statement) (db : Db) (changes : List Change) (db' : Db)
    (stops : Row → RScope → Bool) : Bool :=
  changes.any fun ch =>
    match s.reads.find? (·.1 == ch.table) with
    | none => false
    | some (_, columns) =>
      let scope := (((s.tableScopes db).getD fun _ => none) ch.table).getD .all
      let passes := fun r =>
        let row := maskRow (readColumns s.reads ch.table) r
        scope.passesLimited (stops row) (lookupRows s (db'.mask s.reads)) row
      changedIn columns ch.old ch.new && (ch.old.any passes || ch.new.any passes)

/-- A row that passes a scope when some questions stop passes it when more
do. -/
theorem RScope.passesLimited_mono {stops more : RScope → Bool} {rowsOf : Nat → List Row} {r : Row}
    (hmore : ∀ sc, stops sc = true → more sc = true) :
    ∀ {sc : RScope}, sc.passesLimited stops rowsOf r = true → sc.passesLimited more rowsOf r = true
  | .and l t, h => by
    simp only [RScope.passesLimited, Bool.and_eq_true] at h ⊢
    exact ⟨passesLimited_mono hmore h.1, passesLimited_mono hmore h.2⟩
  | .or l t, h => by
    simp only [RScope.passesLimited, Bool.or_eq_true] at h ⊢
    exact h.imp (passesLimited_mono hmore) (passesLimited_mono hmore)
  | .all, h | .compare .., h | .null .., h | .inVals .., h | .row .., h | .ordered .., h
  | .joined .., h | .joinedAll .., h | .window .., h => by
    simp only [RScope.passesLimited, Bool.or_eq_true, Bool.and_eq_true] at h ⊢
    exact h.imp (fun hs => ⟨hs.1, hmore _ hs.2⟩) id

/-- With no question stopped, a row passes as it does without the limit. -/
theorem RScope.passesLimited_none {rowsOf : Nat → List Row} {r : Row} :
    ∀ sc : RScope, sc.passesLimited (fun _ => false) rowsOf r = sc.passes rowsOf r
  | .and l t => by
    simp only [RScope.passesLimited, RScope.passes, passesLimited_none l, passesLimited_none t]
  | .or l t => by
    simp only [RScope.passesLimited, RScope.passes, passesLimited_none l, passesLimited_none t]
  | .all | .compare .. | .null .. | .inVals .. | .row .. | .ordered .. | .joined ..
  | .joinedAll .. | .window .. => by
    simp only [RScope.passesLimited, Bool.and_false, Bool.false_or]

/-- With no question stopped, sqlive's judge is the judge without the limit. -/
theorem Statement.rerunsLimited_none (s : Statement) (db : Db) (changes : List Change) (db' : Db) :
    s.rerunsLimited db changes db' (fun _ _ => false) = s.reruns db changes db' := by
  unfold Statement.rerunsLimited Statement.reruns SqliveNarrowing.reruns scopePasses
  simp only [RScope.passesLimited_none]
  rfl

/-- A write that reruns the statement when some questions stop reruns it when
more do. -/
theorem Statement.rerunsLimited_mono {s : Statement} {db db' : Db} {changes : List Change}
    {stops more : Row → RScope → Bool} (hmore : ∀ r sc, stops r sc = true → more r sc = true)
    (h : s.rerunsLimited db changes db' stops = true) :
    s.rerunsLimited db changes db' more = true := by
  unfold Statement.rerunsLimited at h ⊢
  obtain ⟨ch, hch, hrun⟩ := List.any_eq_true.mp h
  refine List.any_eq_true.mpr ⟨ch, hch, ?_⟩
  cases hf : s.reads.find? (·.1 == ch.table) with
  | none => simp [hf] at hrun
  | some read =>
    simp only [hf, Bool.and_eq_true, Bool.or_eq_true, Option.any_eq_true] at hrun ⊢
    exact ⟨hrun.1, hrun.2.imp
      (fun ⟨r, hr, hp⟩ => ⟨r, hr, RScope.passesLimited_mono (hmore _) hp⟩)
      (fun ⟨r, hr, hp⟩ => ⟨r, hr, RScope.passesLimited_mono (hmore _) hp⟩)⟩

/-- The step limit keeps the judge sound: a write that sqlive lets pass,
whichever questions it stops at its step limit, the judge without the limit
lets pass too, so every theorem that takes a write the judge lets pass holds of
sqlive's judge. -/
theorem Statement.rerunsLimited_sound {s : Statement} {db db' : Db} {changes : List Change}
    {stops : Row → RScope → Bool} (h : s.rerunsLimited db changes db' stops = false) :
    s.reruns db changes db' = false := by
  cases hr : s.reruns db changes db' with
  | false => rfl
  | true =>
    rw [← Statement.rerunsLimited_none] at hr
    rw [Statement.rerunsLimited_mono (more := stops) (fun _ _ h => by cases h) hr] at h
    exact absurd h (by simp)

end SqliveNarrowing
