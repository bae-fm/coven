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

/-- Whether item `i` gives nothing but keys: a derived item each of whose arms
reads only items that give nothing but keys, or none, as `SELECT ?1 AS key`
does, or selects nothing but columns of such items, with no GROUP BY
(`derived::gives_keys`;
the model has no table functions of its own). sqlive asks only these before a
lookup, so the rule decides what a question costs; which rows a question finds
doesn't depend on it, and the theorems below take any `small`. -/
def givesKeys (s : Statement) : Nat → Nat → Bool
  | 0, _ => false
  | fuel + 1, i => match (s.item i).kind with
    | .table _ => false
    | .derived q _ => (s.query q).arms.all fun k =>
        ((s.core k).items.all fun j => givesKeys s fuel j) || ((s.core k).groupBy.isEmpty &&
          (s.core k).output.all fun out => match out with
            | .expr (.col j _) => givesKeys s fuel j
            | _ => false)

/-- What `sc` binds column `c` of its rows to among the items `small` names,
directly or through further partners' columns: the partner, its value, its
scope and whether the equality matches a NULL with a NULL, for each
(`keys_binding` in `scope_lookup.rs`). -/
def RScope.bindings (small : Nat → Bool) (c : Nat) : RScope → List (Nat × PValue × RScope × Bool)
  | .and l t => l.bindings small c ++ t.bindings small c
  | .joined (.column m) p v s nulls =>
    if m = c then
      if small p then [(p, v, s, nulls)]
      else match v with
        | .column d => s.bindings small d
        | .expr _ => []
    else []
  | .joinedAll es p s =>
    es.flatMap fun e => match e.memberValue with
      | .column m =>
        if m = c then
          if small p then [(p, e.value, s, e.nulls)]
          else match e.value with
            | .column d => s.bindings small d
            | .expr _ => []
        else []
      | .expr _ => []
  | _ => []

/-- A row that passes a scope holds, in a column the scope binds to a partner,
a value that a row of that partner gives in its scope. -/
theorem RScope.bindings_passes {small : Nat → Bool} {rowsOf : Nat → List Row} :
    ∀ (sc : RScope) (c : Nat) (r : Row), sc.passes rowsOf r = true →
      ∀ b ∈ sc.bindings small c, ∃ r' ∈ rowsOf b.1, b.2.1.eval r' = r.cell c ∧
        b.2.2.1.passes rowsOf r' = true ∧ ((r.cell c).isSome || b.2.2.2) = true
  | .and l t, c, r, h, b, hb => by
    simp only [RScope.passes, Bool.and_eq_true] at h
    rcases List.mem_append.mp hb with hb | hb
    · exact bindings_passes l c r h.1 b hb
    · exact bindings_passes t c r h.2 b hb
  | .joined (.column m) p v s nulls, c, r, h, b, hb => by
    simp only [RScope.passes, PValue.eval, Bool.and_eq_true, List.any_eq_true, beq_iff_eq] at h
    obtain ⟨hn, r', hr', hv, hs⟩ := h
    simp only [RScope.bindings] at hb
    split at hb
    · rename_i hc
      subst hc
      split at hb
      · rw [List.mem_singleton] at hb
        subst hb
        exact ⟨r', hr', hv, hs, hn⟩
      · cases v with
        | column d =>
          simp only at hv
          rw [← hv]
          exact bindings_passes s d r' hs b hb
        | expr e => simp at hb
    · simp at hb
  | .joinedAll es p s, c, r, h, b, hb => by
    simp only [RScope.passes, List.any_eq_true, List.all_eq_true, Bool.and_eq_true,
      beq_iff_eq] at h
    obtain ⟨r', hr', hes, hs⟩ := h
    simp only [RScope.bindings, List.mem_flatMap] at hb
    obtain ⟨e, he, hb⟩ := hb
    obtain ⟨hn, hv⟩ := hes e he
    split at hb
    · rename_i m hm
      rw [hm] at hn hv
      simp only [PValue.eval] at hn hv
      split at hb
      · rename_i hc
        subst hc
        split at hb
        · rw [List.mem_singleton] at hb
          subst hb
          exact ⟨r', hr', hv, hs, hn⟩
        · split at hb
          · rename_i d hd
            rw [hd] at hv
            simp only at hv
            rw [← hv]
            exact bindings_passes s d r' hs b hb
          · simp at hb
      · simp at hb
    · simp at hb
  | .all, _, _, _, _, hb | .compare .., _, _, _, _, hb | .null .., _, _, _, _, hb
  | .inVals .., _, _, _, _, hb | .row .., _, _, _, _, hb | .ordered .., _, _, _, _, hb
  | .joined (.expr _) .., _, _, _, _, hb | .window .., _, _, _, _, hb
  | .or .., _, _, _, _, hb => by simp [RScope.bindings] at hb

/-- The rows whose column `c` is among what `sc` binds it to among `small`. -/
def RScope.held (small : Nat → Bool) (c : Nat) (sc : RScope) : RScope :=
  (sc.bindings small c).foldr
    (fun b found => .and (.joined (.column c) b.1 b.2.1 b.2.2.1 b.2.2.2) found) .all

/-- A row that passes a scope passes what the scope holds a column to. -/
theorem RScope.held_passes {small : Nat → Bool} {rowsOf : Nat → List Row} {sc : RScope}
    {c : Nat} {r : Row} (h : sc.passes rowsOf r = true) :
    (sc.held small c).passes rowsOf r = true := by
  have each := RScope.bindings_passes (small := small) sc c r h
  unfold RScope.held
  revert each
  induction sc.bindings small c with
  | nil => exact fun _ => rfl
  | cons b rest ih =>
    intro each
    obtain ⟨r', hr', hv, hs, hn⟩ := each b (List.mem_cons_self ..)
    simp only [List.foldr_cons, RScope.passes, Bool.and_eq_true, List.any_eq_true, beq_iff_eq,
      PValue.eval]
    exact ⟨⟨hn, r', hr', hv, hs⟩, ih fun b hb => each b (List.mem_cons_of_mem _ hb)⟩

/-- The conditions of a scope on the rows' own columns, with each column it
binds to an item `small` names held to that item (`keyed` in
`scope_lookup.rs`). -/
def RScope.keyed (small : Nat → Bool) : RScope → RScope
  | .and l t => .and (l.keyed small) (t.keyed small)
  | .or l t => .or (l.keyed small) (t.keyed small)
  | .joined (.column m) p v s nulls => (RScope.joined (.column m) p v s nulls).held small m
  | .joined (.expr _) .. => .all
  | .joinedAll es p s =>
    es.foldr (fun e found => match e.memberValue with
      | .column m => .and ((RScope.joinedAll es p s).held small m) found
      | .expr _ => found) .all
  | .all => .all
  | .compare c op v => .compare c op v
  | .null c n => .null c n
  | .inVals c vs => .inVals c vs
  | .row i cd => .row i cd
  | .ordered key e op v => .ordered key e op v
  | .window i own part keys n => .window i own part keys n

/-- A row that passes a scope passes its keyed scope: a lookup in the keyed
scope finds each row the lookup in the whole scope finds. -/
theorem RScope.keyed_passes {small : Nat → Bool} {rowsOf : Nat → List Row} {r : Row} :
    ∀ sc : RScope, sc.passes rowsOf r = true → (sc.keyed small).passes rowsOf r = true
  | .and l t, h => by
    simp only [RScope.passes, Bool.and_eq_true] at h
    simp only [RScope.keyed, RScope.passes, Bool.and_eq_true]
    exact ⟨keyed_passes l h.1, keyed_passes t h.2⟩
  | .or l t, h => by
    simp only [RScope.passes, Bool.or_eq_true] at h
    simp only [RScope.keyed, RScope.passes, Bool.or_eq_true]
    exact h.imp (keyed_passes l) (keyed_passes t)
  | .joined (.column m) p v s nulls, h => by
    simp only [RScope.keyed]
    exact RScope.held_passes h
  | .joinedAll es p s, h => by
    have held : ∀ m, ((RScope.joinedAll es p s).held small m).passes rowsOf r = true :=
      fun _ => RScope.held_passes h
    simp only [RScope.keyed]
    clear h
    revert held
    generalize RScope.joinedAll es p s = sc
    intro held
    induction es with
    | nil => rfl
    | cons e rest ih =>
      simp only [List.foldr_cons]
      split
      · simp only [RScope.passes, Bool.and_eq_true]
        exact ⟨held _, ih⟩
      · exact ih
  | .joined (.expr _) .., _ => by simp only [RScope.keyed, RScope.passes]
  | .all, h | .compare .., h | .null .., h | .inVals .., h | .row .., h | .ordered .., h
  | .window .., h => by simpa only [RScope.keyed] using h

/-- The questions sqlive asks about a row before the lookup `sc`
(`Lookup::holds`, `GroupLookup::matches`): none where `small` names the
partner; else whether the value is in each item `small` names that the
partner's scope binds the compared column to; and where it binds none, the
same lookup in the partner's keyed scope. sqlive skips that last one where it
is no cheaper than `sc`, as a question that stops does (`passesLimited`). -/
def RScope.askedFirst (small : Nat → Bool) : RScope → List RScope
  | .joined m p v s nulls =>
    if small p then [] else
    match (match v with | .column d => s.bindings small d | .expr _ => []) with
    | [] => [.joined m p v (s.keyed small) nulls]
    | found => found.map fun b => .joined m b.1 b.2.1 b.2.2.1 b.2.2.2
  | .joinedAll es p s =>
    if small p then [] else
    match es.flatMap (fun e => match e.value with
        | .column d => (s.bindings small d).map fun b =>
            RScope.joined e.memberValue b.1 b.2.1 b.2.2.1 b.2.2.2
        | .expr _ => []) with
    | [] => [.joinedAll es p (s.keyed small)]
    | found => found
  | _ => []

/-- A row that passes a lookup passes each question asked before it, so those
questions never rule out a row the lookup would pass. -/
theorem RScope.askedFirst_passes {small : Nat → Bool} {rowsOf : Nat → List Row} {r : Row}
    (sc : RScope) (h : sc.passes rowsOf r = true) :
    ∀ q ∈ sc.askedFirst small, q.passes rowsOf r = true := by
  intro q hq
  cases sc with
  | joined m p v s nulls =>
    simp only [RScope.passes, Bool.and_eq_true, List.any_eq_true, beq_iff_eq] at h
    obtain ⟨hn, r', hr', hv, hs⟩ := h
    simp only [RScope.askedFirst] at hq
    split at hq
    · simp at hq
    · split at hq
      · rw [List.mem_singleton] at hq
        subst hq
        simp only [RScope.passes, Bool.and_eq_true, List.any_eq_true, beq_iff_eq]
        exact ⟨hn, r', hr', hv, RScope.keyed_passes s hs⟩
      · obtain ⟨b, hb, rfl⟩ := List.mem_map.mp hq
        cases v with
        | expr e => simp at hb
        | column d =>
          obtain ⟨r'', hr'', hv', hs', hn'⟩ := RScope.bindings_passes s d r' hs b hb
          simp only [PValue.eval] at hv
          rw [hv] at hv' hn'
          simp only [RScope.passes, Bool.and_eq_true, List.any_eq_true, beq_iff_eq]
          exact ⟨hn', r'', hr'', hv', hs'⟩
  | joinedAll es p s =>
    simp only [RScope.passes, List.any_eq_true, Bool.and_eq_true] at h
    obtain ⟨r', hr', hes, hs⟩ := h
    simp only [RScope.askedFirst] at hq
    split at hq
    · simp at hq
    · split at hq
      · rw [List.mem_singleton] at hq
        subst hq
        simp only [RScope.passes, List.any_eq_true, Bool.and_eq_true]
        exact ⟨r', hr', hes, RScope.keyed_passes s hs⟩
      · obtain ⟨e, he, hq⟩ := List.mem_flatMap.mp hq
        have one := List.all_eq_true.mp hes e he
        simp only [Bool.and_eq_true, beq_iff_eq] at one
        obtain ⟨hn, hv⟩ := one
        split at hq
        · rename_i d hd
          obtain ⟨b, hb, rfl⟩ := List.mem_map.mp hq
          obtain ⟨r'', hr'', hv', hs', hn'⟩ := RScope.bindings_passes s d r' hs b hb
          rw [hd] at hv
          simp only [PValue.eval] at hv
          rw [hv] at hv' hn'
          simp only [RScope.passes, Bool.and_eq_true, List.any_eq_true, beq_iff_eq]
          exact ⟨hn', r'', hr'', hv', hs'⟩
        · simp at hq
  | _ => simp [RScope.askedFirst] at hq

/-- Asking the questions before a lookup changes nothing where each finishes. -/
theorem RScope.askedFirst_and {small : Nat → Bool} {rowsOf : Nat → List Row} {r : Row}
    (sc : RScope) :
    (((sc.askedFirst small).all fun q => q.passes rowsOf r) && sc.passes rowsOf r) =
      sc.passes rowsOf r := by
  cases h : sc.passes rowsOf r
  · exact Bool.and_false _
  · rw [Bool.and_true]
    exact List.all_eq_true.mpr (RScope.askedFirst_passes sc h)

/-- Whether row `r` passes, as sqlive tests it when it stops the questions that
`stops` names at its step limit (`LOOKUP_STEPS`): sqlive can't tell whether the
row passes a question that stopped, so it counts the row as passing it
(`Answers::passes`). A side of an AND that fails still rules the row out, and
so does a question asked before a lookup (`askedFirst`), where `small` names
the items that give nothing but keys. -/
def RScope.passesLimited (small : Nat → Bool) (stops : RScope → Bool) (rowsOf : Nat → List Row)
    (r : Row) : RScope → Bool
  | .and l t => l.passesLimited small stops rowsOf r && t.passesLimited small stops rowsOf r
  | .or l t => l.passesLimited small stops rowsOf r || t.passesLimited small stops rowsOf r
  | sc => ((sc.askedFirst small).all fun q => (q.asked && stops q) || q.passes rowsOf r) &&
      ((sc.asked && stops sc) || sc.passes rowsOf r)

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
        scope.passesLimited (givesKeys s s.fuel) (stops row) (lookupRows s (db'.mask s.reads))
          row
      changedIn columns ch.old ch.new && (ch.old.any passes || ch.new.any passes)

/-- A row that passes a scope when some questions stop passes it when more
do. -/
theorem RScope.passesLimited_mono {small : Nat → Bool} {stops more : RScope → Bool}
    {rowsOf : Nat → List Row} {r : Row} (hmore : ∀ sc, stops sc = true → more sc = true) :
    ∀ {sc : RScope}, sc.passesLimited small stops rowsOf r = true →
      sc.passesLimited small more rowsOf r = true
  | .and l t, h => by
    simp only [RScope.passesLimited, Bool.and_eq_true] at h ⊢
    exact ⟨passesLimited_mono hmore h.1, passesLimited_mono hmore h.2⟩
  | .or l t, h => by
    simp only [RScope.passesLimited, Bool.or_eq_true] at h ⊢
    exact h.imp (passesLimited_mono hmore) (passesLimited_mono hmore)
  | .all, h | .compare .., h | .null .., h | .inVals .., h | .row .., h | .ordered .., h
  | .joined .., h | .joinedAll .., h | .window .., h => by
    have one : ∀ q : RScope, ((q.asked && stops q) || q.passes rowsOf r) = true →
        ((q.asked && more q) || q.passes rowsOf r) = true := by
      intro q hq
      simp only [Bool.or_eq_true, Bool.and_eq_true] at hq ⊢
      exact hq.imp (fun hs => ⟨hs.1, hmore _ hs.2⟩) id
    rw [RScope.passesLimited, Bool.and_eq_true, List.all_eq_true] at h
    · rw [RScope.passesLimited, Bool.and_eq_true, List.all_eq_true]
      · exact ⟨fun q hq => one q (h.1 q hq), one _ h.2⟩
      all_goals intros; contradiction
    all_goals intros; contradiction

/-- With no question stopped, a row passes as it does without the limit. -/
theorem RScope.passesLimited_none {small : Nat → Bool} {rowsOf : Nat → List Row} {r : Row} :
    ∀ sc : RScope, sc.passesLimited small (fun _ => false) rowsOf r = sc.passes rowsOf r
  | .and l t => by
    simp only [RScope.passesLimited, RScope.passes, passesLimited_none l, passesLimited_none t]
  | .or l t => by
    simp only [RScope.passesLimited, RScope.passes, passesLimited_none l, passesLimited_none t]
  | .all | .compare .. | .null .. | .inVals .. | .row .. | .ordered .. | .joined ..
  | .joinedAll .. | .window .. => by
    rw [RScope.passesLimited]
    · simp only [Bool.and_false, Bool.false_or]
      exact RScope.askedFirst_and _
    all_goals intros; contradiction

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
