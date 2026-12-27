import SqliveNarrowing.Restrict
import SqliveNarrowing.Rules.InnerLimit
import SqliveNarrowing.Windows
import SqliveNarrowing.Scopes
import SqliveNarrowing.FootprintBuilderState

/-! The tests the footprint builder's scopes give the restriction (`Restriction`):
an item's row passes its test when it passes the item's scope, with lookups
in what sqlive keeps of the database a write leaves, each edge the footprint builder
pushed into the item, and, for an item a lookup reads alone, is among the rows the lookup reads. A query's
row matters to the derived item that reads the query when it passes the
derived item's scope and pushed edges. A LIMIT decides which rows its query
returns from the rows that sort before them, so with one, a row matters when
it sorts at or before a row the query's core makes that does. Every row of a
query no derived item reads, or with an OFFSET, matters.
`footprint_restriction` proves that a write the judge lets pass leaves the
restriction these tests: each table holds the same rows passing each item's
test before and after the write, and a derived item's test keeps, of the rows
its query returns, only rows that matter to the query.
`Footprint.bound_passes` proves that the LIMIT bound passes each sorted item's
row in a binding of the statement's own core that sorts at or before the
last row. -/
namespace SqliveNarrowing

attribute [local instance] Classical.propDecidable

/-- Whether item `i`'s row `r` passes its scope among `scopes`, its
window's and its bound `inner` from inside a run's derived item, with lookups
`rowsOf`, and each edge the footprint builder pushed into `i`. -/
def Footprint.scopeTest (p : Footprint) (scopes inner : Nat → RScope) (rowsOf : Nat → List Row)
    (i : Nat) (r : Row) : Bool :=
  (scopes i).passes rowsOf r && (p.windowScope i).passes rowsOf r && (inner i).passes rowsOf r &&
    p.state.pushed.all fun e =>
      e.member != i || (Footprint.membershipScope scopes e).passes rowsOf r

/-- Item `i`'s test: its row passes its scope and pushed edges, and is among
the rows a lookup reads when one reads `i` alone. -/
def Footprint.itemTest (s : Statement) (p : Footprint) (scopes inner : Nat → RScope)
    (rowsOf : Nat → List Row) (i : Nat) (r : Row) : Bool :=
  p.scopeTest scopes inner rowsOf i r && (!(s.item i).readable || (rowsOf i).contains r)

/-- Whether a row of query `q` passes the scope and pushed edges of each
derived item a core lists that reads `q`. -/
def Footprint.readerTest (s : Statement) (p : Footprint) (scopes inner : Nat → RScope)
    (rowsOf : Nat → List Row) (q : Nat) (r : Row) : Bool :=
  (List.range s.cores.length).all fun k => (s.core k).items.all fun d =>
    match (s.item d).kind with
    | .derived q' _ => q' != q || p.scopeTest scopes inner rowsOf d r
    | .table _ => true

/-- Query `q` returns the first rows of an ORDER BY that the core `k`, its one
arm, makes: `k` neither aggregates nor calls a window function, and `q` has no
OFFSET. -/
structure Statement.FirstRows (s : Statement) (q k : Nat) : Prop where
  arms : (s.query q).arms = [k]
  agg : (s.core k).aggregated = false
  windowed : (s.core k).windowed = false
  offset : (s.query q).offset = none
  order : (s.query q).orderBy ≠ []

/-- A row of query `q`, where `q` returns the first rows of an ORDER BY, is
one its core makes of a binding. -/
def Statement.Made (s : Statement) (q : Nat) (r : Row) : Prop :=
  ∀ k, s.FirstRows q k → ∃ E b, r = (s.core k).outRow E b

/-- Query `q`'s test: its row passes what each derived item that reads `q`
asks of it (`Footprint.readerTest`). Where `q` has a LIMIT, the row sorts at
or before a row its core makes that does, when `q` returns the first rows of
an ORDER BY, and any row passes otherwise. -/
noncomputable def Footprint.queryTest (s : Statement) (p : Footprint) (scopes inner : Nat → RScope)
    (rowsOf : Nat → List Row) (q : Nat) (r : Row) : Bool :=
  if (s.query q).limit.isSome || (s.query q).offset.isSome then
    decide ((∀ r, p.readerTest s scopes inner rowsOf q r = true) ∨ ∀ k, s.FirstRows q k →
      ∃ E b, p.readerTest s scopes inner rowsOf q ((s.core k).outRow E b) = true ∧
        keyLe ((s.query q).orderBy.map (·.2)) (Limit.orderKey (s.query q) r)
          (Limit.orderKey (s.query q) ((s.core k).outRow E b)) = true)
  else p.readerTest s scopes inner rowsOf q r

/-- The LIMIT values of the run that read `db`, run by run, when it returned
as many rows as its LIMIT. -/
def Footprint.lastOf (s : Statement) (p : Footprint) (db : Db) : Option (List (List Value)) :=
  p.sorted.bind fun sorted => Limit.lastValues sorted (s.result db)

/-! One place reads each query. -/

/-- A list a list without repeats maps to with no repeats maps no two of its
elements to one value. -/
theorem eq_of_filterMap_nodup {α β : Type} {f : α → Option β} :
    ∀ {l : List α}, (l.filterMap f).Nodup → l.Nodup → ∀ {a b x}, a ∈ l → b ∈ l → f a = some x →
      f b = some x → a = b
  | [], _, _, _, _, _, ha, _, _, _ => by cases ha
  | c :: l, h, hl, a, b, x, ha, hb, hfa, hfb => by
    obtain ⟨hc, hl⟩ := List.nodup_cons.mp hl
    have hout : ∀ {y}, y ∈ l → f c = some x → f y = some x → False := by
      intro y hy hfc hfy
      rw [List.filterMap_cons, hfc] at h
      exact (List.nodup_cons.mp h).1 (List.mem_filterMap.mpr ⟨y, hy, hfy⟩)
    rcases List.mem_cons.mp ha with hac | hal
    · rcases List.mem_cons.mp hb with hbc | hbl
      · rw [hac, hbc]
      · rw [hac] at hfa
        exact (hout hbl hfa hfb).elim
    rcases List.mem_cons.mp hb with hbc | hbl
    · rw [hbc] at hfb
      exact (hout hal hfb hfa).elim
    have h' : (l.filterMap f).Nodup := by
      rw [List.filterMap_cons] at h
      split at h
      · exact h
      · exact (List.nodup_cons.mp h).2
    exact eq_of_filterMap_nodup h' hl hal hbl hfa hfb

/-- Each list a list without repeats joins has no repeats. -/
theorem nodup_of_flatMap {α β : Type} {f : α → List β} {x : α} :
    ∀ {l : List α}, (l.flatMap f).Nodup → x ∈ l → (f x).Nodup
  | [], _, hx => by cases hx
  | c :: l, h, hx => by
    rw [List.flatMap_cons, List.nodup_append] at h
    rcases List.mem_cons.mp hx with rfl | hx
    · exact h.1
    · exact nodup_of_flatMap h.2.1 hx

/-- The queries a core of a well-formed statement reads hold no repeats. -/
theorem Statement.nestedQueries_nodup {s : Statement} (h : s.wellFormed = true) {k : Nat}
    (hk : k < s.cores.length) : (s.nestedQueries k).Nodup := by
  have hnd := (List.nodup_cons.mp (s.wellFormed_parts h).readQueries).2
  exact nodup_of_flatMap hnd (List.mem_range.mpr hk)

/-- Two cores of a well-formed statement that read one query are one core. -/
theorem Statement.wellFormed_reader {s : Statement} (h : s.wellFormed = true) {k k' q : Nat}
    (hq : q ∈ s.nestedQueries k) (hq' : q ∈ s.nestedQueries k') : k = k' := by
  have hlt : ∀ {k}, q ∈ s.nestedQueries k → k < s.cores.length := by
    intro k hq
    refine Decidable.byContradiction fun hk => ?_
    unfold Statement.nestedQueries at hq
    rw [s.core_out hk] at hq
    cases hq
  have hnd := (List.nodup_cons.mp (s.wellFormed_parts h).readQueries).2
  exact Decidable.byContradiction fun hne =>
    disjoint_of_nodup_flatMap hnd (List.mem_range.mpr (hlt hq)) (List.mem_range.mpr (hlt hq')) hne hq hq'

/-- The query a derived item reads. -/
def Statement.derivedQuery (s : Statement) (i : Nat) : Option Nat :=
  match (s.item i).kind with
  | .derived q _ => some q
  | .table _ => none

/-- Two derived items the cores of a well-formed statement list that read
one query are one item. -/
theorem Statement.derived_unique {s : Statement} (h : s.wellFormed = true) {k k' i d q : Nat} {v v' : Bool}
    (hi : i ∈ (s.core k).items) (hd : d ∈ (s.core k').items) (hki : (s.item i).kind = .derived q v)
    (hkd : (s.item d).kind = .derived q v') : i = d := by
  have hmem : ∀ {k j v}, j ∈ (s.core k).items → (s.item j).kind = .derived q v → q ∈ s.nestedQueries k :=
    fun hj hkj => List.mem_append_left _ (List.mem_filterMap.mpr ⟨_, hj, by simp [hkj]⟩)
  obtain rfl := s.wellFormed_reader h (hmem hi hki) (hmem hd hkd)
  have hklt := s.core_lt hi
  exact eq_of_filterMap_nodup (List.nodup_append.mp (s.nestedQueries_nodup h hklt)).1
    ((s.wellFormed_parts h).nodup k hklt) hi hd (x := q) (by simp [hki]) (by simp [hkd])

/-- No derived item a core of a well-formed statement lists reads a
subquery. -/
theorem Statement.subquery_not_derived {s : Statement} (h : s.wellFormed = true) {k k' d q : Nat} {v : Bool}
    (hq : q ∈ (s.core k).subqueries) (hd : d ∈ (s.core k').items) (hkd : (s.item d).kind = .derived q v) :
    False := by
  have hd' : q ∈ (s.core k').items.filterMap (fun i =>
      match (s.item i).kind with
      | .derived q _ => some q
      | .table _ => none) := List.mem_filterMap.mpr ⟨d, hd, by simp [hkd]⟩
  have hsub : q ∈ s.nestedQueries k := List.mem_append_right _ hq
  obtain rfl := s.wellFormed_reader h hsub (List.mem_append_left _ hd')
  have hklt := s.core_lt hd
  exact (List.nodup_append.mp (s.nestedQueries_nodup h hklt)).2.2 q hd' q hq rfl

theorem keyLe_refl (ds : List Dir) (as : List Value) : keyLe ds as as = true := by
  have := Limit.keyLe_total ds as as
  simpa using this

/-- Each row a query returns is one its core makes. -/
theorem Statement.made_of_mem {s : Statement} {Z : Db} {f q : Nat} {o : Bind} {r : Row}
    (h : r ∈ evalQuery s Z f o q) : s.Made q r := by
  intro k hk
  cases f with
  | zero => simp [evalQuery] at h
  | succ f =>
    obtain ⟨b, _, hr⟩ := query_row_plain hk.arms hk.agg hk.windowed h
    exact ⟨_, b, hr⟩

/-- A row passes what each derived item that reads its query asks only when
it passes the scope and pushed edges of the one that does. -/
theorem readerTest_scope {s : Statement} {p : Footprint} {scopes inner : Nat → RScope}
    {rowsOf : Nat → List Row} {d q : Nat} {v : Bool} (hd : d ∈ (s.core (s.item d).core).items)
    (hkind : (s.item d).kind = .derived q v) {r : Row}
    (hr : p.readerTest s scopes inner rowsOf q r = true) :
    p.scopeTest scopes inner rowsOf d r = true := by
  simp only [Footprint.readerTest, List.all_eq_true, List.mem_range] at hr
  have := hr _ (s.core_lt hd) d hd
  simpa only [hkind, bne_self_eq_false, Bool.false_or] using this

/-- A query with no LIMIT and no OFFSET keeps only rows that pass the scope
and pushed edges of each derived item a core lists that reads it. -/
theorem queryTest_scope {s : Statement} {p : Footprint} {scopes inner : Nat → RScope}
    {rowsOf : Nat → List Row}
    {d q : Nat} {v : Bool} (hd : d ∈ (s.core (s.item d).core).items)
    (hkind : (s.item d).kind = .derived q v) (hlim : (s.query q).limit = none)
    (hoff : (s.query q).offset = none) {r : Row} (hr : p.queryTest s scopes inner rowsOf q r = true) :
    p.scopeTest scopes inner rowsOf d r = true :=
  readerTest_scope hd hkind (by simpa [Footprint.queryTest, hlim, hoff] using hr)

/-- A query no derived item reads asks nothing of its rows. -/
theorem queryTest_of_reader {s : Statement} {p : Footprint} {scopes inner : Nat → RScope}
    {rowsOf : Nat → List Row} {q : Nat}
    (h : ∀ r, p.readerTest s scopes inner rowsOf q r = true) (r : Row) :
    p.queryTest s scopes inner rowsOf q r = true := by
  unfold Footprint.queryTest
  split
  · exact decide_eq_true (Or.inl h)
  · exact h r

/-- No derived item reads a subquery, so its test keeps every row. -/
theorem queryTest_sub {s : Statement} (hwf : s.wellFormed = true) (p : Footprint)
    (scopes inner : Nat → RScope)
    (rowsOf : Nat → List Row) {k q : Nat} (hq : q ∈ (s.core k).subqueries) (r : Row) :
    p.queryTest s scopes inner rowsOf q r = true := by
  refine queryTest_of_reader (fun r => ?_) r
  simp only [Footprint.readerTest, List.all_eq_true, List.mem_range]
  intro k' _ d hd
  split
  · rename_i q' v hkd
    by_cases hqq : q' = q
    · subst hqq
      exact absurd (s.subquery_not_derived hwf hq hd hkd) id
    · simp [hqq]
  · rfl

/-- A row a query's core makes that passes the scope and pushed edges of the
derived item that reads the query passes the query's test. -/
theorem queryTest_of_scope {s : Statement} (hwf : s.wellFormed = true) {p : Footprint}
    {scopes inner : Nat → RScope} {rowsOf : Nat → List Row} {k i q : Nat} {v : Bool}
    (hi : i ∈ (s.core k).items) (hkind : (s.item i).kind = .derived q v) {r : Row}
    (hmade : s.Made q r) (hr : p.scopeTest scopes inner rowsOf i r = true) :
    p.queryTest s scopes inner rowsOf q r = true := by
  have hreader : p.readerTest s scopes inner rowsOf q r = true := by
    simp only [Footprint.readerTest, List.all_eq_true, List.mem_range]
    intro k' _ d hd
    split
    · rename_i q' v' hkd
      by_cases hq : q' = q
      · subst hq
        obtain rfl := s.derived_unique hwf hi hd hkind hkd
        simp [hr]
      · simp [hq]
    · rfl
  unfold Footprint.queryTest
  split
  · refine decide_eq_true (Or.inr fun k hk => ?_)
    obtain ⟨E, b, rfl⟩ := hmade k hk
    exact ⟨E, b, hreader, keyLe_refl _ _⟩
  · exact hreader

/-- A LIMIT keeps rows by its query's test as the restriction asks: the test
is closed downward in the ORDER BY where the query returns its first rows, and
keeps every row otherwise. -/
theorem queryTest_keeps (s : Statement) (p : Footprint) (scopes inner : Nat → RScope)
    (rowsOf : Nat → List Row) (q : Nat)
    (hcut : ((s.query q).limit.isSome || (s.query q).offset.isSome) = true) :
    (s.query q).Keeps (p.queryTest s scopes inner rowsOf q) := by
  have hopen : ∀ r, p.queryTest s scopes inner rowsOf q r = true ↔
      ((∀ r, p.readerTest s scopes inner rowsOf q r = true) ∨ ∀ k, s.FirstRows q k →
        ∃ E b, p.readerTest s scopes inner rowsOf q ((s.core k).outRow E b) = true ∧
          keyLe ((s.query q).orderBy.map (·.2)) (Limit.orderKey (s.query q) r)
            (Limit.orderKey (s.query q) ((s.core k).outRow E b)) = true) := fun r => by
    unfold Footprint.queryTest
    rw [ite_eq_left hcut]
    exact decide_eq_true_iff
  by_cases hfirst : ∃ k, s.FirstRows q k
  · obtain ⟨k, hk⟩ := hfirst
    refine Or.inr ⟨hk.offset, hk.order, fun a b hab hb => ?_⟩
    rw [hopen] at hb ⊢
    refine hb.imp id fun hb k' hk' => ?_
    obtain ⟨E, b', hreader, hle⟩ := hb k' hk'
    exact ⟨E, b', hreader, Limit.keyLe_trans (by simp [Limit.orderKey]) (by simp [Limit.orderKey])
      (by simp [Limit.orderKey]) hab hle⟩
  · exact Or.inl fun r => (hopen r).mpr (Or.inr fun k hk => absurd ⟨k, hk⟩ hfirst)

/-- The restriction the footprint builder's tests make: a write the judge lets pass,
on a statement it doesn't read whole, leaves each table holding the same
rows that pass the test of each item reading it, in what sqlive keeps of
the database before and after, and a derived item's test keeps, of the rows
its query returns, only rows that matter to the query. -/
theorem footprint_restriction {s : Statement} (hwf : s.wellFormed = true) {db db' : Db}
    {changes : List Change} (hw : Writes db changes db') (hr : s.reruns db changes db' = false)
    (hwhole : Whole.readsWhole s = false) :
    let p := footprint s
    let scopes := p.scopes (p.lastOf s db)
    let rowsOf := lookupRows s (db'.mask s.reads)
    Restriction s (db.mask s.reads) (db'.mask s.reads)
      (p.itemTest s scopes (p.innerScope (p.lastOf s db)) rowsOf)
      (p.queryTest s scopes (p.innerScope (p.lastOf s db)) rowsOf)
      (p.windowPasses s (db'.mask s.reads)) := by
  intro p scopes rowsOf
  have hscopes : s.tableScopes db = some (tableScope s (p.itemScopes (p.lastOf s db))) := by
    simp [Statement.tableScopes, hwhole, p, Footprint.lastOf]
  refine ⟨hwf, fun k i hi t ht => ?_, fun k i hi q v hkind Z f o r hmem hr => ?_,
    fun q k hk q' hq' r => queryTest_sub hwf _ _ _ _ hq' r,
    fun q _ hcut => queryTest_keeps s _ _ _ _ q hcut, fun q _ k hk b hb => ?_⟩
  · refine scoped_rows hw hr hscopes (s.wellFormed_items hwf hi) ht fun r hg => ?_
    simp only [Footprint.itemTest, Footprint.scopeTest, Bool.and_eq_true] at hg
    simp only [Footprint.itemScopes, Limit.passes_both, Bool.and_eq_true]
    exact hg.1.1
  · simp only [Footprint.itemTest, Bool.and_eq_true] at hr
    exact queryTest_of_scope hwf hi hkind (Statement.made_of_mem hmem) hr.1
  · -- A window's query is a subquery.
    refine ⟨footprint_windowRows hwf hk hb, fun r => ?_⟩
    obtain ⟨w, hw, hwi⟩ := windowPasses_false hb
    obtain ⟨_, hf⟩ := footprint_window_read hw
    have h1 : w.item ∈ (s.core w.core).items := by rw [hf.items]; simp
    have hcore : w.core = k := by
      rw [← ((s.wellFormed_parts hwf).items _ (s.core_lt h1) _ h1).2,
        ((s.wellFormed_parts hwf).items _ (s.core_lt hwi) _ hwi).2]
    subst hcore
    obtain rfl : w.query = q := s.wellFormed_armOf hwf (by rw [hf.arms]; simp) hk
    obtain ⟨p', _, hsub⟩ := hf.parent
    exact queryTest_sub hwf _ _ _ _ hsub r


/-! The LIMIT bound. The ORDER BY sorts items of the statement's own core,
which sits in no core, so no membership between two of them takes a
subquery's value (`footprint_nestedOK`), and each lookup the bound makes is a
membership's (`Limit.joined_passes`). The runs keep the ORDER BY's terms in
order, so a binding's values run by run are its ORDER BY values. -/

/-- Grouping the ORDER BY's terms into runs keeps them in order: each run's
terms, each with the run's item, give the terms back. -/
theorem Limit.group_flatten :
    ∀ terms : List (Nat × Limit.SortKey × Dir × Nat),
      (Limit.SortRun.group terms).flatMap (fun run => run.terms.map (run.item, ·)) = terms
  | [] => rfl
  | (i, term) :: rest => by
    have ih := Limit.group_flatten rest
    simp only [Limit.SortRun.group]
    split
    · rename_i run runs hgroup
      rw [hgroup] at ih
      split
      · rename_i hi
        simp only [List.flatMap_cons, List.map_cons, List.cons_append] at ih ⊢
        rw [← hi, ih]
      · simp only [List.flatMap_cons, List.map_cons, List.map_nil, List.cons_append,
          List.nil_append] at ih ⊢
        rw [ih]
    · rename_i hgroup
      rw [hgroup] at ih
      simp only [List.flatMap_cons, List.map_cons, List.map_nil, List.flatMap_nil,
        List.cons_append, List.nil_append] at ih ⊢
      rw [← ih]

/-- A function of each run's terms with the run's item, joined over the
runs, is the function of each term. -/
theorem Limit.group_flatMap {γ : Type} (F : Nat → Limit.SortKey × Dir × Nat → γ)
    (terms : List (Nat × Limit.SortKey × Dir × Nat)) :
    (Limit.SortRun.group terms).flatMap (fun run => run.terms.map (F run.item)) =
      terms.map fun t => F t.1 t.2 := by
  conv => rhs; rw [← Limit.group_flatten terms]
  rw [List.map_flatMap]
  simp [List.map_map, Function.comp_def]

/-- Each run's item is the item of one of the terms. -/
theorem Limit.group_item :
    ∀ {terms : List (Nat × Limit.SortKey × Dir × Nat)} {run : Limit.SortRun},
      run ∈ Limit.SortRun.group terms → ∃ t ∈ terms, t.1 = run.item
  | [], _, h => by cases h
  | (i, term) :: rest, run, h => by
    simp only [Limit.SortRun.group] at h
    split at h
    · rename_i r runs hgroup
      split at h
      · rename_i hi
        rcases List.mem_cons.mp h with rfl | h
        · exact ⟨(i, term), by simp, by simp [hi]⟩
        · obtain ⟨t, ht, he⟩ := Limit.group_item (hgroup ▸ List.mem_cons_of_mem r h)
          exact ⟨t, List.mem_cons_of_mem _ ht, he⟩
      · rcases List.mem_cons.mp h with rfl | h
        · exact ⟨(i, term), by simp, rfl⟩
        · obtain ⟨t, ht, he⟩ := Limit.group_item (hgroup ▸ h)
          exact ⟨t, List.mem_cons_of_mem _ ht, he⟩
    · rename_i hgroup
      simp only [List.mem_singleton] at h
      subst h
      exact ⟨(i, term), by simp, rfl⟩

/-- Each term's item is a run's item. -/
theorem Limit.term_item {terms : List (Nat × Limit.SortKey × Dir × Nat)} {t : Nat × Limit.SortKey × Dir × Nat}
    (ht : t ∈ terms) : ∃ run ∈ Limit.SortRun.group terms, run.item = t.1 := by
  rw [← Limit.group_flatten terms] at ht
  obtain ⟨run, hrun, hmem⟩ := List.mem_flatMap.mp ht
  obtain ⟨term, _, rfl⟩ := List.mem_map.mp hmem
  exact ⟨run, hrun, rfl⟩

/-- An item `runBound` bounds is a run's item. -/
theorem Limit.runBound_item {i : Nat} {lookup : Nat → Option (RScope → RScope)} :
    ∀ {runs : List (Limit.SortRun × List Value)} {found : RScope},
      Limit.runBound i lookup runs = some found → ∃ p ∈ runs, p.1.item = i
  | [], _, h => by simp [Limit.runBound] at h
  | (run, last) :: rest, found, h => by
    by_cases hi : run.item = i
    · exact ⟨(run, last), by simp, hi⟩
    · simp only [Limit.runBound, hi, ↓reduceIte] at h
      cases hlater : Limit.runBound i lookup rest with
      | none => simp [hlater] at h
      | some later =>
        obtain ⟨p, hp, he⟩ := Limit.runBound_item hlater
        exact ⟨p, List.mem_cons_of_mem _ hp, he⟩

/-- `mapM` gives as many elements as it maps, each the image of the element
it pairs with. -/
theorem mapM_zip {α β : Type} {g : α → Option β} :
    ∀ {l : List α} {l' : List β}, l.mapM g = some l' →
      l'.length = l.length ∧ ∀ x ∈ l.zip l', g x.1 = some x.2
  | [], l', h => by simp at h; subst h; simp
  | a :: as, l', h => by
    simp only [List.mapM_cons, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def,
      Option.some.injEq] at h
    obtain ⟨b, hb, bs, hbs, rfl⟩ := h
    obtain ⟨h1, h2⟩ := mapM_zip hbs
    refine ⟨by simp [h1], fun x hx => ?_⟩
    simp only [List.zip_cons_cons, List.mem_cons] at hx
    rcases hx with rfl | hx
    · exact hb
    · exact h2 x hx

/-- Two lists of one length whose paired elements map to one value map to
one list. -/
theorem map_eq_of_zip {α β γ : Type} {F : α → γ} {F' : β → γ} :
    ∀ {l : List α} {l' : List β}, l'.length = l.length → (∀ x ∈ l.zip l', F x.1 = F' x.2) →
      l.map F = l'.map F'
  | [], [], _, _ => rfl
  | a :: as, b :: bs, hlen, h => by
    simp only [List.map_cons, List.cons.injEq]
    exact ⟨h (a, b) (by simp), map_eq_of_zip (by simpa using hlen) (fun x hx => h x (by simp [hx]))⟩
  | [], _ :: _, hlen, _ => by simp at hlen
  | _ :: _, [], hlen, _ => by simp at hlen

/-- What `sortedLimit` reads of an ORDER BY term `pd` as the term `t` of
item `t.1`: result column `pd.1` holds an expression `e` over `t.1`, an item
of the arm `k` that the state `st` holds no ON narrowing back for, which
`sortKey` sorts by `t.2.1`, in the term's direction, and result column
`t.2.2.2` holds `e` too. -/
def Limit.SortedTerm (s : Statement) (st : PState) (k : Nat) (pd : Nat × Dir)
    (t : Nat × Limit.SortKey × Dir × Nat) : Prop :=
  ∃ e, (s.core k).output[pd.1]? = some (.expr e) ∧ (s.item t.1).core = k ∧
    (st.items t.1).leftOn = none ∧ Limit.termKey s t.1 e = some t.2.1 ∧ t.2.2.1 = pd.2 ∧
    (s.core k).output[t.2.2.2]? = some (.expr e)

/-- The first elements `read` gives something for are as many as it gives, and
each is one element's. -/
theorem leading_zip {α β : Type} {read : α → Option β} :
    ∀ (l : List α), (Limit.leading read l).length ≤ l.length ∧
      ∀ x ∈ l.zip (Limit.leading read l), read x.1 = some x.2
  | [] => by simp [Limit.leading]
  | a :: l => by
    obtain ⟨hlen, hpairs⟩ := leading_zip (read := read) l
    cases ha : read a with
    | none => simp [Limit.leading, ha]
    | some b =>
      simp only [Limit.leading, ha, List.length_cons, Nat.add_le_add_iff_right]
      refine ⟨hlen, fun x hx => ?_⟩
      simp only [List.zip_cons_cons, List.mem_cons] at hx
      rcases hx with rfl | hx
      · exact ha
      · exact hpairs x hx

/-- What `sortedLimit` reads: the statement's own query has one arm, which
neither aggregates nor calls a window function, and its ORDER BY's leading
terms, grouped into runs, each as `SortedTerm` says. -/
theorem Limit.sortedLimit_facts {s : Statement} {st : PState} {sorted : Limit.SortedLimit}
    (h : Limit.sortedLimit s st = some sorted) :
    ∃ k ts, (s.query s.root).arms = [k] ∧ (s.core k).aggregated = false ∧
      (s.core k).windowed = false ∧
      sorted.runs = Limit.attach s st [] (Limit.SortRun.group ts) ∧
      ts.length ≤ (s.query s.root).orderBy.length ∧
      ∀ x ∈ (s.query s.root).orderBy.zip ts, Limit.SortedTerm s st k x.1 x.2 := by
  unfold Limit.sortedLimit at h
  cases harms : (s.query s.root).arms with
  | nil => simp [harms] at h
  | cons k rest =>
    cases rest with
    | cons _ _ => simp [harms] at h
    | nil =>
      simp only [harms, Option.bind_eq_bind, Option.bind_eq_some_iff] at h
      obtain ⟨n, _, h⟩ := h
      split at h
      · simp at h
      split at h
      · simp at h
      rename_i _ hmany
      simp only [Bool.or_eq_true, not_or, Bool.not_eq_true] at hmany
      split at h
      · simp at h
      simp only [Option.pure_def, Option.bind_some, Option.some.injEq] at h
      subst h
      obtain ⟨hlen, hpairs⟩ :=
        leading_zip (read := Limit.boundTerm s st k) (s.query s.root).orderBy
      refine ⟨k, _, rfl, hmany.1, hmany.2, rfl, hlen, fun x hx => ?_⟩
      have hx' := hpairs x hx
      obtain ⟨⟨p, desc⟩, t⟩ := x
      simp only [Limit.boundTerm, Option.bind_eq_bind, Option.bind_eq_some_iff] at hx'
      obtain ⟨o, ho, hx'⟩ := hx'
      split at hx'
      · rename_i e
        simp only [Option.bind_eq_some_iff] at hx'
        obtain ⟨⟨i, c⟩, _, hx'⟩ := hx'
        split at hx'
        · simp at hx'
        rename_i hok
        simp only [not_or, Bool.not_eq_true, Option.isSome_eq_false_iff,
          Option.isNone_iff_eq_none, ne_eq, Decidable.not_not] at hok
        simp only [Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at hx'
        obtain ⟨pos, hpos, key, hkey, rfl⟩ := hx'
        obtain ⟨hlt, hmatch, _⟩ := List.findIdx?_eq_some_iff_getElem.mp hpos
        refine ⟨e, ho, hok.1, by simpa using hok.2, hkey, rfl, ?_⟩
        rw [List.getElem?_eq_getElem hlt]
        split at hmatch
        · rename_i e' heq
          simp only [beq_iff_eq] at hmatch
          rw [heq, hmatch]
        · cases hmatch
      · cases hx'

/-- The built state's `sorted` is what `sortedLimit` reads of the state the
statement's conditions leave. -/
theorem footprint_sorted (s : Statement) :
    (footprint s).sorted = Limit.sortedLimit s (s.readOrder.foldl (readCore s) (PState.initial s)) := rfl

/-- The LIMIT bound's part of the footprint builder's promise: in a binding `b` of the
statement's own core whose ORDER BY values sort at or before those of the
core's row of `b'`, the LIMIT bound of each item the ORDER BY sorts passes
the item's row, when `b` holds a row of each item the ORDER BY sorts, and
each membership of the item to another such item holds of `b`, has its
partner's row among `rowsOf` and passing its scope among `bound`, and, around
a derived item, takes the value of the derived item's row from the partner's:
the order places those partners before the item. -/
theorem Footprint.bound_passes {s : Statement} (hwf : s.wellFormed = true)
    {sorted : Limit.SortedLimit} (hs : (footprint s).sorted = some sorted) {k : Nat}
    (hk : k ∈ (s.query s.root).arms) {E E' : Bind → Nat → List Row} {b b' : Bind}
    (hle : keyLe ((s.query s.root).orderBy.map (·.2))
      (Limit.orderKey (s.query s.root) ((s.core k).outRow E b))
      (Limit.orderKey (s.query s.root) ((s.core k).outRow E' b')) = true)
    {bound : Nat → RScope} {rowsOf : Nat → List Row} {row : Nat → Row}
    (hrows : ∀ run ∈ sorted.runs, b run.item = some (row run.item))
    {Z : Db} {f : Nat} {i : Nat}
    (hmembers : ∀ m ∈ ((footprint s).state.items i).memberships, (∃ run ∈ sorted.runs, run.item = m.partner) →
      m.HoldsIn s Z f b ∧ row m.partner ∈ rowsOf m.partner ∧
        (bound m.partner).passes rowsOf (row m.partner) = true ∧
        ∀ d pc x, m.via = some (d, pc) → m.nested = false → m.memberValue.on (b m.member) = some x →
          (∃ rd, b d = some rd ∧ pc.eval rd = some x) → m.value.eval (row m.partner) = some x)
    {found : RScope}
    (h : Limit.runBound i ((footprint s).lookupOf bound i) (sorted.runs.zip (sorted.runs.map fun run =>
      run.terms.map fun (_, _, p) => ((s.core k).outRow E' b').cell p)) = some found) :
    found.passes rowsOf (row i) = true := by
  have hs' := hs
  rw [footprint_sorted] at hs'
  obtain ⟨k0, ts, harms, _, _, hruns, hlen, hts⟩ := Limit.sortedLimit_facts hs'
  rw [harms, List.mem_singleton] at hk
  subst hk
  -- Each term's item is an item of the statement's own core, which sits in no core.
  have hcore : ∀ run ∈ sorted.runs, (s.item run.item).core = k := by
    intro run hrun
    rw [hruns] at hrun
    obtain ⟨grouped, hg, hitem, _⟩ := Limit.mem_attach hrun
    rw [← hitem]
    obtain ⟨t, ht, he⟩ := Limit.group_item hg
    obtain ⟨⟨pd, t'⟩, hx, rfl⟩ : ∃ x ∈ (s.query s.root).orderBy.zip ts, x.2 = t := by
      obtain ⟨n, hn, rfl⟩ := List.getElem_of_mem ht
      exact ⟨((s.query s.root).orderBy[n]'(by omega), ts[n]), List.mem_iff_getElem.mpr
        ⟨n, by simp only [List.length_zip]; omega, by simp⟩, rfl⟩
    obtain ⟨_, _, hc, _⟩ := hts _ hx
    rw [← he]
    exact hc
  have hparent : (s.core k).parent = none :=
    (s.wellFormed_parts hwf).rootOutside k (by rw [harms]; simp)
  have hzip : ∀ {α β : Type} (l : List α) (g : α → β), l.zip (l.map g) = l.map fun x => (x, g x) := by
    intro α β l g
    induction l with
    | nil => rfl
    | cons x l ih => simp [ih]
  rw [hzip] at h
  obtain ⟨⟨run_i, _⟩, hpi, hii⟩ := Limit.runBound_item h
  obtain ⟨run_i', hrun_i, hpair⟩ := List.mem_map.mp hpi
  simp only [Prod.mk.injEq] at hpair
  obtain ⟨rfl, _⟩ := hpair
  apply Limit.runBound_passes rowsOf row i _ _ _ _ _ h
  · -- Each lookup is a membership from `i` to a run's item, which holds of `b`.
    intro p hp look hlook scope hscope
    obtain ⟨run_j, hrun_j, rfl⟩ := List.mem_map.mp hp
    simp only [Footprint.lookupOf, Option.map_eq_some_iff] at hlook
    obtain ⟨m, hfind, rfl⟩ := hlook
    have hm := List.mem_of_find?_eq_some hfind
    have hpart : m.partner = run_j.item := by simpa using List.find?_some hfind
    obtain ⟨hmember, hnestOK⟩ := (footprint_nestedOK s).2.1 i m hm
    have hnested : m.nested = false := by
      cases hn : m.nested with
      | false => rfl
      | true =>
        obtain ⟨k', q, hq, harm⟩ := hnestOK hn
        rw [hpart, hcore run_j hrun_j] at harm
        obtain rfl := s.wellFormed_armOf hwf harm (by rw [harms]; simp)
        exact absurd hq (s.wellFormed_root hwf k')
    obtain ⟨hholds, hrj, hboundj, haround⟩ := hmembers m hm ⟨run_j, hrun_j, hpart.symm⟩
    have hbi := hrows run_i' hrun_i
    have hbj := hrows run_j hrun_j
    rw [hii] at hbi
    rw [← hpart] at hbj
    have hscope' : scope.passes rowsOf (row m.partner) = true := by rw [hpart]; exact hscope
    exact Limit.joined_passes hnested hholds (by rw [hmember]; exact hbi) hbj haround rowsOf hrj
      (by rw [Limit.passes_both, hboundj, hscope']; rfl)
  · intro p hp
    obtain ⟨run, _, rfl⟩ := List.mem_map.mp hp
    simp
  · -- The runs' values are the ORDER BY's values.
    have hfst : (sorted.runs.map fun x => (x, x.terms.map fun (_, _, p) =>
        ((s.core k).outRow E' b').cell p)).map (·.1) = sorted.runs := by simp [Function.comp_def]
    rw [hfst, List.flatMap_map]
    simp only
    rw [hruns]
    have adirs : ∀ st seen l, Limit.runDirections (Limit.attach s st seen l) =
        Limit.runDirections l := fun st seen l => by
      unfold Limit.runDirections Limit.SortRun.keys
      exact Limit.attach_flatMap s st
        (fun _ t => (t.map fun x => (x.1, x.2.1)).map (·.2)) seen l
    have akey : ∀ st seen l, Limit.runKey row (Limit.attach s st seen l) = Limit.runKey row l :=
      fun st seen l => by
        unfold Limit.runKey Limit.SortRun.keys
        exact Limit.attach_flatMap s st
          (fun j t => (t.map fun x => (x.1, x.2.1)).map (·.1.value (row j))) seen l
    have alast : ∀ st seen l, (Limit.attach s st seen l).flatMap (fun run =>
          run.terms.map fun (_, _, p) => ((s.core k).outRow E' b').cell p) =
        l.flatMap fun run => run.terms.map fun (_, _, p) => ((s.core k).outRow E' b').cell p :=
      fun st seen l => Limit.attach_flatMap s st
        (fun _ t => t.map fun (_, _, p) => ((s.core k).outRow E' b').cell p) seen l
    rw [adirs, akey, alast]
    -- The runs read the ORDER BY's leading terms, as many as `ts` has.
    have htlen : ts.length = ((s.query s.root).orderBy.take ts.length).length := by
      simp [Nat.min_eq_left hlen]
    have hzipped : ((s.query s.root).orderBy.take ts.length).zip ts =
        (s.query s.root).orderBy.zip ts := by
      have h := Limit.zip_take (s.query s.root).orderBy ts
      rwa [List.take_of_length_le hlen] at h
    rw [← hzipped] at hts
    have htake : ∀ r : Row, (Limit.orderKey (s.query s.root) r).take ts.length =
        ((s.query s.root).orderBy.take ts.length).map fun (p, _) => r.cell p := fun r => by
      simp [Limit.orderKey, List.map_take]
    have hdirs : Limit.runDirections (Limit.SortRun.group ts) =
        ((s.query s.root).orderBy.map (·.2)).take ts.length := by
      unfold Limit.runDirections Limit.SortRun.keys
      simp only [List.map_map, Function.comp_def]
      rw [Limit.group_flatMap (fun _ t => t.2.1)]
      rw [← List.map_take]
      exact (map_eq_of_zip htlen fun x hx => (hts x hx).choose_spec.2.2.2.2.1.symm).symm
    have hkey : Limit.runKey row (Limit.SortRun.group ts) =
        (Limit.orderKey (s.query s.root) ((s.core k).outRow E b)).take ts.length := by
      unfold Limit.runKey Limit.SortRun.keys
      simp only [List.map_map, Function.comp_def]
      rw [Limit.group_flatMap (fun j t => t.1.value (row j))]
      rw [htake]
      refine (map_eq_of_zip htlen fun x hx => ?_).symm
      obtain ⟨e, he, _, _, hsk, _, _⟩ := hts x hx
      obtain ⟨⟨p, d⟩, t⟩ := x
      simp only at he hsk ⊢
      obtain ⟨run, hrun, hitem⟩ := Limit.term_item (List.of_mem_zip hx).2
      obtain ⟨found, hfound, hsame, _⟩ := Limit.attach_has (s := s)
        (st := s.readOrder.foldl (readCore s) (PState.initial s)) (seen := []) hrun
      rw [← hruns] at hfound
      have hb := hrows found hfound
      rw [hsame, hitem] at hb
      rw [Core.outRow_cell he, Limit.termKey_value hsk hb]
    have hlast : (Limit.SortRun.group ts).flatMap (fun run => run.terms.map fun (_, _, p) =>
        ((s.core k).outRow E' b').cell p) =
          (Limit.orderKey (s.query s.root) ((s.core k).outRow E' b')).take ts.length := by
      rw [Limit.group_flatMap (fun _ t => ((s.core k).outRow E' b').cell t.2.2)]
      rw [htake]
      refine (map_eq_of_zip htlen fun x hx => ?_).symm
      obtain ⟨e, he, _, _, _, _, hpos⟩ := hts x hx
      obtain ⟨⟨p, d⟩, t⟩ := x
      simp only at he hpos ⊢
      rw [Core.outRow_cell he, Core.outRow_cell hpos]
    rw [hdirs, hkey, hlast]
    exact Limit.keyLe_take ts.length (by simp [Limit.orderKey]) (by simp [Limit.orderKey]) hle

end SqliveNarrowing
